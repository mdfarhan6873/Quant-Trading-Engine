import asyncio
import csv
import datetime
import hashlib
import io
import logging
import re
import time
import uuid
from collections import deque
from typing import Any, Dict, List, Optional

import httpx
import pytz

from core.config import settings

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")


class GrowwRouter:
    """
    Production Execution Engine for Groww Trade API v1 (`https://api.groww.in`).
    Supports:
    - Daily SHA-256 checksum token exchange (`/v1/token/api/access`) OR direct `GROWW_ACCESS_TOKEN`
    - Official Groww Instruments CSV mapping (`OPT:NIFTY:25900PE` <-> `NIFTY03DEC2625900PE`)
    - Mandatory `X-API-VERSION: 1.0` headers, NSE F&O freeze-qty slicing, order fill verification
      (`/v1/order/detail/{groww_order_id}`), live positions (`/v1/positions/user`), and margins (`/v1/margins/detail/user`).
    """

    INSTRUMENT_CSV_URL = "https://growwapi-assets.groww.in/instruments/instrument.csv"
    TERMINAL_FILLED_STATUSES = {"EXECUTED", "COMPLETED", "COMPLETE", "FILLED", "TRADED", "DELIVERY_AWAITED"}
    TERMINAL_FAILED_STATUSES = {"REJECTED", "CANCELLED", "CANCELED", "FAILED", "EXPIRED"}
    FAILED_API_STATUSES = {"ERROR", "FAILURE"}
    # Groww enforces a hard 150 requests / 24h cap on POST /v1/token/api/access; keep headroom below it
    MAX_TOKEN_EXCHANGES_24H = 120
    FAILED_TOKEN_COOLDOWN_SEC = 45.0
    # Process-wide daily JWT cache shared across GrowwFeedNode & RiskManager so two routers never race token approval
    _shared_token: Optional[str] = None
    _shared_token_date: str = ""
    _shared_key_sig: str = ""
    _token_exchange_ts: deque = deque(maxlen=200)
    _last_token_failure_ts: float = 0.0

    def __init__(self):
        self.api_key = (getattr(settings, "GROWW_API_KEY", "") or "").strip()
        self.api_secret = (getattr(settings, "GROWW_API_SECRET", "") or "").strip()
        self.totp_token = (getattr(settings, "GROWW_TOTP_TOKEN", "") or "").strip()
        self.totp_secret = (getattr(settings, "GROWW_TOTP_SECRET", "") or "").strip()
        self.access_token = (getattr(settings, "GROWW_ACCESS_TOKEN", "") or "").strip()
        self.base_url = (getattr(settings, "GROWW_BASE_URL", "https://api.groww.in") or "https://api.groww.in").strip().rstrip("/")

        self.session_token: Optional[str] = self.access_token or None
        self._env_snapshot = (self.api_key, self.api_secret, self.totp_token, self.totp_secret, self.access_token)
        self._token_date: str = ""
        self._auth_lock = asyncio.Lock()
        self._instruments_lock = asyncio.Lock()
        self._instruments_date: str = ""
        self._internal_to_meta: Dict[str, Dict[str, Any]] = {}
        self._trading_to_internal: Dict[str, str] = {}
        self.last_order_meta: Dict[str, Dict[str, Any]] = {}
        self.recently_cancelled_ids: Dict[str, float] = {}
        self.last_auth_error: str = ""

        self.client = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=httpx.Timeout(10.0, connect=5.0),
        )

    def sync_credentials_from_env(self) -> None:
        """Picks up freshly saved Groww API keys from `.env` while keeping test overrides untouched."""
        if hasattr(settings, "reload_groww_env"):
            settings.reload_groww_env()
        latest = (
            (getattr(settings, "GROWW_API_KEY", "") or "").strip(),
            (getattr(settings, "GROWW_API_SECRET", "") or "").strip(),
            (getattr(settings, "GROWW_TOTP_TOKEN", "") or "").strip(),
            (getattr(settings, "GROWW_TOTP_SECRET", "") or "").strip(),
            (getattr(settings, "GROWW_ACCESS_TOKEN", "") or "").strip(),
        )
        if latest != self._env_snapshot and (latest[0] or (latest[2] and latest[3]) or latest[4]):
            self.api_key, self.api_secret, self.totp_token, self.totp_secret, self.access_token = latest
            self._env_snapshot = latest
            if self.access_token and not (self.api_key and self.api_secret) and not (self.totp_token and self.totp_secret):
                self.session_token = self.access_token

    def _has_auto_refresh_creds(self) -> bool:
        return bool((self.totp_token and self.totp_secret) or (self.api_key and self.api_secret))

    def _credential_signature(self) -> str:
        if self.totp_token and self.totp_secret:
            return f"totp:{self.totp_token[:16]}:{self.totp_secret[:8]}"
        if self.api_key and self.api_secret:
            return f"{self.api_key}:{self.api_secret[:8]}"
        return self.access_token[:16]

    @classmethod
    def _can_exchange_token(cls, router_inst: Optional["GrowwRouter"] = None) -> bool:
        now = time.time()
        cutoff = now - 86400.0
        while cls._token_exchange_ts and cls._token_exchange_ts[0] < cutoff:
            cls._token_exchange_ts.popleft()
        if len(cls._token_exchange_ts) >= cls.MAX_TOKEN_EXCHANGES_24H:
            msg = f"Groww daily auth safety cap reached ({cls.MAX_TOKEN_EXCHANGES_24H}/24h); wait for window reset or use GROWW_ACCESS_TOKEN."
            logger.error(msg)
            if router_inst is not None:
                router_inst.last_auth_error = msg
            return False
        if cls._last_token_failure_ts > 0 and (now - cls._last_token_failure_ts) < cls.FAILED_TOKEN_COOLDOWN_SEC:
            rem = int(max(1, cls.FAILED_TOKEN_COOLDOWN_SEC - (now - cls._last_token_failure_ts)))
            if router_inst is not None:
                router_inst.last_auth_error = f"Groww auth cooldown after recent failure; retry in ~{rem}s."
            return False
        return True

    @staticmethod
    def _sig_hash(key_sig: str) -> str:
        return hashlib.sha256((key_sig or "").encode("utf-8")).hexdigest()[:16]

    async def _load_cached_token_from_redis(self, session_day: str, key_sig: str) -> Optional[str]:
        try:
            from core.redis_client import redis_db

            doc = await redis_db.get_json(f"GROWW:SESSION_TOKEN:{session_day}")
            if isinstance(doc, dict) and doc.get("token") and doc.get("sig") == self._sig_hash(key_sig):
                return str(doc["token"]).strip()
        except Exception:
            pass
        return None

    async def _save_cached_token_to_redis(self, session_day: str, key_sig: str, token: str) -> None:
        try:
            from core.redis_client import redis_db

            await redis_db.set_json(
                f"GROWW:SESSION_TOKEN:{session_day}",
                {"token": token, "sig": self._sig_hash(key_sig), "saved_at": time.time()},
                ex=86400,
            )
        except Exception:
            pass

    @classmethod
    def _record_token_exchange(cls, success: bool) -> None:
        now = time.time()
        cls._token_exchange_ts.append(now)
        cls._last_token_failure_ts = 0.0 if success else now

    @staticmethod
    def _current_session_day() -> str:
        """Groww API keys/tokens reset daily at 06:00 AM IST."""
        now_ist = datetime.datetime.now(IST)
        if now_ist.hour < 6:
            now_ist = now_ist - datetime.timedelta(days=1)
        return now_ist.date().isoformat()

    @staticmethod
    def _round_to_tick(price: float, tick_size: float = 0.05) -> float:
        t = tick_size if tick_size and tick_size > 0 else 0.05
        return round(max(t, round(float(price) / t) * t), 2)

    async def _refresh_token_locked(self) -> Optional[str]:
        async with self._auth_lock:
            self.sync_credentials_from_env()
            tok = await self._exchange_access_token()
            if tok:
                cur_d = self._current_session_day()
                self.session_token = tok
                self.access_token = tok
                self._token_date = cur_d
                GrowwRouter._shared_token = tok
                GrowwRouter._shared_token_date = cur_d
                GrowwRouter._shared_key_sig = self._credential_signature() or tok[:16]
                await self._save_cached_token_to_redis(cur_d, GrowwRouter._shared_key_sig, tok)
            return tok

    async def _ensure_valid_token(self) -> bool:
        cur_day = self._current_session_day()
        if self.session_token and self._token_date == cur_day:
            return True
        if self._has_auto_refresh_creds() and self._token_date and self._token_date != cur_day:
            refreshed = await self._refresh_token_locked()
            if refreshed:
                return True
        return bool(self.session_token)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[httpx.Response]:
        """Executes a Groww v1 request with automatic 06:00 AM IST rotation and single 401/403 re-auth retry."""
        await self._ensure_valid_token()
        try:
            resp = await self.client.request(
                method,
                path,
                params=params,
                json=json_body,
                headers=self._auth_headers(),
            )
            if resp.status_code == 429:
                logger.warning(f"Groww HTTP 429 rate-limited on {method} {path}: {resp.text[:160]}")
                return resp
            if resp.status_code in (401, 403) and self._has_auto_refresh_creds():
                logger.warning(f"Groww HTTP {resp.status_code} on {path}; refreshing session token...")
                refreshed = await self._refresh_token_locked()
                if refreshed:
                    resp = await self.client.request(
                        method,
                        path,
                        params=params,
                        json=json_body,
                        headers=self._auth_headers(refreshed),
                    )
            return resp
        except Exception as e:
            logger.debug(f"Groww HTTP request exception ({method} {path}): {e}")
            return None

    def _auth_headers(self, token: Optional[str] = None) -> Dict[str, str]:
        tok = token or self.session_token or self.access_token or self.api_key
        return {
            "Authorization": f"Bearer {tok}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "X-API-VERSION": "1.0",
            "x-request-id": str(uuid.uuid4()),
        }

    @staticmethod
    def generate_checksum(api_secret: str, timestamp_sec: str) -> str:
        """Generates official Groww SHA-256 hex digest of `api_secret + timestamp`."""
        return hashlib.sha256(f"{api_secret}{timestamp_sec}".encode("utf-8")).hexdigest()

    @staticmethod
    def _is_fno_symbol(symbol: str) -> bool:
        sym = (symbol or "").strip().upper()
        return (
            sym.startswith(("OPT:", "FUT:"))
            or bool(re.search(r"\d+(CE|PE)$", sym))
            or sym.endswith("FUT")
        )

    async def _exchange_totp_token(self) -> Optional[str]:
        """Exchanges Groww TOTP Token + TOTP Secret at POST /v1/token/api/access (no daily manual approval needed)."""
        if not (self.totp_token and self.totp_secret):
            return None
        if not self._can_exchange_token(self):
            return None
        try:
            import pyotp

            totp_code = pyotp.TOTP(self.totp_secret).now()
        except Exception as e:
            logger.error(f"Groww TOTP generation error: {e}")
            return None

        payload = {
            "key_type": "totp",
            "totp": str(totp_code).strip(),
        }
        headers = {
            "Authorization": f"Bearer {self.totp_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-API-VERSION": "1.0",
            "x-request-id": str(uuid.uuid4()),
        }
        try:
            resp = await self.client.post("/v1/token/api/access", headers=headers, json=payload)
            if resp.status_code == 200:
                body = resp.json() or {}
                pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
                tok = (pl or {}).get("token") or (pl or {}).get("access_token")
                if tok:
                    self._record_token_exchange(True)
                    logger.info("Groww daily trading access token acquired via TOTP flow.")
                    return str(tok).strip()
                self._record_token_exchange(False)
                logger.error(f"Groww TOTP token exchange returned 200 without token payload: {body}")
            else:
                self._record_token_exchange(False)
                if resp.status_code == 429:
                    self.last_auth_error = "Groww 429 rate limit on /v1/token/api/access (150/24h cap). Wait for reset or use GROWW_ACCESS_TOKEN."
                else:
                    self.last_auth_error = f"Groww TOTP auth failed (HTTP {resp.status_code})."
                logger.error(f"Groww TOTP token exchange failed ({resp.status_code}): {resp.text[:240]}")
        except Exception as e:
            self._record_token_exchange(False)
            self.last_auth_error = f"Groww TOTP network error: {e}"
            logger.error(f"Groww TOTP token exchange error: {e}")
        return None

    async def _exchange_key_secret_token(self) -> Optional[str]:
        """Exchanges Groww API Key + Secret checksum at POST /v1/token/api/access for a trading JWT."""
        if not (self.api_key and self.api_secret):
            return None
        if not self._can_exchange_token(self):
            return None
        ts = str(int(time.time()))
        checksum = self.generate_checksum(self.api_secret, ts)
        payload = {
            "key_type": "approval",
            "timestamp": ts,
            "checksum": checksum,
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-API-VERSION": "1.0",
            "x-request-id": str(uuid.uuid4()),
        }
        try:
            resp = await self.client.post("/v1/token/api/access", headers=headers, json=payload)
            if resp.status_code == 200:
                body = resp.json() or {}
                pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
                tok = (pl or {}).get("token") or (pl or {}).get("access_token")
                if tok:
                    self._record_token_exchange(True)
                    logger.info("Groww daily trading access token acquired via API Key + Secret checksum.")
                    return str(tok).strip()
                self._record_token_exchange(False)
                self.last_auth_error = "Groww token exchange returned 200 without token payload."
                logger.error(f"Groww token exchange returned 200 without token payload: {body}")
            else:
                self._record_token_exchange(False)
                if resp.status_code == 429:
                    self.last_auth_error = "Groww 429 rate limit on /v1/token/api/access (150/24h cap). Wait for reset or use GROWW_ACCESS_TOKEN."
                elif resp.status_code in (401, 403):
                    self.last_auth_error = f"Groww rejected API key (HTTP {resp.status_code}) — click Approve for today on Groww API Keys page and verify static IP."
                else:
                    self.last_auth_error = f"Groww token exchange failed (HTTP {resp.status_code})."
                logger.error(f"Groww token exchange failed ({resp.status_code}): {resp.text[:240]}")
        except Exception as e:
            self._record_token_exchange(False)
            self.last_auth_error = f"Groww auth network error: {e}"
            logger.error(f"Groww token exchange error: {e}")
        return None

    async def _exchange_access_token(self) -> Optional[str]:
        """Prefers headless TOTP flow when configured, falling back to API Key + Secret approval checksum."""
        if self.totp_token and self.totp_secret:
            tok = await self._exchange_totp_token()
            if tok:
                return tok
        if self.api_key and self.api_secret:
            return await self._exchange_key_secret_token()
        return None

    async def _verify_token_live(self, token: str) -> bool:
        """Verifies bearer token against Groww GET /v1/margins/detail/user."""
        if not token:
            return False
        try:
            resp = await self.client.get("/v1/margins/detail/user", headers=self._auth_headers(token))
            if resp.status_code == 200:
                data = resp.json() or {}
                st = str(data.get("status", "")).upper()
                if st in self.FAILED_API_STATUSES:
                    return False
                if st in ("SUCCESS", "OK") or (isinstance(data.get("payload"), dict) and data.get("payload")):
                    return True
            logger.warning(f"Groww token check failed ({resp.status_code}): {resp.text[:200]}")
            if not self.last_auth_error:
                if resp.status_code == 429:
                    self.last_auth_error = "Groww 429 rate limit reached; try again shortly."
                else:
                    self.last_auth_error = f"Groww token rejected (HTTP {resp.status_code}) — approve today's key or check VPS static IP."
        except Exception as e:
            if not self.last_auth_error:
                self.last_auth_error = f"Groww verification error: {e}"
            logger.error(f"Groww live verification request error: {e}")
        return False

    async def login(self) -> bool:
        """
        Authenticates and verifies live session with Groww Trade API v1.
        Reuses a verified same-day token from memory or Redis before exchanging a new one,
        avoiding unnecessary calls against Groww's 150/24h `/v1/token/api/access` limit across container restarts.
        """
        try:
            self.sync_credentials_from_env()
            self.last_auth_error = ""
            logger.info("Authenticating & verifying session with Groww Trade API v1...")
            cur_day = self._current_session_day()
            key_sig = self._credential_signature()

            async def _activate(tok: str) -> bool:
                self.session_token = tok
                self.access_token = tok
                self._token_date = cur_day
                self.last_auth_error = ""
                GrowwRouter._shared_token = tok
                GrowwRouter._shared_token_date = cur_day
                GrowwRouter._shared_key_sig = key_sig
                await self._save_cached_token_to_redis(cur_day, key_sig, tok)
                await self.load_instruments()
                logger.info("Groww Trade API v1 verified & armed.")
                return True

            # 1. Try cached same-day token (memory first, then Redis across container restarts)
            cached_candidates: List[str] = []
            if (
                GrowwRouter._shared_token
                and GrowwRouter._shared_token_date == cur_day
                and GrowwRouter._shared_key_sig == key_sig
            ):
                cached_candidates.append(GrowwRouter._shared_token)
            else:
                redis_tok = await self._load_cached_token_from_redis(cur_day, key_sig)
                if redis_tok:
                    cached_candidates.append(redis_tok)

            for tok in cached_candidates:
                if await self._verify_token_live(tok):
                    return await _activate(tok)

            # 2. Exchange a fresh token or try explicit direct access token
            self.last_auth_error = ""
            candidates: List[str] = []
            if self._has_auto_refresh_creds():
                exchanged = await self._exchange_access_token()
                if exchanged:
                    candidates.append(exchanged)
            if self.access_token and self.access_token not in candidates:
                candidates.append(self.access_token)
            if self.api_key and not self.api_secret and len(self.api_key) > 50 and self.api_key not in candidates:
                candidates.append(self.api_key)

            for tok in candidates:
                if await self._verify_token_live(tok):
                    return await _activate(tok)

            logger.error("Groww Authentication FAILED: verify API Key / Secret / Access Token & Static IP whitelist.")
            return False
        except Exception as e:
            logger.critical(f"Groww Authentication Exception: {e}")
            return False

    async def load_instruments(self, force: bool = False) -> int:
        """Downloads and indexes NSE Equities + NIFTY/BANKNIFTY F&O contracts from Groww Instruments CSV."""
        today_str = datetime.datetime.now(IST).date().isoformat()
        if not force and self._instruments_date == today_str and self._internal_to_meta:
            return len(self._internal_to_meta)

        async with self._instruments_lock:
            if not force and self._instruments_date == today_str and self._internal_to_meta:
                return len(self._internal_to_meta)
            try:
                async with httpx.AsyncClient(timeout=20.0) as dl_client:
                    resp = await dl_client.get(self.INSTRUMENT_CSV_URL)
                if resp.status_code != 200 or "trading_symbol" not in resp.text[:300]:
                    logger.warning(f"Groww instruments CSV unavailable ({resp.status_code}); using expiry fallback mapper.")
                    return 0

                internal_map: Dict[str, Dict[str, Any]] = {}
                reverse_map: Dict[str, str] = {}
                opt_candidates: Dict[tuple[str, int, str], List[tuple[str, Dict[str, Any]]]] = {}
                fut_candidates: Dict[str, List[tuple[str, Dict[str, Any]]]] = {}

                reader = csv.DictReader(io.StringIO(resp.text))
                for row in reader:
                    exch = str(row.get("exchange") or "").strip().upper()
                    seg = str(row.get("segment") or "").strip().upper()
                    tsym = str(row.get("trading_symbol") or "").strip()
                    if exch != "NSE" or not tsym:
                        continue

                    buy_ok = str(row.get("buy_allowed") if row.get("buy_allowed") not in (None, "") else "1").strip() == "1"
                    sell_ok = str(row.get("sell_allowed") if row.get("sell_allowed") not in (None, "") else "1").strip() == "1"

                    if seg == "CASH":
                        series = str(row.get("series") or "EQ").strip().upper()
                        eq_key = f"EQ:{tsym.upper()}"
                        if eq_key in internal_map and series != "EQ":
                            continue
                        raw_tick = float(row.get("tick_size") or 0.05)
                        norm_tick = round(raw_tick / 100.0, 4) if raw_tick >= 1.0 else (raw_tick if raw_tick > 0 else 0.05)
                        meta = {
                            "exchange": "NSE",
                            "segment": "CASH",
                            "trading_symbol": tsym,
                            "lot_size": 1,
                            "freeze_quantity": 100000,
                            "tick_size": norm_tick,
                            "buy_allowed": buy_ok,
                            "sell_allowed": sell_ok,
                            "internal_symbol": eq_key,
                        }
                        internal_map[eq_key] = meta
                        reverse_map[tsym.upper()] = eq_key
                        continue

                    if seg != "FNO":
                        continue

                    und = str(row.get("underlying_symbol") or row.get("name") or "").strip().upper()
                    if und not in ("NIFTY", "BANKNIFTY"):
                        continue
                    exp = str(row.get("expiry_date") or "").strip()[:10]
                    if not exp or exp < today_str:
                        continue
                    itype = str(row.get("instrument_type") or "").strip().upper()
                    lot_sz = int(float(row.get("lot_size") or (65 if und == "NIFTY" else 30)))
                    freeze_q = int(float(row.get("freeze_quantity") or (1801 if und == "NIFTY" else 601)))
                    raw_tick_fno = float(row.get("tick_size") or 0.05)
                    tick_sz = round(raw_tick_fno / 100.0, 4) if raw_tick_fno >= 1.0 else (raw_tick_fno if raw_tick_fno > 0 else 0.05)

                    meta = {
                        "exchange": "NSE",
                        "segment": "FNO",
                        "trading_symbol": tsym,
                        "lot_size": lot_sz,
                        "freeze_quantity": freeze_q,
                        "tick_size": tick_sz,
                        "expiry_date": exp,
                        "buy_allowed": buy_ok,
                        "sell_allowed": sell_ok,
                    }
                    if itype in ("CE", "PE"):
                        try:
                            strike = int(round(float(row.get("strike_price") or 0)))
                        except Exception:
                            continue
                        internal_sym = f"OPT:{und}:{strike}{itype}"
                        meta["internal_symbol"] = internal_sym
                        opt_candidates.setdefault((und, strike, itype), []).append((exp, meta))
                    elif itype == "FUT":
                        internal_sym = f"FUT:{und}:CURR"
                        meta["internal_symbol"] = internal_sym
                        fut_candidates.setdefault(und, []).append((exp, meta))

                for _key_tup, items in opt_candidates.items():
                    items.sort(key=lambda x: x[0])
                    nearest_meta = items[0][1]
                    internal_sym = nearest_meta["internal_symbol"]
                    internal_map[internal_sym] = nearest_meta
                    for _exp, m in items:
                        reverse_map[m["trading_symbol"].upper()] = internal_sym

                for und, items in fut_candidates.items():
                    items.sort(key=lambda x: x[0])
                    nearest_meta = items[0][1]
                    internal_map[f"FUT:{und}:CURR"] = nearest_meta
                    for _exp, m in items:
                        reverse_map[m["trading_symbol"].upper()] = f"FUT:{und}:CURR"

                self._internal_to_meta = internal_map
                self._trading_to_internal = reverse_map
                self._instruments_date = today_str
                logger.info(f"Indexed {len(internal_map)} Groww NSE Cash/FNO instruments.")
                return len(internal_map)
            except Exception as e:
                logger.warning(f"Groww instruments CSV load skipped: {e}")
                return 0

    @staticmethod
    def _normalize_internal_symbol(symbol: str) -> str:
        sym = (symbol or "").strip().upper()
        if sym.startswith("LTP:"):
            sym = sym[4:]
        if not sym.startswith(("OPT:", "FUT:", "EQ:")):
            m = re.match(r"^(BANKNIFTY|NIFTY)(\d+(?:CE|PE))$", sym)
            if m:
                return f"OPT:{m.group(1)}:{m.group(2)}"
        return sym

    async def resolve_instrument(self, symbol: str) -> Dict[str, Any]:
        """Maps internal or raw symbol to exact Groww trading_symbol, segment, lot_size & freeze_quantity."""
        norm = self._normalize_internal_symbol(symbol)
        if not self._internal_to_meta:
            await self.load_instruments()

        if norm in self._internal_to_meta:
            return dict(self._internal_to_meta[norm])

        # Exact broker symbol already supplied (e.g. from open broker position close)
        upper_raw = (symbol or "").strip().upper()
        if upper_raw in self._trading_to_internal:
            mapped_internal = self._trading_to_internal[upper_raw]
            meta = dict(self._internal_to_meta[mapped_internal])
            meta["trading_symbol"] = upper_raw
            return meta

        is_fno = self._is_fno_symbol(norm)
        trading_sym = norm
        default_lot = 65
        default_freeze = 1801

        if norm.startswith("OPT:"):
            parts = norm.split(":")
            if len(parts) == 3:
                und, strike_side = parts[1], parts[2]
                default_lot = 30 if und == "BANKNIFTY" else 65
                default_freeze = 601 if und == "BANKNIFTY" else 1801
                # Fallback NSE compact trading_symbol (`NIFTY26D08...` weekly or `NIFTY26DEC...` monthly) when CSV offline
                try:
                    from core.redis_client import redis_db

                    exp_doc = await redis_db.get_json(f"SYSTEM:EXPIRY:{und}") or {}
                    exp_str = str(exp_doc.get("expiry_date") or "").strip()
                    exp_dt = None
                    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y"):
                        try:
                            exp_dt = datetime.datetime.strptime(exp_str[:11], fmt)
                            break
                        except Exception:
                            continue
                    if exp_dt:
                        is_monthly = (exp_dt + datetime.timedelta(days=7)).month != exp_dt.month
                        if is_monthly:
                            exp_tok = exp_dt.strftime("%y%b").upper()
                        else:
                            mon_codes = {1: "1", 2: "2", 3: "3", 4: "4", 5: "5", 6: "6", 7: "7", 8: "8", 9: "9", 10: "O", 11: "N", 12: "D"}
                            exp_tok = f"{exp_dt.strftime('%y')}{mon_codes[exp_dt.month]}{exp_dt.strftime('%d')}"
                        trading_sym = f"{und}{exp_tok}{strike_side}"
                    else:
                        trading_sym = f"{und}{strike_side}"
                except Exception:
                    trading_sym = f"{und}{strike_side}"
        elif norm.startswith("EQ:"):
            trading_sym = norm.split(":", 1)[1]
            default_lot = 1
            default_freeze = 100000

        return {
            "exchange": "NSE",
            "segment": "FNO" if is_fno else "CASH",
            "trading_symbol": trading_sym,
            "lot_size": default_lot,
            "freeze_quantity": default_freeze,
            "tick_size": 0.05,
            "internal_symbol": norm,
        }

    def map_broker_to_internal(self, trading_symbol: str) -> str:
        """Maps a Groww trading_symbol back to internal OPT:INDEX:STRIKE[CE|PE] key."""
        ts = (trading_symbol or "").strip().upper()
        if ts in self._trading_to_internal:
            return self._trading_to_internal[ts]
        m = re.match(r"^(BANKNIFTY|NIFTY).*?(\d{4,6})(CE|PE)$", ts)
        if m:
            return f"OPT:{m.group(1)}:{m.group(2)}{m.group(3)}"
        return ts

    async def get_order_detail(self, groww_order_id: str, segment: str = "FNO") -> Dict[str, Any]:
        """Queries GET /v1/order/detail/{groww_order_id}?segment=... for verified fill status & average_fill_price."""
        resp = await self._request("GET", f"/v1/order/detail/{groww_order_id}", params={"segment": segment})
        if resp is not None and resp.status_code == 200:
            try:
                data = resp.json() or {}
                pl = data.get("payload") if isinstance(data.get("payload"), dict) else data
                return pl or {}
            except Exception as e:
                logger.debug(f"Groww order detail parse error ({groww_order_id}): {e}")
        return {}

    async def get_order_trades(self, groww_order_id: str, segment: str = "FNO") -> List[Dict[str, Any]]:
        """Queries GET /v1/order/trades/{groww_order_id}?segment=...&page=0&page_size=50 for exact execution fills."""
        if not groww_order_id or not self.session_token:
            return []
        resp = await self._request(
            "GET",
            f"/v1/order/trades/{groww_order_id}",
            params={"segment": segment, "page": 0, "page_size": 50},
        )
        if resp is not None and resp.status_code == 200:
            try:
                body = resp.json() or {}
                if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                    return []
                pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
                trades = (pl or {}).get("trade_list") or []
                return trades if isinstance(trades, list) else []
            except Exception as e:
                logger.debug(f"Groww order trades parse error ({groww_order_id}): {e}")
        return []

    async def get_orders(self, segment: str = "FNO") -> Optional[List[Dict[str, Any]]]:
        """Lists today's orders via GET /v1/order/list?segment=... Returning None on API/network failure."""
        if not self.session_token:
            return None
        resp = await self._request("GET", "/v1/order/list", params={"segment": segment, "page": 0, "page_size": 100})
        if resp is not None and resp.status_code == 400:
            resp = await self._request("GET", "/v1/order/list", params={"segment": segment, "page": 0, "page_size": 25})
        if resp is None or resp.status_code != 200:
            return None
        try:
            body = resp.json() or {}
            if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                return None
            pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
            raw_list = (pl or {}).get("order_list") or (pl or {}).get("orders") or []
            out: List[Dict[str, Any]] = []
            for o in raw_list:
                tsym = str(o.get("trading_symbol") or "").strip()
                out.append({
                    "groww_order_id": str(o.get("groww_order_id") or o.get("order_id") or ""),
                    "trading_symbol": tsym,
                    "internal_symbol": self.map_broker_to_internal(tsym),
                    "order_status": str(o.get("order_status") or "").upper(),
                    "order_type": str(o.get("order_type") or "").upper(),
                    "transaction_type": str(o.get("transaction_type") or "").upper(),
                    "quantity": int(float(o.get("quantity") or 0)),
                    "filled_quantity": int(float(o.get("filled_quantity") or 0)),
                    "remaining_quantity": int(float(o.get("remaining_quantity") or 0)),
                    "price": float(o.get("price") or 0.0),
                    "trigger_price": float(o.get("trigger_price") or 0.0),
                    "average_fill_price": float(o.get("average_fill_price") or 0.0),
                    "remark": str(o.get("remark") or ""),
                    "created_at": str(o.get("created_at") or o.get("exchange_time") or ""),
                })
            return out
        except Exception as e:
            logger.debug(f"Groww get_orders parse error: {e}")
            return None

    async def get_open_orders(self, segment: str = "FNO") -> Optional[List[Dict[str, Any]]]:
        """Returns only pending/open/trigger-pending orders from Groww."""
        orders = await self.get_orders(segment=segment)
        if orders is None:
            return None
        terminal = self.TERMINAL_FILLED_STATUSES | self.TERMINAL_FAILED_STATUSES
        return [o for o in orders if o.get("order_status") not in terminal]

    async def _poll_order_fill(self, groww_order_id: str, segment: str, timeout_sec: float = 2.5) -> Dict[str, Any]:
        deadline = time.time() + timeout_sec
        latest: Dict[str, Any] = {}
        while time.time() < deadline:
            detail = await self.get_order_detail(groww_order_id, segment=segment)
            if detail:
                latest = detail
                st = str(detail.get("order_status") or "").upper()
                if st in self.TERMINAL_FILLED_STATUSES or st in self.TERMINAL_FAILED_STATUSES:
                    return detail
            await asyncio.sleep(0.25)
        return latest

    @classmethod
    def _sl_limit_price(
        cls,
        trigger_price: float,
        limit_price: float = 0.0,
        side: str = "SELL",
        tick_size: float = 0.05,
    ) -> float:
        """
        Computes a defensive Stop-Limit (`SL`) fill floor/ceiling beyond trigger_price
        (8% / min ₹3 buffer, capped at 15%) to absorb fast gap-through ticks on NSE options
        where naked SL-M orders are restricted.
        """
        trig_val = cls._round_to_tick(trigger_price, tick_size) if trigger_price > 0 else 0.0
        if trig_val <= 0:
            return cls._round_to_tick(limit_price, tick_size) if limit_price > 0 else 0.0
        side_u = side.upper()
        if limit_price > 0:
            lim_val = cls._round_to_tick(limit_price, tick_size)
        else:
            buf_gap = min(trig_val * 0.15, max(3.0, trig_val * 0.08))
            buf = (trig_val - buf_gap) if side_u == "SELL" else (trig_val + buf_gap)
            lim_val = cls._round_to_tick(max(tick_size, buf), tick_size)
        if lim_val > 0:
            lim_val = min(lim_val, trig_val) if side_u == "SELL" else max(lim_val, trig_val)
        return lim_val

    async def _place_single_slice(
        self,
        meta: Dict[str, Any],
        qty: int,
        side: str,
        order_type: str,
        price: float,
        product: str,
        trigger_price: float = 0.0,
        wait_for_fill: bool = True,
    ) -> Optional[Dict[str, Any]]:
        req_type = order_type.upper()
        is_mkt_lmt = req_type == "MKT_LMT" and float(price or 0.0) > 0
        ord_type = {
            "MKT": "MARKET",
            "MARKET": "MARKET",
            "LMT": "LIMIT",
            "LIMIT": "LIMIT",
            "MKT_LMT": "LIMIT" if is_mkt_lmt else "MARKET",
            "SL": "SL",
            "SL-M": "SL_M",
            "SL_M": "SL_M",
        }.get(req_type, "MARKET")

        tick_sz = float(meta.get("tick_size") or 0.05)
        seg = meta["segment"]
        trig_val = self._round_to_tick(trigger_price, tick_sz) if (ord_type in ("SL", "SL_M") and trigger_price > 0) else 0
        if ord_type == "LIMIT":
            limit_val = self._round_to_tick(price, tick_sz) if price > 0 else 0
        elif ord_type == "SL":
            limit_val = self._sl_limit_price(trig_val, price, side=side, tick_size=tick_sz)
        else:
            limit_val = 0

        ref_id = f"JINI-{uuid.uuid4().hex[:10].upper()}"
        payload = {
            "trading_symbol": meta["trading_symbol"],
            "quantity": int(qty),
            "price": limit_val if ord_type in ("LIMIT", "SL") else 0.0,
            "trigger_price": trig_val if (ord_type in ("SL", "SL_M") and trig_val > 0) else None,
            "validity": "DAY",
            "exchange": meta["exchange"],
            "segment": seg,
            "product": product if seg == "FNO" else "MIS",
            "order_type": ord_type,
            "transaction_type": side.upper(),
            "order_reference_id": ref_id,
        }

        resp = await self._request("POST", "/v1/order/create", json_body=payload)
        if resp is None or resp.status_code not in (200, 201):
            code = resp.status_code if resp is not None else "NO_RESPONSE"
            txt = resp.text[:300] if resp is not None else ""
            logger.error(f"GROWW ORDER REJECTED ({code}): {txt}")
            return None

        body = resp.json() or {}
        if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
            logger.error(f"GROWW API FAILURE: {body}")
            return None

        pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
        ord_id = str((pl or {}).get("groww_order_id") or (pl or {}).get("order_id") or "")
        if not ord_id:
            logger.error(f"GROWW ORDER RESPONSE MISSING ORDER ID: {body}")
            return None

        if not wait_for_fill:
            init_status = str((pl or {}).get("order_status") or "OPEN").upper()
            if init_status in self.TERMINAL_FAILED_STATUSES:
                logger.error(f"GROWW SL ORDER {ord_id} REJECTED: {pl}")
                return None
            return {
                "order_id": ord_id,
                "status": init_status,
                "fill_price": 0.0,
                "filled_qty": 0,
                "qty": int(qty),
                "trigger_price": trig_val,
                "price": limit_val,
                "trading_symbol": meta["trading_symbol"],
                "segment": seg,
            }

        detail = await self._poll_order_fill(ord_id, segment=seg, timeout_sec=1.5 if is_mkt_lmt else 2.5)
        status = str(detail.get("order_status") or (pl or {}).get("order_status") or "OPEN").upper()

        # Marketable limit spike protection: never leave unfilled residual buy orders resting open
        if is_mkt_lmt and status not in (self.TERMINAL_FILLED_STATUSES | self.TERMINAL_FAILED_STATUSES):
            await self.cancel_order(ord_id, segment=seg)
            latest_detail = await self.get_order_detail(ord_id, segment=seg)
            if latest_detail:
                detail = latest_detail
                status = str(detail.get("order_status") or status).upper()

        raw_filled = detail.get("filled_quantity")
        if raw_filled is not None:
            filled_qty = int(float(raw_filled))
        elif status in self.TERMINAL_FILLED_STATUSES:
            filled_qty = int(qty)
        elif ord_type == "MARKET" and status not in self.TERMINAL_FAILED_STATUSES:
            filled_qty = int(qty)
        else:
            filled_qty = 0

        if status in self.TERMINAL_FAILED_STATUSES and filled_qty <= 0:
            logger.error(f"GROWW ORDER {ord_id} {status}: {detail.get('remark') or detail}")
            return None
        if is_mkt_lmt and filled_qty <= 0:
            logger.warning(f"GROWW MARKETABLE-LIMIT ORDER {ord_id} UNFILLED & CANCELLED (price slipped above cap ₹{limit_val}).")
            return None

        avg_fill = float(detail.get("average_fill_price") or detail.get("price") or price or 0.0)
        if avg_fill <= 0 and filled_qty > 0:
            trades = await self.get_order_trades(ord_id, segment=seg)
            t_qty = sum(int(float(t.get("quantity") or 0)) for t in trades if float(t.get("price") or 0) > 0)
            if t_qty > 0:
                avg_fill = sum(float(t.get("price") or 0) * int(float(t.get("quantity") or 0)) for t in trades if float(t.get("price") or 0) > 0) / t_qty
        return {
            "order_id": ord_id,
            "status": status,
            "fill_price": round(avg_fill, 2) if avg_fill > 0 else 0.0,
            "filled_qty": filled_qty,
            "trading_symbol": meta["trading_symbol"],
            "segment": seg,
        }

    @staticmethod
    def _max_legal_slice_qty(meta: Dict[str, Any]) -> int:
        """
        Groww CSV stores freeze_quantity as exclusive cap + 1 (e.g. NIFTY=1801, BANKNIFTY=601).
        Ensures every slice stays strictly <= legal exchange freeze AND an exact multiple of lot_size.
        """
        lot_sz = max(1, int(meta.get("lot_size") or 1))
        raw_freeze = int(meta.get("freeze_quantity") or (1801 if lot_sz == 65 else (601 if lot_sz == 30 else 1800)))
        legal_cap = (raw_freeze - 1) if (raw_freeze > lot_sz and raw_freeze % lot_sz != 0) else raw_freeze
        if lot_sz <= 1:
            return max(1, legal_cap)
        aligned = (legal_cap // lot_sz) * lot_sz
        return max(lot_sz, aligned)

    async def place_order(
        self,
        symbol: str,
        qty: int,
        side: str,
        order_type: str = "MKT",
        price: float = 0.0,
        product: str = "MIS",
        trigger_price: float = 0.0,
    ) -> Optional[str]:
        """Places a live order via Groww /v1/order/create, slicing within NSE freeze & lot multiples."""
        if not self.session_token and not await self.login():
            logger.error("GROWW PLACE ORDER ABORTED: Not authenticated.")
            return None

        meta = await self.resolve_instrument(symbol)
        side_u = side.upper()
        if side_u == "BUY" and meta.get("buy_allowed") is False:
            logger.error(f"GROWW PLACE ORDER ABORTED: {meta['trading_symbol']} has buy_allowed=0 in instrument master.")
            return None
        freeze_q = self._max_legal_slice_qty(meta)
        lot_sz = max(1, int(meta.get("lot_size") or 1))
        total_qty = int(qty)
        if meta.get("segment") == "FNO" and lot_sz > 1 and total_qty > lot_sz and (total_qty % lot_sz != 0):
            total_qty = (total_qty // lot_sz) * lot_sz
        logger.info(
            f"PLACING LIVE ORDER VIA GROWW: {side_u} {total_qty}x {meta['trading_symbol']} ({symbol}) | Seg={meta['segment']} Type={order_type}"
        )

        try:
            t0 = time.time()
            remaining = total_qty
            slice_results: List[Dict[str, Any]] = []
            while remaining > 0:
                slice_qty = min(remaining, freeze_q)
                res = await self._place_single_slice(
                    meta, slice_qty, side_u, order_type, price, product, trigger_price=trigger_price, wait_for_fill=True
                )
                if not res:
                    break
                slice_results.append(res)
                remaining -= slice_qty
                # Do not chase subsequent limit slices if an earlier MKT_LMT slice only filled partially
                if order_type.upper() == "MKT_LMT" and int(res.get("filled_qty") or 0) < slice_qty:
                    break
                if remaining > 0:
                    await asyncio.sleep(0.12)

            if not slice_results:
                return None

            primary_id = slice_results[0]["order_id"]
            total_filled = sum(r["filled_qty"] for r in slice_results)
            if total_filled <= 0:
                return None
            weighted_px = 0.0
            px_slices = [r for r in slice_results if r["fill_price"] > 0 and r["filled_qty"] > 0]
            if px_slices:
                weighted_px = round(
                    sum(r["fill_price"] * r["filled_qty"] for r in px_slices)
                    / sum(r["filled_qty"] for r in px_slices),
                    2,
                )

            self.last_order_meta[primary_id] = {
                "order_id": primary_id,
                "order_ids": [r["order_id"] for r in slice_results],
                "fill_price": weighted_px,
                "filled_qty": total_filled,
                "status": slice_results[-1]["status"],
                "trading_symbol": meta["trading_symbol"],
                "segment": meta["segment"],
                "latency_ms": round((time.time() - t0) * 1000, 1),
            }
            logger.info(
                f"ORDER SUCCESS [Groww]: {primary_id} | {total_filled} qty @ ₹{weighted_px} ({self.last_order_meta[primary_id]['latency_ms']} ms)"
            )
            return primary_id
        except Exception as e:
            logger.error(f"GROWW ORDER FAILED: {e}")
            return None

    async def place_sl_order(
        self,
        symbol: str,
        qty: int,
        trigger_price: float,
        limit_price: float = 0.0,
        side: str = "SELL",
        product: str = "MIS",
    ) -> List[Dict[str, Any]]:
        """Places resting exchange Stop-Loss (SL Limit) protection on Groww across freeze-qty slices."""
        if qty <= 0 or trigger_price <= 0:
            return []
        if not self.session_token and not await self.login():
            return []

        meta = await self.resolve_instrument(symbol)
        freeze_q = self._max_legal_slice_qty(meta)
        tick_sz = float(meta.get("tick_size") or 0.05)
        trig_val = self._round_to_tick(trigger_price, tick_sz)
        limit_price = self._sl_limit_price(trig_val, limit_price, side=side, tick_size=tick_sz)

        placed: List[Dict[str, Any]] = []
        remaining = int(qty)
        while remaining > 0:
            slice_qty = min(remaining, freeze_q)
            res = await self._place_single_slice(
                meta, slice_qty, side, "SL", limit_price, product, trigger_price=trig_val, wait_for_fill=False
            )
            if not res:
                break
            placed.append(res)
            remaining -= slice_qty
            if remaining > 0:
                await asyncio.sleep(0.12)

        if placed:
            logger.info(
                f"GROWW EXCHANGE SL ARMED: {side} {sum(p['qty'] for p in placed)}x {meta['trading_symbol']} @ trig=₹{trig_val}, lmt=₹{limit_price}"
            )
        return placed

    async def modify_order(
        self,
        groww_order_id: str,
        segment: str = "FNO",
        quantity: int = 0,
        trigger_price: float = 0.0,
        price: float = 0.0,
        order_type: str = "SL",
        tick_size: float = 0.05,
        side: str = "SELL",
    ) -> bool:
        """Modifies a pending SL/SL_M/LIMIT order per official Groww POST /v1/order/modify schema."""
        if not groww_order_id or not self.session_token:
            return False
        ord_u = order_type.upper()
        side_u = side.upper()
        trig_val = self._round_to_tick(trigger_price, tick_size) if trigger_price > 0 else 0.0
        if ord_u == "SL" and trig_val > 0:
            limit_val = self._sl_limit_price(trig_val, price, side=side_u, tick_size=tick_size)
        elif price > 0:
            limit_val = self._round_to_tick(price, tick_size)
        else:
            limit_val = 0.0

        payload: Dict[str, Any] = {
            "groww_order_id": groww_order_id,
            "segment": segment,
            "order_type": ord_u,
            "price": limit_val if (ord_u in ("SL", "LIMIT") and limit_val > 0) else None,
            "trigger_price": trig_val if (ord_u in ("SL", "SL_M") and trig_val > 0) else None,
        }
        if quantity > 0:
            payload["quantity"] = int(quantity)

        resp = await self._request("POST", "/v1/order/modify", json_body=payload)
        if resp is not None and resp.status_code in (200, 201):
            body = resp.json() or {}
            if str(body.get("status", "")).upper() not in self.FAILED_API_STATUSES:
                logger.info(f"GROWW SL/ORDER MODIFIED: {groww_order_id} -> trig=₹{trig_val}, qty={quantity}")
                return True
            logger.warning(f"GROWW MODIFY REJECTED ({groww_order_id}): {body}")
        else:
            code = resp.status_code if resp is not None else "NO_RESPONSE"
            logger.warning(f"GROWW MODIFY FAILED ({groww_order_id}, {code})")
        return False

    async def get_positions(self, segment: str = "FNO") -> Optional[Dict[str, Dict[str, Any]]]:
        """Fetches active Groww broker positions via GET /v1/positions/user; returns None on API error."""
        if not self.session_token:
            return None
        resp = await self._request("GET", "/v1/positions/user", params={"segment": segment})
        if resp is None or resp.status_code != 200:
            if resp is not None:
                logger.debug(f"Groww get_positions HTTP {resp.status_code}: {resp.text[:160]}")
            return None
        try:
            body = resp.json() or {}
            if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                return None
            pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
            raw_list = (pl or {}).get("positions", [])
            out: Dict[str, Dict[str, Any]] = {}
            for pos in raw_list:
                net_qty = int(float(pos.get("quantity") if pos.get("quantity") is not None else pos.get("net_quantity") or 0))
                if net_qty == 0:
                    continue
                tsym = str(pos.get("trading_symbol") or "").strip()
                internal_sym = self.map_broker_to_internal(tsym)
                avg_px = float(
                    pos.get("net_price")
                    or (pos.get("debit_price") if net_qty > 0 else pos.get("credit_price"))
                    or (pos.get("credit_price") if net_qty > 0 else pos.get("debit_price"))
                    or 0.0
                )
                out[internal_sym] = {
                    "symbol": internal_sym,
                    "broker_symbol": tsym,
                    "net_qty": net_qty,
                    "avg_price": round(avg_px, 2),
                    "realised_pnl": round(float(pos.get("realised_pnl") or 0.0), 2),
                    "product": str(pos.get("product") or "MIS"),
                    "segment": str(pos.get("segment") or segment),
                }
            return out
        except Exception as e:
            logger.debug(f"Groww get_positions failed: {e}")
            return None

    async def get_margins(self) -> Dict[str, Any]:
        """Fetches real-time Groww available cash & FNO option-buying balance via GET /v1/margins/detail/user."""
        if not self.session_token:
            return {}
        resp = await self._request("GET", "/v1/margins/detail/user")
        if resp is None or resp.status_code != 200:
            return {}
        try:
            body = resp.json() or {}
            pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
            fno = (pl or {}).get("fno_margin_details") or {}
            raw_opt_avail = fno.get("option_buy_balance_available")
            clear_cash = float((pl or {}).get("clear_cash") or 0.0)
            opt_avail = float(raw_opt_avail) if raw_opt_avail is not None else clear_cash
            return {
                "option_buy_balance_available": round(opt_avail, 2),
                "clear_cash": round(clear_cash, 2),
                "net_margin_used": round(float((pl or {}).get("net_margin_used") or 0.0), 2),
            }
        except Exception as e:
            logger.debug(f"Groww get_margins failed: {e}")
            return {}

    async def get_order_margin(
        self,
        symbol: str,
        qty: int,
        side: str = "BUY",
        order_type: str = "MARKET",
        price: float = 0.0,
        product: str = "MIS",
    ) -> Dict[str, Any]:
        """Queries POST /v1/margins/detail/orders?segment=... for exact required margin & brokerage."""
        if not self.session_token or qty <= 0:
            return {}
        meta = await self.resolve_instrument(symbol)
        seg = meta.get("segment", "FNO")
        ord_u = {"MKT": "MARKET", "LMT": "LIMIT", "MKT_LMT": "LIMIT" if price > 0 else "MARKET"}.get(order_type.upper(), order_type.upper())
        order_item: Dict[str, Any] = {
            "trading_symbol": meta["trading_symbol"],
            "transaction_type": side.upper(),
            "quantity": int(qty),
            "order_type": ord_u,
            "product": product if seg == "FNO" else "MIS",
            "exchange": meta.get("exchange", "NSE"),
        }
        if price > 0 and ord_u == "LIMIT":
            order_item["price"] = self._round_to_tick(price, float(meta.get("tick_size") or 0.05))
        resp = await self._request("POST", "/v1/margins/detail/orders", params={"segment": seg}, json_body=[order_item])
        if resp is None or resp.status_code != 200:
            return {}
        try:
            body = resp.json() or {}
            if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                return {}
            pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
            return pl or {}
        except Exception as e:
            logger.debug(f"Groww get_order_margin failed: {e}")
            return {}

    async def get_basket_margin(
        self,
        legs: List[Dict[str, Any]],
        product: str = "MIS",
    ) -> Dict[str, Any]:
        """Queries POST /v1/margins/detail/orders?segment=FNO across multi-leg hedged baskets."""
        if not self.session_token or not legs:
            return {}
        order_items: List[Dict[str, Any]] = []
        seg = "FNO"
        for leg in legs:
            sym = str(leg.get("symbol") or "")
            q = int(leg.get("qty") or 0)
            sd = str(leg.get("side") or "BUY").upper()
            if not sym or q <= 0:
                continue
            meta = await self.resolve_instrument(sym)
            seg = meta.get("segment", "FNO")
            order_items.append({
                "trading_symbol": meta["trading_symbol"],
                "transaction_type": sd,
                "quantity": q,
                "order_type": "MARKET",
                "product": product if seg == "FNO" else "MIS",
                "exchange": meta.get("exchange", "NSE"),
            })
        if not order_items:
            return {}
        resp = await self._request("POST", "/v1/margins/detail/orders", params={"segment": seg}, json_body=order_items)
        if resp is None or resp.status_code != 200:
            return {}
        try:
            body = resp.json() or {}
            if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                return {}
            pl = body.get("payload") if isinstance(body.get("payload"), dict) else body
            return pl or {}
        except Exception as e:
            logger.debug(f"Groww get_basket_margin failed: {e}")
            return {}

    @staticmethod
    def _parse_spread_contract(symbol: str) -> tuple[str, int, str]:
        parts = str(symbol or "").upper().split(":")
        core = parts[-1]
        opt_side = "CE" if core.endswith("CE") else "PE" if core.endswith("PE") else ""
        strike_str = core[:-2] if opt_side else ""
        idx = parts[1] if len(parts) >= 3 else ("BANKNIFTY" if "BANK" in core else "NIFTY")
        return idx, (int(strike_str) if strike_str.isdigit() else 0), opt_side

    async def place_hedged_credit_spread(
        self,
        long_hedge_symbol: str,
        short_symbol: str,
        qty: int,
        product: str = "MIS",
        max_wing_width: int = 200,
    ) -> Dict[str, Any]:
        """
        HEDGE-FIRST ATOMIC CREDIT SPREAD ON GROWW:
        1. Validates OTM protective wing geometry (`PE: long < short`; `CE: long > short`; `width <= cap`).
        2. Places BUY order for protective OTM wing FIRST and confirms fill (`filled_qty >= qty`).
        3. Only AFTER wing is filled, submits SELL order for short strike; rolls back wing immediately if short fails.
        """
        l_idx, l_k, l_side = self._parse_spread_contract(long_hedge_symbol)
        s_idx, s_k, s_side = self._parse_spread_contract(short_symbol)
        wing_cap = max_wing_width * 2 if s_idx == "BANKNIFTY" else max_wing_width
        wing_w = abs(s_k - l_k)
        if not (
            l_idx == s_idx and l_side == s_side and l_side in ("CE", "PE")
            and 0 < wing_w <= wing_cap
            and ((s_side == "PE" and l_k < s_k) or (s_side == "CE" and l_k > s_k))
            and qty > 0
        ):
            logger.error(f"GROWW SPREAD REJECTED: Invalid wing geometry {long_hedge_symbol} / {short_symbol}")
            return {"ok": False, "error": "INVALID_SPREAD_GEOMETRY"}

        long_oid = await self.place_order(long_hedge_symbol, qty, "BUY", "MKT", product=product)
        if not long_oid:
            logger.error(f"GROWW SPREAD ABORTED: Protective BUY wing {long_hedge_symbol} did not fill; zero short sent.")
            return {"ok": False, "error": "HEDGE_WING_BUY_FAILED"}
        l_meta = self.last_order_meta.get(long_oid) or {}
        if int(l_meta.get("filled_qty") or 0) < qty:
            await self.place_order(long_hedge_symbol, int(l_meta.get("filled_qty") or qty), "SELL", "MKT", product=product)
            return {"ok": False, "error": "HEDGE_WING_PARTIAL_ROLLED_BACK"}
        long_px = float(l_meta.get("fill_price") or 0.0)

        short_oid = await self.place_order(short_symbol, qty, "SELL", "MKT", product=product)
        if not short_oid:
            logger.critical(f"GROWW SPREAD ROLLBACK: Short leg {short_symbol} failed; immediately closing protective BUY wing {long_hedge_symbol}.")
            await self.place_order(long_hedge_symbol, qty, "SELL", "MKT", product=product)
            return {"ok": False, "error": "SHORT_LEG_FAILED_WING_ROLLED_BACK"}
        s_meta = self.last_order_meta.get(short_oid) or {}
        short_px = float(s_meta.get("fill_price") or 0.0)
        return {
            "ok": True,
            "long_order_id": long_oid,
            "short_order_id": short_oid,
            "long_fill": long_px,
            "short_fill": short_px,
            "net_credit": round(short_px - long_px, 2),
            "wing_width": wing_w,
        }

    async def close_hedged_credit_spread(
        self,
        short_symbol: str,
        long_hedge_symbol: str,
        qty: int,
        product: str = "MIS",
    ) -> Dict[str, Any]:
        """Exits defined-risk spread safely: BUY-TO-CLOSE SHORT LEG FIRST, verify fill, then SELL-TO-CLOSE LONG WING."""
        await self.cancel_symbol_exit_orders(short_symbol, segment="FNO")
        short_close_id = await self.place_order(short_symbol, qty, "BUY", "MKT", product=product)
        if not short_close_id:
            logger.error(f"GROWW SPREAD EXIT HALTED: Failed to cover short {short_symbol}; retaining protective wing {long_hedge_symbol}!")
            return {"ok": False, "error": "SHORT_COVER_FAILED_KEPT_HEDGE"}
        await self.cancel_symbol_exit_orders(long_hedge_symbol, segment="FNO")
        long_close_id = await self.place_order(long_hedge_symbol, qty, "SELL", "MKT", product=product)
        return {"ok": bool(long_close_id), "short_close_id": short_close_id, "long_close_id": long_close_id}

    async def cancel_order(self, order_id: str, segment: str = "FNO") -> bool:
        """Cancels a pending order via POST /v1/order/cancel."""
        logger.info(f"CANCELLING ORDER VIA GROWW: {order_id} ({segment})")
        resp = await self._request(
            "POST",
            "/v1/order/cancel",
            json_body={"groww_order_id": order_id, "segment": segment},
        )
        if resp is not None and resp.status_code in (200, 202):
            try:
                body = resp.json() or {}
                if str(body.get("status", "")).upper() in self.FAILED_API_STATUSES:
                    logger.error(f"GROWW ORDER CANCEL REJECTED ({order_id}): {body}")
                    return False
            except Exception:
                pass
            logger.info(f"ORDER {order_id} CANCELLED SUCCESSFULLY ON GROWW.")
            return True
        code = resp.status_code if resp is not None else "NO_RESPONSE"
        txt = resp.text[:200] if resp is not None else ""
        logger.error(f"GROWW ORDER CANCEL FAILED ({code}): {txt}")
        return False

    async def cancel_symbol_exit_orders(
        self,
        symbol: str,
        segment: str = "FNO",
        known_order_ids: Optional[List[str]] = None,
    ) -> int:
        """Cancels resting SL/TP/SELL exit orders for `symbol` so a market exit never double-sells."""
        target_norm = self._normalize_internal_symbol(symbol)
        ids_to_cancel: set[str] = {oid for oid in (known_order_ids or []) if oid}
        open_orders = await self.get_open_orders(segment=segment)
        if open_orders:
            for ord_row in open_orders:
                same_sym = (
                    ord_row.get("internal_symbol") == target_norm
                    or ord_row.get("trading_symbol", "").upper() == symbol.strip().upper()
                )
                if same_sym and ord_row.get("transaction_type") == "SELL" and ord_row.get("groww_order_id"):
                    ids_to_cancel.add(str(ord_row["groww_order_id"]))

        cancelled = 0
        now_c = time.time()
        for idx_c, oid in enumerate(ids_to_cancel):
            if idx_c > 0:
                await asyncio.sleep(0.11)
            if await self.cancel_order(oid, segment=segment):
                self.recently_cancelled_ids[oid] = now_c
                cancelled += 1
        return cancelled

    async def close_position(self, symbol: str) -> Optional[str]:
        """Squares off ONLY the matching open Groww position for `symbol`."""
        positions = await self.get_positions("FNO")
        if positions is None:
            return None
        norm = self._normalize_internal_symbol(symbol)
        pos = positions.get(norm) or positions.get(symbol)
        if not pos:
            for p_val in positions.values():
                if p_val.get("broker_symbol") == symbol:
                    pos = p_val
                    break
        if not pos or int(pos.get("net_qty") or 0) == 0:
            return None
        await self.cancel_symbol_exit_orders(pos["symbol"], segment=pos.get("segment", "FNO"))
        nq = int(pos["net_qty"])
        side = "SELL" if nq > 0 else "BUY"
        return await self.place_order(pos["symbol"], abs(nq), side, "MKT", product=pos.get("product", "MIS"))

    async def close_all_positions(self) -> bool:
        """PHYSICAL KILL SWITCH TRIGGER: Cancels pending FNO exits and liquidates all open Groww positions at MARKET."""
        logger.critical("KILL SWITCH TRIGGERED: CLOSING ALL OPEN POSITIONS VIA GROWW!")
        try:
            open_orders = await self.get_open_orders("FNO")
            if open_orders:
                for ord_row in open_orders:
                    if ord_row.get("groww_order_id"):
                        await self.cancel_order(ord_row["groww_order_id"], segment="FNO")
            positions = await self.get_positions("FNO")
            if positions is None:
                logger.error("Groww kill switch could not read positions cleanly.")
                return False
            short_positions = [p for p in positions.values() if int(p.get("net_qty") or 0) < 0]
            long_positions = [p for p in positions.values() if int(p.get("net_qty") or 0) > 0]
            killed = 0
            # Always buy-to-close short legs BEFORE selling protective long wings
            for pos in short_positions:
                nq = abs(int(pos.get("net_qty") or 0))
                if nq > 0 and await self.place_order(pos["symbol"], nq, "BUY", "MKT", product=pos.get("product", "MIS")):
                    killed += 1
            tasks = [
                self.place_order(pos["symbol"], abs(int(pos["net_qty"])), "SELL", "MKT", product=pos.get("product", "MIS"))
                for pos in long_positions
            ]
            if tasks:
                results = await asyncio.gather(*tasks)
                killed += len([r for r in results if r])
            if killed > 0:
                logger.critical(f"KILLED {killed} POSITIONS VIA GROWW (SHORTS FIRST).")
            else:
                logger.info("No open positions to kill on Groww.")
            return True
        except Exception as e:
            logger.error(f"Failed to kill open positions on Groww: {e}")
            return False

    async def shutdown(self):
        await self.client.aclose()
