import asyncio
import csv
import datetime
import gzip
import hashlib
import io
import json
import logging
import math
import socket
import ssl
import threading
import time
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

import httpx
import pytz
import upstox_client
import websocket
from upstox_client.feeder.market_data_feeder_v3 import MarketDataFeederV3
from upstox_client.feeder.market_data_streamer_v3 import MarketDataStreamerV3

from core.config import settings
from core.redis_client import redis_db
from data_ingestion.greeks_engine import GreeksEngine
from data_ingestion.live_market_poller import HEAVYWEIGHT_SYMBOLS

logger = logging.getLogger(__name__)


class TokenManager:
    """
    Downloads daily broker Scrip Master (Token Master) from Upstox.
    Maps our internal symbols to Upstox Instrument Keys (e.g. NSE_INDEX|India VIX, NSE_FO|...).
    """

    def __init__(self):
        self.symbol_to_key: Dict[str, str] = {
            "INDEX:NIFTY50": "NSE_INDEX|Nifty 50",
            "INDEX:NIFTYBANK": "NSE_INDEX|Nifty Bank",
            "INDEX:NIFTYIT": "NSE_INDEX|Nifty IT",
            "INDEX:INDIAVIX": "NSE_INDEX|India VIX",
        }
        self.key_to_symbol: Dict[str, str] = {v: k for k, v in self.symbol_to_key.items()}
        self.csv_data: str = ""
        self.fut_expiries: Dict[str, str] = {}
        self.nearest_expiries: Dict[str, str] = {}
        self.option_expiries: Dict[str, str] = {}

    def fetch_master(self):
        logger.info("Downloading Daily Broker Scrip Master (Tokens) from Upstox...")
        try:
            url = "https://assets.upstox.com/market-quote/instruments/exchange/complete.csv.gz"
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            response = urllib.request.urlopen(req, timeout=20)
            compressed_file = io.BytesIO(response.read())
            decompressed_file = gzip.GzipFile(fileobj=compressed_file)
            data = decompressed_file.read().decode("utf-8")

            reader = csv.DictReader(io.StringIO(data))

            for row in reader:
                instrument_key = row.get("instrument_key")
                tradingsymbol = row.get("tradingsymbol", "")
                exchange = row.get("exchange", "")
                instrument_type = row.get("instrument_type", "")
                name = row.get("name", "")

                internal_sym = ""

                if instrument_type == "INDEX" and exchange == "NSE_INDEX":
                    norm_name = name.strip().upper()
                    if norm_name in ("NIFTY 50", "NIFTY"):
                        internal_sym = "INDEX:NIFTY50"
                    elif norm_name in ("NIFTY BANK", "BANKNIFTY"):
                        internal_sym = "INDEX:NIFTYBANK"
                    elif norm_name == "NIFTY IT":
                        internal_sym = "INDEX:NIFTYIT"
                    elif norm_name == "INDIA VIX":
                        internal_sym = "INDEX:INDIAVIX"
                elif exchange == "NSE_EQ" and instrument_type == "EQUITY":
                    internal_sym = f"EQ:{tradingsymbol}"

                if internal_sym and instrument_key:
                    self.symbol_to_key[internal_sym] = instrument_key
                    self.key_to_symbol[instrument_key] = internal_sym

            self.csv_data = data
            logger.info(f"Successfully mapped {len(self.symbol_to_key)} Upstox instruments.")

            self.map_front_month_futures()
            self.map_lot_sizes()
        except Exception as e:
            logger.error(f"Failed to fetch Scrip Master: {e}")

    def _parse_expiry_sort_key(self, exp_val: str) -> str:
        """Normalizes Upstox CSV expiry (epoch ms or YYYY-MM-DD) for chronological sorting."""
        if not exp_val:
            return "9999-12-31"
        exp_str = str(exp_val).strip()
        if exp_str.isdigit() and len(exp_str) >= 10:
            try:
                ts = int(exp_str) / (1000.0 if len(exp_str) > 10 else 1.0)
                return datetime.datetime.fromtimestamp(ts, tz=pytz.timezone("Asia/Kolkata")).strftime("%Y-%m-%d")
            except Exception:
                return exp_str
        return exp_str

    def map_front_month_futures(self):
        """Finds the front-month FUTIDX for NIFTY and BANKNIFTY and maps them."""
        if not self.csv_data:
            return

        nifty_futs = []
        banknifty_futs = []
        today_str = datetime.datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%Y-%m-%d")

        reader = csv.DictReader(io.StringIO(self.csv_data))
        for row in reader:
            if row.get("exchange") == "NSE_FO" and row.get("instrument_type") == "FUTIDX":
                name = row.get("name", "").strip().upper()
                exp_iso = self._parse_expiry_sort_key(row.get("expiry", ""))
                if exp_iso < today_str:
                    continue
                row["_exp_iso"] = exp_iso
                if name == "NIFTY":
                    nifty_futs.append(row)
                elif name == "BANKNIFTY":
                    banknifty_futs.append(row)

        if nifty_futs:
            nifty_futs.sort(key=lambda x: x["_exp_iso"])
            front_key = nifty_futs[0].get("instrument_key")
            if front_key:
                self.symbol_to_key["FUT:NIFTY:CURR"] = front_key
                self.key_to_symbol[front_key] = "FUT:NIFTY:CURR"
                self.fut_expiries["NIFTY"] = nifty_futs[0].get("_exp_iso", "")
                logger.info(f"Mapped FUT:NIFTY:CURR -> {front_key} ({nifty_futs[0].get('tradingsymbol')}, exp={self.fut_expiries['NIFTY']})")

        if banknifty_futs:
            banknifty_futs.sort(key=lambda x: x["_exp_iso"])
            front_key = banknifty_futs[0].get("instrument_key")
            if front_key:
                self.symbol_to_key["FUT:BANKNIFTY:CURR"] = front_key
                self.key_to_symbol[front_key] = "FUT:BANKNIFTY:CURR"
                self.fut_expiries["BANKNIFTY"] = banknifty_futs[0].get("_exp_iso", "")
                logger.info(f"Mapped FUT:BANKNIFTY:CURR -> {front_key} ({banknifty_futs[0].get('tradingsymbol')}, exp={self.fut_expiries['BANKNIFTY']})")

    def map_lot_sizes(self):
        """Extracts dynamic lot sizes directly from Upstox CSV."""
        if not self.csv_data:
            return

        nifty_lot = None
        banknifty_lot = None

        reader = csv.DictReader(io.StringIO(self.csv_data))
        for row in reader:
            if row.get("exchange") == "NSE_FO" and row.get("instrument_type") == "OPTIDX":
                name = row.get("name", "").strip().upper()
                if name == "NIFTY" and not nifty_lot:
                    nifty_lot = row.get("lot_size")
                elif name == "BANKNIFTY" and not banknifty_lot:
                    banknifty_lot = row.get("lot_size")
            if nifty_lot and banknifty_lot:
                break

        self.nifty_lot_size = nifty_lot
        self.banknifty_lot_size = banknifty_lot

        if not nifty_lot or not banknifty_lot:
            return

        import redis
        try:
            r = redis.Redis(
                host=settings.REDIS_HOST,
                port=settings.REDIS_PORT,
                db=settings.REDIS_DB,
                decode_responses=True,
                socket_connect_timeout=1.0,
                socket_timeout=1.0,
            )
            r.set("SYSTEM:LOT:NIFTY", nifty_lot)
            r.set("SYSTEM:LOT:BANKNIFTY", banknifty_lot)
            logger.info(f"Dynamically mapped Lot Sizes -> NIFTY: {nifty_lot}, BANKNIFTY: {banknifty_lot}")
        except Exception as e:
            logger.debug(f"Could not sync lot sizes synchronously to Redis: {e}")

    def find_option_instrument_key(self, index_name: str, strike: float, opt_type: str) -> str:
        """Finds nearest non-expired option instrument key using exact underlying name & strike."""
        if not self.csv_data:
            return ""

        search_target = index_name.strip().upper()
        today_str = datetime.datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%Y-%m-%d")

        if not hasattr(self, "_opt_index_cache") or self._opt_index_cache is None or getattr(self, "_opt_index_cache_date", "") != today_str:
            self._opt_index_cache = {}
            self._opt_index_cache_date = today_str
            reader = csv.DictReader(io.StringIO(self.csv_data))
            for row in reader:
                if row.get("exchange") == "NSE_FO" and row.get("instrument_type") == "OPTIDX":
                    nm = row.get("name", "").strip().upper()
                    if nm not in ("NIFTY", "BANKNIFTY"):
                        continue
                    exp_iso = self._parse_expiry_sort_key(row.get("expiry", ""))
                    if exp_iso < today_str:
                        continue
                    try:
                        st = float(row.get("strike", 0))
                    except Exception:
                        continue
                    ot = row.get("option_type", "").strip().upper()
                    self._opt_index_cache.setdefault((nm, st, ot), []).append((exp_iso, row.get("instrument_key", "")))

        candidates = [c for c in self._opt_index_cache.get((search_target, float(strike), opt_type.upper()), []) if c[0] >= today_str]
        if candidates:
            candidates.sort(key=lambda x: x[0])
            exp_iso, front_key = candidates[0]
            if front_key:
                internal_sym = f"OPT:{search_target}:{int(strike)}{opt_type.upper()}"
                self.symbol_to_key[internal_sym] = front_key
                self.key_to_symbol[front_key] = internal_sym
                self.nearest_expiries[search_target] = exp_iso
                self.option_expiries[internal_sym] = exp_iso
                return front_key
        return ""


def _build_tcp_keepalive_sockopt() -> List[Tuple[int, int, int]]:
    """Builds OS-supported TCP keepalive socket options without failing on constrained kernels."""
    opts: List[Tuple[int, int, int]] = []
    candidates: List[Tuple[int, int, int]] = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    if hasattr(socket, "TCP_KEEPIDLE"):
        candidates.append((socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 20))
    if hasattr(socket, "TCP_KEEPINTVL"):
        candidates.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10))
    if hasattr(socket, "TCP_KEEPCNT"):
        candidates.append((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3))
    probe = None
    try:
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        for opt in candidates:
            try:
                probe.setsockopt(*opt)
                opts.append(opt)
            except OSError:
                continue
    except OSError:
        return [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    finally:
        if probe is not None:
            try:
                probe.close()
            except Exception:
                pass
    return opts


class _ManagedMarketDataFeederV3(MarketDataFeederV3):
    """MarketDataFeederV3 with pre-authorized URL support, verified TLS, TCP keepalive, and tracked daemon thread."""

    def __init__(
        self,
        api_client=None,
        instrumentKeys=None,
        mode="full",
        on_open=None,
        on_message=None,
        on_error=None,
        on_close=None,
        on_ping=None,
        authorized_url: str = "",
    ):
        super().__init__(
            api_client=api_client,
            instrumentKeys=list(instrumentKeys or []),
            mode=mode,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        self.on_ping = on_ping
        self.authorized_url = (authorized_url or "").strip()
        self.ws_thread: Optional[threading.Thread] = None

    def connect(self):
        if self.ws and getattr(self.ws, "sock", None):
            return

        ws_url = self.authorized_url or "wss://api.upstox.com/v3/feed/market-data-feed"
        headers: Optional[Dict[str, str]] = None
        if not self.authorized_url:
            oauth = (self.api_client.configuration.auth_settings().get("OAUTH2") or {})
            if oauth.get("value"):
                headers = {"Authorization": oauth["value"]}

        sslopt: Dict[str, Any] = {"cert_reqs": ssl.CERT_REQUIRED}
        try:
            import certifi

            sslopt["ca_certs"] = certifi.where()
        except Exception:
            pass

        self.ws = websocket.WebSocketApp(
            ws_url,
            header=headers,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
            on_ping=self.on_ping,
        )
        sockopt = _build_tcp_keepalive_sockopt()
        self.ws_thread = threading.Thread(
            target=self.ws.run_forever,
            kwargs={"sslopt": sslopt, "sockopt": sockopt},
            daemon=True,
            name="upstox-ws-v3",
        )
        self.ws_thread.start()

    def disconnect(self):
        ws = self.ws
        if ws is None:
            return
        try:
            ws.keep_running = False
        except Exception:
            pass
        try:
            ws.close(status=1000)
        except Exception:
            try:
                ws.close()
            except Exception:
                pass


class _ManagedMarketDataStreamerV3(MarketDataStreamerV3):
    """MarketDataStreamerV3 with SDK auto-reconnect disabled and deterministic single-socket teardown."""

    def __init__(self, api_client=None, instrumentKeys=None, mode="full", authorized_url: str = "", on_ping=None):
        super().__init__(api_client=api_client, instrumentKeys=list(instrumentKeys or []), mode=mode)
        self.authorized_url = (authorized_url or "").strip()
        self._on_ping_cb = on_ping
        # Enforce single coordinator in PrimaryDataNode (SDK default retries 5x at 1s and ignores 403/503).
        self.enable_auto_reconnect = False
        self.retry_count = 0

    def connect(self):
        self.feeder = _ManagedMarketDataFeederV3(
            api_client=self.api_client,
            instrumentKeys=self.instrumentKeys,
            mode=self.mode,
            on_open=self.handle_open,
            on_message=self.handle_message,
            on_error=self.handle_error,
            on_close=self.handle_close,
            on_ping=self.handle_ping,
            authorized_url=self.authorized_url,
        )
        self.feeder.connect()

    def handle_ping(self, ws, data=None):
        if callable(self._on_ping_cb):
            self._on_ping_cb(data)

    def force_close(self, join_timeout: float = 1.0):
        """Stops auto-reconnect, detaches callbacks, closes WebSocket with status 1000, and joins worker thread."""
        self.enable_auto_reconnect = False
        self.disconnect_valid = True
        self.listeners = {event_name: [] for event_name in self.Event.values()}
        feeder = self.feeder
        if feeder is not None:
            try:
                feeder.disconnect()
            except Exception:
                pass
            ws_thread = getattr(feeder, "ws_thread", None)
            if ws_thread and ws_thread.is_alive() and ws_thread is not threading.current_thread():
                ws_thread.join(timeout=join_timeout)


class PrimaryDataNode:
    """
    Connects to the primary broker (Upstox) via WebSocket V3 (`MarketDataStreamerV3`) & REST.
    Streams live tick data (Indices, VIX, Futures, Equities, Option Chain + Greeks) into Redis.
    """

    _IST = pytz.timezone("Asia/Kolkata")

    def __init__(self):
        self.is_running = False
        self.is_connected = False
        self.token_valid = False
        self.rest_valid = False
        self.ws_error = ""
        self.token_manager = TokenManager()
        self.token_manager.nearest_expiries = {}
        self.streamer: Optional[MarketDataStreamerV3] = None
        self.greeks = GreeksEngine()
        self._opt_prev_oi: Dict[str, int] = {}
        self._opt_meta_cache: Dict[str, Dict[str, Any]] = {}
        self._ws_lock = threading.RLock()
        self._connection_gen = 0
        self._connect_in_progress = False
        self._next_ws_attempt_ts = 0.0
        self._consecutive_ws_failures = 0
        self._consecutive_403 = 0
        self._attempt_failure_kind = ""
        self._last_failure_kind = ""
        self._last_ws_open_ts = 0.0
        self._last_ws_msg_ts = 0.0
        self._subscribed_count = 0
        self._token_kind = "analytics" if (getattr(settings, "UPSTOX_ANALYTICS_TOKEN", "") or "").strip() else "oauth"
        self._last_chain_hydrate_ts = 0.0
        self._last_ws_attempt_ts = 0.0
        self._ws_session_date: str = ""
        self._offhours_standby_logged: bool = False
        self._fallback_alert_ts: float = 0.0

        self.configuration = upstox_client.Configuration()
        self.configuration.access_token = settings.UPSTOX_DATA_TOKEN
        self.api_client = upstox_client.ApiClient(self.configuration)

    async def get_dynamic_subscription_list(self) -> List[str]:
        """
        Determines real Nifty & BankNifty ATM strikes dynamically from Upstox or Redis/NSE spot,
        returning deduplicated instrument keys with core indices, futures, and active dynamic heavyweights.
        """
        hw_meta = await redis_db.get_json("SYSTEM:HEAVYWEIGHTS") or {}
        hw_list = hw_meta.get("symbols") or HEAVYWEIGHT_SYMBOLS
        priority_syms = [
            "INDEX:NIFTY50",
            "INDEX:NIFTYBANK",
            "INDEX:NIFTYIT",
            "INDEX:INDIAVIX",
            "FUT:NIFTY:CURR",
            "FUT:BANKNIFTY:CURR",
        ] + [f"EQ:{s}" for s in hw_list]
        instruments = [self.token_manager.symbol_to_key.get(s) for s in priority_syms]
        instruments = [i for i in instruments if i]

        fut_key_map = {
            k: self.token_manager.symbol_to_key.get(sym)
            for k, sym in (("NIFTY50", "FUT:NIFTY:CURR"), ("BANKNIFTY", "FUT:BANKNIFTY:CURR"))
            if self.token_manager.symbol_to_key.get(sym)
        }
        if fut_key_map and not getattr(self, "_fut_keys_cached", False):
            self._fut_keys_cached = True
            await redis_db.set_json("SYSTEM:FUT_KEYS", fut_key_map)

        nifty_ltp = 0.0
        banknifty_ltp = 0.0

        # 1. Try Upstox REST API first using dedicated Data/Analytics Token
        try:
            nifty_key = self.token_manager.symbol_to_key.get("INDEX:NIFTY50")
            banknifty_key = self.token_manager.symbol_to_key.get("INDEX:NIFTYBANK")
            market_api = upstox_client.MarketQuoteApi(self.api_client)
            if nifty_key and banknifty_key and settings.UPSTOX_DATA_TOKEN:
                quote_keys = f"{nifty_key},{banknifty_key}"
                quote_res = await asyncio.to_thread(
                    market_api.get_full_market_quote, symbol=quote_keys, api_version="2.0"
                )
                if quote_res.status == "success" and quote_res.data:
                    self.token_valid = True
                    self.rest_valid = True
                    for k, v in quote_res.data.items():
                        tok = getattr(v, "instrument_token", k)
                        if tok == nifty_key or "Nifty 50" in k:
                            nifty_ltp = getattr(v, "last_price", 0.0) or 0.0
                        elif tok == banknifty_key or "Nifty Bank" in k:
                            banknifty_ltp = getattr(v, "last_price", 0.0) or 0.0
        except Exception as e:
            err_str = str(e)
            if "401" in err_str or "UDAPI100050" in err_str or "Unauthorized" in err_str:
                self.token_valid = False
                logger.warning("Upstox token expired/unauthorized (401). LiveMarketPoller (NSE/Groww/Yahoo) remains active.")
            else:
                logger.error(f"Failed Upstox REST spot check: {e}")

        # 2. Fallback to live cached NSE/Groww spot in Redis if Upstox REST unavailable
        if nifty_ltp <= 0:
            n_cached = await redis_db.get_json("LTP:INDEX:NIFTY50")
            if n_cached:
                nifty_ltp = float(n_cached.get("ltp", 0.0))
        if banknifty_ltp <= 0:
            b_cached = await redis_db.get_json("LTP:INDEX:NIFTYBANK")
            if b_cached:
                banknifty_ltp = float(b_cached.get("ltp", 0.0))

        # 3. Dynamically build ATM ± 20 strikes only when real spot is known
        opt_instruments = []
        if nifty_ltp > 0:
            nifty_atm = int(round(nifty_ltp / 50.0)) * 50
            for step in range(-20, 21):
                strike = nifty_atm + (step * 50)
                opt_instruments.append(self.token_manager.find_option_instrument_key("NIFTY", strike, "CE"))
                opt_instruments.append(self.token_manager.find_option_instrument_key("NIFTY", strike, "PE"))

        if banknifty_ltp > 0:
            banknifty_atm = int(round(banknifty_ltp / 100.0)) * 100
            for step in range(-20, 21):
                strike = banknifty_atm + (step * 100)
                opt_instruments.append(self.token_manager.find_option_instrument_key("BANKNIFTY", strike, "CE"))
                opt_instruments.append(self.token_manager.find_option_instrument_key("BANKNIFTY", strike, "PE"))

        # Persist nearest option & futures expiry metadata for accurate DTE calculation
        for idx_name, exp_iso in getattr(self.token_manager, "nearest_expiries", {}).items():
            await redis_db.set_json(f"SYSTEM:EXPIRY:{idx_name}", {"expiry_date": exp_iso})
        for idx_name, fut_exp_iso in getattr(self.token_manager, "fut_expiries", {}).items():
            if fut_exp_iso:
                await redis_db.set_json(f"SYSTEM:FUT_EXPIRY:{idx_name}", {"expiry_date": fut_exp_iso})

        seen = set()
        ordered = []
        for k in instruments + [o for o in opt_instruments if o]:
            if k not in seen:
                seen.add(k)
                ordered.append(k)

        opt_key_map = {
            sym: ikey for sym, ikey in self.token_manager.symbol_to_key.items() if sym.startswith("OPT:") and ikey
        }
        if opt_key_map:
            await redis_db.set_json("SYSTEM:OPT_KEYS", opt_key_map)

        logger.info(f"Dynamically generated {len(ordered)} Upstox instrument keys.")
        return ordered

    def on_market_data(self, message, gen_id: Optional[int] = None):
        """Callback from Upstox Streamer containing decoded protobuf dictionary."""
        try:
            if not message:
                return
            if gen_id is not None and gen_id != self._connection_gen:
                return
            was_penalized = bool(self._consecutive_403 or self._consecutive_ws_failures or self._last_failure_kind)
            self._last_ws_msg_ts = time.time()
            self._consecutive_ws_failures = 0
            self._consecutive_403 = 0
            self._last_failure_kind = ""
            self.ws_error = ""
            if hasattr(self, "loop") and self.loop.is_running():
                if was_penalized:
                    asyncio.run_coroutine_threadsafe(self._clear_ws_cooldown(), self.loop)
                asyncio.run_coroutine_threadsafe(self.process_tick(message), self.loop)
        except Exception as e:
            logger.error(f"Error handling Upstox market data: {e}")

    def on_ping(self, _data=None, gen_id: Optional[int] = None):
        """Tracks server heartbeat frames so idle connections do not trip stale-tick detection."""
        if gen_id is not None and gen_id != self._connection_gen:
            return
        self._last_ws_msg_ts = time.time()

    @staticmethod
    def _num(val, default=0.0) -> float:
        try:
            return float(val) if val is not None else default
        except Exception:
            return default

    def _merge_option_tick_meta(self, internal_symbol: str, tick: Dict[str, Any]) -> Dict[str, Any]:
        """Preserves rich option chain metadata (bid/ask/oi/prev_oi/greeks/expiry) across sparse WS/REST ticks."""
        if not internal_symbol.startswith("OPT:"):
            return tick
        meta = self._opt_meta_cache.get(internal_symbol) or {}
        if meta:
            for field in (
                "prev_oi",
                "oi",
                "delta_oi",
                "volume",
                "bid",
                "ask",
                "bid_qty",
                "ask_qty",
                "tbq",
                "tsq",
                "bid_ask_spread",
                "iv",
                "delta",
                "gamma",
                "theta",
                "vega",
                "expiry_date",
                "strike_key",
            ):
                cur_val = tick.get(field)
                if (cur_val is None or cur_val == 0 or cur_val == 0.0 or cur_val == "") and meta.get(field):
                    tick[field] = meta[field]
            if not (tick.get("bid_ask") or {}).get("depth") and (meta.get("bid_ask") or {}).get("depth"):
                tick["bid_ask"] = meta["bid_ask"]
        if not tick.get("expiry_date"):
            tick["expiry_date"] = self.token_manager.option_expiries.get(internal_symbol, "")
        if "oi_unit" not in tick:
            tick["oi_unit"] = "shares"
        oi_now = int(self._num(tick.get("oi"), 0))
        prev_now = int(self._num(tick.get("prev_oi"), 0))
        if oi_now > 0 and prev_now > 0:
            tick["delta_oi"] = oi_now - prev_now
        self._opt_meta_cache[internal_symbol] = dict(tick)
        return tick

    def _extract_live_1m_ohlc(self, ohlc_list: list, ltp: float, now_ts: float) -> Dict[str, Any] | None:
        """
        Extracts Upstox V3 live 1m exchange candle ('I1') matching the current minute.
        Upstox `marketOHLC.ohlc` can contain multiple 'I1' items (prior closed minute first,
        current forming minute second); selecting only the latest matching minute prevents
        live ticks in the new minute from overwriting the closed prior 1m bar.
        """
        if not isinstance(ohlc_list, list):
            return None
        cur_min_ts = (int(now_ts) // 60) * 60
        best_bar = None
        best_bts = -1
        for o in ohlc_list:
            if not isinstance(o, dict) or o.get("interval") != "I1":
                continue
            if self._num(o.get("open"), 0.0) <= 0:
                continue
            bts = int(self._num(o.get("ts"), 0))
            if bts > 1_000_000_000_000:
                bts //= 1000
            bts = (bts // 60) * 60 if bts > 0 else cur_min_ts
            if bts > best_bts:
                best_bts = bts
                best_bar = o
        if best_bar is None or best_bts < cur_min_ts:
            return None
        b_o = round(self._num(best_bar.get("open"), ltp), 2)
        b_c = round(self._num(best_bar.get("close"), ltp), 2)
        return {
            "timestamp": best_bts,
            "open": b_o,
            "high": round(max(b_o, b_c, self._num(best_bar.get("high"), ltp)), 2),
            "low": round(min(b_o, b_c, self._num(best_bar.get("low"), ltp)), 2),
            "close": b_c,
            "volume": int(self._num(best_bar.get("vol"), 0)),
        }

    async def process_tick(self, tick: dict):
        """Processes Upstox MarketDataStreamerV3 decoded tick (both marketFF and indexFF) -> Redis."""
        try:
            now_ts = time.time()
            for instrument_key, feed_data in tick.get("feeds", {}).items():
                ffc = feed_data.get("fullFeed") or feed_data.get("ff") or {}
                market_ff = ffc.get("marketFF")
                index_ff = ffc.get("indexFF")
                ltpc_only = feed_data.get("ltpc")

                if not market_ff and not index_ff and not ltpc_only:
                    continue

                internal_symbol = self.token_manager.key_to_symbol.get(instrument_key, instrument_key)

                if index_ff:
                    ltpc = index_ff.get("ltpc", {})
                    ltp = self._num(ltpc.get("ltp"), 0.0)
                    if ltp <= 0.0:
                        continue
                    prev_close = self._num(ltpc.get("cp"), 0.0)
                    ohlc_list = index_ff.get("marketOHLC", {}).get("ohlc", [])
                    daily_ohlc = next((o for o in ohlc_list if o.get("interval") == "1d"), ohlc_list[0] if ohlc_list else {})
                    live_1m_payload = self._extract_live_1m_ohlc(ohlc_list, ltp, now_ts)
                    change = round(ltp - prev_close, 2) if prev_close > 0 else 0.0
                    pct_change = round((change / prev_close) * 100.0, 2) if prev_close > 0 else 0.0

                    standardized_tick = {
                        "symbol": internal_symbol,
                        "ltp": ltp,
                        "close": prev_close,
                        "open": self._num(daily_ohlc.get("open"), ltp),
                        "high": self._num(daily_ohlc.get("high"), ltp),
                        "low": self._num(daily_ohlc.get("low"), ltp),
                        "live_1m": live_1m_payload,
                        "change": change,
                        "pct_change": pct_change,
                        "day_change": change,
                        "day_change_pct": pct_change,
                        "volume": 0,
                        "oi": 0,
                        "vwap": 0.0,
                        "bid_ask": {"depth": []},
                        "source": "upstox_ws",
                        "timestamp": now_ts,
                    }
                elif market_ff:
                    ltpc = market_ff.get("ltpc", {})
                    ltp = self._num(ltpc.get("ltp"), 0.0)
                    if ltp <= 0.0:
                        continue
                    prev_close = self._num(ltpc.get("cp"), 0.0)
                    vol = int(self._num(market_ff.get("vtt"), 0))
                    oi = int(self._num(market_ff.get("oi"), 0))
                    vwap = self._num(market_ff.get("atp") or market_ff.get("vWap"), 0.0)
                    tbq = int(self._num(market_ff.get("tbq"), 0))
                    tsq = int(self._num(market_ff.get("tsq"), 0))
                    raw_iv = self._num(market_ff.get("iv"), 0.0)

                    raw_depth = market_ff.get("marketLevel", {}).get("bidAskQuote", [])
                    norm_depth = []
                    for d in raw_depth:
                        norm_depth.append({
                            "bidP": self._num(d.get("bidP"), 0.0),
                            "bidQ": int(self._num(d.get("bidQ") or d.get("bq"), 0)),
                            "askP": self._num(d.get("askP"), 0.0),
                            "askQ": int(self._num(d.get("askQ") or d.get("aq"), 0)),
                        })

                    best_bid = norm_depth[0]["bidP"] if norm_depth else 0.0
                    best_ask = norm_depth[0]["askP"] if norm_depth else 0.0
                    spread = round(max(0.0, best_ask - best_bid), 2) if (best_bid > 0 and best_ask > 0) else 0.0

                    ohlc_list = market_ff.get("marketOHLC", {}).get("ohlc", [])
                    daily_ohlc = next((o for o in ohlc_list if o.get("interval") == "1d"), ohlc_list[0] if ohlc_list else {})
                    live_1m_payload = self._extract_live_1m_ohlc(ohlc_list, ltp, now_ts)
                    change = round(ltp - prev_close, 2) if prev_close > 0 else 0.0
                    pct_change = round((change / prev_close) * 100.0, 2) if prev_close > 0 else 0.0

                    delta_oi = 0
                    if internal_symbol.startswith("OPT:"):
                        prev_oi = self._opt_prev_oi.get(internal_symbol)
                        if prev_oi is None:
                            cached_opt = await redis_db.get_json(f"LTP:{internal_symbol}")
                            if cached_opt and cached_opt.get("prev_oi"):
                                prev_oi = int(cached_opt.get("prev_oi", 0) or 0)
                                self._opt_prev_oi[internal_symbol] = prev_oi
                            elif cached_opt and cached_opt.get("delta_oi"):
                                delta_oi = int(cached_opt.get("delta_oi", 0) or 0)
                        if prev_oi is not None and oi > 0:
                            delta_oi = int(oi - prev_oi)

                    imbalance = round(tbq / tsq, 2) if (tbq > 0 and tsq > 0) else 1.0

                    standardized_tick = {
                        "symbol": internal_symbol,
                        "ltp": ltp,
                        "close": prev_close,
                        "open": self._num(daily_ohlc.get("open"), ltp),
                        "high": self._num(daily_ohlc.get("high"), ltp),
                        "low": self._num(daily_ohlc.get("low"), ltp),
                        "live_1m": live_1m_payload,
                        "change": change,
                        "pct_change": pct_change,
                        "day_change": change,
                        "day_change_pct": pct_change,
                        "volume": vol,
                        "oi": oi,
                        "delta_oi": delta_oi,
                        "vwap": vwap,
                        "tbq": tbq,
                        "tsq": tsq,
                        "imbalance": imbalance,
                        "bid": best_bid,
                        "ask": best_ask,
                        "bid_ask_spread": spread,
                        "bid_ask": {"depth": norm_depth},
                        "expiry_date": (
                            self.token_manager.option_expiries.get(internal_symbol, "")
                            if internal_symbol.startswith("OPT:")
                            else (
                                self.token_manager.fut_expiries.get(
                                    "NIFTY" if internal_symbol == "FUT:NIFTY:CURR" else "BANKNIFTY", ""
                                )
                                if internal_symbol.startswith("FUT:")
                                else ""
                            )
                        ),
                        "oi_unit": "shares",
                        "source": "upstox_ws",
                        "timestamp": now_ts,
                    }

                    if internal_symbol.startswith("EQ:") and tbq > 0 and tsq > 0:
                        await redis_db.set_json(f"METRIC:IMBALANCE:{internal_symbol}", {"ratio": imbalance})

                    # If Upstox provides native OptionGreeks, persist directly too
                    upstox_greeks = market_ff.get("optionGreeks")
                    if upstox_greeks and internal_symbol.startswith("OPT:"):
                        g_payload = {
                            "iv": round(raw_iv * 100 if 0 < raw_iv < 3 else raw_iv, 2),
                            "delta": round(self._num(upstox_greeks.get("delta")), 4),
                            "gamma": round(self._num(upstox_greeks.get("gamma")), 4),
                            "theta": round(self._num(upstox_greeks.get("theta")), 2),
                            "vega": round(self._num(upstox_greeks.get("vega")), 2),
                            "rho": round(self._num(upstox_greeks.get("rho")), 2),
                            "source": "upstox_ws",
                        }
                        await redis_db.set_json(f"GREEKS:{internal_symbol}", g_payload)
                else:
                    ltp = self._num(ltpc_only.get("ltp"), 0.0)
                    if ltp <= 0.0:
                        continue
                    prev_close = self._num(ltpc_only.get("cp"), 0.0)
                    standardized_tick = {
                        "symbol": internal_symbol,
                        "ltp": ltp,
                        "close": prev_close,
                        "change": round(ltp - prev_close, 2) if prev_close > 0 else 0.0,
                        "pct_change": round(((ltp - prev_close) / prev_close) * 100.0, 2) if prev_close > 0 else 0.0,
                        "volume": 0,
                        "oi": 0,
                        "vwap": 0.0,
                        "bid_ask": {"depth": []},
                        "source": "upstox_ws",
                        "timestamp": now_ts,
                    }

                standardized_tick = self._merge_option_tick_meta(internal_symbol, standardized_tick)
                opt_ttl = 7200 if internal_symbol.startswith("OPT:") else None
                await redis_db.set_json(f"LTP:{internal_symbol}", standardized_tick, expire=opt_ttl)
                await redis_db.publish_message("TICK_STREAM", standardized_tick)
        except Exception as e:
            logger.error(f"Tick processing error: {e}")

    @staticmethod
    def _classify_ws_error(error_text: str) -> str:
        """Maps WebSocket/authorize errors into deterministic recovery buckets."""
        low = str(error_text or "").lower()
        if "udapi100058" in low or "segment" in low:
            return "SEGMENT_BLOCKED"
        if "401" in low or "unauthorized" in low or "udapi100050" in low:
            return "AUTH_401"
        if "503" in low or "502" in low or "maintenance" in low or "service unavailable" in low or "bad gateway" in low:
            return "MAINTENANCE_503"
        if "429" in low or "too many" in low or "udapi10005" in low:
            return "RATE_LIMIT_429"
        if "403" in low or "forbidden" in low:
            return "FORBIDDEN_403"
        return "TRANSIENT_DROP"

    @classmethod
    def _seconds_until_maintenance_clear(cls, now_ist: Optional[datetime.datetime] = None) -> float:
        """Returns remaining wait (seconds) during Upstox's daily ~05:00-05:05 IST WS maintenance window."""
        cur = datetime.datetime.now(cls._IST) if now_ist is None else (
            cls._IST.localize(now_ist) if now_ist.tzinfo is None else now_ist.astimezone(cls._IST)
        )
        secs = cur.hour * 3600 + cur.minute * 60 + cur.second
        start_secs = 4 * 3600 + 59 * 60 + 30
        clear_secs = 5 * 3600 + 5 * 60 + 35
        if start_secs <= secs < clear_secs:
            return float(clear_secs - secs)
        return 0.0

    # Escalating active-market backoff on HTTP 403/429 (2m -> 5m -> 10m -> 15m -> 30m) so repeated
    # probes do not reset Upstox's gateway 403 timeout while REST/NSE/Groww fallbacks keep streaming.
    _FORBIDDEN_403_ACTIVE_SCHEDULE = (120.0, 300.0, 600.0, 900.0, 1800.0)

    @classmethod
    def _today_ist_iso(cls, now_ist: Optional[datetime.datetime] = None) -> str:
        cur = datetime.datetime.now(cls._IST) if now_ist is None else (
            cls._IST.localize(now_ist) if now_ist.tzinfo is None else now_ist.astimezone(cls._IST)
        )
        return cur.date().isoformat()

    @staticmethod
    def _token_fingerprint(token: str) -> str:
        return hashlib.sha256((token or "").encode("utf-8")).hexdigest()[:12]

    @classmethod
    def _compute_reconnect_delay_s(
        cls,
        failure_kind: str,
        consecutive_failures: int,
        consecutive_403: int,
        is_active_win: bool,
        secs_to_active: float,
        now_ist: Optional[datetime.datetime] = None,
    ) -> float:
        """
        Computes non-overlapping backoff intervals aligned with Upstox's 2-connection,
        403 cooldown, and trading-hours boundaries (active requests ONLY 08:30-15:45 IST).
        """
        if not is_active_win:
            if secs_to_active > 0:
                if failure_kind == "MAINTENANCE_503":
                    return max(330.0, float(secs_to_active))
                return float(secs_to_active)
            return 1800.0

        maint_wait = cls._seconds_until_maintenance_clear(now_ist)
        if failure_kind == "AUTH_401":
            return 300.0
        if failure_kind == "SEGMENT_BLOCKED":
            return 600.0
        if failure_kind == "MAINTENANCE_503":
            return max(330.0, maint_wait)
        if failure_kind in ("FORBIDDEN_403", "RATE_LIMIT_429"):
            if maint_wait > 0:
                return maint_wait
            lvl = max(0, min(len(cls._FORBIDDEN_403_ACTIVE_SCHEDULE) - 1, int(consecutive_403) - 1))
            return float(cls._FORBIDDEN_403_ACTIVE_SCHEDULE[lvl])
        # TRANSIENT_DROP: always allow >=5s before re-handshaking so Upstox closes the dropped socket slot.
        if maint_wait > 0:
            return maint_wait
        step = max(0, int(consecutive_failures) - 1)
        return float(min(60.0, 5.0 * (2 ** min(4, step))))

    def _schedule_status_sync(self):
        """Triggers non-blocking Redis status sync from either WS callbacks or asyncio tasks."""
        if hasattr(self, "loop") and self.loop.is_running():
            asyncio.run_coroutine_threadsafe(self._sync_status_to_redis(), self.loop)

    async def _persist_ws_cooldown(self):
        """Persists active 403/backoff state in Redis so container restarts respect Upstox's timeout."""
        try:
            now_ts = time.time()
            if (
                not self.is_connected
                and self._last_failure_kind not in ("", "OFF_HOURS_STANDBY")
                and (self._consecutive_403 > 0 or self._next_ws_attempt_ts > now_ts)
            ):
                await redis_db.set_json(
                    "SYSTEM:UPSTOX_WS_COOLDOWN",
                    {
                        "date": self._today_ist_iso(),
                        "token_hash": self._token_fingerprint(settings.UPSTOX_DATA_TOKEN),
                        "consecutive_403": self._consecutive_403,
                        "consecutive_ws_failures": self._consecutive_ws_failures,
                        "next_attempt_ts": self._next_ws_attempt_ts,
                        "failure_kind": self._last_failure_kind,
                        "ws_error": self.ws_error,
                    },
                    expire=86400,
                )
        except Exception:
            pass

    async def _clear_ws_cooldown(self):
        """Clears persisted WS cooldown once live ticks arrive or at new-day reset."""
        try:
            await redis_db.set_json("SYSTEM:UPSTOX_WS_COOLDOWN", {}, expire=60)
        except Exception:
            pass

    async def _restore_ws_cooldown(self):
        """Restores today's active 403/rate-limit cooldown on restart for the same token."""
        try:
            doc = await redis_db.get_json("SYSTEM:UPSTOX_WS_COOLDOWN")
            if not isinstance(doc, dict) or not doc:
                return
            today_iso = self._today_ist_iso()
            cur_hash = self._token_fingerprint(settings.UPSTOX_DATA_TOKEN)
            if doc.get("date") != today_iso or doc.get("token_hash") != cur_hash:
                await self._clear_ws_cooldown()
                return
            next_ts = float(doc.get("next_attempt_ts") or 0.0)
            now_ts = time.time()
            if next_ts > now_ts:
                with self._ws_lock:
                    self._consecutive_403 = max(self._consecutive_403, int(doc.get("consecutive_403") or 0))
                    self._consecutive_ws_failures = max(
                        self._consecutive_ws_failures, int(doc.get("consecutive_ws_failures") or 0)
                    )
                    self._next_ws_attempt_ts = max(self._next_ws_attempt_ts, next_ts)
                    self._last_failure_kind = str(doc.get("failure_kind") or self._last_failure_kind)
                    if doc.get("ws_error"):
                        self.ws_error = str(doc["ws_error"])[:220]
                logger.info(
                    f"Restored active Upstox WS cooldown ({self._last_failure_kind}, "
                    f"next retry in {round(next_ts - now_ts, 1)}s); Upstox REST + Groww + NSE feeds remain active."
                )
        except Exception:
            pass

    def _enter_offhours_standby(self, secs_to_active: float) -> float:
        """Parks Upstox WS cleanly outside 08:30-15:45 IST without triggering /authorize or 403 churn."""
        now_ts = time.time()
        wait_s = max(1.0, float(secs_to_active)) if float(secs_to_active or 0.0) > 0 else 60.0
        with self._ws_lock:
            self.is_connected = False
            self._connect_in_progress = False
            self._attempt_failure_kind = ""
            self._last_failure_kind = "OFF_HOURS_STANDBY"
            self.ws_error = "Standby outside 08:30-15:45 IST (next WS attempt 08:30 IST)"
            self._next_ws_attempt_ts = max(self._next_ws_attempt_ts, now_ts + wait_s)
        if not self._offhours_standby_logged:
            self._offhours_standby_logged = True
            logger.info(
                f"Upstox WebSocket in off-hours standby (requests only 08:30-15:45 IST; "
                f"next session check in {round(wait_s / 60.0, 1)}m). Existing REST/Groww/NSE feeds remain active."
            )
        return wait_s

    async def _sync_status_to_redis(self):
        """Writes accurate Upstox WS & REST state into SYSTEM:UPSTOX_STATUS."""
        now_ts = time.time()
        retry_in_s = round(max(0.0, self._next_ws_attempt_ts - now_ts), 1) if not self.is_connected else 0.0
        await redis_db.set_json(
            "SYSTEM:UPSTOX_STATUS",
            {
                "connected": self.is_connected,
                "token_valid": bool(self.token_valid or self.rest_valid),
                "rest_valid": self.rest_valid,
                "ws_error": self.ws_error or None,
                "failure_kind": (self._last_failure_kind or None) if not self.is_connected else None,
                "retry_in_s": retry_in_s,
                "fallback_feed": "UPSTOX_WS" if self.is_connected else "UPSTOX_REST + GROWW + NSE",
                "token_type": self._token_kind,
                "instruments": self._subscribed_count,
            },
        )
        await self._persist_ws_cooldown()

    def _record_failure_and_backoff(self, error_text: str, failure_kind: str, from_close: bool = False):
        """Updates error counters and computes the single unified next retry timestamp."""
        now_ts = time.time()
        prev_open_ts = self._last_ws_open_ts
        with self._ws_lock:
            self.is_connected = False
            self._connect_in_progress = False
            if error_text:
                self.ws_error = str(error_text)[:220]
            if failure_kind == "AUTH_401":
                self.token_valid = False
            self._last_failure_kind = failure_kind

            if from_close and failure_kind == "TRANSIENT_DROP" and prev_open_ts > 0 and (now_ts - prev_open_ts) >= 30.0:
                self._consecutive_ws_failures = 1
                self._consecutive_403 = 0
            else:
                self._consecutive_ws_failures += 1
                if failure_kind in ("FORBIDDEN_403", "RATE_LIMIT_429"):
                    self._consecutive_403 += 1

            from strategy_engine.state_builder import get_active_market_window_status

            is_active_win, secs_to_active = get_active_market_window_status()
            delay_s = self._compute_reconnect_delay_s(
                failure_kind=failure_kind,
                consecutive_failures=self._consecutive_ws_failures,
                consecutive_403=self._consecutive_403,
                is_active_win=is_active_win,
                secs_to_active=secs_to_active,
            )
            self._next_ws_attempt_ts = max(self._next_ws_attempt_ts, now_ts + delay_s)
        return delay_s

    def _teardown_streamer(self):
        """Stops any active MarketDataStreamerV3 cleanly so Upstox does not retain zombie connections."""
        with self._ws_lock:
            self._connection_gen += 1
            streamer = self.streamer
            self.streamer = None
        if streamer is None:
            return
        force_fn = getattr(streamer, "force_close", None)
        if callable(force_fn):
            try:
                force_fn(join_timeout=1.0)
                return
            except Exception:
                pass
        try:
            streamer.enable_auto_reconnect = False
            streamer.disconnect_valid = True
            if hasattr(streamer, "listeners") and isinstance(streamer.listeners, dict):
                streamer.listeners = {k: [] for k in streamer.listeners}
            streamer.disconnect()
        except Exception:
            pass

    def on_open(self, gen_id: Optional[int] = None):
        with self._ws_lock:
            if gen_id is not None and gen_id != self._connection_gen:
                return
            now_ts = time.time()
            self.is_connected = True
            self.token_valid = True
            self.ws_error = ""
            self._attempt_failure_kind = ""
            self._last_failure_kind = ""
            self._connect_in_progress = False
            self._next_ws_attempt_ts = 0.0
            self._last_ws_open_ts = now_ts
            self._last_ws_msg_ts = now_ts
        logger.info("Upstox WebSocket V3 CONNECTED.")
        self._schedule_status_sync()

    def on_close(self, code, reason, gen_id: Optional[int] = None):
        with self._ws_lock:
            if gen_id is not None and gen_id != self._connection_gen:
                return
            if not self.is_running:
                self.is_connected = False
                self._connect_in_progress = False
                return
            failure_kind = self._attempt_failure_kind or self._classify_ws_error(self.ws_error)
            self._attempt_failure_kind = ""
        delay_s = self._record_failure_and_backoff("", failure_kind, from_close=True)
        logger.warning(
            f"Upstox WebSocket CLOSED: {code} - {reason} (kind={failure_kind}, next_retry={round(delay_s, 1)}s)"
        )
        self._schedule_status_sync()

    def on_error(self, error, gen_id: Optional[int] = None):
        err_str = str(error)
        failure_kind = self._classify_ws_error(err_str)
        with self._ws_lock:
            if gen_id is not None and gen_id != self._connection_gen:
                return
            self.ws_error = err_str[:220]
            self._attempt_failure_kind = failure_kind
            if failure_kind == "AUTH_401":
                self.token_valid = False
                self.is_connected = False
            elif failure_kind == "SEGMENT_BLOCKED":
                self.is_connected = False

        if failure_kind == "SEGMENT_BLOCKED":
            logger.warning(
                "Upstox WebSocket blocked (UDAPI100058: no active segment on Upstox account); Upstox REST + Groww real-time polling remains active."
            )
        elif failure_kind == "AUTH_401":
            logger.warning("Upstox WebSocket rejected token (401 Unauthorized). Run upstox_auth.py to refresh daily token.")
        elif failure_kind in ("FORBIDDEN_403", "RATE_LIMIT_429"):
            logger.warning(
                f"Upstox WebSocket handshake rejected ({failure_kind}: {err_str[:160]}). "
                "Backing off cleanly to respect Upstox's 2-connection limit and clear gateway cooldown."
            )
        elif failure_kind == "MAINTENANCE_503":
            logger.info(f"Upstox WebSocket in maintenance window ({err_str[:140]}). Pausing until maintenance completes.")
        else:
            logger.error(f"Upstox WebSocket ERROR: {error}")
        self._schedule_status_sync()

    async def listen_for_subscriptions(self):
        """Listens on Redis for dynamic subscription updates with automatic Pub/Sub reconnect."""
        logger.info("Primary Node listening for dynamic subscription updates.")
        while self.is_running:
            pubsub = redis_db.get_subscriber()
            if not pubsub:
                await asyncio.sleep(2.0)
                continue
            try:
                await pubsub.subscribe("SUBSCRIPTION_UPDATES")
                async for message in pubsub.listen():
                    if not self.is_running:
                        break
                    if message.get("type") == "message":
                        try:
                            data = json.loads(message["data"])
                            new_tokens = data.get("tokens", [])
                            with self._ws_lock:
                                active_streamer = self.streamer
                                connected = self.is_connected
                            if new_tokens and active_streamer and connected:
                                await asyncio.to_thread(active_streamer.subscribe, new_tokens, "full")
                        except Exception as e:
                            logger.error(f"Error parsing subscription update: {e}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if self.is_running:
                    logger.debug(f"Subscription listener reconnecting ({e})...")
                    await asyncio.sleep(2.0)
            finally:
                close_fn = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
                if close_fn:
                    try:
                        res = close_fn()
                        if asyncio.iscoroutine(res):
                            await res
                    except Exception:
                        pass

    async def _authorize_ws_url(self, token: str) -> Tuple[str, str, str]:
        """Requests a single-use authorized WSS URL via Upstox V3 /authorize, surfacing explicit API errors."""
        if not token:
            return "AUTH_401", "", "Missing UPSTOX_DATA_TOKEN"
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(
                    "https://api.upstox.com/v3/feed/market-data-feed/authorize",
                    headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
                )
            if resp.status_code == 200:
                payload = resp.json() if resp.content else {}
                uri = ((payload.get("data") or {}).get("authorized_redirect_uri") or "").strip()
                if uri:
                    return "OK", uri, ""
                return "TRANSIENT_DROP", "", "Authorize HTTP 200 missing authorized_redirect_uri"

            err_msg = f"Authorize HTTP {resp.status_code}"
            try:
                err_json = resp.json()
                errs = err_json.get("errors") if isinstance(err_json, dict) else None
                if isinstance(errs, list) and errs:
                    code = errs[0].get("errorCode") or errs[0].get("error_code") or ""
                    msg = errs[0].get("message") or ""
                    err_msg = f"Authorize HTTP {resp.status_code} ({code}): {msg}".strip()
            except Exception:
                body = (resp.text or "").strip()[:140]
                if body:
                    err_msg = f"Authorize HTTP {resp.status_code}: {body}"
            return self._classify_ws_error(err_msg), "", err_msg
        except Exception as e:
            return "TRANSIENT_DROP", "", f"Authorize network error: {e}"

    def start_streamer_thread(self, instrument_keys: List[str], authorized_url: str = ""):
        """Tears down any prior streamer and starts exactly one MarketDataStreamerV3 connection."""
        with self._ws_lock:
            self._last_ws_attempt_ts = time.time()
            self._attempt_failure_kind = ""
            old_streamer = self.streamer
            self.streamer = None
            self._connection_gen += 1
            gen_id = self._connection_gen

        if old_streamer is not None:
            force_fn = getattr(old_streamer, "force_close", None)
            if callable(force_fn):
                try:
                    force_fn(join_timeout=1.0)
                except Exception:
                    pass
            else:
                try:
                    old_streamer.enable_auto_reconnect = False
                    old_streamer.disconnect_valid = True
                    old_streamer.disconnect()
                except Exception:
                    pass

        try:
            streamer = _ManagedMarketDataStreamerV3(
                api_client=self.api_client,
                instrumentKeys=instrument_keys,
                mode="full",
                authorized_url=authorized_url,
                on_ping=lambda data=None, g=gen_id: self.on_ping(data, gen_id=g),
            )
            streamer.auto_reconnect(False)
            streamer.on("open", lambda g=gen_id: self.on_open(gen_id=g))
            streamer.on("message", lambda msg, g=gen_id: self.on_market_data(msg, gen_id=g))
            streamer.on("error", lambda err, g=gen_id: self.on_error(err, gen_id=g))
            streamer.on("close", lambda code, reason, g=gen_id: self.on_close(code, reason, gen_id=g))
            with self._ws_lock:
                if gen_id != self._connection_gen or not self.is_running:
                    streamer.force_close(join_timeout=0.5)
                    return
                self.streamer = streamer
            streamer.connect()
        except Exception as e:
            kind = self._classify_ws_error(str(e))
            self._record_failure_and_backoff(str(e), kind, from_close=False)
            logger.error(f"Failed to start Upstox Streamer: {e}")
            self._schedule_status_sync()

    async def _connect_ws_once(self, instrument_keys: List[str]):
        """Acquires a fresh pre-authorized WSS URI and starts one clean WebSocket connection (08:30-15:45 IST only)."""
        if not instrument_keys or not self.is_running:
            return
        from strategy_engine.state_builder import get_active_market_window_status

        is_active_win, secs_to_active = get_active_market_window_status()
        if not is_active_win:
            self._enter_offhours_standby(secs_to_active)
            await self._sync_status_to_redis()
            return

        with self._ws_lock:
            if self.is_connected or self._connect_in_progress:
                return
            self._connect_in_progress = True
            self._last_ws_attempt_ts = time.time()
            self._offhours_standby_logged = False

        token = settings.UPSTOX_DATA_TOKEN
        self.configuration.access_token = token
        self._token_kind = "analytics" if (getattr(settings, "UPSTOX_ANALYTICS_TOKEN", "") or "").strip() else "oauth"
        self._subscribed_count = len(instrument_keys)

        status_kind, ws_url, err_detail = await self._authorize_ws_url(token)
        if status_kind != "OK" or not ws_url:
            delay_s = self._record_failure_and_backoff(err_detail, status_kind, from_close=False)
            logger.warning(
                f"Upstox WS authorize deferred ({status_kind}): {err_detail} — "
                f"next retry in {round(delay_s, 1)}s (using Upstox REST + Groww + NSE fallback)."
            )
            await self._sync_status_to_redis()
            await self.trigger_fallback()
            return

        await asyncio.to_thread(self.start_streamer_thread, instrument_keys, ws_url)

    def _fetch_upstox_option_chain_sync(self, token: str, idx_name: str, inst_key: str) -> Dict[str, Any]:
        """Fetches Upstox /v2/option/contract + /v2/option/chain for nearest active expiry."""
        out: Dict[str, Any] = {"expiry": None, "rows": []}
        try:
            headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
            today_str = datetime.datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%Y-%m-%d")
            with httpx.Client(timeout=10.0) as client:
                r_c = client.get(
                    "https://api.upstox.com/v2/option/contract",
                    headers=headers,
                    params={"instrument_key": inst_key},
                )
                if r_c.status_code != 200:
                    return out
                expiries = sorted({
                    str(row.get("expiry"))
                    for row in (r_c.json().get("data") or [])
                    if isinstance(row, dict) and row.get("expiry") and str(row.get("expiry")) >= today_str
                })
                if not expiries:
                    return out
                nearest_exp = expiries[0]
                out["expiry"] = nearest_exp
                r_oc = client.get(
                    "https://api.upstox.com/v2/option/chain",
                    headers=headers,
                    params={"instrument_key": inst_key, "expiry_date": nearest_exp},
                )
                if r_oc.status_code == 200:
                    out["rows"] = r_oc.json().get("data") or []
        except Exception as e:
            logger.debug(f"Upstox option chain REST fetch notice ({idx_name}): {e}")
        return out

    async def _hydrate_upstox_option_chain(self):
        """Populates ATM ± 20 option prev_oi, delta_oi, Bid/Ask, and native Greeks from Upstox Option Chain API."""
        token = settings.UPSTOX_DATA_TOKEN
        if not token:
            return
        targets = (
            ("NIFTY", "NIFTY50", self.token_manager.symbol_to_key.get("INDEX:NIFTY50", "NSE_INDEX|Nifty 50"), 50),
            ("BANKNIFTY", "BANKNIFTY", self.token_manager.symbol_to_key.get("INDEX:NIFTYBANK", "NSE_INDEX|Nifty Bank"), 100),
        )
        for idx_name, metric_key, idx_key, step in targets:
            oc = await asyncio.to_thread(self._fetch_upstox_option_chain_sync, token, idx_name, idx_key)
            rows = oc.get("rows") or []
            if not rows:
                continue
            if oc.get("expiry"):
                await redis_db.set_json(f"SYSTEM:EXPIRY:{idx_name}", {"expiry_date": oc["expiry"]})
            spot_px = 0.0
            for r in rows:
                if r.get("underlying_spot_price"):
                    spot_px = float(r["underlying_spot_price"])
                    break
            if spot_px <= 0:
                cached_spot = await redis_db.get_json(f"LTP:INDEX:{metric_key}")
                spot_px = float((cached_spot or {}).get("ltp", 0.0) or 0.0)
            atm = int(round((spot_px or 25850) / step)) * step
            min_s = (spot_px * 0.94) if spot_px > 0 else (atm - (20 * step))
            max_s = (spot_px * 1.06) if spot_px > 0 else (atm + (20 * step))
            now_ts = time.time()

            existing_keys: list[str] = []
            for row in rows:
                strike = float(row.get("strike_price", 0) or 0)
                if min_s <= strike <= max_s:
                    existing_keys.append(f"LTP:OPT:{idx_name}:{int(strike)}CE")
                    existing_keys.append(f"LTP:OPT:{idx_name}:{int(strike)}PE")
            existing_docs = await redis_db.mget_json(existing_keys) if existing_keys else []
            existing_map = {k: d for k, d in zip(existing_keys, existing_docs) if isinstance(d, dict)}

            for row in rows:
                strike = float(row.get("strike_price", 0) or 0)
                if strike < min_s or strike > max_s:
                    continue
                for leg_field, opt_type in (("call_options", "CE"), ("put_options", "PE")):
                    leg = row.get(leg_field)
                    if not isinstance(leg, dict):
                        continue
                    md = leg.get("market_data") or {}
                    gk = leg.get("option_greeks") or {}
                    internal_sym = f"OPT:{idx_name}:{int(strike)}{opt_type}"
                    redis_k = f"LTP:{internal_sym}"
                    prev_cached = existing_map.get(redis_k) or {}
                    oi = int(self._num(md.get("oi"), 0))
                    prev_oi = int(self._num(md.get("prev_oi"), 0))
                    self._opt_prev_oi[internal_sym] = prev_oi
                    delta_oi = oi - prev_oi
                    bid_p = self._num(md.get("bid_price"), 0.0)
                    ask_p = self._num(md.get("ask_price"), 0.0)
                    bid_q = int(self._num(md.get("bid_qty"), 0))
                    ask_q = int(self._num(md.get("ask_qty"), 0))
                    ltp = self._num(md.get("ltp"), 0.0)
                    spread = round(max(0.0, ask_p - bid_p), 2) if (bid_p > 0 and ask_p > 0) else 0.0
                    tbq_val = int(prev_cached.get("tbq") or 0) or bid_q
                    tsq_val = int(prev_cached.get("tsq") or 0) or ask_q

                    opt_doc = {
                        "symbol": internal_sym,
                        "strike_key": f"{int(strike)}{opt_type}",
                        "ltp": round(ltp, 2),
                        "close": self._num(md.get("close_price"), ltp),
                        "volume": int(self._num(md.get("volume"), 0)),
                        "oi": oi,
                        "prev_oi": prev_oi,
                        "delta_oi": delta_oi,
                        "bid": bid_p,
                        "ask": ask_p,
                        "bid_qty": bid_q,
                        "ask_qty": ask_q,
                        "tbq": tbq_val,
                        "tsq": tsq_val,
                        "bid_ask_spread": spread,
                        "bid_ask": {"depth": [{"bidP": bid_p, "bidQ": bid_q, "askP": ask_p, "askQ": ask_q}]},
                        "iv": round(self._num(gk.get("iv"), 0.0), 2),
                        "delta": round(self._num(gk.get("delta"), 0.0), 4),
                        "gamma": round(self._num(gk.get("gamma"), 0.0), 5),
                        "theta": round(self._num(gk.get("theta"), 0.0), 2),
                        "vega": round(self._num(gk.get("vega"), 0.0), 2),
                        "expiry_date": oc.get("expiry", ""),
                        "oi_unit": "shares",
                        "source": "upstox_rest",
                        "timestamp": now_ts,
                    }
                    self._opt_meta_cache[internal_sym] = dict(opt_doc)
                    await redis_db.set_json(redis_k, opt_doc, expire=7200)
                    if gk:
                        await redis_db.set_json(
                            f"GREEKS:{internal_sym}",
                            {
                                "iv": round(self._num(gk.get("iv"), 0.0), 2),
                                "delta": round(self._num(gk.get("delta"), 0.0), 4),
                                "gamma": round(self._num(gk.get("gamma"), 0.0), 5),
                                "theta": round(self._num(gk.get("theta"), 0.0), 2),
                                "vega": round(self._num(gk.get("vega"), 0.0), 2),
                                "source": "upstox_chain",
                            },
                            expire=7200,
                        )

            await self.greeks.calculate_pcr(f"INDEX:{metric_key}")
            await self.greeks.calculate_max_pain(f"INDEX:{metric_key}")
            await self.greeks.calculate_gex(f"INDEX:{metric_key}")
        await self.greeks.purge_stale_option_keys()
        self._last_chain_hydrate_ts = time.time()

    async def run(self):
        """Main entry point for Upstox Primary Data Node (powered by 1-year Analytics Token)."""
        self.is_running = True
        self.loop = asyncio.get_running_loop()
        try:
            data_token = settings.UPSTOX_DATA_TOKEN
            if not data_token:
                logger.warning("UPSTOX_ANALYTICS_TOKEN / UPSTOX_ACCESS_TOKEN missing. Running on NSE/Groww/Yahoo Real-Time Poller.")
                await redis_db.set_json("SYSTEM:UPSTOX_STATUS", {"connected": False, "token_valid": False, "reason": "NO_TOKEN"})
                return

            logger.info("Initializing Upstox Primary Live Data Feed (Analytics/Market Stream V3)...")
            await asyncio.to_thread(self.token_manager.fetch_master)

            instrument_keys = await self.get_dynamic_subscription_list()
            if not self.token_valid:
                await redis_db.set_json(
                    "SYSTEM:UPSTOX_STATUS",
                    {"connected": False, "token_valid": False, "reason": "TOKEN_EXPIRED_401"},
                )
                return

            self._token_kind = "analytics" if (getattr(settings, "UPSTOX_ANALYTICS_TOKEN", "") or "").strip() else "oauth"
            self._subscribed_count = len(instrument_keys)
            await self._sync_status_to_redis()

            # Hydrate full Option Chain prev_oi, delta_oi & Greeks natively from Upstox
            await self._hydrate_upstox_option_chain()

            # Batch initial REST quotes cleanly across indices, futures & all 27 heavyweights
            try:
                market_api = upstox_client.MarketQuoteApi(self.api_client)
                now_ts = time.time()
                for idx in range(0, len(instrument_keys), 50):
                    batch = instrument_keys[idx : idx + 50]
                    quote_keys = ",".join(batch)
                    quote_res = await asyncio.to_thread(
                        market_api.get_full_market_quote, symbol=quote_keys, api_version="2.0"
                    )
                    if quote_res.status == "success" and quote_res.data:
                        for key, details in quote_res.data.items():
                            token = getattr(details, "instrument_token", key)
                            internal_symbol = self.token_manager.key_to_symbol.get(token, token)
                            ltp = self._num(getattr(details, "last_price", 0.0))
                            ohlc = getattr(details, "ohlc", None)
                            ohlc_close = self._num(getattr(ohlc, "close", 0.0) if ohlc else 0.0)
                            net_chg_raw = getattr(details, "net_change", None)
                            if net_chg_raw is not None and ltp > 0:
                                change = self._num(net_chg_raw, 0.0)
                                prev_close = round(ltp - change, 2) if abs(ltp - change) > 0 else ohlc_close
                            else:
                                prev_close = ohlc_close
                                change = (ltp - prev_close) if prev_close > 0 else 0.0
                            vol = int(self._num(getattr(details, "volume", 0)))
                            oi = int(self._num(getattr(details, "oi", 0)))
                            avg_p = self._num(getattr(details, "average_price", 0.0))
                            pct_change = round((change / prev_close) * 100.0, 2) if prev_close > 0 else 0.0
                            tbq = int(self._num(getattr(details, "total_buy_quantity", 0)))
                            tsq = int(self._num(getattr(details, "total_sell_quantity", 0)))
                            imb = round(tbq / tsq, 2) if (tbq > 0 and tsq > 0) else 1.0

                            standardized_tick = {
                                "symbol": internal_symbol,
                                "ltp": ltp,
                                "close": prev_close,
                                "open": self._num(getattr(ohlc, "open", ltp) if ohlc else ltp),
                                "high": self._num(getattr(ohlc, "high", ltp) if ohlc else ltp),
                                "low": self._num(getattr(ohlc, "low", ltp) if ohlc else ltp),
                                "change": round(change, 2),
                                "pct_change": pct_change,
                                "day_change": round(change, 2),
                                "day_change_pct": pct_change,
                                "volume": vol,
                                "oi": oi,
                                "delta_oi": (oi - self._opt_prev_oi[internal_symbol]) if internal_symbol in self._opt_prev_oi else 0,
                                "vwap": avg_p,
                                "tbq": tbq,
                                "tsq": tsq,
                                "imbalance": imb,
                                "bid_ask": {"depth": []},
                                "source": "upstox_rest",
                                "timestamp": now_ts,
                            }
                            standardized_tick = self._merge_option_tick_meta(internal_symbol, standardized_tick)
                            await redis_db.set_json(
                                f"LTP:{internal_symbol}",
                                standardized_tick,
                                expire=7200 if internal_symbol.startswith("OPT:") else None,
                            )
                            if internal_symbol.startswith("EQ:") and tbq > 0 and tsq > 0:
                                await redis_db.set_json(f"METRIC:IMBALANCE:{internal_symbol}", {"ratio": imb})
                logger.info("Upstox initial REST quotes populated successfully.")
            except Exception as e:
                logger.warning(f"Failed to fetch initial Upstox REST quotes: {e}")

            asyncio.create_task(self.listen_for_subscriptions())

            from strategy_engine.state_builder import (
                ensure_nse_holidays_loaded,
                get_active_market_window_status,
                is_market_open,
            )

            await ensure_nse_holidays_loaded()
            is_active_win, secs_to_active = get_active_market_window_status()
            today_iso = self._today_ist_iso()
            self._ws_session_date = today_iso
            await self._restore_ws_cooldown()

            if is_active_win:
                if time.time() >= self._next_ws_attempt_ts:
                    await self._connect_ws_once(instrument_keys)
                else:
                    await self._sync_status_to_redis()
            else:
                self._enter_offhours_standby(secs_to_active)
                await self._sync_status_to_redis()

            while self.is_running:
                await ensure_nse_holidays_loaded()
                is_active_win, secs_to_active = get_active_market_window_status()
                sleep_s = 5.0 if is_active_win else min(30.0, max(5.0, secs_to_active))
                if not self.is_connected and self._next_ws_attempt_ts > 0:
                    until_retry = self._next_ws_attempt_ts - time.time()
                    if 0.0 < until_retry < sleep_s:
                        sleep_s = max(1.0, until_retry + 0.1)
                await asyncio.sleep(sleep_s)
                if not self.is_running:
                    break

                now_ts = time.time()
                await ensure_nse_holidays_loaded()
                is_active_win, secs_to_active = get_active_market_window_status()
                today_iso = self._today_ist_iso()

                chain_interval = 300.0 if is_active_win else 1800.0
                if (now_ts - self._last_chain_hydrate_ts) >= chain_interval:
                    try:
                        await self._hydrate_upstox_option_chain()
                    except Exception as he:
                        logger.debug(f"Periodic option chain refresh notice: {he}")

                if not is_active_win:
                    if self.is_connected or self._connect_in_progress or self.streamer is not None:
                        logger.info(
                            "Upstox WebSocket closing cleanly after market hours; resting until 08:30 IST "
                            "next trading session to respect Upstox WS cooldowns."
                        )
                        await asyncio.to_thread(self._teardown_streamer)
                    self._enter_offhours_standby(secs_to_active)
                    await self._sync_status_to_redis()
                    continue

                # Daily 08:30 IST rollover inside active session resets prior-day error streaks once
                if self._ws_session_date != today_iso:
                    self._ws_session_date = today_iso
                    self._offhours_standby_logged = False
                    with self._ws_lock:
                        self._consecutive_403 = 0
                        self._consecutive_ws_failures = 0
                        self._attempt_failure_kind = ""
                        self._last_failure_kind = ""
                        self.ws_error = ""
                        self._next_ws_attempt_ts = 0.0
                    await self._clear_ws_cooldown()
                elif self._last_failure_kind == "OFF_HOURS_STANDBY":
                    self._offhours_standby_logged = False
                    with self._ws_lock:
                        self._last_failure_kind = ""
                        self.ws_error = ""

                # Guard against a hung TLS/WS handshake leaving _connect_in_progress stuck True
                if (
                    not self.is_connected
                    and self._connect_in_progress
                    and (now_ts - self._last_ws_attempt_ts) > 25.0
                ):
                    logger.warning("Upstox WebSocket handshake stalled (>25s); resetting connection attempt cleanly.")
                    await asyncio.to_thread(self._teardown_streamer)
                    self._record_failure_and_backoff("Handshake timed out (>25s)", "TRANSIENT_DROP", from_close=False)
                    await self._sync_status_to_redis()

                # Silent tick-stall recovery during live continuous trading (half-open TCP without Close frame)
                if (
                    self.is_connected
                    and is_market_open()
                    and (now_ts - self._last_ws_open_ts) > 45.0
                    and (now_ts - self._last_ws_msg_ts) > 45.0
                ):
                    logger.warning("Upstox WebSocket silent for >45s during live market; resetting socket cleanly.")
                    await asyncio.to_thread(self._teardown_streamer)
                    self._record_failure_and_backoff("Silent tick stall (>45s)", "TRANSIENT_DROP", from_close=True)
                    await self._sync_status_to_redis()

                # Single unified reconnect coordinator (active window 08:30-15:45 IST ONLY)
                if (
                    not self.is_connected
                    and not self._connect_in_progress
                    and now_ts >= self._next_ws_attempt_ts
                ):
                    try:
                        fresh_keys = await self.get_dynamic_subscription_list()
                        if fresh_keys and (self.token_valid or self.rest_valid):
                            logger.info("Reconnecting Upstox WebSocket V3...")
                            await self._connect_ws_once(fresh_keys)
                        elif not (self.token_valid or self.rest_valid):
                            self._record_failure_and_backoff("Token unauthorized (401)", "AUTH_401", from_close=False)
                    except Exception as we:
                        logger.debug(f"Upstox WebSocket reconnect skipped: {we}")

                await self._sync_status_to_redis()

        except Exception as e:
            logger.error(f"Primary Data Node error: {e}")
            await self.trigger_fallback()

    async def trigger_fallback(self):
        now_ts = time.time()
        if (now_ts - self._fallback_alert_ts) < 300.0:
            return
        self._fallback_alert_ts = now_ts
        logger.warning("Primary Upstox WebSocket offline/standby; using existing Upstox REST + Groww + NSE Live Poller.")
        await redis_db.publish_message(
            "SYSTEM_ALERT",
            {"type": "UPSTOX_OFFLINE", "source": "Primary", "fallback": "UPSTOX_REST + GROWW + NSE"},
        )

    async def stop(self):
        self.is_running = False
        with self._ws_lock:
            self.is_connected = False
            self._connect_in_progress = False
            self._connection_gen += 1
        await asyncio.to_thread(self._teardown_streamer)
        try:
            await self._sync_status_to_redis()
        except Exception:
            pass
        logger.info("Primary Data Node stopped.")
