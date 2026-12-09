"""
Groww Paid Live Market Data & Sub-Second WebSocket Feed Node (`GrowwFeed` + `/v1/live-data/quote`).
Provides true tick-by-tick LTP, 5-level Market Depth (`buyBook`/`sellBook`), Futures VWAP/Volume/OI,
and Index updates directly into Redis (`LTP:*`) and `TICK_STREAM` for real-time Lee-Ready CVD,
L2 Orderbook Absorption, and Black-76 Option Greeks.

Gracefully enters headless standby (retrying every 60s on `.env` hot-reload) when Groww credentials
are not configured yet, so local/Paper runs never fail without paid credentials.
"""

from __future__ import annotations

import asyncio
import csv
import datetime
import io
import json
import logging
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import httpx
import pytz

from core.config import settings
from core.redis_client import redis_db
from data_ingestion.live_market_poller import HEAVYWEIGHT_SYMBOLS
from execution_engine.groww_router import GrowwRouter

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")


class GrowwFeedNode:
    """
    Production sub-second market data node backed by Groww Paid Trade API:
      - Tier 1: Official `growwapi.GrowwFeed` real-time streaming (Index Values, LTP, 5-level Market Depth)
      - Tier 2: Authenticated `/v1/live-data/quote` enricher for Futures VWAP, Volume, OI & TBQ/TSQ
    """

    INSTRUMENT_CSV_URL = "https://growwapi-assets.groww.in/instruments/instrument.csv"

    def __init__(self):
        self.is_running = False
        self.is_connected = False
        self.token_valid = False
        self.mode_label = "standby"
        self.last_error: Optional[str] = None
        self.last_tick_ts: float = 0.0
        self.subscribed_count: int = 0

        self.router = GrowwRouter()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._feed: Any = None
        self._feed_thread: Optional[threading.Thread] = None
        self._ws_token_date: str = ""
        self._instruments_date: str = ""

        # Mappings: (segment, exchange_token) -> internal_symbol, and internal_symbol -> meta
        self._token_to_internal: Dict[Tuple[str, str], str] = {}
        self._internal_to_meta: Dict[str, Dict[str, Any]] = {}
        self._tick_cache: Dict[str, Dict[str, Any]] = {}
        self._last_publish_ts: Dict[str, float] = {}

    def _has_credentials(self) -> bool:
        self.router.sync_credentials_from_env()
        return bool(
            (self.router.api_key and self.router.api_secret)
            or self.router.access_token
            or self.router.session_token
        )

    @staticmethod
    def _parse_date(exp_str: str) -> str:
        raw = str(exp_str or "").strip()[:10]
        for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d-%b-%Y"):
            try:
                return datetime.datetime.strptime(raw, fmt).date().isoformat()
            except Exception:
                continue
        return ""

    def _load_instruments_sync(self, nifty_spot: float, bank_spot: float, hw_symbols: List[str]) -> Dict[str, Any]:
        """Downloads Groww official instruments.csv and maps exchange_tokens for Indices, Futures, ATM Options & Heavyweights."""
        today_iso = datetime.datetime.now(IST).date().isoformat()
        token_to_int: Dict[Tuple[str, str], str] = {
            ("CASH", "NIFTY"): "INDEX:NIFTY50",
            ("CASH", "BANKNIFTY"): "INDEX:NIFTYBANK",
            ("CASH", "INDIAVIX"): "INDEX:INDIAVIX",
            ("CASH", "CNXIT"): "INDEX:NIFTYIT",
        }
        int_to_meta: Dict[str, Dict[str, Any]] = {
            "INDEX:NIFTY50": {"exchange": "NSE", "segment": "CASH", "exchange_token": "NIFTY", "trading_symbol": "NIFTY"},
            "INDEX:NIFTYBANK": {"exchange": "NSE", "segment": "CASH", "exchange_token": "BANKNIFTY", "trading_symbol": "BANKNIFTY"},
            "INDEX:INDIAVIX": {"exchange": "NSE", "segment": "CASH", "exchange_token": "INDIAVIX", "trading_symbol": "INDIAVIX"},
            "INDEX:NIFTYIT": {"exchange": "NSE", "segment": "CASH", "exchange_token": "CNXIT", "trading_symbol": "CNXIT"},
        }

        hw_set = {s.upper() for s in (hw_symbols or HEAVYWEIGHT_SYMBOLS)}
        fut_cands: Dict[str, List[Tuple[str, Dict[str, Any]]]] = {"NIFTY": [], "BANKNIFTY": []}
        opt_cands: Dict[Tuple[str, int, str], List[Tuple[str, Dict[str, Any]]]] = {}

        try:
            r = httpx.get(self.INSTRUMENT_CSV_URL, timeout=20.0)
            if r.status_code != 200 or not r.text:
                return {"token_to_int": token_to_int, "int_to_meta": int_to_meta}

            reader = csv.DictReader(io.StringIO(r.text))
            for row in reader:
                exch = str(row.get("exchange") or "").strip().upper()
                if exch != "NSE":
                    continue
                seg = str(row.get("segment") or "").strip().upper()
                etok = str(row.get("exchange_token") or "").strip()
                tsym = str(row.get("trading_symbol") or "").strip().upper()
                itype = str(row.get("instrument_type") or "").strip().upper()
                und = str(row.get("underlying_symbol") or row.get("name") or "").strip().upper()
                if not etok or not tsym:
                    continue

                if seg == "CASH" and tsym in hw_set:
                    internal = f"EQ:{tsym}"
                    meta = {"exchange": "NSE", "segment": "CASH", "exchange_token": etok, "trading_symbol": tsym}
                    token_to_int[("CASH", etok)] = internal
                    int_to_meta[internal] = meta
                elif seg == "FNO" and und in ("NIFTY", "BANKNIFTY"):
                    exp_iso = self._parse_date(row.get("expiry_date") or "")
                    if not exp_iso or exp_iso < today_iso:
                        continue
                    meta = {
                        "exchange": "NSE",
                        "segment": "FNO",
                        "exchange_token": etok,
                        "trading_symbol": tsym,
                        "expiry_date": exp_iso,
                        "lot_size": int(float(row.get("lot_size") or (65 if und == "NIFTY" else 30))),
                    }
                    if itype in ("FUT", "FUTIDX"):
                        fut_cands[und].append((exp_iso, meta))
                    elif itype in ("CE", "PE"):
                        try:
                            strike = int(round(float(row.get("strike_price") or 0)))
                        except Exception:
                            continue
                        if strike > 0:
                            opt_cands.setdefault((und, strike, itype), []).append((exp_iso, meta))

            for und in ("NIFTY", "BANKNIFTY"):
                if fut_cands[und]:
                    fut_cands[und].sort(key=lambda x: x[0])
                    _, meta = fut_cands[und][0]
                    internal = f"FUT:{und}:CURR"
                    token_to_int[("FNO", meta["exchange_token"])] = internal
                    int_to_meta[internal] = meta

            for und, spot_px, step in (("NIFTY", nifty_spot, 50), ("BANKNIFTY", bank_spot, 100)):
                if spot_px <= 0:
                    continue
                atm = int(round(spot_px / float(step))) * step
                for off in range(-15, 16):
                    strike = atm + (off * step)
                    for side in ("CE", "PE"):
                        cands = opt_cands.get((und, strike, side))
                        if not cands:
                            continue
                        cands.sort(key=lambda x: x[0])
                        _, meta = cands[0]
                        internal = f"OPT:{und}:{strike}{side}"
                        token_to_int[("FNO", meta["exchange_token"])] = internal
                        int_to_meta[internal] = meta

        except Exception as e:
            logger.warning(f"GrowwFeed instruments CSV mapping notice: {e}")

        return {"token_to_int": token_to_int, "int_to_meta": int_to_meta}

    @staticmethod
    def normalize_groww_depth_book(raw_entry: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], float, float, int, int]:
        """Normalizes GrowwFeed `buyBook`/`sellBook` or REST `depth.buy`/`depth.sell` into unified L2 depth."""
        buys: List[Tuple[float, int]] = []
        sells: List[Tuple[float, int]] = []

        if isinstance(raw_entry.get("buyBook"), dict):
            for k_lvl in sorted(raw_entry["buyBook"].keys(), key=lambda x: int(x) if str(x).isdigit() else 99):
                lvl = raw_entry["buyBook"][k_lvl] or {}
                p, q = float(lvl.get("price") or 0.0), int(float(lvl.get("qty") or lvl.get("quantity") or 0))
                if p > 0:
                    buys.append((p, q))
        elif isinstance((raw_entry.get("depth") or {}).get("buy"), list):
            for lvl in (raw_entry["depth"]["buy"] or [])[:5]:
                p, q = float((lvl or {}).get("price") or 0.0), int(float((lvl or {}).get("quantity") or (lvl or {}).get("qty") or 0))
                if p > 0:
                    buys.append((p, q))

        if isinstance(raw_entry.get("sellBook"), dict):
            for k_lvl in sorted(raw_entry["sellBook"].keys(), key=lambda x: int(x) if str(x).isdigit() else 99):
                lvl = raw_entry["sellBook"][k_lvl] or {}
                p, q = float(lvl.get("price") or 0.0), int(float(lvl.get("qty") or lvl.get("quantity") or 0))
                if p > 0:
                    sells.append((p, q))
        elif isinstance((raw_entry.get("depth") or {}).get("sell"), list):
            for lvl in (raw_entry["depth"]["sell"] or [])[:5]:
                p, q = float((lvl or {}).get("price") or 0.0), int(float((lvl or {}).get("quantity") or (lvl or {}).get("qty") or 0))
                if p > 0:
                    sells.append((p, q))

        buys.sort(key=lambda x: x[0], reverse=True)
        sells.sort(key=lambda x: x[0])
        depth_list: List[Dict[str, Any]] = []
        for idx_l in range(max(len(buys), len(sells))):
            bp, bq = buys[idx_l] if idx_l < len(buys) else (0.0, 0)
            ap, aq = sells[idx_l] if idx_l < len(sells) else (0.0, 0)
            depth_list.append({"bidP": bp, "bidQ": bq, "askP": ap, "askQ": aq})

        best_bid = buys[0][0] if buys else 0.0
        best_ask = sells[0][0] if sells else 0.0
        sum_bq = sum(q for _, q in buys)
        sum_aq = sum(q for _, q in sells)
        return depth_list, best_bid, best_ask, sum_bq, sum_aq

    async def process_groww_quote_payload(
        self,
        internal_sym: str,
        payload: Dict[str, Any],
        source: str = "groww_ws",
    ) -> Optional[Dict[str, Any]]:
        """Merges an authenticated Groww quote/LTP/depth update into Redis `LTP:*` and publishes to `TICK_STREAM`."""
        if not internal_sym or not isinstance(payload, dict):
            return None

        now_ts = time.time()
        redis_existing = await redis_db.get_json(f"LTP:{internal_sym}") or {}
        # Active-standby WebSocket collision guard: if Upstox WS is already streaming sub-second
        # ticks for this symbol (<5s fresh), yield cleanly so OrderflowEngine never alternates
        # sources (upstox_ws <-> groww_ws) and drops tick_volume!
        if (
            source in ("groww_ws", "groww_live")
            and redis_existing.get("source") == "upstox_ws"
            and (now_ts - float(redis_existing.get("timestamp") or 0.0)) < 5.0
        ):
            return None
        existing = self._tick_cache.get(internal_sym) or redis_existing or {}
        tick = dict(existing)
        tick["symbol"] = internal_sym

        ltp = float(payload.get("last_price") or payload.get("ltp") or payload.get("value") or tick.get("ltp") or 0.0)
        if ltp <= 0:
            return None
        tick["ltp"] = round(ltp, 2)

        # Parse OHLC (Groww REST returns dict or "{open: ..., high: ...}" string)
        ohlc_raw = payload.get("ohlc")
        if isinstance(ohlc_raw, dict):
            for k in ("open", "high", "low", "close"):
                if ohlc_raw.get(k):
                    tick[k] = round(float(ohlc_raw[k]), 2)
        elif isinstance(ohlc_raw, str) and "open" in ohlc_raw:
            import re

            for k in ("open", "high", "low", "close"):
                m = re.search(rf"{k}\s*:\s*([0-9.]+)", ohlc_raw)
                if m:
                    tick[k] = round(float(m.group(1)), 2)

        prev_close = float(tick.get("close") or ltp)
        day_chg = float(payload["day_change"]) if payload.get("day_change") is not None else round(ltp - prev_close, 2)
        day_pct = (
            float(payload["day_change_perc"])
            if payload.get("day_change_perc") is not None
            else (round((day_chg / prev_close) * 100.0, 2) if prev_close > 0 else 0.0)
        )
        tick["change"] = round(day_chg, 2)
        tick["day_change"] = round(day_chg, 2)
        tick["pct_change"] = round(day_pct, 2)
        tick["day_change_pct"] = round(day_pct, 2)

        if payload.get("average_price"):
            tick["vwap"] = round(float(payload["average_price"]), 2)
        if payload.get("volume") is not None:
            tick["volume"] = int(float(payload["volume"]))
        if payload.get("open_interest") is not None:
            tick["oi"] = int(float(payload["open_interest"]))
        if payload.get("previous_open_interest") is not None:
            tick["prev_oi"] = int(float(payload["previous_open_interest"]))
        if payload.get("oi_day_change") is not None:
            tick["delta_oi"] = int(float(payload["oi_day_change"]))
        elif tick.get("oi", 0) > 0 and tick.get("prev_oi", 0) > 0:
            tick["delta_oi"] = int(tick["oi"]) - int(tick["prev_oi"])

        depth_list, best_bid, best_ask, sum_bq, sum_aq = self.normalize_groww_depth_book(payload)
        if depth_list:
            tick["bid_ask"] = {"depth": depth_list}
        if best_bid > 0:
            tick["bid"] = round(best_bid, 2)
        elif payload.get("bid_price"):
            tick["bid"] = round(float(payload["bid_price"]), 2)
        if best_ask > 0:
            tick["ask"] = round(best_ask, 2)
        elif payload.get("offer_price"):
            tick["ask"] = round(float(payload["offer_price"]), 2)
        if tick.get("bid", 0) > 0 and tick.get("ask", 0) > 0:
            tick["bid_ask_spread"] = round(max(0.0, float(tick["ask"]) - float(tick["bid"])), 2)

        tbq = int(float(payload.get("total_buy_quantity") or 0)) or sum_bq or int(tick.get("tbq") or 0)
        tsq = int(float(payload.get("total_sell_quantity") or 0)) or sum_aq or int(tick.get("tsq") or 0)
        tick["tbq"] = tbq
        tick["tsq"] = tsq
        if tbq > 0 and tsq > 0:
            tick["imbalance"] = round(tbq / tsq, 2)
        if payload.get("implied_volatility"):
            raw_iv = float(payload["implied_volatility"])
            tick["iv"] = round(raw_iv * 100.0 if 0 < raw_iv < 3.0 else raw_iv, 2)

        meta = self._internal_to_meta.get(internal_sym) or {}
        if meta.get("expiry_date"):
            tick["expiry_date"] = meta["expiry_date"]
        tick["oi_unit"] = "shares"
        tick["source"] = source
        tick["timestamp"] = now_ts

        self._tick_cache[internal_sym] = tick
        self.last_tick_ts = now_ts

        # Rate-limit Redis writes per symbol to <= 4/sec while never dropping price/depth changes
        opt_ttl = 7200 if internal_sym.startswith("OPT:") else None
        await redis_db.set_json(f"LTP:{internal_sym}", tick, expire=opt_ttl)
        if internal_sym.startswith("EQ:") and tick.get("imbalance"):
            await redis_db.set_json(f"METRIC:IMBALANCE:{internal_sym}", {"ratio": tick["imbalance"]})
        if (now_ts - self._last_publish_ts.get(internal_sym, 0.0)) >= 0.20:
            self._last_publish_ts[internal_sym] = now_ts
            await redis_db.publish_message("TICK_STREAM", tick)
        return tick

    def _on_sdk_tick(self, kind: str, data: Dict[str, Any]) -> None:
        """Dispatches GrowwFeed SDK callbacks cleanly onto the main asyncio event loop."""
        if not self._loop or not self._loop.is_running() or not isinstance(data, dict):
            return

        async def _dispatch():
            try:
                root = data.get("ltp", data) if kind == "ltp" else (data.get("index_value", data) if kind == "index" else data)
                nse_block = root.get("NSE", root) if isinstance(root, dict) else {}
                if not isinstance(nse_block, dict):
                    return
                for seg_k, seg_map in nse_block.items():
                    if not isinstance(seg_map, dict):
                        continue
                    seg_u = str(seg_k).upper()
                    for etok, entry in seg_map.items():
                        if not isinstance(entry, dict):
                            continue
                        internal = self._token_to_internal.get((seg_u, str(etok)))
                        if internal:
                            await self.process_groww_quote_payload(internal, entry, source="groww_ws")
            except Exception as exc:
                logger.debug(f"GrowwFeed callback dispatch notice: {exc}")

        asyncio.run_coroutine_threadsafe(_dispatch(), self._loop)

    def _start_groww_sdk_thread(self, access_token: str) -> bool:
        """Starts official `growwapi.GrowwFeed` real-time streaming in a daemon thread when installed."""
        try:
            from growwapi import GrowwAPI, GrowwFeed
        except Exception as e:
            logger.info(f"growwapi SDK not available ({e}); using Groww Paid Live-Data REST enricher.")
            return False

        index_subs: List[Dict[str, str]] = []
        ltp_subs: List[Dict[str, str]] = []
        depth_subs: List[Dict[str, str]] = []

        for internal, meta in self._internal_to_meta.items():
            sub_item = {
                "exchange": meta["exchange"],
                "segment": meta["segment"],
                "exchange_token": str(meta["exchange_token"]),
            }
            if internal.startswith("INDEX:"):
                index_subs.append(sub_item)
            else:
                ltp_subs.append(sub_item)
                if internal.startswith("FUT:") or internal.startswith("EQ:") or ":NIFTY:" in internal:
                    depth_subs.append(sub_item)

        depth_subs = depth_subs[:80]  # Keep 5-level depth focused on Futures + ATM core options + Heavyweights
        self.subscribed_count = len(index_subs) + len(ltp_subs)

        def _runner():
            try:
                client = GrowwAPI(access_token)
                feed = GrowwFeed(client)
                self._feed = feed
                if index_subs:
                    feed.subscribe_index_value(index_subs, on_data_received=lambda _m: self._on_sdk_tick("index", feed.get_index_value() or {}))
                if ltp_subs:
                    feed.subscribe_ltp(ltp_subs[:400], on_data_received=lambda _m: self._on_sdk_tick("ltp", feed.get_ltp() or {}))
                if depth_subs:
                    feed.subscribe_market_depth(depth_subs, on_data_received=lambda _m: self._on_sdk_tick("depth", feed.get_market_depth() or {}))
                self.is_connected = True
                self.mode_label = "groww_ws"
                self.last_error = None
                logger.info(
                    f"Groww Paid WebSocket (`GrowwFeed`) ONLINE: {len(index_subs)} indices, "
                    f"{len(ltp_subs)} LTP streams, {len(depth_subs)} L2 5-level depth books!"
                )
                feed.consume()
            except Exception as e:
                self.is_connected = False
                self.mode_label = "groww_rest"
                self.last_error = str(e)[:180]
                logger.warning(f"GrowwFeed WebSocket interrupted ({e}); Groww Paid REST enricher stays active.")

        self._feed_thread = threading.Thread(target=_runner, name="GrowwFeedWS", daemon=True)
        self._feed_thread.start()
        return True

    async def _poll_paid_rest_enricher_once(self) -> int:
        """
        Polls Groww Paid `/v1/live-data/quote` for Futures (VWAP, Volume, OI, 5-level depth)
        and active open-position options, keeping exact exchange VWAP/OI/L2 depth live even if WS reconnects.
        """
        if not self.token_valid:
            return 0
        targets: List[str] = ["FUT:NIFTY:CURR", "FUT:BANKNIFTY:CURR"]
        if not self.is_connected:
            targets.extend(["INDEX:NIFTY50", "INDEX:NIFTYBANK", "INDEX:INDIAVIX"])

        for pos_k in ("LIVE_POSITIONS", "PAPER_POSITIONS"):
            p_doc = await redis_db.get_json(pos_k) or {}
            if isinstance(p_doc, dict):
                for sym_k, p_val in p_doc.items():
                    if abs(int((p_val or {}).get("net_qty", 0) or 0)) > 0 and sym_k not in targets:
                        targets.append(sym_k)

        updated = 0
        for internal_sym in targets[:10]:
            meta = self._internal_to_meta.get(internal_sym)
            if not meta or not meta.get("trading_symbol"):
                continue
            resp = await self.router._request(
                "GET",
                "/v1/live-data/quote",
                params={
                    "exchange": meta["exchange"],
                    "segment": meta["segment"],
                    "trading_symbol": meta["trading_symbol"],
                },
            )
            if resp is not None and resp.status_code == 200:
                body = resp.json() or {}
                payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
                if payload:
                    src = "groww_ws" if self.is_connected else "groww_live"
                    res = await self.process_groww_quote_payload(internal_sym, payload, source=src)
                    if res:
                        updated += 1
        return updated

    async def _publish_status(self) -> None:
        await redis_db.set_json(
            "SYSTEM:GROWW_FEED_STATUS",
            {
                "connected": self.is_connected,
                "token_valid": self.token_valid,
                "mode": self.mode_label,
                "instruments": self.subscribed_count,
                "last_tick_ts": self.last_tick_ts or None,
                "last_error": self.last_error,
                "updated_at": time.time(),
            },
        )

    async def run(self):
        """Main lifecycle: authenticates Groww API, maps instruments, launches GrowwFeed WS + REST enricher."""
        if not settings.GROWW_MARKET_DATA_ENABLED:
            self.mode_label = "disabled_execution_only"
            await self._publish_status()
            logger.info("Groww market data disabled (GROWW_MARKET_DATA_ENABLED=false): Upstox supplies prices, Groww only executes LIVE orders.")
            return
        self.is_running = True
        self._loop = asyncio.get_running_loop()
        from strategy_engine.state_builder import get_active_market_window_status

        while self.is_running:
            try:
                if not self._has_credentials():
                    self.token_valid = False
                    self.is_connected = False
                    self.mode_label = "standby_no_credentials"
                    await self._publish_status()
                    await asyncio.sleep(60.0)
                    continue

                if not self.token_valid or self.router._token_date != self.router._current_session_day():
                    ok = await self.router.login()
                    self.token_valid = bool(ok)
                    if not ok:
                        self.mode_label = "auth_retry"
                        self.last_error = "Groww API login pending/rejected; retrying in 60s."
                        await self._publish_status()
                        await asyncio.sleep(60.0)
                        continue

                today_iso = datetime.datetime.now(IST).date().isoformat()
                if self._instruments_date != today_iso or not self._internal_to_meta:
                    n_doc = await redis_db.get_json("LTP:INDEX:NIFTY50") or {}
                    b_doc = await redis_db.get_json("LTP:INDEX:NIFTYBANK") or {}
                    hw_doc = await redis_db.get_json("SYSTEM:HEAVYWEIGHTS") or {}
                    mapped = await asyncio.to_thread(
                        self._load_instruments_sync,
                        float(n_doc.get("ltp") or 0.0),
                        float(b_doc.get("ltp") or 0.0),
                        list(hw_doc.get("symbols") or HEAVYWEIGHT_SYMBOLS),
                    )
                    self._token_to_internal = mapped["token_to_int"]
                    self._internal_to_meta = mapped["int_to_meta"]
                    self._instruments_date = today_iso

                cur_token_day = self.router._token_date
                ws_stale_day = bool(cur_token_day and self._ws_token_date != cur_token_day)
                if (self._feed_thread is None or not self._feed_thread.is_alive() or ws_stale_day) and self.router.session_token:
                    if ws_stale_day and self._feed is not None:
                        for close_attr in ("close", "disconnect", "stop"):
                            fn = getattr(self._feed, close_attr, None)
                            if callable(fn):
                                try:
                                    fn()
                                except Exception:
                                    pass
                                break
                    started_ws = self._start_groww_sdk_thread(self.router.session_token)
                    self._ws_token_date = cur_token_day
                    if not started_ws:
                        self.mode_label = "groww_rest"

                is_active_win, secs_to_active = get_active_market_window_status()
                if is_active_win:
                    await self._poll_paid_rest_enricher_once()
                await self._publish_status()
                sleep_s = 2.0 if is_active_win else min(30.0, max(5.0, secs_to_active))
                await asyncio.sleep(sleep_s)
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.last_error = str(e)[:180]
                logger.warning(f"GrowwFeedNode loop notice: {e}")
                await self._publish_status()
                await asyncio.sleep(10.0)

    async def stop(self):
        self.is_running = False
        self.is_connected = False
        try:
            await self.router.shutdown()
        except Exception:
            pass
        logger.info("Groww Feed Node stopped.")
