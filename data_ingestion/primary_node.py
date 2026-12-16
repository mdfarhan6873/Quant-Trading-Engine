import asyncio
import csv
import datetime
import gzip
import io
import json
import logging
import math
import threading
import time
import urllib.request
from typing import Any, Dict, List

import httpx
import pytz
import upstox_client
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


class PrimaryDataNode:
    """
    Connects to the primary broker (Upstox) via WebSocket V3 (`MarketDataStreamerV3`) & REST.
    Streams live tick data (Indices, VIX, Futures, Equities, Option Chain + Greeks) into Redis.
    """

    def __init__(self):
        self.is_running = False
        self.is_connected = False
        self.token_valid = False
        self.rest_valid = False
        self.ws_error = ""
        self.token_manager = TokenManager()
        self.token_manager.nearest_expiries = {}
        self.streamer = None
        self.greeks = GreeksEngine()
        self._opt_prev_oi: Dict[str, int] = {}
        self._opt_meta_cache: Dict[str, Dict[str, Any]] = {}
        self._reconnecting = False
        self._last_chain_hydrate_ts = 0.0
        self._last_ws_attempt_ts = 0.0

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

    def on_market_data(self, message):
        """Callback from Upstox Streamer containing decoded protobuf dictionary."""
        try:
            if not message:
                return
            asyncio.run_coroutine_threadsafe(self.process_tick(message), self.loop)
        except Exception as e:
            logger.error(f"Error handling Upstox market data: {e}")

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
        """Extracts Upstox V3 live 1m exchange candle ('I1') when present in marketOHLC."""
        bar_1m = next((o for o in ohlc_list if isinstance(o, dict) and o.get("interval") == "I1"), None)
        if not isinstance(bar_1m, dict) or self._num(bar_1m.get("open"), 0.0) <= 0:
            return None
        raw_bts = int(self._num(bar_1m.get("ts"), 0))
        if raw_bts > 1_000_000_000_000:
            raw_bts //= 1000
        raw_bts = (raw_bts // 60) * 60 if raw_bts > 0 else (int(now_ts) // 60) * 60
        b_o = round(self._num(bar_1m.get("open"), ltp), 2)
        b_c = round(self._num(bar_1m.get("close"), ltp), 2)
        return {
            "timestamp": raw_bts,
            "open": b_o,
            "high": round(max(b_o, b_c, self._num(bar_1m.get("high"), ltp)), 2),
            "low": round(min(b_o, b_c, self._num(bar_1m.get("low"), ltp)), 2),
            "close": b_c,
            "volume": int(self._num(bar_1m.get("vol"), 0)),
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
                        "expiry_date": self.token_manager.option_expiries.get(internal_symbol, "") if internal_symbol.startswith("OPT:") else "",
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

    def on_open(self):
        logger.info("Upstox WebSocket V3 CONNECTED.")
        self.is_connected = True
        self.token_valid = True
        self.ws_error = ""

    def on_close(self, code, reason):
        logger.warning(f"Upstox WebSocket CLOSED: {code} - {reason}")
        self.is_connected = False

        if self._reconnecting:
            return
        self._reconnecting = True

        async def reconnect_task():
            try:
                from strategy_engine.state_builder import get_active_market_window_status

                is_active_win, secs_to_active = get_active_market_window_status()
                seg_blocked = "UDAPI100058" in self.ws_error or "segment" in self.ws_error.lower()
                base_delay = 300.0 if seg_blocked else 10.0
                delay_s = base_delay if is_active_win else min(300.0, max(base_delay, secs_to_active))
                await asyncio.sleep(delay_s)
                if not self.is_connected and self.token_valid:
                    keys = await self.get_dynamic_subscription_list()
                    if keys:
                        t = threading.Thread(target=self.start_streamer_thread, args=(keys,), daemon=True)
                        t.start()
            finally:
                self._reconnecting = False

        if hasattr(self, "loop") and self.loop.is_running():
            asyncio.run_coroutine_threadsafe(reconnect_task(), self.loop)
        else:
            self._reconnecting = False

    def on_error(self, error):
        err_str = str(error)
        self.ws_error = err_str[:180]
        if "UDAPI100058" in err_str or "segments" in err_str.lower():
            self.is_connected = False
            logger.warning(
                "Upstox WebSocket blocked (UDAPI100058: no active segment on Upstox account); Upstox REST + Groww real-time polling remains active."
            )
        elif "401" in err_str or "Unauthorized" in err_str:
            self.token_valid = False
            logger.warning("Upstox WebSocket rejected token (401 Unauthorized). Run upstox_auth.py to refresh daily token.")
        else:
            logger.error(f"Upstox WebSocket ERROR: {error}")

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
                            if new_tokens and self.streamer and self.is_connected:
                                self.streamer.subscribe(new_tokens, mode="full")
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

    def start_streamer_thread(self, instrument_keys: List[str]):
        """Runs the Upstox websocket in a daemon thread."""
        self._last_ws_attempt_ts = time.time()
        try:
            self.streamer = MarketDataStreamerV3(
                api_client=self.api_client,
                instrumentKeys=instrument_keys,
                mode="full",
            )
            self.streamer.on("open", self.on_open)
            self.streamer.on("message", self.on_market_data)
            self.streamer.on("error", self.on_error)
            self.streamer.on("close", self.on_close)
            self.streamer.connect()
        except Exception as e:
            self.is_connected = False
            self.ws_error = str(e)[:180]
            logger.error(f"Failed to start Upstox Streamer: {e}")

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

            token_kind = "analytics" if (getattr(settings, "UPSTOX_ANALYTICS_TOKEN", "") or "").strip() else "oauth"
            await redis_db.set_json(
                "SYSTEM:UPSTOX_STATUS",
                {"connected": True, "token_valid": True, "token_type": token_kind, "instruments": len(instrument_keys)},
            )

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

            streamer_thread = threading.Thread(target=self.start_streamer_thread, args=(instrument_keys,), daemon=True)
            streamer_thread.start()

            from strategy_engine.state_builder import get_active_market_window_status

            while self.is_running:
                is_active_win, secs_to_active = get_active_market_window_status()
                sleep_s = 5.0 if is_active_win else min(30.0, max(5.0, secs_to_active))
                await asyncio.sleep(sleep_s)
                if not self.is_running:
                    break
                chain_interval = 300.0 if is_active_win else 1800.0
                if (time.time() - self._last_chain_hydrate_ts) >= chain_interval:
                    try:
                        await self._hydrate_upstox_option_chain()
                    except Exception as he:
                        logger.debug(f"Periodic option chain refresh notice: {he}")
                # Watchdog: recover Upstox WebSocket automatically even if initial connect() raised without firing on_close
                if not self.is_connected and not self._reconnecting and (self.token_valid or self.rest_valid):
                    slow_retry = (
                        "UDAPI100058" in self.ws_error
                        or "segment" in self.ws_error.lower()
                        or "401" in self.ws_error
                        or "unauthorized" in self.ws_error.lower()
                    )
                    ws_retry_gap = 300.0 if (slow_retry or not is_active_win) else 30.0
                    if (time.time() - self._last_ws_attempt_ts) >= ws_retry_gap:
                        try:
                            fresh_keys = await self.get_dynamic_subscription_list()
                            if fresh_keys and (self.token_valid or self.rest_valid):
                                logger.info("Watchdog reconnecting Upstox WebSocket V3...")
                                self._last_ws_attempt_ts = time.time()
                                t = threading.Thread(target=self.start_streamer_thread, args=(fresh_keys,), daemon=True)
                                t.start()
                        except Exception as we:
                            logger.debug(f"Upstox WebSocket watchdog retry skipped: {we}")
                await redis_db.set_json(
                    "SYSTEM:UPSTOX_STATUS",
                    {
                        "connected": self.is_connected,
                        "token_valid": bool(self.token_valid or self.rest_valid),
                        "rest_valid": self.rest_valid,
                        "ws_error": self.ws_error or None,
                        "token_type": token_kind,
                        "instruments": len(instrument_keys),
                    },
                )

        except Exception as e:
            logger.error(f"Primary Data Node error: {e}")
            await self.trigger_fallback()

    async def trigger_fallback(self):
        logger.warning("Primary Upstox feed offline; relying on NSE/Groww/Yahoo Live Poller.")
        await redis_db.publish_message("SYSTEM_ALERT", {"type": "UPSTOX_OFFLINE", "source": "Primary"})

    async def stop(self):
        self.is_running = False
        self.is_connected = False
        if self.streamer:
            try:
                self.streamer.disconnect()
            except Exception:
                pass
        logger.info("Primary Data Node stopped.")
