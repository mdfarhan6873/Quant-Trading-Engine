import asyncio
import datetime
import json
import logging
import math
import time
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import httpx
import pytz
from core.config import settings
from core.redis_client import redis_db
from data_ingestion.greeks_engine import GreeksEngine

logger = logging.getLogger(__name__)

# Top 27 liquid NSE Nifty 50 / Bank Nifty drivers (using TMPV following Tata Motors demerger)
HEAVYWEIGHT_SYMBOLS = [
    "HDFCBANK", "RELIANCE", "ICICIBANK", "INFY", "ITC",
    "TCS", "LT", "AXISBANK", "KOTAKBANK", "SBIN",
    "BHARTIARTL", "HINDUNILVR", "BAJFINANCE", "MARUTI", "M&M",
    "HCLTECH", "TMPV", "SUNPHARMA", "ONGC", "NTPC",
    "POWERGRID", "TITAN", "ULTRACEMCO", "COALINDIA",
    "INDUSINDBK", "PNB", "BANKBARODA",
]


class LiveMarketPoller:
    """
    High-Precision Real-Time Exchange Data Poller (NSE Official + Groww Public + Yahoo 1m).
    Ensures 100% authentic live market metrics (NIFTY 50, BANK NIFTY, INDIA VIX, NIFTY IT,
    Index Futures + VWAP, ATM ± 20 Option Chain + OI + ΔOI + Bid/Ask + Vollib Greeks,
    Top 27 Heavyweights + Order Book Imbalances, Breadth A/D, and 1m Intraday Candles)
    are continuously populated into Redis even if Upstox's daily OAuth token has expired.

    Sub-second Upstox WebSocket ticks (`source == "upstox_ws"`) are NEVER overwritten while
    active within the last 5 seconds.
    """

    def __init__(self, greeks_engine: Optional[GreeksEngine] = None):
        self.is_running = False
        self.tz = pytz.timezone("Asia/Kolkata")
        self.greeks = greeks_engine or GreeksEngine()
        self._nse_session = None
        self._nse_cookies_ts = 0.0
        self._expiry_cache: Dict[str, str] = {}
        self._lot_sizes: Dict[str, int] = {"NIFTY": 65, "BANKNIFTY": 30}
        self._prev_fut_state: Dict[str, Dict[str, float]] = {}
        self._cvd_state: Dict[str, int] = {"NIFTY50": 0, "BANKNIFTY": 0}
        self._prev_opt_state: Dict[str, Dict[str, float]] = {}
        self._last_candles_ts = 0.0
        self._cycle_count = 0
        self.active_heavyweights: List[str] = list(HEAVYWEIGHT_SYMBOLS)
        self.heavyweight_weights: Dict[str, float] = {}
        self.heavyweight_isins: Dict[str, str] = {}
        self._last_constituents_ts: float = 0.0
        self._last_constituents_source: str = ""
        self._last_constituents_preopen: bool = False
        self._hist_tail_cache: Dict[str, tuple[str, float, Dict[int, Dict[str, Any]]]] = {}
        self._upstox_backoff_until: float = 0.0
        self._nse_backoff_until: float = 0.0
        self._last_nse_indices_ts: float = 0.0
        self._last_nse_oc_ts: float = 0.0
        self._last_offhours_http_ts: float = 0.0
        self._fut_bar_vols: Dict[str, Dict[int, int]] = {"NIFTY50": {}, "BANKNIFTY": {}}
        self._fut_vol_track: Dict[str, tuple[str, int]] = {}
        self._last_fut_vol_sync_ts: Dict[str, float] = {}

    def _get_nse_session(self):
        from curl_cffi import requests as creq
        now = time.time()
        if self._nse_session is None or (now - self._nse_cookies_ts) > 240:
            s = creq.Session(impersonate="chrome")
            try:
                s.get("https://www.nseindia.com/option-chain", timeout=8)
                self._nse_cookies_ts = now
            except Exception as e:
                logger.debug(f"NSE cookie warmup notice: {e}")
            self._nse_session = s
        return self._nse_session

    async def _is_upstox_ws_fresh(self, redis_key: str, max_age_sec: float = 5.0) -> bool:
        try:
            existing = await redis_db.get_json(redis_key)
            if existing and existing.get("source") == "upstox_ws":
                ts = float(existing.get("timestamp", 0) or 0)
                if (time.time() - ts) < max_age_sec:
                    return True
        except Exception:
            pass
        return False

    def _fetch_nse_indices_sync(self) -> Dict[str, Any]:
        """Fetches exact NIFTY 50, NIFTY BANK, NIFTY IT, and INDIA VIX from NSE allIndices."""
        out: Dict[str, Any] = {}
        try:
            s = self._get_nse_session()
            r = s.get(
                "https://www.nseindia.com/api/allIndices",
                headers={"Referer": "https://www.nseindia.com/"},
                timeout=8,
            )
            if r.status_code in (403, 429):
                self._nse_backoff_until = time.time() + 60.0
                logger.warning(f"NSE allIndices throttled ({r.status_code}); cooling NSE polling for 60s.")
            elif r.status_code == 200:
                j = r.json()
                target_map = {
                    "NIFTY 50": "INDEX:NIFTY50",
                    "NIFTY BANK": "INDEX:NIFTYBANK",
                    "NIFTY IT": "INDEX:NIFTYIT",
                    "INDIA VIX": "INDEX:INDIAVIX",
                }
                for row in j.get("data", []):
                    idx_name = row.get("index")
                    if idx_name in target_map:
                        internal_sym = target_map[idx_name]
                        ltp = float(row.get("last", 0.0) or 0.0)
                        prev_close = float(row.get("previousClose", ltp) or ltp)
                        var = float(row.get("variation", ltp - prev_close) or 0.0)
                        pct = float(row.get("percentChange", 0.0) or 0.0)
                        item = {
                            "symbol": internal_sym,
                            "ltp": round(ltp, 2),
                            "open": round(float(row.get("open", ltp) or ltp), 2),
                            "high": round(float(row.get("high", ltp) or ltp), 2),
                            "low": round(float(row.get("low", ltp) or ltp), 2),
                            "close": round(prev_close, 2),
                            "change": round(var, 2),
                            "pct_change": round(pct, 2),
                            "volume": 0,
                            "oi": 0,
                            "vwap": 0.0,
                            "bid_ask": {"depth": []},
                            "source": "nse_official",
                            "timestamp": time.time(),
                        }
                        if idx_name == "NIFTY 50" and row.get("advances") is not None:
                            try:
                                item["advances"] = int(row.get("advances", 0))
                                item["declines"] = int(row.get("declines", 0))
                                item["unchanged"] = int(row.get("unchanged", 0))
                            except Exception:
                                pass
                        out[internal_sym] = item
                out["_meta_timestamp"] = j.get("timestamp")
        except Exception as e:
            logger.warning(f"NSE allIndices fetch failed: {e}")

        # Groww index OHLC fallback if NSE index call had any miss
        if "INDEX:NIFTY50" not in out or "INDEX:INDIAVIX" not in out:
            try:
                from curl_cffi import requests as creq
                groww_map = {
                    "NIFTY": "INDEX:NIFTY50",
                    "BANKNIFTY": "INDEX:NIFTYBANK",
                    "INDIAVIX": "INDEX:INDIAVIX",
                }
                for g_sym, internal_sym in groww_map.items():
                    if internal_sym in out:
                        continue
                    rg = creq.get(
                        f"https://groww.in/v1/api/stocks_data/v1/accord_points/exchange/NSE/segment/CASH/latest_indices_ohlc/{g_sym}",
                        impersonate="chrome",
                        timeout=4,
                    )
                    if rg.status_code == 200:
                        d = rg.json()
                        val = float(d.get("value", 0.0) or 0.0)
                        if val > 0:
                            out[internal_sym] = {
                                "symbol": internal_sym,
                                "ltp": round(val, 2),
                                "open": round(float(d.get("open", val) or val), 2),
                                "high": round(float(d.get("high", val) or val), 2),
                                "low": round(float(d.get("low", val) or val), 2),
                                "close": round(float(d.get("close", val) or val), 2),
                                "change": round(float(d.get("dayChange", 0.0) or 0.0), 2),
                                "pct_change": round(float(d.get("dayChangePerc", 0.0) or 0.0), 2),
                                "volume": 0,
                                "oi": 0,
                                "vwap": 0.0,
                                "bid_ask": {"depth": []},
                                "source": "groww_live",
                                "timestamp": time.time(),
                            }
            except Exception as ge:
                logger.debug(f"Groww index fallback error: {ge}")

        return out

    def _parse_nse_expiry(self, exp_str: str) -> datetime.date:
        for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d"):
            try:
                return datetime.datetime.strptime(exp_str.strip(), fmt).date()
            except Exception:
                continue
        return datetime.date(2099, 12, 31)

    def _fetch_nse_derivatives_sync(self, index_name: str, spot_price: float) -> Dict[str, Any]:
        """
        Fetches real Futures LTP/Volume/VWAP/OI and nearest-expiry +/-6% Option Chain
        (with OI/delta_oi/volume normalized to shares, Bid/Ask depth, Spread, and Vollib Greeks) from NSE.
        """
        lot_sz = int(self._lot_sizes.get(index_name) or (65 if index_name == "NIFTY" else 30))
        result: Dict[str, Any] = {"futures": None, "options": [], "expiry": None, "lot_size": lot_sz}
        try:
            s = self._get_nse_session()

            # 1. Fetch Futures & contract overview via NextApi
            today_ist = datetime.datetime.now(self.tz).date()
            r_deriv = s.get(
                f"https://www.nseindia.com/api/NextApi/apiClient/GetQuoteApi?functionName=getSymbolDerivativesData&symbol={index_name}",
                headers={"Referer": "https://www.nseindia.com/option-chain"},
                timeout=8,
            )
            if r_deriv.status_code == 200:
                items = r_deriv.json().get("data", [])
                futs = [
                    x for x in items
                    if x.get("instrumentType") == "FUTIDX"
                    and self._parse_nse_expiry(x.get("expiryDate", "")) >= today_ist
                ]
                if futs:
                    futs.sort(key=lambda x: self._parse_nse_expiry(x.get("expiryDate", "")))
                    front = futs[0]
                    contracts = int(float(front.get("totalTradedVolume", 0) or 0))
                    turnover = float(front.get("totalTurnover", 0.0) or 0.0)
                    vwap = round(turnover / (contracts * lot_sz), 2) if (contracts > 0 and turnover > 0) else 0.0
                    ltp = float(front.get("lastPrice", 0.0) or 0.0)
                    prev_close = float(front.get("prevClose", ltp) or ltp)
                    result["futures"] = {
                        "symbol": f"FUT:{index_name}:CURR",
                        "ltp": round(ltp, 2),
                        "close": round(prev_close, 2),
                        "open": round(float(front.get("openPrice", ltp) or ltp), 2),
                        "high": round(float(front.get("highPrice", ltp) or ltp), 2),
                        "low": round(float(front.get("lowPrice", ltp) or ltp), 2),
                        "change": round(float(front.get("change", ltp - prev_close) or 0.0), 2),
                        "pct_change": round(float(front.get("pchange", 0.0) or 0.0), 2),
                        "volume": contracts * lot_sz,
                        "contracts": contracts,
                        "oi": int(float(front.get("openInterest", 0) or 0)) * lot_sz,
                        "delta_oi": int(float(front.get("changeinOpenInterest", 0) or 0)) * lot_sz,
                        "vwap": vwap if vwap > 0 else round(ltp, 2),
                        "expiry_date": front.get("expiryDate", ""),
                        "bid_ask": {"depth": []},
                        "source": "nse_official",
                        "timestamp": time.time(),
                    }

            # 2. Fetch Nearest Active Expiry from contract-info & Option Chain V3 (never cache expired dates!)
            cached_exp = self._expiry_cache.get(index_name, "")
            if cached_exp and self._parse_nse_expiry(cached_exp) < today_ist:
                self._expiry_cache.pop(index_name, None)

            if index_name not in self._expiry_cache:
                r_info = s.get(
                    f"https://www.nseindia.com/api/option-chain-contract-info?symbol={index_name}",
                    headers={"Referer": "https://www.nseindia.com/option-chain"},
                    timeout=8,
                )
                if r_info.status_code == 200:
                    expiries = r_info.json().get("expiryDates", [])
                    active_exps = sorted(
                        [e for e in expiries if self._parse_nse_expiry(e) >= today_ist],
                        key=self._parse_nse_expiry,
                    )
                    if active_exps:
                        self._expiry_cache[index_name] = active_exps[0]

            nearest_expiry = self._expiry_cache.get(index_name, "")
            if nearest_expiry and self._parse_nse_expiry(nearest_expiry) >= today_ist:
                result["expiry"] = nearest_expiry
                r_oc = s.get(
                    f"https://www.nseindia.com/api/option-chain-v3?type=Indices&symbol={index_name}&expiry={nearest_expiry}",
                    headers={"Referer": "https://www.nseindia.com/option-chain"},
                    timeout=8,
                )
                if r_oc.status_code in (403, 429):
                    self._nse_backoff_until = time.time() + 60.0
                    logger.warning(f"NSE option-chain-v3 throttled ({r_oc.status_code}); cooling NSE polling for 60s.")
                elif r_oc.status_code == 200:
                    rows = r_oc.json().get("records", {}).get("data", [])
                    step = 50 if index_name == "NIFTY" else 100
                    atm = int(round((spot_price or 25850) / step)) * step
                    min_strike = (spot_price * 0.94) if spot_price > 0 else (atm - (20 * step))
                    max_strike = (spot_price * 1.06) if spot_price > 0 else (atm + (20 * step))
                    dte = self.greeks.compute_dte_from_date(nearest_expiry)

                    for row in rows:
                        for opt_type in ("CE", "PE"):
                            leg = row.get(opt_type)
                            if not leg:
                                continue
                            strike = float(leg.get("strikePrice", 0) or 0)
                            if strike < min_strike or strike > max_strike:
                                continue

                            ltp = float(leg.get("lastPrice", 0.0) or 0.0)
                            # NSE option-chain-v3 reports volume/OI/changeInOI in contracts -> normalize to shares matching Upstox
                            vol = int(float(leg.get("totalTradedVolume", 0) or 0)) * lot_sz
                            oi = int(float(leg.get("openInterest", 0) or 0)) * lot_sz
                            doi = int(float(leg.get("changeinOpenInterest", 0) or 0)) * lot_sz
                            bid_p = float(leg.get("buyPrice1", 0.0) or 0.0)
                            bid_q = int(float(leg.get("buyQuantity1", 0) or 0))
                            ask_p = float(leg.get("sellPrice1", 0.0) or 0.0)
                            ask_q = int(float(leg.get("sellQuantity1", 0) or 0))
                            tbq = int(float(leg.get("totalBuyQuantity", 0) or 0))
                            tsq = int(float(leg.get("totalSellQuantity", 0) or 0))
                            nse_iv = float(leg.get("impliedVolatility", 0.0) or 0.0)
                            spread = round(max(0.0, ask_p - bid_p), 2) if (ask_p > 0 and bid_p > 0) else 0.0

                            sym = f"OPT:{index_name}:{int(strike)}{opt_type}"
                            solved = self.greeks.solve_greeks_sync(
                                sym, ltp, spot_price or float(leg.get("underlyingValue", 25850) or 25850), dte, nse_iv
                            )

                            result["options"].append({
                                "symbol": sym,
                                "strike_key": f"{int(strike)}{opt_type}",
                                "ltp": round(ltp, 2),
                                "volume": vol,
                                "oi": oi,
                                "delta_oi": doi,
                                "iv": solved.get("iv", round(nse_iv, 2)),
                                "delta": solved.get("delta", 0.0),
                                "gamma": solved.get("gamma", 0.0),
                                "theta": solved.get("theta", 0.0),
                                "vega": solved.get("vega", 0.0),
                                "rho": solved.get("rho", 0.0),
                                "bid": bid_p,
                                "ask": ask_p,
                                "bid_qty": bid_q,
                                "ask_qty": ask_q,
                                "tbq": tbq,
                                "tsq": tsq,
                                "bid_ask_spread": spread,
                                "bid_ask": {
                                    "depth": [{"bidP": bid_p, "bidQ": bid_q, "askP": ask_p, "askQ": ask_q}]
                                },
                                "expiry_date": nearest_expiry,
                                "oi_unit": "shares",
                                "source": "nse_official",
                                "timestamp": time.time(),
                            })
        except Exception as e:
            logger.warning(f"NSE derivatives fetch error ({index_name}): {e}")
        return result

    @staticmethod
    def _normalize_capped_weights(raw_scores: Dict[str, float], max_pct: float = 12.0) -> Dict[str, float]:
        """Normalizes positive weight scores to 100% while capping single-stock concentration."""
        keys = list(raw_scores.keys())
        n = len(keys)
        if n == 0:
            return {}
        total_pos = sum(max(0.0, float(v)) for v in raw_scores.values())
        if total_pos <= 0.0:
            eq = round(100.0 / n, 2)
            return {k: eq for k in keys}

        eff_cap = max(max_pct, 100.0 / n + 0.01)
        weights = {k: (max(0.0, float(raw_scores[k])) / total_pos) * 100.0 for k in keys}
        for _ in range(n):
            excess = 0.0
            uncapped = []
            for k in keys:
                if weights[k] > eff_cap:
                    excess += weights[k] - eff_cap
                    weights[k] = eff_cap
                elif weights[k] < eff_cap - 1e-6:
                    uncapped.append(k)
            if excess <= 1e-6 or not uncapped:
                break
            uncapped_sum = sum(weights[k] for k in uncapped)
            if uncapped_sum <= 1e-9:
                add_each = excess / len(uncapped)
                for k in uncapped:
                    weights[k] += add_each
            else:
                for k in uncapped:
                    weights[k] += excess * (weights[k] / uncapped_sum)
        return {k: round(v, 2) for k, v in weights.items()}

    def _fetch_nse_constituents_sync(self) -> Dict[str, Any]:
        """
        Dynamically discovers live Nifty 50 + Bank Nifty constituents & activity/cap weights:
        Priority 1: NSE JSON equity-stockIndices (free-float mcap weighted).
        Priority 2: Official NSE/NiftyIndices constituent CSVs + Upstox batch turnover ranking.
        """
        out: Dict[str, Any] = {"symbols": [], "weights": {}, "isins": {}, "quotes": {}, "source": "fallback"}
        try:
            import csv
            import io
            import httpx
            from core.config import settings

            s = self._get_nse_session()
            by_sym: Dict[str, Dict[str, Any]] = {}
            total_ffmc = 0.0
            for idx_q in ("NIFTY%2050", "NIFTY%20BANK"):
                r = s.get(
                    f"https://www.nseindia.com/api/equity-stockIndices?index={idx_q}",
                    headers={"Referer": "https://www.nseindia.com/market-data/live-equity-market"},
                    timeout=6,
                )
                if r.status_code != 200 or not r.text.lstrip().startswith("{"):
                    continue
                for row in r.json().get("data", []):
                    sym = str(row.get("symbol") or "").strip().upper()
                    if not sym or sym in ("NIFTY 50", "NIFTY BANK"):
                        continue
                    ffmc = float(row.get("ffmc") or 0.0)
                    ltp = float(row.get("lastPrice") or 0.0)
                    prev_close = float(row.get("previousClose") or ltp)
                    if sym not in by_sym:
                        by_sym[sym] = {
                            "symbol": f"EQ:{sym}",
                            "ltp": round(ltp, 2),
                            "close": round(prev_close, 2),
                            "open": round(float(row.get("open") or ltp), 2),
                            "high": round(float(row.get("dayHigh") or ltp), 2),
                            "low": round(float(row.get("dayLow") or ltp), 2),
                            "volume": int(float(row.get("totalTradedVolume") or 0)),
                            "day_change": round(float(row.get("change") or (ltp - prev_close)), 2),
                            "day_change_pct": round(float(row.get("pChange") or 0.0), 2),
                            "ffmc": ffmc,
                            "source": "nse_official",
                            "timestamp": time.time(),
                        }
                        if idx_q == "NIFTY%2050":
                            total_ffmc += ffmc
            if by_sym:
                ranked = sorted(by_sym.items(), key=lambda kv: kv[1].get("ffmc", 0.0), reverse=True)
                top_items = ranked[:27]
                weights = {
                    k: round((v["ffmc"] / total_ffmc) * 100.0, 2) if total_ffmc > 0 else 0.0
                    for k, v in top_items
                }
                out["symbols"] = [k for k, _ in top_items]
                out["weights"] = weights
                out["quotes"] = {k: v for k, v in top_items if v.get("ltp", 0) > 0}
                out["source"] = "nse_dynamic"
                return out

            # Priority 2: Official NSE / NiftyIndices Constituent CSVs + Upstox batch live turnover weighting
            csv_urls = (
                ("NIFTY50", ("https://archives.nseindia.com/content/indices/ind_nifty50list.csv", "https://www.niftyindices.com/IndexConstituent/ind_nifty50list.csv")),
                ("BANKNIFTY", ("https://archives.nseindia.com/content/indices/ind_niftybanklist.csv", "https://www.niftyindices.com/IndexConstituent/ind_niftybanklist.csv")),
            )
            csv_meta: Dict[str, Dict[str, Any]] = {}
            for idx_tag, urls in csv_urls:
                for u in urls:
                    try:
                        rc = s.get(u, timeout=6)
                        if rc.status_code == 200 and "Symbol" in rc.text[:160]:
                            for row in csv.DictReader(io.StringIO(rc.text)):
                                sym = str(row.get("Symbol") or "").strip().upper()
                                isin = str(row.get("ISIN Code") or "").strip().upper()
                                if sym and sym not in csv_meta:
                                    csv_meta[sym] = {
                                        "isin": isin,
                                        "is_nifty50": idx_tag == "NIFTY50",
                                        "is_bank": idx_tag == "BANKNIFTY",
                                    }
                                elif sym:
                                    if idx_tag == "NIFTY50":
                                        csv_meta[sym]["is_nifty50"] = True
                                    if idx_tag == "BANKNIFTY":
                                        csv_meta[sym]["is_bank"] = True
                            break
                    except Exception:
                        continue

            if not csv_meta:
                return out

            turnover_by_sym: Dict[str, float] = {}
            upstox_quotes_raw: Dict[str, Dict[str, Any]] = {}
            isin_to_sym = {m["isin"]: sym for sym, m in csv_meta.items() if m.get("isin")}
            if isin_to_sym and getattr(settings, "UPSTOX_DATA_TOKEN", ""):
                try:
                    inst_param = ",".join(f"NSE_EQ|{isin}" for isin in list(isin_to_sym.keys())[:100])
                    ru = httpx.get(
                        "https://api.upstox.com/v2/market-quote/quotes",
                        params={"symbol": inst_param},
                        headers={"Accept": "application/json", "Authorization": f"Bearer {settings.UPSTOX_DATA_TOKEN}"},
                        timeout=8.0,
                    )
                    if ru.status_code == 200:
                        for raw_k, qv in (ru.json().get("data") or {}).items():
                            sym = str(qv.get("symbol") or raw_k.split(":")[-1] or "").strip().upper()
                            inst_tok = str(qv.get("instrument_token") or "")
                            if "|" in inst_tok:
                                mapped = isin_to_sym.get(inst_tok.split("|")[-1].strip().upper())
                                if mapped:
                                    sym = mapped
                            if sym in csv_meta:
                                ltp_v = float(qv.get("last_price") or 0.0)
                                vol_v = float(qv.get("volume") or 0.0)
                                turnover_by_sym[sym] = ltp_v * vol_v
                                upstox_quotes_raw[sym] = qv
                except Exception as ue:
                    logger.debug(f"Upstox batch turnover ranking skipped: {ue}")

            total_turn = sum(turnover_by_sym.values())
            if total_turn > 0.0:
                ranked_syms = sorted(
                    csv_meta.keys(),
                    key=lambda sm: (
                        1 if csv_meta[sm].get("is_nifty50") else 0,
                        math.sqrt(max(0.0, turnover_by_sym.get(sm, 0.0))),
                        1 if csv_meta[sm].get("is_bank") else 0,
                    ),
                    reverse=True,
                )[:27]
                dampened_scores = {
                    sm: math.sqrt(max(1.0, turnover_by_sym.get(sm, 0.0)))
                    * (1.0 if csv_meta[sm].get("is_nifty50") else 0.35)
                    for sm in ranked_syms
                }
                out["symbols"] = ranked_syms
                out["weights"] = self._normalize_capped_weights(dampened_scores, max_pct=12.0)
            else:
                ranked_syms = sorted(
                    csv_meta.keys(),
                    key=lambda sm: (1 if csv_meta[sm].get("is_nifty50") else 0, 1 if csv_meta[sm].get("is_bank") else 0, sm),
                    reverse=True,
                )[:27]
                eq_wt = round(100.0 / max(1, len(ranked_syms)), 2)
                out["symbols"] = ranked_syms
                out["weights"] = {sm: eq_wt for sm in ranked_syms}
            out["isins"] = {sm: csv_meta[sm]["isin"] for sm in out["symbols"] if csv_meta.get(sm, {}).get("isin")}
            for sm in out["symbols"]:
                if sm in upstox_quotes_raw:
                    tick = self._build_upstox_eq_tick(sm, upstox_quotes_raw[sm], out["weights"].get(sm, 0.0))
                    if tick:
                        out["quotes"][sm] = tick
            out["source"] = "nse_constituents_csv"
        except Exception as e:
            logger.debug(f"Dynamic NSE constituent discovery fallback triggered: {e}")
        return out

    def _build_upstox_eq_tick(self, sym: str, qv: Dict[str, Any], weight: float = 0.0) -> Optional[Dict[str, Any]]:
        """Normalizes a single Upstox V2 market-quote equity payload into our standard LTP:EQ schema."""
        ltp = float(qv.get("last_price") or 0.0)
        if ltp <= 0:
            return None
        net_chg = float(qv.get("net_change") or 0.0)
        ohlc = qv.get("ohlc") or {}
        prev_close = round(ltp - net_chg, 2) if net_chg != 0.0 else float(ohlc.get("close") or ltp)
        pct_chg = round((net_chg / prev_close) * 100.0, 2) if prev_close > 0 else 0.0
        tbq = float(qv.get("total_buy_quantity") or 0.0)
        tsq = float(qv.get("total_sell_quantity") or 0.0)
        if tbq > 0 and tsq > 0:
            imb = round(tbq / tsq, 2)
        elif tbq > 0:
            imb = 2.0
        elif tsq > 0:
            imb = 0.5
        else:
            imb = 1.0
        return {
            "symbol": f"EQ:{sym}",
            "ltp": round(ltp, 2),
            "close": round(prev_close, 2),
            "open": round(float(ohlc.get("open") or ltp), 2),
            "high": round(float(ohlc.get("high") or ltp), 2),
            "low": round(float(ohlc.get("low") or ltp), 2),
            "volume": int(float(qv.get("volume") or 0)),
            "day_change": round(net_chg, 2),
            "day_change_pct": pct_chg,
            "tbq": int(tbq),
            "tsq": int(tsq),
            "imbalance": imb,
            "weight": float(weight),
            "source": "upstox_quote",
            "timestamp": time.time(),
        }

    def _fetch_groww_heavyweights_sync(self) -> Dict[str, Any]:
        """Fetches real LTP, volume, change, and bid/ask imbalance via Upstox batch quotes + Groww fallback."""
        hw_data: Dict[str, Any] = {}
        symbols = self.active_heavyweights or HEAVYWEIGHT_SYMBOLS

        # Priority 1: Single batch Upstox quote call using live discovered ISINs (~0.25s for all 27)
        try:
            from core.config import settings
            import httpx

            if self.heavyweight_isins and getattr(settings, "UPSTOX_DATA_TOKEN", ""):
                isin_map = {self.heavyweight_isins[s]: s for s in symbols if s in self.heavyweight_isins}
                if isin_map:
                    inst_param = ",".join(f"NSE_EQ|{isin}" for isin in list(isin_map.keys())[:100])
                    ru = httpx.get(
                        "https://api.upstox.com/v2/market-quote/quotes",
                        params={"symbol": inst_param},
                        headers={"Accept": "application/json", "Authorization": f"Bearer {settings.UPSTOX_DATA_TOKEN}"},
                        timeout=6.0,
                    )
                    if ru.status_code == 200:
                        for raw_k, qv in (ru.json().get("data") or {}).items():
                            sym = str(qv.get("symbol") or raw_k.split(":")[-1] or "").strip().upper()
                            inst_tok = str(qv.get("instrument_token") or "")
                            if "|" in inst_tok:
                                sym = isin_map.get(inst_tok.split("|")[-1].strip().upper(), sym)
                            if sym in symbols:
                                tick = self._build_upstox_eq_tick(sym, qv, self.heavyweight_weights.get(sym, 0.0))
                                if tick:
                                    hw_data[sym] = tick
        except Exception as e:
            logger.debug(f"Upstox batch HW quote fallback to Groww: {e}")

        missing_syms = [sm for sm in symbols if sm not in hw_data]
        if not missing_syms:
            return hw_data

        from curl_cffi import requests as creq
        s = creq.Session(impersonate="chrome")
        for sym in missing_syms:
            try:
                r = s.get(
                    f"https://groww.in/v1/api/stocks_data/v1/tr_live_prices/exchange/NSE/segment/CASH/{sym}/latest",
                    timeout=3,
                )
                if r.status_code == 200:
                    d = r.json()
                    ltp = float(d.get("ltp", 0.0) or 0.0)
                    if ltp <= 0:
                        continue
                    prev_close = float(d.get("close", ltp) or ltp)
                    tbq = float(d.get("totalBuyQty") or d.get("cumulativeBuyQty") or 0)
                    tsq = float(d.get("totalSellQty") or d.get("cumulativeSellQty") or 0)
                    if tbq > 0 and tsq > 0:
                        imb = round(tbq / tsq, 2)
                    elif tbq > 0:
                        imb = 2.0  # pure bid side resting queue
                    elif tsq > 0:
                        imb = 0.5  # pure ask side resting queue
                    else:
                        imb = 1.0
                    hw_data[sym] = {
                        "symbol": f"EQ:{sym}",
                        "ltp": round(ltp, 2),
                        "close": round(prev_close, 2),
                        "open": round(float(d.get("open", ltp) or ltp), 2),
                        "high": round(float(d.get("high", ltp) or ltp), 2),
                        "low": round(float(d.get("low", ltp) or ltp), 2),
                        "volume": int(float(d.get("volume", 0) or 0)),
                        "day_change": round(float(d.get("dayChange", ltp - prev_close) or 0.0), 2),
                        "day_change_pct": round(float(d.get("dayChangePerc", 0.0) or 0.0), 2),
                        "tbq": int(tbq),
                        "tsq": int(tsq),
                        "imbalance": imb,
                        "weight": self.heavyweight_weights.get(sym, 0.0),
                        "source": "groww_live",
                        "timestamp": time.time(),
                    }
            except Exception:
                continue
        return hw_data

    def resample_ohlc_bars(
        self,
        candles_1m: List[Dict[str, Any]],
        interval_mins: int,
        time_fmt: str = "%H:%M",
    ) -> List[Dict[str, Any]]:
        """Resamples chronological 1m OHLCV bars into IST-aligned (09:15-anchored) multi-minute candles."""
        if not candles_1m or interval_mins <= 1:
            return list(candles_1m or [])
        buckets: Dict[int, Dict[str, Any]] = {}
        for bar in candles_1m:
            ts = int(bar.get("timestamp") or 0)
            o = float(bar.get("open") or 0.0)
            c = float(bar.get("close") or 0.0)
            if ts <= 0 or o <= 0 or c <= 0:
                continue
            h = float(bar.get("high") or max(o, c))
            l = float(bar.get("low") or min(o, c))
            v = int(bar.get("volume") or 0)

            dt_ist = datetime.datetime.fromtimestamp(ts, tz=self.tz)
            day_open_dt = dt_ist.replace(hour=9, minute=15, second=0, microsecond=0)
            open_epoch = int(day_open_dt.timestamp())
            mins_off = max(0, (ts - open_epoch) // 60)
            bucket_idx = mins_off // interval_mins
            b_ts = open_epoch + (bucket_idx * interval_mins * 60)

            existing = buckets.get(b_ts)
            if existing is None:
                b_dt = datetime.datetime.fromtimestamp(b_ts, tz=self.tz)
                buckets[b_ts] = {
                    "timestamp": b_ts,
                    "time": b_dt.strftime(time_fmt),
                    "open": round(o, 2),
                    "high": round(h, 2),
                    "low": round(l, 2),
                    "close": round(c, 2),
                    "volume": v,
                }
            else:
                if h > existing["high"]:
                    existing["high"] = round(h, 2)
                if l < existing["low"]:
                    existing["low"] = round(l, 2)
                existing["close"] = round(c, 2)
                existing["volume"] += v
        return [buckets[k] for k in sorted(buckets.keys())]

    def _fetch_upstox_candles_sync(
        self,
        norm_key: str,
        iv_lower: str,
        req_days: int,
        time_fmt: str,
    ) -> List[Dict[str, Any]]:
        """Fetches authoritative exchange OHLC candles via Upstox V3 with historical tail caching & 429 guard."""
        token = getattr(settings, "UPSTOX_DATA_TOKEN", "")
        if not token or time.time() < self._upstox_backoff_until:
            return []

        upstox_key_map = {
            "NIFTY50": "NSE_INDEX|Nifty 50",
            "BANKNIFTY": "NSE_INDEX|Nifty Bank",
            "INDIAVIX": "NSE_INDEX|India VIX",
            "NIFTYIT": "NSE_INDEX|Nifty IT",
        }
        inst_key = upstox_key_map.get(norm_key)
        if not inst_key:
            return []

        spec_map = {
            "1m": ("minutes", 1, 28),
            "3m": ("minutes", 3, 28),
            "5m": ("minutes", 5, 28),
            "15m": ("minutes", 15, 28),
            "30m": ("minutes", 30, 85),
            "1h": ("hours", 1, 85),
            "60m": ("hours", 1, 85),
            "1d": ("days", 1, 3650),
            "1wk": ("weeks", 1, 7300),
            "1w": ("weeks", 1, 7300),
        }
        unit, iv_num, max_chunk_days = spec_map.get(iv_lower, ("minutes", 1, 28))
        encoded_key = quote(inst_key, safe="")
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        now_ist = datetime.datetime.now(self.tz)
        end_dt = now_ist.date()
        start_dt = end_dt - datetime.timedelta(days=req_days)
        today_iso = end_dt.isoformat()

        by_ts: Dict[int, Dict[str, Any]] = {}
        cache_key = f"{norm_key}:{iv_lower}:{req_days}"
        hist_cached = self._hist_tail_cache.get(cache_key)
        reuse_hist = (
            unit in ("minutes", "hours")
            and req_days <= 5
            and hist_cached is not None
            and hist_cached[0] == today_iso
            and (time.time() - hist_cached[1]) < 3600.0
        )

        try:
            with httpx.Client(timeout=10.0) as client:
                if reuse_hist:
                    by_ts.update(hist_cached[2])
                else:
                    cur_to = end_dt
                    chunks = 0
                    while cur_to >= start_dt and chunks < 4:
                        cur_from = max(start_dt, cur_to - datetime.timedelta(days=max_chunk_days))
                        hist_url = (
                            f"https://api.upstox.com/v3/historical-candle/{encoded_key}"
                            f"/{unit}/{iv_num}/{cur_to.isoformat()}/{cur_from.isoformat()}"
                        )
                        r = client.get(hist_url, headers=headers)
                        if r.status_code == 200:
                            for c in r.json().get("data", {}).get("candles", []):
                                if len(c) >= 5 and c[4] is not None:
                                    dt_bar = datetime.datetime.fromisoformat(str(c[0]))
                                    ts = int(dt_bar.timestamp())
                                    dt_ist = dt_bar.astimezone(self.tz)
                                    by_ts[ts] = {
                                        "timestamp": ts,
                                        "time": dt_ist.strftime(time_fmt),
                                        "open": round(float(c[1]), 2),
                                        "high": round(float(c[2]), 2),
                                        "low": round(float(c[3]), 2),
                                        "close": round(float(c[4]), 2),
                                        "volume": int(c[5] or 0) if len(c) > 5 else 0,
                                    }
                        elif r.status_code == 429:
                            self._upstox_backoff_until = time.time() + 60.0
                            logger.warning("Upstox V3 rate limit (429): cooling candle requests for 60s.")
                            break
                        elif r.status_code == 401:
                            return []
                        cur_to = cur_from - datetime.timedelta(days=1)
                        chunks += 1
                    if by_ts and unit in ("minutes", "hours") and req_days <= 5:
                        self._hist_tail_cache[cache_key] = (today_iso, time.time(), dict(by_ts))

                # Merge today's live intraday bars cleanly (fast single HTTP call)
                if unit in ("minutes", "hours") and time.time() >= self._upstox_backoff_until:
                    intra_url = f"https://api.upstox.com/v3/historical-candle/intraday/{encoded_key}/{unit}/{iv_num}"
                    ri = client.get(intra_url, headers=headers)
                    if ri.status_code == 200:
                        for c in ri.json().get("data", {}).get("candles", []):
                            if len(c) >= 5 and c[4] is not None:
                                dt_bar = datetime.datetime.fromisoformat(str(c[0]))
                                ts = int(dt_bar.timestamp())
                                dt_ist = dt_bar.astimezone(self.tz)
                                by_ts[ts] = {
                                    "timestamp": ts,
                                    "time": dt_ist.strftime(time_fmt),
                                    "open": round(float(c[1]), 2),
                                    "high": round(float(c[2]), 2),
                                    "low": round(float(c[3]), 2),
                                    "close": round(float(c[4]), 2),
                                    "volume": int(c[5] or 0) if len(c) > 5 else 0,
                                }
                    elif ri.status_code == 429:
                        self._upstox_backoff_until = time.time() + 60.0
        except Exception as e:
            logger.debug(f"Upstox V3 candles failed for {norm_key} ({iv_lower}/{req_days}d): {e}")
            if not by_ts:
                return []

        if not by_ts:
            return []
        ordered = [by_ts[k] for k in sorted(by_ts.keys())]
        if req_days <= 5 and iv_lower == "1m":
            return ordered[-380:]
        if len(ordered) > 2500:
            return ordered[-2500:]
        return ordered

    def _fetch_real_candles_sync(
        self,
        symbol_key: str,
        interval: Any = "1m",
        range_str: str = "1D",
    ) -> List[Dict[str, Any]]:
        """
        Fetches real OHLC candles across intraday (1m..1h) and long-term (1d/1wk across 1M..MAX):
        Priority 1: Upstox V3 Historical & Intraday Candles (1-year Analytics Token, non-delayed)
        Priority 2: Groww Charting Service
        Priority 3: Yahoo Finance
        """
        sym_upper = symbol_key.upper()
        if "BANK" in sym_upper:
            norm_key, groww_sym, yf_sym = "BANKNIFTY", "BANKNIFTY", "^NSEBANK"
        elif "VIX" in sym_upper:
            norm_key, groww_sym, yf_sym = "INDIAVIX", None, "^INDIAVIX"
        elif "IT" in sym_upper:
            norm_key, groww_sym, yf_sym = "NIFTYIT", "CNXIT", "^CNXIT"
        else:
            norm_key, groww_sym, yf_sym = "NIFTY50", "NIFTY", "^NSEI"

        # Accept either int (1, 3, 5) or string ("1m", "15m", "1h", "1d", "1wk")
        if isinstance(interval, int):
            iv = f"{interval}m"
        else:
            iv = str(interval or "1m").strip()

        iv_lower = iv.lower()
        groww_interval_mins = {
            "1m": 1,
            "3m": 3,
            "5m": 5,
            "15m": 15,
            "30m": 30,
            "1h": 60,
            "60m": 60,
            "1d": 1440,
        }
        range_days_map = {
            "1D": 5,     # 5 calendar days guarantees latest active trading session on weekends/holidays
            "5D": 7,
            "1M": 32,
            "3M": 95,
            "6M": 185,
            "1Y": 370,
            "5Y": 1830,
            "MAX": 7300,
        }
        r_upper = (range_str or "1D").upper()
        if r_upper not in range_days_map:
            r_upper = "1Y" if iv_lower in ("1d", "1wk", "1w") else ("6M" if iv_lower in ("1h", "60m") else "1D")

        is_daily_or_weekly = iv_lower in ("1d", "1wk", "1w")
        time_fmt = "%d %b %y" if is_daily_or_weekly else "%H:%M"
        req_days = range_days_map[r_upper]

        # 1. Try Upstox V3 Historical/Intraday Candles first
        upstox_candles = self._fetch_upstox_candles_sync(norm_key, iv_lower, req_days, time_fmt)
        if upstox_candles:
            return upstox_candles

        candles: List[Dict[str, Any]] = []

        # 2. Fallback: Groww Charting Service when range <= 1Y and interval supported by Groww
        groww_mins = groww_interval_mins.get(iv_lower)
        max_groww_days = 10 if (groww_mins or 999) <= 5 else (32 if (groww_mins or 999) <= 15 else (95 if (groww_mins or 999) <= 60 else 400))
        if groww_sym and groww_mins and req_days <= max_groww_days:
            try:
                from curl_cffi import requests as creq
                end_ms = int(time.time() * 1000)
                start_ms = end_ms - (req_days * 24 * 3600 * 1000)
                url = (
                    f"https://groww.in/v1/api/charting_service/v2/chart/delayed/exchange/NSE/segment/CASH/{groww_sym}"
                    f"?endTimeInMillis={end_ms}&intervalInMinutes={groww_mins}&startTimeInMillis={start_ms}"
                )
                r = creq.get(url, impersonate="chrome", timeout=8)
                if r.status_code == 200:
                    raw = r.json().get("candles", [])
                    # On 1D default view keep ~390 recent bars covering full 09:15-15:40 IST NSE F&O session
                    if r_upper == "1D" and groww_mins == 1:
                        raw = raw[-390:]
                    elif len(raw) > 2500:
                        raw = raw[-2500:]
                    for c in raw:
                        if len(c) >= 5 and c[4] is not None:
                            ts = int(c[0])
                            dt_ist = datetime.datetime.fromtimestamp(ts, tz=self.tz)
                            candles.append({
                                "timestamp": ts,
                                "time": dt_ist.strftime(time_fmt),
                                "open": round(float(c[1]), 2),
                                "high": round(float(c[2]), 2),
                                "low": round(float(c[3]), 2),
                                "close": round(float(c[4]), 2),
                                "volume": int(c[5] or 0) if len(c) > 5 else 0,
                            })
                    if candles:
                        return candles
            except Exception as e:
                logger.debug(f"Groww candles failed for {norm_key} ({iv_lower}/{r_upper}): {e}")

        # 2. Fallback & Long-Horizon Source: Yahoo Finance
        try:
            import yfinance as yf
            yf_period_map = {
                "1D": "5d",
                "5D": "5d",
                "1M": "1mo",
                "3M": "3mo",
                "6M": "6mo",
                "1Y": "1y",
                "5Y": "5y",
                "MAX": "max",
            }
            yf_period = yf_period_map.get(r_upper, "1mo")

            # Enforce Yahoo interval retention limits cleanly
            if iv_lower == "1m":
                yf_interval, yf_period = "1m", ("5d" if req_days <= 7 else "7d")
            elif iv_lower == "3m":
                # Resample 1m into exact 3m bars when Yahoo fallback is needed
                yf_interval, yf_period = "1m", "5d"
            elif iv_lower in ("5m", "15m", "30m"):
                yf_interval = iv_lower
                if req_days > 55:
                    yf_period = "1mo"
            elif iv_lower in ("1h", "60m"):
                yf_interval = "1h"
                if req_days > 700:
                    yf_period = "2y"
            elif iv_lower in ("1wk", "1w"):
                yf_interval = "1wk"
            elif iv_lower == "1d":
                yf_interval = "1d"
            else:
                yf_interval = "1m"

            df = yf.Ticker(yf_sym).history(period=yf_period, interval=yf_interval)
            if not df.empty:
                if iv_lower == "3m" and yf_interval == "1m":
                    agg = {"Open": "first", "High": "max", "Low": "min", "Close": "last"}
                    if "Volume" in df.columns:
                        agg["Volume"] = "sum"
                    df = df.resample("3min").agg(agg).dropna(subset=["Open", "Close"])

                if r_upper == "1D" and iv_lower == "1m":
                    df = df.tail(380)
                elif len(df) > 2500:
                    df = df.tail(2500)

                for idx_ts, row in df.iterrows():
                    dt_ist = idx_ts.tz_convert(self.tz) if idx_ts.tzinfo else self.tz.localize(idx_ts)
                    candles.append({
                        "timestamp": int(dt_ist.timestamp()),
                        "time": dt_ist.strftime(time_fmt),
                        "open": round(float(row["Open"]), 2),
                        "high": round(float(row["High"]), 2),
                        "low": round(float(row["Low"]), 2),
                        "close": round(float(row["Close"]), 2),
                        "volume": int(row.get("Volume", 0) or 0),
                    })
        except Exception as e:
            logger.warning(f"Yahoo candles fallback failed for {norm_key} ({iv_lower}/{r_upper}): {e}")

        return candles

    def _record_live_fut_volume(self, metric_key: str, fut_vol: int, today_iso: str, tick_ts: float) -> None:
        """Accumulates per-1m futures bar volume in O(1) directly from live ticks (0 extra API calls)."""
        if fut_vol <= 0 or metric_key not in self._fut_bar_vols:
            return
        prev = self._fut_vol_track.get(metric_key)
        if prev and prev[0] == today_iso:
            dv = fut_vol - prev[1]
            if 0 < dv <= 2_500_000:
                m_ts = (int(tick_ts or time.time()) // 60) * 60
                bucket = self._fut_bar_vols[metric_key]
                bucket[m_ts] = bucket.get(m_ts, 0) + dv
                if len(bucket) > 450:
                    for old_ts in sorted(bucket.keys())[:-400]:
                        del bucket[old_ts]
        self._fut_vol_track[metric_key] = (today_iso, fut_vol)

    def _sync_fut_intraday_vols_sync(self, metric_key: str, fut_inst_key: str) -> Dict[int, int]:
        """Fetches today's 1m futures volume once per 5m (when token & key valid) to backfill morning chart bars."""
        token = getattr(settings, "UPSTOX_DATA_TOKEN", "")
        if not token or not fut_inst_key or time.time() < self._upstox_backoff_until:
            return {}
        try:
            url = f"https://api.upstox.com/v3/historical-candle/intraday/{quote(fut_inst_key, safe='')}/minutes/1"
            headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
            with httpx.Client(timeout=8.0) as client:
                r = client.get(url, headers=headers)
                if r.status_code == 200:
                    vols: Dict[int, int] = {}
                    for c in r.json().get("data", {}).get("candles", []):
                        if len(c) > 5 and c[5]:
                            ts = int(datetime.datetime.fromisoformat(str(c[0])).timestamp())
                            v = int(c[5] or 0)
                            if v > 0:
                                vols[ts] = v
                    return vols
                if r.status_code == 429:
                    self._upstox_backoff_until = time.time() + 60.0
        except Exception as e:
            logger.debug(f"Futures intraday volume backfill skipped for {metric_key}: {e}")
        return {}

    async def _attach_futures_volume(self, metric_key: str, candles: List[Dict[str, Any]], is_active_win: bool) -> List[Dict[str, Any]]:
        """Merges cached/live Futures 1m bar volumes onto zero-volume Spot candles with minimal/zero steady-state load."""
        if not candles:
            return candles
        bucket = self._fut_bar_vols.setdefault(metric_key, {})
        now_ts = time.time()
        last_sync = self._last_fut_vol_sync_ts.get(metric_key, 0.0)
        if is_active_win and (now_ts - last_sync) >= 300.0 and now_ts >= self._upstox_backoff_until:
            fut_keys_doc = await redis_db.get_json("SYSTEM:FUT_KEYS") or {}
            fut_inst_key = str(fut_keys_doc.get(metric_key) or "")
            if fut_inst_key:
                self._last_fut_vol_sync_ts[metric_key] = now_ts
                api_vols = await asyncio.to_thread(self._sync_fut_intraday_vols_sync, metric_key, fut_inst_key)
                for ts, v in api_vols.items():
                    if v > bucket.get(ts, 0):
                        bucket[ts] = v
        if bucket:
            for c in candles:
                if int(c.get("volume") or 0) <= 0:
                    fv = bucket.get(int(c.get("timestamp") or 0))
                    if fv:
                        c["volume"] = fv
        return candles

    async def _advance_fut_cvd(
        self,
        metric_key: str,
        fut_doc: Dict[str, Any],
        today_iso: str,
        now_ts: float,
        require_stale: bool = False,
    ) -> None:
        """Advances day-isolated futures CVD safely with rollover and source-switch guards."""
        fut_vol = int(fut_doc.get("volume") or 0)
        fut_ltp = float(fut_doc.get("ltp") or 0.0)
        fut_src = str(fut_doc.get("source") or "")
        if fut_ltp <= 0 or fut_vol <= 0:
            return
        self._record_live_fut_volume(metric_key, fut_vol, today_iso, float(fut_doc.get("timestamp") or now_ts))

        cvd_doc = await redis_db.get_json(f"METRIC:CVD:{metric_key}") or {}
        is_today = cvd_doc.get("date") == today_iso
        if not is_today:
            self._cvd_state[metric_key] = 0
            cvd_age = 999.0
        else:
            cvd_age = now_ts - float(cvd_doc.get("updated_at") or 0.0)

        if require_stale and cvd_age <= 12.0:
            return

        prev_f = self._prev_fut_state.get(metric_key)
        if prev_f and prev_f.get("date") == today_iso and prev_f.get("source", fut_src) == fut_src:
            dv = fut_vol - int(prev_f.get("volume") or fut_vol)
            if 0 < dv <= 2500000:
                base_cvd = int(cvd_doc.get("cvd", self._cvd_state[metric_key])) if is_today else 0
                direction = 1 if fut_ltp > float(prev_f["ltp"]) else (-1 if fut_ltp < float(prev_f["ltp"]) else 0)
                if direction != 0 or not is_today:
                    self._cvd_state[metric_key] = base_cvd + (direction * dv)
                    await redis_db.set_json(
                        f"METRIC:CVD:{metric_key}",
                        {"cvd": int(self._cvd_state[metric_key]), "date": today_iso, "updated_at": now_ts},
                    )
        self._prev_fut_state[metric_key] = {
            "ltp": fut_ltp,
            "volume": fut_vol,
            "source": fut_src,
            "date": today_iso,
        }

    async def poll_once(self):
        """Executes a rate-limit-aware live market snapshot across indices, futures, options, heavyweights, and candles."""
        self._cycle_count += 1
        now_ts = time.time()
        from strategy_engine.state_builder import get_active_market_window_status

        is_active_win, _ = get_active_market_window_status()
        if is_active_win:
            self._last_offhours_http_ts = 0.0
        elif self._cycle_count > 1 and (now_ts - self._last_offhours_http_ts) < 1800.0:
            # Market closed (15:45-08:30/weekend/holiday): conserve NSE/Upstox/Groww APIs between 30m refreshes
            n_c, v_c = await asyncio.gather(
                redis_db.get_json("LTP:INDEX:NIFTY50"),
                redis_db.get_json("LTP:INDEX:INDIAVIX"),
            )
            await redis_db.set_json(
                "SYSTEM:FEED_STATUS",
                {
                    "primary_feed": "NSE_OFFICIAL + GROWW + YAHOO (OFF_HOURS_QUIET)",
                    "last_poll_ts": now_ts,
                    "nifty_ltp": float((n_c or {}).get("ltp") or 0.0),
                    "vix_ltp": float((v_c or {}).get("ltp") or 0.0),
                    "cycle": self._cycle_count,
                },
            )
            return

        ws_nifty_fresh, ws_fut_fresh = await asyncio.gather(
            self._is_upstox_ws_fresh("LTP:INDEX:NIFTY50", max_age_sec=8.0),
            self._is_upstox_ws_fresh("LTP:FUT:NIFTY:CURR", max_age_sec=10.0),
        )
        nse_ready = now_ts >= self._nse_backoff_until
        indices_interval = 12.0 if ws_nifty_fresh else 3.0
        oc_interval = 20.0 if (ws_nifty_fresh and ws_fut_fresh) else 4.0
        if not is_active_win:
            self._last_offhours_http_ts = now_ts

        # 1. Indices + VIX + Official 50-stock A/D Ratio (throttled cleanly when Upstox WS is live)
        indices: Dict[str, Any] = {}
        if nse_ready and (now_ts - self._last_nse_indices_ts) >= indices_interval:
            indices = await asyncio.to_thread(self._fetch_nse_indices_sync)
            self._last_nse_indices_ts = now_ts
            for internal_sym, data in indices.items():
                if not internal_sym.startswith("INDEX:"):
                    continue
                redis_key = f"LTP:{internal_sym}"
                if not await self._is_upstox_ws_fresh(redis_key):
                    await redis_db.set_json(redis_key, data)

        n50 = indices.get("INDEX:NIFTY50", {})
        if n50.get("advances") is not None and n50.get("declines") is not None:
            adv = int(n50["advances"])
            dec = int(n50["declines"])
            if adv + dec > 0:
                await redis_db.set_json(
                    "METRIC:AD_RATIO",
                    {
                        "advances": adv,
                        "declines": dec,
                        "unchanged": int(n50.get("unchanged", 0)),
                        "ratio": round(adv / max(dec, 1), 2),
                        "source": "nse_official",
                        "updated_at": now_ts,
                    },
                )

        n_cached, bn_cached, vix_cached = await asyncio.gather(
            redis_db.get_json("LTP:INDEX:NIFTY50"),
            redis_db.get_json("LTP:INDEX:NIFTYBANK"),
            redis_db.get_json("LTP:INDEX:INDIAVIX"),
        )
        nifty_spot = float((n50 or n_cached or {}).get("ltp") or 0.0)
        bank_spot = float((indices.get("INDEX:NIFTYBANK") or bn_cached or {}).get("ltp") or 0.0)
        vix_spot_val = float((indices.get("INDEX:INDIAVIX") or vix_cached or {}).get("ltp") or 0.0)

        # 2. Futures + Option Chain + Vollib Greeks (throttled when Upstox WS is streaming cleanly)
        today_ist = datetime.datetime.now(self.tz).date()
        today_iso = today_ist.isoformat()
        if getattr(self, "_cvd_date", "") != today_iso:
            self._cvd_date = today_iso
            self._cvd_state = {"NIFTY50": 0, "BANKNIFTY": 0}
            self._prev_fut_state.clear()
        if nse_ready and (now_ts - self._last_nse_oc_ts) >= oc_interval:
            self._last_nse_oc_ts = now_ts
            for idx_name, spot_val in (("NIFTY", nifty_spot), ("BANKNIFTY", bank_spot)):
                lot_redis = await redis_db.redis.get(f"SYSTEM:LOT:{idx_name}")
                if lot_redis:
                    try:
                        if int(lot_redis) > 0:
                            self._lot_sizes[idx_name] = int(lot_redis)
                    except Exception:
                        pass
                deriv = await asyncio.to_thread(self._fetch_nse_derivatives_sync, idx_name, spot_val)
                if deriv.get("expiry") and self._parse_nse_expiry(deriv["expiry"]) >= today_ist:
                    await redis_db.set_json(f"SYSTEM:EXPIRY:{idx_name}", {"expiry_date": deriv["expiry"]})
                await redis_db.redis.set(f"SYSTEM:LOT:{idx_name}", str(deriv.get("lot_size", 65)))

                metric_key = "NIFTY50" if idx_name == "NIFTY" else "BANKNIFTY"

                fut = deriv.get("futures")
                if fut:
                    if fut.get("expiry_date") and self._parse_nse_expiry(fut["expiry_date"]) >= today_ist:
                        await redis_db.set_json(f"SYSTEM:FUT_EXPIRY:{idx_name}", {"expiry_date": fut["expiry_date"]})
                    fut_key = f"LTP:{fut['symbol']}"
                    if not await self._is_upstox_ws_fresh(fut_key):
                        await redis_db.set_json(fut_key, fut)
                        if fut.get("vwap", 0) > 0:
                            await redis_db.set_json(
                                f"METRIC:VWAP:{metric_key}",
                                {"vwap": fut["vwap"], "date": today_iso, "updated_at": now_ts},
                            )
                        await self._advance_fut_cvd(metric_key, fut, today_iso, now_ts, require_stale=False)

                opts = deriv.get("options", [])
                if opts:
                    for opt in opts:
                        opt_key = f"LTP:{opt['symbol']}"
                        if not await self._is_upstox_ws_fresh(opt_key):
                            await redis_db.set_json(opt_key, opt, expire=7200)
                            await redis_db.set_json(
                                f"GREEKS:{opt['symbol']}",
                                {
                                    "iv": opt["iv"],
                                    "delta": opt["delta"],
                                    "gamma": opt["gamma"],
                                    "theta": opt["theta"],
                                    "vega": opt["vega"],
                                    "rho": opt["rho"],
                                    "source": "nse_vollib",
                                },
                                expire=7200,
                            )

                    await self.greeks.calculate_pcr(f"INDEX:{metric_key}")
                    await self.greeks.calculate_max_pain(f"INDEX:{metric_key}")
                    await self.greeks.calculate_gex(f"INDEX:{metric_key}")

        # 2.5 Zero-network Redis Watchdog: if OrderflowEngine lags while Upstox WS futures stream is live,
        # keep METRIC:VWAP & METRIC:CVD advancing monotonically from live LTP:FUT:*:CURR ticks.
        for idx_name, metric_key in (("NIFTY", "NIFTY50"), ("BANKNIFTY", "BANKNIFTY")):
            fut_live = await redis_db.get_json(f"LTP:FUT:{idx_name}:CURR")
            if not fut_live or not fut_live.get("ltp"):
                continue
            fut_ts = float(fut_live.get("timestamp") or 0.0)
            vwap_val = float(fut_live.get("vwap") or 0.0)
            if vwap_val > 0:
                vwap_doc = await redis_db.get_json(f"METRIC:VWAP:{metric_key}") or {}
                vwap_ts = float(vwap_doc.get("updated_at") or 0.0)
                if vwap_doc.get("date") != today_iso or fut_ts > vwap_ts + 10.0 or not vwap_doc.get("vwap"):
                    await redis_db.set_json(
                        f"METRIC:VWAP:{metric_key}",
                        {"vwap": round(vwap_val, 2), "date": today_iso, "updated_at": fut_ts or now_ts},
                    )

            await self._advance_fut_cvd(metric_key, fut_live, today_iso, now_ts, require_stale=True)

        # 3. Dynamic Heavyweights Discovery (re-rank post-09:20 once cash liquidity settles; 6h TTL for dynamic, 15m for CSV fallback)
        seeded_quotes = False
        now_ist_dt = datetime.datetime.now(self.tz)
        now_ist_mins = now_ist_dt.hour * 60 + now_ist_dt.minute
        const_ttl = 21600.0 if self._last_constituents_source == "nse_dynamic" else 900.0
        post_open_upgrade = self._last_constituents_preopen and now_ist_mins >= (9 * 60 + 20)
        if post_open_upgrade or (time.time() - self._last_constituents_ts) >= const_ttl:
            const_data = await asyncio.to_thread(self._fetch_nse_constituents_sync)
            if const_data.get("symbols"):
                self.active_heavyweights = const_data["symbols"]
                self.heavyweight_weights = const_data["weights"]
                self.heavyweight_isins = const_data.get("isins", {})
                self._last_constituents_ts = time.time()
                self._last_constituents_source = str(const_data.get("source") or "nse_constituents_csv")
                self._last_constituents_preopen = now_ist_mins < (9 * 60 + 20)
                await redis_db.set_json(
                    "SYSTEM:HEAVYWEIGHTS",
                    {
                        "symbols": self.active_heavyweights,
                        "weights": self.heavyweight_weights,
                        "source": self._last_constituents_source,
                        "updated_at": time.time(),
                    },
                )
                quotes_map = const_data.get("quotes") or {}
                for q_sym, q_tick in quotes_map.items():
                    eq_key = f"LTP:EQ:{q_sym}"
                    if not await self._is_upstox_ws_fresh(eq_key, max_age_sec=15.0):
                        await redis_db.set_json(eq_key, q_tick)
                        await redis_db.set_json(f"METRIC:IMBALANCE:EQ:{q_sym}", {"ratio": q_tick.get("imbalance", 1.0)})
                seeded_quotes = len(quotes_map) >= 20
            elif self._last_constituents_ts == 0.0:
                self._last_constituents_ts = time.time() - 21000.0  # Retry in ~10m if NSE briefly offline
                existing_hw = await redis_db.get_json("SYSTEM:HEAVYWEIGHTS")
                if not existing_hw:
                    await redis_db.set_json(
                        "SYSTEM:HEAVYWEIGHTS",
                        {"symbols": list(HEAVYWEIGHT_SYMBOLS), "weights": {}, "source": "fallback", "updated_at": time.time()},
                    )

        # Skip redundant equity HTTP polling when just seeded cleanly or Upstox WS is active
        if (not seeded_quotes) and (self._cycle_count == 1 or self._cycle_count % 2 == 0):
            probe_syms = (self.active_heavyweights or HEAVYWEIGHT_SYMBOLS)[:3]
            ws_hw_live = all(
                await asyncio.gather(*(self._is_upstox_ws_fresh(f"LTP:EQ:{ps}", max_age_sec=15.0) for ps in probe_syms))
            )
            if not ws_hw_live:
                hw_map = await asyncio.to_thread(self._fetch_groww_heavyweights_sync)
                for sym, hw_tick in hw_map.items():
                    eq_key = f"LTP:EQ:{sym}"
                    if not await self._is_upstox_ws_fresh(eq_key, max_age_sec=15.0):
                        await redis_db.set_json(eq_key, hw_tick)
                        await redis_db.set_json(f"METRIC:IMBALANCE:EQ:{sym}", {"ratio": hw_tick["imbalance"]})

        # 4. Real 1-Minute Intraday Candles (single fast /intraday call every 5s in live hours for fresh ORB/RSI/momentum)
        candle_interval = 5.0 if is_active_win else 30.0
        if (time.time() - self._last_candles_ts) >= candle_interval:
            n_candles, bn_candles = await asyncio.gather(
                asyncio.to_thread(self._fetch_real_candles_sync, "NIFTY50", 1),
                asyncio.to_thread(self._fetch_real_candles_sync, "BANKNIFTY", 1),
            )
            if n_candles:
                await self._attach_futures_volume("NIFTY50", n_candles, is_active_win)
                await redis_db.set_json("CHART:CANDLES:NIFTY50", {"candles": n_candles, "updated_at": time.time()})
            if bn_candles:
                await self._attach_futures_volume("BANKNIFTY", bn_candles, is_active_win)
                await redis_db.set_json("CHART:CANDLES:BANKNIFTY", {"candles": bn_candles, "updated_at": time.time()})
            self._last_candles_ts = time.time()

        await redis_db.set_json(
            "SYSTEM:FEED_STATUS",
            {
                "primary_feed": "UPSTOX_WS + NSE_OFFICIAL + GROWW" if ws_nifty_fresh else "NSE_OFFICIAL + GROWW + YAHOO",
                "last_poll_ts": time.time(),
                "nifty_ltp": nifty_spot,
                "vix_ltp": vix_spot_val,
                "cycle": self._cycle_count,
            },
        )
        logger.info(
            f"Live Feed Synced [#{self._cycle_count}] -> NIFTY: {nifty_spot} | BANK: {bank_spot} | "
            f"VIX: {vix_spot_val}"
        )

    async def run(self):
        from strategy_engine.state_builder import get_active_market_window_status

        self.is_running = True
        logger.info("LiveMarketPoller started (Real-time Exchange & Groww Ingestion).")
        while self.is_running:
            t_cycle = time.time()
            try:
                await self.poll_once()
            except Exception as e:
                logger.error(f"LiveMarketPoller cycle failed: {e}")
            elapsed = time.time() - t_cycle
            is_active_win, secs_to_active = get_active_market_window_status()
            sleep_s = max(0.3, 2.0 - elapsed) if is_active_win else min(60.0, max(2.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def stop(self):
        self.is_running = False
        logger.info("LiveMarketPoller stopped.")
