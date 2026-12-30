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
        self._last_nse_ad_ts: float = 0.0
        self._last_nse_oc_ts: float = 0.0
        self._last_upstox_quotes_ts: float = 0.0
        self._upstox_opt_expiries: Dict[str, str] = {}
        self._last_offhours_http_ts: float = 0.0
        self._fut_bar_vols: Dict[str, Dict[int, int]] = {"NIFTY50": {}, "BANKNIFTY": {}}
        self._fut_vol_track: Dict[str, tuple[str, int]] = {}
        self._last_fut_vol_sync_ts: Dict[str, float] = {}
        self._orb_hist_date: str = ""
        self._orb_hist_attempt_ts: float = 0.0

    async def _refresh_orb_width_history(self, today_iso: str) -> None:
        """Stores the previous sessions' NIFTY opening-range widths for the narrow-ORB playbook (once per day)."""
        from strategy_engine.orb_trend_day import MIN_HISTORY_SESSIONS, compute_or_width_history

        self._orb_hist_attempt_ts = time.time()
        try:
            candles = await asyncio.to_thread(self._fetch_real_candles_sync, "NIFTY50", "5m", "1M", 5000)
            hist = compute_or_width_history(candles or [], today_iso)
        except Exception as e:
            logger.warning(f"ORB width history refresh failed: {e}")
            return
        if len(hist["widths"]) < MIN_HISTORY_SESSIONS:
            logger.warning(f"ORB width history incomplete ({len(hist['widths'])} sessions); retrying in 5m.")
            return
        await redis_db.set_json(
            "METRIC:ORB_HIST:NIFTY50",
            {**hist, "as_of": today_iso, "updated_at": time.time()},
        )
        self._orb_hist_date = today_iso
        logger.info(f"ORB width history ready: {len(hist['widths'])} sessions through {hist['days'][-1]}.")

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
        """True when ANY sub-second broker WebSocket stream (`upstox_ws` or paid `groww_ws`) updated recently."""
        try:
            existing = await redis_db.get_json(redis_key)
            if existing and existing.get("source") in ("upstox_ws", "groww_ws"):
                ts = float(existing.get("timestamp", 0) or 0)
                if (time.time() - ts) < max_age_sec:
                    return True
        except Exception:
            pass
        return False

    async def _is_fast_broker_fresh(self, redis_key: str, max_age_sec: float = 8.0) -> bool:
        """True when a sub-second/REST broker feed (Upstox WS/REST or Groww WS/Live) updated recently."""
        try:
            existing = await redis_db.get_json(redis_key)
            if existing and existing.get("source") in ("upstox_ws", "groww_ws", "upstox_rest", "groww_live"):
                ts = float(existing.get("timestamp", 0) or 0)
                if (time.time() - ts) < max_age_sec:
                    return True
        except Exception:
            pass
        return False

    def _fetch_upstox_live_quotes_sync(
        self,
        cached_fut_keys: Optional[Dict[str, str]] = None,
        open_opt_keys: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """
        Single sub-500ms Upstox V2 market-quote batch for Indices + Futures (+ VWAP/OI/Vol)
        and active Open Position options using read-only UPSTOX_DATA_TOKEN.
        """
        out: Dict[str, Any] = {}
        token = (getattr(settings, "UPSTOX_DATA_TOKEN", "") or "").strip()
        if not token or time.time() < self._upstox_backoff_until:
            return out

        key_to_internal: Dict[str, str] = {
            "NSE_INDEX|Nifty 50": "INDEX:NIFTY50",
            "NSE_INDEX|Nifty Bank": "INDEX:NIFTYBANK",
            "NSE_INDEX|Nifty IT": "INDEX:NIFTYIT",
            "NSE_INDEX|India VIX": "INDEX:INDIAVIX",
        }
        fut_keys = cached_fut_keys or {}
        if fut_keys.get("NIFTY50"):
            key_to_internal[str(fut_keys["NIFTY50"])] = "FUT:NIFTY:CURR"
        if fut_keys.get("BANKNIFTY"):
            key_to_internal[str(fut_keys["BANKNIFTY"])] = "FUT:BANKNIFTY:CURR"
        for opt_sym, opt_ikey in (open_opt_keys or {}).items():
            if opt_ikey:
                key_to_internal[str(opt_ikey)] = str(opt_sym)

        try:
            r = httpx.get(
                "https://api.upstox.com/v2/market-quote/quotes",
                params={"instrument_key": ",".join(key_to_internal.keys())},
                headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
                timeout=4.0,
            )
            if r.status_code == 429:
                self._upstox_backoff_until = time.time() + 30.0
                return out
            if r.status_code != 200:
                return out

            now_ts = time.time()
            for raw_k, qv in (r.json().get("data") or {}).items():
                if not isinstance(qv, dict):
                    continue
                inst_tok = str(qv.get("instrument_token") or raw_k or "").strip()
                internal_sym = key_to_internal.get(inst_tok)
                if not internal_sym:
                    continue
                ltp = float(qv.get("last_price") or 0.0)
                if ltp <= 0:
                    continue
                ohlc = qv.get("ohlc") or {}
                ohlc_close = float(ohlc.get("close") or ltp)
                net_chg_raw = qv.get("net_change")
                if net_chg_raw is not None:
                    chg = float(net_chg_raw)
                    prev_close = round(ltp - chg, 2) if abs(ltp - chg) > 0 else ohlc_close
                else:
                    prev_close = ohlc_close
                    chg = round(ltp - prev_close, 2)
                pct = round((chg / prev_close) * 100.0, 2) if prev_close > 0 else 0.0
                vol = int(float(qv.get("volume") or 0))
                oi = int(float(qv.get("oi") or 0))
                avg_p = float(qv.get("average_price") or 0.0)
                depth = qv.get("depth") or {}
                buys = depth.get("buy") or []
                sells = depth.get("sell") or []
                best_bid = float(buys[0].get("price") or 0.0) if buys else 0.0
                best_ask = float(sells[0].get("price") or 0.0) if sells else 0.0
                tbq = int(float(qv.get("total_buy_quantity") or 0))
                tsq = int(float(qv.get("total_sell_quantity") or 0))

                tick: Dict[str, Any] = {
                    "symbol": internal_sym,
                    "ltp": round(ltp, 2),
                    "open": round(float(ohlc.get("open") or ltp), 2),
                    "high": round(float(ohlc.get("high") or ltp), 2),
                    "low": round(float(ohlc.get("low") or ltp), 2),
                    "close": round(prev_close, 2),
                    "change": round(chg, 2),
                    "pct_change": pct,
                    "day_change": round(chg, 2),
                    "day_change_pct": pct,
                    "volume": vol,
                    "oi": oi,
                    "vwap": round(avg_p, 2) if avg_p > 0 else 0.0,
                    "tbq": tbq,
                    "tsq": tsq,
                    "bid": best_bid,
                    "ask": best_ask,
                    "bid_ask_spread": round(max(0.0, best_ask - best_bid), 2) if (best_bid > 0 and best_ask > 0) else 0.0,
                    "bid_ask": {
                        "depth": (
                            [{"bidP": best_bid, "bidQ": int(buys[0].get("quantity") or 0), "askP": best_ask, "askQ": int(sells[0].get("quantity") or 0)}]
                            if (best_bid > 0 and best_ask > 0)
                            else []
                        )
                    },
                    "source": "upstox_rest",
                    "timestamp": now_ts,
                }
                if internal_sym.startswith("FUT:") and tick["vwap"] <= 0:
                    tick["vwap"] = round(ltp, 2)
                out[internal_sym] = tick
        except Exception as e:
            logger.debug(f"Upstox REST batch quote notice: {e}")
        return out

    def _fetch_groww_indices_sync(self, existing_out: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Fast Groww index OHLC fallback (~300-600ms) for NIFTY50, BANKNIFTY, INDIAVIX."""
        out: Dict[str, Any] = dict(existing_out or {})
        missing = [
            (g_sym, internal_sym)
            for g_sym, internal_sym in (("NIFTY", "INDEX:NIFTY50"), ("BANKNIFTY", "INDEX:NIFTYBANK"), ("INDIAVIX", "INDEX:INDIAVIX"))
            if internal_sym not in out
        ]
        if not missing:
            return out
        try:
            from curl_cffi import requests as creq

            for g_sym, internal_sym in missing:
                rg = creq.get(
                    f"https://groww.in/v1/api/stocks_data/v1/accord_points/exchange/NSE/segment/CASH/latest_indices_ohlc/{g_sym}",
                    impersonate="chrome",
                    timeout=3.5,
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
        except Exception as e:
            logger.debug(f"Groww index fallback notice: {e}")
        return out

    def _recalibrate_chain_greeks(
        self,
        options: List[Dict[str, Any]],
        spot_price: float,
        dte: float,
    ) -> None:
        """
        Ensures put-call-parity-consistent Black-76 Greeks on live option chains.
        NSE's 0-DTE IV uses 1 full calendar day & 10% rate, corrupting Delta by 2-3x,
        Theta by 2.2x, IV skew, and GEX. On DTE < 0.9 or corrupted ATM skew, re-solve
        cleanly from market mid/LTP against Synthetic Forward F = median(K + C - P).
        """
        if not options or spot_price <= 0:
            return
        strike_mids: Dict[float, Dict[str, float]] = {}
        atm_ivs: Dict[str, list[float]] = {"CE": [], "PE": []}
        step = 100.0 if spot_price > 40000 else 50.0
        for opt in options:
            sk = str(opt.get("strike_key") or "")
            if len(sk) < 3:
                continue
            ot = sk[-2:]
            try:
                strike = float(sk[:-2])
            except Exception:
                continue
            bid = float(opt.get("bid") or 0.0)
            ask = float(opt.get("ask") or 0.0)
            ltp = float(opt.get("ltp") or 0.0)
            mid = round((bid + ask) * 0.5, 2) if (bid > 0 and ask > bid and (ask - bid) <= max(5.0, ltp * 0.12)) else ltp
            if mid > 0:
                strike_mids.setdefault(strike, {})[ot] = mid
            if abs(strike - spot_price) <= step and float(opt.get("iv") or 0.0) > 0:
                atm_ivs[ot].append(float(opt["iv"]))

        syn_fwd = self.greeks.estimate_synthetic_forward(spot_price, strike_mids)
        atm_ce_iv = (sum(atm_ivs["CE"]) / len(atm_ivs["CE"])) if atm_ivs["CE"] else 0.0
        atm_pe_iv = (sum(atm_ivs["PE"]) / len(atm_ivs["PE"])) if atm_ivs["PE"] else 0.0
        corrupted_skew = (atm_ce_iv > 0 and atm_pe_iv > 0 and abs(atm_ce_iv - atm_pe_iv) >= 2.8)
        need_black76 = (dte < 0.9) or corrupted_skew
        if not need_black76:
            return

        for opt in options:
            sym = str(opt.get("symbol") or "")
            bid = float(opt.get("bid") or 0.0)
            ask = float(opt.get("ask") or 0.0)
            ltp = float(opt.get("ltp") or 0.0)
            px = round((bid + ask) * 0.5, 2) if (bid > 0 and ask > bid and (ask - bid) <= max(5.0, ltp * 0.12)) else ltp
            if px <= 0:
                continue
            solved = self.greeks.solve_greeks_sync(
                sym,
                px,
                spot_price,
                dte,
                provided_iv=float(opt.get("iv") or 0.0),
                forward_price=syn_fwd,
                prefer_market_iv=True,
            )
            if solved:
                opt["iv"] = solved.get("iv", opt.get("iv", 0.0))
                opt["delta"] = solved.get("delta", opt.get("delta", 0.0))
                opt["gamma"] = solved.get("gamma", opt.get("gamma", 0.0))
                opt["theta"] = solved.get("theta", opt.get("theta", 0.0))
                opt["vega"] = solved.get("vega", opt.get("vega", 0.0))
                opt["rho"] = solved.get("rho", opt.get("rho", 0.0))

    def _fetch_upstox_option_chain_fast_sync(self, index_name: str, spot_price: float) -> Dict[str, Any]:
        """Fetches real-time ATM +/- 6% Option Chain + native Greeks + prev_oi via Upstox REST (~490ms)."""
        token = (getattr(settings, "UPSTOX_DATA_TOKEN", "") or "").strip()
        lot_sz = int(self._lot_sizes.get(index_name) or (65 if index_name == "NIFTY" else 30))
        result: Dict[str, Any] = {"options": [], "expiry": None, "lot_size": lot_sz, "spot": 0.0, "source": "upstox_rest"}
        if not token or time.time() < self._upstox_backoff_until:
            return result

        inst_key = "NSE_INDEX|Nifty 50" if index_name == "NIFTY" else "NSE_INDEX|Nifty Bank"
        today_str = datetime.datetime.now(self.tz).strftime("%Y-%m-%d")
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        try:
            with httpx.Client(timeout=5.0) as client:
                exp = self._upstox_opt_expiries.get(index_name, "")
                if not exp or exp < today_str:
                    rc = client.get("https://api.upstox.com/v2/option/contract", headers=headers, params={"instrument_key": inst_key})
                    if rc.status_code == 200:
                        exps = sorted(
                            {
                                str(row.get("expiry"))
                                for row in (rc.json().get("data") or [])
                                if isinstance(row, dict) and row.get("expiry") and str(row.get("expiry")) >= today_str
                            }
                        )
                        if exps:
                            exp = exps[0]
                            self._upstox_opt_expiries[index_name] = exp
                if not exp:
                    return result

                r_oc = client.get(
                    "https://api.upstox.com/v2/option/chain",
                    headers=headers,
                    params={"instrument_key": inst_key, "expiry_date": exp},
                )
                if r_oc.status_code == 429:
                    self._upstox_backoff_until = time.time() + 30.0
                    return result
                if r_oc.status_code != 200:
                    return result

                rows = r_oc.json().get("data") or []
                if not rows:
                    return result

                result["expiry"] = exp
                ref_spot = spot_price
                for r0 in rows:
                    if r0.get("underlying_spot_price"):
                        ref_spot = float(r0["underlying_spot_price"])
                        result["spot"] = ref_spot
                        break
                step = 50 if index_name == "NIFTY" else 100
                atm = int(round((ref_spot or 25850) / step)) * step
                min_s = (ref_spot * 0.94) if ref_spot > 0 else (atm - 20 * step)
                max_s = (ref_spot * 1.06) if ref_spot > 0 else (atm + 20 * step)
                dte = self.greeks.compute_dte_from_date(exp)
                now_ts = time.time()

                for row in rows:
                    strike = float(row.get("strike_price") or 0.0)
                    if strike < min_s or strike > max_s:
                        continue
                    for leg_field, opt_type in (("call_options", "CE"), ("put_options", "PE")):
                        leg = row.get(leg_field)
                        if not isinstance(leg, dict):
                            continue
                        md = leg.get("market_data") or {}
                        gk = leg.get("option_greeks") or {}
                        ltp = float(md.get("ltp") or 0.0)
                        oi = int(float(md.get("oi") or 0))
                        prev_oi = int(float(md.get("prev_oi") or 0))
                        bid_p = float(md.get("bid_price") or 0.0)
                        ask_p = float(md.get("ask_price") or 0.0)
                        bid_q = int(float(md.get("bid_qty") or 0))
                        ask_q = int(float(md.get("ask_qty") or 0))
                        spread = round(max(0.0, ask_p - bid_p), 2) if (bid_p > 0 and ask_p > 0) else 0.0
                        sym = f"OPT:{index_name}:{int(strike)}{opt_type}"

                        iv_v = round(float(gk.get("iv") or 0.0), 2)
                        dl_v = round(float(gk.get("delta") or 0.0), 4)
                        gm_v = round(float(gk.get("gamma") or 0.0), 5)
                        th_v = round(float(gk.get("theta") or 0.0), 2)
                        vg_v = round(float(gk.get("vega") or 0.0), 2)
                        if ltp > 0 and iv_v <= 0:
                            solved = self.greeks.solve_greeks_sync(sym, ltp, ref_spot or 25850, dte, 0.0)
                            iv_v, dl_v, gm_v, th_v, vg_v = (
                                solved.get("iv", 0.0),
                                solved.get("delta", 0.0),
                                solved.get("gamma", 0.0),
                                solved.get("theta", 0.0),
                                solved.get("vega", 0.0),
                            )

                        result["options"].append({
                            "symbol": sym,
                            "strike_key": f"{int(strike)}{opt_type}",
                            "ltp": round(ltp, 2),
                            "volume": int(float(md.get("volume") or 0)),
                            "oi": oi,
                            "prev_oi": prev_oi,
                            "delta_oi": oi - prev_oi,
                            "iv": iv_v,
                            "delta": dl_v,
                            "gamma": gm_v,
                            "theta": th_v,
                            "vega": vg_v,
                            "rho": round(float(gk.get("rho") or 0.0), 2),
                            "bid": bid_p,
                            "ask": ask_p,
                            "bid_qty": bid_q,
                            "ask_qty": ask_q,
                            "tbq": bid_q,
                            "tsq": ask_q,
                            "bid_ask_spread": spread,
                            "bid_ask": {"depth": [{"bidP": bid_p, "bidQ": bid_q, "askP": ask_p, "askQ": ask_q}]},
                            "expiry_date": exp,
                            "oi_unit": "shares",
                            "source": "upstox_rest",
                            "timestamp": now_ts,
                        })
                self._recalibrate_chain_greeks(result["options"], ref_spot or spot_price, dte)
        except Exception as e:
            logger.debug(f"Upstox fast OC notice ({index_name}): {e}")
        return result

    def _fetch_groww_option_chain_sync(self, index_name: str, spot_price: float) -> Dict[str, Any]:
        """Fast real-time Groww Option Chain fallback (~490ms) matching live Groww terminal prices."""
        lot_sz = int(self._lot_sizes.get(index_name) or (65 if index_name == "NIFTY" else 30))
        result: Dict[str, Any] = {"options": [], "expiry": None, "lot_size": lot_sz, "source": "groww_live"}
        slug = "nifty" if index_name == "NIFTY" else "nifty-bank"
        try:
            r = httpx.get(f"https://groww.in/v1/api/option_chain_service/v1/option_chain/{slug}", timeout=4.5)
            if r.status_code != 200:
                return result
            oc = (r.json() or {}).get("optionChain") or {}
            exp_dto = oc.get("expiryDetailsDto") or {}
            exp = str(exp_dto.get("currentExpiry") or "")
            if exp_dto.get("expiryLotSize"):
                lot_sz = int(exp_dto["expiryLotSize"])
                result["lot_size"] = lot_sz
            rows = oc.get("optionChains") or []
            if not rows:
                return result
            result["expiry"] = exp or None
            step = 50 if index_name == "NIFTY" else 100
            atm = int(round((spot_price or 25850) / step)) * step
            min_s = (spot_price * 0.94) if spot_price > 0 else (atm - 20 * step)
            max_s = (spot_price * 1.06) if spot_price > 0 else (atm + 20 * step)
            dte = self.greeks.compute_dte_from_date(exp) if exp else 1.0
            now_ts = time.time()

            for row in rows:
                strike = float((row.get("strikePrice") or 0) / 100.0)
                if strike < min_s or strike > max_s:
                    continue
                for leg_field, opt_type in (("callOption", "CE"), ("putOption", "PE")):
                    leg = row.get(leg_field)
                    if not isinstance(leg, dict):
                        continue
                    ltp = float(leg.get("ltp") or 0.0)
                    lot = int(leg.get("marketLot") or lot_sz)
                    oi = int(float(leg.get("openInterest") or 0)) * lot
                    prev_oi = int(float(leg.get("prevOpenInterest") or 0)) * lot
                    sym = f"OPT:{index_name}:{int(strike)}{opt_type}"
                    solved = self.greeks.solve_greeks_sync(sym, ltp, spot_price or 25850, dte, 0.0) if ltp > 0 else {}
                    result["options"].append({
                        "symbol": sym,
                        "strike_key": f"{int(strike)}{opt_type}",
                        "ltp": round(ltp, 2),
                        "volume": int(float(leg.get("volume") or 0)),
                        "oi": oi,
                        "prev_oi": prev_oi,
                        "delta_oi": oi - prev_oi,
                        "iv": solved.get("iv", 0.0),
                        "delta": solved.get("delta", 0.0),
                        "gamma": solved.get("gamma", 0.0),
                        "theta": solved.get("theta", 0.0),
                        "vega": solved.get("vega", 0.0),
                        "rho": solved.get("rho", 0.0),
                        "bid": round(ltp, 2),
                        "ask": round(ltp, 2),
                        "bid_qty": 0,
                        "ask_qty": 0,
                        "tbq": int(float(leg.get("totalBuyQty") or 0)),
                        "tsq": int(float(leg.get("totalSellQty") or 0)),
                        "bid_ask_spread": 0.0,
                        "bid_ask": {"depth": []},
                        "expiry_date": exp,
                        "oi_unit": "shares",
                        "source": "groww_live",
                        "timestamp": now_ts,
                    })
            self._recalibrate_chain_greeks(result["options"], spot_price, dte)
        except Exception as e:
            logger.debug(f"Groww fast OC notice ({index_name}): {e}")
        return result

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
                    if ltp > 0.0:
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
                    self._recalibrate_chain_greeks(result["options"], spot_price or 25850.0, dte)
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

    def _sanitize_bar(
        self,
        ts: int,
        o: float,
        h: float,
        l: float,
        c: float,
        v: int,
        time_fmt: str,
        intraday: bool,
    ) -> Optional[Dict[str, Any]]:
        """Validates OHLCV bounds and filters regular NSE cash session (09:15..15:29 IST) on intraday bars."""
        if ts > 1_000_000_000_000:
            ts //= 1000
        if ts <= 0 or o <= 0 or c <= 0:
            return None
        dt_ist = datetime.datetime.fromtimestamp(ts, tz=self.tz)
        if intraday:
            hm = dt_ist.hour * 60 + dt_ist.minute
            if hm < (9 * 60 + 15) or hm >= (15 * 60 + 30):
                return None
        o_r = round(float(o), 2)
        c_r = round(float(c), 2)
        h_raw = float(h or 0.0)
        l_raw = float(l or 0.0)
        h_r = round(max(o_r, c_r, h_raw if h_raw > 0 else o_r), 2)
        l_r = round(min(o_r, c_r, l_raw if l_raw > 0 else o_r), 2)
        return {
            "timestamp": ts,
            "time": dt_ist.strftime(time_fmt),
            "open": o_r,
            "high": h_r,
            "low": l_r,
            "close": c_r,
            "volume": max(0, int(v or 0)),
        }

    @staticmethod
    def _is_trading_date(d: datetime.date) -> bool:
        """Returns True only on NSE weekday trading sessions (Mon-Fri excluding exchange holidays)."""
        if d.weekday() >= 5:
            return False
        try:
            from strategy_engine.state_builder import _load_upstox_nse_holidays

            if d in _load_upstox_nse_holidays():
                return False
        except Exception:
            pass
        return True

    def filter_trading_session_candles(
        self,
        candles: List[Dict[str, Any]],
        intraday: bool = True,
    ) -> List[Dict[str, Any]]:
        """Strips synthetic weekend/holiday bars from intraday OHLCV series so closed markets show real last session candles."""
        if not candles or not intraday:
            return list(candles or [])
        out: List[Dict[str, Any]] = []
        for bar in candles:
            ts = int((bar or {}).get("timestamp") or 0)
            if ts <= 0:
                continue
            dt_ist = datetime.datetime.fromtimestamp(ts, tz=self.tz)
            if not self._is_trading_date(dt_ist.date()):
                continue
            out.append(bar)
        return out

    def merge_live_tick_into_1m_candles(
        self,
        candles: List[Dict[str, Any]],
        tick_doc: Optional[Dict[str, Any]],
        today_iso: Optional[str] = None,
        time_fmt: str = "%H:%M",
    ) -> List[Dict[str, Any]]:
        """
        Overlays live WebSocket `live_1m` (`indexFF`/`marketFF` I1) or live LTP tick monotonically
        onto the active 09:15..15:29 IST 1m bar so REST delays never flatten forming candles.
        """
        if not tick_doc:
            return candles
        t_date = today_iso or datetime.datetime.now(self.tz).date().isoformat()
        live_1m = tick_doc.get("live_1m") if isinstance(tick_doc.get("live_1m"), dict) else None
        raw_ltp = float(tick_doc.get("ltp") or 0.0)
        tick_ts = int(float(tick_doc.get("timestamp") or 0.0))
        if tick_ts > 1_000_000_000_000:
            tick_ts //= 1000
        live_1m_ts = int(float((live_1m or {}).get("timestamp") or 0.0))
        if live_1m_ts > 1_000_000_000_000:
            live_1m_ts //= 1000
        tick_bar_ts = (tick_ts // 60) * 60 if tick_ts > 0 else 0
        live_1m_bar_ts = (live_1m_ts // 60) * 60 if live_1m_ts > 0 else 0
        # Never let a previous-minute Upstox I1 bar (e.g. 09:17) overwrite a closed candle with newer-minute ticks
        if live_1m and tick_bar_ts > 0 and live_1m_bar_ts > 0 and live_1m_bar_ts < tick_bar_ts:
            live_1m = None
        raw_ts = tick_ts if tick_ts > 0 else live_1m_ts
        if live_1m and live_1m_ts > 0 and (tick_bar_ts <= 0 or live_1m_bar_ts >= tick_bar_ts):
            raw_ts = live_1m_ts
        if raw_ts <= 0 or raw_ltp <= 0:
            return candles
        bar_ts = (raw_ts // 60) * 60
        dt_ist = datetime.datetime.fromtimestamp(bar_ts, tz=self.tz)
        hm = dt_ist.hour * 60 + dt_ist.minute
        if (
            dt_ist.date().isoformat() != t_date
            or not self._is_trading_date(dt_ist.date())
            or hm < (9 * 60 + 15)
            or hm >= (15 * 60 + 30)
        ):
            return candles

        out = [dict(b) for b in (candles or []) if b]
        last_ts = int(out[-1].get("timestamp") or 0) if out else 0
        if last_ts > bar_ts:
            return out

        live_o = float((live_1m or {}).get("open") or raw_ltp)
        live_c = round(raw_ltp, 2)
        live_h = round(max(live_o, live_c, float((live_1m or {}).get("high") or live_c)), 2)
        live_l = round(min(live_o, live_c, float((live_1m or {}).get("low") or live_c)), 2)
        live_v = max(0, int((live_1m or {}).get("volume") or 0))

        if out and last_ts == bar_ts:
            cur = out[-1]
            # Keep the higher-fidelity open from REST if present, else live I1 open
            cur_o = float(cur.get("open") or live_o)
            cur["open"] = round(cur_o, 2)
            cur["high"] = round(max(float(cur.get("high") or cur_o), live_h, live_c), 2)
            cur["low"] = round(min(float(cur.get("low") or cur_o), live_l, live_c), 2)
            cur["close"] = live_c
            if live_v > int(cur.get("volume") or 0):
                cur["volume"] = live_v
        else:
            out.append({
                "timestamp": bar_ts,
                "time": dt_ist.strftime(time_fmt),
                "open": round(live_o, 2),
                "high": live_h,
                "low": live_l,
                "close": live_c,
                "volume": live_v,
            })
        return out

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
            if ts > 1_000_000_000_000:
                ts //= 1000
            o = float(bar.get("open") or 0.0)
            c = float(bar.get("close") or 0.0)
            if ts <= 0 or o <= 0 or c <= 0:
                continue
            dt_ist = datetime.datetime.fromtimestamp(ts, tz=self.tz)
            hm = dt_ist.hour * 60 + dt_ist.minute
            if hm < (9 * 60 + 15) or hm >= (15 * 60 + 30):
                continue
            h = max(o, c, float(bar.get("high") or max(o, c)))
            l = min(o, c, float(bar.get("low") or min(o, c)))
            v = max(0, int(bar.get("volume") or 0))

            day_open_dt = dt_ist.replace(hour=9, minute=15, second=0, microsecond=0)
            open_epoch = int(day_open_dt.timestamp())
            mins_off = (ts - open_epoch) // 60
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

    def _fetch_upstox_candles_by_key_sync(
        self,
        inst_key: str,
        cache_tag: str,
        iv_lower: str,
        req_days: int,
        time_fmt: str,
        max_bars: int = 2500,
    ) -> List[Dict[str, Any]]:
        """Fetches authoritative exchange OHLC candles for any Upstox V3 instrument_key (Spot Index or Option)."""
        token = getattr(settings, "UPSTOX_DATA_TOKEN", "")
        if not token or not inst_key or time.time() < self._upstox_backoff_until:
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
        is_intraday = unit in ("minutes", "hours")
        encoded_key = quote(inst_key, safe="")
        headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
        now_ist = datetime.datetime.now(self.tz)
        end_dt = now_ist.date()
        start_dt = end_dt - datetime.timedelta(days=req_days)
        today_iso = end_dt.isoformat()

        by_ts: Dict[int, Dict[str, Any]] = {}
        cache_key = f"{cache_tag}:{iv_lower}:{req_days}"
        hist_cached = self._hist_tail_cache.get(cache_key)
        reuse_hist = (
            is_intraday
            and req_days <= 5
            and hist_cached is not None
            and hist_cached[0] == today_iso
            and (time.time() - hist_cached[1]) < 900.0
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
                                    bar = self._sanitize_bar(
                                        int(dt_bar.timestamp()),
                                        float(c[1]),
                                        float(c[2]),
                                        float(c[3]),
                                        float(c[4]),
                                        int(c[5] or 0) if len(c) > 5 else 0,
                                        time_fmt,
                                        intraday=is_intraday,
                                    )
                                    if bar:
                                        by_ts[bar["timestamp"]] = bar
                        elif r.status_code == 429:
                            self._upstox_backoff_until = time.time() + 60.0
                            logger.warning("Upstox V3 rate limit (429): cooling candle requests for 60s.")
                            break
                        elif r.status_code == 401:
                            return []
                        cur_to = cur_from - datetime.timedelta(days=1)
                        chunks += 1
                    if by_ts and is_intraday and req_days <= 5:
                        self._hist_tail_cache[cache_key] = (today_iso, time.time(), dict(by_ts))

                # Merge today's live intraday bars cleanly (fast single HTTP call)
                if is_intraday and time.time() >= self._upstox_backoff_until:
                    intra_url = f"https://api.upstox.com/v3/historical-candle/intraday/{encoded_key}/{unit}/{iv_num}"
                    ri = client.get(intra_url, headers=headers)
                    if ri.status_code == 200:
                        for c in ri.json().get("data", {}).get("candles", []):
                            if len(c) >= 5 and c[4] is not None:
                                dt_bar = datetime.datetime.fromisoformat(str(c[0]))
                                bar = self._sanitize_bar(
                                    int(dt_bar.timestamp()),
                                    float(c[1]),
                                    float(c[2]),
                                    float(c[3]),
                                    float(c[4]),
                                    int(c[5] or 0) if len(c) > 5 else 0,
                                    time_fmt,
                                    intraday=True,
                                )
                                if bar:
                                    by_ts[bar["timestamp"]] = bar
                    elif ri.status_code == 429:
                        self._upstox_backoff_until = time.time() + 60.0
        except Exception as e:
            logger.debug(f"Upstox V3 candles failed for {cache_tag} ({iv_lower}/{req_days}d): {e}")
            if not by_ts:
                return []

        if not by_ts:
            return []
        ordered = [by_ts[k] for k in sorted(by_ts.keys())]
        if req_days <= 5 and iv_lower == "1m":
            return ordered[-760:]
        if max_bars > 0 and len(ordered) > max_bars:
            return ordered[-max_bars:]
        return ordered

    def _fetch_upstox_candles_sync(
        self,
        norm_key: str,
        iv_lower: str,
        req_days: int,
        time_fmt: str,
        max_bars: int = 2500,
    ) -> List[Dict[str, Any]]:
        """Fetches authoritative exchange OHLC candles via Upstox V3 with historical tail caching & 429 guard."""
        upstox_key_map = {
            "NIFTY50": "NSE_INDEX|Nifty 50",
            "BANKNIFTY": "NSE_INDEX|Nifty Bank",
            "INDIAVIX": "NSE_INDEX|India VIX",
            "NIFTYIT": "NSE_INDEX|Nifty IT",
        }
        inst_key = upstox_key_map.get(norm_key)
        if not inst_key:
            return []
        return self._fetch_upstox_candles_by_key_sync(inst_key, norm_key, iv_lower, req_days, time_fmt, max_bars=max_bars)

    def _fetch_real_candles_sync(
        self,
        symbol_key: str,
        interval: Any = "1m",
        range_str: str = "1D",
        max_bars: int = 2500,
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
        upstox_candles = self._fetch_upstox_candles_sync(norm_key, iv_lower, req_days, time_fmt, max_bars=max_bars)

        candles: List[Dict[str, Any]] = []

        # 2. Fallback: Groww Charting Service when Upstox unavailable or when overnight EOD lag left Upstox on an older day
        groww_mins = groww_interval_mins.get(iv_lower)
        max_groww_days = 10 if (groww_mins or 999) <= 5 else (32 if (groww_mins or 999) <= 15 else (95 if (groww_mins or 999) <= 60 else 400))
        need_groww = (not upstox_candles)
        if upstox_candles and not is_daily_or_weekly and r_upper == "1D":
            latest_u_dt = datetime.datetime.fromtimestamp(upstox_candles[-1]["timestamp"], tz=self.tz).date()
            if latest_u_dt < (datetime.datetime.now(self.tz).date() - datetime.timedelta(days=1)) and (not upstox_candles or len(upstox_candles) > 0):
                # e.g., overnight 00:00..08:30 IST after a weekday trading session before Upstox EOD settlement commits yesterday
                if latest_u_dt.weekday() < 4 and datetime.datetime.now(self.tz).date().weekday() in (1, 2, 3, 4, 5):
                    need_groww = True

        if need_groww and groww_sym and groww_mins and req_days <= max_groww_days:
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
                    parsed_g: Dict[int, Dict[str, Any]] = {}
                    for c in raw:
                        if len(c) >= 5 and c[4] is not None:
                            bar = self._sanitize_bar(
                                int(c[0]),
                                float(c[1]),
                                float(c[2]),
                                float(c[3]),
                                float(c[4]),
                                int(c[5] or 0) if len(c) > 5 else 0,
                                time_fmt,
                                intraday=(not is_daily_or_weekly),
                            )
                            if bar:
                                parsed_g[bar["timestamp"]] = bar
                    ordered_g = [parsed_g[k] for k in sorted(parsed_g.keys())]
                    if r_upper == "1D" and groww_mins == 1:
                        ordered_g = ordered_g[-760:]
                    elif len(ordered_g) > 2500:
                        ordered_g = ordered_g[-2500:]
                    if ordered_g:
                        if not upstox_candles or ordered_g[-1]["timestamp"] > upstox_candles[-1]["timestamp"]:
                            return ordered_g
                        return upstox_candles
            except Exception as e:
                logger.debug(f"Groww candles failed for {norm_key} ({iv_lower}/{r_upper}): {e}")

        if upstox_candles:
            return upstox_candles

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
                    bar = self._sanitize_bar(
                        int(dt_ist.timestamp()),
                        float(row["Open"]),
                        float(row["High"]),
                        float(row["Low"]),
                        float(row["Close"]),
                        int(row.get("Volume", 0) or 0),
                        time_fmt,
                        intraday=(not is_daily_or_weekly),
                    )
                    if bar:
                        candles.append(bar)
        except Exception as e:
            logger.warning(f"Yahoo candles fallback failed for {norm_key} ({iv_lower}/{r_upper}): {e}")

        return candles

    def fetch_option_candles_sync(
        self,
        opt_symbol: str,
        inst_key: str,
        interval: Any = "1m",
        range_str: str = "1D",
        max_bars: int = 1200,
    ) -> List[Dict[str, Any]]:
        """Fetches real Upstox V3 intraday/historical candles for an active F&O option contract."""
        if not inst_key:
            return []
        iv = f"{interval}m" if isinstance(interval, int) else str(interval or "1m").strip().lower()
        range_days_map = {"1D": 5, "5D": 7, "1M": 30}
        req_days = range_days_map.get((range_str or "1D").upper(), 5)
        time_fmt = "%H:%M"
        bars = self._fetch_upstox_candles_by_key_sync(inst_key, opt_symbol.upper(), iv, req_days, time_fmt, max_bars=max_bars)
        return bars or []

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
        prev_ts = float(prev_f.get("ts") or 0.0) if prev_f else 0.0
        if prev_f and prev_f.get("date") == today_iso and prev_f.get("source", fut_src) == fut_src and (now_ts - prev_ts) <= 30.0:
            dv = fut_vol - int(prev_f.get("volume") or fut_vol)
            if 0 < dv <= 250000:
                base_cvd = int(cvd_doc.get("cvd", self._cvd_state[metric_key])) if is_today else 0
                px_diff = fut_ltp - float(prev_f["ltp"])
                # Smooth Bulk Volume Classification (BVC) prevents quote-lag / coarse REST snapshots
                # from flipping a massive directional print into fake counter-trend negative CVD.
                norm_step = max(2.5, fut_ltp * 0.00018)
                bvc_frac = max(-1.0, min(1.0, px_diff / norm_step))
                signed_vol = int(round(dv * bvc_frac))
                if signed_vol != 0 or not is_today:
                    self._cvd_state[metric_key] = base_cvd + signed_vol
                    prev_z = float(cvd_doc.get("cvd_zscore") or 0.0) if is_today else 0.0
                    cur_z = round(max(-3.0, min(3.0, (0.65 * prev_z) + (0.35 * bvc_frac * 2.5))), 2)
                    await redis_db.set_json(
                        f"METRIC:CVD:{metric_key}",
                        {
                            "cvd": int(self._cvd_state[metric_key]),
                            "delta_5m": int(cvd_doc.get("delta_5m") or 0) + signed_vol if is_today else signed_vol,
                            "delta_15m": int(cvd_doc.get("delta_15m") or 0) + signed_vol if is_today else signed_vol,
                            "cvd_zscore": cur_z,
                            "writer": "poller_fallback",
                            "date": today_iso,
                            "updated_at": now_ts,
                        },
                    )
        self._prev_fut_state[metric_key] = {
            "ltp": fut_ltp,
            "volume": fut_vol,
            "source": fut_src,
            "date": today_iso,
            "ts": now_ts,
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
        quotes_interval = 10.0 if ws_nifty_fresh else 1.5
        oc_interval = 15.0 if (ws_nifty_fresh and ws_fut_fresh) else 2.5
        nse_ad_interval = 15.0
        if not is_active_win:
            self._last_offhours_http_ts = now_ts

        # Gather mapped futures & open-position option keys for 1.5s Upstox batch REST quotes
        fut_keys_doc, opt_keys_doc, paper_pos_doc, live_pos_doc = await asyncio.gather(
            redis_db.get_json("SYSTEM:FUT_KEYS"),
            redis_db.get_json("SYSTEM:OPT_KEYS"),
            redis_db.get_json("PAPER_POSITIONS"),
            redis_db.get_json("LIVE_POSITIONS"),
        )
        open_opt_keys: Dict[str, str] = {}
        if isinstance(opt_keys_doc, dict):
            for p_book in (paper_pos_doc, live_pos_doc):
                if isinstance(p_book, dict):
                    for sym_k, p_val in p_book.items():
                        if abs(int((p_val or {}).get("net_qty", (p_val or {}).get("qty", 0)) or 0)) > 0 and sym_k in opt_keys_doc:
                            open_opt_keys[sym_k] = opt_keys_doc[sym_k]

        today_ist = datetime.datetime.now(self.tz).date()
        today_iso = today_ist.isoformat()
        if getattr(self, "_cvd_date", "") != today_iso:
            self._cvd_date = today_iso
            self._cvd_state = {"NIFTY50": 0, "BANKNIFTY": 0}
            self._prev_fut_state.clear()

        # 1. Fast Real-Time Batch Quotes (Priority: Upstox REST ~450ms -> Groww OHLC -> NSE AD/fallback)
        indices: Dict[str, Any] = {}
        if (now_ts - self._last_upstox_quotes_ts) >= quotes_interval:
            self._last_upstox_quotes_ts = now_ts
            up_quotes = await asyncio.to_thread(
                self._fetch_upstox_live_quotes_sync,
                fut_keys_doc if isinstance(fut_keys_doc, dict) else {},
                open_opt_keys,
            )
            if len([k for k in up_quotes if k.startswith("INDEX:")]) < 3:
                up_quotes = await asyncio.to_thread(self._fetch_groww_indices_sync, up_quotes)

            for internal_sym, tick_q in up_quotes.items():
                redis_key = f"LTP:{internal_sym}"
                if internal_sym.startswith("INDEX:"):
                    indices[internal_sym] = tick_q
                    if not await self._is_upstox_ws_fresh(redis_key):
                        await redis_db.set_json(redis_key, tick_q)
                elif internal_sym.startswith("FUT:"):
                    metric_key = "NIFTY50" if internal_sym == "FUT:NIFTY:CURR" else "BANKNIFTY"
                    if not await self._is_upstox_ws_fresh(redis_key):
                        existing_f = await redis_db.get_json(redis_key) or {}
                        for keep_k in ("expiry_date",):
                            if existing_f.get(keep_k) and not tick_q.get(keep_k):
                                tick_q[keep_k] = existing_f[keep_k]
                        await redis_db.set_json(redis_key, tick_q)
                        if tick_q.get("vwap", 0) > 0:
                            await redis_db.set_json(
                                f"METRIC:VWAP:{metric_key}",
                                {"vwap": tick_q["vwap"], "date": today_iso, "updated_at": now_ts},
                            )
                        await self._advance_fut_cvd(metric_key, tick_q, today_iso, now_ts, require_stale=True)
                elif internal_sym.startswith("OPT:"):
                    if not await self._is_upstox_ws_fresh(redis_key):
                        existing_o = await redis_db.get_json(redis_key) or {}
                        merged_o = dict(existing_o)
                        merged_o.update({
                            "symbol": internal_sym,
                            "ltp": tick_q["ltp"],
                            "volume": tick_q["volume"] or existing_o.get("volume", 0),
                            "oi": tick_q["oi"] or existing_o.get("oi", 0),
                            "tbq": tick_q["tbq"] or existing_o.get("tbq", 0),
                            "tsq": tick_q["tsq"] or existing_o.get("tsq", 0),
                            "bid": tick_q["bid"] or existing_o.get("bid", 0.0),
                            "ask": tick_q["ask"] or existing_o.get("ask", 0.0),
                            "bid_ask_spread": tick_q["bid_ask_spread"] if tick_q.get("bid") else existing_o.get("bid_ask_spread", 0.0),
                            "bid_ask": tick_q["bid_ask"] if (tick_q.get("bid_ask") or {}).get("depth") else existing_o.get("bid_ask", {"depth": []}),
                            "source": tick_q["source"],
                            "timestamp": now_ts,
                        })
                        if merged_o.get("oi", 0) > 0 and merged_o.get("prev_oi", 0) > 0:
                            merged_o["delta_oi"] = int(merged_o["oi"]) - int(merged_o["prev_oi"])
                        await redis_db.set_json(redis_key, merged_o, expire=7200)

        # Fetch NSE Official allIndices every 15s for 50-stock A/D ratio (& only write index LTP if Upstox/Groww stale)
        if nse_ready and (now_ts - self._last_nse_ad_ts) >= nse_ad_interval:
            self._last_nse_ad_ts = now_ts
            nse_ind = await asyncio.to_thread(self._fetch_nse_indices_sync)
            n50_nse = nse_ind.get("INDEX:NIFTY50", {})
            if n50_nse.get("advances") is not None and n50_nse.get("declines") is not None:
                adv = int(n50_nse["advances"])
                dec = int(n50_nse["declines"])
                if adv + dec > 0:
                    await redis_db.set_json(
                        "METRIC:AD_RATIO",
                        {
                            "advances": adv,
                            "declines": dec,
                            "unchanged": int(n50_nse.get("unchanged", 0)),
                            "ratio": round(adv / max(dec, 1), 2),
                            "source": "nse_official",
                            "updated_at": now_ts,
                        },
                    )
            for internal_sym, data in nse_ind.items():
                if not internal_sym.startswith("INDEX:"):
                    continue
                redis_key = f"LTP:{internal_sym}"
                if internal_sym not in indices and not await self._is_fast_broker_fresh(redis_key):
                    indices[internal_sym] = data
                    await redis_db.set_json(redis_key, data)

        n50 = indices.get("INDEX:NIFTY50", {})
        n_cached, bn_cached, vix_cached = await asyncio.gather(
            redis_db.get_json("LTP:INDEX:NIFTY50"),
            redis_db.get_json("LTP:INDEX:NIFTYBANK"),
            redis_db.get_json("LTP:INDEX:INDIAVIX"),
        )
        nifty_spot = float((n50 or n_cached or {}).get("ltp") or 0.0)
        bank_spot = float((indices.get("INDEX:NIFTYBANK") or bn_cached or {}).get("ltp") or 0.0)
        vix_spot_val = float((indices.get("INDEX:INDIAVIX") or vix_cached or {}).get("ltp") or 0.0)

        # 2. Fast Option Chain (Priority: Upstox /v2/option/chain ~490ms -> Groww OC ~490ms -> NSE OC V3 fallback)
        if (now_ts - self._last_nse_oc_ts) >= oc_interval:
            self._last_nse_oc_ts = now_ts

            async def _fetch_fast_chain(idx_name: str, spot_val: float) -> Dict[str, Any]:
                lot_redis = await redis_db.redis.get(f"SYSTEM:LOT:{idx_name}")
                if lot_redis:
                    try:
                        if int(lot_redis) > 0:
                            self._lot_sizes[idx_name] = int(lot_redis)
                    except Exception:
                        pass
                res = await asyncio.to_thread(self._fetch_upstox_option_chain_fast_sync, idx_name, spot_val)
                if not res.get("options"):
                    res = await asyncio.to_thread(self._fetch_groww_option_chain_sync, idx_name, spot_val)
                if not res.get("options") and nse_ready:
                    res = await asyncio.to_thread(self._fetch_nse_derivatives_sync, idx_name, spot_val)
                elif not await self._is_fast_broker_fresh(f"LTP:FUT:{idx_name}:CURR", max_age_sec=8.0) and nse_ready:
                    # Backfill missing Futures metadata if Upstox FUT key not yet mapped
                    nse_d = await asyncio.to_thread(self._fetch_nse_derivatives_sync, idx_name, spot_val)
                    if nse_d.get("futures"):
                        res["futures"] = nse_d["futures"]
                return res

            deriv_n, deriv_bn = await asyncio.gather(
                _fetch_fast_chain("NIFTY", nifty_spot),
                _fetch_fast_chain("BANKNIFTY", bank_spot),
            )
            for idx_name, deriv in (("NIFTY", deriv_n), ("BANKNIFTY", deriv_bn)):
                if deriv.get("expiry") and self._parse_nse_expiry(deriv["expiry"]) >= today_ist:
                    await redis_db.set_json(f"SYSTEM:EXPIRY:{idx_name}", {"expiry_date": deriv["expiry"]})
                await redis_db.redis.set(f"SYSTEM:LOT:{idx_name}", str(deriv.get("lot_size", 65 if idx_name == "NIFTY" else 30)))

                metric_key = "NIFTY50" if idx_name == "NIFTY" else "BANKNIFTY"

                fut = deriv.get("futures")
                if fut:
                    if fut.get("expiry_date") and self._parse_nse_expiry(fut["expiry_date"]) >= today_ist:
                        await redis_db.set_json(f"SYSTEM:FUT_EXPIRY:{idx_name}", {"expiry_date": fut["expiry_date"]})
                    fut_key = f"LTP:{fut['symbol']}"
                    if not await self._is_fast_broker_fresh(fut_key):
                        await redis_db.set_json(fut_key, fut)
                        if fut.get("vwap", 0) > 0:
                            await redis_db.set_json(
                                f"METRIC:VWAP:{metric_key}",
                                {"vwap": fut["vwap"], "date": today_iso, "updated_at": now_ts},
                            )
                        await self._advance_fut_cvd(metric_key, fut, today_iso, now_ts, require_stale=True)

                opts = deriv.get("options", [])
                if opts:
                    for opt in opts:
                        opt_key = f"LTP:{opt['symbol']}"
                        opt_src = opt.get("source", "nse_official")
                        skip_write = await self._is_upstox_ws_fresh(opt_key)
                        if not skip_write and opt_src == "nse_official":
                            skip_write = await self._is_fast_broker_fresh(opt_key)
                        if not skip_write:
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
                                    "source": "upstox_chain" if opt_src == "upstox_rest" else ("groww_vollib" if opt_src == "groww_live" else "nse_vollib"),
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

        # 4. Real 1-Minute Intraday Candles (single fast /intraday call every 4s in live hours)
        candle_interval = 4.0 if is_active_win else 30.0
        if (time.time() - self._last_candles_ts) >= candle_interval:
            n_candles, bn_candles = await asyncio.gather(
                asyncio.to_thread(self._fetch_real_candles_sync, "NIFTY50", 1),
                asyncio.to_thread(self._fetch_real_candles_sync, "BANKNIFTY", 1),
            )
            for sym_k, tick_k, fresh_bars in (
                ("NIFTY50", "INDEX:NIFTY50", n_candles),
                ("BANKNIFTY", "INDEX:NIFTYBANK", bn_candles),
            ):
                redis_c_key = f"CHART:CANDLES:{sym_k}"
                prev_doc = await redis_db.get_json(redis_c_key) or {}
                prev_bars = self.filter_trading_session_candles(prev_doc.get("candles") or [], intraday=True)
                clean_fresh = self.filter_trading_session_candles(fresh_bars or [], intraday=True)
                bars_out = clean_fresh or prev_bars
                # Keep authoritative settled REST bars while preserving same-session live forming bar(s) newer than REST
                if clean_fresh and prev_bars:
                    fresh_last_ts = int(clean_fresh[-1].get("timestamp") or 0)
                    prev_last_ts = int(prev_bars[-1].get("timestamp") or 0)
                    if fresh_last_ts < prev_last_ts:
                        fresh_day = datetime.datetime.fromtimestamp(fresh_last_ts, tz=self.tz).date() if fresh_last_ts > 0 else None
                        prev_day = datetime.datetime.fromtimestamp(prev_last_ts, tz=self.tz).date() if prev_last_ts > 0 else None
                        if fresh_day != prev_day:
                            bars_out = prev_bars
                        else:
                            trailing_live = [b for b in prev_bars if int(b.get("timestamp") or 0) > fresh_last_ts]
                            bars_out = clean_fresh + trailing_live
                if bars_out:
                    if is_active_win:
                        live_tick = await redis_db.get_json(f"LTP:{tick_k}")
                        bars_out = self.merge_live_tick_into_1m_candles(bars_out, live_tick, today_iso=today_iso)
                    await self._attach_futures_volume(sym_k, bars_out, is_active_win)
                    await redis_db.set_json(redis_c_key, {"candles": bars_out[-760:], "updated_at": time.time()})
            self._last_candles_ts = time.time()

        today_iso = datetime.datetime.now(self.tz).date().isoformat()
        if is_active_win and self._orb_hist_date != today_iso and (time.time() - self._orb_hist_attempt_ts) >= 300.0:
            await self._refresh_orb_width_history(today_iso)

        nifty_src_now = str((n50 or n_cached or {}).get("source") or "nse_official")
        feed_banner = (
            "UPSTOX_WS + UPSTOX_REST + GROWW"
            if ws_nifty_fresh
            else (
                "UPSTOX_REST + GROWW + NSE_AD"
                if nifty_src_now == "upstox_rest"
                else ("GROWW_LIVE + NSE_AD" if nifty_src_now == "groww_live" else "NSE_OFFICIAL + GROWW + YAHOO")
            )
        )
        await redis_db.set_json(
            "SYSTEM:FEED_STATUS",
            {
                "primary_feed": feed_banner,
                "last_poll_ts": time.time(),
                "nifty_ltp": nifty_spot,
                "vix_ltp": vix_spot_val,
                "cycle": self._cycle_count,
            },
        )
        logger.info(
            f"Live Feed Synced [#{self._cycle_count} | {nifty_src_now}] -> NIFTY: {nifty_spot} | BANK: {bank_spot} | "
            f"VIX: {vix_spot_val}"
        )

    async def run(self):
        from strategy_engine.state_builder import get_active_market_window_status

        self.is_running = True
        logger.info("LiveMarketPoller started (Real-time Upstox REST + Groww + NSE Exchange Ingestion).")
        while self.is_running:
            t_cycle = time.time()
            try:
                await self.poll_once()
            except Exception as e:
                logger.error(f"LiveMarketPoller cycle failed: {e}")
            elapsed = time.time() - t_cycle
            is_active_win, secs_to_active = get_active_market_window_status()
            sleep_s = max(0.25, 1.5 - elapsed) if is_active_win else min(60.0, max(2.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def stop(self):
        self.is_running = False
        logger.info("LiveMarketPoller stopped.")
