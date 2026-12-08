import asyncio
import datetime
import json
import logging
import pytz
from typing import Dict, Any
from core.redis_client import redis_db

logger = logging.getLogger(__name__)


class GreeksEngine:
    """
    Computes Option Greeks, Max Pain, Put-Call Ratio, and Gamma Exposure (GEX)
    from live tick data using Black-Scholes via vollib + exact contract expiry DTE.
    """

    def __init__(self):
        self.is_running = False
        self.risk_free_rate = 0.0675  # Prevailing Indian 91-day T-Bill yield (~6.75%)
        self.tz = pytz.timezone("Asia/Kolkata")
        self._expiry_cache: Dict[str, str] = {}

    def compute_dte_from_date(self, expiry_str: str = "") -> float:
        """
        Calculates exact fractional Days to Expiry (DTE) until 15:40 IST (NSE F&O close) on expiry date.
        Supports 'YYYY-MM-DD' and 'DD-Mon-YYYY' (e.g. '01-Dec-2026').
        """
        now = datetime.datetime.now(self.tz)
        expiry_dt = None

        if expiry_str:
            today_ist = now.date()
            for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y"):
                try:
                    d = datetime.datetime.strptime(expiry_str.strip()[:11], fmt).date()
                    if d >= today_ist:
                        expiry_dt = self.tz.localize(datetime.datetime.combine(d, datetime.time(15, 40)))
                    break
                except Exception:
                    continue

        if expiry_dt is None:
            # Nearest Tuesday fallback for weekly if expiry unavailable
            today = now.date()
            days_ahead = (1 - today.weekday()) % 7
            exp_date = today + datetime.timedelta(days=days_ahead)
            expiry_dt = self.tz.localize(datetime.datetime.combine(exp_date, datetime.time(15, 40)))
            if expiry_dt <= now:
                expiry_dt += datetime.timedelta(days=7)

        remaining_secs = (expiry_dt - now).total_seconds()
        return max(remaining_secs / 86400.0, 0.005)

    @staticmethod
    def estimate_synthetic_forward(
        spot_price: float,
        strike_prices: Dict[float, Dict[str, float]],
    ) -> float:
        """
        Estimates true market-implied Forward price F = median(K + C - P) across liquid
        ATM strikes via Put-Call Parity so 0-DTE Black-76 Greeks never suffer from carry/rate bias.
        """
        if spot_price <= 0 or not strike_prices:
            return spot_price
        candidates: list[tuple[float, float]] = []
        for strike, legs in strike_prices.items():
            ce_p = float(legs.get("CE") or 0.0)
            pe_p = float(legs.get("PE") or 0.0)
            if ce_p > 1.0 and pe_p > 1.0:
                dist = abs(strike - spot_price)
                if dist <= max(250.0, spot_price * 0.01):
                    syn_f = strike + (ce_p - pe_p)
                    if abs(syn_f - spot_price) <= spot_price * 0.025:
                        candidates.append((dist, syn_f))
        if not candidates:
            return spot_price
        candidates.sort(key=lambda x: x[0])
        top_fs = sorted(f for _, f in candidates[:5])
        mid_i = len(top_fs) // 2
        if len(top_fs) % 2 == 1:
            return round(top_fs[mid_i], 2)
        return round((top_fs[mid_i - 1] + top_fs[mid_i]) * 0.5, 2)

    def solve_greeks_sync(
        self,
        symbol: str,
        ltp: float,
        spot_price: float,
        expiry_days: float,
        provided_iv: float = 0.0,
        forward_price: float = 0.0,
        prefer_market_iv: bool = False,
    ) -> Dict[str, Any]:
        """
        Synchronous Black-Scholes / Black-76 solver returning IV, Delta, Gamma, Theta, Vega, Rho.
        When `prefer_market_iv=True` (0-DTE / near-expiry live chains), solves IV directly from
        live option mid/LTP against Synthetic Forward (r=0 Black-76) instead of trusting NSE's
        calendar-day-normalized IV that severely distorts Delta, Gamma, Theta, and GEX.
        """
        if ltp <= 0 or spot_price <= 0:
            return {}

        try:
            import vollib.black_scholes.implied_volatility as iv_solver
            import vollib.black_scholes.greeks.analytical as greeks_calc

            parts = symbol.split(":")
            if len(parts) < 3:
                return {}

            strike_type = parts[2]
            strike = float(strike_type[:-2])
            flag = "c" if strike_type.endswith("CE") else "p"
            t = max(expiry_days / 365.0, 1.0 / (365.0 * 24.0))

            use_fwd = forward_price > 0.0
            ref_px = forward_price if use_fwd else spot_price
            r_eff = 0.0 if (use_fwd or (prefer_market_iv and expiry_days < 0.75)) else self.risk_free_rate

            sigma = 0.0
            if prefer_market_iv:
                try:
                    intrinsic = max(0.0, (ref_px - strike) if flag == "c" else (strike - ref_px))
                    if ltp > intrinsic + 0.20:
                        sigma = float(iv_solver.implied_volatility(ltp, ref_px, strike, t, r_eff, flag))
                except Exception:
                    sigma = 0.0

            if sigma <= 0.01:
                sigma = (provided_iv / 100.0) if provided_iv and provided_iv > 1.0 else 0.0
            if sigma <= 0.01:
                try:
                    sigma = float(iv_solver.implied_volatility(ltp, ref_px, strike, t, r_eff, flag))
                except Exception:
                    # Fallback estimate when option trades purely at intrinsic or deep ITM/OTM
                    sigma = 0.16

            sigma = max(0.04, min(sigma, 2.5))
            delta = float(greeks_calc.delta(flag, ref_px, strike, t, r_eff, sigma))
            gamma = float(greeks_calc.gamma(flag, ref_px, strike, t, r_eff, sigma))
            theta = float(greeks_calc.theta(flag, ref_px, strike, t, r_eff, sigma))
            vega = float(greeks_calc.vega(flag, ref_px, strike, t, r_eff, sigma))
            rho = float(greeks_calc.rho(flag, ref_px, strike, t, r_eff, sigma))

            return {
                "iv": round(sigma * 100.0, 2),
                "delta": round(delta, 4),
                "gamma": round(gamma, 5),
                "theta": round(theta, 2),
                "vega": round(vega, 2),
                "rho": round(rho, 3),
                "source": "black76_parity" if (prefer_market_iv and use_fwd) else "black_scholes_vollib",
            }
        except Exception as e:
            logger.debug(f"Greeks calc skipped for {symbol}: {e}")
            return {}

    async def calculate_greeks(self, symbol: str, ltp: float, spot_price: float, expiry_days: float, provided_iv: float = 0.0):
        res = self.solve_greeks_sync(symbol, ltp, spot_price, expiry_days, provided_iv)
        if res:
            await redis_db.set_json(f"GREEKS:{symbol}", res)

    async def _scan_opt_keys(self, pattern: str) -> list[str]:
        keys_out: list[str] = []
        cursor = 0
        while True:
            cursor, keys = await redis_db.redis.scan(cursor, match=pattern, count=200)
            for rk in keys:
                keys_out.append(rk.decode("utf-8") if isinstance(rk, bytes) else rk)
            if not cursor:
                break
        return keys_out

    @staticmethod
    def normalize_expiry_iso(exp_str: str) -> str:
        """Normalizes YYYY-MM-DD / DD-Mon-YYYY / DD-MM-YYYY to ISO YYYY-MM-DD."""
        raw = str(exp_str or "").strip()[:11]
        if not raw:
            return ""
        for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y"):
            try:
                return datetime.datetime.strptime(raw, fmt).date().isoformat()
            except Exception:
                continue
        return ""

    @classmethod
    async def scan_valid_option_docs(
        cls,
        prefix: str,
        spot_price: float = 0.0,
        purge_invalid: bool = False,
    ) -> list[Dict[str, Any]]:
        """
        Loads live option docs for `prefix` (NIFTY/BANKNIFTY) filtered strictly by active expiry,
        freshness against sibling ticks, and +/-6% spot band — preventing stale/wrong-expiry
        zombie keys from distorting PCR, Max Pain, GEX, or OI Walls.
        """
        cursor = 0
        opt_keys: list[str] = []
        while True:
            cursor, keys = await redis_db.redis.scan(cursor, match=f"LTP:OPT:{prefix}:*", count=200)
            for rk in keys:
                opt_keys.append(rk.decode("utf-8") if isinstance(rk, bytes) else rk)
            if not cursor:
                break
        if not opt_keys:
            return []

        docs, exp_doc = await asyncio.gather(
            redis_db.mget_json(opt_keys),
            redis_db.get_json(f"SYSTEM:EXPIRY:{prefix}"),
        )
        active_exp = cls.normalize_expiry_iso((exp_doc or {}).get("expiry_date", ""))

        newest_ts = 0.0
        for d in docs:
            if not isinstance(d, dict):
                continue
            ts = float(d.get("timestamp") or 0.0)
            if ts > newest_ts:
                newest_ts = ts

        valid: list[Dict[str, Any]] = []
        stale_keys: list[str] = []
        lot_fallback = 65 if prefix == "NIFTY" else 30
        for k, d in zip(opt_keys, docs):
            if not isinstance(d, dict):
                continue
            sym = str(d.get("symbol") or k.replace("LTP:", ""))
            parts = sym.split(":")
            if len(parts) < 3:
                continue
            try:
                strike = float(parts[2][:-2])
            except Exception:
                continue
            if spot_price > 0 and not (spot_price * 0.94 <= strike <= spot_price * 1.06):
                continue

            doc_exp = cls.normalize_expiry_iso(d.get("expiry_date", ""))
            if active_exp and doc_exp and doc_exp != active_exp:
                stale_keys.append(k)
                continue

            ts = float(d.get("timestamp") or 0.0)
            if newest_ts > 0 and ts > 0 and (newest_ts - ts) > 3600.0:
                stale_keys.append(k)
                continue

            if d.get("source") == "nse_official" and d.get("oi_unit") != "shares":
                d = dict(d)
                d["oi"] = int(float(d.get("oi") or 0) * lot_fallback)
                d["delta_oi"] = int(float(d.get("delta_oi") or 0) * lot_fallback)
                d["volume"] = int(float(d.get("volume") or 0) * lot_fallback)
                d["oi_unit"] = "shares"

            valid.append(d)

        if purge_invalid and stale_keys and hasattr(redis_db.redis, "delete"):
            try:
                await redis_db.redis.delete(*stale_keys)
                logger.info(f"Purged {len(stale_keys)} stale/mismatched {prefix} option keys from Redis.")
            except Exception:
                pass

        return valid

    async def purge_stale_option_keys(self) -> int:
        """Removes stale or mismatched-expiry LTP:OPT:* keys across NIFTY & BANKNIFTY."""
        removed = 0
        for idx_name, spot_sym in (("NIFTY", "INDEX:NIFTY50"), ("BANKNIFTY", "INDEX:NIFTYBANK")):
            spot_doc = await redis_db.get_json(f"LTP:{spot_sym}") or {}
            spot_px = float(spot_doc.get("ltp") or 0.0)
            before = len(await self._scan_opt_keys(f"LTP:OPT:{idx_name}:*"))
            await self.scan_valid_option_docs(idx_name, spot_price=spot_px, purge_invalid=True)
            after = len(await self._scan_opt_keys(f"LTP:OPT:{idx_name}:*"))
            removed += max(0, before - after)
        return removed

    async def calculate_max_pain(self, spot_symbol: str):
        """Calculates Max Pain strike for the given index based on live OI near current spot."""
        try:
            spot_doc = await redis_db.get_json(f"LTP:{spot_symbol}") or {}
            spot_price = float(spot_doc.get("ltp", 0.0) or 0.0)

            prefix = "NIFTY" if "NIFTY50" in spot_symbol else "BANKNIFTY"
            docs = await self.scan_valid_option_docs(prefix, spot_price=spot_price, purge_invalid=True)
            if not docs:
                return

            options = []
            for data in docs:
                symbol = data.get("symbol", "")
                oi = float(data.get("oi", 0) or 0)
                parts = symbol.split(":")
                if len(parts) >= 3 and oi > 0:
                    strike_type = parts[2]
                    strike = float(strike_type[:-2])
                    flag = "c" if strike_type.endswith("CE") else "p"
                    options.append({"strike": strike, "type": flag, "oi": oi})

            if not options:
                return

            unique_strikes = sorted({o["strike"] for o in options})
            min_loss = float("inf")
            max_pain_strike = unique_strikes[0]

            for candidate_strike in unique_strikes:
                total_loss = 0.0
                for opt in options:
                    if opt["type"] == "c" and candidate_strike > opt["strike"]:
                        total_loss += (candidate_strike - opt["strike"]) * opt["oi"]
                    elif opt["type"] == "p" and candidate_strike < opt["strike"]:
                        total_loss += (opt["strike"] - candidate_strike) * opt["oi"]
                if total_loss < min_loss:
                    min_loss = total_loss
                    max_pain_strike = candidate_strike

            await redis_db.set_json(f"METRIC:MAX_PAIN:{prefix}", {"strike": max_pain_strike, "loss": min_loss})
        except Exception as e:
            logger.error(f"Error calculating Max Pain: {e}")

    async def calculate_gex(self, spot_symbol: str):
        """
        Calculates Gamma Exposure (GEX):
        GEX = Sum(Call_Gamma * Call_OI * Spot^2 * 0.01) - Sum(Put_Gamma * Put_OI * Spot^2 * 0.01)
        """
        try:
            spot_doc = await redis_db.get_json(f"LTP:{spot_symbol}") or {}
            spot_price = float(spot_doc.get("ltp", 0.0) or 0.0)
            if spot_price <= 0:
                return

            prefix = "NIFTY" if "NIFTY50" in spot_symbol else "BANKNIFTY"
            valid_ltp_docs = await self.scan_valid_option_docs(prefix, spot_price=spot_price)
            if not valid_ltp_docs:
                return
            symbols = [str(d.get("symbol") or "") for d in valid_ltp_docs if d.get("symbol")]
            greek_keys = [f"GREEKS:{s}" for s in symbols]
            greek_docs = await redis_db.mget_json(greek_keys)

            total_gex = 0.0
            total_abs_gex = 0.0
            by_strike_net: Dict[float, float] = {}
            call_gex_by_strike: Dict[float, float] = {}
            put_gex_by_strike: Dict[float, float] = {}

            for symbol, greeks, ltp_data in zip(symbols, greek_docs, valid_ltp_docs):
                if not greeks or not ltp_data:
                    continue
                gamma = float(greeks.get("gamma", 0.0) or 0.0)
                oi = float(ltp_data.get("oi", 0) or 0)
                if oi > 0 and gamma > 0:
                    exposure = gamma * oi * (spot_price ** 2) * 0.01
                    total_abs_gex += exposure
                    parts = symbol.split(":")
                    strike = 0.0
                    if len(parts) >= 3:
                        try:
                            strike = float(parts[2][:-2])
                        except Exception:
                            strike = 0.0
                    if symbol.endswith("CE"):
                        total_gex += exposure
                        if strike > 0:
                            by_strike_net[strike] = by_strike_net.get(strike, 0.0) + exposure
                            call_gex_by_strike[strike] = call_gex_by_strike.get(strike, 0.0) + exposure
                    else:
                        total_gex -= exposure
                        if strike > 0:
                            by_strike_net[strike] = by_strike_net.get(strike, 0.0) - exposure
                            put_gex_by_strike[strike] = put_gex_by_strike.get(strike, 0.0) + exposure

            gex_ratio = round(total_gex / total_abs_gex, 4) if total_abs_gex > 0 else 0.0
            call_gamma_wall = max(call_gex_by_strike.items(), key=lambda kv: kv[1])[0] if call_gex_by_strike else 0.0
            put_gamma_wall = max(put_gex_by_strike.items(), key=lambda kv: kv[1])[0] if put_gex_by_strike else 0.0

            # Zero-Gamma Flip strike: strike nearest spot where strike-level net GEX flips sign
            zero_gamma_strike = 0.0
            sorted_strikes = sorted(by_strike_net.keys())
            best_flip_dist = float("inf")
            for idx_s in range(1, len(sorted_strikes)):
                s_lo, s_hi = sorted_strikes[idx_s - 1], sorted_strikes[idx_s]
                v_lo, v_hi = by_strike_net[s_lo], by_strike_net[s_hi]
                if (v_lo <= 0 < v_hi) or (v_hi <= 0 < v_lo):
                    denom = abs(v_hi - v_lo)
                    frac = abs(v_lo) / denom if denom > 1e-9 else 0.5
                    flip_px = round(s_lo + frac * (s_hi - s_lo), 1)
                    d_spot = abs(flip_px - spot_price)
                    if d_spot < best_flip_dist:
                        best_flip_dist = d_spot
                        zero_gamma_strike = flip_px

            await redis_db.set_json(
                f"METRIC:GEX:{prefix}",
                {
                    "total_gex": round(total_gex, 2),
                    "total_abs_gex": round(total_abs_gex, 2),
                    "gex_ratio": gex_ratio,
                    "zero_gamma_strike": zero_gamma_strike,
                    "call_gamma_wall": call_gamma_wall,
                    "put_gamma_wall": put_gamma_wall,
                },
            )
        except Exception as e:
            logger.error(f"Error calculating GEX: {e}")

    async def calculate_pcr(self, spot_symbol: str):
        """Calculates authoritative Put-Call Ratio (PCR) using +/-6% active strikes around spot."""
        try:
            spot_doc = await redis_db.get_json(f"LTP:{spot_symbol}") or {}
            spot_price = float(spot_doc.get("ltp", 0.0) or 0.0)

            prefix = "NIFTY" if "NIFTY50" in spot_symbol else "BANKNIFTY"
            metric_key = "NIFTY50" if prefix == "NIFTY" else "BANKNIFTY"
            docs = await self.scan_valid_option_docs(prefix, spot_price=spot_price)
            if not docs:
                return

            total_put_oi = 0.0
            total_call_oi = 0.0
            for data in docs:
                symbol = data.get("symbol", "")
                oi = float(data.get("oi", 0) or 0)
                if symbol.endswith("CE"):
                    total_call_oi += oi
                elif symbol.endswith("PE"):
                    total_put_oi += oi

            if total_call_oi > 0:
                pcr = round(total_put_oi / total_call_oi, 4)
                await redis_db.set_json(
                    f"METRIC:PCR:{metric_key}",
                    {"pcr": pcr, "put_oi": total_put_oi, "call_oi": total_call_oi},
                )
        except Exception as e:
            logger.error(f"Error calculating PCR: {e}")

    async def periodic_aggregations(self):
        """Runs aggregate option metrics (Max Pain, GEX, PCR) every 5s active / 30s off-hours."""
        from strategy_engine.state_builder import get_active_market_window_status

        while self.is_running:
            await self.calculate_max_pain("INDEX:NIFTY50")
            await self.calculate_gex("INDEX:NIFTY50")
            await self.calculate_pcr("INDEX:NIFTY50")

            await self.calculate_max_pain("INDEX:NIFTYBANK")
            await self.calculate_gex("INDEX:NIFTYBANK")
            await self.calculate_pcr("INDEX:NIFTYBANK")
            is_active_win, secs_to_active = get_active_market_window_status()
            sleep_s = 5.0 if is_active_win else min(30.0, max(5.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def run(self):
        """Listens to TICK_STREAM with automatic Pub/Sub reconnect recovery and solves Black-Scholes Greeks."""
        self.is_running = True
        logger.info("Greeks Engine (Fast Loop) Started.")

        agg_task = asyncio.create_task(self.periodic_aggregations())
        try:
            while self.is_running:
                pubsub = redis_db.get_subscriber()
                if not pubsub:
                    await asyncio.sleep(2.0)
                    continue

                try:
                    await pubsub.subscribe("TICK_STREAM")
                    async for message in pubsub.listen():
                        if not self.is_running:
                            break
                        if message.get("type") == "message":
                            try:
                                tick_data = json.loads(message["data"])
                                symbol = tick_data.get("symbol", "")
                                if symbol.startswith("OPT:NIFTY:") or symbol.startswith("OPT:BANKNIFTY:"):
                                    prefix = "NIFTY" if symbol.startswith("OPT:NIFTY:") else "BANKNIFTY"
                                    index_sym = "INDEX:NIFTY50" if prefix == "NIFTY" else "INDEX:NIFTYBANK"
                                    spot_str = await redis_db.redis.get(f"LTP:{index_sym}")
                                    if spot_str:
                                        spot_price = float(json.loads(spot_str).get("ltp", 0.0) or 0.0)
                                        if spot_price > 0:
                                            exp_str = tick_data.get("expiry_date") or ""
                                            if not exp_str:
                                                exp_obj = await redis_db.get_json(f"SYSTEM:EXPIRY:{prefix}")
                                                exp_str = exp_obj.get("expiry_date", "") if exp_obj else ""
                                            dte = self.compute_dte_from_date(exp_str)
                                            await self.calculate_greeks(
                                                symbol,
                                                float(tick_data.get("ltp", 0.0) or 0.0),
                                                spot_price,
                                                dte,
                                                float(tick_data.get("iv", 0.0) or 0.0),
                                            )
                            except Exception:
                                pass
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if self.is_running:
                        logger.warning(f"Greeks TICK_STREAM listener interrupted ({e}); reconnecting in 1s...")
                        await asyncio.sleep(1.0)
                finally:
                    close_fn = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
                    if close_fn:
                        try:
                            res = close_fn()
                            if asyncio.iscoroutine(res):
                                await res
                        except Exception:
                            pass
        finally:
            agg_task.cancel()
