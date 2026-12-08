import asyncio
import datetime
import json
import logging
import time
from collections import deque
from typing import Any, Dict
import pytz
from core.redis_client import redis_db

logger = logging.getLogger(__name__)


class OrderflowEngine:
    """
    Computes real-time institutional Orderflow & Microstructure metrics from live tick data:
    1. Cumulative Volume Delta (CVD) with strict IST daily rollover reset & L1 Lee-Ready classification
    2. VWAP (Volume Weighted Average Price)
    3. L2 Orderbook Absorption / Institutional Distribution & OBI Velocity (sub-second WS depth)
    4. Advance/Decline (A/D) Ratio & Order Book Imbalance (OBI)
    """

    def __init__(self):
        self.is_running = False
        self.tz = pytz.timezone("Asia/Kolkata")
        self._last_reset_date: str = ""
        self.cumulative_volume_delta = {"NIFTY50": 0, "BANKNIFTY": 0}
        self.vwap_state = {
            "NIFTY50": {"cumulative_pv": 0.0, "cumulative_vol": 0},
            "BANKNIFTY": {"cumulative_pv": 0.0, "cumulative_vol": 0},
        }
        self._l2_windows: Dict[str, deque] = {
            "NIFTY50": deque(maxlen=180),
            "BANKNIFTY": deque(maxlen=180),
        }

    @staticmethod
    def _classify_aggressor(ltp: float, prev_ltp: float, tick: Dict[str, Any]) -> int:
        best_bid = float(tick.get("bid") or 0.0)
        best_ask = float(tick.get("ask") or 0.0)
        if best_bid <= 0 or best_ask <= 0:
            depth = (tick.get("bid_ask") or {}).get("depth") or []
            if depth and isinstance(depth, list):
                best_bid = float(depth[0].get("bidP") or 0.0)
                best_ask = float(depth[0].get("askP") or 0.0)
        if best_ask > best_bid > 0:
            if ltp >= best_ask:
                return 1
            if ltp <= best_bid:
                return -1
        return 1 if ltp > prev_ltp else (-1 if ltp < prev_ltp else 0)

    async def _ensure_daily_rollover(self, today_ist: str):
        """Resets intraday CVD and VWAP accumulators cleanly when the IST session date changes."""
        if self._last_reset_date == today_ist:
            return
        self._last_reset_date = today_ist
        for metric_key in ("NIFTY50", "BANKNIFTY"):
            existing = await redis_db.get_json(f"METRIC:CVD:{metric_key}")
            if not existing or existing.get("date") != today_ist:
                self.cumulative_volume_delta[metric_key] = 0
                self.vwap_state[metric_key] = {"cumulative_pv": 0.0, "cumulative_vol": 0}
                await redis_db.set_json(
                    f"METRIC:CVD:{metric_key}",
                    {"cvd": 0, "date": today_ist, "updated_at": time.time()},
                )
            else:
                self.cumulative_volume_delta[metric_key] = int(existing.get("cvd") or 0)

    async def process_tick(self, tick: Dict[str, Any]):
        """Processes a single tick and updates VWAP, CVD, and Order Book Imbalance."""
        symbol = tick.get("symbol", "")
        ltp = float(tick.get("ltp", 0.0) or 0.0)
        vol = int(float(tick.get("volume", 0) or 0))
        if ltp <= 0:
            return

        today_ist = datetime.datetime.now(self.tz).date().isoformat()
        await self._ensure_daily_rollover(today_ist)

        prev_tick_str = await redis_db.redis.get(f"PREV_TICK:{symbol}")
        prev_ltp = ltp
        prev_vol = vol
        prev_source = tick.get("source")
        prev_date = None
        if prev_tick_str:
            prev_tick = json.loads(prev_tick_str)
            prev_ltp = float(prev_tick.get("ltp", ltp) or ltp)
            prev_vol = int(float(prev_tick.get("volume", vol) or vol))
            prev_source = prev_tick.get("source")
            prev_date = prev_tick.get("trade_date")

        # Never treat overnight carry, source switches (NSE vs Upstox), or session resets as single-tick surges
        same_day = (prev_date == today_ist) if prev_date else True
        same_source = (prev_source == tick.get("source")) if prev_source else True
        tick_volume = (vol - prev_vol) if (prev_tick_str and same_day and same_source and vol >= prev_vol) else 0
        if tick_volume > 2500000:
            # Cap single-tick delta spike to protect CVD against feed reconnect jumps
            tick_volume = 0

        # 1. Exchange-computed VWAP if present, otherwise accumulate from tick volume
        now_ts = time.time()
        tick_vwap = float(tick.get("vwap", 0.0) or 0.0)
        if symbol == "FUT:NIFTY:CURR":
            if tick_vwap > 0:
                await redis_db.set_json("METRIC:VWAP:NIFTY50", {"vwap": round(tick_vwap, 2), "date": today_ist, "updated_at": now_ts})
            elif tick_volume > 0:
                self.vwap_state["NIFTY50"]["cumulative_pv"] += ltp * tick_volume
                self.vwap_state["NIFTY50"]["cumulative_vol"] += tick_volume
                vwap = self.vwap_state["NIFTY50"]["cumulative_pv"] / self.vwap_state["NIFTY50"]["cumulative_vol"]
                await redis_db.set_json("METRIC:VWAP:NIFTY50", {"vwap": round(vwap, 2), "date": today_ist, "updated_at": now_ts})
        elif symbol == "FUT:BANKNIFTY:CURR":
            if tick_vwap > 0:
                await redis_db.set_json("METRIC:VWAP:BANKNIFTY", {"vwap": round(tick_vwap, 2), "date": today_ist, "updated_at": now_ts})
            elif tick_volume > 0:
                self.vwap_state["BANKNIFTY"]["cumulative_pv"] += ltp * tick_volume
                self.vwap_state["BANKNIFTY"]["cumulative_vol"] += tick_volume
                vwap = self.vwap_state["BANKNIFTY"]["cumulative_pv"] / self.vwap_state["BANKNIFTY"]["cumulative_vol"]
                await redis_db.set_json("METRIC:VWAP:BANKNIFTY", {"vwap": round(vwap, 2), "date": today_ist, "updated_at": now_ts})

        # 2. Cumulative Volume Delta (CVD) - Lee-Ready when L1 depth exists, strictly day-isolated
        if prev_tick_str and same_day and tick_volume > 0:
            direction = self._classify_aggressor(ltp, prev_ltp, tick)
            if direction != 0:
                metric_key = "NIFTY50" if symbol == "FUT:NIFTY:CURR" else ("BANKNIFTY" if symbol == "FUT:BANKNIFTY:CURR" else "")
                if metric_key:
                    existing = await redis_db.get_json(f"METRIC:CVD:{metric_key}")
                    if existing and existing.get("date") == today_ist and isinstance(existing.get("cvd"), (int, float)):
                        base_cvd = int(existing["cvd"])
                    else:
                        base_cvd = self.cumulative_volume_delta[metric_key]
                    self.cumulative_volume_delta[metric_key] = base_cvd + (direction * tick_volume)
                    await redis_db.set_json(
                        f"METRIC:CVD:{metric_key}",
                        {"cvd": int(self.cumulative_volume_delta[metric_key]), "date": today_ist, "updated_at": now_ts},
                    )

        prev_payload = dict(tick)
        prev_payload["trade_date"] = today_ist
        await redis_db.set_json(f"PREV_TICK:{symbol}", prev_payload)

        # 3. Order Book Imbalance (Top 5 Bid/Ask or TBQ/TSQ) + L2 Orderbook Absorption Detector
        depth = tick.get("bid_ask", {}).get("depth", [])
        total_bid_qty = sum(float(b.get("bidQ") or b.get("bq") or 0) for b in depth)
        total_ask_qty = sum(float(a.get("askQ") or a.get("aq") or 0) for a in depth)

        if total_bid_qty == 0 and total_ask_qty == 0:
            total_bid_qty = float(tick.get("tbq", 0) or 0)
            total_ask_qty = float(tick.get("tsq", 0) or 0)

        imbalance = round(total_bid_qty / total_ask_qty, 2) if total_ask_qty > 0 else 1.0
        if total_ask_qty > 0:
            await redis_db.set_json(f"METRIC:IMBALANCE:{symbol}", {"ratio": imbalance})

        if symbol in ("FUT:NIFTY:CURR", "FUT:BANKNIFTY:CURR"):
            m_key = "NIFTY50" if symbol == "FUT:NIFTY:CURR" else "BANKNIFTY"
            aggr_dir = self._classify_aggressor(ltp, prev_ltp, tick) if (prev_tick_str and same_day and tick_volume > 0) else 0
            signed_v = aggr_dir * tick_volume
            await self._update_l2_absorption(
                m_key,
                now_ts=now_ts,
                ltp=ltp,
                tick_vol=tick_volume,
                signed_vol=signed_v,
                bid_q=total_bid_qty,
                ask_q=total_ask_qty,
                obi=imbalance,
            )

    async def _update_l2_absorption(
        self,
        metric_key: str,
        now_ts: float,
        ltp: float,
        tick_vol: int,
        signed_vol: int,
        bid_q: float,
        ask_q: float,
        obi: float,
    ) -> Dict[str, Any]:
        """
        Detects real-time L2 Orderbook Absorption & OBI Velocity across a rolling 60-90s window:
          - BEARISH_ABSORPTION: Heavy aggressive buying (+delta) absorbed at resistance with stalled price & heavy ask book
          - BULLISH_ABSORPTION: Heavy aggressive selling (-delta) absorbed at support with resilient price & heavy bid book
        """
        win = self._l2_windows.setdefault(metric_key, deque(maxlen=180))
        win.append((now_ts, ltp, tick_vol, signed_vol, bid_q, ask_q, obi))
        cutoff = now_ts - 90.0
        while len(win) > 2 and win[0][0] < cutoff:
            win.popleft()

        sc = 2.5 if metric_key == "BANKNIFTY" else 1.0
        vol_thresh = 8000 if metric_key == "BANKNIFTY" else 20000
        delta_thresh = 3500 if metric_key == "BANKNIFTY" else 8000

        tot_vol = sum(x[2] for x in win)
        net_delta = sum(x[3] for x in win)
        first_ltp = win[0][1] if win else ltp
        px_move = round(ltp - first_ltp, 2)
        obis = [x[6] for x in win if x[6] > 0]
        avg_obi = round(sum(obis) / len(obis), 2) if obis else 1.0
        obi_vel = round(obi - win[0][6], 2) if len(win) >= 3 else 0.0

        signal = "NONE"
        strength = 0
        if tot_vol >= vol_thresh:
            # Aggressive selling absorbed without breaking down -> institutional bid support
            if net_delta <= -delta_thresh and px_move >= (-4.5 * sc) and (avg_obi >= 1.12 or obi_vel >= 0.18):
                signal = "BULLISH_ABSORPTION"
                strength = min(100, int(55 + (abs(net_delta) / max(1.0, delta_thresh)) * 20 + max(0.0, avg_obi - 1.0) * 25))
            # Aggressive buying absorbed without breaking out -> institutional ask distribution
            elif net_delta >= delta_thresh and px_move <= (4.5 * sc) and (avg_obi <= 0.88 or obi_vel <= -0.18):
                signal = "BEARISH_ABSORPTION"
                strength = min(100, int(55 + (abs(net_delta) / max(1.0, delta_thresh)) * 20 + max(0.0, 1.0 - avg_obi) * 25))

        doc = {
            "signal": signal,
            "strength": strength,
            "window_vol": int(tot_vol),
            "window_delta": int(net_delta),
            "price_move_pts": px_move,
            "obi": round(obi, 2),
            "avg_obi": avg_obi,
            "obi_velocity": obi_vel,
            "updated_at": now_ts,
        }
        await redis_db.set_json(f"METRIC:ABSORPTION:{metric_key}", doc)
        return doc

    async def calculate_adv_dec(self):
        """Calculates Advance/Decline Ratio from fresh NSE 50-stock breadth or real-time Upstox EQ ticks."""
        try:
            existing_ad = await redis_db.get_json("METRIC:AD_RATIO")
            if (
                existing_ad
                and existing_ad.get("source") == "nse_official"
                and (time.time() - float(existing_ad.get("updated_at", 0) or 0)) < 30.0
            ):
                return

            nifty_raw = await redis_db.get_json("LTP:INDEX:NIFTY50")
            if nifty_raw and nifty_raw.get("advances") is not None and nifty_raw.get("declines") is not None:
                adv = int(nifty_raw["advances"])
                dec = int(nifty_raw["declines"])
                if adv + dec > 0:
                    ad_ratio = round(adv / max(dec, 1), 2)
                    await redis_db.set_json(
                        "METRIC:AD_RATIO",
                        {
                            "advances": adv,
                            "declines": dec,
                            "unchanged": int(nifty_raw.get("unchanged", 0)),
                            "ratio": ad_ratio,
                            "source": "nse_cached",
                            "updated_at": time.time(),
                        },
                    )
                    return

            eq_keys: list[str] = []
            cursor = 0
            while True:
                cursor, keys = await redis_db.redis.scan(cursor, match="LTP:EQ:*", count=100)
                for raw_key in keys:
                    eq_keys.append(raw_key.decode("utf-8") if isinstance(raw_key, bytes) else raw_key)
                if not cursor:
                    break

            adv = 0
            dec = 0
            if eq_keys:
                docs = await redis_db.mget_json(eq_keys)
                for data in docs:
                    if not data:
                        continue
                    ltp = float(data.get("ltp", 0.0) or 0.0)
                    prev_close = float(data.get("close", ltp) or ltp)
                    if ltp > prev_close:
                        adv += 1
                    elif ltp < prev_close:
                        dec += 1

            if adv + dec > 0:
                ad_ratio = round(adv / max(dec, 1), 2)
                await redis_db.set_json(
                    "METRIC:AD_RATIO",
                    {"advances": adv, "declines": dec, "ratio": ad_ratio, "source": "upstox_eq_scan", "updated_at": time.time()},
                )
        except Exception as e:
            logger.error(f"Error calculating A/D Ratio: {e}")

    async def periodic_aggregations(self):
        """Updates fallback A/D Ratio every 5s active / 30s off-hours (PCR maintained by GreeksEngine)."""
        from strategy_engine.state_builder import get_active_market_window_status

        while self.is_running:
            await self.calculate_adv_dec()
            is_active_win, secs_to_active = get_active_market_window_status()
            sleep_s = 5.0 if is_active_win else min(30.0, max(5.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def run(self):
        """Listens to TICK_STREAM with automatic Pub/Sub reconnect recovery so CVD/VWAP never freeze."""
        self.is_running = True
        logger.info("Orderflow Engine (Fast Loop) Started.")

        agg_task = asyncio.create_task(self.periodic_aggregations())
        try:
            while self.is_running:
                pubsub = redis_db.get_subscriber()
                if not pubsub:
                    logger.warning("Orderflow Engine: Pub/Sub unavailable; retrying in 2s...")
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
                                await self.process_tick(tick_data)
                            except Exception as e:
                                logger.error(f"Orderflow tick processing error: {e}")
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if self.is_running:
                        logger.warning(f"Orderflow TICK_STREAM listener interrupted ({e}); reconnecting in 1s...")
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
