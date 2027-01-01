import asyncio
import datetime
import json
import logging
import re
import sqlite3
from typing import Any, Dict, List, Optional

import pytz

from core.database import DB_PATH
from core.redis_client import redis_db
from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG

logger = logging.getLogger(__name__)


class EODSummarizer:
    """
    End-of-Day (EOD) Bhavcopy & Institutional Participant OI Summarizer for Indian Markets.
    Captures closing session data from live Redis telemetry (zero fake 2024 defaults),
    updates SQLite 'daily_sessions' & Redis rolling anchors for next-day continuity.
    """

    def __init__(self):
        self.tz = pytz.timezone("Asia/Kolkata")
        self._init_sqlite_tables()

    def _init_sqlite_tables(self):
        """Initializes daily session archival table in SQLite."""
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                cursor = conn.cursor()
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS daily_sessions (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        date TEXT UNIQUE,
                        regime TEXT,
                        nifty_open REAL,
                        nifty_high REAL,
                        nifty_low REAL,
                        nifty_close REAL,
                        banknifty_close REAL,
                        banknifty_high REAL,
                        banknifty_low REAL,
                        fii_net_crores REAL,
                        dii_net_crores REAL,
                        fii_index_futures_long_pct REAL,
                        nifty_call_wall INTEGER,
                        nifty_put_wall INTEGER,
                        oi_insight TEXT,
                        session_lesson TEXT
                    )
                    """
                )
                for col_sql in (
                    "ALTER TABLE daily_sessions ADD COLUMN banknifty_high REAL",
                    "ALTER TABLE daily_sessions ADD COLUMN banknifty_low REAL",
                ):
                    try:
                        cursor.execute(col_sql)
                    except sqlite3.OperationalError:
                        pass
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.error(f"Failed to initialize daily_sessions table: {e}")

    async def _compute_oi_walls_from_redis(self, nifty_close: float, bank_close: float) -> Dict[str, Optional[int]]:
        """Derives highest active-expiry Call/Put OI walls via unified GreeksEngine option filter."""
        walls: Dict[str, Optional[int]] = {
            "NIFTY_CALL_WALL": None,
            "NIFTY_PUT_WALL": None,
            "BANKNIFTY_CALL_WALL": None,
            "BANKNIFTY_PUT_WALL": None,
        }
        try:
            from data_ingestion.greeks_engine import GreeksEngine

            for idx, spot_px, c_key, p_key in (
                ("NIFTY", nifty_close, "NIFTY_CALL_WALL", "NIFTY_PUT_WALL"),
                ("BANKNIFTY", bank_close, "BANKNIFTY_CALL_WALL", "BANKNIFTY_PUT_WALL"),
            ):
                docs = await GreeksEngine.scan_valid_option_docs(idx, spot_price=spot_px)
                max_ce, max_pe = -1, -1
                for tick in docs:
                    oi = int(tick.get("oi", 0) or 0)
                    sym = str(tick.get("symbol") or "").split(":")[-1]
                    strike_digits = "".join(c for c in sym if c.isdigit())
                    if not strike_digits or oi <= 0:
                        continue
                    strike = int(strike_digits)
                    if sym.endswith("CE") and oi > max_ce:
                        max_ce, walls[c_key] = oi, strike
                    elif sym.endswith("PE") and oi > max_pe:
                        max_pe, walls[p_key] = oi, strike
        except Exception as e:
            logger.debug(f"OI walls scan fallback in EOD: {e}")

        if not walls["NIFTY_CALL_WALL"] and nifty_close > 0:
            walls["NIFTY_CALL_WALL"] = int(round((nifty_close + 100.0) / 100.0)) * 100
        if not walls["NIFTY_PUT_WALL"] and nifty_close > 0:
            walls["NIFTY_PUT_WALL"] = int(round((nifty_close - 100.0) / 100.0)) * 100
        if not walls["BANKNIFTY_CALL_WALL"] and bank_close > 0:
            walls["BANKNIFTY_CALL_WALL"] = int(round((bank_close + 300.0) / 100.0)) * 100
        if not walls["BANKNIFTY_PUT_WALL"] and bank_close > 0:
            walls["BANKNIFTY_PUT_WALL"] = int(round((bank_close - 300.0) / 100.0)) * 100
        return walls

    async def generate_and_save_eod_snapshot(
        self,
        manual_override: Optional[Dict[str, Any]] = None,
        llm_client: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Captures today's real closing telemetry from Redis and updates rolling 5-day memory."""
        now = datetime.datetime.now(self.tz)
        today_str = now.date().isoformat()

        try:
            nifty_tick = await asyncio.wait_for(redis_db.get_json("LTP:INDEX:NIFTY50"), timeout=1.0) or {}
            bank_tick = await asyncio.wait_for(redis_db.get_json("LTP:INDEX:NIFTYBANK"), timeout=1.0) or {}
            fii_dii_data = await asyncio.wait_for(redis_db.get_json("FII_DII_DATA"), timeout=1.0) or {}
            prev_ohlc = await asyncio.wait_for(redis_db.get_json("PREV_DAY_OHLC"), timeout=1.0) or {}

            nifty_close = float(nifty_tick.get("ltp") or nifty_tick.get("close") or (prev_ohlc.get("NIFTY50") or {}).get("close") or 0.0)
            nifty_open = float(nifty_tick.get("open") or 0.0)
            nifty_high = float(nifty_tick.get("high") or 0.0)
            nifty_low = float(nifty_tick.get("low") or 0.0)
            if (nifty_open <= 0 or nifty_high <= 0 or nifty_low <= 0):
                candles_doc = await asyncio.wait_for(redis_db.get_json("CHART:CANDLES:NIFTY50"), timeout=1.0) or {}
                today_bars = [
                    b for b in (candles_doc.get("candles") or [])
                    if isinstance(b, dict) and b.get("timestamp")
                    and datetime.datetime.fromtimestamp(int(b["timestamp"]), self.tz).date().isoformat() == today_str
                ]
                if today_bars:
                    if nifty_open <= 0:
                        nifty_open = float(today_bars[0].get("open") or nifty_close)
                    if nifty_high <= 0:
                        nifty_high = max(float(b.get("high") or 0.0) for b in today_bars) or nifty_close
                    if nifty_low <= 0:
                        lows_today = [float(b.get("low") or 0.0) for b in today_bars if float(b.get("low") or 0.0) > 0]
                        nifty_low = min(lows_today) if lows_today else nifty_close
            nifty_open = nifty_open or nifty_close
            nifty_high = nifty_high or nifty_close
            nifty_low = nifty_low or nifty_close
            bank_close = float(bank_tick.get("ltp") or bank_tick.get("close") or (prev_ohlc.get("BANKNIFTY") or {}).get("close") or 0.0)
            bank_high = float(bank_tick.get("high") or 0.0)
            bank_low = float(bank_tick.get("low") or 0.0)
            if (bank_high <= 0 or bank_low <= 0):
                bn_candles_doc = await asyncio.wait_for(redis_db.get_json("CHART:CANDLES:BANKNIFTY"), timeout=1.0) or {}
                bn_today_bars = [
                    b for b in (bn_candles_doc.get("candles") or [])
                    if isinstance(b, dict) and b.get("timestamp")
                    and datetime.datetime.fromtimestamp(int(b["timestamp"]), self.tz).date().isoformat() == today_str
                ]
                if bn_today_bars:
                    if bank_high <= 0:
                        bank_high = max(float(b.get("high") or 0.0) for b in bn_today_bars) or bank_close
                    if bank_low <= 0:
                        bn_lows = [float(b.get("low") or 0.0) for b in bn_today_bars if float(b.get("low") or 0.0) > 0]
                        bank_low = min(bn_lows) if bn_lows else bank_close
            bank_high = bank_high or bank_close
            bank_low = bank_low or bank_close

            if nifty_close <= 0 and not manual_override:
                return {"status": "SKIPPED", "message": "No live closing quotes available for EOD snapshot."}

            fii_cash = fii_dii_data.get("fii_net_crores", fii_dii_data.get("fii_cash", 0.0))
            dii_cash = fii_dii_data.get("dii_net_crores", fii_dii_data.get("dii_cash", 0.0))
            fii_long_pct = fii_dii_data.get("fii_index_futures_long_pct")

            walls = await self._compute_oi_walls_from_redis(nifty_close, bank_close)
            call_wall = walls["NIFTY_CALL_WALL"] or 0
            put_wall = walls["NIFTY_PUT_WALL"] or 0

            regime = "BALANCED_VALUE_ROTATION"
            if nifty_close > nifty_open + 75:
                regime = "TREND_DAY_BULLISH_EXPANSION"
            elif nifty_close < nifty_open - 75:
                regime = "LIQUIDATION_TREND_BEARISH"

            session_record = {
                "date": today_str,
                "regime": regime,
                "nifty_open": round(nifty_open, 2),
                "nifty_high": round(nifty_high, 2),
                "nifty_low": round(nifty_low, 2),
                "nifty_close": round(nifty_close, 2),
                "banknifty_close": round(bank_close, 2),
                "banknifty_high": round(bank_high, 2),
                "banknifty_low": round(bank_low, 2),
                "fii_net_crores": round(float(fii_cash), 2) if fii_cash is not None else 0.0,
                "dii_net_crores": round(float(dii_cash), 2) if dii_cash is not None else 0.0,
                "fii_index_futures_long_pct": round(float(fii_long_pct), 1) if fii_long_pct is not None else None,
                "nifty_call_wall": call_wall,
                "nifty_put_wall": put_wall,
                "oi_insight": f"Call resistance concentrated at {call_wall}; Put support at {put_wall}.",
                "session_lesson": f"Recorded close ₹{nifty_close:,.2f} ({regime}); align next open with VWAP & PDL/PDH.",
            }
            if manual_override:
                session_record.update(manual_override)

            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                cursor = conn.cursor()
                cursor.execute(
                    """
                    INSERT INTO daily_sessions
                    (date, regime, nifty_open, nifty_high, nifty_low, nifty_close, banknifty_close, banknifty_high, banknifty_low, fii_net_crores, dii_net_crores, fii_index_futures_long_pct, nifty_call_wall, nifty_put_wall, oi_insight, session_lesson)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(date) DO UPDATE SET
                        regime=excluded.regime,
                        nifty_open=excluded.nifty_open,
                        nifty_high=excluded.nifty_high,
                        nifty_low=excluded.nifty_low,
                        nifty_close=excluded.nifty_close,
                        banknifty_close=excluded.banknifty_close,
                        banknifty_high=excluded.banknifty_high,
                        banknifty_low=excluded.banknifty_low,
                        fii_net_crores=excluded.fii_net_crores,
                        dii_net_crores=excluded.dii_net_crores,
                        fii_index_futures_long_pct=excluded.fii_index_futures_long_pct,
                        nifty_call_wall=excluded.nifty_call_wall,
                        nifty_put_wall=excluded.nifty_put_wall,
                        oi_insight=excluded.oi_insight,
                        session_lesson=excluded.session_lesson
                    """,
                    (
                        session_record["date"],
                        session_record["regime"],
                        session_record["nifty_open"],
                        session_record["nifty_high"],
                        session_record["nifty_low"],
                        session_record["nifty_close"],
                        session_record["banknifty_close"],
                        session_record["banknifty_high"],
                        session_record["banknifty_low"],
                        session_record["fii_net_crores"],
                        session_record["dii_net_crores"],
                        session_record["fii_index_futures_long_pct"],
                        session_record["nifty_call_wall"],
                        session_record["nifty_put_wall"],
                        session_record["oi_insight"],
                        session_record["session_lesson"],
                    ),
                )
                conn.commit()

                # Fetch LATEST 5 sessions descending, then reverse to chronological ascending
                cursor.execute(
                    """
                    SELECT date, regime, nifty_open, nifty_high, nifty_low, nifty_close, banknifty_close,
                           fii_net_crores, dii_net_crores, fii_index_futures_long_pct, nifty_call_wall,
                           nifty_put_wall, oi_insight, session_lesson, banknifty_high, banknifty_low
                    FROM daily_sessions
                    ORDER BY date DESC LIMIT 5
                    """
                )
                rows = list(reversed(cursor.fetchall()))
            finally:
                conn.close()

            rolling_sessions = [
                {
                    "date": r[0],
                    "regime": r[1],
                    "nifty_open": r[2],
                    "nifty_high": r[3],
                    "nifty_low": r[4],
                    "nifty_close": r[5],
                    "banknifty_close": r[6],
                    "fii_net_crores": r[7],
                    "dii_net_crores": r[8],
                    "fii_index_futures_long_pct": r[9],
                    "oi_insight": r[12],
                    "session_lesson": r[13],
                    "banknifty_high": r[14],
                    "banknifty_low": r[15],
                }
                for r in rows
            ]

            highs = [float(s["nifty_high"]) for s in rolling_sessions[-3:] if s.get("nifty_high")]
            lows = [float(s["nifty_low"]) for s in rolling_sessions[-3:] if s.get("nifty_low")]
            closes = [float(s["nifty_close"]) for s in rolling_sessions[-5:] if s.get("nifty_close")]
            bn_highs = [float(s["banknifty_high"]) for s in rolling_sessions[-3:] if s.get("banknifty_high")]
            bn_lows = [float(s["banknifty_low"]) for s in rolling_sessions[-3:] if s.get("banknifty_low")]
            bn_closes = [float(s["banknifty_close"]) for s in rolling_sessions[-5:] if s.get("banknifty_close")]
            fii_flows = [float(s["fii_net_crores"]) for s in rolling_sessions[-3:] if s.get("fii_net_crores") is not None]
            latest_session = rolling_sessions[-1] if rolling_sessions else {}

            anchors = {
                "nifty_3d_high": round(max(highs), 2) if highs else None,
                "nifty_3d_low": round(min(lows), 2) if lows else None,
                "nifty_weekly_vwap": round(sum(closes) / len(closes), 2) if closes else None,
                "banknifty_3d_high": round(max(bn_highs), 2) if bn_highs else None,
                "banknifty_3d_low": round(min(bn_lows), 2) if bn_lows else None,
                "banknifty_weekly_vwap": round(sum(bn_closes) / len(bn_closes), 2) if bn_closes else None,
                "fii_3d_net_crores": round(sum(fii_flows), 2) if fii_flows else None,
                "fii_index_futures_long_pct": latest_session.get("fii_index_futures_long_pct"),
                "weekly_expiry_oi_walls": walls,
            }

            await asyncio.wait_for(redis_db.set_json("MEMORY:ROLLING_SESSIONS", rolling_sessions), timeout=1.0)
            await asyncio.wait_for(redis_db.set_json("MEMORY:MULTI_DAY_ANCHORS", anchors), timeout=1.0)

            autopsy_res: Dict[str, Any] = {}
            try:
                autopsy_res = await self.run_post_market_autopsy(
                    llm_client=llm_client,
                    target_date=today_str,
                )
            except Exception as aut_err:
                logger.debug(f"Post-market autopsy skipped during EOD snapshot: {aut_err}")

            logger.info(f"EOD Snapshot saved cleanly for {today_str} (NIFTY ₹{nifty_close:.2f}).")
            return {
                "status": "SUCCESS",
                "date": today_str,
                "anchors": anchors,
                "sessions_count": len(rolling_sessions),
                "autopsy": autopsy_res,
            }
        except Exception as e:
            logger.error(f"Failed to generate EOD snapshot: {e}")
            return {"status": "ERROR", "message": str(e)}

    @staticmethod
    def _parse_iso_ts(ts_str: Optional[str], tz: Any) -> Optional[float]:
        if not ts_str:
            return None
        try:
            dt = datetime.datetime.fromisoformat(str(ts_str))
            if dt.tzinfo is None:
                dt = tz.localize(dt)
            return dt.timestamp()
        except Exception:
            return None

    @staticmethod
    def _classify_trade_deterministic(
        *,
        trade_dir: str,
        net_pnl: float,
        hold_seconds: float,
        mfe_pts: float,
        mae_pts: float,
        spot_fav_30m: float,
        spot_adv_30m: float,
        entry_reason: str,
        exit_reason: str,
        setup_tag: str,
    ) -> tuple[str, str, str]:
        """
        Deterministically separates true process mistakes and exit timing leaks from normal
        market-flip stop-outs so post-trade reflection never invents fear rules after clean trades.
        """
        er_u = str(entry_reason or "").upper()
        xr_u = str(exit_reason or "").upper()
        setup_u = str(setup_tag or "").upper()

        if net_pnl > 0:
            return (
                "WIN_CLEAN",
                "CLEAN_EXECUTION",
                f"{setup_u or trade_dir} captured ₹{net_pnl:+.0f} net over {int(hold_seconds // 60)}m (peak +{mfe_pts:.1f}pt).",
            )

        if mfe_pts >= 15.0 or (spot_fav_30m >= 30.0 and mae_pts > 15.0 and hold_seconds >= 300.0):
            return (
                "EXIT_TIMING_LEAK",
                "PROFIT_LEFT_UNLOCKED",
                f"{setup_u or trade_dir} reached +{max(mfe_pts, 0.0):.1f}pt opt / +{spot_fav_30m:.0f}pt index favorably before reversing to ₹{net_pnl:+.0f}.",
            )

        # Structural mistake signatures in entry context
        if any(k in er_u for k in ("RANGE_CHOP", "ADX 12", "ADX 13", "ADX 14", "ADX 15", "LOW_VELOCITY")) or (
            spot_fav_30m < 12.0 and spot_adv_30m < 15.0 and "THETA" in xr_u
        ):
            return (
                "PROCESS_MISTAKE",
                "CHOP_LOW_ADX",
                f"Low-momentum sideways chop entry ({setup_u}); index stalled (+{spot_fav_30m:.0f}/-{spot_adv_30m:.0f}pt) into theta/SL.",
            )
        if any(
            k in er_u
            for k in (
                "HEADWIND",
                "WALL_CAP",
                "TOO CLOSE",
                "REJECTION_AT",
                "REJECTED_AT",
                "RESISTANCE_NEAR",
                "SUPPORT_NEAR",
                "OVERHEAD WALL",
                "CALL_GAMMA_WALL",
                "PUT_GAMMA_WALL",
            )
        ):
            return (
                "PROCESS_MISTAKE",
                "RESISTANCE_HEADWIND",
                f"Entry too close to S/R or OI wall without confirmed breakout; rejected immediately (₹{net_pnl:+.0f}).",
            )
        if any(k in er_u for k in ("LATE_CALL_CHASE=TRUE", "LATE_PUT_CHASE=TRUE", "EXTENDED", "DIST_VWAP -2", "DIST_VWAP +2")):
            return (
                "PROCESS_MISTAKE",
                "EXTENDED_CHASE",
                f"Chased extended move away from EMA9/VWAP; pulled back sharply (₹{net_pnl:+.0f}).",
            )
        if "ORB_INDEX_STOP" in xr_u and hold_seconds < 1800.0:
            return (
                "PROCESS_MISTAKE",
                "OPENING_WHIPSAW",
                f"Opening range breakout failed quickly in {int(hold_seconds // 60)}m; index snapped back across OR boundary.",
            )

        return (
            "GOOD_ENTRY_MARKET_FLIP",
            "NORMAL_VARIANCE_FLIP",
            f"Valid {setup_u or trade_dir} structure stopped cleanly (₹{net_pnl:+.0f}) when market flipped unexpectedly — accept variance.",
        )

    @staticmethod
    def _scan_missed_opportunities(
        today_bars: List[Dict[str, Any]],
        trade_windows: List[tuple[float, float]],
        snaps: List[tuple[float, str, str]],
        target_date: str,
        tz: Any,
        min_move_pts: float = 75.0,
    ) -> List[Dict[str, Any]]:
        """Detects >=75pt 25m directional Nifty swings that occurred while the book was flat."""
        if len(today_bars) < 30:
            return []
        raw_hits: List[Dict[str, Any]] = []
        n = len(today_bars)
        for i in range(15, n - 10):
            ts_start = float(today_bars[i]["timestamp"])
            dt_s = datetime.datetime.fromtimestamp(ts_start, tz)
            hm = dt_s.strftime("%H:%M")
            if hm < "09:30" or hm > "14:55":
                continue
            window = today_bars[i : min(n, i + 26)]
            p0 = float(today_bars[i]["close"])
            hi = max(float(b["high"]) for b in window)
            lo = min(float(b["low"]) for b in window)
            up_m = hi - p0
            dn_m = p0 - lo
            direction = None
            move = 0.0
            end_px = p0
            if up_m >= min_move_pts and up_m >= dn_m * 1.4:
                direction, move, end_px = "CALL", up_m, hi
            elif dn_m >= min_move_pts and dn_m >= up_m * 1.4:
                direction, move, end_px = "PUT", dn_m, lo
            if not direction:
                continue

            ts_end = float(window[-1]["timestamp"])
            if any(not (w_end < ts_start or w_start > ts_end) for (w_start, w_end) in trade_windows):
                continue

            block_reason = "NO_SIGNAL_OR_OBSERVE"
            nearest_reason = ""
            # Check snapshots inside the full swing window [ts_start - 180s, ts_end] with priority for explicit blocks
            window_snaps = [
                (s_ts, s_hm, s_r)
                for s_ts, s_hm, s_r in snaps
                if (ts_start - 180.0) <= s_ts <= ts_end
            ]
            # Prefer explicit Fast-Track / Respect-LLM / Late-Chase blocks matching the swing direction
            opp_tok = "ENTER_CALL" if direction == "PUT" else "ENTER_PUT"
            same_chase_tok = "LATE_PUT_CHASE" if direction == "PUT" else "LATE_CALL_CHASE"
            best_prio = -1
            best_dt = float("inf")
            for s_ts, s_hm, s_r in window_snaps:
                r_u = s_r.upper()
                if opp_tok in r_u:
                    continue
                is_llm_hold = (
                    "AWAITING_LLM_CONFIRMATION" in r_u
                    or "AWAITING LLM CONFIRMATION" in r_u
                    or "FAST-TRACK HELD" in r_u
                    or "RESPECT-LLM VETO" in r_u
                )
                is_dir_chase = (
                    f"{same_chase_tok}=TRUE" in r_u
                    or f"{same_chase_tok}: TRUE" in r_u
                    or (same_chase_tok in r_u and f"{same_chase_tok}=FALSE" not in r_u and "VETO LIFTED" not in r_u)
                )
                if is_llm_hold:
                    prio = 3
                elif is_dir_chase or "FAST-TRACK" in r_u:
                    prio = 2
                elif "NO_EDGE_WAIT" in r_u:
                    prio = 1
                else:
                    prio = 0
                dt_diff = abs(s_ts - ts_start)
                if prio > best_prio or (prio == best_prio and dt_diff < best_dt):
                    best_prio = prio
                    best_dt = dt_diff
                    nearest_reason = s_r
            nr_u = nearest_reason.upper()
            if "RESPECT-LLM VETO" in nr_u or ("VETO" in nr_u and "VETO LIFTED" not in nr_u):
                block_reason = "RESPECT_LLM_VETO"
            elif (
                "AWAITING_LLM_CONFIRMATION" in nr_u
                or "AWAITING LLM CONFIRMATION" in nr_u
                or "FAST-TRACK HELD" in nr_u
                or "TIMEOUT" in nr_u
            ):
                block_reason = "LLM_TIMEOUT_HELD"
            elif (
                f"{same_chase_tok}=TRUE" in nr_u
                or f"{same_chase_tok}: TRUE" in nr_u
                or (same_chase_tok in nr_u and f"{same_chase_tok}=FALSE" not in nr_u and "VETO LIFTED" not in nr_u)
            ):
                block_reason = "ANTI_LATE_CHASE"
            elif "NO_EDGE_WAIT" in nr_u:
                block_reason = "QUANT_NO_EDGE_WAIT"

            raw_hits.append({
                "trade_date": target_date,
                "time_hhmm": hm,
                "ts": ts_start,
                "direction": direction,
                "move_pts": round(move, 1),
                "spot_start": round(p0, 1),
                "spot_end": round(end_px, 1),
                "block_reason": block_reason,
                "lesson_note": f"Missed +{move:.0f}pt {direction} leg ({p0:.1f}->{end_px:.1f}) blocked by {block_reason}: {nearest_reason[:120]}",
            })

        # Deduplicate swings within 35 minutes of an already selected larger swing
        selected: List[Dict[str, Any]] = []
        for cand in sorted(raw_hits, key=lambda x: x["move_pts"], reverse=True):
            if any(abs(cand["ts"] - kept["ts"]) < 2100.0 for kept in selected):
                continue
            selected.append(cand)
            if len(selected) >= 3:
                break
        return sorted(selected, key=lambda x: x["ts"])

    async def run_post_market_autopsy(
        self,
        llm_client: Optional[Any] = None,
        target_date: Optional[str] = None,
        today_bars: Optional[List[Dict[str, Any]]] = None,
        decision_history: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """
        Audits all closed trades and missed >75pt trend legs for `target_date` (default today IST),
        updates `historical_episodes` with causal MISTAKE_CATEGORY / ROOT_CAUSE_TAG classifications,
        records `missed_opportunities`, and refreshes clustered Bandit stats.
        """
        d_str = target_date or datetime.datetime.now(self.tz).date().isoformat()
        ymd = d_str.replace("-", "")
        rag = QuantEpisodicMemoryRAG()

        if today_bars is None:
            candles_doc = await asyncio.wait_for(redis_db.get_json("CHART:CANDLES:NIFTY50"), timeout=1.0) or {}
            today_bars = [
                b for b in (candles_doc.get("candles") or [])
                if isinstance(b, dict) and b.get("timestamp")
                and datetime.datetime.fromtimestamp(int(b["timestamp"]), self.tz).date().isoformat() == d_str
                and "09:15" <= datetime.datetime.fromtimestamp(int(b["timestamp"]), self.tz).strftime("%H:%M") <= "15:29"
            ]
            today_bars.sort(key=lambda b: int(b["timestamp"]))

        snaps: List[tuple[float, str, str]] = []
        if isinstance(decision_history, dict):
            for k, v in sorted(decision_history.items()):
                if not isinstance(v, dict):
                    continue
                hm_p = str(k).split("_")[2] if len(str(k).split("_")) >= 3 else ""
                if len(hm_p) >= 6:
                    try:
                        d_obj = datetime.date.fromisoformat(d_str)
                        ts_s = self.tz.localize(datetime.datetime(d_obj.year, d_obj.month, d_obj.day, int(hm_p[:2]), int(hm_p[2:4]), int(hm_p[4:6]))).timestamp()
                        snaps.append((ts_s, f"{hm_p[:2]}:{hm_p[2:4]}", str(v.get("reason") or "")))
                    except Exception:
                        pass
        elif redis_db.is_connected and redis_db.redis is not None:
            try:
                keys = await asyncio.wait_for(redis_db.redis.keys(f"DECISION:HISTORY:DEC_{ymd}_*"), timeout=1.5)
                d_obj = datetime.date.fromisoformat(d_str)
                intraday_keys = []
                for k in sorted(keys or []):
                    parts = str(k).split("_")
                    hm_p = parts[2] if len(parts) >= 3 else ""
                    if len(hm_p) >= 6 and "091500" <= hm_p[:6] <= "153500":
                        intraday_keys.append((k, hm_p))
                intraday_keys = intraday_keys[:1200]
                raw_vals = None
                if intraday_keys and hasattr(redis_db.redis, "mget"):
                    try:
                        raw_vals = await asyncio.wait_for(
                            redis_db.redis.mget([k for k, _ in intraday_keys]),
                            timeout=2.0,
                        )
                    except Exception:
                        raw_vals = None
                for idx_k, (k, hm_p) in enumerate(intraday_keys):
                    raw_s = None
                    if raw_vals is not None and idx_k < len(raw_vals):
                        rv = raw_vals[idx_k]
                        if isinstance(rv, str):
                            try:
                                raw_s = json.loads(rv)
                            except Exception:
                                raw_s = None
                        elif isinstance(rv, dict):
                            raw_s = rv
                    else:
                        raw_s = await redis_db.get_json(k)
                    if not isinstance(raw_s, dict):
                        continue
                    ts_s = self.tz.localize(datetime.datetime(d_obj.year, d_obj.month, d_obj.day, int(hm_p[:2]), int(hm_p[2:4]), int(hm_p[4:6]))).timestamp()
                    snaps.append((ts_s, f"{hm_p[:2]}:{hm_p[2:4]}", str(raw_s.get("reason") or "")))
            except Exception:
                pass
        snaps.sort(key=lambda x: x[0])

        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute(
                "SELECT id, timestamp, symbol, action, qty, price, confidence, reason, pnl, mode FROM trade_logs WHERE timestamp LIKE ? ORDER BY id ASC",
                (f"{d_str}%",),
            )
            t_rows = [dict(r) for r in cur.fetchall()]
            cur.execute(
                "SELECT id, timestamp, symbol, trade_dir, setup_tag, win_rate_pct, lesson_learned, regime_cluster, mfe_pts, mae_pts, entry_spot, exit_spot, pnl_inr, autopsy_done FROM historical_episodes WHERE regime_id LIKE 'LIVE_TRADE_%' AND timestamp LIKE ? ORDER BY id ASC",
                (f"{d_str}%",),
            )
            ep_rows = [dict(r) for r in cur.fetchall()]
        finally:
            conn.close()

        # Pair FIFO entry->exit trades for target_date
        open_q: Dict[tuple[str, str], List[Dict[str, Any]]] = {}
        closed_pairs: List[Dict[str, Any]] = []
        trade_windows: List[tuple[float, float]] = []
        for tr in t_rows:
            sym = str(tr.get("symbol") or "").upper()
            mode = str(tr.get("mode") or "PAPER").upper()
            act = str(tr.get("action") or "").upper()
            if act == "BUY":
                open_q.setdefault((mode, sym), []).append(tr)
            elif act == "SELL":
                q = open_q.get((mode, sym)) or []
                ent = q.pop(0) if q else None
                t_in = self._parse_iso_ts(ent.get("timestamp") if ent else None, self.tz)
                t_out = self._parse_iso_ts(tr.get("timestamp"), self.tz) or 0.0
                if t_in and t_out:
                    trade_windows.append((t_in, t_out))
                e_px = float(ent.get("price") or 0.0) if ent else 0.0
                x_px = float(tr.get("price") or 0.0)
                qty = int(tr.get("qty") or (ent.get("qty") if ent else 0) or 65)
                gross = float(tr.get("pnl") or 0.0)
                fee = 120.0 if (mode == "PAPER" and ent is not None) else 0.0
                net = round(gross - fee, 2)
                closed_pairs.append({
                    "sym": sym,
                    "mode": mode,
                    "trade_dir": "CALL" if sym.endswith("CE") else "PUT",
                    "t_in_ts": t_in or t_out,
                    "t_out_ts": t_out,
                    "entry_time": (ent.get("timestamp") if ent else "")[11:16],
                    "exit_time": str(tr.get("timestamp") or "")[11:16],
                    "hold_seconds": max(0.0, t_out - (t_in or t_out)),
                    "entry_px": e_px,
                    "exit_px": x_px,
                    "qty": qty,
                    "net_pnl": net,
                    "entry_reason": str(ent.get("reason") or "") if ent else "",
                    "exit_reason": str(tr.get("reason") or ""),
                })

        # Match each closed trade to its episode row & compute 1m spot path MFE/MAE
        used_ep_ids = set()
        audited_items: List[Dict[str, Any]] = []
        for cp in closed_pairs:
            best_ep = None
            best_diff = float("inf")
            for ep in ep_rows:
                if ep["id"] in used_ep_ids:
                    continue
                ep_ts = self._parse_iso_ts(ep.get("timestamp"), self.tz) or 0.0
                ep_sym = str(ep.get("symbol") or "").upper()
                ep_dir = str(ep.get("trade_dir") or "").upper()
                if ep_sym and ep_sym != cp["sym"]:
                    continue
                if (not ep_sym) and ep_dir and ep_dir != cp["trade_dir"]:
                    continue
                diff = abs(ep_ts - cp["t_out_ts"])
                if diff <= 180.0 and diff < best_diff:
                    best_diff = diff
                    best_ep = ep
            if best_ep:
                used_ep_ids.add(best_ep["id"])

            spot_in = float((best_ep or {}).get("entry_spot") or 0.0)
            spot_out = float((best_ep or {}).get("exit_spot") or 0.0)
            spot_fav_30m = 0.0
            spot_adv_30m = 0.0
            if today_bars:
                b_in = min(today_bars, key=lambda b: abs(float(b["timestamp"]) - cp["t_in_ts"]))
                b_out = min(today_bars, key=lambda b: abs(float(b["timestamp"]) - cp["t_out_ts"]))
                if spot_in <= 0:
                    spot_in = float(b_in["close"])
                if spot_out <= 0:
                    spot_out = float(b_out["close"])
                fwd_bars = [b for b in today_bars if cp["t_in_ts"] <= float(b["timestamp"]) <= (cp["t_in_ts"] + 1800.0)]
                if fwd_bars and spot_in > 0:
                    hi_f = max(float(b["high"]) for b in fwd_bars)
                    lo_f = min(float(b["low"]) for b in fwd_bars)
                    if cp["trade_dir"] == "CALL":
                        spot_fav_30m = round(max(0.0, hi_f - spot_in), 1)
                        spot_adv_30m = round(max(0.0, spot_in - lo_f), 1)
                    else:
                        spot_fav_30m = round(max(0.0, spot_in - lo_f), 1)
                        spot_adv_30m = round(max(0.0, hi_f - spot_in), 1)

            mfe_pts = float((best_ep or {}).get("mfe_pts") or 0.0)
            mae_pts = float((best_ep or {}).get("mae_pts") or 0.0)
            if mfe_pts <= 0 and spot_fav_30m > 0:
                mfe_pts = round(spot_fav_30m * 0.55, 1)
            if mae_pts <= 0 and cp["entry_px"] > cp["exit_px"]:
                mae_pts = round(cp["entry_px"] - cp["exit_px"], 1)

            setup_tag = str((best_ep or {}).get("setup_tag") or "")
            if not setup_tag:
                m_st = re.search(r"\[(NARROW_ORB_TREND_DAY|SQUEEZE_WRITER_UNWIND|TREND_PULLBACK_TO_VALUE|FAILED_AUCTION_REVERSAL|VWAP_ACCEPTANCE_TREND_DRIVE|CONSOLIDATION_EXPANSION_BREAKOUT|REVERSAL_TOP_FADE_PUT|REVERSAL_BOTTOM_FADE_CALL)", cp["entry_reason"])
                if m_st:
                    setup_tag = m_st.group(1)
                elif "NARROW_ORB" in cp["entry_reason"].upper():
                    setup_tag = "NARROW_ORB_TREND_DAY"
                elif "SCALP" in cp["entry_reason"].upper():
                    setup_tag = "SCALP"
                else:
                    setup_tag = "DISCRETIONARY_LLM"

            det_cat, det_cause, det_lesson = self._classify_trade_deterministic(
                trade_dir=cp["trade_dir"],
                net_pnl=cp["net_pnl"],
                hold_seconds=cp["hold_seconds"],
                mfe_pts=mfe_pts,
                mae_pts=mae_pts,
                spot_fav_30m=spot_fav_30m,
                spot_adv_30m=spot_adv_30m,
                entry_reason=cp["entry_reason"],
                exit_reason=cp["exit_reason"],
                setup_tag=setup_tag,
            )
            audited_items.append({
                **cp,
                "episode_id": best_ep["id"] if best_ep else None,
                "setup_tag": setup_tag,
                "regime_cluster": (best_ep or {}).get("regime_cluster") or "",
                "mfe_pts": mfe_pts,
                "mae_pts": mae_pts,
                "spot_in": spot_in,
                "spot_out": spot_out,
                "spot_fav_30m": spot_fav_30m,
                "spot_adv_30m": spot_adv_30m,
                "det_cat": det_cat,
                "det_cause": det_cause,
                "det_lesson": det_lesson,
            })

        missed_opps = self._scan_missed_opportunities(today_bars or [], trade_windows, snaps, d_str, self.tz)
        for mo in missed_opps:
            rag.record_missed_opportunity(
                trade_date=d_str,
                time_hhmm=mo["time_hhmm"],
                direction=mo["direction"],
                move_pts=mo["move_pts"],
                spot_start=mo["spot_start"],
                spot_end=mo["spot_end"],
                block_reason=mo["block_reason"],
                lesson_note=mo["lesson_note"],
            )

        # Optional 1-shot LLM synthesis for rich causal attribution (strictly bounded, never crashes EOD)
        daily_lesson = ""
        llm_by_ep: Dict[int, Dict[str, Any]] = {}
        if llm_client is not None and hasattr(llm_client, "generate_structured_json") and (audited_items or missed_opps):
            try:
                sys_p = (
                    "You are the EOD Quant Risk & Process Auditor for NSE NIFTY/BANKNIFTY options. "
                    "Review today's completed trades and missed >=75pt trend moves. Return STRICT JSON ONLY: "
                    '{"trades":[{"episode_id":<int>,"mistake_category":"WIN_CLEAN|PROCESS_MISTAKE|GOOD_ENTRY_MARKET_FLIP|EXIT_TIMING_LEAK",'
                    '"root_cause_tag":"<SHORT_ENUM>","lesson_learned":"<1 crisp factual sentence>"}],'
                    '"daily_session_lesson":"<1-2 concise sentences summarizing process & missed moves>"}. '
                    "CRITICAL ANTI-OVERFITTING RULE: If a losing trade entered on valid structure and stopped cleanly when the market flipped unexpectedly, "
                    "classify it strictly as GOOD_ENTRY_MARKET_FLIP (NOT PROCESS_MISTAKE) so we never paralyze future valid setups."
                )
                compact_trades = [
                    {
                        "episode_id": it["episode_id"],
                        "symbol": it["sym"],
                        "dir": it["trade_dir"],
                        "setup": it["setup_tag"],
                        "time": f"{it['entry_time']}->{it['exit_time']}",
                        "net_pnl": it["net_pnl"],
                        "opt_mfe": it["mfe_pts"],
                        "spot_fav_30m": it["spot_fav_30m"],
                        "spot_adv_30m": it["spot_adv_30m"],
                        "det_cat": it["det_cat"],
                        "entry_why": it["entry_reason"][:180],
                        "exit_why": it["exit_reason"][:120],
                    }
                    for it in audited_items
                    if it["episode_id"] is not None
                ]
                user_p = json.dumps({
                    "date": d_str,
                    "day_ohlc": {
                        "open": today_bars[0]["open"],
                        "high": max(b["high"] for b in today_bars),
                        "low": min(b["low"] for b in today_bars),
                        "close": today_bars[-1]["close"],
                    } if today_bars else {},
                    "trades": compact_trades,
                    "missed_moves": [{"time": m["time_hhmm"], "dir": m["direction"], "pts": m["move_pts"], "why": m["block_reason"]} for m in missed_opps],
                }, separators=(",", ":"))
                llm_res = await asyncio.wait_for(llm_client.generate_structured_json(sys_p, user_p, max_total_wait_s=45.0), timeout=48.0)
                if isinstance(llm_res, dict):
                    daily_lesson = str(llm_res.get("daily_session_lesson") or "").strip()
                    allowed_cats = {"WIN_CLEAN", "PROCESS_MISTAKE", "GOOD_ENTRY_MARKET_FLIP", "EXIT_TIMING_LEAK"}
                    raw_trades = llm_res.get("trades")
                    for lt in (raw_trades if isinstance(raw_trades, list) else []):
                        if isinstance(lt, dict) and lt.get("episode_id") is not None:
                            try:
                                ep_key = int(lt["episode_id"])
                            except (TypeError, ValueError):
                                continue
                            cat_v = str(lt.get("mistake_category") or "").upper()
                            if cat_v in allowed_cats:
                                llm_by_ep[ep_key] = lt
            except Exception as llm_e:
                logger.debug(f"EOD LLM synthesis fell back cleanly to deterministic classifier: {llm_e}")

        for it in audited_items:
            ep_id = it["episode_id"]
            if ep_id is None:
                continue
            ov = llm_by_ep.get(int(ep_id)) or {}
            mcat = str(ov.get("mistake_category") or it["det_cat"]).upper()
            rtag = str(ov.get("root_cause_tag") or it["det_cause"]).upper()
            les = str(ov.get("lesson_learned") or it["det_lesson"]).strip()
            dir_prefix = f"[{it['trade_dir']}]"
            les_tagged = les if les.upper().startswith(dir_prefix) else f"{dir_prefix} {les}"
            rag.update_episode_autopsy(
                episode_id=int(ep_id),
                mistake_category=mcat,
                root_cause_tag=rtag,
                lesson_learned=les_tagged,
                mfe_pts=it["mfe_pts"],
                mae_pts=it["mae_pts"],
                entry_spot=it["spot_in"],
                exit_spot=it["spot_out"],
                pnl_inr=it["net_pnl"],
            )

        llm_enriched = bool(llm_by_ep or daily_lesson)
        if not daily_lesson and (audited_items or missed_opps):
            wins_n = sum(1 for x in audited_items if x["net_pnl"] > 0)
            pm_n = sum(1 for x in audited_items if x["det_cat"] == "PROCESS_MISTAKE")
            daily_lesson = (
                f"{d_str}: {len(audited_items)} trades ({wins_n}W/{len(audited_items) - wins_n}L, {pm_n} process mistakes); "
                f"{len(missed_opps)} missed >=75pt legs audited."
            )

        if daily_lesson:
            await self._persist_autopsy_daily_lesson(d_str, daily_lesson)

        bandit_stats = rag.compute_cluster_bandit_stats()
        summary = {
            "date": d_str,
            "trades_audited": len(audited_items),
            "missed_opportunities": len(missed_opps),
            "llm_enriched": llm_enriched,
            "daily_session_lesson": daily_lesson,
            "autopsy_summary": bandit_stats.get("autopsy_summary"),
        }
        try:
            await asyncio.wait_for(redis_db.set_json(f"MEMORY:EOD_AUTOPSY:{d_str}", summary, expire=86400 * 7), timeout=1.0)
        except Exception:
            pass
        return summary

    async def _persist_autopsy_daily_lesson(self, d_str: str, lesson: str) -> None:
        """Synchronizes SQLite `daily_sessions.session_lesson` and Redis `MEMORY:ROLLING_SESSIONS` cleanly."""
        clean_lesson = str(lesson or "").strip()[:280]
        if not clean_lesson:
            return
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                conn.execute(
                    "UPDATE daily_sessions SET session_lesson = ? WHERE date = ?",
                    (clean_lesson, d_str),
                )
                conn.commit()
            finally:
                conn.close()
        except Exception as db_err:
            logger.debug(f"Failed updating daily_sessions.session_lesson for {d_str}: {db_err}")
        try:
            rolling = await asyncio.wait_for(redis_db.get_json("MEMORY:ROLLING_SESSIONS"), timeout=1.0)
            if isinstance(rolling, list):
                changed = False
                for sess in rolling:
                    if isinstance(sess, dict) and sess.get("date") == d_str:
                        sess["session_lesson"] = clean_lesson
                        changed = True
                if changed:
                    await asyncio.wait_for(redis_db.set_json("MEMORY:ROLLING_SESSIONS", rolling), timeout=1.0)
        except Exception:
            pass
