import json
import logging
import re
import sqlite3
import os
import datetime
import pytz
import numpy as np
from typing import Dict, Any, List, Optional
from core.database import DB_PATH

logger = logging.getLogger(__name__)

# Incremented whenever strategy/risk rules shift materially so legacy pre-fix rewards never distort current Bandit nudges.
CURRENT_POLICY_EPOCH = "2026.12.30"


class QuantEpisodicMemoryRAG:
    """
    Sub-millisecond Quant Episodic Vector Memory (RAG) & Regime Bandit Engine for NSE Index Options.

    Combines:
    1. 12-D normalized cosine similarity lookup across canonical market regimes & live episodes.
    2. Regime-clustered statistical scorecards (playbook x direction x ORB x GEX) with Beta-binomial
       shrinkage (requiring N >= 5 before surfacing guidance and N >= 8 before bounded bandit nudges).
    3. Post-market autopsy classifications separating real PROCESS_MISTAKE / EXIT_TIMING_LEAK from
       normal GOOD_ENTRY_MARKET_FLIP variance, plus missed-opportunity counters.
    """

    def __init__(self):
        self.tz = pytz.timezone('Asia/Kolkata')
        self._init_sqlite_episodes()
        self.canonical_archetypes = self._get_canonical_archetypes()

    @staticmethod
    def compute_regime_cluster(
        state_dict: Optional[Dict[str, Any]],
        setup_tag: str = "",
        trade_dir: str = "",
    ) -> str:
        """Builds a compact 4-part cluster key (`PLAYBOOK|DIR|ORB|GEX`) for empirical N>=5/8 stats."""
        sd = state_dict if isinstance(state_dict, dict) else {}
        qsig = sd.get("quant_signal") or {}
        qi = sd.get("quant_intel") or {}
        indices = sd.get("indices") or {}
        st = (indices.get("NIFTY50") or {}).get("short_term") or {}
        opt = sd.get("options_data") or {}

        pb = str(setup_tag or qsig.get("playbook") or "UNKNOWN").strip().upper() or "UNKNOWN"
        td_raw = str(trade_dir or qsig.get("recommended_action") or "").strip().upper()
        if "CALL" in td_raw or td_raw.endswith("CE"):
            side = "CALL"
        elif "PUT" in td_raw or td_raw.endswith("PE"):
            side = "PUT"
        else:
            side = "NEUTRAL"

        orb_raw = str(st.get("orb_state") or qi.get("orb_state") or "").upper()
        if orb_raw in ("ABOVE_ORB_HIGH", "BELOW_ORB_LOW"):
            orb_b = orb_raw
        elif orb_raw == "INSIDE_ORB":
            orb_b = "INSIDE_ORB"
        else:
            orb_b = "ORB_NA"

        gamma_raw = str(qi.get("gamma_regime") or "").upper()
        if gamma_raw in ("SHORT_GAMMA_ACCELERATOR", "LONG_GAMMA_PIN", "NEUTRAL_GAMMA"):
            gex_b = gamma_raw
        else:
            gex_v = float(opt.get("NIFTY_GEX") or 0.0)
            gex_bil = (gex_v / 1e9) if abs(gex_v) > 1e6 else gex_v
            gex_b = "SHORT_GAMMA_ACCELERATOR" if gex_bil <= -25.0 else ("LONG_GAMMA_PIN" if gex_bil >= 25.0 else "NEUTRAL_GAMMA")
        return f"{pb}|{side}|{orb_b}|{gex_b}"

    def _init_sqlite_episodes(self):
        """Ensures episodic memory, autopsy fields, and missed-opportunity tables exist in SQLite."""
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            conn.execute('PRAGMA busy_timeout=5000')
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS historical_episodes (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    regime_id TEXT,
                    name TEXT,
                    market_phase TEXT,
                    feature_vector TEXT,
                    outcome_result TEXT,
                    win_rate_pct REAL,
                    lesson_learned TEXT,
                    quant_directive TEXT
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS missed_opportunities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT,
                    trade_date TEXT,
                    time_hhmm TEXT,
                    direction TEXT,
                    move_pts REAL,
                    spot_start REAL,
                    spot_end REAL,
                    block_reason TEXT,
                    lesson_note TEXT,
                    UNIQUE(trade_date, time_hhmm, direction)
                )
            ''')
            conn.commit()

            # Check if empty, seed with canonical Indian market regimes
            cursor.execute('SELECT COUNT(*) FROM historical_episodes')
            count = cursor.fetchone()[0]
            if count == 0:
                self._seed_canonical_episodes(cursor, conn)

            # Non-destructive schema evolution for provenance, MFE/MAE, autopsy, and regime clustering
            for col_sql in (
                "ALTER TABLE historical_episodes ADD COLUMN trade_dir TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN setup_tag TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN symbol TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN sample_count INTEGER DEFAULT 1",
                "ALTER TABLE historical_episodes ADD COLUMN is_entry_vector INTEGER DEFAULT 0",
                "ALTER TABLE historical_episodes ADD COLUMN regime_cluster TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN mistake_category TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN root_cause_tag TEXT DEFAULT ''",
                "ALTER TABLE historical_episodes ADD COLUMN entry_price REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN exit_price REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN mfe_pts REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN mae_pts REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN entry_spot REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN exit_spot REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN pnl_inr REAL DEFAULT 0.0",
                "ALTER TABLE historical_episodes ADD COLUMN autopsy_done INTEGER DEFAULT 0",
                "ALTER TABLE historical_episodes ADD COLUMN policy_epoch TEXT DEFAULT 'LEGACY'",
            ):
                try:
                    cursor.execute(col_sql)
                except sqlite3.OperationalError:
                    pass

            self._backfill_legacy_sell_episodes(cursor)
            self._purge_foreign_live_episodes(cursor)
            conn.commit()
            conn.close()
        except Exception as e:
            logger.error(f"Failed to initialize episodic memory database: {e}")

    def _purge_foreign_live_episodes(self, cursor: sqlite3.Cursor) -> None:
        """Drops trade lessons for contracts the engine never trades (e.g. manual SENSEX trades once adopted from Groww)."""
        try:
            cursor.execute(
                """
                DELETE FROM historical_episodes
                WHERE regime_id LIKE 'LIVE_TRADE_%'
                  AND COALESCE(symbol, '') <> ''
                  AND symbol NOT LIKE 'OPT:NIFTY:%'
                  AND symbol NOT LIKE 'OPT:BANKNIFTY:%'
                """
            )
            if cursor.rowcount:
                logger.info(f"Removed {cursor.rowcount} trade lessons for non-NIFTY/BANKNIFTY contracts from episodic memory.")
        except Exception as e:
            logger.debug(f"Foreign episode purge skipped: {e}")

    def _backfill_legacy_sell_episodes(self, cursor: sqlite3.Cursor) -> None:
        """
        Idempotently repairs legacy 'LIVE_TRADE_SELL_*' rows by cross-referencing trade_logs
        so historical CALL vs PUT trades are accurately labeled instead of generic '(SELL)'.
        """
        try:
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='trade_logs'")
            if not cursor.fetchone():
                return
            cursor.execute(
                """
                SELECT id, timestamp, regime_id, outcome_result, lesson_learned, trade_dir
                FROM historical_episodes
                WHERE regime_id LIKE 'LIVE_TRADE_SELL_%'
                   OR ((trade_dir IS NULL OR trade_dir = '') AND regime_id LIKE 'LIVE_TRADE_%')
                """
            )
            legacy_rows = cursor.fetchall()
            if not legacy_rows:
                return

            cursor.execute(
                "SELECT timestamp, symbol, action, pnl FROM trade_logs WHERE action = 'SELL' ORDER BY id DESC LIMIT 200"
            )
            sell_trades = cursor.fetchall()

            for ep_id, ep_ts, rid, out_res, lesson, cur_dir in legacy_rows:
                rid_u = str(rid or "").upper()
                ts_prefix = str(ep_ts or "")[:16]
                matched_sym = ""
                inferred_dir = str(cur_dir or "").upper()

                if "LIVE_TRADE_CALL" in rid_u:
                    inferred_dir = "CALL"
                elif "LIVE_TRADE_PUT" in rid_u:
                    inferred_dir = "PUT"

                if not inferred_dir or not matched_sym:
                    for t_ts, t_sym, _t_act, t_pnl in sell_trades:
                        t_sym_u = str(t_sym or "").upper()
                        if ts_prefix and str(t_ts or "")[:16] == ts_prefix:
                            matched_sym = t_sym_u
                            if t_sym_u.endswith("CE"):
                                inferred_dir = "CALL"
                            elif t_sym_u.endswith("PE"):
                                inferred_dir = "PUT"
                            break

                if inferred_dir in ("CALL", "PUT"):
                    new_rid = rid
                    if rid_u.startswith("LIVE_TRADE_SELL_"):
                        suffix = str(rid)[len("LIVE_TRADE_SELL_"):]
                        new_rid = f"LIVE_TRADE_{inferred_dir}_LEGACY_{suffix}"
                    new_name = f"Live Execution Episode ({inferred_dir})"
                    lesson_str = str(lesson or "")
                    if not lesson_str.startswith(f"[{inferred_dir}]"):
                        lesson_str = f"[{inferred_dir}] {lesson_str}"
                    sym_label = f" {matched_sym}" if matched_sym else ""
                    new_dir_txt = (
                        f"On prior {inferred_dir}{sym_label} exit snapshot, {str(out_res or '').lower()} — {lesson_str}"
                    )
                    cursor.execute(
                        """
                        UPDATE historical_episodes
                        SET regime_id = ?, name = ?, lesson_learned = ?, quant_directive = ?,
                            trade_dir = ?, symbol = COALESCE(NULLIF(symbol, ''), ?),
                            sample_count = COALESCE(sample_count, 1),
                            is_entry_vector = COALESCE(is_entry_vector, 0)
                        WHERE id = ?
                        """,
                        (new_rid, new_name, lesson_str, new_dir_txt, inferred_dir, matched_sym, ep_id),
                    )
        except Exception as e:
            logger.debug(f"Legacy episode backfill skipped: {e}")

    def _get_canonical_archetypes(self) -> List[Dict[str, Any]]:
        """
        Defines 12-D normalized archetype vectors representing quintessential NSE auction states.
        Dimensions:
        [0]  Spot vs VWAP (% diff / ATR)    [-1.0 to +1.0]
        [1]  CVD Momentum / Slope           [-1.0 to +1.0]
        [2]  PCR Normalization              [-1.0 (oversold <0.7) to +1.0 (overbought >1.4)]
        [3]  GEX Sticky Factor              [-1.0 (negative/turbulent) to +1.0 (positive/pinning)]
        [4]  Call Delta OI (Writing vs Unw) [-1.0 (massive unwinding) to +1.0 (aggressive writing)]
        [5]  Put Delta OI (Writing vs Unw)  [-1.0 (massive unwinding) to +1.0 (aggressive writing)]
        [6]  Heavyweight Alignment          [-1.0 (all selling) to +1.0 (all buying)]
        [7]  Market Breadth (AD Ratio)      [-1.0 (ad <0.5) to +1.0 (ad >2.0)]
        [8]  Time Phase of Day              [0.0 (open 9:15-10:00), 0.5 (midday 10:00-13:30), 1.0 (close 13:30-15:30)]
        [9]  FII Cumulative Trajectory      [-1.0 (heavy net short) to +1.0 (heavy net long)]
        [10] Futures Basis Premium/Discount [-1.0 (deep discount) to +1.0 (high premium)]
        [11] India VIX / Volatility State   [-1.0 (vix collapsing) to +1.0 (vix spiking)]
        """
        return [
            {
                "regime_id": "EXPIRY_DAY_GAMMA_PIN",
                "name": "Weekly Expiry Strike Gamma Magnet",
                "market_phase": "MIDDAY_EXPIRY_1130_1330",
                "vector": [0.05, 0.0, 0.05, 0.90, 0.85, 0.80, 0.0, 0.1, 0.5, -0.2, 0.0, -0.6],
                "outcome_result": "Sideways straddle oscillation between ±25 strike points. 89% false breakout rate.",
                "win_rate_pct": 14.5,
                "lesson_learned": "Option writers control the pin near Max Pain. Buying naked calls or puts bleeds theta exponentially.",
                "quant_directive": "OBSERVE. Enforce absolute trading embargo unless delta-neutral writing or price escapes gamma wall by >0.4%."
            },
            {
                "regime_id": "OPENING_DRIVE_CONTINUATION",
                "name": "High-Conviction Morning Expansion Drive",
                "market_phase": "OPENING_ORB_0915_1000",
                "vector": [0.80, 0.85, 0.40, -0.30, -0.80, 0.75, 0.85, 0.80, 0.0, 0.60, 0.50, 0.35],
                "outcome_result": "Sustained directional impulse above Previous Day High. 83% continuation over 20-45 minutes.",
                "win_rate_pct": 83.2,
                "lesson_learned": "When Reliance and HDFCBANK lead with CVD expanding > 50,000 lots and Call writers unwind, momentum is authentic.",
                "quant_directive": "ENTER_CALL on shallow pullbacks to 1-min VWAP. Set stop-loss strictly below the opening 5-min consolidation."
            },
            {
                "regime_id": "FII_DISTRIBUTION_TRAP",
                "name": "False Breakout Bull Trap (Smart Money Absorption)",
                "market_phase": "MIDDAY_FAKE_1030_1200",
                "vector": [0.65, -0.60, 0.60, 0.30, 0.90, -0.20, -0.50, -0.20, 0.4, -0.85, 0.40, -0.20],
                "outcome_result": "Price makes marginal new high without aggressive buying. FIIs absorb liquidity and trigger sharp -80 pt flush.",
                "win_rate_pct": 18.0,
                "lesson_learned": "Divergence between new high price and negative CVD reveals institutional selling into retail breakout orders.",
                "quant_directive": "STRICT OBSERVE. Do NOT chase the breakout. Prepare for swift mean-reversion breakdown to VWAP."
            },
            {
                "regime_id": "BEARISH_ORDERFLOW_CASCADE",
                "name": "Institutional Liquidation & Trend Breakdown",
                "market_phase": "FULL_SESSION_TREND_DOWN",
                "vector": [-0.85, -0.90, -0.75, -0.60, 0.80, -0.85, -0.85, -0.85, 0.6, -0.90, -0.70, 0.80],
                "outcome_result": "Aggressive institutional sell program. Spot breaks PDL and tests 3-day swing low. 84% follow-through.",
                "win_rate_pct": 84.1,
                "lesson_learned": "Put writers capitulating while Call writers aggressively pile into ATM strikes creates a cascading delta vacuum.",
                "quant_directive": "ENTER_PUT or hold trailing short. Do not attempt counter-trend bottom fishing while VIX is expanding."
            },
            {
                "regime_id": "LUNCHTIME_SIDELINES_CHOP",
                "name": "Midday European Open Consolidation",
                "market_phase": "MIDDAY_CHOP_1145_1315",
                "vector": [0.0, -0.1, 0.0, 0.50, 0.20, 0.20, 0.1, 0.0, 0.5, 0.0, 0.05, -0.40],
                "outcome_result": "Low volume decay session. Whipsaws trigger stop-losses repeatedly. 76% loss rate for scalp entries.",
                "win_rate_pct": 21.0,
                "lesson_learned": "Volume deltas shrink to < 35% of morning pace. Institutional desks are inactive pending European market opening.",
                "quant_directive": "MANDATORY OBSERVE. Patience Protocol active. Protect morning profits."
            },
            {
                "regime_id": "AFTERNOON_EXPIRY_SHORT_SQUEEZE",
                "name": "14:00 Expiry Panic Short Covering Squeeze",
                "market_phase": "CLOSING_EXPIRY_1400_1515",
                "vector": [0.70, 0.90, 0.80, -0.70, -0.95, 0.30, 0.70, 0.65, 0.85, 0.30, 0.80, 0.45],
                "outcome_result": "Violent short covering as intraday call writers scramble to buy back deep ITM/ATM strikes. 81% win rate.",
                "win_rate_pct": 81.5,
                "lesson_learned": "Intraday margin auto-squareoff at 14:45 triggers explosive rapid delta acceleration in weekly options.",
                "quant_directive": "ENTER_CALL momentum trigger. Rapidly scale out into the surge; trail stop tightly as squeeze exhausts quickly."
            }
        ]

    def _seed_canonical_episodes(self, cursor: sqlite3.Cursor, conn: sqlite3.Connection):
        """Seeds the canonical regimes into SQLite if empty."""
        now_iso = datetime.datetime.now(self.tz).isoformat()
        for arch in self._get_canonical_archetypes():
            cursor.execute('''
                INSERT INTO historical_episodes 
                (timestamp, regime_id, name, market_phase, feature_vector, outcome_result, win_rate_pct, lesson_learned, quant_directive)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                now_iso,
                arch["regime_id"],
                arch["name"],
                arch["market_phase"],
                json.dumps(arch["vector"]),
                arch["outcome_result"],
                arch["win_rate_pct"],
                arch["lesson_learned"],
                arch["quant_directive"]
            ))
        conn.commit()
        logger.info("Seeded canonical Indian market episodic memory archetypes into SQLite.")

    def extract_microstructure_vector(self, state_dict: Dict[str, Any]) -> np.ndarray:
        """
        Converts the live 32-factor market state into a normalized 12-dimensional vector.
        Values are bounded between -1.0 and +1.0.
        """
        try:
            indices = state_dict.get("indices", {})
            nifty = indices.get("NIFTY50", {})
            vix = indices.get("INDIAVIX", {})
            orderflow = state_dict.get("orderflow", {})
            options = state_dict.get("options_data", {})
            heavyweights = state_dict.get("heavyweights", {})
            multi_day = state_dict.get("multi_day_memory", {}).get("anchors", {})
            exp_ctx = state_dict.get("expiry_context", {}) or {}

            # 1. Spot vs VWAP (prefer Spot-Equivalent VWAP when provided by StateBuilder)
            spot = float(nifty.get("ltp") or 0.0)
            vwap = float(nifty.get("spot_eq_vwap") or nifty.get("vwap") or spot)
            diff_vwap = (spot - vwap) / (spot * 0.005) if spot > 0 else 0.0  # ~0.5% normalized ATR
            dim_0 = float(np.clip(diff_vwap, -1.0, 1.0))

            # 2. CVD Momentum (scaled for live NIFTY futures volume orderflow)
            cvd = float(orderflow.get("NIFTY_CVD") or 0.0)
            dim_1 = float(np.clip(cvd / 500000.0, -1.0, 1.0))

            # 3. PCR Normalization (0.7 -> -1.0, 1.0 -> 0.0, 1.4 -> +1.0)
            pcr_raw = orderflow.get("NIFTY_PCR")
            pcr = float(pcr_raw) if pcr_raw not in (None, 0) else 1.0
            pcr_norm = (pcr - 1.0) / 0.4
            dim_2 = float(np.clip(pcr_norm, -1.0, 1.0))

            # 4. GEX Sticky / Pin Breakout factor (GEX is in INR billions; decay stickiness ONLY when spot escapes MaxPain)
            gex = float(options.get("NIFTY_GEX") or 0.0)
            maxpain = float(options.get("NIFTY_MAXPAIN") or 0.0)
            gex_bil = gex / 1e9 if abs(gex) > 1e6 else gex
            base_sticky = float(np.clip(gex_bil / 250.0, -1.0, 1.0))
            pin_break_pct = abs(spot - maxpain) / spot * 100.0 if (spot > 0 and maxpain > 0) else 0.0
            day_chg_pct = float(nifty.get("day_change_pct") or 0.0)
            dte_opt = exp_ctx.get("dte_nifty")
            is_exp_day = bool(dte_opt is not None and float(dte_opt) < 0.6)
            if pin_break_pct >= 0.30 and base_sticky > 0:
                dim_3 = float(np.clip(base_sticky - (pin_break_pct * 2.2), -1.0, 1.0))
            elif is_exp_day and gex_bil >= 50.0 and pin_break_pct < 0.25:
                dim_3 = float(np.clip(max(base_sticky, 0.85), -1.0, 1.0))
            else:
                dim_3 = base_sticky

            # 5 & 6. Call / Put Delta OI change (NSE OI changes routinely reach millions across 40 strikes)
            chain = options.get("chain", {}).get("NIFTY", {})
            call_delta_oi_sum = 0
            put_delta_oi_sum = 0
            for k, opt in chain.items():
                doi = opt.get("delta_oi") or 0
                if k.endswith("CE"):
                    call_delta_oi_sum += doi
                elif k.endswith("PE"):
                    put_delta_oi_sum += doi
            dim_4 = float(np.clip(call_delta_oi_sum / 2000000.0, -1.0, 1.0))
            dim_5 = float(np.clip(put_delta_oi_sum / 2000000.0, -1.0, 1.0))

            # 7. Heavyweight alignment (combine real price day_change_pct 70% + order book imbalance 30%)
            up_hw = 0.0
            down_hw = 0.0
            for _sym, h_data in heavyweights.items():
                chg = float(h_data.get("day_change_pct") or 0.0)
                imb = float(h_data.get("imbalance") or 1.0)
                if chg >= 0.35:
                    up_hw += 1.0
                elif chg <= -0.35:
                    down_hw += 1.0
                elif imb > 1.25:
                    up_hw += 0.3
                elif imb < 0.80:
                    down_hw += 0.3
            total_hw = max(1, len(heavyweights))
            dim_6 = float(np.clip((up_hw - down_hw) / (total_hw * 0.45), -1.0, 1.0))

            # 8. AD ratio breadth (A/D 0.25 -> -0.75, 1.0 -> 0.0, 2.0 -> +1.0)
            ad_raw = orderflow.get("AD_RATIO")
            ad = float(ad_raw) if ad_raw not in (None, 0) else 1.0
            dim_7 = float(np.clip((ad - 1.0) / 1.0, -1.0, 1.0))

            # 9. Time phase of day (09:15=0.0, 12:00=0.5, 15:40=1.0 per NSE F&O schedule)
            ist_str = state_dict.get("ist_datetime")
            if ist_str:
                try:
                    now = datetime.datetime.fromisoformat(str(ist_str))
                    if now.tzinfo is None:
                        now = self.tz.localize(now)
                    else:
                        now = now.astimezone(self.tz)
                except Exception:
                    now = datetime.datetime.now(self.tz)
            else:
                now = datetime.datetime.now(self.tz)
            total_mins = (now.hour * 60 + now.minute) - (9 * 60 + 15)
            session_len = 385.0  # 6 hours 25 mins (09:15-15:40 IST)
            dim_8 = float(np.clip(total_mins / session_len, 0.0, 1.0))

            # 10. Intraday / FII directional impulse (blends multi-day FII futures positioning & spot trend)
            fii_raw = multi_day.get("fii_index_futures_long_pct")
            fii_pct = float(fii_raw) if fii_raw is not None else 50.0
            fii_component = (fii_pct - 50.0) / 25.0
            trend_component = day_chg_pct / 0.8
            dim_9 = float(np.clip((0.35 * fii_component) + (0.65 * trend_component), -1.0, 1.0))

            # 11. Futures Basis Spread (adjust out DTE-scaled risk-free cost-of-carry so rollover carry isn't misread)
            prem = float(nifty.get("futures_premium") or 0.0)
            fut_dte = exp_ctx.get("dte_nifty_fut")
            if fut_dte is not None and spot > 0:
                fair_carry = spot * 0.0675 * (min(max(float(fut_dte), 0.5), 38.0) / 365.0)
            else:
                fair_carry = (spot * 0.0040) if (spot > 0 and prem > 25.0) else 0.0
            dim_10 = float(np.clip((prem - fair_carry) / 50.0, -1.0, 1.0))

            # 12. India VIX / Volatility expansion state
            vix_val = float(vix.get("ltp") or 15.0)
            vix_pct = float(vix.get("pct_change") or 0.0)
            dim_11 = float(np.clip(((vix_val - 15.0) / 4.0) + (vix_pct / 8.0), -1.0, 1.0))

            return np.array([
                dim_0, dim_1, dim_2, dim_3, dim_4, dim_5,
                dim_6, dim_7, dim_8, dim_9, dim_10, dim_11
            ], dtype=float)

        except Exception as e:
            logger.error(f"Error extracting microstructure vector: {e}")
            return np.zeros(12, dtype=float)

    @staticmethod
    def _infer_episode_dir(regime_id: str, trade_dir: str, lesson: str, target_vec: np.ndarray) -> str:
        td = str(trade_dir or "").strip().upper()
        if td in ("CALL", "PUT"):
            return td
        rid_u = str(regime_id or "").upper()
        les_u = str(lesson or "").upper()
        if "LIVE_TRADE_CALL" in rid_u or "[CALL]" in les_u or "CE" in les_u or "CALL" in les_u:
            return "CALL"
        if "LIVE_TRADE_PUT" in rid_u or "[PUT]" in les_u or "PE" in les_u or "PUT" in les_u:
            return "PUT"
        if rid_u.startswith("LIVE_TRADE_"):
            if float(target_vec[0]) > 0.2 or float(target_vec[1]) > 0.2:
                return "CALL"
            if float(target_vec[0]) < -0.2 or float(target_vec[1]) < -0.2:
                return "PUT"
        return ""

    @staticmethod
    def _bayesian_win_rate(wins: float, total: int, prior_wins: float = 2.0, prior_n: float = 4.0) -> float:
        """Beta-binomial smoothed win rate preventing N=1 0%/100% overconfidence or panic bias."""
        return round(((wins + prior_wins) / (max(0, total) + prior_n)) * 100.0, 1)

    @staticmethod
    def _infer_cluster_key(row: sqlite3.Row) -> str:
        """Returns normalized cluster key for exact cluster or `{SETUP}|{DIR}` legacy fallback."""
        rc = str(row["regime_cluster"] or "").strip().upper() if "regime_cluster" in row.keys() else ""
        if rc:
            return rc
        setup = str(row["setup_tag"] or row["market_phase"] or "UNKNOWN").strip().upper()
        td = str(row["trade_dir"] or "").strip().upper()
        if not td:
            sym = str(row["symbol"] or "").upper() if "symbol" in row.keys() else ""
            td = "CALL" if sym.endswith("CE") else ("PUT" if sym.endswith("PE") else "NEUTRAL")
        return f"{setup}|{td}"

    def compute_cluster_bandit_stats(
        self,
        min_display_n: int = 5,
        bandit_min_n: int = 8,
    ) -> Dict[str, Any]:
        """
        Aggregates closed live/paper trade episodes into statistical Regime x Playbook clusters,
        computes Bayesian win rate, Profit Factor, and strictly bounded Contextual Bandit confidence
        modifiers ([-4, +3] only when N >= bandit_min_n), and compiles quarantined distilled mistakes.
        """
        empty = {
            "by_cluster": {},
            "significant_clusters": [],
            "distilled_mistakes": [],
            "missed_opportunities_7d": {"count": 0, "top_reasons": {}},
            "autopsy_summary": {"total_live": 0, "audited": 0, "process_mistakes": 0, "valid_flips": 0, "timing_leaks": 0},
        }
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                conn.row_factory = sqlite3.Row
                cur = conn.cursor()
                cur.execute(
                    """
                    SELECT id, timestamp, regime_id, market_phase, win_rate_pct, lesson_learned,
                           trade_dir, setup_tag, symbol, regime_cluster, mistake_category,
                           root_cause_tag, mfe_pts, mae_pts, pnl_inr, autopsy_done, policy_epoch
                    FROM historical_episodes
                    WHERE regime_id LIKE 'LIVE_TRADE_%'
                    ORDER BY id DESC LIMIT 250
                    """
                )
                rows = cur.fetchall()

                missed_rows = []
                try:
                    cur.execute(
                        """
                        SELECT trade_date, time_hhmm, direction, move_pts, block_reason, lesson_note
                        FROM missed_opportunities
                        ORDER BY id DESC LIMIT 40
                        """
                    )
                    missed_rows = cur.fetchall()
                except sqlite3.OperationalError:
                    pass
            finally:
                conn.close()

            agg: Dict[str, Dict[str, Any]] = {}
            mistake_buckets: Dict[tuple[str, str, str], Dict[str, Any]] = {}
            autopsy_cnt = {"total_live": 0, "audited": 0, "process_mistakes": 0, "valid_flips": 0, "timing_leaks": 0}

            for r in rows:
                autopsy_cnt["total_live"] += 1
                mcat = str(r["mistake_category"] or "").upper()
                rtag = str(r["root_cause_tag"] or "").upper()
                if int(r["autopsy_done"] or 0) == 1:
                    autopsy_cnt["audited"] += 1
                if mcat == "PROCESS_MISTAKE":
                    autopsy_cnt["process_mistakes"] += 1
                elif mcat == "GOOD_ENTRY_MARKET_FLIP":
                    autopsy_cnt["valid_flips"] += 1
                elif mcat == "EXIT_TIMING_LEAK":
                    autopsy_cnt["timing_leaks"] += 1

                pnl_v = float(r["pnl_inr"] or 0.0)
                wr_raw = float(r["win_rate_pct"] if r["win_rate_pct"] is not None else (100.0 if pnl_v > 0 else 0.0))
                if pnl_v == 0.0:
                    m_pnl = re.search(r"([+\-]?[0-9]+(?:\.[0-9]+)?)", str(r["lesson_learned"] or ""))
                    # Use outcome unit when rupee PnL isn't stored in legacy rows
                    pnl_unit = 1000.0 if wr_raw >= 50.0 else -1000.0
                else:
                    pnl_unit = pnl_v

                is_win = (pnl_v > 0.0) if pnl_v != 0.0 else (wr_raw >= 50.0)
                is_on_policy = str(r["policy_epoch"] or "LEGACY") == CURRENT_POLICY_EPOCH

                # Accumulate both exact 4-part cluster key and setup|dir rollup so legacy rows enrich rollup too
                keys = [self._infer_cluster_key(r)]
                setup = str(r["setup_tag"] or r["market_phase"] or "UNKNOWN").strip().upper()
                tdir = str(r["trade_dir"] or "").strip().upper()
                if tdir in ("CALL", "PUT") and f"{setup}|{tdir}" not in keys:
                    keys.append(f"{setup}|{tdir}")

                for ck in keys:
                    b = agg.setdefault(ck, {
                        "cluster": ck, "n": 0, "wins": 0, "gross_win": 0.0, "gross_loss": 0.0,
                        "net_pnl": 0.0, "mfe_sum": 0.0, "mae_sum": 0.0, "mfe_n": 0,
                        "process_mistakes": 0, "timing_leaks": 0, "valid_flips": 0,
                        "op_n": 0, "op_wins": 0, "op_gw": 0.0, "op_gl": 0.0,
                    })
                    b["n"] += 1
                    if is_win:
                        b["wins"] += 1
                        b["gross_win"] += max(0.0, pnl_unit)
                    else:
                        b["gross_loss"] += abs(min(0.0, pnl_unit))
                    if is_on_policy:
                        b["op_n"] += 1
                        if is_win:
                            b["op_wins"] += 1
                            b["op_gw"] += max(0.0, pnl_unit)
                        else:
                            b["op_gl"] += abs(min(0.0, pnl_unit))
                    b["net_pnl"] += pnl_v
                    mfe_v = float(r["mfe_pts"] or 0.0)
                    mae_v = float(r["mae_pts"] or 0.0)
                    if mfe_v > 0 or mae_v > 0:
                        b["mfe_sum"] += mfe_v
                        b["mae_sum"] += mae_v
                        b["mfe_n"] += 1
                    if mcat == "PROCESS_MISTAKE":
                        b["process_mistakes"] += 1
                    elif mcat == "EXIT_TIMING_LEAK":
                        b["timing_leaks"] += 1
                    elif mcat == "GOOD_ENTRY_MARKET_FLIP":
                        b["valid_flips"] += 1

                # Distill actionable mistakes (QUARANTINE GOOD_ENTRY_MARKET_FLIP!)
                if mcat in ("PROCESS_MISTAKE", "EXIT_TIMING_LEAK") and rtag:
                    mk = (rtag, tdir or "REGIME", setup)
                    mb = mistake_buckets.setdefault(mk, {
                        "root_cause_tag": rtag,
                        "mistake_category": mcat,
                        "trade_dir": tdir or "REGIME",
                        "setup_tag": setup,
                        "count": 0,
                        "sample_lesson": str(r["lesson_learned"] or ""),
                    })
                    mb["count"] += 1

            by_cluster: Dict[str, Dict[str, Any]] = {}
            significant: List[Dict[str, Any]] = []
            for ck, b in agg.items():
                n = b["n"]
                op_n = b["op_n"]
                b_wr = self._bayesian_win_rate(b["wins"], n)
                pf = round(b["gross_win"] / b["gross_loss"], 2) if b["gross_loss"] > 0 else (3.0 if b["gross_win"] > 0 else 1.0)
                op_bwr = self._bayesian_win_rate(b["op_wins"], op_n) if op_n > 0 else b_wr
                op_pf = round(b["op_gw"] / b["op_gl"], 2) if b["op_gl"] > 0 else (3.0 if b["op_gw"] > 0 else 1.0)
                adj = 0
                status = "WARMUP"
                # Bandit confidence nudges activate ONLY from on-policy trades so legacy pre-fix bugs never sabotage updated rules
                if op_n >= bandit_min_n:
                    if op_pf < 0.65 and op_bwr < 42.0:
                        adj = -4
                        status = "BANDIT_CAUTION"
                    elif op_pf < 0.85 and op_bwr < 48.0:
                        adj = -2
                        status = "BANDIT_MILD_CAUTION"
                    elif op_n >= 12 and op_pf >= 1.80 and op_bwr >= 60.0:
                        adj = +3
                        status = "BANDIT_STRONG_BOOST"
                    elif op_pf >= 1.45 and op_bwr >= 57.0:
                        adj = +2
                        status = "BANDIT_BOOST"
                    else:
                        status = "NEUTRAL_VALIDATED"

                entry_doc = {
                    "cluster": ck,
                    "n": n,
                    "on_policy_n": op_n,
                    "wins": b["wins"],
                    "raw_wr": round((b["wins"] / n) * 100.0, 1),
                    "bayes_wr": b_wr,
                    "pf": pf,
                    "net_pnl": round(b["net_pnl"], 2),
                    "avg_mfe": round(b["mfe_sum"] / b["mfe_n"], 1) if b["mfe_n"] else None,
                    "avg_mae": round(b["mae_sum"] / b["mfe_n"], 1) if b["mfe_n"] else None,
                    "process_mistakes": b["process_mistakes"],
                    "timing_leaks": b["timing_leaks"],
                    "valid_flips": b["valid_flips"],
                    "bandit_adj": adj,
                    "status": status,
                }
                by_cluster[ck] = entry_doc
                if n >= min_display_n:
                    significant.append(entry_doc)

            significant.sort(key=lambda x: (x["n"], abs(x["bandit_adj"])), reverse=True)
            distilled = sorted(mistake_buckets.values(), key=lambda x: x["count"], reverse=True)[:4]

            m_reasons: Dict[str, int] = {}
            for mr in missed_rows:
                br = str(mr["block_reason"] or "UNKNOWN")
                m_reasons[br] = m_reasons.get(br, 0) + 1

            return {
                "by_cluster": by_cluster,
                "significant_clusters": significant[:5],
                "distilled_mistakes": distilled,
                "missed_opportunities_7d": {"count": len(missed_rows), "top_reasons": m_reasons},
                "autopsy_summary": autopsy_cnt,
            }
        except Exception as e:
            logger.debug(f"Cluster bandit aggregation skipped: {e}")
            return empty

    @staticmethod
    def adjust_from_bandit_map(
        state_dict: Optional[Dict[str, Any]],
        setup_tag: str,
        direction_or_action: str,
        bandit_map: Optional[Dict[str, Any]],
    ) -> tuple[int, Optional[str]]:
        """
        Pure in-memory bounded empirical confidence adjustment ([-4, +3]) from precomputed cluster stats.
        Strictly returns (0, None) when sample count < 8 or no map is supplied (zero DB side effects).
        """
        if not isinstance(bandit_map, dict) or not bandit_map:
            return 0, None
        full_key = QuantEpisodicMemoryRAG.compute_regime_cluster(
            state_dict, setup_tag=setup_tag, trade_dir=direction_or_action
        )
        pb = str(setup_tag or "").strip().upper()
        act_u = str(direction_or_action or "").upper()
        side = "CALL" if ("CALL" in act_u or act_u.endswith("CE")) else ("PUT" if ("PUT" in act_u or act_u.endswith("PE")) else "")
        doc = bandit_map.get(full_key)
        if not doc or int(doc.get("n", 0)) < 8:
            doc = bandit_map.get(f"{pb}|{side}") if side else None
        if not doc or int(doc.get("n", 0)) < 8:
            return 0, None
        adj = int(doc.get("bandit_adj") or 0)
        if adj == 0:
            return 0, None
        tag = f"BANDIT({doc['cluster']}:N={doc['n']},PF={doc['pf']},WR={doc['bayes_wr']}%:{adj:+d})"
        return adj, tag

    def get_bandit_confidence_adjustment(
        self,
        state_dict: Optional[Dict[str, Any]],
        setup_tag: str,
        direction_or_action: str,
        bandit_map: Optional[Dict[str, Any]] = None,
    ) -> tuple[int, Optional[str]]:
        """Queries SQLite (unless `bandit_map` is provided) and returns bounded N>=8 adjustment."""
        bmap = bandit_map if isinstance(bandit_map, dict) else self.compute_cluster_bandit_stats().get("by_cluster", {})
        return self.adjust_from_bandit_map(state_dict, setup_tag, direction_or_action, bmap)

    def search_similar_regimes(self, state_dict: Dict[str, Any], top_k: int = 2, include_bandit_map: bool = False) -> Dict[str, Any]:
        """
        Executes sub-millisecond cosine similarity search across canonical archetypes
        and past recorded episodes with statistical sample-size weighting, entry-vector
        provenance checks, direction isolation, and anti-anecdote calibration.
        """
        try:
            live_vector = self.extract_microstructure_vector(state_dict)
            live_norm = np.linalg.norm(live_vector)

            if live_norm == 0:
                live_norm = 1.0  # Prevent division by zero

            episodes_to_compare = []

            # Pull canonical archetypes
            for arch in self.canonical_archetypes:
                episodes_to_compare.append({
                    "regime_id": arch["regime_id"],
                    "name": arch["name"],
                    "market_phase": arch["market_phase"],
                    "vector": np.array(arch["vector"], dtype=float),
                    "outcome_result": arch["outcome_result"],
                    "win_rate_pct": arch["win_rate_pct"],
                    "lesson_learned": arch["lesson_learned"],
                    "quant_directive": arch["quant_directive"],
                    "is_canonical": True,
                    "trade_dir": "",
                    "sample_count": 20,
                    "is_entry_vector": 1,
                })

            # Aggregate cluster stats for live episodes (CALL vs PUT) to prevent N=1 recency bias
            cluster_stats: Dict[str, Dict[str, Any]] = {
                "CALL": {"n": 0, "wins": 0, "bayesian_wr": 50.0},
                "PUT": {"n": 0, "wins": 0, "bayesian_wr": 50.0},
            }

            try:
                conn = sqlite3.connect(DB_PATH, timeout=5.0)
                try:
                    conn.execute('PRAGMA busy_timeout=5000')
                    conn.row_factory = sqlite3.Row
                    cursor = conn.cursor()
                    cursor.execute('''
                        SELECT regime_id, name, market_phase, feature_vector, outcome_result,
                               win_rate_pct, lesson_learned, quant_directive,
                               trade_dir, setup_tag, symbol, sample_count, is_entry_vector,
                               regime_cluster, mistake_category, root_cause_tag
                        FROM historical_episodes
                        ORDER BY id DESC LIMIT 100
                    ''')
                    rows = cursor.fetchall()
                finally:
                    conn.close()

                for r in rows:
                    if not r["feature_vector"]:
                        continue
                    vec = np.array(json.loads(r["feature_vector"]), dtype=float)
                    if len(vec) != 12:
                        continue
                    rid = r["regime_id"]
                    is_canon = not str(rid or "").upper().startswith("LIVE_TRADE_")
                    if is_canon:
                        continue
                    ep_dir = self._infer_episode_dir(rid, r["trade_dir"] or "", r["lesson_learned"] or "", vec)
                    wr = float(r["win_rate_pct"]) if r["win_rate_pct"] is not None else 50.0
                    if ep_dir in cluster_stats:
                        cluster_stats[ep_dir]["n"] += 1
                        if wr >= 50.0:
                            cluster_stats[ep_dir]["wins"] += 1

                    episodes_to_compare.append({
                        "regime_id": rid,
                        "name": r["name"],
                        "market_phase": r["market_phase"],
                        "vector": vec,
                        "outcome_result": r["outcome_result"],
                        "win_rate_pct": wr,
                        "lesson_learned": r["lesson_learned"],
                        "quant_directive": r["quant_directive"],
                        "is_canonical": False,
                        "trade_dir": ep_dir,
                        "symbol": r["symbol"] or "",
                        "sample_count": int(r["sample_count"] or 1),
                        "is_entry_vector": int(r["is_entry_vector"] or 0),
                        "mistake_category": str(r["mistake_category"] or "").upper(),
                        "root_cause_tag": str(r["root_cause_tag"] or "").upper(),
                    })

                for side_k, st_d in cluster_stats.items():
                    if st_d["n"] > 0:
                        st_d["bayesian_wr"] = self._bayesian_win_rate(st_d["wins"], st_d["n"])
                        st_d["raw_wr"] = round((st_d["wins"] / st_d["n"]) * 100.0, 1)
            except Exception as e:
                logger.error(f"Failed to query custom SQLite episodes: {e}")

            # Shared context for phase, trend, and expiry gating
            scored_episodes = []
            seen_regimes = set()
            nifty_st = state_dict.get("indices", {}).get("NIFTY50") or {}
            st_meta = nifty_st.get("short_term") or {}
            st_regime = str(st_meta.get("short_term_regime") or "")
            st_is_bull = "BULLISH" in st_regime
            st_is_bear = "BEARISH" in st_regime

            nifty_spot = float(nifty_st.get("ltp") or 0.0)
            nifty_chg_pct = abs(float(nifty_st.get("day_change_pct") or 0.0))
            ad_val = float((state_dict.get("orderflow") or {}).get("AD_RATIO") or 1.0)
            opt_block = state_dict.get("options_data") or {}
            gex_val = float(opt_block.get("NIFTY_GEX") or 0.0)
            gex_bil = gex_val / 1e9 if abs(gex_val) > 1e6 else gex_val
            maxpain = float(opt_block.get("NIFTY_MAXPAIN") or 0.0)
            pin_break_pct = (abs(nifty_spot - maxpain) / nifty_spot * 100.0) if (nifty_spot > 0 and maxpain > 0) else 0.0
            dte_opt = (state_dict.get("expiry_context") or {}).get("dte_nifty")
            m_time_str = str((state_dict.get("session_context") or {}).get("market_time") or state_dict.get("market_time") or "").strip()
            now_hm = datetime.datetime.now(self.tz).hour * 60 + datetime.datetime.now(self.tz).minute
            if ":" in m_time_str:
                try:
                    t_parts = m_time_str.split(":")
                    now_hm = int(t_parts[0]) * 60 + int(t_parts[1])
                except (TypeError, ValueError):
                    pass
            is_strong_trend = nifty_chg_pct >= 0.60 and (ad_val <= 0.55 or ad_val >= 1.8)
            mom5_abs = abs(float(st_meta.get("momentum_5m_pts") or 0.0))
            mom15_abs = abs(float(st_meta.get("momentum_15m_pts") or 0.0))
            adx_rag = float(st_meta.get("adx14_5m") or 0.0)
            live_trend_thrust = (mom5_abs >= 20.0 or mom15_abs >= 35.0) and adx_rag >= 22.0

            for ep in episodes_to_compare:
                regime_id = ep["regime_id"]
                if regime_id in seen_regimes:
                    continue
                seen_regimes.add(regime_id)

                target_vec = ep["vector"]
                target_norm = np.linalg.norm(target_vec)
                if target_norm == 0:
                    target_norm = 1.0

                cosine_sim = float(np.dot(live_vector, target_vec) / (live_norm * target_norm))
                match_pct = round(((cosine_sim + 1.0) / 2.0) * 100, 1)

                is_canon = bool(ep.get("is_canonical"))
                ep_dir = str(ep.get("trade_dir") or "")
                is_entry_vec = bool(ep.get("is_entry_vector", 1 if is_canon else 0))

                # Phase & expiry sanity filter:
                # 1. Suppress LUNCHTIME chop outside lunchtime (11:30-13:45 IST), during strong trends, or active short-gamma impulse.
                # 2. Suppress EXPIRY_DAY_GAMMA_PIN ONLY when non-expiry (DTE > 1.2), negative GEX, strong trend, or MaxPain escaped (>0.45%)
                #    — NEVER suppress it after 13:45 on an active 0-DTE Long-Gamma expiry pin!
                # 3. Suppress AFTERNOON_EXPIRY_SHORT_SQUEEZE on non-expiry (DTE > 1.2) or before 13:30 IST.
                outside_lunch = now_hm < (11 * 60 + 30) or now_hm >= (13 * 60 + 45)
                non_expiry = dte_opt is not None and float(dte_opt) > 1.2
                if regime_id == "OPENING_DRIVE_CONTINUATION" and (now_hm >= (10 * 60 + 30) or st_is_bear):
                    # Never surface 09:15-10:00 morning BUY CALL directives during midday/bearish reversals
                    match_pct = round(max(10.0, match_pct - 25.0), 1)
                elif regime_id == "LUNCHTIME_SIDELINES_CHOP" and (outside_lunch or (is_strong_trend and live_trend_thrust)):
                    match_pct = round(max(10.0, match_pct - 25.0), 1)
                elif regime_id == "EXPIRY_DAY_GAMMA_PIN":
                    escaped_pin = is_strong_trend or pin_break_pct >= 0.45 or gex_bil < 0
                    if non_expiry or escaped_pin:
                        match_pct = round(max(10.0, match_pct - 25.0), 1)
                elif regime_id == "AFTERNOON_EXPIRY_SHORT_SQUEEZE" and (non_expiry or now_hm < (13 * 60 + 30)):
                    match_pct = round(max(10.0, match_pct - 25.0), 1)
                elif not is_canon and not is_entry_vec:
                    # Legacy exit-time snapshots carry hindsight contamination; down-weight relative to entry/canonical states
                    match_pct = round(max(10.0, match_pct - 10.0), 1)

                # Isolate live loss contamination across opposing intraday reversal directions
                # AND quarantine GOOD_ENTRY_MARKET_FLIP so normal market reversals never create fake vetoes!
                ep_directive = ep["quant_directive"]
                is_loss = float(ep["win_rate_pct"]) < 50.0
                mcat_ep = str(ep.get("mistake_category") or "").upper()
                if not is_canon and mcat_ep == "GOOD_ENTRY_MARKET_FLIP":
                    match_pct = round(max(10.0, match_pct - 20.0), 1)
                    ep_directive = (
                        f"[Process-Valid Flip — NOT a mistake] Valid entry caught by normal market reversal; "
                        f"counts in WR stats only — do NOT veto aligned setups over it. ({ep_directive})"
                    )
                elif not is_canon and ep_dir == "PUT" and is_loss and st_is_bull:
                    match_pct = round(max(10.0, match_pct - 35.0), 1)
                    ep_directive = f"[Direction-Isolated] Prior loss was PUT chase only; does NOT block confirmed BULLISH reversal. ({ep_directive})"
                elif not is_canon and ep_dir == "CALL" and is_loss and st_is_bear:
                    match_pct = round(max(10.0, match_pct - 35.0), 1)
                    ep_directive = f"[Direction-Isolated] Prior loss was CALL chase only; does NOT block confirmed BEARISH rejection. ({ep_directive})"

                # Statistical calibration: blend N=1 single live outcomes using Beta prior + side cluster context
                raw_wr = float(ep["win_rate_pct"])
                if is_canon:
                    eff_samples = int(ep.get("sample_count") or 20)
                    wr_display = f"{raw_wr:.1f}% (canonical baseline)"
                else:
                    eff_samples = cluster_stats.get(ep_dir, {}).get("n", 1) if ep_dir in cluster_stats else 1
                    single_bayes = self._bayesian_win_rate(1.0 if raw_wr >= 50.0 else 0.0, 1)
                    if ep_dir in cluster_stats and cluster_stats[ep_dir]["n"] > 1:
                        cl = cluster_stats[ep_dir]
                        wr_display = f"{cl['bayesian_wr']:.1f}% bayes ({cl['wins']}W/{cl['n']-cl['wins']}L {ep_dir}s, N={cl['n']})"
                    else:
                        wr_display = f"{single_bayes:.1f}% shrunk (1-trade {int(raw_wr)}% raw, N=1 anecdote)"

                if match_pct >= 78.0 and (is_canon or eff_samples >= 3):
                    relevance_tier = "HIGH"
                elif match_pct >= 68.0 and (is_canon or eff_samples >= 2):
                    relevance_tier = "MODERATE"
                else:
                    relevance_tier = "WEAK_ADVISORY"

                advisory_only = (relevance_tier == "WEAK_ADVISORY") or (not is_canon and eff_samples < 3)
                if advisory_only and "[Direction-Isolated]" not in ep_directive:
                    src_tag = "legacy exit snapshot" if (not is_canon and not is_entry_vec) else f"N={eff_samples} anecdote"
                    soft_dir = ep_directive.replace("MANDATORY OBSERVE.", "Advisory caution.").replace("STRICT OBSERVE.", "Advisory caution.")
                    ep_directive = f"[Advisory Only — {match_pct:.1f}% sim, {src_tag}; do NOT override live quant_intel/orderflow] {soft_dir}"

                scored_episodes.append({
                    "regime_id": regime_id,
                    "name": ep["name"],
                    "similarity_pct": match_pct,
                    "raw_cosine_sim": round(cosine_sim, 3),
                    "relevance_tier": relevance_tier,
                    "advisory_only": advisory_only,
                    "sample_count": eff_samples,
                    "trade_dir": ep_dir or "REGIME",
                    "market_phase": ep["market_phase"],
                    "empirical_win_rate": wr_display,
                    "historical_outcome": ep["outcome_result"],
                    "lesson_learned": ep["lesson_learned"],
                    "quant_directive": ep_directive,
                })

            # Sort statistically reliable regimes (canonical / N>=3) ahead of N=1/2 advisory anecdotes
            # whenever a reliable regime matches cleanly (>=65%), preventing single-trade recency bias
            # from hijacking matched_archetype!
            scored_episodes.sort(
                key=lambda x: (
                    1 if (not x["advisory_only"] and x["similarity_pct"] >= 65.0) else 0,
                    x["similarity_pct"],
                ),
                reverse=True,
            )
            top_matches = scored_episodes[:top_k]

            best_match = top_matches[0] if top_matches else {}
            bandit_stats = self.compute_cluster_bandit_stats()

            return {
                "matched_archetype": best_match.get("name", "NEUTRAL_MARKET_EQUILIBRIUM"),
                "similarity_score": best_match.get("similarity_pct", 50.0),
                "relevance_tier": best_match.get("relevance_tier", "WEAK_ADVISORY"),
                "advisory_only": bool(best_match.get("advisory_only", True)),
                "sample_count": int(best_match.get("sample_count", 0)),
                "direction_cluster_stats": cluster_stats,
                "cluster_bandit_summary": bandit_stats.get("significant_clusters", []),
                "distilled_mistakes": bandit_stats.get("distilled_mistakes", []),
                "missed_opportunities_summary": bandit_stats.get("missed_opportunities_7d", {}),
                "autopsy_summary": bandit_stats.get("autopsy_summary", {}),
                "regimes": top_matches,
                "key_risk_warning": best_match.get("lesson_learned", "Maintain extreme discipline."),
                "quant_directive": best_match.get("quant_directive", "OBSERVE until high-conviction trigger occurs."),
                **({"_bandit_map": bandit_stats.get("by_cluster", {})} if include_bandit_map else {}),
            }

        except Exception as e:
            logger.error(f"Quant RAG search failed: {e}")
            return {
                "matched_archetype": "SYSTEM_WARMUP",
                "similarity_score": 50.0,
                "relevance_tier": "WEAK_ADVISORY",
                "advisory_only": True,
                "sample_count": 0,
                "regimes": [],
                "key_risk_warning": "Episodic RAG running in defensive mode.",
                "quant_directive": "OBSERVE"
            }

    def record_episode_outcome(
        self,
        state_dict: Dict[str, Any],
        action: str,
        pnl: float,
        lesson: str,
        symbol: str = "",
        entry_vector: Optional[List[float]] = None,
        setup_tag: str = "",
        hold_seconds: float = 0.0,
        entry_price: float = 0.0,
        exit_price: float = 0.0,
        mfe_pts: float = 0.0,
        mae_pts: float = 0.0,
        entry_spot: float = 0.0,
        exit_spot: float = 0.0,
        regime_cluster: str = "",
        mistake_category: str = "",
        root_cause_tag: str = "",
        autopsy_done: int = 0,
        policy_epoch: Optional[str] = None,
    ):
        """
        Records a completed trade episode into SQLite vector memory.
        Prefers the true ENTRY-time microstructure vector when available (avoiding hindsight/exit contamination)
        and tags explicit CALL vs PUT direction, regime cluster, and option MFE/MAE excursion.
        """
        try:
            # Do not contaminate future Quant RAG similarity with short (<45s) churn/confidence-panic artifacts
            les_low = str(lesson or "").lower()
            if (
                hold_seconds > 0
                and hold_seconds < 45.0
                and pnl < 0
                and ("confidence" in les_low or "cost-lock" in les_low or "churn" in les_low)
            ):
                logger.info(
                    f"Skipping poisoned <45s churn loss from Quant RAG memory (hold={hold_seconds:.1f}s, PnL=₹{pnl:+.2f})."
                )
                return

            is_entry_vec = 0
            if isinstance(entry_vector, (list, tuple)) and len(entry_vector) == 12:
                vector = np.array(entry_vector, dtype=float)
                is_entry_vec = 1
            else:
                vector = self.extract_microstructure_vector(state_dict)
                is_entry_vec = 1 if setup_tag else 0

            now_iso = datetime.datetime.now(self.tz).isoformat()
            win_pct = 100.0 if pnl > 0 else 0.0
            sym_u = str(symbol or "").upper()
            act_u = str(action or "").upper()
            trade_dir = "CALL" if ("CE" in sym_u or "CALL" in act_u) else ("PUT" if ("PE" in sym_u or "PUT" in act_u) else act_u)
            sym_tag = f" {sym_u}" if sym_u else ""
            setup_str = f" [{setup_tag}]" if setup_tag else ""
            hold_str = f" ({int(hold_seconds // 60)}m held)" if hold_seconds > 0 else ""
            cluster_key = regime_cluster or self.compute_regime_cluster(state_dict, setup_tag=setup_tag, trade_dir=trade_dir)
            mcat = mistake_category or ("WIN_CLEAN" if pnl > 0 else "")
            lesson_clean = str(lesson or "").strip()
            dir_prefix = f"[{trade_dir}]"
            lesson_tagged = lesson_clean if lesson_clean.upper().startswith(dir_prefix) else f"{dir_prefix} {lesson_clean}"
            directive = f"Prior {trade_dir}{sym_tag}{setup_str} outcome: ₹{pnl:+.1f}{hold_str}. {lesson_clean}"

            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute('PRAGMA busy_timeout=5000')
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT INTO historical_episodes 
                    (timestamp, regime_id, name, market_phase, feature_vector, outcome_result,
                     win_rate_pct, lesson_learned, quant_directive, trade_dir, setup_tag, symbol,
                     sample_count, is_entry_vector, regime_cluster, mistake_category, root_cause_tag,
                     entry_price, exit_price, mfe_pts, mae_pts, entry_spot, exit_spot, pnl_inr, autopsy_done, policy_epoch)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    now_iso,
                    f"LIVE_TRADE_{trade_dir}_{now_iso}",
                    f"Live Execution Episode ({trade_dir})",
                    setup_tag or "INTRADAY_COMPLETED",
                    json.dumps(vector.tolist()),
                    f"Realized P&L: ₹{pnl:+.2f}{hold_str}",
                    win_pct,
                    lesson_tagged,
                    directive,
                    trade_dir,
                    setup_tag,
                    sym_u,
                    1,
                    is_entry_vec,
                    cluster_key,
                    mcat,
                    str(root_cause_tag or "").upper(),
                    round(float(entry_price or 0.0), 2),
                    round(float(exit_price or 0.0), 2),
                    round(float(mfe_pts or 0.0), 2),
                    round(float(mae_pts or 0.0), 2),
                    round(float(entry_spot or 0.0), 2),
                    round(float(exit_spot or 0.0), 2),
                    round(float(pnl or 0.0), 2),
                    int(autopsy_done or 0),
                    str(policy_epoch or CURRENT_POLICY_EPOCH),
                ))
                conn.commit()
            finally:
                conn.close()
            logger.info(
                f"Recorded live {trade_dir} episode into Quant RAG vector memory "
                f"(PnL: ₹{pnl:+.2f}, cluster={cluster_key}, MFE={mfe_pts:+.1f}, entry_vec={bool(is_entry_vec)})."
            )
        except Exception as e:
            logger.error(f"Failed to record live trade episode: {e}")

    def update_episode_autopsy(
        self,
        episode_id: int,
        mistake_category: str,
        root_cause_tag: str,
        lesson_learned: str,
        mfe_pts: Optional[float] = None,
        mae_pts: Optional[float] = None,
        entry_spot: Optional[float] = None,
        exit_spot: Optional[float] = None,
        pnl_inr: Optional[float] = None,
        regime_cluster: Optional[str] = None,
    ) -> None:
        """Persists post-market root-cause classification and causal lesson on a closed trade episode."""
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                cur = conn.cursor()
                cur.execute(
                    """
                    UPDATE historical_episodes
                    SET mistake_category = ?,
                        root_cause_tag = ?,
                        lesson_learned = ?,
                        mfe_pts = COALESCE(?, mfe_pts),
                        mae_pts = COALESCE(?, mae_pts),
                        entry_spot = COALESCE(?, entry_spot),
                        exit_spot = COALESCE(?, exit_spot),
                        pnl_inr = COALESCE(?, pnl_inr),
                        regime_cluster = COALESCE(NULLIF(?, ''), regime_cluster),
                        autopsy_done = 1
                    WHERE id = ?
                    """,
                    (
                        str(mistake_category or "").upper(),
                        str(root_cause_tag or "").upper(),
                        str(lesson_learned or "")[:320],
                        mfe_pts,
                        mae_pts,
                        entry_spot,
                        exit_spot,
                        pnl_inr,
                        regime_cluster or "",
                        int(episode_id),
                    ),
                )
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.debug(f"Failed to update episode autopsy #{episode_id}: {e}")

    def record_missed_opportunity(
        self,
        trade_date: str,
        time_hhmm: str,
        direction: str,
        move_pts: float,
        spot_start: float,
        spot_end: float,
        block_reason: str,
        lesson_note: str,
    ) -> None:
        """Idempotently records a missed >=75pt directional move so EOD learning balances fear vs restraint."""
        try:
            now_iso = datetime.datetime.now(self.tz).isoformat()
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT INTO missed_opportunities
                    (timestamp, trade_date, time_hhmm, direction, move_pts, spot_start, spot_end, block_reason, lesson_note)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(trade_date, time_hhmm, direction) DO UPDATE SET
                        move_pts=excluded.move_pts,
                        spot_start=excluded.spot_start,
                        spot_end=excluded.spot_end,
                        block_reason=excluded.block_reason,
                        lesson_note=excluded.lesson_note
                    """,
                    (
                        now_iso,
                        trade_date,
                        time_hhmm,
                        str(direction or "").upper(),
                        round(float(move_pts), 2),
                        round(float(spot_start), 2),
                        round(float(spot_end), 2),
                        str(block_reason or "")[:120],
                        str(lesson_note or "")[:300],
                    ),
                )
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.debug(f"Failed to record missed opportunity: {e}")
