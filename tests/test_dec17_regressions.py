import asyncio
import datetime
import json
import time
import unittest
from unittest.mock import AsyncMock, patch

import httpx
import pytz

from core.config import settings
from core.redis_client import redis_db
from strategy_engine.brain import StrategyBrain
from strategy_engine.llm_client import LLMClient
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import StateBuilder, build_ai_trading_policy


IST = pytz.timezone("Asia/Kolkata")


def _open_ctx(hour: int = 10, minute: int = 20):
    dt = IST.localize(datetime.datetime(2026, 12, 17, hour, minute, 0))
    return {
        "is_market_open": True,
        "new_entries_allowed": True,
        "market_session": "MORNING_TREND" if hour < 12 else "AFTERNOON_SESSION",
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "trade_date": "2026-12-17",
        "minutes_since_open": (hour * 60 + minute) - (9 * 60 + 15),
        "ist_datetime": dt.isoformat(),
    }


def _base_dec17_state(*, hour: int = 10, minute: int = 49, spot: float = 25614.35, vwap: float = 25523.2, st_extra=None, qi_extra=None, of_extra=None):
    st = {
        "momentum_5m_pts": 21.1,
        "momentum_15m_pts": 34.15,
        "ema9_5m": 25568.25,
        "ema21_5m": 25560.35,
        "ema9_dist_pts": round(spot - 25568.25, 2),
        "ema21_dist_pts": round(spot - 25560.35, 2),
        "ema9_slope_pts": 6.5,
        "dist_from_ema9_atr": 1.34,
        "ema_cross_5m": "BULLISH",
        "atr_5m_pts": 24.0,
        "adx14_5m": 28.2,
        "rsi14_5m": 60.7,
        "rsi_divergence": "NONE",
        "market_structure": "HH_HL_UPTREND",
        "orb_state": "ABOVE_ORB_HIGH",
        "gap_type": "GAP_DOWN_FILLING",
        "or_width_pts": 93.0,
        "drop_from_30m_high_pts": 0.0,
        "bounce_from_30m_low_pts": 60.0,
        "drop_from_day_high_pts": 2.0,
        "bounce_from_day_low_pts": 158.45,
        "runway_to_vwap_pts": round(vwap - spot, 2),
        "late_call_chase": False,
        "late_put_chase": False,
        "consolidation_breakout": "BULLISH_CONSOL_BREAKOUT",
        "neutral_box_breakout": "BULL_BREAKOUT",
        "candle_pattern": "NONE",
        "candle_bias": "NEUTRAL",
        "momentum_deceleration": "NONE",
        "exhaustion_ratio": 1.0,
        "bars_5m_count": 20,
        "pullback_curl_signal": "",
    }
    if st_extra:
        st.update(st_extra)
    qi = {
        "oi_unwind_signal": "NONE",
        "oi_flow_bias": "BALANCED_FLOW",
        "gamma_regime": "SHORT_GAMMA_ACCELERATOR",
        "pin_risk": "LOW",
        "seller_trap_risk": "LOW",
        "breakout_momentum_override": "NONE",
        "ce_oi_shift_15m": 0,
        "pe_oi_shift_15m": 0,
        "ce_oi_shift_5m": 0,
        "pe_oi_shift_5m": 0,
        "smt_divergence": "NONE",
        "hw_momentum_5m_pct": 0.15,
        "hw_momentum_15m_pct": 0.25,
    }
    if qi_extra:
        qi.update(qi_extra)
    of = {"delta_nifty_cvd_1m": 18000, "delta_nifty_cvd_3m": 36000}
    if of_extra:
        of.update(of_extra)
    return {
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "session_context": _open_ctx(hour, minute),
        "expiry_context": {"dte_nifty": 5.2, "dte_banknifty": 12.2},
        "orderflow": of,
        "quant_intel": qi,
        "options_data": {"chain": {"NIFTY": {}}},
        "indices": {
            "NIFTY50": {"ltp": spot, "spot_eq_vwap": vwap, "vwap": vwap, "short_term": st},
            "BANKNIFTY": {
                "ltp": 63447.05,
                "spot_eq_vwap": 63350.0,
                "vwap": 63350.0,
                "short_term": {"momentum_5m_pts": 60.0, "momentum_15m_pts": 90.0, "ema_cross_5m": "BULLISH"},
            },
            "INDIAVIX": {"ltp": 14.43, "pct_change": -1.03},
        },
        "macro_embargo": {"embargo_active": False},
    }


def _attach_nifty_chain(state: dict, spot: float) -> dict:
    chain = {}
    atm_base = int(round(spot / 50.0) * 50)
    for strike in (atm_base - 150, atm_base - 100, atm_base - 50, atm_base, atm_base + 50):
        ce_ltp = round(max(35.0, spot - strike + 90.0), 2)
        pe_ltp = round(max(35.0, strike - spot + 90.0), 2)
        ce_delta = 0.72 if strike <= atm_base - 100 else (0.58 if strike <= atm_base else 0.45)
        pe_delta = -0.28 if strike <= atm_base - 100 else (-0.42 if strike <= atm_base else -0.58)
        chain[f"{strike}CE"] = {
            "ltp": ce_ltp, "bid": ce_ltp - 0.5, "ask": ce_ltp + 0.5,
            "delta": ce_delta, "oi": 2000000, "volume": 500000,
        }
        chain[f"{strike}PE"] = {
            "ltp": pe_ltp, "bid": pe_ltp - 0.5, "ask": pe_ltp + 0.5,
            "delta": pe_delta, "oi": 2000000, "volume": 500000,
        }
    state.setdefault("options_data", {}).setdefault("chain", {})["NIFTY"] = chain
    return state


async def _eval_through_fasttrack_and_risk(state: dict, *, expected_playbook: str, expected_action: str = "ENTER_CALL"):
    spot = float(state["indices"]["NIFTY50"]["ltp"])
    _attach_nifty_chain(state, spot)
    qa = evaluate_quant_alpha(state, "NIFTY50")
    assert qa["playbook"] == expected_playbook, f"Expected playbook {expected_playbook}, got {qa}"
    assert qa["recommended_action"] == expected_action, f"Expected action {expected_action}, got {qa}"
    state["quant_signal"] = qa
    factor_audit = {
        "summary_metrics": {
            "available_count": 32,
            "critical_failures": 0,
            "net_alignment_pct": 82.0,
            "quant_conviction_score": 94.0,
            "dominant_bias": "BULLISH" if expected_action == "ENTER_CALL" else "BEARISH",
            "active_playbook": qa["playbook"],
            "recommended_action": qa["recommended_action"],
        }
    }
    sb = StrategyBrain(mode="PAPER")
    dec = sb._build_quant_fasttrack_decision(state, state["session_context"], factor_audit, avail_capital=50000.0)
    assert dec is not None and dec["action"] == expected_action, f"Fast-track failed to build {expected_action}: {dec}"
    await redis_db.set_json("LTP:INDEX:INDIAVIX", state["indices"]["INDIAVIX"])
    rm = RiskManager(mode="PAPER")
    rm.enforce_market_hours = True
    dec["_short_term"] = state["indices"]["NIFTY50"]["short_term"]
    dec["_quant_intel"] = state["quant_intel"]
    dec["_orderflow"] = state["orderflow"]
    dec["_session_ctx"] = state["session_context"]
    dec["_quant_signal"] = qa
    veto = await rm._check_anti_late_chase(dec["action"], dec["symbol"], dec)
    return qa, dec, veto


class TestDec17Regressions(unittest.TestCase):
    def test_v_reversal_call_above_ema21_not_blocked_by_lagging_ema_cross(self):
        # Exact Dec 17 10:18:55 snapshot: lagging ema_cross == BEARISH while spot is already above EMA21 and +29 above EMA9
        st_1018 = {
            "ema_cross_5m": "BEARISH",
            "ema9_dist_pts": 29.0,
            "ema21_dist_pts": 4.51,
            "runway_to_vwap_pts": -34.0,
            "dist_from_ema9_atr": 0.75,
            "rsi14_5m": 53.7,
            "drop_from_day_high_pts": 46.9,
            "bounce_from_day_low_pts": 93.4,
            "orb_state": "INSIDE_ORB",
            "consolidation_breakout": "BULLISH_CONSOL_BREAKOUT",
            "momentum_5m_pts": 38.4,
            "momentum_15m_pts": 23.75,
            "adx14_5m": 38.6,
        }
        veto_1018 = RiskManager.evaluate_extended_trend_and_flow_guards(
            is_call=True, is_put=False, st=st_1018, qi={"oi_unwind_signal": "CALL_WRITERS_UNWINDING"},
            mom_5m_signed=38.4, mom_15m_signed=23.75, dcvd=3114, has_cvd=True,
            squeeze_unwind_ok=False, mean_rev_fade_ok=False,
        )
        self.assertIsNone(veto_1018)

        # True counter-EMA call below EMA21 with weak momentum must still be blocked
        veto_below = RiskManager.evaluate_extended_trend_and_flow_guards(
            is_call=True, is_put=False,
            st={"ema_cross_5m": "BEARISH", "ema9_dist_pts": -6.0, "ema21_dist_pts": -14.0, "runway_to_vwap_pts": 25.0},
            qi={}, mom_5m_signed=10.0, mom_15m_signed=8.0, dcvd=1600, has_cvd=True,
            squeeze_unwind_ok=False, mean_rev_fade_ok=False,
        )
        self.assertEqual(veto_below, "COUNTER_EMA_STRUCTURE:CALL_BELOW_EMA21")

    def test_squeeze_and_adx_waived_trend_drive_unlock_afternoon_rally(self):
        # Dec 17 10:49:29: writer unwind breakout at +1.34 ATR (46.1 / 34.4 ATR) even with day-low late_call_chase=True
        st_1049 = _base_dec17_state(
            hour=10, minute=49, spot=25614.35, vwap=25523.2,
            st_extra={"late_call_chase": True, "atr_5m_pts": 34.4, "dist_from_ema9_atr": 1.34, "bounce_from_day_low_pts": 158.45},
            qi_extra={"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "ce_oi_shift_15m": -2310000},
            of_extra={"delta_nifty_cvd_1m": 31454, "delta_nifty_cvd_3m": 54000},
        )
        sig_1049 = evaluate_quant_alpha(st_1049, "NIFTY50")
        self.assertEqual(sig_1049["playbook"], "SQUEEZE_WRITER_UNWIND")
        self.assertEqual(sig_1049["recommended_action"], "ENTER_CALL")
        self.assertGreaterEqual(sig_1049["signal_confidence"], 94)

        # Dec 17 14:15:14: CALL_BREAKOUT_ADX_WAIVED unlocks VWAP_ACCEPTANCE_TREND_DRIVE despite adx=13.0 and dist_vwap=+110
        st_1415 = _base_dec17_state(
            hour=14, minute=15, spot=25657.50, vwap=25547.5,
            st_extra={
                "ema9_5m": 25632.68, "ema21_5m": 25624.06, "ema9_dist_pts": 24.82, "ema21_dist_pts": 33.44,
                "adx14_5m": 13.0, "dist_from_ema9_atr": 1.03, "momentum_5m_pts": 37.45, "momentum_15m_pts": 56.7,
                "late_call_chase": False, "rsi14_5m": 61.2, "rsi_divergence": "NONE",
            },
            qi_extra={"oi_unwind_signal": "NONE", "breakout_momentum_override": "CALL_BREAKOUT_ADX_WAIVED"},
            of_extra={"delta_nifty_cvd_1m": 4325, "delta_nifty_cvd_3m": 10890},
        )
        sig_1415 = evaluate_quant_alpha(st_1415, "NIFTY50")
        self.assertEqual(sig_1415["playbook"], "VWAP_ACCEPTANCE_TREND_DRIVE")
        self.assertEqual(sig_1415["recommended_action"], "ENTER_CALL")
        self.assertIn("CALL_BREAKOUT_ADX_WAIVED", sig_1415["evidence"])

    def test_reversal_score_is_capped_at_100_when_unconfirmed(self):
        # Dec 17 13:05:47-style stacked bearish reversal features while still +42 pts above VWAP (no VWAP loss / catalyst)
        st_1305 = _base_dec17_state(
            hour=13, minute=5, spot=25606.55, vwap=25564.2,
            st_extra={
                "ema9_dist_pts": -22.0, "dist_from_ema9_atr": -1.02, "momentum_5m_pts": -26.95, "momentum_15m_pts": -47.15,
                "market_structure": "BEARISH_CHOCH", "rsi_divergence": "BEARISH_DIV", "adx14_5m": 23.3,
                "drop_from_30m_high_pts": 58.9, "drop_from_day_high_pts": 58.9, "bounce_from_day_low_pts": 150.6,
                "candle_pattern": "THREE_BLACK_CROWS", "candle_bias": "BEARISH", "exhaustion_ratio": 0.45,
                "momentum_deceleration": "BEAR_DECEL_TOP", "neutral_box_breakout": "BEAR_BREAKDOWN",
                "runway_to_vwap_pts": -42.35, "late_put_chase": False,
            },
            qi_extra={
                "smt_divergence": "BEARISH_SMT_DIVERGENCE", "ce_oi_shift_15m": 2000000,
                "hw_momentum_15m_pct": -0.25, "va_state": "VAH_REJECTION",
                "atm_ce_trend": "LU", "atm_pe_trend": "LB", "l2_absorption": "BEARISH_ABSORPTION", "l2_absorption_strength": 75,
            },
            of_extra={"delta_nifty_cvd_1m": -3000, "delta_nifty_cvd_3m": -9000, "NIFTY_ABSORPTION": {"signal": "BEARISH_ABSORPTION", "strength": 75}},
        )
        # Missing drop below VWAP / put-writer unwind / high drop_from_day_high? Actually force bull_rev check without VWAP break:
        # Remove BEARISH_DIV/SMT check only enough if valid; test directly that NONE score never exceeds 100 by lowering adx to 17.5
        st_1305["indices"]["NIFTY50"]["short_term"]["adx14_5m"] = 17.5
        sig = evaluate_quant_alpha(st_1305, "NIFTY50")
        self.assertEqual(sig["reversal_detected"], "NONE")
        self.assertLessEqual(sig["reversal_score"], 100)

    def test_llm_confirmed_narrow_orb_not_blocked_by_spike_or_1m_cvd_noise(self):
        async def _run():
            rm = RiskManager(mode="PAPER")
            rm.enforce_market_hours = True
            prev_auto = settings.ORB_AUTO_EXECUTE
            settings.ORB_AUTO_EXECUTE = False
            try:
                await redis_db.set_json("LTP:INDEX:INDIAVIX", {"ltp": 14.94, "pct_change": 2.47})
                base_dec = {
                    "action": "ENTER_PUT",
                    "direction": "BEARISH",
                    "symbol": "OPT:NIFTY:25500PE",
                    "setup": "NARROW_ORB_TREND_DAY",
                    "confidence": 90,
                    "entry_confidence": 90,
                    "lots": 1,
                    "_session_ctx": _open_ctx(9, 34),
                    "_short_term": {
                        "momentum_5m_pts": -67.6, "momentum_15m_pts": -49.8, "adx14_5m": 33.5,
                        "orb_state": "BELOW_ORB_LOW", "ema_cross_5m": "BEARISH", "ema9_dist_pts": -38.0,
                        "dist_from_ema9_atr": -2.22, "runway_to_vwap_pts": 42.0, "drop_from_day_high_pts": 111.5,
                        "rsi14_5m": 40.8, "gap_type": "GAP_DOWN_AND_GO",
                    },
                    "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "seller_trap_risk": "LOW", "oi_flow_bias": "PUT_WRITING_UNWIND"},
                    "_orderflow": {"delta_nifty_cvd_1m": 5385},
                    "_macro_embargo": {"embargo_active": False},
                    "_vix_ltp": 14.94,
                    "_vix_chg_pct": 2.47,
                    "_quant_signal": {
                        "playbook": "NARROW_ORB_TREND_DAY",
                        "validated_playbook": True,
                        "recommended_action": "ENTER_PUT",
                        "exit_plan": {"side": "PUT", "index_stop": 25574.95, "time_exit": "15:10"},
                    },
                }
                veto = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25500PE", base_dec)
                self.assertIsNone(veto)

                # Spoofed/unvalidated ORB claim without matching server exit plan must still be blocked
                spoof = dict(base_dec)
                spoof["_quant_signal"] = {"playbook": "NO_EDGE_WAIT", "validated_playbook": False, "recommended_action": "OBSERVE"}
                spoof_veto = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25500PE", spoof)
                self.assertEqual(spoof_veto, "SNIPER_CVD_UNCONFIRMED:PUT_POSITIVE_TAPE")
            finally:
                settings.ORB_AUTO_EXECUTE = prev_auto

        asyncio.run(_run())

    def test_be_fee_pad_covers_brokerage_and_minor_slippage(self):
        async def _run():
            rm = RiskManager(mode="PAPER")
            # Sub-1R move (+17.16pt < 1.15R BE trigger) stays alive instead of choking prematurely
            pos_sub1r = {
                "OPT:NIFTY:25600PE": {
                    "net_qty": 65, "avg_price": 213.19, "initial_sl_dist": 19.45,
                    "highest_price": 230.35, "entry_time": time.time() - 600.0,
                }
            }
            await redis_db.set_json("LTP:OPT:NIFTY:25600PE", {"ltp": 217.50, "bid": 217.30, "ask": 217.70, "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {})
            cmd_sub = await rm._evaluate_position_risk_rules(pos_sub1r, _open_ctx(9, 57))
            self.assertIsNone(cmd_sub)

            # Once >= 1.15R & >= 12% MFE (+26.81pt), BE fee pad locks >= 219.19 cleanly
            pos_be = {
                "OPT:NIFTY:25600PE": {
                    "net_qty": 65, "avg_price": 213.19, "initial_sl_dist": 19.45,
                    "highest_price": 240.00, "entry_time": time.time() - 600.0,
                }
            }
            cmd = await rm._evaluate_position_risk_rules(pos_be, _open_ctx(9, 57))
            self.assertIsNotNone(cmd)
            self.assertGreaterEqual(float(pos_be["OPT:NIFTY:25600PE"]["trailing_sl"]), 219.19)

        asyncio.run(_run())

    def test_brain_blocked_entry_preserves_directional_confidence_without_zero_echo(self):
        decision = {
            "decision_id": "DEC_TEST_BLOCK",
            "action": "ENTER_PUT",
            "direction": "BEARISH",
            "symbol": "OPT:NIFTY:25500PE",
            "lots": 1,
            "confidence": 90,
            "direction_confidence": 92,
            "setup_confidence": 90,
            "entry_confidence": 90,
            "risk_controls": {"execution_authorized": False, "block_reasons": ["TEST_VETO"]},
        }
        skip_dup = StrategyBrain._normalize_blocked_entry_decision(decision, "ENTER_PUT", ["TEST_VETO"])
        self.assertFalse(skip_dup)
        self.assertEqual(decision["action"], "OBSERVE")
        self.assertEqual(decision["blocked_action"], "ENTER_PUT")
        self.assertEqual(decision["entry_confidence"], 0)
        self.assertEqual(decision["lots"], 0)
        self.assertEqual(decision["symbol"], "")
        self.assertEqual(decision["confidence"], 92)

    def test_end_to_end_quant_alpha_brain_risk_manager_synchronization(self):
        async def _run():
            prev_auto = settings.ORB_AUTO_EXECUTE
            prev_ft = settings.QUANT_FASTTRACK_ENABLED
            settings.ORB_AUTO_EXECUTE = False
            settings.QUANT_FASTTRACK_ENABLED = True
            try:
                # 1) Dec 17 10:49:29 SQUEEZE_WRITER_UNWIND with late_call_chase=True must pass all 3 layers
                st_1049 = _base_dec17_state(
                    hour=10, minute=49, spot=25614.35, vwap=25523.2,
                    st_extra={"late_call_chase": True, "atr_5m_pts": 34.4, "dist_from_ema9_atr": 1.34, "bounce_from_day_low_pts": 158.45},
                    qi_extra={"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "ce_oi_shift_15m": -2310000},
                    of_extra={"delta_nifty_cvd_1m": 31454, "delta_nifty_cvd_3m": 54000},
                )
                _, dec_1049, veto_1049 = await _eval_through_fasttrack_and_risk(st_1049, expected_playbook="SQUEEZE_WRITER_UNWIND")
                self.assertIsNone(veto_1049, f"10:49 SQUEEZE_WRITER_UNWIND blocked: {veto_1049}")
                self.assertEqual(dec_1049["setup"], "SQUEEZE_WRITER_UNWIND")

                # 2) Dec 17 14:15:14 CALL_BREAKOUT_ADX_WAIVED -> VWAP_ACCEPTANCE_TREND_DRIVE must pass all 3 layers
                st_1415 = _base_dec17_state(
                    hour=14, minute=15, spot=25657.50, vwap=25547.5,
                    st_extra={
                        "ema9_5m": 25632.68, "ema21_5m": 25624.06, "ema9_dist_pts": 24.82, "ema21_dist_pts": 33.44,
                        "adx14_5m": 13.0, "dist_from_ema9_atr": 1.03, "momentum_5m_pts": 37.45, "momentum_15m_pts": 56.7,
                        "late_call_chase": False, "rsi14_5m": 61.2, "rsi_divergence": "NONE",
                    },
                    qi_extra={"oi_unwind_signal": "NONE", "breakout_momentum_override": "CALL_BREAKOUT_ADX_WAIVED"},
                    of_extra={"delta_nifty_cvd_1m": 4325, "delta_nifty_cvd_3m": 10890},
                )
                _, dec_1415, veto_1415 = await _eval_through_fasttrack_and_risk(st_1415, expected_playbook="VWAP_ACCEPTANCE_TREND_DRIVE")
                self.assertIsNone(veto_1415, f"14:15 VWAP_ACCEPTANCE_TREND_DRIVE blocked: {veto_1415}")

                # 3) 17.5 ADX (eff_cvd=2500, late_call_chase=False) SQUEEZE_WRITER_UNWIND must pass LOW_TREND_ADX:CHOP_GUARD
                st_sqz_low_adx = _base_dec17_state(
                    hour=10, minute=35, spot=25614.35, vwap=25523.2,
                    st_extra={"adx14_5m": 17.5, "late_call_chase": False, "atr_5m_pts": 34.4, "dist_from_ema9_atr": 1.15},
                    qi_extra={"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "ce_oi_shift_15m": -1500000},
                    of_extra={"delta_nifty_cvd_1m": 2500, "delta_nifty_cvd_3m": 5000},
                )
                _, _, veto_sqz_low_adx = await _eval_through_fasttrack_and_risk(st_sqz_low_adx, expected_playbook="SQUEEZE_WRITER_UNWIND")
                self.assertIsNone(veto_sqz_low_adx, f"17.5 ADX SQUEEZE_WRITER_UNWIND blocked: {veto_sqz_low_adx}")

                # 4) 19.6 ADX (mom15=36.0, brk_ovr=NONE) VWAP_ACCEPTANCE_TREND_DRIVE must pass LOW_TREND_ADX:CHOP_GUARD
                st_vwap_196 = _base_dec17_state(
                    hour=14, minute=10, spot=25635.0, vwap=25545.0,
                    st_extra={
                        "ema9_5m": 25615.0, "ema21_5m": 25602.0, "ema9_dist_pts": 20.0, "ema21_dist_pts": 33.0,
                        "adx14_5m": 19.6, "dist_from_ema9_atr": 0.90, "momentum_5m_pts": 24.0, "momentum_15m_pts": 36.0,
                        "late_call_chase": False, "rsi14_5m": 60.5,
                    },
                    qi_extra={"oi_unwind_signal": "NONE", "breakout_momentum_override": "NONE"},
                    of_extra={"delta_nifty_cvd_1m": 3000, "delta_nifty_cvd_3m": 6000},
                )
                _, _, veto_vwap_196 = await _eval_through_fasttrack_and_risk(st_vwap_196, expected_playbook="VWAP_ACCEPTANCE_TREND_DRIVE")
                self.assertIsNone(veto_vwap_196, f"19.6 ADX VWAP_ACCEPTANCE_TREND_DRIVE blocked: {veto_vwap_196}")

                # 5) Negative control: plain late_call_chase=True without writer unwind must still be blocked
                rm = RiskManager(mode="PAPER")
                rm.enforce_market_hours = True
                plain_late = {
                    "action": "ENTER_CALL", "direction": "BULLISH", "symbol": "OPT:NIFTY:25500CE",
                    "setup": "TREND_PULLBACK_TO_VALUE", "confidence": 94, "entry_confidence": 94, "lots": 1,
                    "_session_ctx": _open_ctx(11, 30),
                    "_short_term": {
                        "late_call_chase": True, "orb_state": "ABOVE_ORB_HIGH", "ema_cross_5m": "BULLISH",
                        "momentum_5m_pts": 22.0, "momentum_15m_pts": 32.0, "adx14_5m": 28.0, "dist_from_ema9_atr": 1.2,
                    },
                    "_quant_intel": {"oi_unwind_signal": "NONE", "seller_trap_risk": "LOW", "gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
                    "_orderflow": {"delta_nifty_cvd_1m": 6000},
                }
                plain_veto = await rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25500CE", plain_late)
                self.assertEqual(plain_veto, "ANTI_LATE_CHASE:CALL_AT_EXHAUSTION")
            finally:
                settings.ORB_AUTO_EXECUTE = prev_auto
                settings.QUANT_FASTTRACK_ENABLED = prev_ft

        asyncio.run(_run())

    def test_ai_exit_policy_and_prompt_rule_synchronization(self):
        prev_ai_exit = settings.AI_EXIT_ENABLED
        settings.AI_EXIT_ENABLED = False
        try:
            policy = build_ai_trading_policy("PAPER")
            self.assertFalse(policy["ai_exit_enabled"])

            client = LLMClient()
            exit_dec = {
                "action": "EXIT", "direction": "BULLISH", "symbol": "OPT:NIFTY:25500CE",
                "setup": "THESIS_DECAY", "confidence": 72, "direction_confidence": 72,
                "setup_confidence": 72, "entry_confidence": 0, "lots": 1, "reason": "test exit",
            }
            enforced = client._enforce_contract1(exit_dec, has_open_position=True, position_age_seconds=120.0)
            self.assertEqual(enforced["action"], "HOLD")
            self.assertIn("AI_EXIT_DISABLED:SYSTEM_SL_TP_ACTIVE", enforced["risk_controls"]["block_reasons"])

            payload = json.loads(StateBuilder().build_tripartite_llm_payload(_base_dec17_state()))
            rule = payload["part_d_cognitive_instructions"]["anti_late_chase_rule"]
            self.assertIn("SQUEEZE_WRITER_UNWIND", rule)
            self.assertIn("late_call_chase==false", rule)
        finally:
            settings.AI_EXIT_ENABLED = prev_ai_exit

    def test_tokenrouter_dual_deepseek_and_freemodel_grok_failover(self):
        async def _run():
            lc = LLMClient()
            lc.tokenrouter_keys = ["tr-k1", "tr-k2"]
            lc.tokenrouter_key = "tr-k1"
            lc.tokenrouter_model = "deepseek/deepseek-v4.1-flash-1017-free"
            lc.tokenrouter_fallback_model = "deepseek/deepseek-v4.1-flash-1214-free"
            lc.freemodel_key = "fm-paid-key"
            lc.freemodel_model = "deepseek-v4.1-flash-1017"
            lc.freemodel_fallback_models = ["grok-4.7", "grok-4.5"]
            lc.xkiro_key = ""
            lc.opencode_key = ""
            lc.groq_key = ""
            lc.gemini_key = ""
            lc.openrouter_key = ""
            lc.cerebras_key = ""
            lc.anthropic_key = ""
            lc.ollama_base_url = ""

            seen_requests = []
            scenario = {"mode": "tr_1017_model_429"}

            def _handler(request: httpx.Request) -> httpx.Response:
                body = json.loads(request.content.decode("utf-8"))
                auth = request.headers.get("authorization", "")
                key = auth.replace("Bearer ", "")
                model = body.get("model")
                host = request.url.host
                seen_requests.append((host, key, model, body))

                mode = scenario["mode"]
                if host == "api.tokenrouter.com":
                    if mode == "tr_1017_model_429" and model == "deepseek/deepseek-v4.1-flash-1017-free":
                        return httpx.Response(429, json={"error": {"message": "free model capacity reached"}}, headers={"Retry-After": "60"})
                    if mode == "tr_1017_timeout":
                        if model == "deepseek/deepseek-v4.1-flash-1017-free":
                            raise httpx.ReadTimeout("slow model", request=request)
                        return httpx.Response(
                            200,
                            json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "setup": "TR_FB_OK", "confidence": 65, "reason": "1214-free ok"})}}]},
                        )
                    if mode == "tr_all_down_use_fm_grok":
                        return httpx.Response(503, text="upstream overloaded")
                    return httpx.Response(
                        200,
                        json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "setup": "TR_FB_429_OK", "confidence": 66, "reason": "1214-free rescued 429"})}}]},
                    )

                # FreeModel host (freemodel.in)
                if model == "deepseek-v4.1-flash-1017":
                    return httpx.Response(503, text="deepseek busy on freemodel")
                if model == "grok-4.7":
                    if "response_format" in body:
                        # Ensure HTTP 422 response_format stripping retries cleanly on grok-4.7
                        return httpx.Response(422, text="Unsupported parameter: response_format")
                    return httpx.Response(
                        200,
                        json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "setup": "FM_GROK_OK", "confidence": 70, "reason": "grok-4.7 backup ok"})}}]},
                    )
                return httpx.Response(500, text="unexpected model")

            lc._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
            try:
                # 1) Model-level 429 on 1017-free across both keys -> shifts to free 1214-free without hitting FreeModel
                r1 = await lc._call_tokenrouter("sys", "usr")
                self.assertEqual(r1["setup"], "TR_FB_429_OK")
                self.assertEqual([(h, k, m) for h, k, m, _ in seen_requests], [
                    ("api.tokenrouter.com", "tr-k1", "deepseek/deepseek-v4.1-flash-1017-free"),
                    ("api.tokenrouter.com", "tr-k2", "deepseek/deepseek-v4.1-flash-1017-free"),
                    ("api.tokenrouter.com", "tr-k1", "deepseek/deepseek-v4.1-flash-1214-free"),
                ])
                # 1017-free is now on model cooldown, so next cycle goes straight to 1214-free in 1 request!
                seen_requests.clear()
                r1b = await lc._call_tokenrouter("sys", "usr")
                self.assertEqual(r1b["setup"], "TR_FB_429_OK")
                self.assertEqual([(h, m) for h, _, m, _ in seen_requests], [
                    ("api.tokenrouter.com", "deepseek/deepseek-v4.1-flash-1214-free"),
                ])

                # 2) ReadTimeout on 1017-free shifts immediately to 1214-free on same active key (no duplicate timeout on k2)
                lc._tokenrouter_model_cooldowns.clear()
                seen_requests.clear()
                scenario["mode"] = "tr_1017_timeout"
                r2 = await lc._call_tokenrouter("sys", "usr")
                self.assertEqual(r2["setup"], "TR_FB_OK")
                self.assertEqual([(h, k, m) for h, k, m, _ in seen_requests], [
                    ("api.tokenrouter.com", "tr-k1", "deepseek/deepseek-v4.1-flash-1017-free"),
                    ("api.tokenrouter.com", "tr-k1", "deepseek/deepseek-v4.1-flash-1214-free"),
                ])
                # Assert thinking=disabled WAS sent for DeepSeek TokenRouter
                self.assertEqual(seen_requests[1][3].get("thinking"), {"type": "disabled"})

                # 3) All TokenRouter models fail 503 -> get_decision fails over to FreeModel (deepseek 503 -> grok-4.7 200)
                lc._tokenrouter_model_cooldowns.clear()
                lc._rate_limit_until.clear()
                seen_requests.clear()
                scenario["mode"] = "tr_all_down_use_fm_grok"
                payload = json.dumps({"part_b_current_market_state": {}})
                dec = await lc.get_decision("sys", payload, session_ctx=_open_ctx(10, 30), has_open_position=False)
                self.assertIsNotNone(dec)
                self.assertEqual(dec["provider"], "freemodel")
                self.assertEqual(lc.provider_status["freemodel"]["model"], "grok-4.7")
                fm_reqs = [req for req in seen_requests if req[0] == "freemodel.in"]
                # deepseek-v4.1-flash-1017 receives thinking=disabled; grok-4.7 does NOT receive thinking and retries 422
                self.assertEqual(fm_reqs[0][2], "deepseek-v4.1-flash-1017")
                self.assertEqual(fm_reqs[0][3].get("thinking"), {"type": "disabled"})
                self.assertEqual(fm_reqs[1][2], "grok-4.7")
                self.assertNotIn("thinking", fm_reqs[1][3])
                self.assertEqual(fm_reqs[1][3].get("max_tokens"), 3200)
                self.assertEqual(fm_reqs[2][2], "grok-4.7")
                self.assertNotIn("response_format", fm_reqs[2][3])
            finally:
                await lc.shutdown()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
