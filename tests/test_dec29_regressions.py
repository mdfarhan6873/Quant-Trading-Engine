import asyncio
import datetime
import time
import unittest
from unittest.mock import AsyncMock, patch

import pytz

from core.config import settings
from strategy_engine.brain import StrategyBrain
from strategy_engine.quant_alpha import (
    evaluate_quant_alpha,
    evaluate_structural_sr_runway,
    extract_structural_sr_levels,
)
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import compute_short_term_technicals

IST = pytz.timezone("Asia/Kolkata")


def _dec29_ctx(hour: int = 9, minute: int = 51) -> dict:
    dt = IST.localize(datetime.datetime(2026, 12, 29, hour, minute, 0))
    return {
        "is_market_open": True,
        "new_entries_allowed": True,
        "market_session": "MORNING_TREND" if hour < 12 else ("MIDDAY_CONSOLIDATION" if hour < 14 else "AFTERNOON_SESSION"),
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "trade_date": "2026-12-29",
        "day_of_week": "Tuesday",
        "minutes_since_open": (hour * 60 + minute) - (9 * 60 + 15),
        "ist_datetime": dt.isoformat(),
    }


def _dec29_base_state(
    *,
    hour: int,
    minute: int,
    spot: float,
    vwap: float,
    mom5: float,
    mom15: float,
    adx: float,
    ema9: float,
    ema21: float,
    ema_cross: str,
    mkt_struct: str,
    orb_state: str,
    dcvd: int,
    oi_unwind: str = "NONE",
    ce_5m: int = 0,
    pe_5m: int = 0,
    ce_15m: int = 0,
    pe_15m: int = 0,
    gamma_reg: str = "LONG_GAMMA_PIN",
    prev_5m_close: float = None,
    day_high: float = 25428.95,
    day_high_age_mins: int = None,
    day_low: float = 25162.55,
    day_low_age_mins: int = None,
    extra_qi: dict = None,
) -> dict:
    st = {
        "momentum_5m_pts": mom5,
        "momentum_15m_pts": mom15,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema9_dist_pts": round(spot - ema9, 2),
        "ema21_dist_pts": round(spot - ema21, 2),
        "ema9_slope_pts": 4.0 if spot > ema9 else -4.0,
        "dist_from_ema9_atr": round((spot - ema9) / 18.0, 2),
        "ema_cross_5m": ema_cross,
        "atr_5m_pts": 18.0,
        "adx14_5m": adx,
        "rsi14_5m": 66.5 if spot > ema9 else 28.0,
        "rsi_divergence": "NONE",
        "market_structure": mkt_struct,
        "orb_high": 25401.30,
        "orb_low": 25293.20,
        "or_width_pts": 108.10,
        "orb_state": orb_state,
        "gap_type": "BALANCED_OPEN",
        "day_high": day_high,
        "day_high_age_mins": day_high_age_mins,
        "day_low": day_low,
        "day_low_age_mins": day_low_age_mins,
        "drop_from_day_high_pts": max(0.0, round(day_high - spot, 2)),
        "bounce_from_day_low_pts": max(0.0, round(spot - day_low, 2)),
        "drop_from_30m_high_pts": 8.0,
        "bounce_from_30m_low_pts": 35.0,
        "runway_to_vwap_pts": round(vwap - spot, 2),
        "late_call_chase": False,
        "late_put_chase": False,
        "bars_5m_count": 20,
        **({"prev_5m_close": prev_5m_close} if prev_5m_close is not None else {}),
    }
    qi = {
        "oi_unwind_signal": oi_unwind,
        "oi_flow_bias": "BALANCED_FLOW",
        "gamma_regime": gamma_reg,
        "pin_risk": "LOW",
        "seller_trap_risk": "LOW",
        "breakout_momentum_override": "NONE",
        "ce_oi_shift_5m": ce_5m,
        "pe_oi_shift_5m": pe_5m,
        "ce_oi_shift_15m": ce_15m,
        "pe_oi_shift_15m": pe_15m,
        "smt_divergence": "NONE",
        "hw_momentum_5m_pct": 0.12 if mom5 > 0 else -0.18,
        "hw_momentum_15m_pct": 0.22 if mom15 > 0 else -0.32,
    }
    if extra_qi:
        qi.update(extra_qi)
    return {
        "market_date": "2026-12-29",
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "session_context": _dec29_ctx(hour, minute),
        "expiry_context": {"dte_nifty": 0.24, "dte_banknifty": 0.24, "is_nifty_expiry_day": True},
        "prev_ohlc": {"NIFTY50": {"pdh": 25390.65, "pdl": 25163.55, "pivot": 25314.95, "r1": 25466.35, "s1": 25239.25}},
        "multi_day_memory": {
            "prior_sessions": [{"date": "2026-12-28", "nifty_high": 25390.65, "nifty_low": 25163.55}],
            "anchors": {"nifty_3d_high": 25496.25, "nifty_3d_low": 25163.55, "nifty_weekly_vwap": 25387.42},
        },
        "orderflow": {
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": dcvd * 2,
        },
        "quant_intel": qi,
        "options_data": {"chain": {"NIFTY": {}}},
        "indices": {
            "NIFTY50": {
                "ltp": spot,
                "spot_eq_vwap": vwap,
                "vwap": vwap,
                "high": day_high,
                "low": day_low,
                "short_term": st,
            },
            "BANKNIFTY": {
                "ltp": 63000.0 if mom5 < 0 else 63498.4,
                "spot_eq_vwap": 63200.0 if mom5 < 0 else 63420.0,
                "short_term": {
                    "momentum_5m_pts": 35.0 if mom5 > 0 else -40.0,
                    "momentum_15m_pts": 60.0 if mom5 > 0 else -80.0,
                    "ema_cross_5m": ema_cross,
                },
            },
            "INDIAVIX": {"ltp": 12.87 if hour == 9 else 13.15, "pct_change": -0.62 if hour == 9 else 1.5},
        },
        "macro_embargo": {"embargo_active": False},
    }


class TestDec29Regressions(unittest.IsolatedAsyncioTestCase):
    async def test_dec29_0951_low_adx_0dte_squeeze_and_unconfirmed_breakout_blocked(self):
        prev_0dte = settings.AVOID_0DTE_LONG_ENTRIES
        settings.AVOID_0DTE_LONG_ENTRIES = True
        try:
            # 1) Exact Dec 29 09:51:16 replay: spot=25420.4, adx=19.8 on 0-DTE must NOT bypass AVOID_0DTE_LONG_ENTRIES
            s_0951 = _dec29_base_state(
                hour=9, minute=51, spot=25420.4, vwap=25365.96, mom5=23.05, mom15=39.9,
                adx=19.8, ema9=25389.1, ema21=25375.0, ema_cross="BULLISH",
                mkt_struct="HH_HL_UPTREND", orb_state="ABOVE_ORB_HIGH", dcvd=3185,
                oi_unwind="CALL_WRITERS_UNWINDING", ce_15m=-3_100_000, prev_5m_close=25417.15,
            )
            qa_0951 = evaluate_quant_alpha(s_0951, "NIFTY50")
            self.assertEqual(qa_0951["recommended_action"], "OBSERVE")
            self.assertIsNotNone(qa_0951.get("sr_barriers"))

            # 2) Even if ADX=23.5 and CVD=5500, an unconfirmed 1m poke above ORB_HIGH (prev 5m close <= 25401.3) blocks
            s_unconf = _dec29_base_state(
                hour=9, minute=51, spot=25415.0, vwap=25365.96, mom5=23.05, mom15=39.9,
                adx=23.5, ema9=25389.1, ema21=25375.0, ema_cross="BULLISH",
                mkt_struct="HH_HL_UPTREND", orb_state="ABOVE_ORB_HIGH", dcvd=5500,
                oi_unwind="CALL_WRITERS_UNWINDING", ce_5m=-1_500_000, ce_15m=-3_100_000,
                prev_5m_close=25396.0,
            )
            qa_unconf = evaluate_quant_alpha(s_unconf, "NIFTY50")
            self.assertEqual(qa_unconf["recommended_action"], "OBSERVE")
            self.assertTrue(any("SR_UNCONFIRMED_BREAKOUT:ORB_HIGH_25401" in str(x) for x in qa_unconf["evidence"]))

            # 3) Intact call_gamma_wall 10pt above spot blocks even during weak 15m writer unwind when 5m shift > -1.25M
            s_wall = _dec29_base_state(
                hour=10, minute=10, spot=25440.0, vwap=25380.0, mom5=22.0, mom15=35.0,
                adx=25.0, ema9=25415.0, ema21=25395.0, ema_cross="BULLISH",
                mkt_struct="HH_HL_UPTREND", orb_state="ABOVE_ORB_HIGH", dcvd=5500,
                oi_unwind="CALL_WRITERS_UNWINDING", ce_5m=-200_000, ce_15m=-600_000,
                prev_5m_close=25432.0, day_high=25442.0, extra_qi={"call_gamma_wall": 25450.0},
            )
            qa_wall = evaluate_quant_alpha(s_wall, "NIFTY50")
            self.assertEqual(qa_wall["recommended_action"], "OBSERVE")
            self.assertIn("GAMMA_WALL_CAP:25450", qa_wall["evidence"])
        finally:
            settings.AVOID_0DTE_LONG_ENTRIES = prev_0dte

    async def test_dec29_1303_pdl_runway_and_vwap_stretch_shield_while_t2_t5_winners_pass(self):
        # 1) Exact Dec 29 13:03:44 replay: spot=25182.25 (+18.7pt above PDL 25163.55), -139.2pt from VWAP, GEX=+556B
        s_1303 = _dec29_base_state(
            hour=13, minute=3, spot=25182.25, vwap=25321.43, mom5=-28.15, mom15=-31.3,
            adx=52.6, ema9=25210.4, ema21=25245.0, ema_cross="BEARISH",
            mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW", dcvd=-5057,
            oi_unwind="PUT_WRITERS_UNWINDING", pe_5m=-400_000, pe_15m=-1_200_000,
            prev_5m_close=25203.9,
        )
        qa_1303 = evaluate_quant_alpha(s_1303, "NIFTY50")
        self.assertEqual(qa_1303["recommended_action"], "OBSERVE")

        # Direct S/R runway check catches 18.7pt < 24.0pt above PDL even outside QuantAlpha
        sr_lvls = extract_structural_sr_levels(
            s_1303, "NIFTY50", day_high=25428.95, day_low=25163.55, spot=25182.25,
            short_term=s_1303["indices"]["NIFTY50"]["short_term"],
        )
        sr_veto = evaluate_structural_sr_runway(
            "ENTER_PUT", spot=25182.25, atr_5m=18.0, idx_scale=1.0, sr_levels=sr_lvls, prev_5m_close=25203.9
        )
        self.assertIsNotNone(sr_veto)
        self.assertIn("SR_FLOOR_CAP:PDL_25164", sr_veto)

        # 2) Tested intraday DAY_HIGH (>=10m old) blocks buying Calls right underneath double-top resistance
        st_double_top = {"orb_high": 25250.0, "orb_low": 25150.0, "day_high": 25340.0, "day_high_age_mins": 25, "day_low": 25150.0}
        dt_lvls = extract_structural_sr_levels(
            {"market_date": "2026-12-29", "prev_ohlc": {"NIFTY50": {"pdh": 25390.65, "pdl": 25163.55}}},
            "NIFTY50", day_high=25340.0, day_low=25150.0, spot=25325.0, short_term=st_double_top,
        )
        dt_veto = evaluate_structural_sr_runway(
            "ENTER_CALL", spot=25325.0, atr_5m=18.0, idx_scale=1.0, sr_levels=dt_lvls, prev_5m_close=25318.0
        )
        self.assertIsNotNone(dt_veto)
        self.assertIn("SR_CEILING_CAP:DAY_HIGH_25340", dt_veto)

        # 3) Positive control A: Dec 29 11:25:17 Trade 2 (winner) had accepted 5m close below ORB_LOW & ample PDL runway
        s_t2 = _dec29_base_state(
            hour=11, minute=25, spot=25279.80, vwap=25356.28, mom5=-22.95, mom15=-36.55,
            adx=27.8, ema9=25305.5, ema21=25325.0, ema_cross="BEARISH",
            mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW", dcvd=-5938,
            oi_unwind="PUT_WRITERS_UNWINDING", pe_5m=-2_100_000, pe_15m=-3_500_000,
            prev_5m_close=25280.45, day_low=25277.05, day_low_age_mins=0,
        )
        qa_t2 = evaluate_quant_alpha(s_t2, "NIFTY50")
        self.assertEqual(qa_t2["recommended_action"], "ENTER_PUT")

        # 4) Positive control B: Dec 29 14:16:24 Trade 5 (winner) had +25.9pt PDL runway & negative gamma accelerator
        s_t5 = _dec29_base_state(
            hour=14, minute=16, spot=25189.45, vwap=25295.08, mom5=-31.9, mom15=-51.4,
            adx=38.2, ema9=25206.6, ema21=25225.0, ema_cross="BEARISH",
            mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW", dcvd=-2936,
            gamma_reg="SHORT_GAMMA_ACCELERATOR", prev_5m_close=25195.2,
            day_low=25172.65, day_low_age_mins=72,
        )
        s_t5["indices"]["NIFTY50"]["short_term"]["pullback_curl_signal"] = "BEARISH_PULLBACK_CURL"
        qa_t5 = evaluate_quant_alpha(s_t5, "NIFTY50")
        self.assertEqual(qa_t5["recommended_action"], "ENTER_PUT")
        self.assertEqual(qa_t5["playbook"], "TREND_PULLBACK_TO_VALUE")

    def test_short_term_technicals_exports_prev_5m_close_and_day_extreme_age(self):
        base_ts = int(IST.localize(datetime.datetime(2026, 12, 29, 9, 15, 0)).timestamp())
        bars = []
        # 20x 1m bars: peak at bar 5 (09:20), latest bar at 09:34 (age = 14m >= 10)
        for i in range(20):
            px = 25400.0 if i == 5 else (25370.0 - (i * 0.5))
            bars.append({
                "timestamp": base_ts + i * 60,
                "open": px - 1.0,
                "high": px + 5.0 if i == 5 else px + 1.0,
                "low": px - 3.0 if i == 19 else px - 1.0,
                "close": px,
            })
        # spot=25358.0 simulates tick at 09:35:15 before 09:35 bar closes;
        # latest closed 1m bar is 09:34 (ts % 300 == 240), so completed 5m close is 09:34 (25360.5),
        # NOT 09:29 (25363.0) and NOT overwritten by spot (25358.0).
        st = compute_short_term_technicals(bars, spot=25358.0, vwap=25380.0, is_open=True, session_date="2026-12-29")
        self.assertEqual(st.get("prev_5m_close"), 25360.5)
        self.assertEqual(st.get("day_high_age_mins"), 14)
        self.assertEqual(st.get("day_low_age_mins"), 0)

        # Once the 09:35 bar arrives, 09:30-09:34 moves to today_5m_ohlc[-2], still returning 25360.5
        bars.append({
            "timestamp": base_ts + 20 * 60,
            "open": 25360.5,
            "high": 25361.0,
            "low": 25356.0,
            "close": 25359.0,
        })
        st_next = compute_short_term_technicals(bars, spot=25355.0, vwap=25380.0, is_open=True, session_date="2026-12-29")
        self.assertEqual(st_next.get("prev_5m_close"), 25360.5)

    async def test_brain_respect_llm_gate_vetoes_confirms_and_holds_timeouts(self):
        brain = StrategyBrain(mode="PAPER")
        brain.llm_client.has_any_cloud_key = lambda: True

        fast_cand = {
            "action": "ENTER_CALL",
            "direction": "BULLISH",
            "setup": "SQUEEZE_WRITER_UNWIND",
            "symbol": "OPT:NIFTY:25300CE",
            "instrument": "NIFTY50",
            "lots": 1,
            "confidence": 96,
            "provider": "quant_alpha_fasttrack",
            "reason": "Fast-Track Squeeze candidate",
            "risk_controls": {"execution_authorized": True, "max_lots_permitted": 1, "block_reasons": []},
        }
        ctx = _dec29_ctx(9, 51)
        spots = {"NIFTY50": 25420.4, "BANKNIFTY": 63498.4}

        prev_req_llm = settings.QUANT_FASTTRACK_REQUIRE_LLM
        settings.QUANT_FASTTRACK_REQUIRE_LLM = True
        try:
            # 1) LLM vetoes (OBSERVE at 25400 gamma pin) -> EVEN 96% Fast-Track MUST be cancelled!
            llm_veto = {
                "action": "OBSERVE",
                "direction": "NEUTRAL",
                "setup": "NO_EDGE_WAIT",
                "symbol": "",
                "lots": 0,
                "confidence": 85,
                "provider": "freemodel",
                "reason": "Expiry pin 25400 gamma wall, overhead call wall",
                "risk_controls": {"execution_authorized": False, "max_lots_permitted": 0, "block_reasons": []},
            }
            brain.llm_client.get_decision = AsyncMock(return_value=llm_veto)
            dec_v, used_v, _, _ = await brain._resolve_fasttrack_with_llm(
                fast_cand, "sys", "{}", session_ctx=ctx, server_factor_audit={}, req_spots=spots
            )
            self.assertTrue(used_v)
            self.assertEqual(dec_v["action"], "OBSERVE")
            self.assertEqual(dec_v["blocked_action"], "ENTER_CALL")
            self.assertFalse(dec_v["risk_controls"]["execution_authorized"])
            self.assertIn("RESPECT_LLM_VETO", dec_v["risk_controls"]["block_reasons"])

            # 2) LLM opposes direction (ENTER_PUT vs Fast-Track ENTER_CALL) -> ALSO vetoed!
            llm_opp = {
                "action": "ENTER_PUT",
                "direction": "BEARISH",
                "setup": "FAILED_AUCTION_REVERSAL",
                "symbol": "OPT:NIFTY:25500PE",
                "lots": 1,
                "confidence": 92,
                "provider": "tokenrouter",
                "reason": "Top rejection",
                "risk_controls": {"execution_authorized": True, "max_lots_permitted": 1, "block_reasons": []},
            }
            brain.llm_client.get_decision = AsyncMock(return_value=llm_opp)
            dec_o, used_o, _, _ = await brain._resolve_fasttrack_with_llm(
                fast_cand, "sys", "{}", session_ctx=ctx, server_factor_audit={}, req_spots=spots
            )
            self.assertTrue(used_o)
            self.assertFalse(dec_o["risk_controls"]["execution_authorized"])
            self.assertIn("RESPECT_LLM_VETO", dec_o["risk_controls"]["block_reasons"])

            # 3) LLM timeout / unavailable (returns None) -> holds without blind execution
            brain.llm_client.get_decision = AsyncMock(return_value=None)
            dec_t, used_t, _, _ = await brain._resolve_fasttrack_with_llm(
                fast_cand, "sys", "{}", session_ctx=ctx, server_factor_audit={}, req_spots=spots
            )
            self.assertTrue(used_t)
            self.assertEqual(dec_t["action"], "OBSERVE")
            self.assertEqual(dec_t["symbol"], "")
            self.assertFalse(dec_t["risk_controls"]["execution_authorized"])
            self.assertIn("AWAITING_LLM_CONFIRMATION", dec_t["risk_controls"]["block_reasons"])

            # 4) LLM explicitly confirms ENTER_CALL -> allowed to proceed!
            llm_ok = {
                "action": "ENTER_CALL",
                "direction": "BULLISH",
                "setup": "SQUEEZE_WRITER_UNWIND",
                "symbol": "OPT:NIFTY:25300CE",
                "instrument": "NIFTY50",
                "lots": 1,
                "confidence": 93,
                "provider": "freemodel",
                "reason": "Clean 5m acceptance above ORB_HIGH & PDH with active writer unwind",
                "risk_controls": {"execution_authorized": True, "max_lots_permitted": 1, "block_reasons": []},
            }
            brain.llm_client.get_decision = AsyncMock(return_value=llm_ok)
            dec_ok, used_ok, req_ts_ok, req_sp_ok = await brain._resolve_fasttrack_with_llm(
                fast_cand, "sys", "{}", session_ctx=ctx, server_factor_audit={}, req_spots=spots
            )
            self.assertTrue(used_ok)
            self.assertGreater(req_ts_ok, 0.0)
            self.assertEqual(req_sp_ok, spots)
            self.assertEqual(dec_ok["action"], "ENTER_CALL")
            self.assertTrue(dec_ok["risk_controls"]["execution_authorized"])

            # 5) Legacy opt-out flag QUANT_FASTTRACK_REQUIRE_LLM=False allows >=92% bypass
            settings.QUANT_FASTTRACK_REQUIRE_LLM = False
            dec_byp, used_byp, _, _ = await brain._resolve_fasttrack_with_llm(
                fast_cand, "sys", "{}", session_ctx=ctx, server_factor_audit={}, req_spots=spots
            )
            self.assertFalse(used_byp)
            self.assertEqual(dec_byp["action"], "ENTER_CALL")
            self.assertTrue(dec_byp.get("_log_fasttrack_exec"))
        finally:
            settings.QUANT_FASTTRACK_REQUIRE_LLM = prev_req_llm


if __name__ == "__main__":
    unittest.main()
