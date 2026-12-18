import sys
import os
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.config import settings
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager


def _make_dec18_squeeze_decision(
    *,
    orb_state: str = "INSIDE_ORB",
    runway: float = -37.3,
    mom_5m: float = 22.0,
    mom_15m: float = 71.2,
    adx: float = 15.4,
    dcvd: int = 7292,
    net_align: float = 66.7,
    entry_conf: float = 91.0,
    market_time: str = "09:55:38",
):
    return {
        "decision_id": "DEC_TEST_18_SQ",
        "action": "ENTER_CALL",
        "direction": "BULLISH",
        "setup": "SQUEEZE_WRITER_UNWIND",
        "symbol": "OPT:NIFTY:25600CE",
        "instrument": "NIFTY50",
        "lots": 1,
        "confidence": entry_conf,
        "entry_confidence": entry_conf,
        "factor_audit": {
            "summary_metrics": {
                "total_factors_evaluated": 32,
                "net_alignment_pct": net_align,
                "dominant_bias": "BULLISH",
            }
        },
        "_session_ctx": {
            "is_market_open": True,
            "market_time": market_time,
            "minutes_since_open": 40,
        },
        "_short_term": {
            "orb_state": orb_state,
            "or_width_pts": 157.7,
            "runway_to_vwap_pts": runway,
            "momentum_5m_pts": mom_5m,
            "momentum_15m_pts": mom_15m,
            "adx14_5m": adx,
            "ema_cross_5m": "BULLISH",
            "ema9_5m": 25620.0,
            "ema21_5m": 25595.0,
            "atr_5m_pts": 20.0,
            "market_structure": "HH_HL_UPTREND",
            "short_term_regime": "BULLISH_IMPULSE",
        },
        "_bn_short_term": {
            "momentum_5m_pts": 25.0,
            "momentum_15m_pts": 48.0,
            "ema_cross_5m": "BULLISH",
        },
        "_quant_intel": {
            "oi_unwind_signal": "CALL_WRITERS_UNWINDING",
            "seller_trap_risk": "LOW",
            "gamma_regime": "NEUTRAL_GAMMA",
            "pin_risk": "LOW",
            "hw_momentum_15m_pct": 0.35,
        },
        "_orderflow": {
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": dcvd * 3,
            "nifty_cvd_zscore": 1.45,
        },
    }


def _make_dec18_pullback_decision(
    *,
    dcvd: int = 1320,
    cvd_z: float = 0.45,
    hw_mom_15m: float = 0.18,
    bn_m5: float = 15.0,
    bn_m15: float = 30.0,
    adx: float = 15.8,
    market_time: str = "13:41:00",
    orb_state: str = "ABOVE_ORB_HIGH",
    runway: float = -28.0,
):
    return {
        "decision_id": "DEC_TEST_18_PB",
        "action": "ENTER_CALL",
        "direction": "BULLISH",
        "setup": "TREND_PULLBACK_TO_VALUE",
        "symbol": "OPT:NIFTY:25650CE",
        "instrument": "NIFTY50",
        "lots": 1,
        "confidence": 93,
        "entry_confidence": 93,
        "factor_audit": {
            "summary_metrics": {
                "total_factors_evaluated": 32,
                "net_alignment_pct": 78.0,
                "dominant_bias": "BULLISH",
            }
        },
        "_session_ctx": {
            "is_market_open": True,
            "market_time": market_time,
            "minutes_since_open": 266,
        },
        "_short_term": {
            "orb_state": orb_state,
            "or_width_pts": 82.0,
            "runway_to_vwap_pts": runway,
            "momentum_5m_pts": 12.0,
            "momentum_15m_pts": 24.0,
            "adx14_5m": adx,
            "ema_cross_5m": "BULLISH",
            "ema9_5m": 25660.0,
            "ema21_5m": 25642.0,
            "atr_5m_pts": 18.0,
            "market_structure": "HH_HL_UPTREND",
            "short_term_regime": "BULLISH_IMPULSE",
            "pullback_curl_signal": "BULLISH_PULLBACK_CURL",
            "bars_5m_count": 30,
        },
        "_bn_short_term": {
            "momentum_5m_pts": bn_m5,
            "momentum_15m_pts": bn_m15,
            "ema_cross_5m": "BULLISH",
        },
        "_quant_intel": {
            "oi_unwind_signal": "NONE",
            "seller_trap_risk": "LOW",
            "gamma_regime": "NEUTRAL_GAMMA",
            "pin_risk": "LOW",
            "hw_momentum_15m_pct": hw_mom_15m,
            "ce_oi_shift_15m": -100_000,
            "pe_oi_shift_15m": 1_500_000,
        },
        "_orderflow": {
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": dcvd * 3,
            "nifty_cvd_zscore": cvd_z,
        },
    }


class TestDec18Regressions(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.rm = RiskManager()
        self.rm.mode = "PAPER"

    async def test_dec18_0955_squeeze_writer_unwind_inside_wide_or_and_adx15_4_passes(self):
        decision = _make_dec18_squeeze_decision()
        with patch.object(settings, "AI_FACTOR_VETO", False):
            # Static helper check
            self.assertTrue(
                RiskManager.is_verified_squeeze_breakout(
                    is_call=True,
                    is_put=False,
                    orb_state="INSIDE_ORB",
                    mom_5m_signed=22.0,
                    mom_15m_signed=71.2,
                    dcvd=7292,
                    has_cvd=True,
                    qi=decision["_quant_intel"],
                    entry_conf=91.0,
                    net_align=66.7,
                    total_eval=32,
                    idx_scale_v=1.0,
                    runway=-37.3,
                    factor_veto=False,
                )
            )
            res = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", decision)
            self.assertIsNone(res, f"Expected Dec 18 09:55 squeeze setup to pass, got {res}")

    async def test_dec18_squeeze_negative_controls_preserved(self):
        # 1. With AI_FACTOR_VETO=True and 66.7% alignment, squeeze helper rejects
        self.assertFalse(
            RiskManager.is_verified_squeeze_breakout(
                is_call=True,
                is_put=False,
                orb_state="INSIDE_ORB",
                mom_5m_signed=22.0,
                mom_15m_signed=71.2,
                dcvd=7292,
                has_cvd=True,
                qi={"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "seller_trap_risk": "LOW"},
                entry_conf=91.0,
                net_align=66.7,
                total_eval=32,
                idx_scale_v=1.0,
                runway=-37.3,
                factor_veto=True,
            )
        )

        # 2. INSIDE_ORB with insufficient VWAP runway (-8.0) fails squeeze & hits ORB/ADX chop guard
        weak_vwap = _make_dec18_squeeze_decision(runway=-8.0, mom_15m=18.0)
        with patch.object(settings, "AI_FACTOR_VETO", False):
            res_weak = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", weak_vwap)
            self.assertIsNotNone(res_weak)

        # 3. Normal 10:41 chop (ADX 11.8, INSIDE_ORB, no writer unwind) remains blocked
        chop_dec = _make_dec18_squeeze_decision(adx=11.8, dcvd=2100)
        chop_dec["setup"] = "TREND_PULLBACK_TO_VALUE"
        chop_dec["_quant_intel"]["oi_unwind_signal"] = "NONE"
        with patch.object(settings, "AI_FACTOR_VETO", False):
            res_chop = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", chop_dec)
            self.assertEqual(res_chop, "LOW_TREND_ADX:CHOP_GUARD")

    async def test_dec18_1340_trend_pullback_multi_pillar_flow_and_adx15_8_passes(self):
        # Case A: dcvd=1320 (between 1200 and 1500) + adx=15.8 outside lunch chop
        dec_a = _make_dec18_pullback_decision(dcvd=1320, adx=15.8, market_time="13:41:00")
        with patch.object(settings, "AI_FACTOR_VETO", False):
            res_a = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25650CE", dec_a)
            self.assertIsNone(res_a, f"Expected Dec 18 13:41 pullback (dcvd=1320, adx=15.8) to pass, got {res_a}")

        # Case B: multi-pillar flow (dcvd=450 >= 0 + cvd_z=0.35 + hw_mom_15m=0.18 + bn/oi confirm)
        dec_b = _make_dec18_pullback_decision(dcvd=450, cvd_z=0.35, hw_mom_15m=0.18, adx=15.8, market_time="13:42:00")
        with patch.object(settings, "AI_FACTOR_VETO", False):
            res_b = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25650CE", dec_b)
            self.assertIsNone(res_b, f"Expected multi-pillar flow pullback to pass, got {res_b}")

        # Synchronized check with evaluate_quant_alpha on identical market state
        qa_state = {
            "market_time": "13:42:00",
            "session_context": {
                "is_market_open": True,
                "market_time": "13:42:00",
                "minutes_since_open": 267,
            },
            "indices": {
                "NIFTY50": {
                    "ltp": 25668.0,
                    "spot_eq_vwap": 25640.0,
                    "short_term": dec_b["_short_term"],
                },
                "BANKNIFTY": {
                    "ltp": 63700.0,
                    "spot_eq_vwap": 63650.0,
                    "short_term": dec_b["_bn_short_term"],
                },
                "INDIAVIX": {"ltp": 14.5, "pct_change": -1.2},
            },
            "quant_intel": dec_b["_quant_intel"],
            "orderflow": dec_b["_orderflow"],
            "options_data": {"PCR": 1.15},
            "expiry_context": {"dte_nifty": 3},
        }
        q_sig = evaluate_quant_alpha(qa_state, "NIFTY50")
        self.assertEqual(q_sig.get("playbook"), "TREND_PULLBACK_TO_VALUE")
        self.assertEqual(q_sig.get("recommended_action"), "ENTER_CALL")

    async def test_dec18_pullback_negative_controls_preserved(self):
        # 1. Negative tape must stay SNIPER_CVD_UNCONFIRMED
        neg_dec = _make_dec18_pullback_decision(dcvd=-500)
        res_neg = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25650CE", neg_dec)
        self.assertEqual(res_neg, "SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE")

        # 2. Soft tape (dcvd=450) without heavyweight confirmation stays blocked
        weak_hw = _make_dec18_pullback_decision(dcvd=450, hw_mom_15m=0.02)
        res_hw = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25650CE", weak_hw)
        self.assertEqual(res_hw, "SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE")

        # 3. Same low-ADX pullback during 12:15 lunch chop stays blocked
        lunch_dec = _make_dec18_pullback_decision(dcvd=1320, adx=15.8, market_time="12:15:00")
        res_lunch = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25650CE", lunch_dec)
        self.assertEqual(res_lunch, "LOW_TREND_ADX:CHOP_GUARD")

    async def _run_exit_eval(self, *, avg: float, highest: float, ltp: float, init_sl_dist: float = 18.0, struct_stop: float = 25645.0):
        pos = {
            "net_qty": 65,
            "avg_price": avg,
            "highest_price": highest,
            "lowest_price": avg - 4.0,
            "entry_time": time.time() - 420.0,
            "initial_sl_dist": init_sl_dist,
            "structural_index_stop": struct_stop,
            "take_profit": avg + 45.0,
        }
        full_state = {
            "indices": {
                "NIFTY50": {
                    "ltp": struct_stop + 45.0,
                    "short_term": {"atr_5m_pts": 18.0, "ema9_5m": struct_stop + 35.0},
                }
            }
        }
        fake_redis = MagicMock()
        fake_redis.get = AsyncMock(return_value=None)

        async def _fake_get_json(key):
            if key == "FULL_MARKET_STATE":
                return full_state
            if str(key).startswith("GREEKS:"):
                return {"delta": 0.55}
            return None

        self.rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": ltp, "timestamp": time.time()})
        self.rm._is_symbol_expiry_dte = AsyncMock(return_value=False)

        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_json), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res = await self.rm._evaluate_position_risk_rules(
                {"OPT:NIFTY:25650CE": pos},
                {"is_market_open": True, "market_time": "14:10:00", "square_off_window": False},
            )
        return res, pos

    async def test_dec18_stage2_intermediate_profit_step_lock_and_tightened_runner(self):
        # Trade #2 replay: avg=183.54, peak=207.50 (+23.96pt) -> Stage-2 floor = 193.60
        res2, pos2 = await self._run_exit_eval(avg=183.54, highest=207.50, ltp=192.0, init_sl_dist=18.0)
        self.assertIsNotNone(res2)
        self.assertIn("Dynamic Profit-Lock SL Hit", res2["reason"])
        self.assertAlmostEqual(pos2["trailing_sl"], 193.60, places=2)
        self.assertGreater(pos2["stop_loss"], 193.5)

        # Trade #5 replay: avg=195.44, peak=221.80 (+26.36pt) -> Stage-2 floor = 206.51
        res5, pos5 = await self._run_exit_eval(avg=195.44, highest=221.80, ltp=205.0, init_sl_dist=18.0)
        self.assertIsNotNone(res5)
        self.assertIn("Dynamic Profit-Lock SL Hit", res5["reason"])
        self.assertAlmostEqual(pos5["trailing_sl"], 206.51, places=2)

        # Mid-runner swing below 2.2R (avg=195.44, peak=226.00 +30.56pt): Stage-2 protects 42% (208.28) instead of old +6pt BE!
        res_mid, pos_mid = await self._run_exit_eval(avg=195.44, highest=226.00, ltp=207.50, init_sl_dist=18.0)
        self.assertIsNotNone(res_mid)
        self.assertIn("Dynamic Profit-Lock SL Hit", res_mid["reason"])
        self.assertAlmostEqual(pos_mid["trailing_sl"], 208.28, places=2)

        # Tightened Stage-3 structural runner (>=2.2R): avg=195.44, peak=236.00 (+40.56pt) tightens trail to 8.42 (227.58) -> Trailing SL Hit
        res_run, pos_run = await self._run_exit_eval(avg=195.44, highest=236.00, ltp=214.00, init_sl_dist=18.0)
        self.assertIsNotNone(res_run)
        self.assertIn("Trailing SL Hit", res_run["reason"])
        self.assertAlmostEqual(pos_run["trailing_sl"], 227.58, places=2)

        # Negative control: +19.0pt peak stays Stage-1 Breakeven Cost-Lock (+6.0 -> 131.0), NOT Stage-2
        res_be, pos_be = await self._run_exit_eval(avg=125.0, highest=144.0, ltp=129.0, init_sl_dist=18.0, struct_stop=25980.0)
        self.assertIsNotNone(res_be)
        self.assertIn("Breakeven Cost-Lock", res_be["reason"])
        self.assertAlmostEqual(pos_be["trailing_sl"], 131.0, places=2)


if __name__ == "__main__":
    unittest.main()
