import os
import sys
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.config import settings
from strategy_engine.brain import StrategyBrain
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import (
    compute_institutional_quant_intel,
    compute_realized_volatility_pct,
    compute_short_term_technicals,
)


def _synthetic_1m_bars(count: int = 40, base_px: float = 25800.0, step_wave: float = 6.0):
    t0 = 1797651900  # 09:15 IST baseline
    bars = []
    px = base_px
    for i in range(count):
        delta = step_wave if (i % 2 == 0) else -step_wave
        nxt = px + delta
        bars.append(
            {
                "timestamp": t0 + (i * 60),
                "open": round(px, 2),
                "high": round(max(px, nxt) + 2.0, 2),
                "low": round(min(px, nxt) - 2.0, 2),
                "close": round(nxt, 2),
                "volume": 10000,
            }
        )
        px = nxt
    return bars


def _base_alpha_state(
    *,
    spot: float = 25840.0,
    vwap: float = 25800.0,
    mom5: float = 14.0,
    mom15: float = 24.0,
    adx: float = 23.0,
    dcvd: int = 2400,
    orb_state: str = "ABOVE_ORB_HIGH",
    ema9: float = 25828.0,
    ema21: float = 25810.0,
    mkt_struct: str = "HH_HL_UPTREND",
    extra_qi: dict | None = None,
    extra_opt: dict | None = None,
    extra_st: dict | None = None,
):
    st = {
        "momentum_5m_pts": mom5,
        "momentum_15m_pts": mom15,
        "adx14_5m": adx,
        "rsi14_5m": 58.0,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema9_dist_pts": round(spot - ema9, 2),
        "ema21_dist_pts": round(spot - ema21, 2),
        "ema9_slope_pts": 4.0 if mom5 >= 0 else -4.0,
        "ema_cross_5m": "BULLISH" if ema9 >= ema21 else "BEARISH",
        "atr_5m_pts": 20.0,
        "market_structure": mkt_struct,
        "orb_state": orb_state,
        "or_width_pts": 75.0,
        "runway_to_vwap_pts": round(vwap - spot, 2),
        "bounce_from_day_low_pts": 45.0,
        "drop_from_day_high_pts": 15.0,
        "bounce_from_30m_low_pts": 40.0,
        "drop_from_30m_high_pts": 15.0,
        "pullback_curl_signal": "BULLISH_PULLBACK_CURL" if mom5 >= 0 else "BEARISH_PULLBACK_CURL",
        "bars_5m_count": 28,
    }
    if extra_st:
        st.update(extra_st)

    qi = {
        "gamma_regime": "NEUTRAL_GAMMA",
        "pin_risk": "LOW",
        "seller_trap_risk": "LOW",
        "oi_unwind_signal": "NONE",
        "oi_flow_bias": "BALANCED_FLOW",
        "hw_momentum_15m_pct": 0.20 if mom5 >= 0 else -0.20,
        "ce_oi_shift_15m": 0,
        "pe_oi_shift_15m": 0,
    }
    if extra_qi:
        qi.update(extra_qi)

    opt = {"PCR": 1.1}
    if extra_opt:
        opt.update(extra_opt)

    return {
        "market_time": "11:00:00",
        "session_context": {
            "is_market_open": True,
            "new_entries_allowed": True,
            "market_time": "11:00:00",
            "minutes_since_open": 105,
        },
        "indices": {
            "NIFTY50": {
                "ltp": spot,
                "spot_eq_vwap": vwap,
                "open": vwap,
                "prev_close": vwap,
                "short_term": st,
            },
            "BANKNIFTY": {
                "ltp": 63800.0,
                "spot_eq_vwap": 63720.0 if mom5 >= 0 else 63880.0,
                "short_term": {
                    "momentum_5m_pts": 18.0 if mom5 >= 0 else -18.0,
                    "momentum_15m_pts": 32.0 if mom5 >= 0 else -32.0,
                    "ema_cross_5m": "BULLISH" if mom5 >= 0 else "BEARISH",
                },
            },
            "INDIAVIX": {"ltp": 14.5, "pct_change": -0.8},
        },
        "quant_intel": qi,
        "orderflow": {
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": dcvd * 3,
            "nifty_cvd_zscore": 0.65 if dcvd >= 0 else -0.65,
        },
        "options_data": opt,
        "expiry_context": {"dte_nifty": 3.0},
    }


class TestVolatilityConvexitySync(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.rm = RiskManager()
        self.rm.mode = "PAPER"

    def test_realized_vol_and_iv_to_rv_classification(self):
        bars = _synthetic_1m_bars(count=45, base_px=25800.0, step_wave=5.0)
        rv15 = compute_realized_volatility_pct(bars, window_bars=15)
        rv60 = compute_realized_volatility_pct(bars, window_bars=60)
        self.assertIsNotNone(rv15)
        self.assertIsNotNone(rv60)
        self.assertGreater(rv15, 5.0)

        st_tech = compute_short_term_technicals(bars, spot=25805.0, vwap=25800.0, is_open=True)
        self.assertIsNotNone(st_tech.get("rv_15m_pct"))
        self.assertIsNotNone(st_tech.get("rv_60m_pct"))

        # Underpriced convexity: IV 11.0 vs RV 18.0 -> UNDERPRICED_CONVEXITY
        s_cheap = _base_alpha_state(
            extra_st={"rv_15m_pct": 18.0, "rv_60m_pct": 18.0},
            extra_opt={
                "NIFTY_CALL_GAMMA_WALL": 26000.0,
                "NIFTY_PUT_GAMMA_WALL": 25600.0,
                "NIFTY_ZERO_GAMMA": 25800.0,
                "chain": {
                    "NIFTY": {
                        "25850CE": {"ltp": 90.0, "iv": 11.0, "delta_oi": 100000},
                        "25850PE": {"ltp": 92.0, "iv": 11.2, "delta_oi": 120000},
                    }
                },
            },
        )
        qi_cheap = compute_institutional_quant_intel(s_cheap)
        self.assertEqual(qi_cheap["vol_regime"], "UNDERPRICED_CONVEXITY")
        self.assertLess(qi_cheap["iv_to_rv_ratio"], 0.95)
        self.assertEqual(qi_cheap["zero_gamma_side"], "ABOVE_ZERO_GAMMA")
        self.assertEqual(qi_cheap["call_gamma_wall"], 26000.0)

        # Overpriced IV Crush: IV 22.0 vs RV 13.0 + delta_iv_5m=-1.5 -> OVERPRICED_IV_CRUSH
        s_crush = _base_alpha_state(
            extra_st={"rv_15m_pct": 13.0, "rv_60m_pct": 13.0},
            extra_opt={
                "NIFTY_DELTA_IV_5M": -1.5,
                "chain": {
                    "NIFTY": {
                        "25850CE": {"ltp": 140.0, "iv": 22.0, "delta_oi": 100000},
                        "25850PE": {"ltp": 142.0, "iv": 22.4, "delta_oi": 120000},
                    }
                },
            },
        )
        qi_crush = compute_institutional_quant_intel(s_crush)
        self.assertEqual(qi_crush["vol_regime"], "OVERPRICED_IV_CRUSH")
        self.assertGreaterEqual(qi_crush["iv_to_rv_ratio"], 1.30)

    async def test_iv_crush_vol_drag_and_gamma_wall_sync_between_alpha_and_risk(self):
        # 1. OVERPRICED_IV_CRUSH blocks both QuantAlpha and RiskManager
        s_crush = _base_alpha_state(
            mom5=12.0,
            mom15=22.0,
            extra_qi={"vol_regime": "OVERPRICED_IV_CRUSH", "iv_to_rv_ratio": 1.45},
            extra_opt={"NIFTY_DELTA_IV_5M": -1.4},
        )
        qa_crush = evaluate_quant_alpha(s_crush, "NIFTY50")
        self.assertEqual(qa_crush["recommended_action"], "OBSERVE")
        self.assertIn("IV_CRUSH_OVERPRICED_BLOCK", qa_crush["evidence"])

        dec_crush = {
            "action": "ENTER_CALL",
            "symbol": "OPT:NIFTY:25750CE",
            "confidence": 93,
            "entry_confidence": 93,
            "_short_term": s_crush["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": s_crush["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": s_crush["quant_intel"],
            "_orderflow": s_crush["orderflow"],
        }
        rm_crush = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25750CE", dec_crush)
        self.assertEqual(rm_crush, "IV_CRUSH_OVERPRICED_ENTRY:WAIT_DEF")

        # 2. HIGH_VAR_WHIPSAW_DRAG blocks both QuantAlpha and RiskManager
        s_drag = _base_alpha_state(
            mom5=10.0,
            mom15=15.0,
            adx=16.0,
            extra_qi={"vol_regime": "HIGH_VAR_WHIPSAW_DRAG", "iv_to_rv_ratio": 0.90},
        )
        qa_drag = evaluate_quant_alpha(s_drag, "NIFTY50")
        self.assertEqual(qa_drag["recommended_action"], "OBSERVE")
        self.assertIn("VOL_DRAG_WHIPSAW_BLOCK", qa_drag["evidence"])

        dec_drag = dict(dec_crush, _quant_intel=s_drag["quant_intel"])
        rm_drag = await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25750CE", dec_drag)
        self.assertEqual(rm_drag, "VOL_DRAG_WHIPSAW_CHOP:WAIT_DRIFT")

        # 3. Intact call_gamma_wall 10 pts above spot blocks in BOTH QuantAlpha & validate_pretrade_rr_and_runway
        s_wall = _base_alpha_state(
            spot=25840.0,
            extra_qi={"call_gamma_wall": 25850.0, "oi_unwind_signal": "NONE"},
        )
        qa_wall = evaluate_quant_alpha(s_wall, "NIFTY50")
        self.assertEqual(qa_wall["recommended_action"], "OBSERVE")
        self.assertIn("GAMMA_WALL_CAP:25850", qa_wall["evidence"])

        rm_wall = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_CALL",
            est_px=180.0,
            est_sl_pts=18.0,
            ai_sl_val=162.0,
            ai_tp_val=215.0,
            ai_strike_matched=True,
            has_struct_stop=False,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25840.0,
            atr_entry=20.0,
            idx_scale=1.0,
            qi=s_wall["quant_intel"],
            squeeze_unwind_ok=False,
        )
        self.assertIsNotNone(rm_wall)
        self.assertIn("OI_WALL_RUNWAY_CAPPED:CE_25850", rm_wall)

    async def test_top_and_bottom_reversal_capture_with_envelope_basis_and_wing_iv(self):
        # Bearish Top Reversal at session_upper/call_gamma_wall with parity basis flip & wing IV divergence
        s_top = _base_alpha_state(
            spot=25940.0,
            vwap=25880.0,
            mom5=-16.0,
            mom15=-20.0,
            adx=22.0,
            dcvd=-2600,
            orb_state="ABOVE_ORB_HIGH",
            ema9=25945.0,
            ema21=25930.0,
            mkt_struct="BEARISH_CHOCH",
            extra_st={
                "bounce_from_day_low_pts": 150.0,
                "drop_from_day_high_pts": 32.0,
                "drop_from_30m_high_pts": 32.0,
                "bounce_from_30m_low_pts": 120.0,
                "exhaustion_ratio": 0.42,
                "momentum_deceleration": "BEAR_DECEL_TOP",
            },
            extra_qi={
                "session_upper": 25948.0,
                "call_gamma_wall": 25950.0,
                "envelope_position": "AT_EXPECTED_UPPER",
                "synthetic_basis_5m": -6.0,
                "delta_ce_iv_5m": -0.8,
                "delta_iv_skew_5m": 0.7,
                "hw_momentum_15m_pct": -0.18,
            },
        )
        q_top = evaluate_quant_alpha(s_top, "NIFTY50")
        self.assertEqual(q_top["playbook"], "FAILED_AUCTION_REVERSAL")
        self.assertEqual(q_top["recommended_action"], "ENTER_PUT")
        self.assertEqual(q_top["reversal_detected"], "BEARISH_TOP_REVERSAL")
        self.assertIn("TOP_ENVELOPE_WALL", q_top["evidence"])
        self.assertIn("TOP_WING_IV_DIVERGE", q_top["evidence"])

        dec_top = {
            "action": "ENTER_PUT",
            "setup": "REVERSAL_TOP_FADE_PUT",
            "symbol": "OPT:NIFTY:26050PE",
            "confidence": q_top["signal_confidence"],
            "entry_confidence": q_top["signal_confidence"],
            "_short_term": s_top["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": s_top["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": s_top["quant_intel"],
            "_quant_signal": q_top,
            "_orderflow": s_top["orderflow"],
        }
        with patch.object(settings, "AI_FACTOR_VETO", False):
            self.assertIsNone(await self.rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:26050PE", dec_top))

        # Bullish Bottom Reversal at session_lower/put_gamma_wall
        s_bot = _base_alpha_state(
            spot=25660.0,
            vwap=25720.0,
            mom5=16.0,
            mom15=20.0,
            adx=22.0,
            dcvd=2600,
            orb_state="BELOW_ORB_LOW",
            ema9=25655.0,
            ema21=25670.0,
            mkt_struct="BULLISH_CHOCH",
            extra_st={
                "drop_from_day_high_pts": 150.0,
                "bounce_from_day_low_pts": 32.0,
                "bounce_from_30m_low_pts": 32.0,
                "drop_from_30m_high_pts": 120.0,
                "exhaustion_ratio": 0.42,
                "momentum_deceleration": "BULL_DECEL_BOTTOM",
            },
            extra_qi={
                "session_lower": 25652.0,
                "put_gamma_wall": 25650.0,
                "envelope_position": "AT_EXPECTED_LOWER",
                "synthetic_basis_5m": 6.0,
                "delta_pe_iv_5m": -0.9,
                "delta_iv_skew_5m": -0.7,
                "hw_momentum_15m_pct": 0.18,
            },
        )
        q_bot = evaluate_quant_alpha(s_bot, "NIFTY50")
        self.assertEqual(q_bot["playbook"], "FAILED_AUCTION_REVERSAL")
        self.assertEqual(q_bot["recommended_action"], "ENTER_CALL")
        self.assertEqual(q_bot["reversal_detected"], "BULLISH_BOTTOM_REVERSAL")
        self.assertIn("BOT_ENVELOPE_WALL", q_bot["evidence"])
        self.assertIn("BOT_WING_IV_DIVERGE", q_bot["evidence"])

        dec_bot = {
            "action": "ENTER_CALL",
            "setup": "REVERSAL_BOTTOM_FADE_CALL",
            "symbol": "OPT:NIFTY:25550CE",
            "confidence": q_bot["signal_confidence"],
            "entry_confidence": q_bot["signal_confidence"],
            "_short_term": s_bot["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": s_bot["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": s_bot["quant_intel"],
            "_quant_signal": q_bot,
            "_orderflow": s_bot["orderflow"],
        }
        with patch.object(settings, "AI_FACTOR_VETO", False):
            self.assertIsNone(await self.rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25550CE", dec_bot))

    def test_gamma_theta_breakeven_convexity_strike_and_sell_vol_shield(self):
        # 1. Ito Gamma-Theta 30m breakeven formula check
        be_30m = RiskManager.compute_gamma_theta_breakeven_pts(gamma=0.00096, theta=-23.62, hold_mins=30.0)
        self.assertIsNotNone(be_30m)
        self.assertAlmostEqual(be_30m, 32.02, places=1)

        # 2. Convexity strike preference in SHORT_GAMMA_ACCELERATOR with cheap IV/RV
        chain = {
            "25750CE": {"ltp": 190.0, "bid": 189.0, "ask": 190.5},
            "25800CE": {"ltp": 148.0, "bid": 147.0, "ask": 148.5},
        }
        sym_deep = RiskManager.select_optimal_itm_symbol(
            spot_px=25840.0, opt_side="CE", chain=chain, idx_key="NIFTY", prefer_convexity=False
        )
        sym_conv = RiskManager.select_optimal_itm_symbol(
            spot_px=25840.0, opt_side="CE", chain=chain, idx_key="NIFTY", prefer_convexity=True
        )
        self.assertEqual(sym_deep, "OPT:NIFTY:25750CE")
        self.assertEqual(sym_conv, "OPT:NIFTY:25800CE")

        # Brain FastTrack matches prefer_convexity automatically under SHORT_GAMMA_ACCELERATOR + IV/RV <= 1.05
        brain = StrategyBrain()
        ft_state = _base_alpha_state(
            spot=25840.0,
            extra_qi={"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "iv_to_rv_ratio": 0.90},
        )
        ft_state["options_data"]["chain"] = {"NIFTY": chain}
        q_ft = evaluate_quant_alpha(ft_state, "NIFTY50")
        ft_state["quant_signal"] = q_ft
        dec_ft = brain._build_quant_fasttrack_decision(
            ft_state,
            session_ctx=ft_state["session_context"],
            server_factor_audit={"summary_metrics": {"total_factors_evaluated": 32}},
        )
        self.assertIsNotNone(dec_ft)
        self.assertEqual(dec_ft["symbol"], "OPT:NIFTY:25800CE")

        # 3. Future Option Selling vol-edge shield
        self.assertIsNotNone(
            RiskManager.evaluate_option_selling_vol_edge({"vol_regime": "UNDERPRICED_CONVEXITY", "iv_to_rv_ratio": 0.85})
        )
        self.assertIsNotNone(
            RiskManager.evaluate_option_selling_vol_edge({"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "iv_to_rv_ratio": 1.05})
        )
        self.assertIsNone(
            RiskManager.evaluate_option_selling_vol_edge({"gamma_regime": "LONG_GAMMA_PIN", "vol_regime": "OVERPRICED_IV_CRUSH", "iv_to_rv_ratio": 1.35})
        )


if __name__ == "__main__":
    unittest.main()
