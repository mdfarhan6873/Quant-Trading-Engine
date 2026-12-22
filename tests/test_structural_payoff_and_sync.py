import importlib
import os
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from core.config import settings
from strategy_engine.brain import StrategyBrain
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager


def _make_state(
    *,
    spot: float = 25380.0,
    vwap: float = 25450.0,
    ema9: float = 25405.0,
    ema21: float = 25430.0,
    ema_cross: str = "BEARISH",
    mkt_struct: str = "LH_LL_DOWNTREND",
    orb_state: str = "BELOW_ORB_LOW",
    mom5: float = -18.0,
    mom15: float = -28.0,
    adx: float = 28.0,
    dte_nifty: float = 0.005,
    dte_banknifty: float = 6.9,
    cvd_1m: int = -3200,
    cvd_3m: int = -9000,
    bn_cvd_1m: int = -400,
    bn_cvd_3m: int = -1200,
    bn_cvd_z: float = -0.35,
    hw_mom15: float = -0.15,
    extra_qi: dict | None = None,
    extra_st: dict | None = None,
) -> dict:
    qi = {
        "oi_unwind_signal": "NONE",
        "oi_flow_bias": "BALANCED_FLOW",
        "gamma_regime": "SHORT_GAMMA_ACCELERATOR",
        "pin_risk": "LOW",
        "seller_trap_risk": "LOW",
        "breakout_momentum_override": "NONE",
        "atm_ce_trend": "NEUTRAL",
        "atm_pe_trend": "NEUTRAL",
        "strike_vol_surge_ratio": 1.0,
        "premium_exhaustion_signal": "NONE",
        "smt_divergence": "NONE",
        "hw_momentum_5m_pct": -0.05,
        "hw_momentum_15m_pct": hw_mom15,
        "vol_regime": "NORMAL",
        "iv_to_rv_ratio": 0.95,
        "envelope_position": "INSIDE_ENVELOPE",
    }
    if extra_qi:
        qi.update(extra_qi)
    st = {
        "momentum_5m_pts": mom5,
        "momentum_15m_pts": mom15,
        "atr_5m_pts": 20.0,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema9_dist_pts": round(spot - ema9, 2),
        "ema_cross_5m": ema_cross,
        "adx14_5m": adx,
        "rsi14_5m": 42.0 if mom15 < 0 else 58.0,
        "market_structure": mkt_struct,
        "orb_state": orb_state,
        "gap_type": "BALANCED_OPEN",
        "drop_from_30m_high_pts": 45.0,
        "bounce_from_30m_low_pts": 12.0,
        "drop_from_day_high_pts": 180.0,
        "bounce_from_day_low_pts": 40.0,
        "late_call_chase": False,
        "late_put_chase": False,
        "or_width_pts": 160.7,
        "candle_pattern": "NONE",
        "candle_bias": "NEUTRAL",
        "momentum_deceleration": "NONE",
        "exhaustion_ratio": 1.0,
        "suggested_idx_stop_call": round(spot - 28.0, 2),
        "suggested_idx_stop_put": round(spot + 28.0, 2),
    }
    if extra_st:
        st.update(extra_st)
    bn_st = {
        "momentum_5m_pts": -55.0 if mom5 < 0 else 55.0,
        "momentum_15m_pts": -90.0 if mom15 < 0 else 90.0,
        "atr_5m_pts": 45.0,
        "ema9_5m": 62500.0,
        "ema21_5m": 62600.0,
        "ema9_dist_pts": -45.0 if mom5 < 0 else 45.0,
        "ema_cross_5m": ema_cross,
        "adx14_5m": adx,
        "rsi14_5m": 40.0 if mom5 < 0 else 60.0,
        "market_structure": mkt_struct,
        "orb_state": orb_state,
        "gap_type": "BALANCED_OPEN",
        "late_call_chase": False,
        "late_put_chase": False,
    }
    bn_ltp_val = 62420.0 if mom5 < 0 else 62650.0
    return {
        "market_time": "11:25:00",
        "session_context": {
            "is_market_open": True,
            "new_entries_allowed": True,
            "market_session": "MIDDAY_CONSOLIDATION",
            "minutes_since_open": 130,
            "market_time": "11:25:00",
            "trade_date": "2026-12-22",
        },
        "macro_embargo": {"embargo_active": False},
        "expiry_context": {"dte_nifty": dte_nifty, "dte_banknifty": dte_banknifty},
        "orderflow": {
            "delta_nifty_cvd_1m": cvd_1m,
            "delta_nifty_cvd_3m": cvd_3m,
            "delta_banknifty_cvd_1m": bn_cvd_1m,
            "delta_banknifty_cvd_3m": bn_cvd_3m,
            "banknifty_cvd_zscore": bn_cvd_z,
        },
        "quant_intel": qi,
        "indices": {
            "NIFTY50": {"ltp": spot, "spot_eq_vwap": vwap, "vwap": vwap, "short_term": st},
            "BANKNIFTY": {"ltp": bn_ltp_val, "spot_eq_vwap": 62550.0, "vwap": 62550.0, "short_term": bn_st},
            "INDIAVIX": {"ltp": 13.6, "pct_change": -0.5},
        },
        "options_data": {"chain": {}},
    }


class TestStructuralPayoffAndSync(unittest.IsolatedAsyncioTestCase):
    async def test_payoff_geometry_no_premature_choking_dec22_trade2_replay(self):
        rm = RiskManager(mode="PAPER")
        # Trade #2 replay: 25200CE @ 113.87, minor 135.50 peak (+21.63pt, 1.14R) followed by normal wiggle to 126.80
        pos = {
            "OPT:NIFTY:25200CE": {
                "net_qty": 65,
                "avg_price": 113.87,
                "highest_price": 135.50,
                "lowest_price": 106.0,
                "entry_time": time.time() - 420.0,
                "initial_sl_dist": 18.0,
                "structural_index_stop": 25285.0,
                "entry_spot": 25307.9,
            }
        }
        full_state = {
            "indices": {"NIFTY50": {"ltp": 25322.1, "short_term": {"atr_5m_pts": 18.0, "ema9_5m": 25305.0}}},
            "quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
        }
        fake_redis = MagicMock()
        fake_redis.get = AsyncMock(return_value=None)

        async def _fake_get_json(key):
            if key == "FULL_MARKET_STATE":
                return full_state
            if str(key).startswith("GREEKS:"):
                return {"delta": 0.65}
            return None

        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 126.80, "timestamp": time.time()})
        rm._is_symbol_expiry_dte = AsyncMock(return_value=True)

        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_json), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res = await rm._evaluate_position_risk_rules(
                pos,
                {"is_market_open": True, "market_time": "13:29:44", "square_off_window": False},
            )
        # Must lock Stage-1 BE (119.87) WITHOUT prematurely stopping out at Stage-2 127.52 during 126.80 pullback!
        self.assertIsNone(res)
        self.assertTrue(pos["OPT:NIFTY:25200CE"]["breakeven_locked"])
        self.assertAlmostEqual(pos["OPT:NIFTY:25200CE"]["trailing_sl"], 119.87, places=2)

    async def test_structural_sl_gives_expiry_option_real_support_room(self):
        # Dec 22 Trade #3 replay: 25250CE @ 93.57, spot=25335.5, swing support=25305 (30.5pt room).
        # Must allow full 22% disaster room (~20.59pt -> SL 72.98), NOT choke at 14.5% (79.99)!
        sl_dist, _ = RiskManager.compute_structural_hard_sl_dist(
            avg_price=93.57,
            delta=0.72,
            atr_5m_pts=18.0,
            tight_mode=True,
            structural_index_stop=25305.0,
            entry_spot=25335.5,
        )
        self.assertGreaterEqual(sl_dist, 20.0)
        hard_sl = round(93.57 - sl_dist, 2)
        self.assertLess(hard_sl, 78.0)

        rm = RiskManager(mode="PAPER")
        pos = {
            "OPT:NIFTY:25250CE": {
                "net_qty": 65,
                "avg_price": 93.57,
                "highest_price": 95.0,
                "lowest_price": 78.55,
                "entry_time": time.time() - 180.0,
                "initial_sl_dist": sl_dist,
                "structural_index_stop": 25305.0,
                "entry_spot": 25335.5,
            }
        }
        full_state = {
            "indices": {"NIFTY50": {"ltp": 25321.6, "short_term": {"atr_5m_pts": 18.0, "ema9_5m": 25315.0}}},
        }
        fake_redis = MagicMock()
        fake_redis.get = AsyncMock(return_value=None)

        async def _fake_get_json(key):
            if key == "FULL_MARKET_STATE":
                return full_state
            if str(key).startswith("GREEKS:"):
                return {"delta": 0.72}
            return None

        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 78.55, "timestamp": time.time()})
        rm._is_symbol_expiry_dte = AsyncMock(return_value=True)

        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_json), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res = await rm._evaluate_position_risk_rules(
                pos,
                {"is_market_open": True, "market_time": "13:38:56", "square_off_window": False},
            )
        self.assertIsNone(res, "Normal -22pt pullback while structural support 25305 holds must stay alive")

    async def test_banknifty_flow_sync_and_lot_risk_ceiling(self):
        # Replays BankNifty BEARISH crash with blended CVD -400, z=-0.35, HW -0.15%:
        # QuantAlpha & RiskManager must BOTH agree cleanly (no PUT_POSITIVE_TAPE desync).
        st_bn = _make_state(bn_cvd_1m=-400, bn_cvd_3m=-1200, bn_cvd_z=-0.35, hw_mom15=-0.15)
        qa_bn = evaluate_quant_alpha(st_bn, "BANKNIFTY")
        self.assertEqual(qa_bn["recommended_action"], "ENTER_PUT")

        rm = RiskManager(mode="PAPER")
        dec_bn = {
            "action": "ENTER_PUT",
            "symbol": "OPT:BANKNIFTY:62700PE",
            "confidence": 94,
            "entry_confidence": 94,
            "setup": qa_bn["playbook"],
            "_short_term": st_bn["indices"]["BANKNIFTY"]["short_term"],
            "_bn_short_term": st_bn["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": st_bn["quant_intel"],
            "_quant_signal": qa_bn,
            "_orderflow": st_bn["orderflow"],
        }
        veto = await rm._check_anti_late_chase("ENTER_PUT", "OPT:BANKNIFTY:62700PE", dec_bn)
        self.assertIsNone(veto)

    async def test_oi_wall_exempts_confirmed_reversal_and_5m_short_covering(self):
        # Reversal at 25384.7 just below CE_25400 wall (15.3pt < 20.1pt) passes when reversal or 5m CE unwind active
        rm_rev = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_CALL",
            est_px=130.0,
            est_sl_pts=18.0,
            ai_sl_val=112.0,
            ai_tp_val=0.0,
            ai_strike_matched=True,
            has_struct_stop=True,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25384.7,
            atr_entry=23.6,
            idx_scale=1.0,
            qi={"call_wall": 25400.0, "oi_unwind_signal": "NONE"},
            squeeze_unwind_ok=False,
            is_reversal_play=True,
        )
        self.assertIsNone(rm_rev)

        rm_unw = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_CALL",
            est_px=130.0,
            est_sl_pts=18.0,
            ai_sl_val=112.0,
            ai_tp_val=0.0,
            ai_strike_matched=True,
            has_struct_stop=True,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25384.7,
            atr_entry=23.6,
            idx_scale=1.0,
            qi={"call_wall": 25400.0, "oi_unwind_signal": "NONE", "ce_oi_shift_5m": -2_500_000},
            squeeze_unwind_ok=False,
            is_reversal_play=False,
        )
        self.assertIsNone(rm_unw)

        # Negative control: non-reversal without unwinding still stays blocked
        rm_blk = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_CALL",
            est_px=130.0,
            est_sl_pts=18.0,
            ai_sl_val=112.0,
            ai_tp_val=0.0,
            ai_strike_matched=True,
            has_struct_stop=True,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25384.7,
            atr_entry=23.6,
            idx_scale=1.0,
            qi={"call_wall": 25400.0, "oi_unwind_signal": "NONE", "ce_oi_shift_5m": 100_000},
            squeeze_unwind_ok=False,
            is_reversal_play=False,
        )
        self.assertIn("OI_WALL_RUNWAY_CAPPED:CE_25400", str(rm_blk))

    def test_0dte_strong_trend_unlocks_both_put_and_call_while_blocking_chop(self):
        prev_0dte = settings.AVOID_0DTE_LONG_ENTRIES
        settings.AVOID_0DTE_LONG_ENTRIES = True
        try:
            # 1) Strong 0-DTE bearish breakdown (ADX >= 23, below VWAP/ORB, negative CVD) unlocks ENTER_PUT
            s_bear = _make_state(
                spot=25390.0, vwap=25450.0, ema9=25410.0, ema21=25430.0,
                ema_cross="BEARISH", mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW",
                mom5=-18.0, mom15=-30.0, adx=30.0, dte_nifty=0.005, cvd_1m=-3500, cvd_3m=-9000,
            )
            qa_bear = evaluate_quant_alpha(s_bear, "NIFTY50")
            self.assertEqual(qa_bear["recommended_action"], "ENTER_PUT")

            # 2) Strong 0-DTE bullish breakout unlocks ENTER_CALL symmetrically
            s_bull = _make_state(
                spot=25620.0, vwap=25560.0, ema9=25600.0, ema21=25580.0,
                ema_cross="BULLISH", mkt_struct="HH_HL_UPTREND", orb_state="ABOVE_ORB_HIGH",
                mom5=18.0, mom15=30.0, adx=30.0, dte_nifty=0.005, cvd_1m=3500, cvd_3m=9000,
                hw_mom15=0.18,
            )
            qa_bull = evaluate_quant_alpha(s_bull, "NIFTY50")
            self.assertEqual(qa_bull["recommended_action"], "ENTER_CALL")

            # 3) Negative control: low-ADX 0-DTE chop remains safely blocked
            s_chop = _make_state(
                spot=25445.0, vwap=25450.0, ema9=25448.0, ema21=25452.0,
                ema_cross="BEARISH", mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW",
                mom5=-12.0, mom15=-22.0, adx=18.0, dte_nifty=0.005, cvd_1m=-1500, cvd_3m=-3000,
            )
            qa_chop = evaluate_quant_alpha(s_chop, "NIFTY50")
            self.assertEqual(qa_chop["recommended_action"], "OBSERVE")

            # 4) Counter-trend reversal vertical spike chase (>1.35 ATR / >=34pt 5m spike like 10:49) is rejected
            s_spike = _make_state(
                spot=25470.0, vwap=25458.0, ema9=25438.0, ema21=25442.0,
                ema_cross="BULLISH", mkt_struct="BULLISH_CHOCH", orb_state="INSIDE_ORB",
                mom5=38.0, mom15=55.0, adx=33.0, dte_nifty=0.005, cvd_1m=3400, cvd_3m=9000,
                extra_st={"drop_from_day_high_pts": 150.0, "bounce_from_30m_low_pts": 48.0, "bounce_from_day_low_pts": 48.0},
                extra_qi={"oi_unwind_signal": "CALL_WRITERS_UNWINDING"},
            )
            qa_spike = evaluate_quant_alpha(s_spike, "NIFTY50")
            self.assertEqual(qa_spike["recommended_action"], "OBSERVE")
        finally:
            settings.AVOID_0DTE_LONG_ENTRIES = prev_0dte

    def test_brain_fasttrack_uses_convexity_itm1_on_0dte_reversal_and_structural_sl(self):
        brain = StrategyBrain()
        s_rev = _make_state(
            spot=25335.5, vwap=25382.4, ema9=25315.0, ema21=25325.0,
            ema_cross="BULLISH", mkt_struct="HH_HL_UPTREND", orb_state="BELOW_ORB_LOW",
            mom5=16.6, mom15=22.0, adx=35.0, dte_nifty=0.005, cvd_1m=4500, cvd_3m=12000,
            hw_mom15=0.18,
            extra_st={
                "drop_from_day_high_pts": 270.0, "bounce_from_30m_low_pts": 55.0,
                "bounce_from_day_low_pts": 87.0, "suggested_idx_stop_call": 25305.0,
            },
            extra_qi={
                "oi_unwind_signal": "CALL_WRITERS_UNWINDING",
                "smt_divergence": "BULLISH_SMT_DIVERGENCE",
                "premium_exhaustion_signal": "PUT_EXHAUSTION_BOTTOM",
            },
        )
        s_rev["options_data"]["chain"] = {
            "NIFTY": {
                "25250CE": {"ltp": 93.57, "bid": 93.4, "ask": 93.6, "delta": 0.72},
                "25300CE": {"ltp": 62.0, "bid": 61.8, "ask": 62.1, "delta": 0.61},
            }
        }
        q_rev = evaluate_quant_alpha(s_rev, "NIFTY50")
        self.assertEqual(q_rev["recommended_action"], "ENTER_CALL")
        self.assertTrue(q_rev["is_reversal_play"])
        s_rev["quant_signal"] = q_rev
        dec = brain._build_quant_fasttrack_decision(
            s_rev,
            session_ctx=s_rev["session_context"],
            server_factor_audit={"summary_metrics": {"total_factors_evaluated": 32}},
        )
        self.assertIsNotNone(dec)
        # On 0-DTE reversal, selects 1-step ITM (25300CE) cleanly instead of 85pt deep ITM 25250CE
        self.assertEqual(dec["symbol"], "OPT:NIFTY:25300CE")
        # Stop loss reflects full structural disaster cap (22% = ~13.66pt on 62.1) instead of 13.5% tight choke
        self.assertLessEqual(dec["stop_loss"], round(62.1 - 13.0, 2))

    def test_tokenrouter_blank_fallback_does_not_inject_removed_model(self):
        import core.config as cfg_mod
        with patch.dict(
            os.environ,
            {
                "TOKENROUTER_MODEL": "deepseek/deepseek-v4.1-flash-1214-free",
                "TOKENROUTER_FALLBACK_MODEL": "",
            },
            clear=False,
        ):
            importlib.reload(cfg_mod)
            self.assertEqual(cfg_mod.settings.TOKENROUTER_FALLBACK_MODEL, "")
        importlib.reload(cfg_mod)

    async def test_index_split_be_protects_nifty_pops_and_gives_banknifty_room(self):
        rm = RiskManager(mode="PAPER")
        rm._is_symbol_expiry_dte = AsyncMock(return_value=False)
        fake_redis = MagicMock()
        fake_redis.get = AsyncMock(return_value=None)

        # 1) NIFTY @ 197.59 pops +18.2pt (215.79) then reverses to 198.0 -> Stage-1 BE (203.59) saves it cleanly
        pos_n = {
            "OPT:NIFTY:25650CE": {
                "net_qty": 65,
                "avg_price": 197.59,
                "highest_price": 215.79,
                "lowest_price": 197.0,
                "entry_time": time.time() - 600.0,
                "initial_sl_dist": 21.0,
                "structural_index_stop": 25720.0,
                "entry_spot": 25758.0,
            }
        }
        state_n = {"indices": {"NIFTY50": {"ltp": 25755.0, "short_term": {"atr_5m_pts": 20.0, "ema9_5m": 25750.0}}}}

        async def _fake_get_n(key):
            if key == "FULL_MARKET_STATE":
                return state_n
            if str(key).startswith("GREEKS:"):
                return {"delta": 0.60}
            return None

        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 198.0, "timestamp": time.time()})
        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_n), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res_n = await rm._evaluate_position_risk_rules(
                pos_n, {"is_market_open": True, "market_time": "11:50:00", "square_off_window": False}
            )
        self.assertIsNotNone(res_n)
        self.assertIn("Breakeven Cost-Lock", res_n["reason"])
        self.assertAlmostEqual(pos_n["OPT:NIFTY:25650CE"]["trailing_sl"], 203.59, places=2)

        # 2) BANKNIFTY @ 580.0 pops +42pt (622.0) then dips to 586.0 -> keeps 65pt BE breathing room (no premature BE lock at 39pt)
        pos_b = {
            "OPT:BANKNIFTY:62700PE": {
                "net_qty": 30,
                "avg_price": 580.0,
                "highest_price": 622.0,
                "lowest_price": 575.0,
                "entry_time": time.time() - 600.0,
                "initial_sl_dist": 60.0,
                "structural_index_stop": 62600.0,
                "entry_spot": 62469.6,
            }
        }
        state_b = {"indices": {"BANKNIFTY": {"ltp": 62475.0, "short_term": {"atr_5m_pts": 92.0, "ema9_5m": 62524.0}}}}

        async def _fake_get_b(key):
            if key == "FULL_MARKET_STATE":
                return state_b
            if str(key).startswith("GREEKS:"):
                return {"delta": -0.47}
            return None

        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 586.0, "timestamp": time.time()})
        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_b), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res_b = await rm._evaluate_position_risk_rules(
                pos_b, {"is_market_open": True, "market_time": "10:30:00", "square_off_window": False}
            )
        self.assertIsNone(res_b)
        self.assertFalse(pos_b["OPT:BANKNIFTY:62700PE"].get("breakeven_locked", False))

    def test_quant_alpha_oi_wall_exempts_5m_short_covering_in_sync_with_risk(self):
        # Put trade 16.6pt above static 25400PE wall passes QuantAlpha when 5m PE OI shifts <= -500k (synced with RiskManager)
        s_unw = _make_state(
            spot=25416.6, vwap=25459.4, ema9=25432.0, ema21=25445.0,
            ema_cross="BEARISH", mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW",
            mom5=-17.9, mom15=-34.5, adx=25.1, dte_nifty=0.005, cvd_1m=-3510, cvd_3m=-9000,
            extra_qi={"put_wall_strike": 25400.0, "oi_unwind_signal": "NONE", "pe_oi_shift_5m": -1_770_000},
        )
        qa_unw = evaluate_quant_alpha(s_unw, "NIFTY50")
        self.assertEqual(qa_unw["recommended_action"], "ENTER_PUT")

        # Negative control: intact Put wall with zero unwinding stays blocked in QuantAlpha
        s_wall = _make_state(
            spot=25416.6, vwap=25459.4, ema9=25432.0, ema21=25445.0,
            ema_cross="BEARISH", mkt_struct="LH_LL_DOWNTREND", orb_state="BELOW_ORB_LOW",
            mom5=-17.9, mom15=-34.5, adx=25.1, dte_nifty=0.005, cvd_1m=-3510, cvd_3m=-9000,
            extra_qi={"put_wall_strike": 25400.0, "oi_unwind_signal": "NONE", "pe_oi_shift_5m": 100_000},
        )
        qa_wall = evaluate_quant_alpha(s_wall, "NIFTY50")
        self.assertEqual(qa_wall["recommended_action"], "OBSERVE")
        self.assertIn("GAMMA_WALL_FLOOR:25400", qa_wall["evidence"])


if __name__ == "__main__":
    unittest.main()
