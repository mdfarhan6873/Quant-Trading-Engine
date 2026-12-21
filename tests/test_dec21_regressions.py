import json
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from strategy_engine.llm_client import LLMClient
from strategy_engine.quant_alpha import (
    evaluate_iv_envelope_exhaustion,
    evaluate_quant_alpha,
    evaluate_structural_sr_runway,
    extract_structural_sr_levels,
)
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import StateBuilder, compute_short_term_technicals


def _dec21_squeeze_state(*, dist_ema9_atr: float = -1.52, mom5: float = -11.2, late_put_chase: bool = True):
    return {
        "market_time": "10:23:33",
        "session_context": {
            "is_market_open": True,
            "new_entries_allowed": True,
            "market_session": "MORNING_TREND",
            "market_time": "10:23:33",
            "minutes_since_open": 68,
        },
        "expiry_context": {"dte_nifty": 1.3, "dte_banknifty": 8.3},
        "indices": {
            "NIFTY50": {
                "ltp": 25554.4,
                "spot_eq_vwap": 25607.33,
                "vwap": 25607.33,
                "short_term": {
                    "momentum_5m_pts": mom5,
                    "momentum_15m_pts": -35.5,
                    "ema9_5m": 25587.8,
                    "ema21_5m": 25598.0,
                    "ema9_dist_pts": -33.4,
                    "ema21_dist_pts": -43.6,
                    "dist_from_ema9_atr": dist_ema9_atr,
                    "ema_cross_5m": "BEARISH",
                    "atr_5m_pts": 22.0,
                    "adx14_5m": 24.0,
                    "rsi14_5m": 32.0,
                    "rsi_divergence": "NONE",
                    "market_structure": "LH_LL_DOWNTREND",
                    "orb_state": "BELOW_ORB_LOW",
                    "or_width_pts": 180.1,
                    "runway_to_vwap_pts": 52.93,
                    "drop_from_day_high_pts": 206.75,
                    "bounce_from_day_low_pts": 3.3,
                    "late_put_chase": late_put_chase,
                    "late_call_chase": False,
                    "bars_5m_count": 14,
                },
            },
            "BANKNIFTY": {
                "ltp": 63500.0,
                "spot_eq_vwap": 63700.0,
                "short_term": {"momentum_5m_pts": -40.0, "momentum_15m_pts": -90.0, "ema_cross_5m": "BEARISH"},
            },
            "INDIAVIX": {"ltp": 13.8, "pct_change": 1.2},
        },
        "quant_intel": {
            "oi_unwind_signal": "PUT_WRITERS_UNWINDING",
            "seller_trap_risk": "LOW",
            "gamma_regime": "NEUTRAL_GAMMA",
            "pin_risk": "LOW",
            "hw_momentum_15m_pct": -0.35,
            "ce_oi_shift_15m": 1_800_000,
            "pe_oi_shift_15m": -900_000,
        },
        "orderflow": {
            "delta_nifty_cvd_1m": -12084,
            "delta_nifty_cvd_3m": -24000,
            "nifty_cvd_zscore": -1.4,
        },
        "options_data": {"PCR": 0.78},
        "macro_embargo": {"embargo_active": False},
    }


class TestDec21Regressions(unittest.IsolatedAsyncioTestCase):
    async def test_dec21_exhausted_squeeze_blocked_while_accelerating_squeeze_passes(self):
        # Dec 21 10:23:33 replay: stretched -1.52 ATR with decelerating mom5 (-11.2) -> must NOT chase swing low
        weak_sq = _dec21_squeeze_state(dist_ema9_atr=-1.52, mom5=-11.2, late_put_chase=True)
        q_weak = evaluate_quant_alpha(weak_sq, "NIFTY50")
        self.assertNotEqual(q_weak["playbook"], "SQUEEZE_WRITER_UNWIND")

        rm = RiskManager(mode="PAPER")
        dec_weak = {
            "action": "ENTER_PUT",
            "direction": "BEARISH",
            "setup": "SQUEEZE_WRITER_UNWIND",
            "symbol": "OPT:NIFTY:25650PE",
            "confidence": 96,
            "entry_confidence": 96,
            "_session_ctx": weak_sq["session_context"],
            "_short_term": weak_sq["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": weak_sq["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": weak_sq["quant_intel"],
            "_orderflow": weak_sq["orderflow"],
            "_vix_ltp": 13.8,
            "_vix_chg_pct": 1.2,
        }
        veto = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25650PE", dec_weak)
        self.assertEqual(veto, "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION")

        # Strong accelerating squeeze (mom5=-22.5 even at -1.52 ATR) still passes both QuantAlpha & RiskManager
        strong_sq = _dec21_squeeze_state(dist_ema9_atr=-1.52, mom5=-22.5, late_put_chase=True)
        q_strong = evaluate_quant_alpha(strong_sq, "NIFTY50")
        self.assertEqual(q_strong["playbook"], "SQUEEZE_WRITER_UNWIND")
        self.assertEqual(q_strong["recommended_action"], "ENTER_PUT")

        dec_strong = dict(dec_weak)
        dec_strong["_short_term"] = strong_sq["indices"]["NIFTY50"]["short_term"]
        veto_strong = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25650PE", dec_strong)
        self.assertIsNone(veto_strong, f"Strong accelerating squeeze must stay unlocked: {veto_strong}")

    async def test_dec21_structural_hard_sl_capped_tighter_than_22pct_disaster(self):
        rm = RiskManager(mode="PAPER")
        pos = {
            "net_qty": 65,
            "avg_price": 142.73,
            "highest_price": 143.5,
            "lowest_price": 115.5,
            "entry_time": time.time() - 180.0,
            "initial_sl_dist": 20.7,
            "structural_index_stop": 25605.0,
        }
        full_state = {
            "indices": {
                "NIFTY50": {"ltp": 25595.0, "short_term": {"atr_5m_pts": 20.0, "ema9_5m": 25587.8}},
            }
        }
        fake_redis = MagicMock()
        fake_redis.get = AsyncMock(return_value=None)

        async def _fake_get_json(key):
            if key == "FULL_MARKET_STATE":
                return full_state
            if str(key).startswith("GREEKS:"):
                return {"delta": -0.65}
            return None

        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 115.5, "timestamp": time.time()})
        rm._is_symbol_expiry_dte = AsyncMock(return_value=False)

        with patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_json), \
             patch("strategy_engine.risk_manager.redis_db.redis", fake_redis):
            res = await rm._evaluate_position_risk_rules(
                {"OPT:NIFTY:25650PE": pos},
                {"is_market_open": True, "market_time": "10:30:00", "square_off_window": False},
            )
        # Normal sl_dist_base ~19.6 * 1.24 = ~24.30pt => SL ~118.43 instead of old 22% (111.33)!
        self.assertGreater(pos["stop_loss"], 115.5)
        self.assertIsNotNone(res)
        self.assertIn("Hard Protective SL Hit", res["reason"])

    def test_dec21_rolling_structural_theta_bleed_cuts_stalled_losers_not_winners(self):
        # Trade 4 replay: held 46m, stalled 22m without a new high, still underwater (-5.53pt)
        reason = RiskManager.should_exit_theta_stagnation(
            avg_price=130.53,
            ltp=125.0,
            highest_price=141.0,
            lowest_price=124.5,
            hold_time_sec=2760.0,
            structural_index_stop=25595.0,
            idle_since_peak_sec=1320.0,
            breakeven_locked=False,
        )
        self.assertIsNotNone(reason)
        self.assertIn("Structural Theta Bleed Exit", reason)

        # Negative control 1: BE-locked trade or trade above avg must NEVER be cut by structural theta bleed
        self.assertIsNone(
            RiskManager.should_exit_theta_stagnation(
                avg_price=130.53, ltp=134.0, highest_price=152.0, lowest_price=129.0,
                hold_time_sec=3100.0, structural_index_stop=25595.0,
                idle_since_peak_sec=1500.0, breakeven_locked=True,
            )
        )
        # Negative control 2: Early structural retest (< 40m) must stay alive
        self.assertIsNone(
            RiskManager.should_exit_theta_stagnation(
                avg_price=130.53, ltp=124.0, highest_price=135.0, lowest_price=123.0,
                hold_time_sec=1500.0, structural_index_stop=25595.0,
                idle_since_peak_sec=1200.0, breakeven_locked=False,
            )
        )

    def test_llm_exponential_503_cooldown_and_reset(self):
        lc = LLMClient()
        c1 = lc._record_model_failure("freemodel", "deepseek-v4.1-flash-1017", base_cooldown=120.0)
        c2 = lc._record_model_failure("freemodel", "deepseek-v4.1-flash-1017", base_cooldown=120.0)
        c3 = lc._record_model_failure("freemodel", "deepseek-v4.1-flash-1017", base_cooldown=120.0)
        self.assertEqual((c1, c2, c3), (120.0, 240.0, 480.0))
        lc._clear_model_failure("freemodel", "deepseek-v4.1-flash-1017")
        self.assertEqual(lc._record_model_failure("freemodel", "deepseek-v4.1-flash-1017", base_cooldown=120.0), 120.0)

    def test_late_chase_stays_armed_right_above_pdl_and_below_pdh(self):
        # 50x 1m bars dropping steadily from 25761 down toward PDL=25543.30 without breaking it
        t0 = 1797824700
        bars_dn = []
        for i in range(65):
            px = round(25760.0 - (205.6 * i / 64.0), 2)
            bars_dn.append({"timestamp": t0 + i * 60, "open": px + 1.0, "high": px + 2.0, "low": px - 1.5, "close": px})
        st_above_pdl = compute_short_term_technicals(
            bars_dn, spot=25554.4, vwap=25620.0, pdh=25819.6, pdl=25543.3, is_open=True, session_date="2026-12-21"
        )
        self.assertTrue(st_above_pdl["late_put_chase"], "11.1 pts above unbroken PDL must keep late_put_chase ON")

        # Confirmed breakdown 8.3 pts BELOW PDL with accelerating -18pt 5m drop waives exhaustion
        bars_brk = list(bars_dn)
        for j in range(1, 6):
            px = round(25554.4 - j * 3.88, 2)
            bars_brk.append({"timestamp": t0 + (65 + j) * 60, "open": px + 2.0, "high": px + 2.5, "low": px - 1.0, "close": px})
        st_below_pdl = compute_short_term_technicals(
            bars_brk, spot=25535.0, vwap=25620.0, pdh=25819.6, pdl=25543.3, is_open=True, session_date="2026-12-21"
        )
        self.assertFalse(st_below_pdl["late_put_chase"], "Active breakdown strictly below PDL should allow breakout continuation")

        # Mirror upside: 10 pts BELOW unbroken PDH keeps late_call_chase ON; active breakout above PDH waives it
        bars_up = []
        for i in range(65):
            px = round(25600.0 + (209.6 * i / 64.0), 2)
            bars_up.append({"timestamp": t0 + i * 60, "open": px - 1.0, "high": px + 1.5, "low": px - 2.0, "close": px})
        st_below_pdh = compute_short_term_technicals(
            bars_up, spot=25809.6, vwap=25720.0, pdh=25819.6, pdl=25543.3, is_open=True, session_date="2026-12-21"
        )
        self.assertTrue(st_below_pdh["late_call_chase"], "10 pts below unbroken PDH must keep late_call_chase ON")

    async def test_dec21_pdl_pdh_and_3d_sr_runway_shield_sync(self):
        # 1. Exact Dec 21 10:23:33 spot (25554.4, only 11.1 pts above PDL 25543.3): BLOCKED even with accelerating squeeze & PUT_WRITERS_UNWINDING!
        sq_above_pdl = _dec21_squeeze_state(dist_ema9_atr=-1.20, mom5=-22.5, late_put_chase=False)
        sq_above_pdl["market_date"] = "2026-12-21"
        sq_above_pdl["prev_ohlc"] = {"NIFTY50": {"pdh": 25819.6, "pdl": 25543.3}}
        sq_above_pdl["multi_day_memory"] = {
            "prior_sessions": [{"date": "2026-12-18", "nifty_high": 25819.6, "nifty_low": 25543.3}],
            "anchors": {"nifty_3d_high": 25880.4, "nifty_3d_low": 25455.9},
        }
        qa_blk = evaluate_quant_alpha(sq_above_pdl, "NIFTY50")
        self.assertEqual(qa_blk["recommended_action"], "OBSERVE")
        self.assertEqual(qa_blk["playbook"], "NO_EDGE_WAIT")
        self.assertIn("SR_FLOOR_CAP:PDL_25543", qa_blk["evidence"][0])

        rm = RiskManager(mode="PAPER")
        dec_put = {
            "action": "ENTER_PUT",
            "direction": "BEARISH",
            "setup": "SQUEEZE_WRITER_UNWIND",
            "symbol": "OPT:NIFTY:25650PE",
            "confidence": 96,
            "entry_confidence": 96,
            "_session_ctx": sq_above_pdl["session_context"],
            "_short_term": sq_above_pdl["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": sq_above_pdl["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": sq_above_pdl["quant_intel"],
            "_orderflow": sq_above_pdl["orderflow"],
            "_prev_ohlc": sq_above_pdl["prev_ohlc"],
            "_multi_day_memory": sq_above_pdl["multi_day_memory"],
            "_spot_px": 25554.4,
            "_vix_ltp": 13.8,
            "_vix_chg_pct": 1.2,
        }
        veto_gate1 = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25650PE", dec_put)
        self.assertIsNotNone(veto_gate1)
        self.assertIn("SR_FLOOR_CAP:PDL_25543", veto_gate1)

        sr_lvls = extract_structural_sr_levels(sq_above_pdl, "NIFTY50", day_high=25761.15, day_low=25551.1)
        veto_gate2 = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_PUT",
            est_px=142.73,
            est_sl_pts=20.0,
            ai_sl_val=122.0,
            ai_tp_val=185.0,
            ai_strike_matched=True,
            has_struct_stop=False,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25551.2,
            atr_entry=22.0,
            idx_scale=1.0,
            qi=sq_above_pdl["quant_intel"],
            squeeze_unwind_ok=True,
            sr_levels=sr_lvls,
        )
        self.assertIsNotNone(veto_gate2)
        self.assertIn("SR_FLOOR_CAP:PDL_25543", veto_gate2)

        # 2. Negative control A: Dec 21 10:10:48 spot=25577.4 (+34.1 pts above PDL) must PASS
        self.assertIsNone(evaluate_structural_sr_runway("ENTER_PUT", spot=25577.4, atr_5m=22.0, idx_scale=1.0, sr_levels=sr_lvls))

        # 3. Negative control B: Confirmed breakdown below PDL (spot=25538.0, -5.3 pts past PDL) must PASS
        sq_brk = dict(sq_above_pdl)
        sq_brk["indices"] = dict(sq_above_pdl["indices"])
        sq_brk["indices"]["NIFTY50"] = dict(sq_above_pdl["indices"]["NIFTY50"], ltp=25538.0, spot_eq_vwap=25607.33)
        sq_brk["indices"]["NIFTY50"]["short_term"] = dict(
            sq_above_pdl["indices"]["NIFTY50"]["short_term"], ema9_5m=25560.0, ema9_dist_pts=-22.0, dist_from_ema9_atr=-1.0
        )
        qa_brk = evaluate_quant_alpha(sq_brk, "NIFTY50")
        self.assertEqual(qa_brk["recommended_action"], "ENTER_PUT")

        # 4. Negative control C: Today's blended 3D_LOW matching today_low must NOT self-block at new lows
        self_low_lvls = extract_structural_sr_levels(
            {
                "market_date": "2026-12-21",
                "prev_ohlc": {"NIFTY50": {"pdh": 25819.6, "pdl": 25543.3}},
                "multi_day_memory": {"prior_sessions": [], "anchors": {"nifty_3d_low": 25520.0}},
            },
            "NIFTY50",
            day_high=25761.15,
            day_low=25520.0,
        )
        self.assertIsNone(evaluate_structural_sr_runway("ENTER_PUT", spot=25522.0, atr_5m=22.0, idx_scale=1.0, sr_levels=self_low_lvls))

        # 5. Upside PDH ceiling block & LLM prompt sync
        self.assertIn("SR_CEILING_CAP:PDH_25820", evaluate_structural_sr_runway("ENTER_CALL", spot=25810.0, atr_5m=20.0, idx_scale=1.0, sr_levels=sr_lvls))
        sys_prompt = await StateBuilder().get_system_prompt(
            is_open=True, session_ctx={"market_session": "MORNING_TREND", "new_entries_allowed": True}
        )
        self.assertIn("PDH/PDL", sys_prompt)
        self.assertIn("IV_ENVELOPE_EXHAUSTION", sys_prompt)
        payload = json.loads(StateBuilder().build_tripartite_llm_payload(sq_above_pdl))
        self.assertIn("PDH/PDL", payload["part_d_cognitive_instructions"]["hold_vs_observe_rule"])
        self.assertIn("IV_ENVELOPE_EXHAUSTION", payload["part_d_cognitive_instructions"]["anti_late_chase_rule"])

    async def test_iv_envelope_weak_fakeout_blocked_while_2sigma_expansion_passes(self):
        # 1. Dec 21 13:57:51 replay: spot at AT_EXPECTED_LOWER (25551.2 <= session_lower 25601.2), ADX 15.0,
        #    IV/RV=2.33, mom5=-25.95, mom15=-25.15, CVD=-1750 -> weak fake breakdown MUST block even without PDL!
        st_1357 = {
            "market_time": "13:57:51",
            "session_context": {
                "is_market_open": True, "new_entries_allowed": True,
                "market_session": "AFTERNOON_SESSION", "market_time": "13:57:51", "minutes_since_open": 282,
            },
            "expiry_context": {"dte_nifty": 1.2, "dte_banknifty": 8.2},
            "indices": {
                "NIFTY50": {
                    "ltp": 25551.2, "spot_eq_vwap": 25601.3, "vwap": 25601.3,
                    "short_term": {
                        "momentum_5m_pts": -25.95, "momentum_15m_pts": -25.15,
                        "ema9_5m": 25569.8, "ema21_5m": 25582.0, "ema9_dist_pts": -18.6, "ema21_dist_pts": -30.8,
                        "dist_from_ema9_atr": -0.93, "ema_cross_5m": "BEARISH", "atr_5m_pts": 20.0,
                        "adx14_5m": 15.0, "rsi14_5m": 39.2, "market_structure": "LH_LL_DOWNTREND",
                        "orb_state": "BELOW_ORB_LOW", "or_width_pts": 180.1, "runway_to_vwap_pts": 50.1,
                        "drop_from_day_high_pts": 210.0, "bounce_from_day_low_pts": 0.1,
                        "late_put_chase": False, "late_call_chase": False, "bars_5m_count": 30,
                    },
                },
                "BANKNIFTY": {
                    "ltp": 63200.0, "spot_eq_vwap": 63400.0,
                    "short_term": {"momentum_5m_pts": -30.0, "momentum_15m_pts": -45.0, "ema_cross_5m": "BEARISH"},
                },
                "INDIAVIX": {"ltp": 14.1, "pct_change": 2.0},
            },
            "quant_intel": {
                "oi_unwind_signal": "NONE", "seller_trap_risk": "LOW", "gamma_regime": "NEUTRAL_GAMMA",
                "pin_risk": "LOW", "breakout_momentum_override": "PUT_BREAKOUT_ADX_WAIVED",
                "hw_momentum_15m_pct": -0.22, "envelope_position": "AT_EXPECTED_LOWER",
                "session_upper": 25859.1, "session_lower": 25601.2, "iv_to_rv_ratio": 2.33,
            },
            "orderflow": {"delta_nifty_cvd_1m": -1750, "delta_nifty_cvd_3m": -5250, "nifty_cvd_zscore": -0.9},
            "options_data": {"PCR": 0.59},
            "macro_embargo": {"embargo_active": False},
        }
        qa_fake = evaluate_quant_alpha(st_1357, "NIFTY50")
        self.assertEqual(qa_fake["recommended_action"], "OBSERVE")
        self.assertEqual(qa_fake["playbook"], "NO_EDGE_WAIT")
        self.assertIn("IV_ENVELOPE_EXHAUSTION:LOWER", qa_fake["evidence"][0])

        rm = RiskManager(mode="PAPER")
        dec_fake = {
            "action": "ENTER_PUT", "direction": "BEARISH", "setup": "VWAP_ACCEPTANCE_TREND_DRIVE",
            "symbol": "OPT:NIFTY:25650PE", "confidence": 96, "entry_confidence": 96,
            "_session_ctx": st_1357["session_context"], "_short_term": st_1357["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": st_1357["indices"]["BANKNIFTY"]["short_term"], "_quant_intel": st_1357["quant_intel"],
            "_orderflow": st_1357["orderflow"], "_spot_px": 25551.2, "_vix_ltp": 14.1, "_vix_chg_pct": 2.0,
        }
        self.assertEqual(await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25650PE", dec_fake), "IV_ENVELOPE_EXHAUSTION:LOWER")

        # 2. Weak CALL at AT_EXPECTED_UPPER (ADX 15.5, mild flow) must also block
        self.assertEqual(
            evaluate_iv_envelope_exhaustion(
                "ENTER_CALL", spot=25855.0, envelope_pos="AT_EXPECTED_UPPER",
                session_upper=25859.1, session_lower=25601.2, adx_val=15.5,
                mom_5m_signed=12.0, mom_15m_signed=20.0, dcvd=1800, has_cvd=True,
                oi_unwind="NONE", iv_to_rv=1.25, playbook="TREND_PULLBACK_TO_VALUE",
            ),
            "IV_ENVELOPE_EXHAUSTION:UPPER",
        )

        # 3. Real 2-sigma expansions MUST PASS cleanly:
        #    (a) Dec 21 10:10-style strong ADX 27.6 + mom15 -48.9 + CVD -5466
        self.assertIsNone(
            evaluate_iv_envelope_exhaustion(
                "ENTER_PUT", spot=25577.4, envelope_pos="AT_EXPECTED_LOWER",
                session_upper=25859.1, session_lower=25601.2, adx_val=27.6,
                mom_5m_signed=-16.4, mom_15m_signed=-48.9, dcvd=-5466, has_cvd=True,
                oi_unwind="NONE", iv_to_rv=1.80, playbook="TREND_PULLBACK_TO_VALUE",
            )
        )
        #    (b) Dec 17 14:15-style explosive afternoon rally (mom5 +37.5, mom15 +56.7, CVD +4325)
        self.assertIsNone(
            evaluate_iv_envelope_exhaustion(
                "ENTER_CALL", spot=25860.0, envelope_pos="AT_EXPECTED_UPPER",
                session_upper=25859.1, session_lower=25601.2, adx_val=13.0,
                mom_5m_signed=37.45, mom_15m_signed=56.7, dcvd=4325, has_cvd=True,
                oi_unwind="NONE", iv_to_rv=1.40, playbook="VWAP_ACCEPTANCE_TREND_DRIVE",
            )
        )
        #    (c) Accelerating writer-unwind squeeze (PUT_WRITERS_UNWINDING + mom5 -21.0 + CVD -6200)
        self.assertIsNone(
            evaluate_iv_envelope_exhaustion(
                "ENTER_PUT", spot=25595.0, envelope_pos="AT_EXPECTED_LOWER",
                session_upper=25859.1, session_lower=25601.2, adx_val=17.5,
                mom_5m_signed=-21.0, mom_15m_signed=-30.0, dcvd=-6200, has_cvd=True,
                oi_unwind="PUT_WRITERS_UNWINDING", iv_to_rv=1.90, playbook="SQUEEZE_WRITER_UNWIND",
            )
        )


if __name__ == "__main__":
    unittest.main()
