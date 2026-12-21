import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from strategy_engine.llm_client import LLMClient
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager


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


if __name__ == "__main__":
    unittest.main()
