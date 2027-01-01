import asyncio
import json
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx

from strategy_engine.brain import StrategyBrain
from strategy_engine.llm_client import LLMClient
from strategy_engine.risk_manager import RiskManager


def _open_ctx(hour: int = 9, minute: int = 56) -> dict:
    return {
        "trade_date": "2026-12-28",
        "day_of_week": "Monday",
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "market_session": "MORNING_TREND",
        "is_market_open": True,
        "new_entries_allowed": True,
        "is_weekend": False,
        "is_holiday": False,
    }


class TestDec28Regressions(unittest.IsolatedAsyncioTestCase):
    async def test_dec28_trade1_tight_ai_sl_rejected_and_10s_grace_enforced(self):
        # 1) Direct unit verification of resolve_ai_entry_stop_loss (Dec 28 Trade 1: fill 178.59, AI SL 178.0)
        self.assertIsNone(
            RiskManager.resolve_ai_entry_stop_loss(
                entry_px=178.59,
                dyn_floor_sl=158.59,
                ai_sl_val=178.0,
                ai_strike_matched=True,
                struct_idx_stop=0.0,
            )
        )
        # Valid tighter AI SL outside min_safe_dist (max(8.0, 10.72, 9.0) = 10.72 -> max_allowed = 167.87) is accepted
        self.assertEqual(
            RiskManager.resolve_ai_entry_stop_loss(
                entry_px=178.59,
                dyn_floor_sl=158.59,
                ai_sl_val=164.0,
                ai_strike_matched=True,
                struct_idx_stop=0.0,
            ),
            164.0,
        )

        # 2) validate_pretrade_rr_and_runway must NOT inflate R:R using an absurdly tight 0.59pt AI SL
        rr_veto = RiskManager.validate_pretrade_rr_and_runway(
            raw_action="ENTER_CALL",
            est_px=178.59,
            est_sl_pts=20.0,
            ai_sl_val=178.0,
            ai_tp_val=200.0,
            ai_strike_matched=True,
            has_struct_stop=False,
            has_validated_sig=False,
            min_rr=1.4,
            spot_now=25195.5,
            atr_entry=20.0,
            idx_scale=1.0,
            qi=None,
            squeeze_unwind_ok=True,
        )
        self.assertIsNotNone(rr_veto)
        self.assertIn("POOR_RISK_REWARD_RATIO", rr_veto)

        # 3) _evaluate_position_risk_rules honors 10s stabilization grace unless manual_override=True
        rm = RiskManager(mode="PAPER")
        rm.paper_trader.get_live_quote = AsyncMock(return_value={"ltp": 176.05, "timestamp": time.time()})
        pos_auto = {
            "OPT:NIFTY:25100CE": {
                "net_qty": 65,
                "avg_price": 178.59,
                "highest_price": 178.59,
                "lowest_price": 176.05,
                "stop_loss": 178.0,
                "custom_stop_loss": 178.0,
                "manual_override": False,
                "initial_sl_dist": 20.0,
                "entry_time": time.time() - 3.5,
            }
        }
        full_st = {"indices": {"NIFTY50": {"ltp": 25195.0, "short_term": {"atr_5m_pts": 20.0}}}}
        with patch("strategy_engine.risk_manager.redis_db.get_json", AsyncMock(side_effect=[full_st, {"delta": 0.7}])):
            res_auto = await rm._evaluate_position_risk_rules(
                pos_auto, {"is_market_open": True, "market_time": "09:56:24", "square_off_window": False}
            )
        self.assertIsNone(res_auto)

        # Manual chart override DOES trigger immediately even inside <10s
        pos_manual = {
            "OPT:NIFTY:25100CE": {
                **pos_auto["OPT:NIFTY:25100CE"],
                "manual_override": True,
            }
        }
        with patch("strategy_engine.risk_manager.redis_db.get_json", AsyncMock(side_effect=[full_st, {"delta": 0.7}])):
            res_manual = await rm._evaluate_position_risk_rules(
                pos_manual, {"is_market_open": True, "market_time": "09:56:24", "square_off_window": False}
            )
        self.assertIsNotNone(res_manual)
        self.assertIn("Hard Protective SL Hit", res_manual["reason"])

        # 4) End-to-end PAPER entry storage ignores ai_sl=178.0 vs fill 178.59 and does not populate custom_stop_loss
        rm_entry = RiskManager(mode="PAPER")
        rm_entry.sync_execution_state = AsyncMock()
        rm_entry._check_circuit_breakers = AsyncMock(return_value=True)
        rm_entry._get_available_capital = AsyncMock(return_value=40000.0)
        rm_entry._capture_entry_rag_context = AsyncMock(return_value=None)
        rm_entry._update_pnl_state = AsyncMock()
        rm_entry.paper_trader.open_positions = {}
        rm_entry.paper_trader.trade_log = [{"fill_price": 178.59}]
        rm_entry.paper_trader.get_live_quote = AsyncMock(
            return_value={"ltp": 178.59, "bid": 178.3, "ask": 178.59, "timestamp": time.time()}
        )

        async def _fake_place(symbol, qty, side, otype):
            rm_entry.paper_trader.open_positions[symbol] = {
                "symbol": symbol,
                "net_qty": qty,
                "avg_price": 178.59,
                "current_ltp": 178.59,
                "entry_time": time.time(),
            }
            return "PAPER_TEST_1", 0.0

        rm_entry.paper_trader.place_order = AsyncMock(side_effect=_fake_place)
        store = {"PAPER_POSITIONS": {}, "GREEKS:OPT:NIFTY:25100CE": {"delta": 0.72, "gamma": 0.001, "theta": -12.0}}

        async def _fake_get_json(key):
            if key == "PAPER_POSITIONS":
                return dict(rm_entry.paper_trader.open_positions)
            if key == "FULL_MARKET_STATE":
                return {
                    "expiry_context": {"dte_nifty": 1.2},
                    "indices": {"NIFTY50": {"ltp": 25195.5, "short_term": {"atr_5m_pts": 20.0}}},
                    "quant_intel": {"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
                }
            return store.get(key)

        async def _fake_set_json(key, val, ex=None):
            store[key] = val

        decision = {
            "action": "ENTER_CALL",
            "symbol": "OPT:NIFTY:25100CE",
            "instrument": "NIFTY50",
            "setup": "FAILED_AUCTION_REVERSAL",
            "lots": 1,
            "confidence": 92,
            "stop_loss": 178.0,
            "take_profit": 252.0,
            "provider": "freemodel",
            "_session_ctx": _open_ctx(9, 56),
            "_data_age_seconds": 1.0,
            "_short_term": {"atr_5m_pts": 20.0},
            "_quant_intel": {"oi_unwind_signal": "CALL_WRITERS_UNWINDING", "gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            "_quant_signal": {},
            "_macro_embargo": {},
            "_orderflow": {},
            "_prev_ohlc": {},
            "_multi_day_memory": {},
            "_dte": 1.2,
        }
        with (
            patch("strategy_engine.risk_manager.redis_db.get_json", side_effect=_fake_get_json),
            patch("strategy_engine.risk_manager.redis_db.set_json", side_effect=_fake_set_json),
            patch("strategy_engine.risk_manager.log_trade"),
            patch("core.database.get_setting", return_value="40000.0"),
            patch("core.database.set_setting"),
        ):
            ok = await rm_entry.process_decision(decision)

        self.assertTrue(ok)
        self.assertTrue((decision.get("risk_controls") or {}).get("execution_authorized"))
        saved_pos = rm_entry.paper_trader.open_positions["OPT:NIFTY:25100CE"]
        self.assertLess(saved_pos["stop_loss"], 167.0)
        self.assertNotIn("custom_stop_loss", saved_pos)

    def test_dec28_brain_rejects_stale_or_drifted_llm_entry_while_allowing_fresh_or_hold(self):
        now_t = time.time()
        live_same = {"indices": {"NIFTY50": {"ltp": 25221.0}, "BANKNIFTY": {"ltp": 62740.0}}}
        live_crashed = {"indices": {"NIFTY50": {"ltp": 25195.5}, "BANKNIFTY": {"ltp": 62660.0}}}
        live_spiked = {"indices": {"NIFTY50": {"ltp": 25245.0}, "BANKNIFTY": {"ltp": 62780.0}}}
        req_spots = {"NIFTY50": 25224.0, "BANKNIFTY": 62745.0}

        dec_call = {"action": "ENTER_CALL", "symbol": "OPT:NIFTY:25100CE", "instrument": "NIFTY50", "provider": "freemodel"}
        dec_put = {"action": "ENTER_PUT", "symbol": "OPT:NIFTY:25250PE", "instrument": "NIFTY50", "provider": "tokenrouter"}
        dec_hold = {"action": "HOLD", "symbol": "OPT:NIFTY:25200CE", "instrument": "NIFTY50", "provider": "freemodel"}
        dec_ft = {"action": "ENTER_CALL", "symbol": "OPT:NIFTY:25200CE", "instrument": "NIFTY50", "provider": "quant_alpha_fasttrack"}

        # 1) Latency > 50s rejects new LLM entry
        code_timeout = StrategyBrain._evaluate_llm_entry_freshness(
            dec_call, "ENTER_CALL", now_t - 55.0, req_spots, live_same
        )
        self.assertIsNotNone(code_timeout)
        self.assertTrue(code_timeout.startswith("STALE_LLM_TIMEOUT"))

        # 2) Adverse -28.5pt spot crash during inference rejects CALL even under 50s
        code_adv = StrategyBrain._evaluate_llm_entry_freshness(
            dec_call, "ENTER_CALL", now_t - 25.0, req_spots, live_crashed
        )
        self.assertIsNotNone(code_adv)
        self.assertTrue(code_adv.startswith("STALE_LLM_ADVERSE_DRIFT"))

        # 3) +21pt spike chase during inference rejects CALL
        code_chase = StrategyBrain._evaluate_llm_entry_freshness(
            dec_call, "ENTER_CALL", now_t - 22.0, req_spots, live_spiked
        )
        self.assertIsNotNone(code_chase)
        self.assertTrue(code_chase.startswith("STALE_LLM_CHASE_DRIFT"))

        # 4) +21pt spike against PUT rejects PUT
        code_put_adv = StrategyBrain._evaluate_llm_entry_freshness(
            dec_put, "ENTER_PUT", now_t - 18.0, req_spots, live_spiked
        )
        self.assertIsNotNone(code_put_adv)
        self.assertTrue(code_put_adv.startswith("STALE_LLM_ADVERSE_DRIFT"))

        # 5) Positive controls: fresh CALL with tiny -3pt noise passes; HOLD and Fast-Track never rejected
        self.assertIsNone(
            StrategyBrain._evaluate_llm_entry_freshness(dec_call, "ENTER_CALL", now_t - 35.0, req_spots, live_same)
        )
        self.assertIsNone(
            StrategyBrain._evaluate_llm_entry_freshness(dec_hold, "HOLD", now_t - 80.0, req_spots, live_crashed)
        )
        self.assertIsNone(
            StrategyBrain._evaluate_llm_entry_freshness(dec_ft, "ENTER_CALL", now_t - 80.0, req_spots, live_crashed)
        )

    async def test_dec28_llm_cascade_respects_wall_clock_budget_and_skips_exhausted_backup(self):
        # 1) When FreeModel's first model times out leaving < 12s in budget, do NOT sequentially walk 4 remaining models
        lc = LLMClient()
        lc.tokenrouter_keys = []
        lc.tokenrouter_key = ""
        lc.freemodel_key = "fm-key"
        lc.freemodel_model = "grok-4.7"
        lc.freemodel_fallback_models = ["grok-4.5", "deepseek-v4.1-flash-1017", "kimi-k3", "glm-5.3-flash"]
        lc.xkiro_key = ""
        lc.opencode_key = ""
        lc.ollama_base_url = ""

        tried_models = []
        fake_clock = {"t": 1000.0}

        def _fake_mono():
            return fake_clock["t"]

        def _handler_timeout(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            tried_models.append(body["model"])
            fake_clock["t"] += 42.0  # first attempt consumes 42s of 50s budget -> 8s left (<12s)
            raise httpx.ReadTimeout("slow upstream", request=request)

        lc._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler_timeout))
        with patch.object(lc, "_monotonic", side_effect=_fake_mono):
            res = await lc._call_freemodel("sys", "usr")
        self.assertIsNone(res)
        self.assertEqual(tried_models, ["grok-4.7"])
        self.assertGreater(lc._freemodel_model_cooldowns.get("grok-4.7", 0.0), time.time())

        # 2) When TokenRouter hangs 38s of a 48s get_decision budget (10s left < 12s), FreeModel is skipped cleanly this cycle
        lc2 = LLMClient()
        lc2.tokenrouter_keys = ["tr-k1"]
        lc2.tokenrouter_key = "tr-k1"
        lc2.tokenrouter_model = "deepseek/deepseek-v4.1-flash-1214-free"
        lc2.tokenrouter_fallback_model = ""
        lc2.freemodel_key = "fm-key"
        lc2.freemodel_model = "grok-4.7"
        lc2.freemodel_fallback_models = ["grok-4.5"]
        lc2.xkiro_key = ""
        lc2.opencode_key = ""
        lc2.ollama_base_url = ""
        lc2.publish_status = AsyncMock()

        calls = []
        clock2 = {"t": 2000.0}

        def _mono2():
            return clock2["t"]

        def _handler2(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            calls.append((request.url.host, body["model"]))
            if request.url.host == "api.tokenrouter.com":
                clock2["t"] += 38.5  # 9.5s left of 48.0s max_total_wait_s (< 12s)
                raise httpx.ReadTimeout("tr slow", request=request)
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "setup": "FM_OK", "confidence": 65, "reason": "ok"})}}]},
            )

        lc2._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler2))
        payload = json.dumps({"part_b_current_market_state": {}})
        with patch.object(lc2, "_monotonic", side_effect=_mono2):
            dec_skip = await lc2.get_decision("sys", payload, session_ctx=_open_ctx(9, 53), max_total_wait_s=48.0)
        self.assertIsNone(dec_skip)
        self.assertEqual(calls, [("api.tokenrouter.com", "deepseek/deepseek-v4.1-flash-1214-free")])

        # 3) Contrast: when TokenRouter fails fast with HTTP 429 (0.2s elapsed), FreeModel fires immediately
        lc2._rate_limit_until.clear()
        calls.clear()
        clock2["t"] = 3000.0

        def _handler3(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            calls.append((request.url.host, body["model"]))
            if request.url.host == "api.tokenrouter.com":
                clock2["t"] += 0.2
                return httpx.Response(429, json={"error": {"message": "rate limit"}}, headers={"Retry-After": "89"})
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "setup": "FM_FAST_FAILOVER_OK", "confidence": 65, "reason": "ok"})}}]},
            )

        lc2._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler3))
        with patch.object(lc2, "_monotonic", side_effect=_mono2):
            dec_ok = await lc2.get_decision("sys", payload, session_ctx=_open_ctx(9, 54), max_total_wait_s=48.0)
        self.assertIsNotNone(dec_ok)
        self.assertEqual(dec_ok["provider"], "freemodel")
        self.assertEqual(calls, [
            ("api.tokenrouter.com", "deepseek/deepseek-v4.1-flash-1214-free"),
            ("freemodel.in", "grok-4.7"),
        ])


if __name__ == "__main__":
    unittest.main()
