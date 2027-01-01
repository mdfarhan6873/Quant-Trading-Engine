import asyncio
import json
import os
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.config import settings
from data_ingestion.macro_node import MacroDataNode
from strategy_engine.llm_client import LLMClient


def _open_ctx(hour: int = 13, minute: int = 30) -> dict:
    return {
        "trade_date": "2027-01-01",
        "day_of_week": "Friday",
        "market_session": "LIVE_INTRADAY",
        "is_market_open": True,
        "new_entries_allowed": True,
        "market_time": f"{hour:02d}:{minute:02d}",
    }


class TestLLMResilienceAndMacroFix(unittest.IsolatedAsyncioTestCase):
    async def test_xkiro_and_opencode_config_and_status_wiring(self):
        import importlib
        import core.config as cfg_mod
        import strategy_engine.llm_client as llm_mod

        with patch.dict(
            os.environ,
            {
                "XKIRO_API_KEY": "sk-xt-test-key",
                "XKIRO_MODEL": "qwen/qwen3.8-max:free",
                "XKIRO_FALLBACK_MODELS": "qwen/qwen3.7-plus:free,qwen/qwen3.8-omni-flash:free",
                "OPENCODE_API_KEY": "oc_sk_test_key",
                "OPENCODE_MODEL": "deepseek-v4.1-flash-free",
            },
            clear=False,
        ):
            importlib.reload(cfg_mod)
            self.assertEqual(cfg_mod.settings.XKIRO_API_KEY, "sk-xt-test-key")
            self.assertEqual(cfg_mod.settings.OPENCODE_API_KEY, "oc_sk_test_key")
            with patch.object(llm_mod, "settings", cfg_mod.settings):
                lc = LLMClient()
                try:
                    self.assertEqual(lc.xkiro_key, "sk-xt-test-key")
                    self.assertEqual(lc.opencode_key, "oc_sk_test_key")
                    self.assertTrue(lc.has_any_cloud_key())
                    self.assertEqual(lc.provider_status["xkiro"]["status"], "STANDBY_BACKUP")
                    self.assertEqual(lc.provider_status["opencode"]["status"], "STANDBY_BACKUP")
                finally:
                    await lc.shutdown()
        importlib.reload(cfg_mod)
        llm_mod.settings = cfg_mod.settings

    async def test_fasttrack_tokenrouter_hang_caps_and_fails_over_to_xkiro_same_cycle(self):
        lc = LLMClient()
        lc.tokenrouter_keys = ["tr-k1"]
        lc.tokenrouter_key = "tr-k1"
        lc.tokenrouter_model = "deepseek/deepseek-v4.1-flash-1214-free"
        lc.tokenrouter_fallback_model = ""
        lc.xkiro_key = "sk-xt-live-test"
        lc.xkiro_model = "qwen/qwen3.8-max:free"
        lc.xkiro_fallback_models = ["qwen/qwen3.7-plus:free"]
        lc.freemodel_key = ""
        lc.opencode_key = ""
        lc.groq_key = ""
        lc.gemini_key = ""
        lc.openrouter_key = ""
        lc.cerebras_key = ""
        lc.anthropic_key = ""
        lc.ollama_base_url = ""
        lc.publish_status = AsyncMock()

        calls = []
        clock = {"t": 1000.0}

        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            calls.append((request.url.host, body["model"], request.extensions.get("timeout", {}).get("read")))
            if request.url.host == "api.tokenrouter.com":
                clock["t"] += 15.0  # capped below 28s so >= 12s remains for xKiro!
                raise httpx.ReadTimeout("tr stalled", request=request)
            clock["t"] += 8.9
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "action": "ENTER_PUT",
                                        "direction": "BEARISH",
                                        "setup": "TREND_PULLBACK_TO_VALUE",
                                        "symbol": "OPT:NIFTY:26050PE",
                                        "lots": 1,
                                        "confidence": 93,
                                        "direction_confidence": 93,
                                        "setup_confidence": 93,
                                        "entry_confidence": 93,
                                        "reason": "xKiro rescued Fast-Track confirmation cleanly",
                                    }
                                )
                            }
                        }
                    ]
                },
            )

        lc._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
        payload = json.dumps({"part_b_current_market_state": {}})
        try:
            with patch.object(lc, "_monotonic", side_effect=lambda: clock["t"]):
                dec = await lc.get_decision("sys", payload, session_ctx=_open_ctx(13, 30), max_total_wait_s=28.0)
        finally:
            await lc.shutdown()

        self.assertIsNotNone(dec)
        self.assertEqual(dec["provider"], "xkiro")
        self.assertEqual(dec["action"], "ENTER_PUT")
        self.assertTrue(dec["risk_controls"]["execution_authorized"])
        self.assertEqual(calls[0][0], "api.tokenrouter.com")
        self.assertLessEqual(float(calls[0][2] or 99.0), 15.0)
        self.assertEqual(calls[1][0], "api.xkiro.com")

    async def test_xkiro_model_scoped_403_pivots_and_opencode_free_limit_cools_cleanly(self):
        lc = LLMClient()
        lc.tokenrouter_keys = []
        lc.tokenrouter_key = ""
        lc.xkiro_key = "sk-xt-test"
        lc.xkiro_model = "openai/gpt-6.1-terra:free"
        lc.xkiro_fallback_models = ["qwen/qwen3.7-plus:free"]
        lc.freemodel_key = ""
        lc.opencode_key = "oc_sk_test"
        lc.opencode_model = "deepseek-v4.1-flash-free"
        lc.opencode_fallback_models = ["jev-1.13-free", "big-pickle"]
        lc.groq_key = ""
        lc.gemini_key = ""
        lc.openrouter_key = ""
        lc.cerebras_key = ""
        lc.anthropic_key = ""
        lc.ollama_base_url = ""
        lc.publish_status = AsyncMock()

        seen = []

        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen.append((request.url.host, body["model"], request.headers.get("x-opencode-session")))
            if request.url.host == "api.xkiro.com":
                if body["model"] == "openai/gpt-6.1-terra:free":
                    return httpx.Response(
                        403,
                        json={
                            "error": {
                                "message": 'The free promotion for model "openai/gpt-6.1-terra:free" has ended.',
                                "type": "permission_error",
                                "code": "model_discontinued",
                            }
                        },
                    )
                return httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "content": json.dumps(
                                        {"action": "OBSERVE", "direction": "NEUTRAL", "confidence": 74, "reason": "xkiro ok"}
                                    )
                                }
                            }
                        ]
                    },
                )
            # OpenCode endpoint
            return httpx.Response(
                429,
                json={
                    "type": "error",
                    "error": {
                        "type": "FreeUsageLimitError",
                        "message": "Free usage limit reached. Free models work in OpenCode; subscribe to OpenCode Go.",
                    },
                },
            )

        lc._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
        try:
            # 1) Model-scoped 403 on xKiro cools ONLY that model and pivots immediately to qwen3.7-plus:free
            xk_res = await lc._call_xkiro("sys", "usr")
            self.assertIsNotNone(xk_res)
            self.assertEqual(lc.provider_status["xkiro"]["model"], "qwen/qwen3.7-plus:free")
            self.assertGreater(lc._xkiro_model_cooldowns.get("openai/gpt-6.1-terra:free", 0.0), time.time() + 900.0)

            # 2) OpenCode FreeUsageLimitError halts cascade on first hit (doesn't waste calls on 3 free models) & cools 1800s
            seen.clear()
            oc_res = await lc._call_opencode("sys", "usr")
            self.assertIsNone(oc_res)
            self.assertEqual(len(seen), 1)
            self.assertEqual(seen[0][2], lc.opencode_session_id)
            self.assertEqual(lc.provider_status["opencode"]["status"], "QUOTA_EXHAUSTED")
            self.assertTrue(lc._is_provider_cooling("opencode"))
        finally:
            await lc.shutdown()

    async def test_tokenrouter_all_key_429_streak_escalates_and_resets_on_ok(self):
        lc = LLMClient()
        lc.tokenrouter_keys = ["tr-k1"]
        lc.tokenrouter_key = "tr-k1"
        lc.tokenrouter_model = "deepseek/deepseek-v4.1-flash-1214-free"
        lc.tokenrouter_fallback_model = ""
        mode = {"s": "429"}

        def _handler(request: httpx.Request) -> httpx.Response:
            if mode["s"] == "429":
                return httpx.Response(429, json={"error": {"message": "limit"}})
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": json.dumps({"action": "OBSERVE", "direction": "NEUTRAL", "confidence": 70, "reason": "ok"})}}]},
            )

        lc._client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
        try:
            await lc._call_tokenrouter("sys", "usr")
            w1 = lc._rate_limit_until["tokenrouter"] - time.time()
            lc._tokenrouter_key_cooldowns.clear()
            await lc._call_tokenrouter("sys", "usr")
            w2 = lc._rate_limit_until["tokenrouter"] - time.time()
            self.assertGreater(w2, w1 + 50.0)
            mode["s"] = "ok"
            res = await lc._call_tokenrouter("sys", "usr")
            self.assertIsNotNone(res)
            self.assertEqual(lc._tokenrouter_429_streak, 0)
        finally:
            await lc.shutdown()

    async def test_macro_node_bz_f_v8_fallback_and_alphavantage_cache_and_quota_backoff(self):
        node = MacroDataNode()

        def _mock_history(sym: str):
            if sym == "BZ=F":
                return pd.DataFrame()  # empty history like live $BZ=F issue
            return pd.DataFrame({"Close": [107.0, 107.45]})

        v8_calls = []

        def _mock_v8(sym: str):
            v8_calls.append(sym)
            if sym == "BZ=F":
                return {"price": 90.26, "prev": 90.15, "change": 0.11}
            return {}

        fake_ticker = MagicMock()
        fake_yf = SimpleNamespace(Ticker=lambda sym: SimpleNamespace(history=lambda period="5d": _mock_history(sym)))

        with (
            patch.dict(sys.modules, {"yfinance": fake_yf}),
            patch.object(node, "_fetch_yahoo_v8_chart_sync", side_effect=_mock_v8),
        ):
            d1 = node._fetch_yahoo_sync()
            self.assertEqual(d1["CRUDE"], 90.26)
            self.assertEqual(d1["CRUDE_prev"], 90.15)
            self.assertEqual(d1["CRUDE_change"], 0.11)
            self.assertGreater(node._yf_cooldown_until.get("BZ=F", 0.0), time.time() + 10000.0)

            # Second call should NOT retry yf for BZ=F (on 6h cooldown), going straight to v8 fallback
            d2 = node._fetch_yahoo_sync()
            self.assertEqual(d2["CRUDE"], 90.26)
            self.assertEqual(v8_calls, ["BZ=F", "BZ=F"])

        # Test AlphaVantage daily cache + rate-limit Information backoff
        av_calls = []
        av_mode = {"state": "ok"}

        class _FakeAsyncClient:
            def __init__(self, *a, **kw):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            async def get(self, url, *a, **kw):
                av_calls.append(url)
                if av_mode["state"] == "limit":
                    return httpx.Response(200, json={"Information": "Our standard API rate limit is 25 requests per day."})
                return httpx.Response(200, json={"data": [{"value": "88.45"}]})

        with (
            patch.object(settings, "ALPHA_VANTAGE_API_KEY", "test-av-key"),
            patch("data_ingestion.macro_node.httpx.AsyncClient", _FakeAsyncClient),
        ):
            # 1) Cache miss -> requests ONLY missing key (CRUDE), caches 4h
            res_ok = await node.fetch_alphavantage_fallback(missing_keys={"CRUDE"})
            self.assertEqual(res_ok, {"CRUDE": 88.45})
            self.assertEqual(len(av_calls), 1)
            self.assertIn("function=BRENT", av_calls[0])

            # 2) Cache hit within 4h -> 0 HTTP requests
            res_cached = await node.fetch_alphavantage_fallback(missing_keys={"CRUDE"})
            self.assertEqual(res_cached, {"CRUDE": 88.45})
            self.assertEqual(len(av_calls), 1)

            # 3) Limit notice -> backs off 6h with 0 further requests
            node._av_cache.clear()
            node._av_cache_ts = 0.0
            av_mode["state"] = "limit"
            res_lim1 = await node.fetch_alphavantage_fallback(missing_keys={"BOND_10Y", "CRUDE"})
            self.assertEqual(res_lim1, {})
            self.assertEqual(len(av_calls), 2)  # stopped after 1st Information notice!
            self.assertGreater(node._av_cooldown_until, time.time() + 10000.0)
            res_lim2 = await node.fetch_alphavantage_fallback(missing_keys={"CRUDE"})
            self.assertEqual(res_lim2, {})
            self.assertEqual(len(av_calls), 2)  # zero HTTP retries while cooling down!


if __name__ == "__main__":
    unittest.main()
