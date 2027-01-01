import asyncio
import datetime
import json
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytz

from core.redis_client import redis_db
from data_ingestion.live_market_poller import LiveMarketPoller
from data_ingestion.primary_node import PrimaryDataNode
from strategy_engine.brain import StrategyBrain
from strategy_engine.llm_client import LLMClient
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import StateBuilder

IST = pytz.timezone("Asia/Kolkata")


def _dec30_ctx(hour: int = 12, minute: int = 10) -> dict:
    dt = IST.localize(datetime.datetime(2026, 12, 30, hour, minute, 0))
    return {
        "is_market_open": True,
        "new_entries_allowed": True,
        "market_session": "MORNING_TREND" if hour < 12 else ("MIDDAY_CONSOLIDATION" if hour < 14 else "AFTERNOON_SESSION"),
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "trade_date": "2026-12-30",
        "day_of_week": "Wednesday",
        "minutes_since_open": (hour * 60 + minute) - (9 * 60 + 15),
        "ist_datetime": dt.isoformat(),
    }


def _dec30_base_state(
    *,
    hour: int,
    minute: int,
    spot: float,
    vwap: float,
    ema9: float,
    ema21: float,
    mom5: float,
    mom15: float,
    adx: float,
    rsi: float,
    orb_state: str,
    dcvd: int,
    vix: float = 12.90,
    oi_unwind: str = "NONE",
    pe_5m: int = 0,
    pe_15m: int = 0,
    late_put_chase: bool = False,
    pullback_curl: str = "",
    gamma_reg: str = "LONG_GAMMA_PIN",
    prev_5m_close: float = None,
) -> dict:
    atr_v = 22.0
    st = {
        "spot": spot,
        "momentum_5m_pts": mom5,
        "momentum_15m_pts": mom15,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema9_dist_pts": round(spot - ema9, 2),
        "ema21_dist_pts": round(spot - ema21, 2),
        "ema9_slope_pts": -5.0,
        "dist_from_ema9_atr": round((spot - ema9) / atr_v, 2),
        "ema_cross_5m": "BEARISH",
        "atr_5m_pts": atr_v,
        "adx14_5m": adx,
        "rsi14_5m": rsi,
        "rsi_divergence": "NONE",
        "market_structure": "LH_LL_DOWNTREND",
        "orb_high": 25468.40,
        "orb_low": 25284.80,
        "or_width_pts": 183.60,
        "orb_state": orb_state,
        "gap_type": "GAP_UP_FILLING",
        "day_high": 25496.30,
        "day_high_age_mins": (hour * 60 + minute) - (9 * 60 + 43),
        "day_low": spot - 5.0,
        "day_low_age_mins": 5,
        "drop_from_day_high_pts": round(25496.30 - spot, 2),
        "bounce_from_day_low_pts": 8.0,
        "drop_from_30m_high_pts": 22.0,
        "bounce_from_30m_low_pts": 5.0,
        "runway_to_vwap_pts": round(vwap - spot, 2),
        "late_call_chase": False,
        "late_put_chase": late_put_chase,
        "pullback_curl_signal": pullback_curl,
        "bars_5m_count": 30,
        **({"prev_5m_close": prev_5m_close} if prev_5m_close is not None else {}),
    }
    qi = {
        "oi_unwind_signal": oi_unwind,
        "oi_flow_bias": "BEARISH_CALL_WRITING",
        "gamma_regime": gamma_reg,
        "pin_risk": "LOW",
        "seller_trap_risk": "LOW",
        "breakout_momentum_override": "NONE",
        "ce_oi_shift_5m": 850_000,
        "pe_oi_shift_5m": pe_5m,
        "ce_oi_shift_15m": 2_500_000,
        "pe_oi_shift_15m": pe_15m,
        "smt_divergence": "NONE",
        "hw_momentum_5m_pct": -0.18,
        "hw_momentum_15m_pct": -0.34,
    }
    return {
        "market_date": "2026-12-30",
        "market_time": f"{hour:02d}:{minute:02d}:00",
        "session_context": _dec30_ctx(hour, minute),
        "expiry_context": {"dte_nifty": 5.2, "dte_banknifty": 25.2, "is_nifty_expiry_day": False},
        "prev_ohlc": {"NIFTY50": {"pdh": 25428.95, "pdl": 25141.80, "pivot": 25281.8}},
        "multi_day_memory": {
            "prior_sessions": [{"date": "2026-12-29", "nifty_high": 25428.95, "nifty_low": 25141.80}],
            "anchors": {"nifty_3d_high": 25526.0, "nifty_3d_low": 25141.80, "nifty_5d_vwap": 25310.1},
        },
        "orderflow": {
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": dcvd * 3,
            "nifty_cvd_zscore": -1.5,
        },
        "quant_intel": qi,
        "options_data": {"NIFTY_GEX": -250.0, "NIFTY_MAXPAIN": 25300.0, "chain": {"NIFTY": {}}},
        "indices": {
            "NIFTY50": {"ltp": spot, "spot_eq_vwap": vwap, "vwap": vwap, "high": 25496.30, "low": spot - 5.0, "short_term": st},
            "BANKNIFTY": {
                "ltp": spot * 2.48,
                "spot_eq_vwap": vwap * 2.48 + 120.0,
                "vwap": vwap * 2.48 + 120.0,
                "short_term": {"momentum_5m_pts": -35.0, "momentum_15m_pts": -65.0, "ema_cross_5m": "BEARISH"},
            },
            "INDIAVIX": {"ltp": vix, "pct_change": 1.2},
        },
        "macro_embargo": {"embargo_active": False},
    }


class TestDec30Regressions(unittest.IsolatedAsyncioTestCase):
    async def test_dec30_1110_fresh_wide_orb_breakdown_and_1210_pullback_curl_pass_while_pdl_trap_stays_blocked(self):
        # 1) Dec 30 11:10: fresh breakdown just below wide ORB_LOW (25284.8) with -133.6pt VWAP offset & VIX 12.80
        #    MUST unlock instead of being deadlocked by static -115/-125pt VWAP caps.
        s_1110 = _dec30_base_state(
            hour=11, minute=10, spot=25281.4, vwap=25415.0, ema9=25315.0, ema21=25345.0,
            mom5=-35.2, mom15=-68.9, adx=30.3, rsi=24.0, orb_state="BELOW_ORB_LOW",
            dcvd=-19000, vix=12.80, oi_unwind="PUT_WRITERS_UNWINDING", pe_5m=-1_600_000, pe_15m=-4_700_000,
            prev_5m_close=25280.2,
        )
        qa_1110 = evaluate_quant_alpha(s_1110, "NIFTY50")
        self.assertEqual(qa_1110["recommended_action"], "ENTER_PUT")
        self.assertEqual(qa_1110["playbook"], "SQUEEZE_WRITER_UNWIND")

        # 2) Dec 30 12:10: clean EMA9 BEARISH_PULLBACK_CURL (-0.74 ATR from EMA9, ADX 36.8, RSI 32.1, VIX 12.90,
        #    107.6pt above PDL 25141.8) passes BOTH QuantAlpha AND RiskManager._check_anti_late_chase despite late_put_chase=True!
        s_1210 = _dec30_base_state(
            hour=12, minute=10, spot=25249.4, vwap=25387.3, ema9=25265.7, ema21=25288.0,
            mom5=-20.4, mom15=-20.2, adx=36.8, rsi=32.1, orb_state="BELOW_ORB_LOW",
            dcvd=-8500, vix=12.90, oi_unwind="NONE", pe_5m=-200_000, pe_15m=-400_000,
            late_put_chase=True, pullback_curl="BEARISH_PULLBACK_CURL", prev_5m_close=25251.0,
        )
        qa_1210 = evaluate_quant_alpha(s_1210, "NIFTY50")
        self.assertEqual(qa_1210["recommended_action"], "ENTER_PUT")
        self.assertEqual(qa_1210["playbook"], "TREND_PULLBACK_TO_VALUE")

        rm = RiskManager(mode="PAPER")
        dec_1210 = {
            "action": "ENTER_PUT",
            "direction": "BEARISH",
            "setup": "TREND_PULLBACK_TO_VALUE",
            "symbol": "OPT:NIFTY:25350PE",
            "confidence": qa_1210["signal_confidence"],
            "entry_confidence": qa_1210["signal_confidence"],
            "_session_ctx": s_1210["session_context"],
            "_short_term": s_1210["indices"]["NIFTY50"]["short_term"],
            "_bn_short_term": s_1210["indices"]["BANKNIFTY"]["short_term"],
            "_quant_intel": s_1210["quant_intel"],
            "_quant_signal": qa_1210,
            "_orderflow": s_1210["orderflow"],
            "_prev_ohlc": s_1210["prev_ohlc"],
            "_multi_day_memory": s_1210["multi_day_memory"],
            "_spot_px": 25249.4,
            "_vix_ltp": 12.90,
            "_vix_chg_pct": 1.2,
        }
        chase_res = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25350PE", dec_1210)
        self.assertIsNone(chase_res)

        # 2b) Dec 30 12:15: post-bounce breakdown with stale RSI BULLISH_DIV (exhaustion=1.0, mom5=-24.2, mom15=-31.4,
        #     no bullish candle/decel/OC reversal) must NOT trigger a false bottom_trap_active lockout!
        s_1215 = _dec30_base_state(
            hour=12, minute=15, spot=25225.2, vwap=25387.3, ema9=25261.5, ema21=25285.0,
            mom5=-24.2, mom15=-31.4, adx=37.6, rsi=28.5, orb_state="BELOW_ORB_LOW",
            dcvd=-15000, vix=13.00, oi_unwind="NONE", pe_5m=-300_000, pe_15m=-500_000,
            late_put_chase=True, pullback_curl="BEARISH_PULLBACK_CURL", prev_5m_close=25225.2,
        )
        s_1215["indices"]["NIFTY50"]["short_term"]["atr_5m_pts"] = 29.0
        s_1215["indices"]["NIFTY50"]["short_term"]["dist_from_ema9_atr"] = -1.25
        s_1215["indices"]["NIFTY50"]["short_term"]["rsi_divergence"] = "BULLISH_DIV"
        qa_1215 = evaluate_quant_alpha(s_1215, "NIFTY50")
        self.assertFalse(qa_1215["bottom_trap_active"])
        self.assertEqual(qa_1215["recommended_action"], "ENTER_PUT")
        self.assertEqual(qa_1215["playbook"], "TREND_PULLBACK_TO_VALUE")

        # 3) Negative control: Dec 30 12:55 spot sitting only +13.2pt above unbroken PDL 25141.8
        #    MUST STILL BE BLOCKED even with BEARISH_PULLBACK_CURL & ADX 36.8!
        s_pdl_trap = _dec30_base_state(
            hour=12, minute=55, spot=25155.0, vwap=25375.0, ema9=25171.0, ema21=25195.0,
            mom5=-20.4, mom15=-22.0, adx=36.8, rsi=32.1, orb_state="BELOW_ORB_LOW",
            dcvd=-8500, vix=13.20, oi_unwind="NONE",
            late_put_chase=True, pullback_curl="BEARISH_PULLBACK_CURL", prev_5m_close=25158.0,
        )
        qa_trap = evaluate_quant_alpha(s_pdl_trap, "NIFTY50")
        self.assertEqual(qa_trap["recommended_action"], "OBSERVE")

        dec_trap = dict(dec_1210)
        dec_trap["_short_term"] = s_pdl_trap["indices"]["NIFTY50"]["short_term"]
        dec_trap["_spot_px"] = 25155.0
        chase_trap = await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25250PE", dec_trap)
        self.assertIsNotNone(chase_trap)

    async def test_freemodel_fasttrack_caps_single_hung_model_to_failover_within_cycle(self):
        lc = LLMClient()
        lc.tokenrouter_keys = ["tr-k1"]
        lc.tokenrouter_key = "tr-k1"
        lc.freemodel_key = "fm-key"
        lc.freemodel_model = "grok-4.7"
        lc.freemodel_fallback_models = ["grok-4.5", "deepseek-v4.1-flash-1017"]
        lc.xkiro_key = ""
        lc.opencode_key = ""
        lc.ollama_base_url = ""
        lc.publish_status = AsyncMock()
        # Simulate TokenRouter already on 429 cooldown like during Dec 30 13:16
        lc._rate_limit_until["tokenrouter"] = time.time() + 60.0

        seen = []
        clock = {"t": 5000.0}

        def _mono():
            return clock["t"]

        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen.append((body["model"], request.extensions.get("timeout", {}).get("read")))
            if body["model"] == "grok-4.7":
                clock["t"] += 15.5  # capped at 28.0 - 12.5 = 15.5s, leaving 12.5s >= 12.0s for backup
                raise httpx.ReadTimeout("grok-4.7 stalled", request=request)
            clock["t"] += 2.0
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
                                        "symbol": "OPT:NIFTY:25200PE",
                                        "lots": 1,
                                        "confidence": 94,
                                        "direction_confidence": 94,
                                        "setup_confidence": 94,
                                        "entry_confidence": 94,
                                        "reason": "grok-4.5 failover confirmed inside 28s Fast-Track window",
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
            with patch.object(lc, "_monotonic", side_effect=_mono):
                dec = await lc.get_decision(
                    "sys",
                    payload,
                    session_ctx=_dec30_ctx(13, 16),
                    max_total_wait_s=28.0,
                )
        finally:
            await lc.shutdown()

        self.assertIsNotNone(dec)
        self.assertEqual(dec["action"], "ENTER_PUT")
        self.assertEqual(seen[0][0], "grok-4.7")
        self.assertLessEqual(float(seen[0][1] or 99.0), 22.0)
        self.assertEqual(seen[1][0], "grok-4.5")

    def test_brain_flat_eval_cadence_throttles_observe_cycles_without_delaying_active_signals(self):
        brain = StrategyBrain(mode="PAPER")

        # 1) Flat + BELOW_ORB_LOW + NO_EDGE_WAIT (OBSERVE) -> 30.0s (not 12s quota-burn spam)
        st_obs = _dec30_base_state(
            hour=11, minute=20, spot=25257.1, vwap=25419.7, ema9=25321.1, ema21=25350.0,
            mom5=-18.0, mom15=-59.2, adx=32.2, rsi=19.0, orb_state="BELOW_ORB_LOW",
            dcvd=-12000, oi_unwind="PUT_WRITERS_UNWINDING",
        )
        st_obs["quant_signal"] = {"recommended_action": "OBSERVE", "reversal_detected": "NONE"}
        hot_obs, intv_obs = brain.compute_live_eval_timing(st_obs, has_open_positions=False)
        self.assertTrue(hot_obs)
        self.assertEqual(intv_obs, 30.0)

        # 2) Flat + active ENTER_PUT signal -> fast 12.0s cadence
        st_ent = dict(st_obs, quant_signal={"recommended_action": "ENTER_PUT", "reversal_detected": "NONE"})
        hot_ent, intv_ent = brain.compute_live_eval_timing(st_ent, has_open_positions=False)
        self.assertTrue(hot_ent)
        self.assertEqual(intv_ent, 12.0)

        # 3) Quiet chop -> 55.0s cadence
        st_quiet = {
            "quant_intel": {},
            "quant_signal": {"recommended_action": "OBSERVE"},
            "orderflow": {},
            "indices": {"NIFTY50": {"short_term": {"orb_state": "INSIDE_ORB", "momentum_5m_pts": 2.0}}},
            "factor_scorecard": {"summary_metrics": {"quant_conviction_score": 50.0}},
        }
        hot_q, intv_q = brain.compute_live_eval_timing(st_quiet, has_open_positions=False)
        self.assertFalse(hot_q)
        self.assertEqual(intv_q, 55.0)

    async def test_prompts_allow_wide_orb_squeeze_and_pullback_curl_while_keeping_sr_vetoes(self):
        st = _dec30_base_state(
            hour=10, minute=51, spot=25354.5, vwap=25406.0, ema9=25388.1, ema21=25405.0,
            mom5=-15.3, mom15=-41.1, adx=26.1, rsi=31.6, orb_state="INSIDE_ORB",
            dcvd=-18400, vix=12.68, oi_unwind="PUT_WRITERS_UNWINDING", pe_15m=-3_250_000,
        )
        sb = StateBuilder()
        payload = json.loads(sb.build_tripartite_llm_payload(st))
        part_d = payload["part_d_cognitive_instructions"]
        self.assertIn("SQUEEZE_WRITER_UNWIND", part_d["patience_rule"])
        self.assertIn("INSIDE_ORB", part_d["patience_rule"])
        self.assertIn("VIX >= 13.0", part_d["patience_rule"])
        self.assertIn("TREND_PULLBACK_TO_VALUE", part_d["anti_late_chase_rule"])
        self.assertIn("DO NOT veto it solely because `validated_playbook == false`", part_d["hold_vs_observe_rule"])
        self.assertIn("PDH/PDL", part_d["hold_vs_observe_rule"])

        sys_prompt = await sb.get_system_prompt(is_open=True, session_ctx=_dec30_ctx(10, 51))
        self.assertIn("do NOT veto Fast-Track `SQUEEZE_WRITER_UNWIND` or `FAILED_AUCTION_REVERSAL`", sys_prompt)
        self.assertIn("NARROW_ORB_TREND_DAY", sys_prompt)

    async def test_upstox_ws_and_nse_poller_ignore_zero_ltp_futures_ticks(self):
        store = {}

        async def _fake_set(key, val, expire=None):
            store[key] = val

        async def _fake_get(key):
            return store.get(key)

        node = PrimaryDataNode()
        node.token_manager.key_to_symbol = {"NSE_FO|58875": "FUT:NIFTY:CURR"}
        node.token_manager.fut_expiries = {"NIFTY": "2027-01-25"}
        node.token_manager.option_expiries = {}

        valid_tick = {
            "feeds": {
                "NSE_FO|58875": {
                    "fullFeed": {
                        "marketFF": {
                            "ltpc": {"ltp": 25150.0, "cp": 25390.0},
                            "vtt": 120000,
                            "oi": 4500000,
                            "atp": 25435.32,
                            "marketOHLC": {"ohlc": [{"interval": "1d", "open": 25450.0, "high": 25610.0, "low": 25090.0, "close": 25150.0}]},
                        }
                    }
                }
            }
        }
        zero_post_close_tick = {
            "feeds": {
                "NSE_FO|58875": {
                    "fullFeed": {
                        "marketFF": {
                            "ltpc": {"ltp": 0.0, "cp": 0.0},
                            "vtt": 0,
                            "oi": 0,
                            "atp": 0.0,
                        }
                    }
                }
            }
        }
        zero_ltpc_tick = {"feeds": {"NSE_FO|58875": {"ltpc": {"ltp": 0.0, "cp": 0.0}}}}

        with (
            patch.object(redis_db, "set_json", side_effect=_fake_set),
            patch.object(redis_db, "get_json", side_effect=_fake_get),
            patch.object(redis_db, "publish_message", AsyncMock()),
        ):
            await node.process_tick(valid_tick)
            self.assertEqual(store["LTP:FUT:NIFTY:CURR"]["ltp"], 25150.0)
            self.assertEqual(store["LTP:FUT:NIFTY:CURR"]["expiry_date"], "2027-01-25")

            # Post-close 15:45:00 zeroed WS heartbeats must NOT wipe out valid settled futures price!
            await node.process_tick(zero_post_close_tick)
            await node.process_tick(zero_ltpc_tick)
            self.assertEqual(store["LTP:FUT:NIFTY:CURR"]["ltp"], 25150.0)

        # NSE derivatives fallback must also reject lastPrice == 0.0
        poller = LiveMarketPoller()
        fake_sess = MagicMock()
        r_deriv = MagicMock(status_code=200)
        r_deriv.json.return_value = {
            "data": [{"instrumentType": "FUTIDX", "expiryDate": "25-Jan-2027", "lastPrice": 0.0, "totalTradedVolume": 0}]
        }
        r_info = MagicMock(status_code=200)
        r_info.json.return_value = {"expiryDates": ["05-Jan-2027"]}
        r_oc = MagicMock(status_code=200)
        r_oc.json.return_value = {"records": {"data": []}}
        fake_sess.get.side_effect = [r_deriv, r_info, r_oc]
        poller._get_nse_session = lambda: fake_sess
        nse_res = poller._fetch_nse_derivatives_sync("NIFTY", 25078.65)
        self.assertIsNone(nse_res["futures"])

    async def test_risk_manager_flow_guards_sync_pullback_curl_and_stale_rsi_div(self):
        """
        Simulation-caught regression: RiskManager.evaluate_extended_trend_and_flow_guards must
        mirror QuantAlpha's pullback-curl (RSI > 22.0) and stale-RSI_DIV exemption while still
        blocking true SMT divergence traps and sub-22.0 RSI capitulation extremes.
        """
        rm = RiskManager(mode="PAPER")
        ctx = _dec30_ctx(13, 9)
        state_1309 = _dec30_base_state(
            hour=13,
            minute=9,
            spot=25129.2,
            vwap=25365.0,
            ema9=25158.0,
            ema21=25190.0,
            mom5=-24.0,
            mom15=-36.0,
            adx=50.8,
            rsi=22.6,
            orb_state="BELOW_ORB_LOW",
            dcvd=-22000,
            late_put_chase=True,
            pullback_curl="BEARISH_PULLBACK_CURL",
            prev_5m_close=25132.0,
        )
        st_curl_low_rsi = state_1309["indices"]["NIFTY50"]["short_term"]
        st_curl_low_rsi["vwap_zscore"] = -2.2
        st_curl_low_rsi["bounce_from_day_low_pts"] = 5.6
        st_curl_low_rsi["bounce_from_30m_low_pts"] = 5.6
        st_curl_low_rsi["day_low"] = 25080.0
        st_curl_low_rsi["rsi_divergence"] = "BULLISH_DIV"
        st_curl_low_rsi["exhaustion_ratio"] = 1.0
        st_curl_low_rsi["candle_pattern"] = "NONE"
        st_curl_low_rsi["momentum_deceleration"] = "NONE"

        decision = {
            "setup": "TREND_PULLBACK_TO_VALUE",
            "confidence": 97,
            "entry_confidence": 97,
            "factor_audit": {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": -100.0, "dominant_bias": "BEARISH"}},
            "_session_ctx": ctx,
            "_short_term": st_curl_low_rsi,
            "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "BEARISH_CALL_WRITING", "oi_unwind_signal": "NONE"},
            "_quant_signal": {"playbook": "TREND_PULLBACK_TO_VALUE", "signal_confidence": 97, "is_reversal_play": False},
            "_orderflow": {"delta_nifty_cvd_1m": -22000, "delta_nifty_cvd_3m": -54000},
            "_prev_ohlc": {"NIFTY50": {"pdh": 25428.95, "pdl": 25141.80}},
            "_multi_day_memory": {"anchors": {"nifty_3d_low": 25141.80, "nifty_5d_vwap": 25310.10}},
            "_spot_px": 25129.2,
            "_vix_ltp": 13.1,
            "_vix_chg_pct": 0.5,
        }
        self.assertIsNone(await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25250PE", decision, is_scalp_setup=False))

        # True SMT divergence must STILL block even on a pullback curl
        smt_dec = dict(decision, _quant_intel={**decision["_quant_intel"], "smt_divergence": "BULLISH_SMT_DIVERGENCE"})
        self.assertEqual(
            await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25250PE", smt_dec, is_scalp_setup=False),
            "SMART_MONEY_BOTTOM_TRAP:BULLISH_DIVERGENCE",
        )

        # Extreme RSI <= 22.0 must STILL block even on a pullback curl (both via anti-chase & direct flow guard)
        extreme_rsi_dec = dict(decision, _short_term={**st_curl_low_rsi, "rsi14_5m": 21.5})
        self.assertEqual(
            await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25250PE", extreme_rsi_dec, is_scalp_setup=False),
            "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION",
        )
        extreme_rsi_nocurl_flag = dict(decision, _short_term={**st_curl_low_rsi, "rsi14_5m": 21.5, "late_put_chase": False})
        self.assertEqual(
            await rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25250PE", extreme_rsi_nocurl_flag, is_scalp_setup=False),
            "SNIPER_OVEREXTENDED_EXHAUSTION:RSI_LOW",
        )


if __name__ == "__main__":
    unittest.main()
