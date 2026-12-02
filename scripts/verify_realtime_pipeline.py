import asyncio
import json
import os
import sys
import tempfile
import time

sys.path.insert(0, ".")

from core.config import settings
from core.redis_client import redis_db
from data_ingestion.daily_node import DailyDataNode
from data_ingestion.greeks_engine import GreeksEngine
from data_ingestion.eod_summarizer import EODSummarizer
from data_ingestion.live_market_poller import HEAVYWEIGHT_SYMBOLS, LiveMarketPoller
from data_ingestion.macro_node import MacroDataNode
from data_ingestion.orderflow_engine import OrderflowEngine
from data_ingestion.primary_node import PrimaryDataNode
from execution_engine.groww_router import GrowwRouter
from execution_engine.paper_trader import PaperTrader
from strategy_engine.llm_client import LLMClient
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import (
    StateBuilder,
    compute_institutional_quant_intel,
    compute_short_term_technicals,
)


def run_offline_unit_checks():
    print("=== 1. OFFLINE UNIT CHECKS (Upstox V3, Greeks, PaperTrader, StateBuilder, Contract 1) ===")
    pnode = PrimaryDataNode()
    v3_tick = {
        "feeds": {
            "NSE_INDEX|India VIX": {
                "fullFeed": {
                    "indexFF": {
                        "ltpc": {"ltp": 16.81, "cp": 17.67},
                        "marketOHLC": {"ohlc": [{"interval": "1d", "open": 17.67, "high": 17.91, "low": 16.68, "close": 16.81}]},
                    }
                }
            },
            "NSE_INDEX|Nifty 50": {
                "fullFeed": {
                    "indexFF": {
                        "ltpc": {"ltp": 25884.50, "cp": 25819.25},
                        "marketOHLC": {"ohlc": [{"interval": "1d", "open": 25873.2, "high": 25974.95, "low": 25733.5, "close": 25884.5}]},
                    }
                }
            },
        }
    }
    asyncio.run(pnode.process_tick(v3_tick))

    async def verify_mem():
        vix = await redis_db.get_json("LTP:INDEX:INDIAVIX")
        n50 = await redis_db.get_json("LTP:INDEX:NIFTY50")
        assert vix and vix["ltp"] == 16.81 and vix["change"] == -0.86, f"Bad VIX tick: {vix}"
        assert n50 and n50["ltp"] == 25884.5 and n50["source"] == "upstox_ws", f"Bad N50 tick: {n50}"
        print(f"  Upstox V3 indexFF verified -> VIX={vix['ltp']} ({vix['change']}), NIFTY={n50['ltp']}")

        # Upstox Option marketFF prev_oi / delta_oi preservation + 27-heavyweight coverage check
        pnode._opt_prev_oi["OPT:NIFTY:25850CE"] = 100000
        pnode.token_manager.key_to_symbol["NSE_FO|TEST25850CE"] = "OPT:NIFTY:25850CE"
        await pnode.process_tick({
            "feeds": {
                "NSE_FO|TEST25850CE": {
                    "fullFeed": {
                        "marketFF": {
                            "ltpc": {"ltp": 145.5, "cp": 130.0},
                            "vtt": 550000,
                            "oi": 142500,
                            "tbq": 25000,
                            "tsq": 10000,
                        }
                    }
                }
            }
        })
        opt_tick = await redis_db.get_json("LTP:OPT:NIFTY:25850CE")
        assert opt_tick and opt_tick["delta_oi"] == 42500 and len(HEAVYWEIGHT_SYMBOLS) == 27, f"Bad OPT delta_oi: {opt_tick}"
        print(f"  Upstox V3 marketFF delta_oi & 27-HW verified -> delta_oi={opt_tick['delta_oi']}, OBI={opt_tick['imbalance']}")

        # PaperTrader L2 depth + normalized OPT symbol test
        await redis_db.set_json(
            "LTP:OPT:NIFTY:25700CE",
            {
                "ltp": 140.0,
                "bid": 139.5,
                "ask": 141.0,
                "bid_ask": {"depth": [{"bidP": 139.5, "bidQ": 650, "askP": 141.0, "askQ": 650}]},
            },
        )
        pt = PaperTrader()
        order_id, _ = await pt.place_order("NIFTY25700CE", 65, "BUY", "MKT")
        assert order_id and "PAPER_" in order_id, "PaperTrader failed to normalize OPT key / fill on askP"
        pos = pt.open_positions["NIFTY25700CE"]
        assert abs(pos["avg_price"] - 141.03) < 0.1, f"Expected ask slippage fill ~141.03, got {pos}"
        # Clamped over-sized SELL must close cleanly to 0 and never flip long position to SHORT
        close_id, _ = await pt.place_order("NIFTY25700CE", 195, "SELL", "MKT")
        assert close_id is not None and "NIFTY25700CE" not in pt.open_positions, "Over-sized SELL should clamp and close flat!"
        blocked_id, _ = await pt.place_order("NIFTY25700CE", 65, "SELL", "MKT")
        assert blocked_id is None, "Flat naked SELL must be blocked!"
        print(f"  PaperTrader L2 fill & long-only guard verified -> {order_id} @ ₹{pos['avg_price']}")

        # Heavyweight Upstox WS key fallback (change / pct_change -> day_change / day_change_pct)
        await redis_db.set_json(
            "LTP:EQ:RELIANCE",
            {"ltp": 1375.5, "close": 1396.2, "change": -20.7, "pct_change": -1.48, "volume": 1000000, "source": "upstox_ws"},
        )
        # StateBuilder rolling delta + Tripartite compression
        sb = StateBuilder()
        t_old = time.time() - 62.0
        sb._history_snapshots.append((
            t_old,
            {
                "indices": {
                    "NIFTY50": {"ltp": 25850.0, "volume": 100000, "dist_to_vwap": 10.0},
                    "BANKNIFTY": {"ltp": 63200.0, "volume": 50000, "dist_to_vwap": 5.0},
                    "NIFTYIT": {"ltp": 32900.0, "volume": 20000},
                    "INDIAVIX": {"ltp": 16.5},
                },
                "orderflow": {"NIFTY_CVD": 1000, "BANKNIFTY_CVD": -500},
                "heavyweights": {},
                "options_data": {"chain": {}},
            },
        ))
        state = await sb.build_market_state_dict()
        assert state["indices"]["NIFTY50"]["delta_price_1m"] == 34.5, f"Unexpected 1m delta: {state['indices']['NIFTY50']}"
        rel_hw = state.get("heavyweights", {}).get("RELIANCE", {})
        assert rel_hw.get("day_change_pct") == -1.48, f"Expected Upstox pct_change mapped to day_change_pct, got {rel_hw}"
        tri_str = sb.build_tripartite_llm_payload(state)
        tri = json.loads(tri_str)
        assert "part_a_previous_decision" in tri and "part_b_current_market_state" in tri and "part_c_current_execution_state" in tri
        print(f"  StateBuilder 1m delta & Upstox HW chg verified -> delta_price_1m=+{state['indices']['NIFTY50']['delta_price_1m']}, RELIANCE={rel_hw.get('day_change_pct')}%")

        # Quant RAG Trend-Down Recognition Check (must NOT misclassify -1.05% trend day as Midday Chop)
        rag_res = sb.rag_engine.search_similar_regimes({
            "indices": {
                "NIFTY50": {"ltp": 25620.0, "vwap": 25839.0, "day_change_pct": -1.05, "futures_premium": 114.0},
                "INDIAVIX": {"ltp": 16.5, "pct_change": -2.0},
            },
            "orderflow": {"NIFTY_CVD": -2500000, "NIFTY_PCR": 0.70, "AD_RATIO": 0.23},
            "options_data": {
                "NIFTY_GEX": 2.2e11,
                "NIFTY_MAXPAIN": 25700.0,
                "chain": {"NIFTY": {"25700CE": {"delta_oi": 1500000}, "25700PE": {"delta_oi": -900000}}},
            },
            "heavyweights": {
                "HDFCBANK": {"day_change_pct": -0.9, "imbalance": 0.9},
                "RELIANCE": {"day_change_pct": -1.4, "imbalance": 1.2},
                "INFY": {"day_change_pct": -2.3, "imbalance": 0.4},
                "TCS": {"day_change_pct": -2.1, "imbalance": 0.3},
            },
            "multi_day_memory": {"anchors": {"fii_index_futures_long_pct": 52.0}},
        })
        assert "Breakdown" in rag_res["matched_archetype"] or "Liquidation" in rag_res["matched_archetype"], f"RAG misclassified trend-down day: {rag_res}"
        print(f"  Quant RAG trend recognition verified -> {rag_res['matched_archetype']} ({rag_res['similarity_score']}%)")

        # LLMClient Contract 1 verification (blocks UNAVAILABLE/low-conf, authorizes clean >=78% Paper trend entry)
        lc = LLMClient()
        low_conf = lc._enforce_contract1({
            "action": "ENTER_CALL",
            "symbol": "OPT:NIFTY:25700CE",
            "lots": 2,
            "confidence": 70,
            "reason": "Early unconfirmed attempt",
            "factor_audit": {
                "factors": [
                    {"id": 1, "name": "Nifty Spot", "status": "UNAVAILABLE", "evidence": "MISSING", "critical": True},
                    {"id": 2, "name": "Futures", "status": "CONFLICTING", "evidence": "BEARISH", "critical": True},
                ]
            },
        })
        assert low_conf["action"] == "OBSERVE" and low_conf["risk_controls"]["execution_authorized"] is False
        assert low_conf["factor_audit"]["summary_metrics"]["critical_failures"] == 1
        assert len(low_conf["reason"]) > 20, "Reason should be preserved with audit note!"

        trend_ok = lc._enforce_contract1({
            "action": "ENTER_PUT",
            "symbol": "OPT:NIFTY:25600PE",
            "lots": 1,
            "confidence": 84,
            "reason": "Clean -1.05% breakdown below VWAP & PDL",
            "factor_audit": {
                "factors": [
                    {"id": 1, "name": "Nifty Spot", "status": "AVAILABLE", "evidence": "BEARISH", "critical": True},
                    {"id": 2, "name": "FII EOD", "status": "CONFLICTING", "evidence": "BULLISH", "critical": True},
                ]
            },
        })
        assert trend_ok["action"] == "ENTER_PUT" and trend_ok["risk_controls"]["execution_authorized"] is True
        print(f"  Contract 1 Python Guardrails verified -> low_conf={low_conf['action']}(False), trend={trend_ok['action']}(True)")

        # Situational Awareness: Session Engine, 32-Factor Scorecard, Stale-Decision Expiry & Risk Gates
        import datetime as _dt
        import pytz as _pytz
        from strategy_engine.state_builder import (
            IST,
            build_closed_session_fallback_decision,
            compute_32_factor_audit,
            get_market_session_context,
            is_decision_stale_for_session,
        )

        # Pick deterministic weekday & weekend timestamps in November 2026 (2026-11-28 Sat, 2026-11-25 Wed)
        sat_ctx = get_market_session_context(IST.localize(_dt.datetime(2026, 11, 28, 23, 37, 27)))
        assert sat_ctx["market_session"] == "WEEKEND" and not sat_ctx["is_market_open"] and not sat_ctx["new_entries_allowed"]
        wed_morning = get_market_session_context(IST.localize(_dt.datetime(2026, 11, 25, 10, 30, 0)))
        assert wed_morning["market_session"] == "MORNING_TREND" and wed_morning["is_market_open"] and wed_morning["new_entries_allowed"]
        wed_closing = get_market_session_context(IST.localize(_dt.datetime(2026, 11, 25, 15, 6, 0)))
        assert wed_closing["market_session"] == "CLOSING_WINDOW" and wed_closing["is_market_open"] and not wed_closing["new_entries_allowed"]
        wed_sqoff = get_market_session_context(IST.localize(_dt.datetime(2026, 11, 25, 15, 15, 30)))
        assert wed_sqoff["market_session"] == "SQUARE_OFF_ONLY" and wed_sqoff["square_off_window"] and not wed_sqoff["new_entries_allowed"]
        wed_post = get_market_session_context(IST.localize(_dt.datetime(2026, 11, 25, 15, 41, 0)))
        assert wed_post["market_session"] == "POST_CLOSE" and not wed_post["is_market_open"]

        friday_stale_hold = {
            "decision_id": "DEC_152930",
            "timestamp": "2026-11-27T15:29:30+05:30",
            "action": "HOLD",
            "direction": "BEARISH",
            "confidence": 89,
            "symbol": "OPT:NIFTY:25600PE",
        }
        assert is_decision_stale_for_session(friday_stale_hold, sat_ctx, has_open_positions=False) is True

        sample_state = {
            "session_context": sat_ctx,
            "indices": {
                "NIFTY50": {"ltp": 25593.85, "day_change_pct": -1.12, "vwap": 25814.35, "dist_to_vwap": -220.5, "futures_ltp": 25695.0, "futures_premium": 101.15, "volume": 5000000, "delta_volume": -1000},
                "BANKNIFTY": {"ltp": 63040.0, "day_change_pct": -0.75},
                "NIFTYIT": {"ltp": 38000.0, "day_change_pct": -1.84},
                "INDIAVIX": {"ltp": 16.53, "pct_change": -1.84},
            },
            "orderflow": {"NIFTY_PCR": 0.66, "NIFTY_CVD": -40040, "delta_nifty_cvd_1m": -1040, "AD_RATIO": 0.25, "AD_ADVANCES": 10, "AD_DECLINES": 40},
            "options_data": {"NIFTY_GEX": 236e9, "NIFTY_MAXPAIN": 25700, "chain": {"NIFTY": {"25600PE": {"ltp": 151.35, "oi": 6020000, "delta_oi": -44000, "delta": -0.484, "gamma": 0.001, "theta": -12.5, "vega": 8.4, "iv": 14.74, "bid": 151.0, "ask": 151.4, "bid_ask_spread": 0.4, "tbq": 50000, "tsq": 45000}, "25700CE": {"ltp": 140.0, "oi": 8880000, "delta_oi": -82500}}}},
            "heavyweights": {f"S{i}": {"day_change_pct": -1.2, "imbalance": 0.7} for i in range(10)},
            "macro": {"GIFT_NIFTY": 25680.0, "DXY": 100.5, "CRUDE": 72.1, "BOND_10Y": 4.2},
            "institutional": {"fii_net_crores": 5843.0, "dii_net_crores": 5631.0, "date": "26-Nov"},
            "prev_ohlc": {"NIFTY50": {"pdh": 25989.2, "pdl": 25733.5}},
            "indian_news": [{"title": "Market wraps lower"}],
            "breaking_news": [],
        }
        scorecard = compute_32_factor_audit(sample_state)
        assert scorecard["summary_metrics"]["total_factors_evaluated"] == 32 and len(scorecard["factors"]) == 32
        sample_state["factor_scorecard"] = scorecard
        closed_brief = build_closed_session_fallback_decision(sample_state)
        assert closed_brief["action"] == "MARKET_CLOSED" and closed_brief["entry_confidence"] == 0 and closed_brief["risk_controls"]["execution_authorized"] is False
        assert is_decision_stale_for_session(closed_brief, sat_ctx, has_open_positions=False) is False

        flat_hold_blocked = lc._enforce_contract1(
            {"action": "HOLD", "direction": "BEARISH", "confidence": 89, "symbol": "OPT:NIFTY:25600PE", "lots": 1},
            session_ctx=wed_closing,
            server_factor_audit=scorecard,
            has_open_position=False,
        )
        assert flat_hold_blocked["action"] == "OBSERVE" and flat_hold_blocked["entry_confidence"] == 0 and flat_hold_blocked["direction_confidence"] == 89
        assert flat_hold_blocked["factor_audit"]["summary_metrics"]["total_factors_evaluated"] == 32

        embargo_blocked = lc._enforce_contract1(
            {"action": "ENTER_PUT", "direction": "BEARISH", "confidence": 91, "direction_confidence": 91, "entry_confidence": 88, "symbol": "OPT:NIFTY:25600PE", "lots": 1},
            session_ctx=wed_closing,
            server_factor_audit=scorecard,
            has_open_position=False,
        )
        assert embargo_blocked["action"] == "OBSERVE" and embargo_blocked["risk_controls"]["execution_authorized"] is False
        assert any("CLOSING_WINDOW" in br for br in embargo_blocked["risk_controls"]["block_reasons"])

        # Short-term 5m/15m momentum & weighted heavyweights verification
        base_ts = 1764560700  # 2025-12-01 09:15 IST epoch multiple of 60
        exhausted_bars = [
            {"timestamp": base_ts + i * 60, "open": 26080.0 - i * 2.8, "high": 26085.0 - i * 2.7, "low": 26072.0 - i * 2.9, "close": 26075.0 - i * 2.8}
            for i in range(60)
        ]
        st_late = compute_short_term_technicals(exhausted_bars, spot=25910.0, vwap=26070.0, pdh=26150.0, pdl=25730.0)
        assert st_late["late_put_chase"] is True and st_late["late_call_chase"] is False, f"Expected late_put_chase=True: {st_late}"

        reversal_bars = [
            {"timestamp": base_ts + i * 60, "open": 25880.0, "high": 25885.0, "low": 25868.0 if i == 35 else 25874.0, "close": 25878.0}
            for i in range(45)
        ] + [
            {"timestamp": base_ts + (45 + j) * 60, "open": 25880.0 + j * 5.5, "high": 25886.0 + j * 6.0, "low": 25878.0 + j * 5.2, "close": 25884.0 + j * 6.0}
            for j in range(15)
        ]
        st_rev = compute_short_term_technicals(reversal_bars, spot=25972.0, vwap=26072.0, pdh=26150.0, pdl=25730.0)
        assert st_rev["short_term_regime"] == "BULLISH_REVERSAL_SCALP", f"Expected BULLISH_REVERSAL_SCALP: {st_rev}"
        assert st_rev["momentum_5m_pts"] >= 22.0 and st_rev["momentum_15m_pts"] >= 35.0 and st_rev["runway_to_vwap_pts"] >= 50.0

        # Steady staircase uptrend (+85pt off low, EMA9 > EMA21, 5m +6, 15m +22) must classify as BULLISH_TREND_GRIND (not RANGE_CHOP)
        grind_bars = [
            {"timestamp": base_ts + i * 60, "open": 25620.0 - i * 1.2, "high": 25625.0 - i * 1.2, "low": 25615.0 - i * 1.2, "close": 25618.0 - i * 1.2}
            for i in range(60)
        ] + [
            {"timestamp": base_ts + (60 + j) * 60, "open": 25548.0 + j * 1.4, "high": 25552.0 + j * 1.4, "low": 25546.0 + j * 1.4, "close": 25550.0 + j * 1.4}
            for j in range(65)
        ]
        st_grind = compute_short_term_technicals(grind_bars, spot=25640.0, vwap=25750.0, pdh=25810.0, pdl=25500.0)
        assert st_grind["short_term_regime"] == "BULLISH_TREND_GRIND", f"Expected BULLISH_TREND_GRIND: {st_grind}"

        weighted_state = dict(sample_state)
        weighted_state["heavyweights"] = {
            f"LOWWT{i}": {"ltp": 100.0, "day_change_pct": -0.1, "weight": 0.5, "imbalance": 1.0} for i in range(8)
        }
        weighted_state["heavyweights"]["AXISBANK"] = {"ltp": 1150.0, "day_change_pct": 2.4, "weight": 3.5, "imbalance": 1.5}
        weighted_state["heavyweights_meta"] = {"count": 9, "source": "nse_equity_stockIndices"}
        sb_local = StateBuilder()
        payload_parsed = json.loads(sb_local.build_tripartite_llm_payload(weighted_state))
        top_names = list(payload_parsed["part_b_current_market_state"]["heavyweights_top8"].keys())
        assert top_names[0] == "AXISBANK", f"Weighted heavyweight sorting failed: {top_names}"
        assert scorecard["summary_metrics"]["conflicting_count"] == 0, f"Unexpected stale conflict in scorecard: {scorecard['summary_metrics']}"

        # Institutional Quant Intel & Fast Candle Resampling verification
        qi_state = {
            "indices": {"NIFTY50": {"ltp": 25910.0, "day_change_pct": -0.2, "short_term": {"short_term_regime": "RANGE_CHOP", "momentum_5m_pts": 2.0}}, "BANKNIFTY": {"day_change_pct": 0.4}},
            "options_data": {
                "NIFTY_GEX": 120e9,
                "NIFTY_MAXPAIN": 25900.0,
                "chain": {
                    "NIFTY": {
                        "25900CE": {"ltp": 55.0, "delta_oi": 450000},
                        "25900PE": {"ltp": 45.0, "delta_oi": 420000},
                    }
                },
            },
            "expiry_context": {"dte_nifty": 0.15},
            "heavyweights": {"HDFCBANK": {"day_change_pct": 1.0, "weight": 8.0}, "SMALL": {"day_change_pct": -1.0, "weight": 2.0}},
            "orderflow": {"delta_nifty_cvd_1m": 100},
        }
        qi = compute_institutional_quant_intel(qi_state)
        assert qi["gamma_regime"] == "LONG_GAMMA_PIN" and qi["pin_risk"] == "HIGH", f"Bad QuantIntel gamma/pin: {qi}"
        assert qi["atm_straddle_px"] == 100.0 and qi["implied_move_pts"] == 85.0 and qi["oi_flow_bias"] == "STRADDLE_WRITING_PIN"
        assert qi["hw_weighted_chg_pct"] == 0.6, f"Weighted HW return mismatch: {qi}"
        assert "quant_intel" in payload_parsed["part_b_current_market_state"]

        lmp = LiveMarketPoller()
        bars_1m = [
            {"timestamp": base_ts + i * 60, "open": 25900.0 + i, "high": 25905.0 + i, "low": 25898.0 + i, "close": 25901.0 + i, "volume": 1000}
            for i in range(15)
        ]
        bars_5m = lmp.resample_ohlc_bars(bars_1m, 5)
        assert len(bars_5m) == 3 and bars_5m[0]["open"] == 25900.0 and bars_5m[0]["close"] == 25905.0 and bars_5m[0]["volume"] == 5000

        # Redis batch mget_json & LLM 429 rate-limit cooldown verification
        await redis_db.set_json("TEST:MGET:1", {"val": 1})
        await redis_db.set_json("TEST:MGET:2", {"val": 2})
        batch_vals = await redis_db.mget_json(["TEST:MGET:1", "TEST:MGET:2", "TEST:MGET:MISSING"])
        assert batch_vals == [{"val": 1}, {"val": 2}, None], f"Bad mget_json output: {batch_vals}"
        lc._mark_rate_limited("gemini", default_secs=60.0)
        assert lc._is_provider_cooling("gemini") is True and lc._is_provider_cooling("groq") is False

        # TokenRouter automatic backup key failover on HTTP 429 limit reached
        lc_failover = LLMClient()
        lc_failover.tokenrouter_keys = ["test-tr-key-1", "test-tr-key-2"]
        lc_failover.tokenrouter_key = "test-tr-key-1"
        lc_failover.groq_key = ""
        lc_failover.gemini_key = ""
        lc_failover.openrouter_key = ""
        lc_failover.cerebras_key = ""
        lc_failover.anthropic_key = ""
        lc_failover.ollama_base_url = ""
        seen_keys = []

        async def _fake_tr_call(provider_name, url, api_key, model, system_prompt, user_content, extra_headers=None, defer_error_status=False):
            seen_keys.append(api_key)
            if api_key == "test-tr-key-1":
                lc_failover._last_http_meta[provider_name] = {"status_code": 429, "wait_sec": 90.0, "err_txt": "429", "latency_ms": 100.0}
                return None
            lc_failover.provider_status[provider_name].update({"status": "OK", "last_error": None, "latency_ms": 110.0})
            return {"action": "OBSERVE", "direction": "NEUTRAL", "setup": "TEST_FAILOVER", "symbol": "", "lots": 0, "confidence": 65, "reason": "Backup key OK"}

        lc_failover._call_openai_compatible = _fake_tr_call
        tr_res = await lc_failover._call_tokenrouter("sys", "usr")
        assert tr_res is not None and seen_keys == ["test-tr-key-1", "test-tr-key-2"], f"Expected instant failover to key#2: {seen_keys}, {tr_res}"
        assert lc_failover._tokenrouter_active_slot == 1 and lc_failover.provider_status["tokenrouter"]["active_key_slot"] == "2/2"
        assert not lc_failover._is_provider_cooling("tokenrouter"), "Provider must stay ready while backup key succeeds"

        # 3-Tier Chain Test: TokenRouter #1 -> TokenRouter #2 -> FreeModel failover -> Auto-Restore back to TokenRouter
        lc_chain = LLMClient()
        lc_chain.tokenrouter_keys = ["test-tr-key-1", "test-tr-key-2"]
        lc_chain.tokenrouter_key = "test-tr-key-1"
        lc_chain.freemodel_key = "test-fm-key-3"
        lc_chain.groq_key = ""
        lc_chain.gemini_key = ""
        lc_chain.openrouter_key = ""
        lc_chain.cerebras_key = ""
        lc_chain.anthropic_key = ""
        lc_chain.ollama_base_url = ""
        lc_chain.provider_status["tokenrouter"]["configured"] = True
        lc_chain.provider_status["freemodel"]["configured"] = True
        lc_chain.provider_status["freemodel"]["status"] = "STANDBY_FAILOVER"

        tr_state = {"allow_tr": False}
        call_trace = []

        async def _fake_chain_call(provider_name, url, api_key, model, system_prompt, user_content, extra_headers=None, defer_error_status=False):
            call_trace.append((provider_name, api_key, model))
            if provider_name == "tokenrouter" and not tr_state["allow_tr"]:
                lc_chain._last_http_meta[provider_name] = {"status_code": 429, "wait_sec": 90.0, "err_txt": "429", "latency_ms": 90.0}
                return None
            lc_chain.provider_status[provider_name].update({"status": "OK", "last_error": None, "latency_ms": 120.0})
            return {"action": "OBSERVE", "direction": "NEUTRAL", "setup": "REGIME_OBSERVATION", "symbol": "", "lots": 0, "confidence": 65, "reason": f"Served by {provider_name}"}

        lc_chain._call_openai_compatible = _fake_chain_call
        # Cycle 1: Both TokenRouter #1 & #2 hit 429 -> instantly failover to FreeModel in same cycle
        dec1 = await lc_chain.get_decision("sys", "usr", session_ctx=wed_morning, server_factor_audit=scorecard, has_open_position=False)
        assert dec1 and dec1.get("provider") == "freemodel", f"Expected instant FreeModel failover: {dec1}"
        assert call_trace == [
            ("tokenrouter", "test-tr-key-1", lc_chain.tokenrouter_model),
            ("tokenrouter", "test-tr-key-2", lc_chain.tokenrouter_model),
            ("freemodel", "test-fm-key-3", lc_chain.freemodel_model),
        ], f"Unexpected failover order: {call_trace}"
        assert lc_chain._is_provider_cooling("tokenrouter") and lc_chain.provider_status["freemodel"]["status"] == "OK"

        # Cycle 2 (TokenRouter still cooling): FreeModel serves directly without wasting TR call
        call_trace.clear()
        dec2 = await lc_chain.get_decision("sys", "usr", session_ctx=wed_morning, server_factor_audit=scorecard, has_open_position=False)
        assert dec2 and dec2.get("provider") == "freemodel" and call_trace == [("freemodel", "test-fm-key-3", lc_chain.freemodel_model)], call_trace

        # Cycle 3 (TokenRouter cooldown expired & recovered): TokenRouter restores automatically and FreeModel returns to STANDBY
        call_trace.clear()
        lc_chain._rate_limit_until["tokenrouter"] = 0.0
        lc_chain._tokenrouter_key_cooldowns.clear()
        tr_state["allow_tr"] = True
        dec3 = await lc_chain.get_decision("sys", "usr", session_ctx=wed_morning, server_factor_audit=scorecard, has_open_position=False)
        assert dec3 and dec3.get("provider") == "tokenrouter", f"Expected TokenRouter auto-restore: {dec3}"
        assert not any(c[0] == "freemodel" for c in call_trace), f"FreeModel must NOT spend tokens when TokenRouter recovered: {call_trace}"
        assert lc_chain.provider_status["freemodel"]["status"] == "STANDBY_FAILOVER"

        # Stale past expiry guard: yesterday's date must NEVER yield 0-DTE 0.005 when current date is later
        g_guard = GreeksEngine()
        assert g_guard.compute_dte_from_date("2020-01-01") > 0.05, "Stale past expiry should fall back instead of 0.005 false 0-DTE"
        print("  Situational session engine, QuantIntel, 5m resampling, mget_json, TokenRouter failover & expiry guard verified cleanly")

        # OrderflowEngine CVD reconnect/source-mismatch regression check
        oe = OrderflowEngine()
        await oe.process_tick({"symbol": "FUT:NIFTY:CURR", "ltp": 25700.0, "volume": 2700000, "source": "nse_official"})
        await oe.process_tick({"symbol": "FUT:NIFTY:CURR", "ltp": 25705.0, "volume": 2500000, "source": "upstox_ws"})
        cvd_after = await redis_db.get_json("METRIC:CVD:NIFTY50") or {"cvd": 0}
        assert abs(int(cvd_after.get("cvd", 0))) < 500000, f"CVD spiked on source switch: {cvd_after}"
        print(f"  OrderflowEngine CVD safety verified -> cvd={cvd_after.get('cvd')}")

        # Production RiskManager & PaperTrader restart-hydration / non-looping exit check (isolated temp SQLite)
        import core.database as db_mod
        import strategy_engine.episodic_memory as em_mod
        import strategy_engine.risk_manager as rm_mod

        orig_db = db_mod.DB_PATH
        tmp_dir = tempfile.mkdtemp(prefix="jini_test_")
        tmp_db = os.path.join(tmp_dir, "test_records.db")
        try:
            db_mod.DB_PATH = tmp_db
            rm_mod.DB_PATH = tmp_db
            em_mod.DB_PATH = tmp_db
            db_mod.init_db()

            await redis_db.set_json(
                "PAPER_POSITIONS",
                {"OPT:NIFTY:25700CE": {"net_qty": 65, "avg_price": 150.0, "realized_pnl": 0.0}},
            )
            rm = RiskManager(mode="PAPER")
            await rm.paper_trader.hydrate_from_redis()

            # Verify RiskManager session & staleness blocks (WEEKEND, CLOSING_WINDOW, STALE_DATA)
            blocked_wknd = {"action": "ENTER_PUT", "symbol": "OPT:NIFTY:25600PE", "confidence": 92, "entry_confidence": 92, "_session_ctx": sat_ctx}
            await rm.process_decision(blocked_wknd)
            assert blocked_wknd["risk_controls"]["execution_authorized"] is False and any("WEEKEND" in r for r in blocked_wknd["risk_controls"]["block_reasons"])

            blocked_emb = {"action": "ENTER_PUT", "symbol": "OPT:NIFTY:25600PE", "confidence": 92, "entry_confidence": 92, "_session_ctx": wed_closing}
            await rm.process_decision(blocked_emb)
            assert blocked_emb["risk_controls"]["execution_authorized"] is False and any("CLOSING_WINDOW" in r for r in blocked_emb["risk_controls"]["block_reasons"])

            blocked_stale = {"action": "ENTER_PUT", "symbol": "OPT:NIFTY:25600PE", "confidence": 92, "entry_confidence": 92, "_session_ctx": wed_morning, "_data_age_seconds": 185.0}
            await rm.process_decision(blocked_stale)
            assert blocked_stale["risk_controls"]["execution_authorized"] is False and any("STALE_MARKET_DATA" in r for r in blocked_stale["risk_controls"]["block_reasons"])

            await rm.process_decision({"action": "SELL", "symbol": "OPT:NIFTY:25700CE", "qty": 65, "confidence": 100, "reason": "Unit Exit"})
            pos_after_exit = await redis_db.get_json("PAPER_POSITIONS") or {}
            assert "OPT:NIFTY:25700CE" not in pos_after_exit, f"Closed position lingered in Redis: {pos_after_exit}"
            # Re-sending SELL when flat MUST be a safe no-op (never open naked short or loop)
            count_before = len(rm.paper_trader.trade_log)
            await rm.process_decision({"action": "SELL", "symbol": "OPT:NIFTY:25700CE", "qty": 65, "confidence": 100, "reason": "Duplicate Exit"})
            assert len(rm.paper_trader.trade_log) == count_before, "Duplicate SELL executed when position already flat!"

            # Verify authorized entry works in MORNING_TREND with fresh feed once cooldown cleared
            rm.last_trade_closed_time = 0.0
            await redis_db.set_json("LTP:OPT:NIFTY:25600PE", {"ltp": 150.0, "bid": 149.8, "ask": 150.2})
            ok_entry = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25600PE",
                "lots": 1,
                "confidence": 86,
                "direction_confidence": 88,
                "setup_confidence": 85,
                "entry_confidence": 86,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 2.0,
                "factor_audit": scorecard,
            }
            executed = await rm.process_decision(ok_entry)
            assert executed is True and ok_entry["risk_controls"]["execution_authorized"] is True
            assert ok_entry["risk_controls"]["max_lots_permitted"] == 1

            # Verify LIVE EOD 15:15+ square-off triggers once per day on groww_router
            live_rm = RiskManager(mode="PAPER")
            live_rm.mode = "LIVE"
            called_close = []

            class _StubRouter:
                async def close_all_positions(self):
                    called_close.append(True)
                    return True

            live_rm.groww_router = _StubRouter()
            assert await live_rm._maybe_square_off_live_eod(wed_sqoff) is True
            assert len(called_close) == 1
            assert await live_rm._maybe_square_off_live_eod(wed_sqoff) is False  # Idempotent per day!

            # Cooldown countdown & expiry regression test (no frozen 1199s in Redis when flat!)
            import time as _t
            rm.last_trade_closed_time = _t.time() - 300.0
            es_active = await rm.sync_execution_state()
            assert 885 <= es_active["cooldown_remaining_seconds"] <= 901, f"Bad active cooldown: {es_active}"
            obs_during = {"action": "OBSERVE", "symbol": "", "confidence": 65, "_session_ctx": wed_morning}
            await rm.process_decision(obs_during)
            assert any("COOLDOWN_ACTIVE:" in b for b in obs_during["risk_controls"]["block_reasons"])

            rm.last_trade_closed_time = _t.time() - 1250.0  # > 20 mins elapsed
            es_expired = await rm.sync_execution_state()
            assert es_expired["cooldown_remaining_seconds"] == 0, f"Cooldown did not expire: {es_expired}"
            obs_after = {
                "action": "OBSERVE",
                "symbol": "",
                "confidence": 65,
                "_session_ctx": wed_morning,
                "risk_controls": {"block_reasons": ["COOLDOWN_ACTIVE:1199s"]},
            }
            await rm.process_decision(obs_after)
            assert not any("COOLDOWN_ACTIVE:" in b for b in obs_after["risk_controls"]["block_reasons"])

            # QuantEpisodicMemoryRAG Direction-Isolation test (losing PUT episode must dampen opposite BULLISH scalp match)
            rag = em_mod.QuantEpisodicMemoryRAG()
            bear_ep_state = dict(sample_state)
            rag.record_episode_outcome(bear_ep_state, "SELL", -1034.8, "Hard Protective SL Hit", symbol="OPT:NIFTY:25900PE")
            bull_rev_state = json.loads(json.dumps(sample_state))
            bull_rev_state["indices"]["NIFTY50"]["short_term"] = st_rev
            rag_res = rag.search_similar_regimes(bull_rev_state, top_k=6)
            put_eps = [r for r in rag_res.get("regimes", []) if "LIVE_TRADE_PUT" in r.get("regime_id", "")]
            assert put_eps, f"Expected LIVE_TRADE_PUT episode in regimes: {rag_res}"
            put_ep = put_eps[0]
            assert "0% raw" in put_ep.get("empirical_win_rate", "") and put_ep.get("advisory_only") is True, f"Expected shrunk N=1 advisory stats: {put_ep}"
            assert "[Direction-Isolated]" in put_ep.get("quant_directive", ""), f"Expected Direction-Isolated tag: {put_ep}"
            assert put_ep.get("similarity_pct", 100.0) < 80.0, f"Expected dampened similarity <80%, got {put_ep}"
            assert rag.search_similar_regimes(bull_rev_state).get("matched_archetype") != "Live Execution Episode (PUT)"

            # Clear open position from ok_entry, reset cooldown, verify ANTI_LATE_CHASE block & 0-DTE 1-strike ITM upgrade
            await redis_db.set_json("PAPER_POSITIONS", {})
            await rm.paper_trader.hydrate_from_redis()
            rm.last_trade_closed_time = 0.0

            chase_blocked = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25600PE",
                "lots": 1,
                "confidence": 86,
                "direction_confidence": 86,
                "setup_confidence": 86,
                "entry_confidence": 86,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_short_term": {"late_put_chase": True, "late_call_chase": False},
                "factor_audit": scorecard,
            }
            await rm.process_decision(chase_blocked)
            assert chase_blocked["risk_controls"]["execution_authorized"] is False
            assert "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION" in chase_blocked["risk_controls"]["block_reasons"]

            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25950.0})
            await redis_db.set_json("LTP:OPT:NIFTY:25950CE", {"ltp": 65.0, "bid": 64.8, "ask": 65.2})
            await redis_db.set_json("LTP:OPT:NIFTY:25900CE", {"ltp": 115.0, "bid": 114.6, "ask": 115.0})
            dte_scalp_entry = {
                "action": "ENTER_CALL",
                "setup": "SCALP_BOUNCE_CALL",
                "symbol": "OPT:NIFTY:25950CE",
                "lots": 1,
                "confidence": 86,
                "direction_confidence": 86,
                "setup_confidence": 86,
                "entry_confidence": 86,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_dte": 0.25,
                "_short_term": st_rev,
                "factor_audit": scorecard,
            }
            assert await rm.process_decision(dte_scalp_entry) is True
            assert dte_scalp_entry["symbol"] == "OPT:NIFTY:25900CE", f"Expected 1-strike ITM upgrade, got {dte_scalp_entry['symbol']}"
            pos_itm = (await redis_db.get_json("PAPER_POSITIONS") or {}).get("OPT:NIFTY:25900CE") or {}
            assert pos_itm.get("is_expiry_dte") is True and pos_itm.get("is_scalp") is True
            print("  Quant RAG direction-isolation, ANTI_LATE_CHASE veto, and 0-DTE 1-strike ITM upgrade verified cleanly")
        finally:
            db_mod.DB_PATH = orig_db
            rm_mod.DB_PATH = orig_db
            em_mod.DB_PATH = orig_db
            try:
                if os.path.exists(tmp_db):
                    os.remove(tmp_db)
                os.rmdir(tmp_dir)
            except Exception:
                pass
        gr = GrowwRouter()
        await gr.shutdown()
        assert EODSummarizer is not None
        print("  RiskManager non-looping exit, hydration, and GrowwRouter verified cleanly")

    asyncio.run(verify_mem())

    g = GreeksEngine()
    dte = g.compute_dte_from_date("01-Dec-2026")
    res = g.solve_greeks_sync("OPT:NIFTY:25900CE", 180.0, 25884.5, dte, 15.5)
    assert res.get("delta", 0) > 0.3 and res.get("vega", 0) > 0 and res.get("iv") == 15.5, f"Bad Greeks: {res}"
    print(f"  Vollib Greeks verified -> Delta={res['delta']}, Gamma={res['gamma']}, Theta={res['theta']}, Vega={res['vega']}, IV={res['iv']}%")


async def run_live_e2e_pipeline():
    print("\n=== 2. LIVE REAL-TIME E2E PIPELINE VERIFICATION ===")
    try:
        await asyncio.wait_for(redis_db.connect(), timeout=2.0)
        print(f"  Docker Redis Connected: {redis_db.is_connected}")
    except Exception as e:
        print(f"  Redis connection note: {e} (running on in-memory shim)")

    daily = DailyDataNode()
    greeks = GreeksEngine()
    primary = PrimaryDataNode()
    poller = LiveMarketPoller(greeks_engine=greeks)
    macro = MacroDataNode()
    sb = StateBuilder()

    await daily.fetch_boot_data()
    if settings.UPSTOX_DATA_TOKEN:
        await asyncio.to_thread(primary.token_manager.fetch_master)
        sub_keys = await primary.get_dynamic_subscription_list()
        await primary._hydrate_upstox_option_chain()
        print(f"  Upstox Analytics Live Check -> token_valid={primary.token_valid}, subscribed_keys={len(sub_keys)}")
        assert primary.token_valid and len(sub_keys) >= 180, f"Expected valid Upstox Analytics keys, got valid={primary.token_valid} count={len(sub_keys)}"
    await poller.poll_once()
    await macro.poll_once()

    state = await sb.build_market_state_dict()
    await redis_db.set_json("FULL_MARKET_STATE", state)

    ind = state.get("indices", {})
    n50 = ind.get("NIFTY50", {})
    bn = ind.get("BANKNIFTY", {})
    vix = ind.get("INDIAVIX", {})
    it = ind.get("NIFTYIT", {})
    fl = state.get("orderflow", {})
    opt = state.get("options_data", {})
    macro_d = state.get("macro", {})
    inst = state.get("institutional", {})
    candles = await redis_db.get_json("CHART:CANDLES:NIFTY50") or {}

    print(f"  NIFTY50:   ₹{n50.get('ltp')} | Fut ₹{n50.get('futures_ltp')} (Basis {n50.get('futures_premium')}) | VWAP ₹{n50.get('vwap')} | Src={n50.get('source')}")
    print(f"  BANKNIFTY: ₹{bn.get('ltp')} | Fut ₹{bn.get('futures_ltp')} (Basis {bn.get('futures_premium')}) | Chg={bn.get('day_change_pct')}%")
    print(f"  INDIA VIX: {vix.get('ltp')} (Δ {vix.get('delta_vix')}, {vix.get('pct_change')}%) | Src={vix.get('source')}")
    print(f"  NIFTY IT:  ₹{it.get('ltp')} ({it.get('day_change_pct')}%)")
    print(f"  ORDERFLOW: PCR={fl.get('NIFTY_PCR')} | AD={fl.get('AD_RATIO')} ({fl.get('AD_ADVANCES')}/{fl.get('AD_DECLINES')})")
    print(f"  OPTIONS:   Contracts={len(opt.get('chain', {}).get('NIFTY', {}))} | GEX={opt.get('NIFTY_GEX')} | MaxPain={opt.get('NIFTY_MAXPAIN')}")
    print(f"  HEAVYWTS:  Count={len(state.get('heavyweights', {}))} (Src={state.get('heavyweights_meta', {}).get('source')}) | HDFCBANK=₹{state.get('heavyweights', {}).get('HDFCBANK', {}).get('ltp')}")
    print(f"  SHORT-TRM: NIFTY regime={n50.get('short_term', {}).get('short_term_regime')} | 5m={n50.get('short_term', {}).get('momentum_5m_pts')} | 15m={n50.get('short_term', {}).get('momentum_15m_pts')} | DTE={state.get('expiry_context', {}).get('dte_nifty')}")
    print(f"  MACRO:     GIFT={macro_d.get('GIFT_NIFTY')} | DXY={macro_d.get('DXY')} | Brent=${macro_d.get('CRUDE')} | US10Y={macro_d.get('BOND_10Y')}%")
    print(f"  INST/NEWS: FII=₹{inst.get('fii_net_crores')} Cr ({inst.get('date')}) | RSS={len(state.get('indian_news', []))}")
    print(f"  CANDLES:   NIFTY 1m bars={len(candles.get('candles', []))}")
    print(f"  MULTI-DAY: 3D High={state.get('multi_day_memory', {}).get('anchors', {}).get('nifty_3d_high')} | 3D Low={state.get('multi_day_memory', {}).get('anchors', {}).get('nifty_3d_low')}")

    assert n50.get("ltp", 0) > 23000, f"Unexpected stale NIFTY LTP: {n50.get('ltp')}"
    assert vix.get("ltp", 0) > 0, "India VIX missing!"
    assert len(opt.get("chain", {}).get("NIFTY", {})) > 10, "Option chain incomplete!"
    assert len(candles.get("candles", [])) > 10, "Real 1m candles missing!"
    hw_src = state.get("heavyweights_meta", {}).get("source", "")
    assert str(hw_src).startswith("nse_"), f"Expected dynamic NSE constituent discovery, got {hw_src}"

    # Verify long-term & multi-timeframe candle fetchers (including real 1m India VIX from Upstox V3!)
    daily_1y = await asyncio.to_thread(poller._fetch_real_candles_sync, "NIFTY50", "1d", "1Y")
    weekly_5y = await asyncio.to_thread(poller._fetch_real_candles_sync, "BANKNIFTY", "1wk", "5Y")
    hourly_6m = await asyncio.to_thread(poller._fetch_real_candles_sync, "INDIAVIX", "1h", "6M")
    vix_1m_1d = await asyncio.to_thread(poller._fetch_real_candles_sync, "INDIAVIX", "1m", "1D")
    assert len(daily_1y) > 200, f"Expected >200 1d bars, got {len(daily_1y)}"
    assert len(weekly_5y) > 200, f"Expected >200 1wk bars, got {len(weekly_5y)}"
    assert len(hourly_6m) > 200, f"Expected >200 VIX 1h bars, got {len(hourly_6m)}"
    assert len(vix_1m_1d) > 200, f"Expected >200 VIX 1m bars from Upstox V3, got {len(vix_1m_1d)}"
    print(f"  LONG CANDLES: NIFTY 1d/1Y={len(daily_1y)} | BANK 1wk/5Y={len(weekly_5y)} | VIX 1h/6M={len(hourly_6m)} | VIX 1m/1D={len(vix_1m_1d)}")

    await redis_db.close()
    print("\nALL LIVE PIPELINE ASSERTIONS PASSED!")


if __name__ == "__main__":
    if "--live" in sys.argv:
        asyncio.run(run_live_e2e_pipeline())
    else:
        run_offline_unit_checks()
