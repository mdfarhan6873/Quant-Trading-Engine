import asyncio
import copy
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time

import httpx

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
    ai_entry_policy_text,
    build_ai_trading_policy,
    compute_32_factor_audit,
    compute_institutional_quant_intel,
    compute_short_term_technicals,
)


def run_offline_unit_checks():
    print("=== 1. OFFLINE UNIT CHECKS (Upstox V3, Greeks, PaperTrader, StateBuilder, Contract 1) ===")
    # The discretionary entry-gate checks below run with AI entries on and 2-lot sizing; section (l) covers the off switch and the 1-lot default
    settings.AI_TRADING_ENABLED = True
    settings.AI_MAX_LOTS = 2
    settings.AI_FACTOR_VETO = False
    settings.AI_HOLD_MIN_CONFIDENCE = 70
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

        # LLMClient Contract 1 verification (blocks UNAVAILABLE/low-conf, authorizes clean >=90% Sniper Paper/Live trend entry)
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

        sniper_low = lc._enforce_contract1({
            "action": "ENTER_PUT",
            "symbol": "OPT:NIFTY:25600PE",
            "lots": 1,
            "confidence": 85,
            "reason": "Sub-90 confidence attempt rejected under unified Sniper floor",
            "factor_audit": {
                "factors": [
                    {"id": 1, "name": "Nifty Spot", "status": "AVAILABLE", "evidence": "BEARISH", "critical": True},
                ]
            },
        })
        assert sniper_low["action"] == "OBSERVE" and any("LOW_ENTRY_CONFIDENCE" in b for b in sniper_low["risk_controls"]["block_reasons"]), f"Expected <90 block: {sniper_low}"

        trend_ok = lc._enforce_contract1({
            "action": "ENTER_PUT",
            "symbol": "OPT:NIFTY:25600PE",
            "lots": 1,
            "confidence": 91,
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
        llm_part_b = payload_parsed["part_b_current_market_state"]
        llm_atm = llm_part_b["options_exposure"]["chain"]["NIFTY"]["tier1_atm_core"]["25600PE"]
        assert llm_atm["tbq"] == 50000 and llm_atm["tsq"] == 45000 and llm_atm["vega"] == 8.4 and llm_atm["bid"] == 151.0 and llm_atm["ask"] == 151.4 and {"vol", "vol1m", "gamma"} <= set(llm_atm), (
            f"LLM option chain must carry bid/ask, volume, order-book quantity and full Greeks: {llm_atm}"
        )
        assert len(llm_part_b["factor_votes"]) == 32 and "NIFTY_DELTA_IV_5M" in llm_part_b["options_exposure"], "LLM payload must carry all 32 factor votes and the 5m IV change"
        deep_state = dict(weighted_state)
        deep_chain = dict(weighted_state["options_data"]["chain"]["NIFTY"])
        deep_chain["25300CE"] = {"ltp": 360.0, "bid": 359.5, "ask": 360.5, "volume": 12000, "oi": 1500000, "delta": 0.88, "tbq": 8000, "tsq": 6000}
        deep_state["options_data"] = {**weighted_state["options_data"], "chain": {"NIFTY": deep_chain}}
        deep_payload = json.loads(
            sb_local.build_tripartite_llm_payload(
                deep_state,
                previous_decision={"action": "HOLD", "symbol": "OPT:NIFTY:25300CE", "stop_loss": 330.0, "take_profit": 410.0, "confidence": 85},
                execution_state={"open_positions": {"OPT:NIFTY:25300CE": {"net_qty": 65, "avg_price": 320.0}}},
            )
        )
        assert "25300CE" in deep_payload["part_b_current_market_state"]["options_exposure"]["chain"]["NIFTY"]["tier1_atm_core"], (
            "An open option contract must stay in tier1_atm_core even when spot moves >2 strikes away"
        )
        assert deep_payload["part_a_previous_decision"]["stop_loss"] == 330.0 and deep_payload["part_a_previous_decision"]["take_profit"] == 410.0
        assert scorecard["summary_metrics"]["conflicting_count"] == 0, f"Unexpected stale conflict in scorecard: {scorecard['summary_metrics']}"

        # Verify LLM Tripartite payload exposes Spot-Equivalent VWAP as `vwap` and preserves `futures_vwap` without mutating state_dict
        vwap_state = dict(weighted_state)
        vwap_state["indices"] = {
            "NIFTY50": {"ltp": 25740.10, "vwap": 25874.88, "spot_eq_vwap": 25727.08, "dist_to_vwap": 13.02},
            "BANKNIFTY": {"ltp": 63821.60, "vwap": 64255.10, "spot_eq_vwap": 63939.08, "dist_to_vwap": -117.48},
        }
        vwap_payload = json.loads(sb_local.build_tripartite_llm_payload(vwap_state))
        llm_nif = vwap_payload["part_b_current_market_state"]["indices"]["NIFTY50"]
        assert llm_nif["vwap"] == 25727.08 and llm_nif["futures_vwap"] == 25874.88, f"LLM VWAP alignment failed: {llm_nif}"
        assert "vwap_coordinate_rule" in vwap_payload["part_d_cognitive_instructions"]
        assert vwap_state["indices"]["NIFTY50"]["vwap"] == 25874.88, "Caller state_dict was unexpectedly mutated"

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

        # Verify 15m strike-matched Option OI Unwind & Post-Compression ORB Breakout Override exposure
        sb_local._oi_history_snapshots.clear()
        sb_local._compute_15m_oi_unwind(
            {"25800CE": {"delta_oi": 15_190_000}, "25800PE": {"delta_oi": 12_000_000}},
            nifty_spot=25775.0,
            now_ts=base_ts,
        )
        ce_sh15, pe_sh15 = sb_local._compute_15m_oi_unwind(
            {"25800CE": {"delta_oi": 8_460_000}, "25800PE": {"delta_oi": 12_500_000}},
            nifty_spot=25809.2,
            now_ts=base_ts + 900.0,
        )
        assert ce_sh15 == -6_730_000 and pe_sh15 == 500_000, f"15m OI shift mismatch: ce={ce_sh15}, pe={pe_sh15}"
        qi_unwind = compute_institutional_quant_intel({
            "indices": {
                "NIFTY50": {
                    "ltp": 25809.2,
                    "day_change_pct": 0.4,
                    "short_term": {
                        "orb_state": "ABOVE_ORB_HIGH",
                        "ema_cross_5m": "BULLISH",
                        "market_structure": "HH_HL_UPTREND",
                        "short_term_regime": "BULLISH_IMPULSE",
                        "momentum_5m_pts": 35.2,
                        "momentum_15m_pts": 66.5,
                        "rsi14_5m": 68.4,
                        "adx14_5m": 16.8,
                    },
                },
                "BANKNIFTY": {"day_change_pct": -0.25},
                "INDIAVIX": {"pct_change": -0.3},
            },
            "options_data": {
                "NIFTY_GEX": -268e9,
                "NIFTY_MAXPAIN": 25750.0,
                "NIFTY_CE_OI_SHIFT_15M": ce_sh15,
                "NIFTY_PE_OI_SHIFT_15M": pe_sh15,
                "chain": {
                    "NIFTY": {
                        "25800CE": {"ltp": 118.0, "delta_oi": 8_460_000},
                        "25800PE": {"ltp": 95.0, "delta_oi": 12_500_000},
                    }
                },
            },
            "heavyweights": {},
            "orderflow": {"delta_nifty_cvd_1m": 85020},
        })
        assert qi_unwind["oi_unwind_signal"] == "CALL_WRITERS_UNWINDING", f"Bad oi_unwind_signal: {qi_unwind}"
        assert qi_unwind["oi_flow_bias"] == "CALL_SHORT_COVERING", f"Expected CALL_SHORT_COVERING: {qi_unwind}"
        assert qi_unwind["breakout_momentum_override"] == "CALL_BREAKOUT_ADX_WAIVED", f"Expected CALL_BREAKOUT_ADX_WAIVED: {qi_unwind}"
        assert "CALL_BREAKOUT_ADX_WAIVED" in payload_parsed["part_d_cognitive_instructions"]["patience_rule"]
        assert "late_call_chase==false" in payload_parsed["part_d_cognitive_instructions"]["anti_late_chase_rule"]
        sys_prompt_open = await sb_local.get_system_prompt(is_open=True, session_ctx=get_market_session_context())
        assert "CALL_BREAKOUT_ADX_WAIVED" in sys_prompt_open and "oi_unwind_signal" in sys_prompt_open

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

        # 3-Tier LLM Failover Lifecycle Test:
        # TokenRouter Key #1 -> TokenRouter Key #2 -> FreeModel Tier-2 backup -> Auto-Restore TokenRouter when healthy
        lc_failover = LLMClient()
        lc_failover.tokenrouter_keys = ["test-tr-key-1", "test-tr-key-2"]
        lc_failover.tokenrouter_key = "test-tr-key-1"
        lc_failover.freemodel_key = "test-fm-key"
        lc_failover.groq_key = ""
        lc_failover.gemini_key = ""
        lc_failover.openrouter_key = ""
        lc_failover.cerebras_key = ""
        lc_failover.anthropic_key = ""
        lc_failover.ollama_base_url = ""
        lc_failover.provider_status["tokenrouter"]["configured"] = True
        lc_failover.provider_status["freemodel"]["configured"] = True
        lc_failover.provider_status["freemodel"]["status"] = "STANDBY_BACKUP"

        seen_calls = []
        mode_phase = {"step": "key1_429_key2_ok"}

        async def _fake_tr_call(provider_name, url, api_key, model, system_prompt, user_content, extra_headers=None, defer_error_status=False):
            seen_calls.append((provider_name, api_key))
            phase = mode_phase["step"]
            if provider_name == "tokenrouter":
                if phase == "key1_429_key2_ok" and api_key == "test-tr-key-1":
                    lc_failover._last_http_meta[provider_name] = {"status_code": 429, "wait_sec": 90.0, "err_txt": "429", "latency_ms": 100.0}
                    return None
                if phase == "both_tr_429":
                    lc_failover._last_http_meta[provider_name] = {"status_code": 429, "wait_sec": 90.0, "err_txt": "429", "latency_ms": 100.0}
                    return None
                lc_failover.provider_status[provider_name].update({"status": "OK", "last_error": None, "latency_ms": 110.0})
                return {"action": "OBSERVE", "direction": "NEUTRAL", "setup": "TR_OK", "symbol": "", "lots": 0, "confidence": 65, "reason": "TokenRouter OK"}
            if provider_name == "freemodel":
                lc_failover.provider_status[provider_name].update({"status": "OK", "last_error": None, "latency_ms": 120.0, "remaining_tokens": 990000})
                return {"action": "OBSERVE", "direction": "NEUTRAL", "setup": "FM_BACKUP_OK", "symbol": "", "lots": 0, "confidence": 65, "reason": "FreeModel backup OK"}
            return None

        lc_failover._call_openai_compatible = _fake_tr_call

        # 1) Key#1 429 -> instant shift to Key#2 (FreeModel stays untouched)
        dec_1 = await lc_failover.get_decision("sys", json.dumps(sample_state), session_ctx=wed_closing, server_factor_audit=scorecard, has_open_position=False)
        assert dec_1["provider"] == "tokenrouter" and lc_failover.provider_status["tokenrouter"]["active_key_slot"] == "2/2"
        assert seen_calls == [("tokenrouter", "test-tr-key-1"), ("tokenrouter", "test-tr-key-2")], seen_calls
        assert lc_failover.provider_status["freemodel"]["status"] == "STANDBY_BACKUP"

        # 2) Both TokenRouter keys fail -> instant shift to FreeModel in same cycle
        seen_calls.clear()
        mode_phase["step"] = "both_tr_429"
        dec_2 = await lc_failover.get_decision("sys", json.dumps(sample_state), session_ctx=wed_closing, server_factor_audit=scorecard, has_open_position=False)
        assert dec_2["provider"] == "freemodel" and lc_failover.provider_status["freemodel"]["status"] == "OK"
        assert ("freemodel", "test-fm-key") in seen_calls and lc_failover._is_provider_cooling("tokenrouter")

        # 3) While TokenRouter cools down, cycles go straight to FreeModel without wasting calls on TokenRouter
        seen_calls.clear()
        dec_3 = await lc_failover.get_decision("sys", json.dumps(sample_state), session_ctx=wed_closing, server_factor_audit=scorecard, has_open_position=False)
        assert dec_3["provider"] == "freemodel" and seen_calls == [("freemodel", "test-fm-key")], seen_calls

        # 4) Once TokenRouter cooldown expires and recovers, engine automatically restores TokenRouter and puts FreeModel back on standby
        seen_calls.clear()
        lc_failover._rate_limit_until["tokenrouter"] = 0.0
        lc_failover._tokenrouter_key_cooldowns.clear()
        mode_phase["step"] = "tr_restored"
        dec_4 = await lc_failover.get_decision("sys", json.dumps(sample_state), session_ctx=wed_closing, server_factor_audit=scorecard, has_open_position=False)
        assert dec_4["provider"] == "tokenrouter"
        assert seen_calls == [("tokenrouter", "test-tr-key-2")] or seen_calls == [("tokenrouter", "test-tr-key-1")]
        assert lc_failover.provider_status["freemodel"]["status"] == "STANDBY_BACKUP"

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
        import strategy_engine.multi_day_memory as md_mod
        import strategy_engine.risk_manager as rm_mod

        orig_db = db_mod.DB_PATH
        tmp_dir = tempfile.mkdtemp(prefix="jini_test_")
        tmp_db = os.path.join(tmp_dir, "test_records.db")
        try:
            db_mod.DB_PATH = tmp_db
            rm_mod.DB_PATH = tmp_db
            em_mod.DB_PATH = tmp_db
            md_mod.DB_PATH = tmp_db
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
                "confidence": 91,
                "direction_confidence": 92,
                "setup_confidence": 91,
                "entry_confidence": 91,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 2.0,
                "factor_audit": scorecard,
            }
            executed = await rm.process_decision(ok_entry)
            assert executed is True and ok_entry["risk_controls"]["execution_authorized"] is True
            assert ok_entry["risk_controls"]["max_lots_permitted"] == 1

            # Verify LIVE EOD 15:15+ square-off runs once per day and touches only the engine's own Groww contracts
            live_rm = RiskManager(mode="PAPER")
            live_rm.mode = "LIVE"
            called_close = []
            cancelled_eod = []

            class _StubRouter:
                session_token = "live-tok"

                async def get_open_orders(self, segment="FNO"):
                    return [
                        {"groww_order_id": "ENGINE-SL", "internal_symbol": "OPT:NIFTY:25800CE", "trading_symbol": "NIFTY04DEC2625800CE"},
                        {"groww_order_id": "USER-SL", "internal_symbol": "SENSEX26D1084600CE", "trading_symbol": "SENSEX26D1084600CE"},
                    ]

                async def cancel_order(self, order_id, segment="FNO"):
                    cancelled_eod.append(order_id)
                    return True

                async def get_positions(self, segment="FNO"):
                    return {
                        "OPT:NIFTY:25800CE": {"symbol": "OPT:NIFTY:25800CE", "broker_symbol": "NIFTY04DEC2625800CE", "net_qty": 65, "avg_price": 150.0},
                        "OPT:NIFTY:26000PE": {"symbol": "OPT:NIFTY:26000PE", "broker_symbol": "NIFTY04DEC2626000PE", "net_qty": 65, "avg_price": 98.0, "product": "NRML"},
                        "SENSEX26D1084600CE": {"symbol": "SENSEX26D1084600CE", "broker_symbol": "SENSEX26D1084600CE", "net_qty": 20, "avg_price": 410.0},
                    }

                async def close_position(self, symbol):
                    called_close.append(symbol)
                    return "EXIT-1"

            await redis_db.set_json("LIVE_ENGINE_OWNED", {})
            await live_rm._claim_live_symbol("OPT:NIFTY:25800CE", "NIFTY04DEC2625800CE")
            live_rm.groww_router = _StubRouter()
            assert await live_rm._maybe_square_off_live_eod(wed_sqoff) is True
            assert called_close == ["NIFTY04DEC2625800CE"] and cancelled_eod == ["ENGINE-SL"], (
                f"EOD square-off must leave the user's own Groww trades alone: closed={called_close} cancelled={cancelled_eod}"
            )
            assert await live_rm._maybe_square_off_live_eod(wed_sqoff) is False  # Idempotent per day!
            await redis_db.set_json("LIVE_ENGINE_OWNED", {})
            await redis_db.set_json("LIVE_POSITIONS", {})

            # LLM-Driven Situational Cooldown & Max 5 Daily Trades regression tests
            import time as _t
            assert rm.max_daily_trades == 5, f"Expected max_daily_trades=5, got {rm.max_daily_trades}"
            await redis_db.set_json("PAPER_POSITIONS", {})
            await rm.paper_trader.hydrate_from_redis()
            rm.last_trade_closed_time = _t.time() - 60.0
            rm.post_trade_cooldown_seconds = 300.0
            es_active = await rm.sync_execution_state()
            assert 235 <= es_active["cooldown_remaining_seconds"] <= 241, f"Bad default buffer cooldown: {es_active}"

            # 1) LLM lengthening cooldown in chop via OBSERVE + cooldown_seconds=900
            obs_during = {
                "action": "OBSERVE",
                "symbol": "",
                "confidence": 65,
                "cooldown_seconds": 900,
                "_session_ctx": wed_morning,
            }
            await rm.process_decision(obs_during)
            assert rm.post_trade_cooldown_seconds == 900.0, f"LLM cooldown override failed: {rm.post_trade_cooldown_seconds}"
            assert any("COOLDOWN_ACTIVE:" in b for b in obs_during["risk_controls"]["block_reasons"])

            # 2) Sub-minute anti-double-fill safety floor (<60s elapsed stays protected even if cooldown_seconds=0)
            rm.last_trade_closed_time = _t.time() - 15.0
            early_waive = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25600PE",
                "lots": 1,
                "confidence": 91,
                "direction_confidence": 91,
                "setup_confidence": 91,
                "entry_confidence": 91,
                "cooldown_seconds": 0,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "factor_audit": scorecard,
            }
            await rm.process_decision(early_waive)
            assert early_waive["risk_controls"]["execution_authorized"] is False
            assert any("COOLDOWN_ACTIVE:" in b for b in early_waive["risk_controls"]["block_reasons"])

            # 3) LLM situational cooldown waiver once >=60s elapsed AND trade #4 of 5 allowed
            rm.last_trade_closed_time = _t.time() - 90.0
            rm.daily_trades_count = 3
            waive_entry = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25600PE",
                "lots": 1,
                "confidence": 91,
                "direction_confidence": 91,
                "setup_confidence": 91,
                "entry_confidence": 91,
                "cooldown_seconds": 0,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_short_term": {
                    "late_put_chase": False,
                    "late_call_chase": False,
                    "runway_to_vwap_pts": -10.0,
                    "momentum_5m_pts": -25.0,
                    "momentum_15m_pts": -30.0,
                },
                "_quant_intel": {
                    "gap_type": "FLAT",
                    "gamma_regime": "SHORT_GAMMA_ACCELERATOR",
                    "pin_risk": "LOW",
                    "orb_state": "BELOW_ORB_LOW",
                },
                "_orderflow": {"delta_nifty_cvd_1m": -5000},
                "factor_audit": scorecard,
            }
            assert await rm.process_decision(waive_entry) is True
            assert rm.daily_trades_count == 4, f"Expected 4th daily trade permitted, got {rm.daily_trades_count}"

            # 4) Verify 5th cap enforced at 5/5 (not 3/3)
            await redis_db.set_json("PAPER_POSITIONS", {})
            await rm.paper_trader.hydrate_from_redis()
            rm.daily_trades_count = 5
            rm.last_trade_closed_time = 0.0
            cap_blocked = dict(waive_entry)
            cap_blocked["risk_controls"] = {}
            await rm.process_decision(cap_blocked)
            assert cap_blocked["risk_controls"]["execution_authorized"] is False
            assert "MAX_DAILY_TRADES:5/5" in cap_blocked["risk_controls"]["block_reasons"]
            rm.daily_trades_count = 1

            # 5) Elapsed expiry clears stale COOLDOWN_ACTIVE badge
            rm.post_trade_cooldown_seconds = 600.0
            rm.last_trade_closed_time = _t.time() - 650.0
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

            # Lessons from manual SENSEX trades once adopted from Groww are purged on load; NIFTY lessons stay
            def _live_episode_symbols():
                with sqlite3.connect(em_mod.DB_PATH, timeout=5.0) as _ep_conn:
                    return {r[0] for r in _ep_conn.execute("SELECT symbol FROM historical_episodes WHERE regime_id LIKE 'LIVE_TRADE_%'")}

            rag.record_episode_outcome(bear_ep_state, "SELL", -427.0, "Broker SL / External LIVE Square-Off Reconciled", symbol="SENSEX26D1084600CE")
            assert "SENSEX26D1084600CE" in _live_episode_symbols(), "SENSEX lesson fixture was not recorded"
            em_mod.QuantEpisodicMemoryRAG()
            live_ep_syms = _live_episode_symbols()
            assert "SENSEX26D1084600CE" not in live_ep_syms and "OPT:NIFTY:25900PE" in live_ep_syms, f"Foreign trade lessons not purged: {live_ep_syms}"

            # Clear open position from ok_entry, reset cooldown, verify ANTI_LATE_CHASE block & 0-DTE 1-strike ITM upgrade
            await redis_db.set_json("PAPER_POSITIONS", {})
            await rm.paper_trader.hydrate_from_redis()
            rm.last_trade_closed_time = 0.0

            chase_blocked = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25600PE",
                "lots": 1,
                "confidence": 91,
                "direction_confidence": 91,
                "setup_confidence": 91,
                "entry_confidence": 91,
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
            await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 155.0, "bid": 154.6, "ask": 155.0})
            bullish_scorecard = {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 85.0, "dominant_bias": "BULLISH", "critical_failures": 0}}
            dte_scalp_entry = {
                "action": "ENTER_CALL",
                "setup": "SCALP_BOUNCE_CALL",
                "symbol": "OPT:NIFTY:25950CE",
                "lots": 1,
                "confidence": 91,
                "direction_confidence": 91,
                "setup_confidence": 91,
                "entry_confidence": 91,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_dte": 0.25,
                "_short_term": st_rev,
                "_orderflow": {"delta_nifty_cvd_1m": 4500},
                "factor_audit": bullish_scorecard,
            }
            assert await rm.process_decision(dte_scalp_entry) is True
            assert dte_scalp_entry["symbol"] in ("OPT:NIFTY:25850CE", "OPT:NIFTY:25900CE"), f"Expected Deep ITM (1-2 strike) upgrade, got {dte_scalp_entry['symbol']}"
            pos_itm = (await redis_db.get_json("PAPER_POSITIONS") or {}).get(dte_scalp_entry["symbol"]) or {}
            assert pos_itm.get("is_expiry_dte") is True and pos_itm.get("is_scalp") is True
            print(f"  Quant RAG direction-isolation, ANTI_LATE_CHASE veto, and 0-DTE Deep ITM upgrade ({dte_scalp_entry['symbol']}) verified cleanly")

            # --- Phase A/B/C Production Regression & Groww v1 Execution Suite ---
            # 1) OrderflowEngine daily IST rollover reset + L1 Lee-Ready aggressor classification
            await redis_db.set_json("METRIC:CVD:NIFTY50", {"cvd": 888888, "date": "2020-01-01"})
            await redis_db.set_json("PREV_TICK:FUT:NIFTY:CURR", {"ltp": 25700.0, "volume": 1000000, "trade_date": "2020-01-01", "source": "upstox_ws"})
            oe_roll = OrderflowEngine()
            await oe_roll.process_tick({
                "symbol": "FUT:NIFTY:CURR",
                "ltp": 25700.0,
                "volume": 12000,
                "bid_ask": {"depth": [{"bidP": 25699.0, "bidQ": 100, "askP": 25700.0, "askQ": 100}]},
                "source": "upstox_ws",
            })
            cvd_rolled = await redis_db.get_json("METRIC:CVD:NIFTY50") or {}
            assert cvd_rolled.get("date") != "2020-01-01" and abs(int(cvd_rolled.get("cvd", 0))) < 50000, f"CVD rollover failed: {cvd_rolled}"
            assert oe_roll._classify_aggressor(25700.0, 25700.0, {"bid_ask": {"depth": [{"bidP": 25699.0, "askP": 25700.0}]}}) == 1
            assert oe_roll._classify_aggressor(25699.0, 25699.0, {"bid_ask": {"depth": [{"bidP": 25699.0, "askP": 25700.0}]}}) == -1

            # 2) Multi-Regime Super-Quant Technicals (ORB, Gap, ATR, RSI, ADX, HH/HL) & 32-Factor Participation Floor
            orb_1m_bars = []
            for i in range(90):
                ts_i = base_ts + i * 60
                if i < 15:
                    o = 25820.0 + (i % 3) * 2.0
                    h = 25840.0
                    low_b = 25800.0
                    c = o + 2.0
                else:
                    o = 25840.0 + ((i - 15) * 2.0)
                    h = o + 3.0
                    low_b = o - 1.0
                    c = o + 2.0
                orb_1m_bars.append({"timestamp": ts_i, "open": o, "high": h, "low": low_b, "close": c, "volume": 10000})
            st_orb = compute_short_term_technicals(orb_1m_bars, spot=25992.0, vwap=25860.0, prev_close=25720.0, vix_ltp=15.0)
            assert st_orb["atr_5m_pts"] > 0 and st_orb["rsi14_5m"] > 50 and st_orb["adx14_5m"] >= 0
            assert st_orb["orb_state"] == "ABOVE_ORB_HIGH" and st_orb["gap_type"] == "GAP_UP_AND_GO", f"Unexpected ORB/Gap: {st_orb}"
            assert st_orb["market_structure"] == "HH_HL_UPTREND", f"Unexpected structure: {st_orb}"

            # Participation floor check: 2 directional vs 30 neutral must NOT inflate to 100% alignment
            weak_state = {
                "is_market_open": True,
                "indices": {
                    "NIFTY50": {"ltp": 25800.0, "vwap": 25800.0, "day_change_pct": 0.0, "futures_ltp": 25810.0, "futures_premium": 10.0, "short_term": {}},
                    "BANKNIFTY": {"ltp": 63500.0, "vwap": 63500.0, "day_change_pct": 0.0, "futures_ltp": 63550.0, "futures_premium": 50.0, "short_term": {}},
                    "NIFTYIT": {"ltp": 40000.0, "day_change_pct": 0.0},
                    "INDIAVIX": {"ltp": 15.0, "pct_change": 0.0},
                },
                "orderflow": {"NIFTY_PCR": 1.0, "BANKNIFTY_PCR": 1.0, "NIFTY_CVD": -2500, "delta_nifty_cvd_1m": -300, "AD_RATIO": 1.0, "AD_ADVANCES": 25, "AD_DECLINES": 25},
                "options_data": {"NIFTY_GEX": 0.0, "NIFTY_MAXPAIN": 25800, "chain": {"NIFTY": {}}},
                "heavyweights": {},
                "macro": {"GIFT_NIFTY": 25800.0, "DXY": 100.0, "CRUDE": 70.0, "BOND_10Y": 4.0},
                "institutional": {"fii_net_crores": 0.0, "dii_net_crores": 0.0},
                "prev_ohlc": {"NIFTY50": {"pdh": 25950.0, "pdl": 25650.0}},
                "indian_news": [],
                "breaking_news": [],
            }
            weak_audit = compute_32_factor_audit(weak_state)
            weak_sm = weak_audit.get("summary_metrics") or {}
            assert weak_sm.get("net_alignment_pct", 100.0) <= 50.0, f"Participation floor failed: {weak_sm}"

            # 3) LLMClient Direction-Action Conflict Guardrail
            lc_guard = LLMClient()
            bad_dir_dec = {
                "action": "ENTER_PUT",
                "direction": "BULLISH",
                "symbol": "OPT:NIFTY:25600PE",
                "confidence": 92,
                "entry_confidence": 92,
                "lots": 1,
                "reason": "Contradictory direction test",
            }
            checked_dec = lc_guard._enforce_contract1(bad_dir_dec, session_ctx=wed_morning, has_open_position=False)
            assert checked_dec["action"] == "OBSERVE" and checked_dec.get("blocked_action") == "ENTER_PUT"
            assert any("DIRECTION_ACTION_CONFLICT" in r for r in checked_dec["risk_controls"]["block_reasons"])

            cd_parsed = lc_guard._parse_json('{"decision":{"action":"OBSERVE","cooldown_seconds":4200,"reason":"Chop"}}')
            assert cd_parsed and cd_parsed.get("cooldown_seconds") == 4200
            cd_enforced = lc_guard._enforce_contract1(cd_parsed, session_ctx=wed_morning, has_open_position=False)
            assert cd_enforced.get("cooldown_seconds") == 1800 and cd_enforced["risk_controls"]["llm_cooldown_seconds"] == 1800

            # 4) RiskManager Dynamic SL/TSL, Insufficient Capital Veto, Partial Scale-Out & Consecutive Loss Halt
            await redis_db.set_json("PAPER_POSITIONS", {})
            await rm.paper_trader.hydrate_from_redis()
            rm.last_trade_closed_time = 0.0
            rm.daily_trades_count = 0
            rm.consecutive_losses = 0
            rm.is_halted = False
            db_mod.set_setting("PAPER_FUNDS", "2000.0")
            await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 150.0, "bid": 149.8, "ask": 150.2})
            low_cap_dec = {
                "action": "ENTER_CALL",
                "symbol": "OPT:NIFTY:25850CE",
                "lots": 1,
                "confidence": 90,
                "entry_confidence": 90,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "factor_audit": scorecard,
            }
            await rm.process_decision(low_cap_dec)
            assert low_cap_dec["risk_controls"]["execution_authorized"] is False
            assert low_cap_dec["risk_controls"]["max_lots_permitted"] == 0
            assert "INSUFFICIENT_CAPITAL" in low_cap_dec["risk_controls"]["block_reasons"]
            db_mod.set_setting("PAPER_FUNDS", "100000.0")

            sl_nifty = RiskManager.compute_dynamic_sl_distance(150.0, 0.5, atr_5m_pts=20.0, tight_mode=False)
            sl_tight = RiskManager.compute_dynamic_sl_distance(150.0, 0.5, atr_5m_pts=20.0, tight_mode=True)
            assert 8.0 <= sl_tight <= sl_nifty <= 65.0

            # Multi-lot Partial Profit Scale-Out check (2 lots -> sells 1 lot & locks breakeven)
            await redis_db.set_json(
                "PAPER_POSITIONS",
                {
                    "OPT:NIFTY:25850CE": {
                        "net_qty": 130,
                        "avg_price": 150.0,
                        "entry_time": time.time() - 60.0,
                        "highest_price": 195.0,
                        "is_expiry_dte": False,
                        "is_scalp": False,
                    }
                },
            )
            await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 195.0, "bid": 194.8, "ask": 195.2})
            await rm.paper_trader.hydrate_from_redis()
            scale_cmd = await rm._evaluate_position_risk_rules(rm.paper_trader.open_positions, wed_morning)
            assert scale_cmd and scale_cmd.get("_partial_tp") is True and scale_cmd.get("_exact_exit_qty") == 65, f"Bad scale-out cmd: {scale_cmd}"
            assert await rm.process_decision(scale_cmd) is True
            rem_pos = (await redis_db.get_json("PAPER_POSITIONS") or {}).get("OPT:NIFTY:25850CE") or {}
            assert int(rem_pos.get("net_qty", 0)) == 65, f"Expected 1 runner lot remaining, got {rem_pos}"

            # Consecutive loss circuit-breaker halt (>=3 losing full closes)
            for idx_loss in range(3):
                await redis_db.set_json("PAPER_POSITIONS", {"OPT:NIFTY:25850CE": {"net_qty": 65, "avg_price": 160.0}})
                await rm.paper_trader.hydrate_from_redis()
                await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 130.0, "bid": 129.8, "ask": 130.2})
                await rm.process_decision({"action": "SELL", "symbol": "OPT:NIFTY:25850CE", "qty": 65, "confidence": 100, "reason": f"Loss {idx_loss + 1}"})
                rm.last_trade_closed_time = 0.0
            assert rm.consecutive_losses == 3 and rm.is_halted is True, f"Expected consecutive-loss halt, got losses={rm.consecutive_losses}, halted={rm.is_halted}"

            # 5) Groww-Only LIVE API (Checksum, Auto-Reauth, SL Place/Modify, Order List, MKT_LMT, External Close & Manual SL/TP Controls)
            sample_csv = (
                "exchange,segment,trading_symbol,underlying_symbol,expiry_date,strike_price,instrument_type,lot_size,freeze_quantity,tick_size,buy_allowed,sell_allowed\n"
                "NSE,FNO,NIFTY04DEC2625800CE,NIFTY,2099-12-31,25800,CE,65,1801,0.05,1,1\n"
                "NSE,FNO,BANKNIFTY26DEC51000PE,BANKNIFTY,2099-12-31,51000,PE,30,601,0.05,1,1\n"
                "NSE,CASH,RELIANCE,RELIANCE,,,,1,100000,0.05,1,1\n"
            )
            groww_calls = []
            mock_state = {
                "token_seq": 0,
                "active_token": "groww-session-jwt",
                "force_401_once": False,
                "positions_error": False,
                "order_create_reject": False,
                "order_create_failure_json": False,
                "modify_reject": False,
                "partial_fill_qty": None,
                "slice_prices": [],
                "broker_positions": [{"trading_symbol": "NIFTY04DEC2625800CE", "quantity": 65, "net_price": 152.5, "realised_pnl": 0.0, "product": "MIS", "segment": "FNO"}],
                "unfilled_mkt_lmt": False,
                "open_orders": [],
                "day_orders": [],
                "order_fill_map": {},
                "sl_create_payloads": [],
                "order_create_payloads": [],
                "modified_triggers": [],
                "cancelled_ids": [],
            }

            def _groww_handler(request: httpx.Request) -> httpx.Response:
                groww_calls.append((request.method, request.url.path, request.headers.get("X-API-VERSION")))
                if request.url.path == "/v1/token/api/access":
                    body = json.loads(request.content.decode())
                    expected = hashlib.sha256(("test-groww-secret" + body["timestamp"]).encode()).hexdigest()
                    assert body["checksum"] == expected and body["key_type"] == "approval"
                    mock_state["token_seq"] += 1
                    tok = "groww-session-jwt" if mock_state["token_seq"] == 1 else f"groww-refreshed-jwt-{mock_state['token_seq']}"
                    mock_state["active_token"] = tok
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"token": tok}})

                if request.url.path == "/v1/margins/detail/user":
                    if mock_state["force_401_once"]:
                        mock_state["force_401_once"] = False
                        return httpx.Response(401, json={"status": "ERROR", "message": "Token expired"})
                    assert request.headers.get("Authorization") == f"Bearer {mock_state['active_token']}"
                    return httpx.Response(200, json={
                        "status": "SUCCESS",
                        "payload": {"clear_cash": 125000.0, "fno_margin_details": {"option_buy_balance_available": 120000.0}},
                    })

                if request.url.path == "/v1/order/create":
                    if mock_state["order_create_reject"]:
                        return httpx.Response(400, json={"status": "FAILURE", "error": {"code": "GA006", "message": "Insufficient margin / DPR breach"}})
                    if mock_state.get("order_create_failure_json"):
                        return httpx.Response(200, json={"status": "FAILURE", "error": {"code": "GA001", "message": "Invalid freeze lot"}})
                    body = json.loads(request.content.decode())
                    ref_id_v = str(body.get("order_reference_id") or "")
                    assert 8 <= len(ref_id_v) <= 20 and ref_id_v.count("-") <= 2, f"Invalid Groww order_reference_id: {ref_id_v}"
                    mock_state["order_create_payloads"].append(body)
                    if body.get("order_type") == "SL":
                        if body.get("transaction_type") == "SELL":
                            assert body["price"] <= body["trigger_price"], f"Invalid SELL SL limit > trigger: {body}"
                        else:
                            assert body["price"] >= body["trigger_price"], f"Invalid BUY SL limit < trigger: {body}"
                        mock_state["sl_create_payloads"].append(body)
                    slice_id = f"GRW-{len(groww_calls)}-{body['quantity']}"
                    if body.get("order_type") == "SL":
                        ord_obj = {
                            "groww_order_id": slice_id,
                            "trading_symbol": body["trading_symbol"],
                            "order_status": "TRIGGER_PENDING",
                            "order_type": "SL",
                            "transaction_type": body["transaction_type"],
                            "quantity": body["quantity"],
                            "filled_quantity": 0,
                            "remaining_quantity": body["quantity"],
                            "trigger_price": body.get("trigger_price", 0),
                            "price": body.get("price", 0),
                            "average_fill_price": 0.0,
                        }
                        mock_state["open_orders"].append(ord_obj)
                        mock_state["day_orders"].append(ord_obj)
                        return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": slice_id, "order_status": "TRIGGER_PENDING"}})
                    fill_px = mock_state["slice_prices"].pop(0) if mock_state["slice_prices"] else 152.5
                    fill_q = mock_state["partial_fill_qty"] if mock_state["partial_fill_qty"] is not None else body["quantity"]
                    status = "OPEN" if (mock_state["unfilled_mkt_lmt"] or fill_q < body["quantity"]) else "EXECUTED"
                    mock_state["order_fill_map"][slice_id] = (fill_px, fill_q, "EXECUTED" if not mock_state["unfilled_mkt_lmt"] and fill_q == body["quantity"] else "CANCELLED")
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": slice_id, "order_status": status}})

                if request.url.path == "/v1/order/modify":
                    if mock_state["modify_reject"]:
                        return httpx.Response(400, json={"status": "FAILURE", "error": {"code": "GA006", "message": "Order already triggered/executed"}})
                    body = json.loads(request.content.decode())
                    assert "validity" not in body, f"/v1/order/modify must follow Groww schema without validity field: {body}"
                    if body.get("order_type") == "SL":
                        assert body.get("price", 0) <= body.get("trigger_price", 0), f"Invalid modify SELL SL limit > trigger: {body}"
                    mock_state["modified_triggers"].append((body["groww_order_id"], body.get("trigger_price"), body.get("quantity")))
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": body["groww_order_id"], "order_status": "OPEN"}})

                if request.url.path == "/v1/order/cancel":
                    body = json.loads(request.content.decode())
                    cid = body.get("groww_order_id")
                    mock_state["cancelled_ids"].append(cid)
                    mock_state["open_orders"] = [o for o in mock_state["open_orders"] if o["groww_order_id"] != cid]
                    for o in mock_state["day_orders"]:
                        if o.get("groww_order_id") == cid:
                            o["order_status"] = "CANCELLED"
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": cid}})

                if request.url.path.startswith("/v1/order/detail/"):
                    oid = request.url.path.split("/")[-1]
                    if mock_state["unfilled_mkt_lmt"]:
                        return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": oid, "order_status": "CANCELLED", "average_fill_price": 0.0, "filled_quantity": 0}})
                    for o in mock_state["day_orders"]:
                        if o.get("groww_order_id") == oid:
                            return httpx.Response(200, json={"status": "SUCCESS", "payload": o})
                    if oid in mock_state["order_fill_map"]:
                        px_v, q_v, st_v = mock_state["order_fill_map"][oid]
                        return httpx.Response(200, json={"status": "SUCCESS", "payload": {"groww_order_id": oid, "order_status": st_v, "average_fill_price": px_v, "filled_quantity": q_v}})
                    qty_from_id = int(oid.split("-")[-1]) if oid.split("-")[-1].isdigit() else 65
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"order_status": "EXECUTED", "average_fill_price": 152.5, "filled_quantity": qty_from_id}})

                if request.url.path == "/v1/order/list":
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"order_list": mock_state["open_orders"] + mock_state["day_orders"]}})

                if request.url.path == "/v1/positions/user":
                    if mock_state["positions_error"]:
                        return httpx.Response(503, json={"status": "ERROR"})
                    return httpx.Response(200, json={"status": "SUCCESS", "payload": {"positions": mock_state["broker_positions"]}})

                return httpx.Response(404, json={"status": "ERROR"})

            gr = GrowwRouter()
            gr.api_key = "test-groww-api-key"
            gr.api_secret = "test-groww-secret"
            await gr.client.aclose()
            gr.client = httpx.AsyncClient(base_url=gr.base_url, transport=httpx.MockTransport(_groww_handler), timeout=5.0)
            orig_async_client = httpx.AsyncClient

            class _CsvClient:
                def __init__(self, *a, **kw):
                    pass
                async def __aenter__(self):
                    return self
                async def __aexit__(self, *a):
                    pass
                async def get(self, url, **kw):
                    return httpx.Response(200, text=sample_csv)

            try:
                httpx.AsyncClient = _CsvClient
                loaded_cnt = await gr.load_instruments(force=True)
                assert loaded_cnt >= 2, f"Expected >=2 Groww instruments loaded, got {loaded_cnt}"
            finally:
                httpx.AsyncClient = orig_async_client

            assert await gr.login() is True and gr.session_token == "groww-session-jwt"
            assert gr.map_broker_to_internal("NIFTY04DEC2625800CE") == "OPT:NIFTY:25800CE"

            # Verify automatic 401 token refresh inside get_margins()
            mock_state["force_401_once"] = True
            margins = await gr.get_margins()
            assert margins["option_buy_balance_available"] == 120000.0
            assert gr.session_token.startswith("groww-refreshed-jwt-"), f"Expected 401 auto-reauth token, got {gr.session_token}"

            pos_broker = await gr.get_positions(segment="FNO")
            assert pos_broker is not None and pos_broker["OPT:NIFTY:25800CE"]["net_qty"] == 65

            # Freeze-qty slicing under Groww CSV exclusive cap (NIFTY freeze=1801 -> max legal slice 1755 = 27*65; 3510 = 1755@150 + 1755@155 -> 152.5)
            mock_state["slice_prices"] = [150.0, 155.0]
            ord_id = await gr.place_order("OPT:NIFTY:25800CE", 3510, "BUY", "MKT")
            create_calls = [c for c in groww_calls if c[1] == "/v1/order/create"]
            assert ord_id and len(create_calls) == 2 and all(c[2] == "1.0" for c in create_calls), f"Groww freeze slicing/headers failed: {groww_calls}"
            assert all(p["quantity"] == 1755 for p in mock_state["order_create_payloads"][-2:]), f"Expected legal 1755 NIFTY slice (<1801), got {mock_state['order_create_payloads'][-2:]}"
            assert gr.last_order_meta[ord_id]["fill_price"] == 152.5 and gr.last_order_meta[ord_id]["filled_qty"] == 3510

            # BANKNIFTY freeze=601 -> max legal slice 600 (20 lots * 30), never sends invalid 601 qty!
            bn_slice_chk = GrowwRouter._max_legal_slice_qty({"lot_size": 30, "freeze_quantity": 601})
            assert bn_slice_chk == 600, f"Expected BANKNIFTY max legal slice 600 (<601), got {bn_slice_chk}"

            # Offline weekly/monthly compact NSE symbol fallback (`NIFTY26D0825600PE` weekly vs `NIFTY26DEC25600PE` monthly)
            await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2026-12-08"})
            wk_meta = await gr.resolve_instrument("OPT:NIFTY:25600PE")
            assert wk_meta["trading_symbol"] == "NIFTY26D0825600PE", f"Expected NIFTY26D0825600PE weekly format, got {wk_meta}"
            await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2026-12-29"})
            mo_meta = await gr.resolve_instrument("OPT:NIFTY:25600PE")
            assert mo_meta["trading_symbol"] == "NIFTY26DEC25600PE", f"Expected NIFTY26DEC25600PE monthly format, got {mo_meta}"

            # Partial fill MKT_LMT stops immediately after slice 1 instead of chasing slice 2
            mock_state["partial_fill_qty"] = 910
            creates_before_pf = len([c for c in groww_calls if c[1] == "/v1/order/create"])
            pf_id = await gr.place_order("OPT:NIFTY:25800CE", 3510, "BUY", "MKT_LMT", price=155.0)
            creates_after_pf = len([c for c in groww_calls if c[1] == "/v1/order/create"])
            assert pf_id and creates_after_pf == creates_before_pf + 1 and gr.last_order_meta[pf_id]["filled_qty"] == 910
            mock_state["partial_fill_qty"] = None

            # Broker 400 & HTTP-200 FAILURE JSON rejection must both cleanly return None
            mock_state["order_create_reject"] = True
            assert await gr.place_order("OPT:NIFTY:25800CE", 65, "BUY", "MKT") is None
            mock_state["order_create_reject"] = False
            mock_state["order_create_failure_json"] = True
            assert await gr.place_order("OPT:NIFTY:25800CE", 65, "BUY", "MKT") is None
            mock_state["order_create_failure_json"] = False

            # Unfilled MKT_LMT cap cancels cleanly & returns None (never creates phantom position)
            mock_state["unfilled_mkt_lmt"] = True
            unfilled_id = await gr.place_order("OPT:NIFTY:25800CE", 65, "BUY", "MKT_LMT", price=145.0)
            assert unfilled_id is None, f"Unfilled MKT_LMT should return None, got {unfilled_id}"
            mock_state["unfilled_mkt_lmt"] = False

            # Multi-slice Resting SL placement (2405 = 1755 + 650) + modify (without validity) + cancel-before-exit lifecycle
            sl_slices = await gr.place_sl_order("OPT:NIFTY:25800CE", 2405, trigger_price=125.13, side="SELL")
            assert len(sl_slices) == 2 and sl_slices[0]["qty"] == 1755 and sl_slices[1]["qty"] == 650 and sl_slices[0]["trigger_price"] == 125.15, f"Multi-slice SL failed: {sl_slices}"
            assert await gr.modify_order(sl_slices[0]["order_id"], segment="FNO", quantity=1755, trigger_price=140.22) is True
            assert mock_state["modified_triggers"][-1][1] == 140.2
            assert await gr.cancel_symbol_exit_orders("OPT:NIFTY:25800CE") >= 2

            # Official Groww SDK alignment: MARKET order sends trigger_price=None, valid 8-20 char ref_id, TOTP flow, 150/24h token cooldown, explicit 0 margin, order margin calc & paise tick guard
            mkt_payload = next(p for p in mock_state["order_create_payloads"] if p.get("order_type") == "MARKET")
            assert mkt_payload["trigger_price"] is None and 8 <= len(mkt_payload["order_reference_id"]) <= 20 and mkt_payload["order_reference_id"].count("-") <= 2, (
                f"MARKET payload must align with Groww SDK v1.5 schema: {mkt_payload}"
            )
            totp_calls = []
            def _totp_and_margin_handler(request: httpx.Request) -> httpx.Response:
                p = request.url.path
                if p == "/v1/token/api/access":
                    body = json.loads(request.content.decode("utf-8"))
                    totp_calls.append((body, request.headers.get("authorization"), request.headers.get("x-request-id")))
                    if body.get("key_type") == "totp" and len(str(body.get("totp") or "")) == 6:
                        return httpx.Response(200, json={"token": "groww-totp-jwt"})
                    return httpx.Response(401, json={"status": "FAILURE"})
                if p == "/v1/margins/detail/user":
                    return httpx.Response(
                        200,
                        json={
                            "status": "SUCCESS",
                            "payload": {"clear_cash": 50000.0, "fno_margin_details": {"option_buy_balance_available": 0.0}},
                        },
                    )
                if p == "/v1/margins/detail/orders":
                    return httpx.Response(
                        200,
                        json={"status": "SUCCESS", "payload": {"option_buy_premium": 9100.0, "brokerage_and_charges": 28.5, "total_requirement": 9128.5}},
                    )
                return httpx.Response(404, json={"status": "FAILURE"})

            GrowwRouter._last_token_failure_ts = 0.0
            gr_totp = GrowwRouter()
            gr_totp.totp_token = "totp-bearer-key"
            gr_totp.totp_secret = "JBSWY3DPEHPK3PXP"
            gr_totp.api_key = ""
            gr_totp.api_secret = ""
            await gr_totp.client.aclose()
            gr_totp.client = httpx.AsyncClient(base_url=gr_totp.base_url, transport=httpx.MockTransport(_totp_and_margin_handler), timeout=5.0)
            gr_totp._internal_to_meta = dict(gr._internal_to_meta)
            gr_totp._instruments_date = gr._instruments_date
            tok_totp = await gr_totp._exchange_access_token()
            assert tok_totp == "groww-totp-jwt" and totp_calls[0][0]["key_type"] == "totp" and totp_calls[0][1] == "Bearer totp-bearer-key" and totp_calls[0][2], (
                f"Groww TOTP flow failed: {totp_calls}"
            )
            gr_totp.session_token = tok_totp
            gr_totp._token_date = gr_totp._current_session_day()
            zero_m = await gr_totp.get_margins()
            assert zero_m["option_buy_balance_available"] == 0.0, f"Explicit 0 option_buy_balance_available must not fall back to clear_cash: {zero_m}"
            ord_m = await gr_totp.get_order_margin("OPT:NIFTY:25800CE", 65, "BUY", "MARKET")
            assert ord_m.get("total_requirement") == 9128.5, f"Order margin calculator failed: {ord_m}"
            # Failed token exchange must activate cooldown so 150/24h Groww auth cap is never burned, and Redis caches valid tokens across restarts
            GrowwRouter._shared_token = None
            GrowwRouter._shared_token_date = ""
            await gr_totp._save_cached_token_to_redis(gr_totp._current_session_day(), gr_totp._credential_signature(), "groww-totp-jwt")
            calls_before_restart = len(totp_calls)
            assert await gr_totp.login() is True and len(totp_calls) == calls_before_restart, (
                f"Redis-cached same-day token must authenticate across restarts without hitting /v1/token/api/access: {totp_calls[calls_before_restart:]}"
            )
            gr_totp.totp_token = ""
            gr_totp.totp_secret = ""
            gr_totp.api_key = "bad-key"
            gr_totp.api_secret = "bad-secret"
            before_fail = len(totp_calls)
            assert await gr_totp._exchange_access_token() is None and "HTTP 401" in gr_totp.last_auth_error
            assert await gr_totp._exchange_access_token() is None and "cooldown" in gr_totp.last_auth_error.lower()
            assert len(totp_calls) == before_fail + 1, f"Failed token exchange must obey cooldown before retrying /v1/token/api/access: {len(totp_calls) - before_fail}"
            GrowwRouter._last_token_failure_ts = 0.0
            await gr_totp.shutdown()

            # Hot-reload check: simulate user updating GROWW_API_KEY in .env cleanly in memory
            import core.config as _cfg_mod
            orig_env_key = os.environ.get("GROWW_API_KEY")
            orig_cfg_load = _cfg_mod.load_dotenv
            try:
                gr_hot = GrowwRouter()
                os.environ["GROWW_API_KEY"] = "hot-reloaded-groww-jwt"
                _cfg_mod.load_dotenv = lambda *a, **kw: True
                gr_hot.sync_credentials_from_env()
                assert gr_hot.api_key == "hot-reloaded-groww-jwt", f"Expected hot-reloaded key, got {gr_hot.api_key}"
                await gr_hot.shutdown()
            finally:
                _cfg_mod.load_dotenv = orig_cfg_load
                if orig_env_key is None:
                    os.environ.pop("GROWW_API_KEY", None)
                else:
                    os.environ["GROWW_API_KEY"] = orig_env_key
                settings.reload_groww_env()

            # LIVE RiskManager autonomous parity: sync positions, TSL broker modify, modify-race naked-short guard, 2-lot partial TP, external close & drift veto
            live_parity_rm = RiskManager(mode="PAPER")
            live_parity_rm.mode = "LIVE"
            live_parity_rm.groww_router = gr
            live_parity_rm.is_halted = False
            # Only contracts the engine opened are adopted; the user's own Groww trades (SENSEX, other NIFTY strikes) are ignored
            await redis_db.set_json("LIVE_ENGINE_OWNED", {})
            await redis_db.set_json("LIVE_POSITIONS", {})
            engine_pos_row = dict(mock_state["broker_positions"][0])
            manual_nifty_row = {"trading_symbol": "NIFTY04DEC2626000PE", "quantity": 65, "net_price": 98.0, "realised_pnl": 0.0, "product": "NRML", "segment": "FNO"}
            manual_sensex_row = {"trading_symbol": "SENSEX26D1084600CE", "quantity": 20, "net_price": 410.0, "realised_pnl": 0.0, "product": "MIS", "segment": "FNO"}
            mock_state["broker_positions"] = [engine_pos_row, manual_nifty_row, manual_sensex_row]
            unclaimed = await live_parity_rm._sync_live_positions_from_broker(force=True)
            assert unclaimed == {} and {"NIFTY04DEC2625800CE", "NIFTY04DEC2626000PE", "SENSEX26D1084600CE"} <= live_parity_rm._ignored_live_positions, (
                f"Groww positions the engine never opened must not be adopted: {unclaimed} ignored={live_parity_rm._ignored_live_positions}"
            )
            await live_parity_rm._claim_live_symbol("OPT:NIFTY:25800CE")
            synced = await live_parity_rm._sync_live_positions_from_broker(force=True)
            assert list(synced) == ["OPT:NIFTY:25800CE"] and synced["OPT:NIFTY:25800CE"]["avg_price"] == 152.5, f"Expected only the engine contract: {synced}"
            assert (await live_parity_rm._owned_live_symbols()).get("OPT:NIFTY:25800CE") == "NIFTY04DEC2625800CE", "First adoption must pin the exact Groww contract"
            # A manual trade adopted before this rule existed must close silently (no engine P&L, ledger row or lesson)
            await redis_db.set_json("LIVE_POSITIONS", {
                **synced,
                "SENSEX26D1084600CE": {"symbol": "SENSEX26D1084600CE", "broker_symbol": "SENSEX26D1084600CE", "net_qty": 20, "avg_price": 410.0, "current_ltp": 395.0},
            })
            mock_state["broker_positions"] = [engine_pos_row, manual_nifty_row]
            pnl_before_manual_exit = live_parity_rm.daily_pnl
            after_manual_exit = await live_parity_rm._sync_live_positions_from_broker(force=True)
            assert live_parity_rm.daily_pnl == pnl_before_manual_exit and list(after_manual_exit) == ["OPT:NIFTY:25800CE"], (
                f"Manual SENSEX close leaked into engine state: pnl={live_parity_rm.daily_pnl} positions={after_manual_exit}"
            )
            mock_state["broker_positions"] = [engine_pos_row]

            # Transient 503 on get_positions must preserve cached LIVE_POSITIONS (never false external exit)
            mock_state["positions_error"] = True
            preserved = await live_parity_rm._sync_live_positions_from_broker(force=True)
            assert "OPT:NIFTY:25800CE" in preserved, f"Transient broker error wiped cached position: {preserved}"
            mock_state["positions_error"] = False

            # Autonomous Broker SL Arming + TSL Ratchet -> POST /v1/order/modify + Race Safety when SL already triggered on Groww
            await redis_db.set_json("LTP:OPT:NIFTY:25800CE", {"ltp": 160.0, "bid": 159.8, "ask": 160.2})
            assert await live_parity_rm._sync_broker_sl_order("OPT:NIFTY:25800CE", synced["OPT:NIFTY:25800CE"], 65, target_sl=128.0) is True
            live_parity_rm._last_sl_modify_ts["OPT:NIFTY:25800CE"] = 0.0
            synced["OPT:NIFTY:25800CE"]["current_ltp"] = 185.0
            assert await live_parity_rm._sync_broker_sl_order("OPT:NIFTY:25800CE", synced["OPT:NIFTY:25800CE"], 65, target_sl=155.0) is True
            assert mock_state["modified_triggers"][-1][1] == 155.0

            # Modify race condition: Groww rejects /modify because SL already filled and position is now flat -> MUST NOT re-place naked short SL!
            mock_state["modify_reject"] = True
            mock_state["broker_positions"] = []
            sl_count_before_race = len(mock_state["sl_create_payloads"])
            live_parity_rm._last_sl_modify_ts["OPT:NIFTY:25800CE"] = 0.0
            race_res = await live_parity_rm._sync_broker_sl_order("OPT:NIFTY:25800CE", synced["OPT:NIFTY:25800CE"], 65, target_sl=160.0)
            assert race_res is False and len(mock_state["sl_create_payloads"]) == sl_count_before_race, "Race condition placed a duplicate SL when position already flat!"
            mock_state["modify_reject"] = False
            mock_state["broker_positions"] = [{"trading_symbol": "NIFTY04DEC2625800CE", "quantity": 65, "net_price": 152.5, "realised_pnl": 0.0, "product": "MIS", "segment": "FNO"}]

            # Autonomous AI HOLD tightening-only update check + Target Profit (TP) auto exit rule
            await redis_db.set_json("LIVE_POSITIONS", synced)
            await live_parity_rm.process_decision({"action": "HOLD", "symbol": "OPT:NIFTY:25800CE", "stop_loss": 142.0, "_session_ctx": wed_morning})
            await live_parity_rm.process_decision({"action": "HOLD", "symbol": "OPT:NIFTY:25800CE", "stop_loss": 120.0, "take_profit": 190.0, "_session_ctx": wed_morning})
            after_ai_hold = (await redis_db.get_json("LIVE_POSITIONS") or {})["OPT:NIFTY:25800CE"]
            assert after_ai_hold["custom_stop_loss"] == 142.0 and after_ai_hold["take_profit"] == 190.0, f"AI HOLD autonomous update failed: {after_ai_hold}"

            await redis_db.set_json("LTP:OPT:NIFTY:25800CE", {"ltp": 192.0, "bid": 191.5, "ask": 192.0})
            tp_cmd = await live_parity_rm._evaluate_position_risk_rules({"OPT:NIFTY:25800CE": after_ai_hold}, wed_morning)
            assert tp_cmd and "Target Profit (TP) Hit" in tp_cmd["reason"], f"Expected TP hit command: {tp_cmd}"

            # External broker SL/app close reconciliation check
            mock_state["broker_positions"] = []
            mock_state["day_orders"] = [{
                "groww_order_id": "EXT-SL-999",
                "trading_symbol": "NIFTY04DEC2625800CE",
                "order_status": "EXECUTED",
                "transaction_type": "SELL",
                "quantity": 65,
                "filled_quantity": 65,
                "average_fill_price": 172.5,
                "remark": "Triggered SL",
            }]
            reconciled = await live_parity_rm._sync_live_positions_from_broker(force=True)
            assert reconciled == {} and round(live_parity_rm.daily_pnl, 2) == 1300.0, f"External close PnL reconciliation failed: {live_parity_rm.daily_pnl}"

            # Full Autonomous LIVE 2-lot lifecycle: Auto BUY MKT_LMT -> Auto SL Armed -> Partial TP Scale-Out (re-arms 1 lot SL) -> Full Runner Exit
            mock_state["broker_positions"] = [{"trading_symbol": "NIFTY04DEC2625800CE", "quantity": 130, "net_price": 152.5, "realised_pnl": 0.0, "product": "MIS", "segment": "FNO"}]
            live_parity_rm.last_trade_closed_time = 0.0
            live_parity_rm.daily_trades_count = 0
            live_parity_rm.consecutive_losses = 0
            await redis_db.set_json("LIVE_POSITIONS", {})
            await redis_db.set_json("LTP:OPT:NIFTY:25800CE", {"ltp": 152.5, "bid": 152.2, "ask": 152.6})
            auto_buy_dec = {
                "action": "ENTER_CALL",
                "symbol": "OPT:NIFTY:25800CE",
                "lots": 2,
                "confidence": 92,
                "entry_confidence": 92,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "factor_audit": scorecard,
            }
            assert await live_parity_rm.process_decision(auto_buy_dec) is True
            pos_2lot = (await redis_db.get_json("LIVE_POSITIONS") or {}).get("OPT:NIFTY:25800CE") or {}
            assert pos_2lot.get("net_qty") == 130 and pos_2lot.get("broker_sl_slices"), f"Auto LIVE BUY did not arm resting Groww SL: {pos_2lot}"
            await redis_db.set_json("LTP:OPT:NIFTY:25800CE", {"ltp": 195.0, "bid": 194.8, "ask": 195.2})
            partial_live_cmd = await live_parity_rm._evaluate_position_risk_rules({"OPT:NIFTY:25800CE": pos_2lot}, wed_morning)
            assert partial_live_cmd and partial_live_cmd.get("_partial_tp") is True
            assert await live_parity_rm.process_decision(partial_live_cmd) is True
            runner_pos = (await redis_db.get_json("LIVE_POSITIONS") or {}).get("OPT:NIFTY:25800CE") or {}
            assert runner_pos.get("net_qty") == 65 and runner_pos.get("broker_sl_slices"), f"Runner lot did not re-arm SL after partial TP: {runner_pos}"
            mock_state["broker_positions"] = [{"trading_symbol": "NIFTY04DEC2625800CE", "quantity": 65, "net_price": 152.5, "realised_pnl": 0.0, "product": "MIS", "segment": "FNO"}]
            orders_before_ai_exit = len(mock_state["order_create_payloads"])
            prev_ai_exit_live = settings.AI_EXIT_ENABLED
            settings.AI_EXIT_ENABLED = True
            try:
                await live_parity_rm.process_decision({"action": "EXIT", "symbol": "OPT:NIFTY:26000CE", "lots": 1, "confidence": 90, "provider": "tokenrouter", "_session_ctx": wed_morning})
            finally:
                settings.AI_EXIT_ENABLED = prev_ai_exit_live
            ai_exit_orders = [p for p in mock_state["order_create_payloads"][orders_before_ai_exit:] if p.get("order_type") != "SL"]
            assert (
                len(ai_exit_orders) == 1
                and ai_exit_orders[0]["transaction_type"] == "SELL"
                and "25800CE" in ai_exit_orders[0]["trading_symbol"]
                and ai_exit_orders[0]["quantity"] == 65
            ), f"LIVE AI EXIT naming a contract we do not hold must sell only the open runner: {ai_exit_orders}"

            # Pre-entry price drift check (>15% spike during LLM thinking must be vetoed)
            drift_rm = RiskManager(mode="PAPER")
            drift_rm.is_halted = False
            await redis_db.set_json("PAPER_POSITIONS", {})
            await redis_db.set_json("LTP:OPT:NIFTY:25800CE", {"ltp": 185.0, "bid": 184.5, "ask": 185.0})
            drift_dec = {
                "action": "ENTER_CALL",
                "symbol": "OPT:NIFTY:25800CE",
                "lots": 1,
                "confidence": 92,
                "entry_confidence": 92,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_ref_opt_quotes": {"OPT:NIFTY:25800CE": 150.0},
                "factor_audit": scorecard,
            }
            await drift_rm.process_decision(drift_dec)
            assert "PRICE_DRIFT_TOO_HIGH" in drift_dec["risk_controls"]["block_reasons"], f"Expected drift veto: {drift_dec['risk_controls']}"

            # API close_position, set_mode (Groww-only) & Upstox Analytics token check
            import api as api_mod
            from data_ingestion.historical_data import UpstoxHistoryClient
            orig_rm = api_mod.ai_brain.risk_manager
            orig_mode = api_mod.ai_brain.mode
            orig_setting_mode = settings.TRADING_MODE
            orig_saved_mode = db_mod.get_setting("TRADING_MODE")
            orig_up_an = settings.UPSTOX_ANALYTICS_TOKEN
            orig_up_acc = settings.UPSTOX_ACCESS_TOKEN
            try:
                api_mod.ai_brain.risk_manager = live_parity_rm
                api_mod.ai_brain.mode = "LIVE"
                mock_state["broker_positions"] = [{"trading_symbol": "NIFTY04DEC2625800CE", "quantity": 65, "net_price": 152.5, "realised_pnl": 0.0, "product": "NRML", "segment": "FNO"}]
                before_close_creates = len([c for c in groww_calls if c[1] == "/v1/order/create"])
                res_close = await api_mod.close_single_position(api_mod.ClosePositionRequest(symbol="OPT:NIFTY:25800CE"))
                assert res_close.get("status") == "success", f"Unexpected LIVE close_position response: {res_close}"
                assert mock_state["order_create_payloads"][-1]["product"] == "NRML", f"LIVE close must match NRML position product: {mock_state['order_create_payloads'][-1]}"
                after_close_creates = len([c for c in groww_calls if c[1] == "/v1/order/create"])
                assert after_close_creates == before_close_creates + 1, "Expected close_position to cancel SL and place MARKET SELL"
                res_paper = await api_mod.set_trading_mode(api_mod.ModeUpdate(mode="PAPER"))
                assert res_paper.get("status") == "success" and settings.TRADING_MODE == "PAPER"

                settings.UPSTOX_ANALYTICS_TOKEN = "analytics-read-only-1yr"
                settings.UPSTOX_ACCESS_TOKEN = ""
                uh = UpstoxHistoryClient()
                assert uh.configuration.access_token == "analytics-read-only-1yr"
            finally:
                api_mod.ai_brain.risk_manager = orig_rm
                api_mod.ai_brain.mode = orig_mode
                settings.TRADING_MODE = orig_setting_mode
                if orig_saved_mode is None:
                    try:
                        with sqlite3.connect(db_mod.DB_PATH, timeout=5.0) as _c:
                            _c.execute("DELETE FROM system_settings WHERE key = 'TRADING_MODE'")
                            _c.commit()
                    except Exception:
                        pass
                else:
                    db_mod.set_setting("TRADING_MODE", orig_saved_mode)
                settings.UPSTOX_ANALYTICS_TOKEN = orig_up_an
                settings.UPSTOX_ACCESS_TOKEN = orig_up_acc

            await gr.shutdown()

            # 6) Regression checks for Option Zombie Filtering, Share-Scale OI Skew, GIFT Gap, 09:15 Rollover, & Win-Rate Count
            now_chk_ts = time.time()
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25670.0})
            await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2026-12-08"})
            await redis_db.set_json(
                "LTP:OPT:NIFTY:25700CE",
                {"symbol": "OPT:NIFTY:25700CE", "oi": 1_000_000, "expiry_date": "2026-12-08", "timestamp": now_chk_ts},
            )
            await redis_db.set_json(
                "LTP:OPT:NIFTY:25700PE",
                {"symbol": "OPT:NIFTY:25700PE", "oi": 750_000, "expiry_date": "2026-12-08", "timestamp": now_chk_ts - 1800.0},
            )
            await redis_db.set_json(
                "LTP:OPT:NIFTY:27000CE",
                {"symbol": "OPT:NIFTY:27000CE", "oi": 14_682_135, "expiry_date": "2026-12-01", "timestamp": now_chk_ts - 150_000.0},
            )
            ge_chk = GreeksEngine()
            await ge_chk.calculate_pcr("INDEX:NIFTY50")
            await ge_chk.calculate_max_pain("INDEX:NIFTY50")
            pcr_clean = await redis_db.get_json("METRIC:PCR:NIFTY50") or {}
            assert abs(float(pcr_clean.get("pcr") or 0.0) - 0.75) < 0.01, f"Zombie option key skewed PCR: {pcr_clean}"
            assert await redis_db.get_json("LTP:OPT:NIFTY:25700PE") is not None, "Off-hours 1800s option contract was wrongly purged!"
            assert await redis_db.get_json("LTP:OPT:NIFTY:27000CE") is None, "Zombie option key was not purged!"

            # Sparse off-hours WS LTPC tick must preserve hydrated REST Bid/Ask/OI/Greeks/Expiry metadata
            pn_meta = PrimaryDataNode()
            pn_meta._opt_meta_cache["OPT:NIFTY:25700CE"] = {
                "symbol": "OPT:NIFTY:25700CE",
                "oi": 1_000_000,
                "prev_oi": 900_000,
                "delta_oi": 100_000,
                "volume": 500_000,
                "bid": 199.0,
                "ask": 200.5,
                "bid_ask_spread": 1.5,
                "iv": 15.4,
                "delta": 0.55,
                "expiry_date": "2026-12-08",
            }
            merged_opt = pn_meta._merge_option_tick_meta(
                "OPT:NIFTY:25700CE",
                {"symbol": "OPT:NIFTY:25700CE", "ltp": 201.0, "volume": 0, "oi": 0, "bid_ask": {"depth": []}},
            )
            assert merged_opt["bid"] == 199.0 and merged_opt["ask"] == 200.5 and merged_opt["iv"] == 15.4 and merged_opt["delta_oi"] == 100_000, merged_opt

            # Share-scale dominant CALL writing (20.6M CE vs 5.95M PE) -> CALL_WRITING_CAP (not STRADDLE_WRITING_PIN)
            skew_qi = compute_institutional_quant_intel({
                "indices": {"NIFTY50": {"ltp": 25670.0, "day_change_pct": -0.5, "short_term": {}}, "BANKNIFTY": {"day_change_pct": -0.3}},
                "options_data": {"NIFTY_GEX": 10e9, "NIFTY_MAXPAIN": 25700, "chain": {"NIFTY": {"25700CE": {"ltp": 150.0, "delta_oi": 20_678_775}, "25700PE": {"ltp": 140.0, "delta_oi": 5_955_755}}}},
                "heavyweights": {},
                "orderflow": {},
            })
            assert skew_qi["oi_flow_bias"] == "CALL_WRITING_CAP", f"Share-scale OI skew misclassified: {skew_qi}"

            # Off-hours GIFT Nifty implied gap vs NSE Futures overrides negative overnight tick delta
            gift_audit = compute_32_factor_audit({
                "session_context": {"is_market_open": False, "market_session": "PRE_MARKET"},
                "indices": {"NIFTY50": {"ltp": 25670.0, "futures_ltp": 25747.7}, "BANKNIFTY": {"ltp": 63785.0}, "NIFTYIT": {"ltp": 32547.0}, "INDIAVIX": {"ltp": 16.0}},
                "orderflow": {},
                "options_data": {"chain": {}},
                "heavyweights": {},
                "macro": {"GIFT_NIFTY": 25905.0, "GIFT_NIFTY_change": -50.0, "GIFT_implied_gap_pts": 157.3, "GIFT_implied_gap_pct": 0.61},
                "institutional": {},
                "prev_ohlc": {"NIFTY50": {"pdh": 25813.85, "pdl": 25536.8}},
            })
            f27 = next(f for f in gift_audit["factors"] if f["id"] == 27)
            assert f27["evidence"] == "BULLISH" and "+157.3" in f27["value"], f"Bad GIFT benchmark scoring: {f27}"

            # 09:15 Open rollover guard: yesterday Dec 2 bars MUST NOT leak into today's Dec 3 intraday momentum/ORB
            dec2_bars = [{"timestamp": base_ts + 86400 + i * 60, "open": 25600.0 + i, "high": 25605.0 + i, "low": 25595.0, "close": 25602.0 + i} for i in range(60)]
            st_open_roll = compute_short_term_technicals(
                dec2_bars,
                spot=25820.0,
                vwap=25820.0,
                prev_close=25670.0,
                is_open=True,
                session_date="2026-12-03",
                tick_open=25820.0,
            )
            assert st_open_roll["momentum_5m_pts"] == 0.0 and st_open_roll["orb_state"] == "OPENING_RANGE_FORMING", f"Prior session leaked into open: {st_open_roll}"
            assert st_open_roll["gap_pts"] == 150.0 and st_open_roll["is_prior_session_bars"] is True, f"Bad open gap metadata: {st_open_roll}"

            # Closed-trade BUY/SELL win-rate test on fresh DB (5 wins, 2 losses, 7 BUY rows -> 71.4%, NOT 35.7%)
            from strategy_engine.multi_day_memory import MultiDayMemoryEngine
            wr_db = os.path.join(tmp_dir, "wr_test.db")
            conn_wr = sqlite3.connect(wr_db, timeout=5.0)
            conn_wr.execute(
                "CREATE TABLE IF NOT EXISTS trade_logs (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT, symbol TEXT, action TEXT, qty INTEGER, price REAL, confidence INTEGER, reason TEXT, pnl REAL, mode TEXT, fund_balance REAL)"
            )
            for idx_w in range(5):
                conn_wr.execute("INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode, fund_balance) VALUES (?, ?, 'BUY', 65, 100.0, 85, 'E', 0.0, 'PAPER', 50000.0)", (f"2026-12-02T10:0{idx_w}:00", "OPT:NIFTY:25700CE"))
                conn_wr.execute("INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode, fund_balance) VALUES (?, ?, 'SELL', 65, 120.0, 90, 'X', 1300.0, 'PAPER', 51300.0)", (f"2026-12-02T10:0{idx_w}:30", "OPT:NIFTY:25700CE"))
            for idx_l in range(2):
                conn_wr.execute("INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode, fund_balance) VALUES (?, ?, 'BUY', 65, 100.0, 85, 'E', 0.0, 'PAPER', 50000.0)", (f"2026-12-02T11:0{idx_l}:00", "OPT:NIFTY:25700PE"))
                conn_wr.execute("INSERT INTO trade_logs (timestamp, symbol, action, qty, price, confidence, reason, pnl, mode, fund_balance) VALUES (?, ?, 'SELL', 65, 85.0, 90, 'X', -975.0, 'PAPER', 49025.0)", (f"2026-12-02T11:0{idx_l}:30", "OPT:NIFTY:25700PE"))
            conn_wr.commit()
            conn_wr.close()
            import strategy_engine.multi_day_memory as mdm_mod
            orig_mdm_db = mdm_mod.DB_PATH
            try:
                mdm_mod.DB_PATH = wr_db
                exp_stats = MultiDayMemoryEngine()._get_recent_engine_experience()
                assert exp_stats.get("wins") == 5 and exp_stats.get("losses") == 2 and exp_stats.get("recent_trades_count") == 7 and exp_stats.get("win_rate") == "71.4%", f"Win rate diluted by BUY rows: {exp_stats}"
            finally:
                mdm_mod.DB_PATH = orig_mdm_db
                if os.path.exists(wr_db):
                    os.remove(wr_db)

            # Live GIFT Nifty parity vs NSE Futures + PRE_OPEN basis/momentum/gap & Capped Heavyweight Weighting + Narrow-Bias Conviction
            gift_live_audit = compute_32_factor_audit({
                "session_context": {"is_market_open": True, "market_session": "OPENING_DISCOVERY"},
                "indices": {"NIFTY50": {"ltp": 25738.3, "futures_ltp": 25865.5, "futures_premium": 127.2}, "BANKNIFTY": {"ltp": 63747.2}, "NIFTYIT": {"ltp": 32700.0}, "INDIAVIX": {"ltp": 15.3}},
                "orderflow": {},
                "options_data": {"chain": {}},
                "heavyweights": {},
                "macro": {"GIFT_NIFTY": 25854.5, "GIFT_NIFTY_change": -100.5},
                "institutional": {},
                "prev_ohlc": {"NIFTY50": {"pdh": 25813.85, "pdl": 25536.8}},
            })
            f27_live = next(f for f in gift_live_audit["factors"] if f["id"] == 27)
            assert f27_live["evidence"] == "NEUTRAL" and "vs Fut -11.0" in f27_live["value"], f"Live GIFT parity misclassified: {f27_live}"

            preopen_audit = compute_32_factor_audit({
                "session_context": {"is_market_open": False, "market_session": "PRE_OPEN"},
                "indices": {"NIFTY50": {"ltp": 25774.9, "futures_ltp": 25747.7, "futures_premium": -27.2}, "BANKNIFTY": {"ltp": 64013.15}, "NIFTYIT": {"ltp": 32768.95}, "INDIAVIX": {"ltp": 16.1}},
                "orderflow": {},
                "options_data": {"chain": {}},
                "heavyweights": {},
                "macro": {"GIFT_NIFTY": 25892.5, "GIFT_NIFTY_change": -62.5, "GIFT_implied_gap_pts": 144.8},
                "institutional": {},
                "prev_ohlc": {"NIFTY50": {"pdh": 25813.85, "pdl": 25536.8}},
            })
            f3_pre = next(f for f in preopen_audit["factors"] if f["id"] == 3)
            assert f3_pre["evidence"] == "NEUTRAL" and "Pre-open" in f3_pre["value"], f"PRE_OPEN stale futures basis leaked BEARISH: {f3_pre}"

            st_preopen = compute_short_term_technicals(
                dec2_bars,
                spot=25774.9,
                vwap=25747.7,
                prev_close=25670.0,
                is_open=False,
                session_date="2026-12-03",
                tick_open=25774.9,
                is_pre_open=True,
            )
            assert st_preopen["gap_pts"] == 104.9 and st_preopen["momentum_5m_pts"] <= 10.0, f"PRE_OPEN leaked prior open or fake breakout: {st_preopen}"

            capped = LiveMarketPoller._normalize_capped_weights({"BSE": 100.0, "HDFCBANK": 10.0, "ICICIBANK": 8.0, "RELIANCE": 7.0, "INFY": 5.0}, max_pct=12.0)
            assert max(capped.values()) <= 100.0 and capped["HDFCBANK"] > capped["INFY"], f"Bad weight cap: {capped}"
            capped_many = LiveMarketPoller._normalize_capped_weights({f"S{i}": (500.0 if i == 0 else 10.0) for i in range(27)}, max_pct=12.0)
            assert capped_many["S0"] == 12.0 and abs(sum(capped_many.values()) - 100.0) < 0.5, f"Unfair single-stock weight cap: {capped_many}"

            # Replay of 09:30:40 losing counter-trend SCALP_BOUNCE_CALL (mom_15m=-6.35, GAP_UP_FILLING, LONG_GAMMA_PIN above MaxPain) MUST be blocked!
            bad_scalp_dec = {
                "action": "ENTER_CALL",
                "setup": "SCALP_BOUNCE_CALL",
                "symbol": "OPT:NIFTY:25800CE",
                "lots": 1,
                "confidence": 91,
                "entry_confidence": 91,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 2.0,
                "_short_term": {
                    "momentum_5m_pts": 30.5,
                    "momentum_15m_pts": -6.35,
                    "runway_to_vwap_pts": 120.19,
                    "gap_type": "GAP_UP_FILLING",
                    "orb_state": "INSIDE_ORB",
                    "short_term_regime": "BULLISH_REVERSAL_SCALP",
                    "late_call_chase": False,
                    "late_put_chase": False,
                },
                "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "pin_risk": "MODERATE", "max_pain_dist_pts": 23.5, "gap_type": "GAP_UP_FILLING", "orb_state": "INSIDE_ORB"},
                "_orderflow": {"delta_nifty_cvd_1m": 3770},
                "factor_audit": {"summary_metrics": {"net_alignment_pct": 69.2, "dominant_bias": "BULLISH", "critical_failures": 0}},
                "risk_controls": {},
            }
            scalp_rm = RiskManager(mode="PAPER")
            scalp_rm.is_halted = False
            scalp_rm.last_trade_closed_time = 0.0
            await redis_db.set_json("PAPER_POSITIONS", {})
            await scalp_rm.paper_trader.hydrate_from_redis()
            await scalp_rm.process_decision(bad_scalp_dec)
            assert bad_scalp_dec["risk_controls"]["execution_authorized"] is False
            assert "COUNTER_TREND_UNCONFIRMED:CALL_NEG_15M" in bad_scalp_dec["risk_controls"]["block_reasons"], f"Expected COUNTER_TREND_UNCONFIRMED block: {bad_scalp_dec}"

            # Gap-adjusted market_structure: gap-up opening selloff MUST NOT fabricate fake HH_HL_UPTREND against yesterday's bars!
            dec2_tail = [{"timestamp": base_ts + 86400 + i * 60, "open": 25600.0 + i, "high": 25604.0 + i, "low": 25596.0 + i, "close": 25601.0 + i} for i in range(60)]
            dec3_selloff = [{"timestamp": base_ts + 2 * 86400 + i * 60, "open": 25820.0 - i * 4.5, "high": 25822.0 - i * 4.0, "low": 25812.0 - i * 4.8, "close": 25815.0 - i * 4.5} for i in range(20)]
            st_gap_sell = compute_short_term_technicals(dec2_tail + dec3_selloff, spot=25725.0, vwap=25890.0, prev_close=25670.0, is_open=True, session_date="2026-12-03", tick_open=25820.0)
            assert st_gap_sell["market_structure"] != "HH_HL_UPTREND", f"Gap-up selloff falsely reported HH_HL_UPTREND: {st_gap_sell}"

            # Historical/Expired trades in /api/trades must NEVER show active next-expiry LTP or bogus If-Held PnL
            from api import _pair_round_trip_trades, get_trades
            sample_rows = [
                {"id": 1, "timestamp": "2026-11-30T09:17:39+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "BUY", "qty": 65, "price": 135.0, "confidence": 85},
                {"id": 2, "timestamp": "2026-11-30T09:37:24+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "SELL", "qty": 65, "price": 154.67, "pnl": 1278.55, "confidence": 85},
                {"id": 3, "timestamp": "2026-12-03T09:20:00+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "BUY", "qty": 65, "price": 100.0, "confidence": 85, "expiry_date": "2026-12-02"},
                {"id": 4, "timestamp": "2026-12-03T09:25:00+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "SELL", "qty": 65, "price": 110.0, "pnl": 650.0, "confidence": 85, "expiry_date": "2026-12-02"},
                {"id": 5, "timestamp": "2026-12-03T09:30:40+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "BUY", "qty": 65, "price": 100.0, "confidence": 85, "expiry_date": "2026-12-09"},
                {"id": 6, "timestamp": "2026-12-03T09:39:41+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25800CE", "action": "SELL", "qty": 65, "price": 90.0, "pnl": -650.0, "confidence": 85, "expiry_date": "2026-12-09"},
            ]
            paired_rt = _pair_round_trip_trades(
                sample_rows,
                {"OPT:NIFTY:25800CE": 120.0},
                today_ist="2026-12-03",
                active_expiries={"NIFTY": "2026-12-09"},
            )
            rt_today, rt_expired, rt_prior = paired_rt[0], paired_rt[1], paired_rt[2]
            assert rt_prior["quote_status"] == "PRIOR_SESSION" and rt_prior["current_ltp"] is None and rt_prior["if_held_pnl"] is None, f"Prior trade leaked LTP: {rt_prior}"
            assert rt_expired["quote_status"] == "EXPIRED" and rt_expired["current_ltp"] is None and rt_expired["if_held_pnl"] is None, f"Expired trade leaked LTP: {rt_expired}"
            assert rt_today["quote_status"] == "LIVE" and rt_today["current_ltp"] == 120.0 and rt_today["if_held_pnl"] == 1300.0, f"Today active trade missing live LTP: {rt_today}"
            # Also verify '08-Dec-2026' (DD-Mon-YYYY) is NOT misclassified as EXPIRED against ISO today_ist
            dd_mon_rows = [
                {"id": 11, "timestamp": "2026-12-03T11:46:55+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25500PE", "action": "BUY", "qty": 65, "price": 158.28, "confidence": 86, "expiry_date": "08-Dec-2026"},
                {"id": 12, "timestamp": "2026-12-03T12:03:15+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25500PE", "action": "SELL", "qty": 65, "price": 131.97, "pnl": -1710.15, "confidence": 100, "expiry_date": "08-Dec-2026"},
                {"id": 13, "timestamp": "2026-12-03T09:20:00+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25500PE", "action": "BUY", "qty": 65, "price": 100.0, "confidence": 85, "expiry_date": "02-Dec-2026"},
                {"id": 14, "timestamp": "2026-12-03T09:25:00+05:30", "mode": "PAPER", "symbol": "OPT:NIFTY:25500PE", "action": "SELL", "qty": 65, "price": 110.0, "pnl": 650.0, "confidence": 85, "expiry_date": "02-Dec-2026"},
            ]
            paired_dd = _pair_round_trip_trades(
                dd_mon_rows,
                {"OPT:NIFTY:25500PE": 140.0},
                today_ist="2026-12-03",
                active_expiries={"NIFTY": "08-Dec-2026"},
            )
            assert paired_dd[1]["quote_status"] == "LIVE" and paired_dd[1]["current_ltp"] == 140.0, f"08-Dec-2026 falsely marked expired: {paired_dd[1]}"
            assert paired_dd[0]["quote_status"] == "EXPIRED" and paired_dd[0]["current_ltp"] is None, f"02-Dec-2026 not expired: {paired_dd[0]}"

            # Also invoke full FastAPI get_trades() handler end-to-end (verifies timezone & SQLite query cleanly)
            api_trades_resp = await get_trades()
            assert "error" not in api_trades_resp and isinstance(api_trades_resp.get("round_trips"), list), f"get_trades failed: {api_trades_resp}"

            # Deep ITM Enforcement (ALL days + OTM_STRIKE_BLOCKED), Stage-1 BE Lock, Stage-2 Step TSL, Thesis Invalidation & Seller Shield
            quant_rm = RiskManager(mode="PAPER")
            quant_rm.is_halted = False
            quant_rm.last_trade_closed_time = 0.0
            await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2099-12-08"})
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25548.0})
            await redis_db.set_json("LTP:OPT:NIFTY:25500PE", {"ltp": 90.0, "bid": 89.6, "ask": 90.2})
            await redis_db.set_json("LTP:OPT:NIFTY:25600PE", {"ltp": 179.0, "bid": 178.5, "ask": 180.0})
            await redis_db.set_json("LTP:OPT:NIFTY:25650PE", {"ltp": 219.0, "bid": 218.5, "ask": 220.0})
            itm_dec = {"action": "ENTER_PUT", "symbol": "OPT:NIFTY:25500PE"}
            sym_itm, exp_flag_it, otm_blk = await quant_rm._enforce_itm_strike_selection("OPT:NIFTY:25500PE", "ENTER_PUT", itm_dec, avail_capital=100000.0, base_lot=65)
            assert exp_flag_it is False and otm_blk is False and sym_itm == "OPT:NIFTY:25650PE", f"Expected non-0DTE 2-ITM 25650PE, got {sym_itm}"
            sym_cap_fb, _, otm_blk2 = await quant_rm._enforce_itm_strike_selection("OPT:NIFTY:25500PE", "ENTER_PUT", dict(itm_dec), avail_capital=12500.0, base_lot=65)
            assert otm_blk2 is False and sym_cap_fb == "OPT:NIFTY:25600PE", f"Expected 1-ITM capital fallback 25600PE, got {sym_cap_fb}"

            db_mod.set_setting("PAPER_FUNDS", "7000.0")
            await redis_db.set_json("PAPER_POSITIONS", {})
            await quant_rm.paper_trader.hydrate_from_redis()
            otm_deny = {
                "action": "ENTER_PUT",
                "symbol": "OPT:NIFTY:25500PE",
                "lots": 1,
                "confidence": 91,
                "direction_confidence": 91,
                "setup_confidence": 91,
                "entry_confidence": 91,
                "_session_ctx": wed_morning,
                "_data_age_seconds": 1.0,
                "_dte": 4.2,
                "_short_term": {"momentum_5m_pts": -22.0, "momentum_15m_pts": -30.0, "adx14_5m": 24.0},
                "_orderflow": {"delta_nifty_cvd_1m": -4000},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "oi_flow_bias": "PUT_WRITING_UNWIND"},
                "factor_audit": scorecard,
            }
            await quant_rm.process_decision(otm_deny)
            assert otm_deny["risk_controls"]["execution_authorized"] is False
            assert "OTM_STRIKE_BLOCKED" in otm_deny["risk_controls"]["block_reasons"], f"Expected OTM_STRIKE_BLOCKED: {otm_deny}"
            assert not (await redis_db.get_json("PAPER_POSITIONS") or {}), "Blocked OTM trade must not open a position"
            db_mod.set_setting("PAPER_FUNDS", "100000.0")

            # Symmetric SL + +1.1R Breakeven Lock Gate (no premature choke at +0.6R, locks once >= +1.1R) + Stage-2 Step TSL + Thesis Invalidation + AI HOLD tightening
            sl_tight_158 = RiskManager.compute_dynamic_sl_distance(158.28, delta=0.65, atr_5m_pts=20.0, tight_mode=False)
            assert 8.0 <= sl_tight_158 <= 23.75, f"Expected symmetric <=15% SL distance, got {sl_tight_158}"
            await redis_db.set_json("FULL_MARKET_STATE", {})
            await redis_db.set_json("PAPER_POSITIONS", {
                "OPT:NIFTY:25500PE": {"net_qty": 65, "avg_price": 158.28, "initial_sl_dist": sl_tight_158, "highest_price": 172.00, "entry_time": time.time() - 120.0}
            })
            await redis_db.set_json("LTP:OPT:NIFTY:25500PE", {"ltp": 161.00, "bid": 160.80, "ask": 161.20, "timestamp": time.time()})
            await quant_rm.paper_trader.hydrate_from_redis()
            no_premature_be = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert no_premature_be is None, f"Premature BE lock must NOT choke +0.6R open trades: {no_premature_be}"
            quant_rm.paper_trader.open_positions["OPT:NIFTY:25500PE"]["highest_price"] = 179.00
            await redis_db.set_json("PAPER_POSITIONS", quant_rm.paper_trader.open_positions)
            be_cmd = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert be_cmd and "Breakeven Cost-Lock" in be_cmd.get("reason", ""), f"Expected +1.1R Breakeven Lock exit, got {be_cmd}"

            quant_rm.paper_trader.open_positions["OPT:NIFTY:25500PE"]["highest_price"] = 185.00
            await redis_db.set_json("PAPER_POSITIONS", quant_rm.paper_trader.open_positions)
            step2_cmd = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert step2_cmd and "Dynamic Profit-Lock SL Hit" in step2_cmd.get("reason", ""), f"Expected Stage-2 Profit-Lock SL exit, got {step2_cmd}"

            await redis_db.set_json("PAPER_POSITIONS", {
                "OPT:NIFTY:25600PE": {"net_qty": 65, "avg_price": 150.0, "highest_price": 190.0, "entry_time": time.time() - 120.0}
            })
            await redis_db.set_json("LTP:OPT:NIFTY:25600PE", {"ltp": 168.50, "bid": 168.30, "ask": 168.70, "timestamp": time.time()})
            await quant_rm.paper_trader.hydrate_from_redis()
            tsl_cmd = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert tsl_cmd and "Trailing SL Hit" in tsl_cmd.get("reason", "") and float(quant_rm.paper_trader.open_positions["OPT:NIFTY:25600PE"]["trailing_sl"]) >= 169.2, f"Expected Stage-2 48% TSL lock >=169.2, got {tsl_cmd}"

            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25560.0, "short_term": {"ema9_5m": 25552.0, "momentum_5m_pts": 22.0, "momentum_15m_pts": 15.0, "atr_5m_pts": 20.0}}},
                "orderflow": {"delta_nifty_cvd_1m": 8500},
            })
            await redis_db.set_json("PAPER_POSITIONS", {
                "OPT:NIFTY:25650PE": {"net_qty": 65, "avg_price": 158.0, "highest_price": 161.0, "entry_time": time.time() - 120.0}
            })
            await redis_db.set_json("LTP:OPT:NIFTY:25650PE", {"ltp": 153.50, "bid": 153.20, "ask": 153.80, "timestamp": time.time()})
            await quant_rm.paper_trader.hydrate_from_redis()
            inv_cmd = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert inv_cmd and "Thesis Invalidation Exit" in inv_cmd.get("reason", ""), f"Expected Thesis Invalidation Exit, got {inv_cmd}"

            tight_ok = await quant_rm._apply_target_updates_unlocked(symbol="OPT:NIFTY:25650PE", stop_loss=152.8, ai_tighten_only=True)
            assert tight_ok.get("position", {}).get("custom_stop_loss") == 152.8, f"Expected AI SL tighten to 152.8: {tight_ok}"

            # Spot-Equivalent VWAP parity inside Thesis Invalidation Guard:
            # With Futures VWAP=25874 vs SpotEq VWAP=25735 and Spot=25748 (+13 ABOVE SpotEq VWAP) + mom15=-5,
            # a transient -4.4% option dip MUST NOT falsely trigger call_vwap_flip against raw Futures VWAP.
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25748.0, "vwap": 25874.0, "spot_eq_vwap": 25735.0, "short_term": {"ema9_5m": 25752.0, "momentum_5m_pts": -19.0, "momentum_15m_pts": -5.0, "atr_5m_pts": 20.0}}},
                "orderflow": {"delta_nifty_cvd_1m": -4000},
            })
            await redis_db.set_json("PAPER_POSITIONS", {
                "OPT:NIFTY:25650CE": {"net_qty": 65, "avg_price": 158.0, "highest_price": 161.0, "entry_time": time.time() - 120.0}
            })
            await redis_db.set_json("LTP:OPT:NIFTY:25650CE", {"ltp": 151.00, "bid": 150.80, "ask": 151.20, "timestamp": time.time()})
            await quant_rm.paper_trader.hydrate_from_redis()
            no_false_inv = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert no_false_inv is None, f"False Thesis Invalidation against raw Futures VWAP: {no_false_inv}"

            # Now break genuinely below SpotEq VWAP (25729 < 25735 - 4) -> must fire Thesis Invalidation Exit
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25729.0, "vwap": 25874.0, "spot_eq_vwap": 25735.0, "short_term": {"ema9_5m": 25752.0, "momentum_5m_pts": -19.0, "momentum_15m_pts": -5.0, "atr_5m_pts": 20.0}}},
                "orderflow": {"delta_nifty_cvd_1m": -4000},
            })
            true_inv = await quant_rm._evaluate_position_risk_rules(quant_rm.paper_trader.open_positions, wed_morning)
            assert true_inv and "Thesis Invalidation Exit" in true_inv.get("reason", ""), f"Expected SpotEq VWAP Thesis Invalidation Exit, got {true_inv}"

            # Seller-Dominance Shield (compute_institutional_quant_intel + _check_anti_late_chase) & LLM EXIT/HOLD contract
            trap_state = {
                "indices": {
                    "NIFTY50": {
                        "ltp": 25525.0,
                        "day_change_pct": -0.6,
                        "short_term": {
                            "drop_from_day_high_pts": 260.0,
                            "bounce_from_day_low_pts": 20.0,
                            "short_term_regime": "BEARISH_TREND_GRIND",
                            "momentum_5m_pts": -10.0,
                        },
                    },
                    "BANKNIFTY": {"day_change_pct": -0.5},
                    "INDIAVIX": {"pct_change": -1.2},
                },
                "options_data": {
                    "NIFTY_GEX": 50e9,
                    "NIFTY_MAXPAIN": 25550,
                    "chain": {"NIFTY": {
                        "25500PE": {"strike": 25500, "option_type": "PE", "ltp": 95.0, "delta_oi": 5500000, "iv": 15.0},
                        "25500CE": {"strike": 25500, "option_type": "CE", "ltp": 135.0, "delta_oi": 400000, "iv": 15.0},
                    }},
                },
                "heavyweights": {},
                "orderflow": {"delta_nifty_cvd_1m": -500},
            }
            qi_trap = compute_institutional_quant_intel(trap_state)
            assert qi_trap["seller_trap_risk"] == "HIGH_PUT_WRITER_FLOOR", f"Expected HIGH_PUT_WRITER_FLOOR: {qi_trap}"
            veto_pin = await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25600PE", {
                "confidence": 90,
                "_short_term": {"adx14_5m": 24.0, "momentum_5m_pts": -18.0, "momentum_15m_pts": -22.0},
                "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "STRADDLE_WRITING_PIN", "seller_trap_risk": "HIGH_STRADDLE_PIN"},
            }, is_scalp_setup=False)
            assert veto_pin == "SELLER_WALL_TRAP:STRADDLE_PIN", f"Expected STRADDLE_PIN veto, got {veto_pin}"
            veto_writer = await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25600PE", {
                "confidence": 90,
                "_short_term": {"adx14_5m": 24.0, "momentum_5m_pts": -18.0, "momentum_15m_pts": -22.0},
                "_quant_intel": qi_trap,
            }, is_scalp_setup=False)
            assert veto_writer == "SELLER_WALL_TRAP:WRITER_DEFENSE", f"Expected WRITER_DEFENSE veto, got {veto_writer}"
            veto_adx = await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25600PE", {
                "confidence": 90,
                "_short_term": {"adx14_5m": 19.0, "momentum_5m_pts": -18.0, "momentum_15m_pts": -22.0},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }, is_scalp_setup=False)
            assert veto_adx == "LOW_TREND_ADX:CHOP_GUARD", f"Expected LOW_TREND_ADX (<20) veto, got {veto_adx}"
            veto_orb = await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25600PE", {
                "confidence": 90,
                "_short_term": {"adx14_5m": 24.0, "orb_state": "INSIDE_ORB", "momentum_5m_pts": -12.0, "momentum_15m_pts": -22.0},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }, is_scalp_setup=False)
            assert veto_orb == "ORB_INSIDE_CHOP_GUARD:WAIT_RANGE_BREAK", f"Expected INSIDE_ORB veto, got {veto_orb}"
            veto_spike = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", {
                "confidence": 92,
                "_short_term": {"adx14_5m": 24.0, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 62.0, "momentum_15m_pts": 70.0},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }, is_scalp_setup=False)
            assert veto_spike == "SNIPER_SPIKE_CHASE:WAIT_PULLBACK", f"Expected spike chase veto, got {veto_spike}"
            veto_cvd = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", {
                "confidence": 92,
                "_short_term": {"adx14_5m": 24.0, "momentum_5m_pts": 18.0, "momentum_15m_pts": 22.0},
                "_orderflow": {"delta_nifty_cvd_1m": -500},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }, is_scalp_setup=False)
            assert veto_cvd == "SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE", f"Expected CVD veto, got {veto_cvd}"
            veto_mom = await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25600PE", {
                "confidence": 92,
                "_short_term": {"adx14_5m": 24.0, "momentum_5m_pts": -6.0, "momentum_15m_pts": -8.0},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }, is_scalp_setup=False)
            assert veto_mom == "SNIPER_WEAK_MOMENTUM:PUT_UNCONFIRMED", f"Expected weak momentum veto, got {veto_mom}"

            llm_chk = LLMClient()
            low_align_dec = {
                "action": "ENTER_PUT",
                "direction": "BEARISH",
                "symbol": "OPT:NIFTY:25600PE",
                "confidence": 92,
                "entry_confidence": 92,
                "lots": 1,
            }
            low_align_audit = {
                "summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 62.5, "dominant_bias": "BEARISH", "critical_failures": 0},
                "factors": [{"id": i, "status": "AVAILABLE", "evidence": "BEARISH" if i <= 5 else ("BULLISH" if i <= 8 else "NEUTRAL"), "critical": True} for i in range(1, 33)],
            }
            free_c1 = llm_chk._enforce_contract1(dict(low_align_dec), session_ctx=wed_morning, server_factor_audit=low_align_audit, has_open_position=False)
            assert free_c1["action"] == "ENTER_PUT" and free_c1["risk_controls"]["execution_authorized"] is True, f"32-factor votes must not veto a 90%+ AI entry: {free_c1}"
            settings.AI_FACTOR_VETO = True
            low_align_c1 = llm_chk._enforce_contract1(dict(low_align_dec), session_ctx=wed_morning, server_factor_audit=low_align_audit, has_open_position=False)
            settings.AI_FACTOR_VETO = False
            assert low_align_c1["action"] == "OBSERVE" and any("SNIPER_LOW_FACTOR_ALIGNMENT" in b for b in low_align_c1["risk_controls"]["block_reasons"]), f"AI_FACTOR_VETO must restore the <74% alignment block: {low_align_c1}"
            prev_ai_exit_c1 = settings.AI_EXIT_ENABLED
            settings.AI_EXIT_ENABLED = True
            try:
                exit_c1 = llm_chk._enforce_contract1(
                    {"action": "EXIT", "symbol": "OPT:NIFTY:25600PE", "confidence": 90, "cooldown_seconds": 180, "reason": "Thesis reversed"},
                    session_ctx=wed_morning,
                    has_open_position=True,
                )
                assert exit_c1["action"] == "EXIT" and exit_c1["risk_controls"]["execution_authorized"] is True, f"EXIT contract broken: {exit_c1}"
                hold_c1 = llm_chk._enforce_contract1(
                    {"action": "HOLD", "symbol": "OPT:NIFTY:25600PE", "stop_loss": 162.5, "take_profit": 205.0, "confidence": 85},
                    session_ctx=wed_morning,
                    has_open_position=True,
                )
                assert hold_c1["action"] == "HOLD" and hold_c1["stop_loss"] == 162.5 and hold_c1["take_profit"] == 205.0, f"HOLD SL/TP stripped: {hold_c1}"
                weak_hold = llm_chk._enforce_contract1(
                    {"action": "HOLD", "symbol": "OPT:NIFTY:25600PE", "confidence": 65, "reason": "Momentum fading"},
                    session_ctx=wed_morning,
                    has_open_position=True,
                )
                assert weak_hold["action"] == "EXIT" and weak_hold["risk_controls"]["execution_authorized"] is True and "AI CONFIDENCE EXIT" in weak_hold["reason"], (
                    f"A HOLD below AI_HOLD_MIN_CONFIDENCE must close the trade: {weak_hold}"
                )
                bare_hold = llm_chk._enforce_contract1({"action": "HOLD", "symbol": "OPT:NIFTY:25600PE"}, session_ctx=wed_morning, has_open_position=True)
                assert bare_hold["action"] == "HOLD", f"A HOLD without a confidence must not close the trade: {bare_hold}"
            finally:
                settings.AI_EXIT_ENABLED = prev_ai_exit_c1

            # 6b) 2026-12-07 14:55 -> 15:06 IST Afternoon Compression-Breakout Regression Replay
            mon_afternoon = {
                "is_market_open": True,
                "market_session": "AFTERNOON_SESSION",
                "new_entries_allowed": True,
                "market_time": "14:59:09",
                "session_note": "Afternoon breakout test",
            }
            mon_closing = {
                "is_market_open": True,
                "market_session": "CLOSING_WINDOW",
                "new_entries_allowed": False,
                "market_time": "15:06:27",
                "session_note": "Closing embargo test",
            }
            audit_100_bull = {
                "summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 100.0, "dominant_bias": "BULLISH", "critical_failures": 0},
                "factors": [{"id": i, "status": "AVAILABLE", "evidence": "BULLISH", "critical": True} for i in range(1, 33)],
            }
            # 14:55 chop inside ORB must still be vetoed
            veto_1455 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25700CE", {
                "confidence": 90,
                "_short_term": {
                    "adx14_5m": 13.9,
                    "orb_state": "INSIDE_ORB",
                    "ema_cross_5m": "FLAT",
                    "market_structure": "COMPRESSION",
                    "momentum_5m_pts": 0.25,
                    "momentum_15m_pts": 15.0,
                    "late_call_chase": False,
                },
                "_orderflow": {"delta_nifty_cvd_1m": -715},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "seller_trap_risk": "LOW"},
            }, is_scalp_setup=False)
            assert veto_1455 is not None, f"14:55 INSIDE_ORB chop should stay blocked, got {veto_1455}"

            # 14:59:09 DEC_145909 ORB/PDH breakout with lagging ADX=16.8 + -6.73M CE short-covering must pass BOTH Contract 1 and RiskManager
            st_1459 = {
                "adx14_5m": 16.8,
                "orb_state": "ABOVE_ORB_HIGH",
                "ema_cross_5m": "BULLISH",
                "market_structure": "HH_HL_UPTREND",
                "short_term_regime": "BULLISH_IMPULSE",
                "momentum_5m_pts": 35.2,
                "momentum_15m_pts": 66.5,
                "rsi14_5m": 68.4,
                "late_call_chase": False,
            }
            qi_1459 = compute_institutional_quant_intel({
                "indices": {"NIFTY50": {"ltp": 25809.2, "day_change_pct": 0.43, "short_term": st_1459}, "BANKNIFTY": {"day_change_pct": -0.25}, "INDIAVIX": {"pct_change": -0.3}},
                "options_data": {"NIFTY_GEX": -268e9, "NIFTY_MAXPAIN": 25750.0, "NIFTY_CE_OI_SHIFT_15M": -6_730_000, "NIFTY_PE_OI_SHIFT_15M": 400_000, "chain": {"NIFTY": {"25800CE": {"ltp": 118.0, "delta_oi": 8_460_000}, "25800PE": {"ltp": 95.0, "delta_oi": 14_200_000}}}},
                "heavyweights": {},
                "orderflow": {"delta_nifty_cvd_1m": 85020},
            })
            assert qi_1459["breakout_momentum_override"] == "CALL_BREAKOUT_ADX_WAIVED" and qi_1459["oi_unwind_signal"] == "CALL_WRITERS_UNWINDING"
            c1_1459 = llm_chk._enforce_contract1(
                {"action": "ENTER_CALL", "direction": "BULLISH", "symbol": "OPT:NIFTY:25700CE", "confidence": 92, "entry_confidence": 92, "lots": 1},
                session_ctx=mon_afternoon,
                server_factor_audit=audit_100_bull,
                has_open_position=False,
            )
            assert c1_1459["action"] == "ENTER_CALL" and c1_1459["risk_controls"]["execution_authorized"] is True, f"Contract 1 blocked 14:59 breakout: {c1_1459}"
            rm_1459 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25700CE", {
                "confidence": 92,
                "_short_term": st_1459,
                "_orderflow": {"delta_nifty_cvd_1m": 85020},
                "_quant_intel": qi_1459,
                "_vix_chg_pct": -0.3,
                "_vix_ltp": 15.05,
                "factor_audit": audit_100_bull,
            }, is_scalp_setup=False)
            assert rm_1459 is None, f"14:59 breakout unexpectedly vetoed by RiskManager: {rm_1459}"

            # 15:01:11 DEC_150111 follow-through (ADX=16.9, rsi=70.5, mom5=43.0, mom15=66.7, dcvd=+25740) must pass RiskManager
            rm_1501 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25700CE", {
                "confidence": 92,
                "_short_term": {**st_1459, "adx14_5m": 16.9, "momentum_5m_pts": 43.0, "momentum_15m_pts": 66.7, "rsi14_5m": 70.5},
                "_orderflow": {"delta_nifty_cvd_1m": 25740},
                "_quant_intel": qi_1459,
                "_vix_chg_pct": -0.2,
                "_vix_ltp": 15.01,
                "factor_audit": audit_100_bull,
            }, is_scalp_setup=False)
            assert rm_1501 is None, f"15:01 breakout unexpectedly vetoed by RiskManager: {rm_1501}"

            # 15:04:35 stalled 5m tape (mom5=1.6) and 15:06:27 CLOSING_WINDOW must still be blocked
            veto_1504 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25700CE", {
                "confidence": 92,
                "_short_term": {**st_1459, "adx14_5m": 19.4, "momentum_5m_pts": 1.6, "momentum_15m_pts": 60.5},
                "_orderflow": {"delta_nifty_cvd_1m": 5000},
                "_quant_intel": qi_1459,
                "factor_audit": audit_100_bull,
            }, is_scalp_setup=False)
            assert veto_1504 == "SNIPER_WEAK_MOMENTUM:CALL_UNCONFIRMED", f"Expected 15:04 weak momentum block, got {veto_1504}"
            c1_1506 = llm_chk._enforce_contract1(
                {"action": "ENTER_CALL", "direction": "BULLISH", "symbol": "OPT:NIFTY:25700CE", "confidence": 95, "entry_confidence": 95, "lots": 1},
                session_ctx=mon_closing,
                server_factor_audit=audit_100_bull,
                has_open_position=False,
            )
            assert c1_1506["action"] == "OBSERVE" and c1_1506["risk_controls"]["execution_authorized"] is False, f"15:06 closing window leak: {c1_1506}"

            # 7) Full PAPER <-> LIVE Mode Toggle Isolation (daily counters, halts, multi_day engine_experience, zero-rupee margin & /api/trades)
            iso_db = os.path.join(tmp_dir, "iso_records.db")
            db_mod.DB_PATH = iso_db
            rm_mod.DB_PATH = iso_db
            em_mod.DB_PATH = iso_db
            md_mod.DB_PATH = iso_db
            db_mod.init_db()
            today_iso = rm_mod.datetime.datetime.now(rm_mod.IST).date().isoformat()
            db_mod.log_trade("OPT:NIFTY:25800CE", "BUY", 65, 180.0, 92, "Paper entry", pnl=0.0, mode="PAPER", fund_balance=48000.0)
            db_mod.log_trade("OPT:NIFTY:25800CE", "SELL", 65, 140.0, 100, "Paper loss", pnl=-2600.0, mode="PAPER", fund_balance=47400.0)
            iso_rm = RiskManager(mode="PAPER")
            iso_rm._restore_daily_counters_from_sqlite(today_iso)
            assert iso_rm.daily_trades_count == 1 and iso_rm.daily_pnl == -2600.0, f"Expected PAPER counters restored: {iso_rm.daily_trades_count}, {iso_rm.daily_pnl}"
            iso_rm.is_halted = True

            # Wire mock Groww router returning 0.0 margin & 0 positions before toggling LIVE
            class _ZeroMarginGroww:
                session_token = "live-tok"
                async def login(self):
                    return True
                async def get_positions(self, segment="FNO"):
                    return {}
                async def get_margins(self):
                    return {"option_buy_balance_available": 0.0}
                async def shutdown(self):
                    return None

            iso_rm.groww_router = _ZeroMarginGroww()
            await iso_rm.on_mode_changed("LIVE")
            assert iso_rm.mode == "LIVE"
            assert iso_rm.daily_trades_count == 0, f"PAPER trades leaked into LIVE: {iso_rm.daily_trades_count}"
            assert iso_rm.daily_pnl == 0.0, f"PAPER pnl leaked into LIVE: {iso_rm.daily_pnl}"
            assert iso_rm.consecutive_losses == 0 and iso_rm.is_halted is False, "PAPER halt/loss leaked into LIVE!"
            exec_live = await redis_db.get_json("EXECUTION:STATE:LATEST") or {}
            assert exec_live.get("mode") == "LIVE" and exec_live.get("capital_available") == 0.0, f"Expected LIVE ₹0.0 margin in Redis, got {exec_live}"

            # MultiDayMemoryEngine must report 0 LIVE trades in LIVE mode vs audited PAPER stats in PAPER mode
            md_eng = md_mod.MultiDayMemoryEngine()
            live_exp = md_eng._get_recent_engine_experience(mode="LIVE")
            paper_exp = md_eng._get_recent_engine_experience(mode="PAPER")
            assert live_exp.get("mode") == "LIVE" and live_exp.get("recent_trades_count") == 0, f"PAPER polluted LIVE engine_experience: {live_exp}"
            assert paper_exp.get("mode") == "PAPER" and paper_exp.get("recent_trades_count") == 1, f"Missing PAPER engine_experience: {paper_exp}"

            # Toggle back to PAPER restores PAPER daily counters
            await iso_rm.on_mode_changed("PAPER")
            assert iso_rm.mode == "PAPER" and iso_rm.daily_trades_count == 1 and iso_rm.daily_pnl == -2600.0

            # API /api/trades filtering strictly by mode
            live_trades_api = await get_trades(mode="LIVE")
            paper_trades_api = await get_trades(mode="PAPER")
            assert live_trades_api.get("mode") == "LIVE" and live_trades_api.get("trades") == [], f"Expected 0 LIVE trades, got {live_trades_api}"
            assert paper_trades_api.get("mode") == "PAPER" and len(paper_trades_api.get("trades") or []) == 2, f"Expected 2 PAPER trades, got {paper_trades_api}"

            # 8) 24/7 Closed-Market 1-Hour LLM Cadence, 08:30-15:45 Active Schedule & Off-Hours Poller Wakeup
            from strategy_engine.brain import StrategyBrain
            from strategy_engine.state_builder import IST as _SB_IST, get_active_market_window_status

            brain_chk = StrategyBrain(mode="PAPER")
            assert brain_chk.closed_llm_interval_seconds == 3600.0 and brain_chk.last_llm_call == 0.0
            thu_1600 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 3, 16, 0))
            thu_1605 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 3, 16, 5))
            thu_1701 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 3, 17, 1))
            fri_0700 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 7, 0))
            fri_0805 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 8, 5))
            fri_0829 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 8, 29, 59))
            fri_0830 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 8, 30, 0))
            fri_0900 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 9, 0))
            fri_1540 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 15, 40, 0))
            fri_1600 = _SB_IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 16, 0, 0))
            post_ctx = {"market_session": "POST_CLOSE", "is_weekend": False, "is_holiday": False}
            pre_ctx = {"market_session": "PRE_MARKET", "is_weekend": False, "is_holiday": False}
            preopen_ctx = {"market_session": "PRE_OPEN", "is_weekend": False, "is_holiday": False}

            assert StrategyBrain.should_trigger_closed_llm(thu_1600, post_ctx, 0.0, None) is True
            assert StrategyBrain.should_trigger_closed_llm(thu_1605, post_ctx, thu_1600.timestamp(), {"market_session": "POST_CLOSE"}) is False
            assert StrategyBrain.should_trigger_closed_llm(thu_1701, post_ctx, thu_1600.timestamp(), {"market_session": "POST_CLOSE"}) is True
            # Weekday 08:05 must hold off until scheduled 08:30 PRE_MARKET_830 briefing
            assert StrategyBrain.should_trigger_closed_llm(fri_0805, pre_ctx, fri_0700.timestamp(), {"market_session": "PRE_MARKET"}) is False
            # 09:00 PRE_OPEN transition fires once, then suppresses duplicates inside PRE_OPEN
            assert StrategyBrain.should_trigger_closed_llm(fri_0900, preopen_ctx, fri_0700.timestamp(), {"market_session": "PRE_MARKET"}) is True
            assert StrategyBrain.should_trigger_closed_llm(fri_0900, preopen_ctx, fri_0900.timestamp() - 60, {"market_session": "PRE_OPEN"}) is False

            # Active 08:30-15:45 window & weekend wakeup math
            w_pre, s_pre = get_active_market_window_status(fri_0829)
            assert w_pre is False and abs(s_pre - 1.0) < 0.01, f"Expected 1s until 08:30 AM, got {(w_pre, s_pre)}"
            assert get_active_market_window_status(fri_0830) == (True, 0.0)
            assert get_active_market_window_status(fri_1540) == (True, 0.0)
            w_fri, s_fri = get_active_market_window_status(fri_1600)
            # Fri 16:00 -> Mon 08:30 is 64.5 hours = 232200 seconds
            assert w_fri is False and abs(s_fri - 232200.0) < 1.0, f"Expected Mon 08:30 wakeup (232200s), got {(w_fri, s_fri)}"

            # 9) Production Lightsail / Netlify API Auth Guard & Healthz Check
            hp = await api_mod.health_ping()
            assert hp.get("status") == "ok" and "mode" in hp, f"Unexpected /healthz response: {hp}"
            orig_tok = getattr(settings, "API_AUTH_TOKEN", "")
            try:
                settings.API_AUTH_TOKEN = "prod-secret-token"
                await api_mod._require_api_auth(x_api_key="prod-secret-token")
                rejected_401 = False
                try:
                    await api_mod._require_api_auth(x_api_key="wrong-token")
                except api_mod.HTTPException as he:
                    rejected_401 = he.status_code == 401
                assert rejected_401 is True, "Expected 401 when X-API-Key mismatches API_AUTH_TOKEN"
            finally:
                settings.API_AUTH_TOKEN = orig_tok

            # 10) Headless & Dashboard-Independent Engine Resilience (LIVE auth-pending survival + Next-day rollover auto-unhalt)
            orig_gk, orig_gs, orig_gt = settings.GROWW_API_KEY, settings.GROWW_API_SECRET, settings.GROWW_ACCESS_TOKEN
            orig_reload = settings.reload_groww_env
            try:
                settings.GROWW_API_KEY = ""
                settings.GROWW_API_SECRET = ""
                settings.GROWW_ACCESS_TOKEN = ""
                settings.reload_groww_env = lambda: None
                headless_rm = RiskManager(mode="LIVE")
                assert await headless_rm.initialize() is True, "Headless LIVE init must survive pending Groww credentials"
                assert headless_rm.is_halted is False and headless_rm._live_auth_ready is False
                unauth_dec = {
                    "action": "ENTER_CALL",
                    "symbol": "OPT:NIFTY:25800CE",
                    "confidence": 96,
                    "_session_ctx": {"market_session": "MID_SESSION", "is_market_open": True, "new_entries_allowed": True},
                    "_data_age_seconds": 1.0,
                }
                assert await headless_rm.process_decision(unauth_dec) is True
                assert unauth_dec.get("risk_controls", {}).get("execution_authorized") is False
                assert "GROWW_AUTH_REQUIRED" in (unauth_dec.get("risk_controls", {}).get("block_reasons") or []), f"Expected GROWW_AUTH_REQUIRED, got {unauth_dec}"

                # Prior-day daily-loss/loss-streak halt auto-clears next day; explicit Kill Switch remains sticky
                prev_day = rm_mod.datetime.datetime.now(rm_mod.IST).date() - rm_mod.datetime.timedelta(days=1)
                headless_rm.current_trade_date = prev_day
                headless_rm.is_halted = True
                headless_rm.consecutive_losses = 3
                headless_rm._manual_kill_switch_halt = False
                assert headless_rm._rollover_trade_date_if_needed() is True
                assert headless_rm.is_halted is False and headless_rm.consecutive_losses == 0

                headless_rm.current_trade_date = prev_day
                headless_rm.is_halted = True
                headless_rm._manual_kill_switch_halt = True
                assert headless_rm._rollover_trade_date_if_needed() is True
                assert headless_rm.is_halted is True, "Manual Kill Switch halt must stay sticky across rollover"

                # Dashboard PAPER <-> LIVE choice persisted in SQLite overrides .env default across restarts
                assert db_mod.resolve_trading_mode("PAPER") == "PAPER"
                db_mod.set_setting("TRADING_MODE", "LIVE")
                assert db_mod.resolve_trading_mode("PAPER") == "LIVE"

                # Cold-boot readiness helper waits cleanly until spot + macro + option expiry exist
                from core.health_monitor import wait_for_initial_feeds
                await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25648.5})
                await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2026-12-08"})
                await redis_db.set_json("MACRO_STATE", {"markets": {"GIFT_NIFTY": 25750.0}})
                assert await wait_for_initial_feeds(max_wait_seconds=0.2, min_wait_seconds=0.0) is True
                db_mod.set_setting("TRADING_MODE", "PAPER")
                assert db_mod.resolve_trading_mode("LIVE") == "PAPER"
            finally:
                settings.GROWW_API_KEY = orig_gk
                settings.GROWW_API_SECRET = orig_gs
                settings.GROWW_ACCESS_TOKEN = orig_gt
                settings.reload_groww_env = orig_reload

            # 2026-12-08 Real Short-Covering Squeeze Unblock, VIX-Decay Breakout, Parser & Fast-Brain Regression Suite
            from strategy_engine.brain import StrategyBrain
            # (a) 09:53 pin + negative CVD chop must remain blocked
            veto_0953 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25900CE", {
                "confidence": 91, "entry_confidence": 91,
                "_short_term": {"adx14_5m": 22.0, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 6.95, "momentum_15m_pts": 16.55, "rsi14_5m": 91.0, "vwap_zscore": 1.4, "ema_cross_5m": "BULLISH"},
                "_orderflow": {"delta_nifty_cvd_1m": -16295},
                "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "STRADDLE_WRITING_PIN", "seller_trap_risk": "HIGH_STRADDLE_PIN", "oi_unwind_signal": "NONE"},
                "_vix_chg_pct": -3.82, "_vix_ltp": 14.39,
            }, is_scalp_setup=False)
            assert veto_0953 == "SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE", f"Expected 09:53 neg-CVD veto, got {veto_0953}"

            # (b) 10:15:19 RANGE_CHOP + low CVD pin with -5.43% VIX decay must remain blocked
            veto_1015 = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25900CE", {
                "confidence": 91, "entry_confidence": 91,
                "_short_term": {"adx14_5m": 22.0, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 9.75, "momentum_15m_pts": 13.4, "rsi14_5m": 83.2, "vwap_zscore": 1.43, "ema_cross_5m": "BULLISH"},
                "_orderflow": {"delta_nifty_cvd_1m": 280},
                "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "STRADDLE_WRITING_PIN", "seller_trap_risk": "HIGH_STRADDLE_PIN", "oi_unwind_signal": "NONE"},
                "_vix_chg_pct": -5.43, "_vix_ltp": 14.15,
            }, is_scalp_setup=False)
            assert veto_1015 == "SNIPER_WEAK_MOMENTUM:CALL_UNCONFIRMED", f"Expected 10:15:19 weak-momentum veto, got {veto_1015}"

            # (c) Expiry-morning moderate VIX decay (-5.43%): blocked without verified writer unwind, APPROVED when CALL_WRITERS_UNWINDING fires; -8.5% severe crush always blocked
            squeeze_vix_dec = {
                "confidence": 92, "entry_confidence": 92,
                "factor_audit": {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 83.3, "dominant_bias": "BULLISH"}},
                "_short_term": {"adx14_5m": 21.5, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 24.5, "momentum_15m_pts": 18.0, "rsi14_5m": 72.0, "vwap_zscore": 1.9, "ema_cross_5m": "BULLISH"},
                "_orderflow": {"delta_nifty_cvd_1m": 12000},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "oi_flow_bias": "CALL_SHORT_COVERING", "seller_trap_risk": "LOW", "oi_unwind_signal": "NONE"},
                "_vix_chg_pct": -5.43, "_vix_ltp": 14.15,
            }
            veto_vix_no_unwind = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25950CE", squeeze_vix_dec, is_scalp_setup=False)
            assert veto_vix_no_unwind == "VIX_CRUSH_VEGA_HEADWIND:LOW_VELOCITY", f"Expected -5.43% VIX decay without writer unwind to block, got {veto_vix_no_unwind}"
            squeeze_vix_dec["_quant_intel"] = {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "oi_flow_bias": "CALL_SHORT_COVERING", "seller_trap_risk": "LOW", "oi_unwind_signal": "CALL_WRITERS_UNWINDING"}
            assert await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25950CE", squeeze_vix_dec, is_scalp_setup=False) is None, "Expected -5.43% expiry CALL_WRITERS_UNWINDING breakout APPROVED"
            squeeze_vix_dec["_vix_chg_pct"] = -8.5
            veto_vix_severe = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25950CE", squeeze_vix_dec, is_scalp_setup=False)
            assert veto_vix_severe == "VIX_CRUSH_VEGA_HEADWIND:SEVERE_IV_DEFLATION", f"Expected severe -8.5% crush block, got {veto_vix_severe}"

            # (d) 10:28:30 DEC_102830 real short-covering squeeze (RSI=92.2, vwap_z=2.94, drop_30m=11.25, CALL_WRITERS_UNWINDING, dcvd=+46545, mom5=47.0) -> APPROVED!
            dec_102830 = {
                "confidence": 93, "entry_confidence": 92,
                "factor_audit": {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 80.0, "dominant_bias": "BULLISH"}},
                "_short_term": {"adx14_5m": 30.8, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 47.0, "momentum_15m_pts": 132.45, "rsi14_5m": 92.2, "vwap_zscore": 2.94, "drop_from_30m_high_pts": 11.25, "ema_cross_5m": "BULLISH", "runway_to_vwap_pts": -151.0},
                "_orderflow": {"delta_nifty_cvd_1m": 46545},
                "_quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "CALL_SHORT_COVERING", "seller_trap_risk": "LOW", "oi_unwind_signal": "CALL_WRITERS_UNWINDING"},
                "_vix_chg_pct": -4.3, "_vix_ltp": 14.3,
            }
            assert await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:26100CE", dec_102830, is_scalp_setup=False) is None, "DEC_102830 verified short-covering squeeze must be APPROVED"

            # (e) 10:29:22 Climax spike (mom5=56.3 >= 55) must remain blocked
            dec_102830_climax = dict(dec_102830, _short_term={**dec_102830["_short_term"], "momentum_5m_pts": 56.3})
            veto_climax = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:26100CE", dec_102830_climax, is_scalp_setup=False)
            assert veto_climax == "SNIPER_SPIKE_CHASE:WAIT_PULLBACK", f"Expected >=55 climax spike block, got {veto_climax}"

            # (f) Exhaustion top without verified writer unwinding must remain blocked by RSI_HIGH
            dec_top_trap = dict(dec_102830, _quant_intel={"gamma_regime": "LONG_GAMMA_PIN", "oi_flow_bias": "BALANCED_FLOW", "seller_trap_risk": "LOW", "oi_unwind_signal": "NONE"})
            veto_top = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:26100CE", dec_top_trap, is_scalp_setup=False)
            assert veto_top == "SNIPER_OVEREXTENDED_EXHAUSTION:RSI_HIGH", f"Expected exhaustion top block, got {veto_top}"

            # (g) Symmetric PUT capitulation squeeze (BELOW_ORB_LOW + PUT_WRITERS_UNWINDING + RSI=19.0) -> APPROVED
            put_squeeze = {
                "confidence": 92, "entry_confidence": 91,
                "factor_audit": {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 82.0, "dominant_bias": "BEARISH"}},
                "_short_term": {"adx14_5m": 28.0, "orb_state": "BELOW_ORB_LOW", "momentum_5m_pts": -32.0, "momentum_15m_pts": -68.0, "rsi14_5m": 19.0, "vwap_zscore": -2.4, "bounce_from_30m_low_pts": 8.0, "ema_cross_5m": "BEARISH"},
                "_orderflow": {"delta_nifty_cvd_1m": -22000},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "oi_flow_bias": "PUT_UNWINDING_CAPITULATION", "seller_trap_risk": "LOW", "oi_unwind_signal": "PUT_WRITERS_UNWINDING"},
                "_vix_chg_pct": 2.5, "_vix_ltp": 16.2,
            }
            assert await quant_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25800PE", put_squeeze, is_scalp_setup=False) is None, "Symmetric PUT unwind squeeze must be APPROVED"

            # (h) LLMClient._parse_json resilient reasoning + fence + trailing commentary extraction
            parsed_free = llm_chk._parse_json("reasoning preamble {broken}</think>\n```json\n{\"action\":\"OBSERVE\",\"symbol\":\"\",\"confidence\":40,\"reason\":\"clean\"}\n```\nnotes {ignored}")
            assert parsed_free and parsed_free.get("action") == "OBSERVE" and parsed_free.get("reason") == "clean", f"Bad _parse_json recovery: {parsed_free}"

            # (i) StrategyBrain event-driven evaluation pacing (35s chop vs 12s breakout vs 10s open)
            hot_chop, int_chop = StrategyBrain.compute_live_eval_timing({"quant_intel": {"oi_unwind_signal": "NONE"}, "indices": {"NIFTY50": {"short_term": {"orb_state": "INSIDE_ORB", "momentum_5m_pts": 4.0}}}, "orderflow": {"delta_nifty_cvd_1m": 400}}, False)
            assert (not hot_chop) and int_chop == 45.0, f"Expected (False, 45.0), got {(hot_chop, int_chop)}"
            hot_brk, int_brk = StrategyBrain.compute_live_eval_timing({"quant_intel": {"oi_unwind_signal": "CALL_WRITERS_UNWINDING"}, "indices": {"NIFTY50": {"short_term": {"orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 22.0}}}, "orderflow": {"delta_nifty_cvd_1m": 9000}}, False)
            assert hot_brk and int_brk == 12.0, f"Expected (True, 12.0), got {(hot_brk, int_brk)}"
            hot_rev, int_rev = StrategyBrain.compute_live_eval_timing({"quant_signal": {"recommended_action": "ENTER_PUT", "reversal_detected": "BEARISH_TOP_REVERSAL"}}, False)
            assert hot_rev and int_rev == 12.0, f"Expected reversal wake-up (True, 12.0), got {(hot_rev, int_rev)}"
            _, int_open = StrategyBrain.compute_live_eval_timing({}, True)
            assert int_open == 10.0, f"Expected 10.0s when holding open position, got {int_open}"

            # (j) Super-Quant 4-Pillar Regression Suite:
            # 1. Black-76 Synthetic Forward Put-Call Parity Greeks (fixes 0-DTE NSE 1d-IV distortion)
            ge_b76 = GreeksEngine()
            syn_f = ge_b76.estimate_synthetic_forward(26042.05, {26000.0: {"CE": 69.30, "PE": 29.45}, 26050.0: {"CE": 41.20, "PE": 52.15}})
            assert 26038.0 <= syn_f <= 26041.0, f"Bad synthetic forward: {syn_f}"
            g_26050c = ge_b76.solve_greeks_sync("OPT:NIFTY:26050CE", 41.20, 26042.05, 0.127, provided_iv=10.61, forward_price=syn_f, prefer_market_iv=True)
            g_26050p = ge_b76.solve_greeks_sync("OPT:NIFTY:26050PE", 52.15, 26042.05, 0.127, provided_iv=6.76, forward_price=syn_f, prefer_market_iv=True)
            g_26100p = ge_b76.solve_greeks_sync("OPT:NIFTY:26100PE", 85.15, 26042.05, 0.127, provided_iv=5.68, forward_price=syn_f, prefer_market_iv=True)
            g_26150p = ge_b76.solve_greeks_sync("OPT:NIFTY:26150PE", 123.15, 26042.05, 0.127, provided_iv=27.34, forward_price=syn_f, prefer_market_iv=True)
            assert abs((g_26050c["delta"] - g_26050p["delta"]) - 1.0) < 0.015, f"Put-call delta parity broken: {g_26050c} vs {g_26050p}"
            assert abs(g_26150p["delta"]) > abs(g_26100p["delta"]) > abs(g_26050p["delta"]), f"Non-monotonic Put deltas: {g_26050p['delta']}, {g_26100p['delta']}, {g_26150p['delta']}"
            assert g_26050c["theta"] < -140.0, f"Expected true 0-DTE theta <-140, got {g_26050c['theta']}"

            # 2. Normalized GEX Ratio + Live 15m Call Writing Dominance (Dec 8 12:37 +9.44M CE vs +0.33M PE -> CALL_WRITING_CAP, NOT STRADDLE_PIN!)
            qi_dec8 = compute_institutional_quant_intel({
                "indices": {
                    "NIFTY50": {"ltp": 26042.05, "day_change_pct": 0.47, "short_term": {"drop_from_day_high_pts": 15.0, "bounce_from_day_low_pts": 168.0, "orb_state": "ABOVE_ORB_HIGH", "ema_cross_5m": "BEARISH", "ema9_dist_pts": -8.0}},
                    "BANKNIFTY": {"ltp": 64470.0, "day_change_pct": 0.10, "dist_to_vwap": -45.0, "short_term": {"drop_from_day_high_pts": 238.0, "bounce_from_day_low_pts": 180.0, "ema9_dist_pts": -30.0}},
                    "INDIAVIX": {"ltp": 14.5, "pct_change": -3.07},
                },
                "options_data": {
                    "NIFTY_GEX": 184e9,
                    "NIFTY_TOTAL_ABS_GEX": 5000e9,
                    "NIFTY_GEX_RATIO": 0.0368,
                    "NIFTY_MAXPAIN": 26000,
                    "NIFTY_CE_OI_SHIFT_15M": 9_438_650,
                    "NIFTY_PE_OI_SHIFT_15M": 325_455,
                    "chain": {"NIFTY": {"26050CE": {"ltp": 41.2, "delta_oi": 18_789_485, "iv": 23.9}, "26050PE": {"ltp": 52.15, "delta_oi": 17_787_445, "iv": 24.1}}},
                },
                "expiry_context": {"dte_nifty": 0.127},
                "orderflow": {"delta_nifty_cvd_1m": -5500},
                "heavyweights": {},
            })
            assert qi_dec8["gamma_regime"] == "NEUTRAL_GAMMA", f"Expected normalized small GEX ratio -> NEUTRAL_GAMMA, got {qi_dec8['gamma_regime']}"
            assert qi_dec8["oi_flow_bias"] == "CALL_WRITING_CAP", f"Expected 29:1 15m Call writing -> CALL_WRITING_CAP, got {qi_dec8['oi_flow_bias']}"
            assert qi_dec8["smt_divergence"] == "BEARISH_SMT_DIVERGENCE", f"Expected BankNifty -238pt lower high -> BEARISH_SMT_DIVERGENCE, got {qi_dec8['smt_divergence']}"

            # 3. QuantAlpha Top-Reversal Detection + Dual-Horizon LLMClient & RiskManager Reversal Unblocking (even while full-day scorecard is still BULLISH!)
            from strategy_engine.quant_alpha import evaluate_quant_alpha
            rev_state = {
                "market_time": "11:50:00",
                "session_context": {"market_time": "11:50:00", "is_market_open": True, "new_entries_allowed": True, "market_session": "MIDDAY_CONSOLIDATION"},
                "indices": {
                    "NIFTY50": {
                        "ltp": 26095.0, "day_change_pct": 0.67, "vwap": 26042.0, "spot_eq_vwap": 26042.0, "dist_to_vwap": 53.0,
                        "futures_ltp": 26245.0, "futures_premium": 150.0, "volume": 2400000, "delta_volume": 25000, "delta_price_1m": -8.0,
                        "short_term": {
                            "momentum_5m_pts": -16.0, "momentum_15m_pts": -32.5, "ema9_5m": 26106.0, "ema21_5m": 26074.0,
                            "ema9_dist_pts": -11.0, "ema9_slope_pts": -3.2, "ema_cross_5m": "BULLISH", "atr_5m_pts": 22.0,
                            "adx14_5m": 32.0, "rsi14_5m": 58.0, "rsi_divergence": "BEARISH_DIV", "market_structure": "BEARISH_CHOCH",
                            "orb_state": "ABOVE_ORB_HIGH", "drop_from_30m_high_pts": 47.0, "drop_from_day_high_pts": 47.0,
                            "bounce_from_day_low_pts": 221.0, "runway_to_vwap_pts": -53.0, "late_put_chase": False, "late_call_chase": False,
                        },
                    },
                    "BANKNIFTY": {
                        "ltp": 64355.0, "day_change_pct": 0.14, "dist_to_vwap": -120.0,
                        "short_term": {"momentum_5m_pts": -85.0, "momentum_15m_pts": -150.0, "drop_from_day_high_pts": 353.0, "bounce_from_day_low_pts": 150.0, "ema9_dist_pts": -60.0},
                    },
                    "NIFTYIT": {"ltp": 34900.0, "day_change_pct": 1.3},
                    "INDIAVIX": {"ltp": 14.6, "pct_change": -2.4},
                },
                "orderflow": {"NIFTY_CVD": 380000, "delta_nifty_cvd_1m": -4200, "NIFTY_PCR": 1.15, "AD_RATIO": 2.1, "AD_ADVANCES": 34, "AD_DECLINES": 16},
                "options_data": {
                    "NIFTY_GEX": 184e9, "NIFTY_TOTAL_ABS_GEX": 5000e9, "NIFTY_GEX_RATIO": 0.037, "NIFTY_MAXPAIN": 26000,
                    "NIFTY_CE_OI_SHIFT_15M": 4_500_000, "NIFTY_PE_OI_SHIFT_15M": -600_000,
                    "chain": {"NIFTY": {"26100CE": {"ltp": 58.0, "delta_ltp_1m": -5.2, "oi": 37_000_000, "delta_oi": 15_000_000, "delta": 0.45, "iv": 24.0, "theta": -160.0, "vega": 1.8, "bid": 57.8, "ask": 58.1, "bid_ask_spread": 0.3, "tbq": 200000, "tsq": 180000}, "26100PE": {"ltp": 64.0, "delta_ltp_1m": 6.5, "oi": 30_000_000, "delta_oi": 10_000_000, "delta": -0.55, "iv": 24.2, "theta": -162.0, "vega": 1.8, "bid": 63.8, "ask": 64.1, "bid_ask_spread": 0.3, "tbq": 220000, "tsq": 150000}}},
                },
                "prev_ohlc": {"NIFTY50": {"pdh": 25921.2, "pdl": 25677.0}},
                "heavyweights": {f"S{k}": {"day_change_pct": 0.8, "weight": 3.0, "imbalance": 0.7} for k in range(12)},
                "heavyweights_meta": {"count": 12, "hw_momentum_5m_pct": -0.18, "hw_momentum_15m_pct": -0.32},
                "expiry_context": {"dte_nifty": 0.16},
            }
            rev_state["quant_intel"] = compute_institutional_quant_intel(rev_state)
            rev_qsig = evaluate_quant_alpha(rev_state, "NIFTY50")
            rev_state["quant_signal"] = rev_qsig
            rev_audit = compute_32_factor_audit(rev_state)
            assert rev_qsig["reversal_detected"] == "BEARISH_TOP_REVERSAL" and rev_qsig["recommended_action"] == "ENTER_PUT", f"Expected BEARISH_TOP_REVERSAL PUT: {rev_qsig}"
            # Verify LLMClient._enforce_contract1 authorizes the verified reversal PUT even though full-day scorecard is still BULLISH/NEUTRAL!
            rev_c1 = llm_chk._enforce_contract1(
                {"action": "ENTER_PUT", "direction": "BEARISH", "setup": "REVERSAL_TOP_FADE_PUT", "symbol": "OPT:NIFTY:26200PE", "lots": 1, "confidence": 94, "entry_confidence": 94, "reason": "Confirmed double-top SMT + CHoCH reversal"},
                session_ctx=rev_state["session_context"],
                server_factor_audit=rev_audit,
                has_open_position=False,
            )
            assert rev_c1["action"] == "ENTER_PUT" and rev_c1["risk_controls"]["execution_authorized"] is True, f"Verified reversal PUT must NOT be killed by morning bias_mismatch_32: {rev_c1}"
            # Verify RiskManager ALSO approves the reversal PUT (above ORB high, EMA21 still bullish, scorecard morning-biased!)
            rev_veto = await quant_rm._check_anti_late_chase(
                "ENTER_PUT",
                "OPT:NIFTY:26200PE",
                {
                    "confidence": 94, "entry_confidence": 94, "setup": "REVERSAL_TOP_FADE_PUT",
                    "factor_audit": rev_audit,
                    "_short_term": rev_state["indices"]["NIFTY50"]["short_term"],
                    "_quant_intel": rev_state["quant_intel"],
                    "_quant_signal": rev_qsig,
                    "_orderflow": rev_state["orderflow"],
                    "_vix_chg_pct": -2.4, "_vix_ltp": 14.6,
                },
                is_scalp_setup=False,
            )
            assert rev_veto is None, f"Verified top-reversal PUT must pass RiskManager, got veto={rev_veto}"

            # 4. Block buying CALL into Bearish SMT/RSI double-top trap (Dec 8 11:30:24 exact trap!)
            top_trap_veto = await quant_rm._check_anti_late_chase(
                "ENTER_CALL",
                "OPT:NIFTY:26050CE",
                {
                    "confidence": 92, "entry_confidence": 92, "setup": "SCALP_BOUNCE_CALL",
                    "factor_audit": {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 85.0, "dominant_bias": "BULLISH"}},
                    "_short_term": {"adx14_5m": 32.0, "orb_state": "ABOVE_ORB_HIGH", "momentum_5m_pts": 18.0, "momentum_15m_pts": 28.0, "ema_cross_5m": "BULLISH", "rsi14_5m": 73.4, "rsi_divergence": "BEARISH_DIV", "drop_from_day_high_pts": 8.0, "bounce_from_day_low_pts": 255.0, "runway_to_vwap_pts": -95.0},
                    "_quant_intel": {"gamma_regime": "NEUTRAL_GAMMA", "oi_flow_bias": "BALANCED_FLOW", "seller_trap_risk": "LOW", "oi_unwind_signal": "NONE", "smt_divergence": "BEARISH_SMT_DIVERGENCE"},
                    "_orderflow": {"delta_nifty_cvd_1m": 3500},
                    "_vix_chg_pct": -2.0, "_vix_ltp": 14.5,
                },
                is_scalp_setup=False,
            )
            assert top_trap_veto == "SMART_MONEY_TOP_TRAP:BEARISH_DIVERGENCE", f"Expected 11:30 double-top CALL trap blocked, got {top_trap_veto}"

            # 5. Session-isolated RSI (yesterday's vertical close RSI=84 must NOT contaminate today's 09:30 open as RSI=89!)
            yest_ts = 1796615100  # 2026-12-07 09:15 IST
            today_ts = 1796701500  # 2026-12-08 09:15 IST
            prior_climax = [{"timestamp": yest_ts + k * 60, "open": 25680.0 + k * 2.5, "high": 25684.0 + k * 2.5, "low": 25678.0 + k * 2.5, "close": 25682.0 + k * 2.5} for k in range(100)]
            today_open_b = [{"timestamp": today_ts + k * 60, "open": 25900.0 + k * 1.2, "high": 25904.0 + k * 1.2, "low": 25898.0 + k * 1.2, "close": 25901.0 + k * 1.2} for k in range(25)]
            st_iso = compute_short_term_technicals(prior_climax + today_open_b, spot=25930.0, vwap=25915.0, prev_close=25921.2, is_open=True, session_date="2026-12-08")
            assert st_iso["rsi14_5m"] is not None and st_iso["rsi14_5m"] < 75.0, f"Yesterday's climax contaminated today's RSI: {st_iso['rsi14_5m']}"

            # 6. Smoothed Basis in StateBuilder prevents dist_to_vwap from freezing when futures timestamp hasn't moved
            sb_basis = StateBuilder()
            b1 = sb_basis._update_smoothed_basis("NIFTY50", 167.3, fut_ts=1000.0)
            b2 = sb_basis._update_smoothed_basis("NIFTY50", 157.9, fut_ts=1000.0)  # stale fut_ts -> basis must hold!
            assert b1 == 167.3 and b2 == 167.3, f"Stale futures tick shifted smoothed basis: {b1} -> {b2}"

            # (k) 92+/100 Institutional Upgrade Verification Suite:
            # 1. GrowwFeedNode 5-level buyBook/sellBook normalization & groww_ws freshness shield
            from data_ingestion.groww_feed_node import GrowwFeedNode
            gfn = GrowwFeedNode()
            d_list, b_bid, b_ask, s_bq, s_aq = GrowwFeedNode.normalize_groww_depth_book({
                "buyBook": {"1": {"price": 26100.0, "qty": 500}, "2": {"price": 26099.5, "qty": 900}},
                "sellBook": {"1": {"price": 26101.0, "qty": 300}, "2": {"price": 26101.5, "qty": 400}},
            })
            assert len(d_list) == 2 and b_bid == 26100.0 and b_ask == 26101.0 and s_bq == 1400 and s_aq == 700, f"Bad Groww depth norm: {d_list}"
            g_tick = await gfn.process_groww_quote_payload(
                "FUT:NIFTY:CURR",
                {"last_price": 26100.5, "average_price": 26050.0, "volume": 1200000, "buyBook": {"1": {"price": 26100.0, "qty": 1200}}, "sellBook": {"1": {"price": 26101.0, "qty": 400}}},
                source="groww_ws",
            )
            assert g_tick and g_tick["source"] == "groww_ws" and g_tick["vwap"] == 26050.0 and g_tick["imbalance"] == 3.0
            lmp_gws = LiveMarketPoller()
            assert await lmp_gws._is_upstox_ws_fresh("LTP:FUT:NIFTY:CURR") is True, "LiveMarketPoller must protect sub-second groww_ws ticks!"
            prev_groww_md = settings.GROWW_MARKET_DATA_ENABLED
            settings.GROWW_MARKET_DATA_ENABLED = False
            gfn_off = GrowwFeedNode()
            await asyncio.wait_for(gfn_off.run(), timeout=2.0)
            g_status = await redis_db.get_json("SYSTEM:GROWW_FEED_STATUS") or {}
            assert g_status.get("mode") == "disabled_execution_only" and gfn_off._feed_thread is None and not gfn_off.token_valid, (
                f"Groww market data must stay off when GROWW_MARKET_DATA_ENABLED=false: {g_status}"
            )
            settings.GROWW_MARKET_DATA_ENABLED = prev_groww_md

            # 2. L2 Orderbook Absorption Detector (BULLISH_ABSORPTION & BEARISH_ABSORPTION)
            oe_abs = OrderflowEngine()
            t_abs = time.time()
            abs_res = None
            for step_i in range(6):
                abs_res = await oe_abs._update_l2_absorption("NIFTY50", t_abs + step_i, 26000.0 - (step_i * 0.2), 5000, -4500, 18000, 9000, 2.0)
            assert abs_res and abs_res["signal"] == "BULLISH_ABSORPTION" and abs_res["strength"] >= 60, f"Expected BULLISH_ABSORPTION: {abs_res}"
            oe_abs2 = OrderflowEngine()
            abs_bear = None
            for step_i in range(6):
                abs_bear = await oe_abs2._update_l2_absorption("NIFTY50", t_abs + step_i, 26140.0 + (step_i * 0.2), 5000, +4500, 8000, 18000, 0.44)
            assert abs_bear and abs_bear["signal"] == "BEARISH_ABSORPTION" and abs_bear["strength"] >= 60, f"Expected BEARISH_ABSORPTION: {abs_bear}"

            # 3. Institutional Multi-Day Volume Profile (POC/VAH/VAL + VAH_REJECTION 80% rule)
            from strategy_engine.market_profile import compute_volume_profile, evaluate_macro_event_embargo
            vp_bars = (
                [{"timestamp": yest_ts + k * 60, "open": 25900.0, "high": 25920.0, "low": 25880.0, "close": 25905.0, "volume": 25000} for k in range(30)]
                + [{"timestamp": today_ts + k * 60, "open": 25915.0, "high": 25935.0 if k == 10 else 25920.0, "low": 25905.0, "close": 25912.0, "volume": 20000} for k in range(15)]
            )
            vp_doc = compute_volume_profile(vp_bars, spot=25905.0, session_date="2026-12-08", is_banknifty=False)
            assert vp_doc["prev_poc"] > 0 and vp_doc["prev_vah"] >= vp_doc["prev_poc"] >= vp_doc["prev_val"] > 0, f"Bad Volume Profile: {vp_doc}"
            assert vp_doc["va_state"] == "VAH_REJECTION", f"Expected VAH_REJECTION after failed poke above VAH: {vp_doc}"

            # 4. Automated Macro-Event Calendar (Dec 4 RBI MPC 10:00) & 1m Flash-Shock Bar Embargo
            rbi_dt = rm_mod.IST.localize(rm_mod.datetime.datetime(2026, 12, 4, 10, 0, 0))
            emb_rbi = evaluate_macro_event_embargo(now_ist=rbi_dt)
            assert emb_rbi["embargo_active"] is True and "RBI_MPC_POLICY" in str(emb_rbi["reason"]), f"Expected RBI MPC embargo: {emb_rbi}"
            shock_bars = [{"open": 25650, "high": 25660, "low": 25645, "close": 25655}] * 14 + [{"open": 25658, "high": 25659, "low": 25522, "close": 25531}]
            emb_shock = evaluate_macro_event_embargo(now_ist=rm_mod.IST.localize(rm_mod.datetime.datetime(2026, 12, 8, 10, 15, 0)), candles=shock_bars, atr_5m_pts=20.0)
            assert emb_shock["embargo_active"] is True and "FLASH_SHOCK" in str(emb_shock["reason"]), f"Expected flash-shock embargo: {emb_shock}"
            emb_veto = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25600CE", {"confidence": 95, "_short_term": {"momentum_5m_pts": 20.0, "momentum_15m_pts": 30.0}, "_quant_intel": {"macro_embargo_active": True, "macro_embargo_reason": "MACRO_EVENT_EMBARGO:RBI_MPC_POLICY"}})
            assert emb_veto == "MACRO_EVENT_EMBARGO:RBI_MPC_POLICY", f"Expected RiskManager macro embargo veto, got {emb_veto}"

            # 5. Dual-Index Fast-Track (automatically picks BANKNIFTY when BankNifty fires A++ signal & NIFTY is flat!)
            brain_ft = StrategyBrain(mode="PAPER")
            assert brain_ft.fasttrack_enabled is bool(settings.QUANT_FASTTRACK_ENABLED), "Fast-track must follow QUANT_FASTTRACK_ENABLED"
            ft_state = {
                "data_sources": {"data_age_seconds": 1.0},
                "macro_embargo": {"embargo_active": False},
                "breaking_news": [],
                "indices": {"NIFTY50": {"ltp": 26000.0}, "BANKNIFTY": {"ltp": 64200.0, "spot_eq_vwap": 64400.0}},
                "quant_signal": {"recommended_action": "OBSERVE", "signal_confidence": 0},
                "quant_signal_banknifty": {"recommended_action": "ENTER_PUT", "signal_confidence": 95, "micro_score": -82.0, "is_reversal_play": True, "playbook": "REVERSAL_EXHAUSTION_FADE", "reversal_detected": "BEARISH_TOP_REVERSAL", "evidence": ["L2_ASK_ABSORB", "VAH_80PCT_REJECT"]},
            }
            ft_ctx = {"is_market_open": True, "new_entries_allowed": True, "market_session": "MIDDAY_CONSOLIDATION"}
            brain_ft.fasttrack_enabled = False
            assert brain_ft._build_quant_fasttrack_decision(ft_state, session_ctx=ft_ctx, server_factor_audit=None) is None, "Disabled fast-track must never synthesize entries"
            brain_ft.fasttrack_enabled = True
            ft_bn = brain_ft._build_quant_fasttrack_decision(ft_state, session_ctx=ft_ctx, server_factor_audit=None)
            assert ft_bn and ft_bn["action"] == "ENTER_PUT" and ft_bn["instrument"] == "BANKNIFTY" and ft_bn["symbol"] == "OPT:BANKNIFTY:64400PE", f"Bad Dual-Index Fast-Track: {ft_bn}"

            # (l) Validated NARROW_ORB_TREND_DAY playbook: signal, alpha, brain, Contract 1, RiskManager entry/exit policy
            from strategy_engine import orb_trend_day as orb
            from strategy_engine.quant_alpha import evaluate_quant_alpha as _eval_qa

            def _ist_ts(day_iso, hh, mm):
                d_o = _dt.date.fromisoformat(day_iso)
                return int(IST.localize(_dt.datetime(d_o.year, d_o.month, d_o.day, hh, mm)).timestamp())

            def _bar(ts, hi, lo, close):
                return {"timestamp": ts, "open": close, "high": hi, "low": lo, "close": close, "volume": 0}

            orb_today = "2026-12-08"
            hist_days = []
            d_cur = _dt.date(2026, 12, 7)
            while len(hist_days) < 22:
                if d_cur.weekday() < 5:
                    hist_days.insert(0, d_cur.isoformat())
                d_cur -= _dt.timedelta(days=1)
            hist_candles = []
            for k_d, day_iso in enumerate(hist_days):
                w_d = 40.0 + k_d
                for mm_d in (15, 20, 25):
                    hist_candles.append(_bar(_ist_ts(day_iso, 9, mm_d), 26000.0 + w_d, 26000.0, 26000.0 + w_d / 2))
                hist_candles.append(_bar(_ist_ts(day_iso, 9, 30), 26200.0, 25800.0, 26000.0))
            hist_candles.append(_bar(_ist_ts(orb_today, 9, 15), 26500.0, 25500.0, 26000.0))
            orb_hist = orb.compute_or_width_history(hist_candles, orb_today)
            assert len(orb_hist["widths"]) == 20 and orb_hist["days"][-1] == hist_days[-1] and orb_hist["widths"][0] == 42.0, f"Bad OR width history: {orb_hist}"
            assert orb.narrow_threshold(orb_hist["widths"]) == 50.0, "p40 of widths 42..61 must be 50"

            day_bars = [
                _bar(_ist_ts(orb_today, 9, 15 + m), 26030.0 if m == 3 else 26020.0, 26000.0 if m == 7 else 26010.0, 26015.0)
                for m in range(15)
            ]
            for m in range(15, 47):
                hh_m, mm_m = divmod(9 * 60 + 15 + m, 60)
                day_bars.append(_bar(_ist_ts(orb_today, hh_m, mm_m), 26025.0, 26005.0, 26015.0))
            brk_ts = _ist_ts(orb_today, 10, 2)
            day_bars.append(_bar(brk_ts, 26040.0, 26020.0, 26036.0))
            forming_bar = _bar(brk_ts + 60, 26045.0, 25990.0, 25990.0)

            sig_wait = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"], now_ts=_ist_ts(orb_today, 9, 25) + 5)
            assert sig_wait["status"] == "WAITING_OPENING_RANGE" and not sig_wait["entry_signal"], f"{sig_wait}"
            sig_armed = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"], now_ts=_ist_ts(orb_today, 10, 0) + 5)
            assert sig_armed["status"] == "ARMED" and sig_armed["narrow"] and sig_armed["or_width"] == 30.0, f"{sig_armed}"
            sig_go = orb.evaluate_narrow_orb(day_bars + [forming_bar], orb_today, orb_hist["widths"], now_ts=brk_ts + 64)
            assert sig_go["status"] == "TRIGGERED" and sig_go["entry_signal"] and sig_go["side"] == "CALL", f"Bad ORB trigger (forming bar must be ignored): {sig_go}"
            assert sig_go["index_stop"] == 26000.0 and sig_go["breakout_time"] == "10:02", f"{sig_go}"
            sig_late = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"], now_ts=brk_ts + 60 + orb.MAX_SIGNAL_AGE_SEC + 20)
            assert sig_late["status"] == "TRIGGERED_EARLIER" and not sig_late["entry_signal"], f"Stale breakout must not enter: {sig_late}"
            sig_midfetch = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"], now_ts=brk_ts + 64, data_ts=brk_ts + 58)
            assert sig_midfetch["status"] == "ARMED" and not sig_midfetch["entry_signal"], f"Breakout bar fetched before its close must not trigger: {sig_midfetch}"
            sig_stalled = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"], now_ts=brk_ts + 60 + orb.MAX_SIGNAL_AGE_SEC + 20, data_ts=brk_ts + 61)
            assert sig_stalled["status"] == "TRIGGERED_EARLIER" and not sig_stalled["entry_signal"], f"Stalled candle feed must not make an old breakout look fresh: {sig_stalled}"
            wide_bars = [dict(b) for b in day_bars]
            wide_bars[3]["high"] = 26060.0
            sig_wide = orb.evaluate_narrow_orb(wide_bars, orb_today, orb_hist["widths"], now_ts=brk_ts + 64)
            assert sig_wide["status"] == "RANGE_TOO_WIDE" and not sig_wide["entry_signal"], f"{sig_wide}"
            sig_nohist = orb.evaluate_narrow_orb(day_bars, orb_today, orb_hist["widths"][:9], now_ts=brk_ts + 64)
            assert sig_nohist["status"] == "INSUFFICIENT_HISTORY" and not sig_nohist["entry_signal"], f"{sig_nohist}"

            assert orb.exit_reason("CALL", 26000.0, 25999.5, "11:00:00") == "ORB_INDEX_STOP"
            assert orb.exit_reason("PUT", 26030.0, 26030.0, "11:00:00") == "ORB_INDEX_STOP"
            assert orb.exit_reason("CALL", 26000.0, 26050.0, "15:09:59") is None
            assert orb.exit_reason("CALL", 26000.0, 26050.0, "15:10:00") == "ORB_TIME_EXIT_1510"
            assert orb.exit_reason("CALL", 26000.0, 0.0, "12:00:00", option_ltp=44.0, entry_price=100.0) == "ORB_DISASTER_STOP"
            assert orb.itm_strike(26036.0, "CALL") == 25950 and orb.itm_strike(26036.0, "PUT") == 26150

            orb_ctx = get_market_session_context(IST.localize(_dt.datetime(2026, 12, 8, 10, 3, 4)))
            orb_state = {
                "session_context": orb_ctx,
                "market_time": orb_ctx["market_time"],
                "indices": {"NIFTY50": {"ltp": 26036.0, "orb_trend_day": sig_go}, "BANKNIFTY": {"ltp": 60100.0, "orb_trend_day": sig_go}},
                "macro_embargo": {"embargo_active": False},
                "data_sources": {"data_age_seconds": 1.0},
                "breaking_news": [{"title": "Unrelated global headline"}],
            }
            qsig_orb = _eval_qa(orb_state, "NIFTY50")
            assert qsig_orb["playbook"] == orb.PLAYBOOK and qsig_orb["validated_playbook"] is True and qsig_orb["recommended_action"] == "ENTER_CALL", f"{qsig_orb}"
            assert qsig_orb["exit_plan"]["index_stop"] == 26000.0 and qsig_orb["exit_plan"]["profile"] == orb.EXIT_PROFILE, f"{qsig_orb}"
            assert _eval_qa(orb_state, "BANKNIFTY")["playbook"] != orb.PLAYBOOK, "Narrow ORB is validated for NIFTY only"
            emb_qsig = _eval_qa({**orb_state, "macro_embargo": {"embargo_active": True, "reason": "MACRO_EVENT_EMBARGO:RBI_MPC_POLICY"}}, "NIFTY50")
            assert emb_qsig["validated_playbook"] is False and emb_qsig["playbook"] == "MACRO_EVENT_EMBARGO", f"{emb_qsig}"

            orb_state["quant_signal"] = qsig_orb
            orb_state["quant_signal_banknifty"] = {"recommended_action": "ENTER_PUT", "signal_confidence": 96, "playbook": "REVERSAL_EXHAUSTION_FADE", "is_reversal_play": True}
            bearish_audit = {
                "summary_metrics": {"dominant_bias": "BEARISH", "net_alignment_pct": 88.0},
                "factors": [{"id": i_f, "name": f"F{i_f}", "status": "AVAILABLE", "evidence": "BEARISH", "critical": False} for i_f in range(1, 21)],
            }
            # The fixed-exit ORB checks below cover the optional ORB_AUTO_EXECUTE mode; the AI checks after them cover the default
            settings.ORB_AUTO_EXECUTE = True
            brain_orb = StrategyBrain(mode="PAPER")
            brain_orb.fasttrack_enabled = False
            orb_dec = brain_orb._build_quant_fasttrack_decision(orb_state, session_ctx=orb_ctx, server_factor_audit=bearish_audit)
            assert orb_dec and orb_dec.get("validated_playbook") and orb_dec["setup"] == orb.PLAYBOOK and orb_dec["symbol"] == "OPT:NIFTY:25950CE" and orb_dec["lots"] == 1, f"Validated ORB must build with fast-track off: {orb_dec}"
            assert (orb_dec.get("risk_controls") or {}).get("execution_authorized"), f"Contract 1 must not veto validated ORB on 32-factor bias: {orb_dec.get('risk_controls')}"
            settings.ORB_AUTO_EXECUTE = False
            assert brain_orb._build_quant_fasttrack_decision(orb_state, session_ctx=orb_ctx, server_factor_audit=None) is None, "ORB_AUTO_EXECUTE=false must leave the breakout to the LLM"
            settings.ORB_AUTO_EXECUTE = True
            llm_spoof = LLMClient()._parse_json('{"action":"ENTER_CALL","setup":"NARROW_ORB_TREND_DAY","validated_playbook":true,"exit_plan":{"index_stop":1},"_quant_signal":{"validated_playbook":true}}')
            assert not any(k in llm_spoof for k in ("validated_playbook", "exit_plan", "_quant_signal")), f"LLM output must not carry server-only keys: {llm_spoof}"

            settings.AI_TRADING_ENABLED = False
            await redis_db.set_json(f"RISK:PLAYBOOK_TRADED:{orb_today}", [])
            await redis_db.set_json("PAPER_POSITIONS", {})
            orb_rm = RiskManager(mode="PAPER")
            await orb_rm.paper_trader.hydrate_from_redis()
            orb_rm.last_trade_closed_time = 0.0
            orb_rm.daily_trades_count = 0
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 26036.0, "timestamp": time.time()})
            await redis_db.set_json("LTP:OPT:NIFTY:25950CE", {"ltp": 140.0, "bid": 139.8, "ask": 140.2, "timestamp": time.time()})

            def _llm_entry(**extra):
                base = {"action": "ENTER_CALL", "direction": "BULLISH", "symbol": "OPT:NIFTY:25950CE", "lots": 1, "confidence": 95, "entry_confidence": 95,
                        "setup": "PULLBACK_TREND_CONTINUATION", "provider": "tokenrouter", "_session_ctx": orb_ctx, "_data_age_seconds": 1.0}
                base.update(extra)
                return base

            unval = _llm_entry()
            await orb_rm.process_decision(unval)
            assert unval["risk_controls"]["execution_authorized"] is False and "UNVALIDATED_SETUP_ADVISORY_ONLY" in unval["risk_controls"]["block_reasons"], f"{unval['risk_controls']}"
            spoof = _llm_entry(setup=orb.PLAYBOOK, validated_playbook=True, _quant_signal={"playbook": "PULLBACK_TREND_CONTINUATION", "recommended_action": "ENTER_CALL"})
            await orb_rm.process_decision(spoof)
            assert "UNVALIDATED_SETUP_ADVISORY_ONLY" in spoof["risk_controls"]["block_reasons"], f"Unbacked validated claim must be refused: {spoof['risk_controls']}"

            def _with_rm_ctx(dec):
                dec.update({"_session_ctx": orb_ctx, "_data_age_seconds": 1.0, "_quant_signal": qsig_orb, "_macro_embargo": {"embargo_active": False}, "_quant_intel": {}})
                return dec

            assert await orb_rm.process_decision(_with_rm_ctx(orb_dec)) is True and orb_dec["risk_controls"]["execution_authorized"] is True, f"Validated ORB denied: {orb_dec['risk_controls']}"
            orb_pos = (await redis_db.get_json("PAPER_POSITIONS") or {}).get("OPT:NIFTY:25950CE") or {}
            assert int(orb_pos.get("net_qty") or 0) == 65 and orb_pos.get("exit_profile") == orb.EXIT_PROFILE and orb_pos.get("orb_side") == "CALL" and orb_pos.get("index_stop") == 26000.0, f"{orb_pos}"
            assert abs(float(orb_pos["stop_loss"]) - orb.disaster_stop_price(float(orb_pos["avg_price"]))) < 0.01, f"ORB broker stop must be the disaster level: {orb_pos}"

            orb_dec2 = _with_rm_ctx(brain_orb._build_quant_fasttrack_decision(orb_state, session_ctx=orb_ctx, server_factor_audit=None))
            await orb_rm.process_decision(orb_dec2)
            assert "PLAYBOOK_ALREADY_TRADED_TODAY" in orb_dec2["risk_controls"]["block_reasons"], f"{orb_dec2['risk_controls']}"
            llm_exit = {"action": "EXIT", "symbol": "OPT:NIFTY:25950CE", "confidence": 92, "provider": "tokenrouter", "_session_ctx": orb_ctx}
            prev_ai_exit_orb = settings.AI_EXIT_ENABLED
            settings.AI_EXIT_ENABLED = True
            try:
                await orb_rm.process_decision(llm_exit)
            finally:
                settings.AI_EXIT_ENABLED = prev_ai_exit_orb
            assert "FIXED_EXIT_PLAN_ACTIVE" in llm_exit["risk_controls"]["block_reasons"] and "OPT:NIFTY:25950CE" in (await redis_db.get_json("PAPER_POSITIONS") or {}), f"{llm_exit['risk_controls']}"
            await orb_rm.process_decision({"action": "HOLD", "symbol": "OPT:NIFTY:25950CE", "stop_loss": 139.0, "take_profit": 150.0, "_session_ctx": orb_ctx})
            orb_pos = (await redis_db.get_json("PAPER_POSITIONS") or {})["OPT:NIFTY:25950CE"]
            assert not orb_pos.get("custom_stop_loss") and not orb_pos.get("take_profit"), f"AI SL/TP edits must not touch the validated exit plan: {orb_pos}"

            ctx_1100 = get_market_session_context(IST.localize(_dt.datetime(2026, 12, 8, 11, 0, 0)))
            orb_positions = await redis_db.get_json("PAPER_POSITIONS") or {}
            orb_positions["OPT:NIFTY:25950CE"]["entry_time"] = time.time() - 3600.0
            for opt_px in (210.0, 141.0, 120.0):
                await redis_db.set_json("LTP:OPT:NIFTY:25950CE", {"ltp": opt_px, "bid": opt_px - 0.2, "ask": opt_px + 0.2, "timestamp": time.time()})
                assert await orb_rm._evaluate_position_risk_rules(orb_positions, ctx_1100) is None, f"Generic BE/TSL/SL must not exit the ORB position at ₹{opt_px}"
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25999.0, "timestamp": time.time() - 120.0})
            assert await orb_rm._evaluate_position_risk_rules(orb_positions, ctx_1100) is None, "Stale index ticks must not trigger the index stop"
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25999.0, "timestamp": time.time()})
            stop_req = await orb_rm._evaluate_position_risk_rules(orb_positions, ctx_1100)
            assert stop_req and stop_req["action"] == "SELL" and "ORB_INDEX_STOP" in stop_req["reason"], f"{stop_req}"
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 26080.0, "timestamp": time.time()})
            ctx_1510 = get_market_session_context(IST.localize(_dt.datetime(2026, 12, 8, 15, 10, 0)))
            time_req = await orb_rm._evaluate_position_risk_rules(orb_positions, ctx_1510)
            assert time_req and "ORB_TIME_EXIT_1510" in time_req["reason"], f"{time_req}"
            await orb_rm.process_decision(time_req)
            assert "OPT:NIFTY:25950CE" not in (await redis_db.get_json("PAPER_POSITIONS") or {}), "ORB time exit must close the position"

            settings.ORB_AUTO_EXECUTE = False
            settings.AI_TRADING_ENABLED = True
            settings.AI_MAX_LOTS = 1
            await redis_db.set_json("PAPER_POSITIONS", {})
            ai_rm = RiskManager(mode="PAPER")
            await ai_rm.paper_trader.hydrate_from_redis()
            ai_rm.last_trade_closed_time = 0.0
            ai_rm.daily_trades_count = 0
            ai_rm.consecutive_losses = 0
            ai_rm.daily_pnl = 0.0
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 26036.0, "timestamp": time.time()})
            await redis_db.set_json("LTP:OPT:NIFTY:25950CE", {"ltp": 140.0, "bid": 139.8, "ask": 140.2, "timestamp": time.time()})
            ai_mkt = {
                "_short_term": {"adx14_5m": 24.0, "momentum_5m_pts": 18.0, "momentum_15m_pts": 22.0},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
                "_orderflow": {"delta_nifty_cvd_1m": 2500},
                "_macro_embargo": {"embargo_active": False},
                "_vix_chg_pct": 0.0,
                "_vix_ltp": 14.0,
            }
            ai_low = _llm_entry(confidence=89, entry_confidence=89, **ai_mkt)
            await ai_rm.process_decision(ai_low)
            assert "LOW_ENTRY_CONFIDENCE:89<90" in ai_low["risk_controls"]["block_reasons"], f"AI entries below 90% must not trade: {ai_low['risk_controls']}"
            low_votes = {"summary_metrics": {"total_factors_evaluated": 32, "net_alignment_pct": 60.0, "dominant_bias": "BEARISH", "critical_failures": 0}}
            settings.AI_FACTOR_VETO = True
            veto_on = await ai_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25950CE", _llm_entry(entry_confidence=95, factor_audit=low_votes, **ai_mkt), False)
            settings.AI_FACTOR_VETO = False
            assert veto_on == "SNIPER_LOW_ALIGNMENT", f"AI_FACTOR_VETO must restore the 32-factor block: {veto_on}"
            ai_hi = _llm_entry(lots=2, confidence=97, entry_confidence=95, stop_loss=132.0, take_profit=175.0, factor_audit=low_votes, **ai_mkt)
            assert await ai_rm.process_decision(ai_hi) is True and ai_hi["risk_controls"]["execution_authorized"] is True, (
                f"90%+ AI entry must trade in PAPER even when the 32 factors disagree: {ai_hi['risk_controls']}"
            )
            ai_open = {s: p for s, p in (await redis_db.get_json("PAPER_POSITIONS") or {}).items() if int((p or {}).get("net_qty") or 0) != 0}
            assert len(ai_open) == 1 and all(int(p["net_qty"]) == 65 and not p.get("exit_profile") for p in ai_open.values()), (
                f"AI entries must be AI_MAX_LOTS=1 on the normal SL/BE/TSL exits: {ai_open}"
            )
            ai_sym = next(iter(ai_open))
            assert ai_open[ai_sym]["stop_loss"] == 132.0 and ai_open[ai_sym]["custom_stop_loss"] == 132.0 and ai_open[ai_sym]["take_profit"] == 175.0 and not ai_open[ai_sym].get("manual_override"), (
                f"AI entry SL and target must persist without disabling auto-TSL: {ai_open[ai_sym]}"
            )
            await redis_db.set_json(f"LTP:{ai_sym}", {"ltp": 142.0, "bid": 141.8, "ask": 142.2, "timestamp": time.time()})
            assert await ai_rm._evaluate_position_risk_rules(ai_open, orb_ctx) is None and ai_open[ai_sym]["stop_loss"] == 132.0, (
                f"1s risk loop must not overwrite the AI's tighter entry SL: {ai_open[ai_sym]}"
            )
            # Active AI HOLD update: even if symbol is misnamed, tightening SL above avg_price locks profit & raises trailing_sl; lowering SL is ignored; auto-TSL still ratchets higher
            await redis_db.set_json(f"LTP:{ai_sym}", {"ltp": 165.0, "bid": 164.8, "ask": 165.2, "timestamp": time.time()})
            await ai_rm.process_decision({"action": "HOLD", "symbol": "OPT:NIFTY:26150CE", "stop_loss": 152.0, "take_profit": 195.0, "confidence": 88, "_session_ctx": orb_ctx})
            after_lock = (await redis_db.get_json("PAPER_POSITIONS") or {})[ai_sym]
            assert after_lock["stop_loss"] == 152.0 and after_lock["trailing_sl"] == 152.0 and after_lock["breakeven_locked"] is True and after_lock["take_profit"] == 195.0, (
                f"AI HOLD profit-lock update failed: {after_lock}"
            )
            await ai_rm.process_decision({"action": "HOLD", "symbol": ai_sym, "stop_loss": 135.0, "confidence": 85, "_session_ctx": orb_ctx})
            assert ((await redis_db.get_json("PAPER_POSITIONS") or {})[ai_sym]["stop_loss"]) == 152.0, "AI HOLD must never lower stop_loss"
            await redis_db.set_json(f"LTP:{ai_sym}", {"ltp": 190.0, "bid": 189.8, "ask": 190.2, "timestamp": time.time()})
            auto_tsl_pos = await redis_db.get_json("PAPER_POSITIONS") or {}
            assert await ai_rm._evaluate_position_risk_rules(auto_tsl_pos, orb_ctx) is None and auto_tsl_pos[ai_sym]["trailing_sl"] > 152.0, (
                f"Auto-TSL must keep ratcheting higher after AI HOLD lock: {auto_tsl_pos[ai_sym]}"
            )
            # A leftover fixed-plan ORB position must still obey AI exits once ORB_AUTO_EXECUTE is off & AI_EXIT_ENABLED=True
            orig_ai_exit_flag = settings.AI_EXIT_ENABLED
            settings.AI_EXIT_ENABLED = True
            try:
                ai_positions = await redis_db.get_json("PAPER_POSITIONS") or {}
                ai_positions[ai_sym]["exit_profile"] = orb.EXIT_PROFILE
                await redis_db.set_json("PAPER_POSITIONS", ai_positions)
                ai_exit = {"action": "EXIT", "symbol": ai_sym, "confidence": 92, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await ai_rm.process_decision(ai_exit)
                assert ai_sym not in (await redis_db.get_json("PAPER_POSITIONS") or {}), f"AI EXIT must close any position: {ai_exit.get('risk_controls')}"
                await redis_db.set_json("PAPER_POSITIONS", {ai_sym: ai_open[ai_sym]})
                await ai_rm.paper_trader.hydrate_from_redis()
                wrong_exit = {"action": "EXIT", "symbol": "OPT:NIFTY:26150CE", "lots": 1, "confidence": 91, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await ai_rm.process_decision(wrong_exit)
                after_wrong = await redis_db.get_json("PAPER_POSITIONS") or {}
                assert ai_sym not in after_wrong and "OPT:NIFTY:26150CE" not in after_wrong, f"AI EXIT naming a contract we do not hold must close the open trade only: {after_wrong}"
                split_votes = [
                    {"action": "HOLD", "symbol": ai_sym, "confidence": 70, "provider": "groq"},
                    {"action": "EXIT", "symbol": ai_sym, "confidence": 80, "provider": "gemini"},
                ]
                split_open = LLMClient()._merge_consensus([dict(d) for d in split_votes], session_ctx=orb_ctx, has_open_position=True)
                assert split_open["action"] == "EXIT" and split_open["risk_controls"]["execution_authorized"] is True, f"One provider's EXIT must close the trade: {split_open}"
                split_flat = LLMClient()._merge_consensus([dict(d) for d in split_votes], session_ctx=orb_ctx, has_open_position=False)
                assert split_flat["action"] != "EXIT", f"An EXIT vote while flat must not produce an exit: {split_flat}"
                weak_pair = LLMClient()._merge_consensus(
                    [
                        {"action": "HOLD", "symbol": ai_sym, "confidence": 85, "provider": "groq"},
                        {"action": "HOLD", "symbol": ai_sym, "confidence": 60, "provider": "gemini"},
                    ],
                    session_ctx=orb_ctx,
                    has_open_position=True,
                )
                assert weak_pair["action"] == "EXIT", f"One provider's HOLD below AI_HOLD_MIN_CONFIDENCE must close the trade: {weak_pair}"
                prev_trading_mode = settings.TRADING_MODE
                for ai_on, mode_chk in ((True, "PAPER"), (True, "LIVE"), (False, "LIVE")):
                    settings.AI_TRADING_ENABLED = ai_on
                    settings.TRADING_MODE = mode_chk
                    sys_p = await StateBuilder().get_system_prompt(is_open=True, session_ctx=orb_ctx)
                    assert (f"EXECUTE in {mode_chk}" in sys_p) is ai_on and (f"NOT executed in {mode_chk}" in sys_p) is not ai_on, (
                        f"{mode_chk} system prompt must state the AI entry policy (AI_TRADING_ENABLED={ai_on})"
                    )
                    assert build_ai_trading_policy(mode_chk)["enabled"] is ai_on, f"{build_ai_trading_policy(mode_chk)}"
                settings.TRADING_MODE = prev_trading_mode
                settings.AI_TRADING_ENABLED = True
                assert "EXECUTE in LIVE (real money)" in ai_entry_policy_text("LIVE"), "LIVE AI entries must be described as real-money trades"
                orb_off_prompt = await StateBuilder().get_system_prompt(is_open=True, session_ctx=orb_ctx)
                assert (
                    "the server never trades it by itself" in orb_off_prompt
                    and "Output EXIT for any open position" in orb_off_prompt
                    and "Never output EXIT" not in orb_off_prompt
                    and build_ai_trading_policy("PAPER")["orb_auto_execute"] is False
                ), "ORB_AUTO_EXECUTE=false must hand the breakout entry and every exit to the LLM"
                assert "below 70% the server closes it at once" in orb_off_prompt and build_ai_trading_policy("PAPER")["hold_min_confidence"] == 70, (
                    "The LLM must be told that a HOLD below AI_HOLD_MIN_CONFIDENCE closes the trade"
                )
                assert "lock profit" in orb_off_prompt and "`stop_loss` and `take_profit` on every `ENTER_*`" in orb_off_prompt, (
                    "The LLM must be instructed to set SL/target on entry and tighten SL / lock profit on every HOLD"
                )
            finally:
                settings.AI_EXIT_ENABLED = orig_ai_exit_flag
            settings.AI_MAX_LOTS = 2

            # --- Forensic P0-P3 Regressions (Dec 8-11 Production Audit Fixes) ---
            # A) OrderflowEngine BVC protection against lagging-bid large batch upward prints + rolling delta_5m/zscore
            await redis_db.set_json("METRIC:CVD:NIFTY50", {"cvd": 0, "date": get_market_session_context()["trade_date"], "updated_at": time.time()})
            await redis_db.set_json("PREV_TICK:FUT:NIFTY:CURR", {"ltp": 25800.0, "volume": 100000, "trade_date": get_market_session_context()["trade_date"], "source": "upstox_ws"})
            oe_bvc = OrderflowEngine()
            await oe_bvc.process_tick({
                "symbol": "FUT:NIFTY:CURR",
                "ltp": 25812.0,
                "volume": 135000,  # 35k batch burst while stale bid sits above prev_ltp
                "bid": 25812.0,
                "ask": 25815.0,
                "source": "upstox_ws",
            })
            bvc_doc = await redis_db.get_json("METRIC:CVD:NIFTY50") or {}
            assert int(bvc_doc.get("cvd") or 0) > 0 and bvc_doc.get("delta_5m", 0) > 0 and bvc_doc.get("writer") == "orderflow_engine", (
                f"Upward batch burst with stale bid must stay positive via BVC: {bvc_doc}"
            )

            # B) LLMClient + RiskManager MIN_HOLD_SECONDS anti-churn guard vs AI CONFIDENCE EXIT + +1.1R BE gate
            settings.AI_EXIT_ENABLED = True
            try:
                c1_in_hold = LLMClient()._enforce_contract1(
                    {"action": "HOLD", "symbol": "OPT:NIFTY:25850CE", "confidence": 52, "reason": "Small 12pt pullback"},
                    session_ctx=orb_ctx,
                    has_open_position=True,
                    position_age_seconds=45.0,
                )
                assert c1_in_hold["action"] == "HOLD", f"HOLD below floor inside MIN_HOLD_SECONDS must NOT panic-exit: {c1_in_hold}"

                await redis_db.set_json("PAPER_POSITIONS", {
                    "OPT:NIFTY:25850CE": {"net_qty": 65, "avg_price": 170.0, "initial_sl_dist": 22.0, "highest_price": 175.0, "entry_time": time.time() - 30.0}
                })
                await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 175.0, "bid": 174.8, "ask": 175.2, "timestamp": time.time()})
                await quant_rm.paper_trader.hydrate_from_redis()
                # Premature HOLD BE tighten (+5 pts < +1.1R=+24.2 pts) must be blocked
                await quant_rm.process_decision({"action": "HOLD", "symbol": "OPT:NIFTY:25850CE", "stop_loss": 172.0, "confidence": 85, "_session_ctx": orb_ctx})
                p_noblock = (await redis_db.get_json("PAPER_POSITIONS") or {})["OPT:NIFTY:25850CE"]
                assert not p_noblock.get("breakeven_locked"), f"Premature HOLD BE lock at +5pts must be ignored: {p_noblock}"
                # Confidence exit <180s on small scratch must be blocked by MIN_HOLD_TIME_ACTIVE
                prem_conf_exit = {"action": "EXIT", "symbol": "OPT:NIFTY:25850CE", "confidence": 52, "_ai_confidence_exit": True, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await quant_rm.process_decision(prem_conf_exit)
                assert "OPT:NIFTY:25850CE" in (await redis_db.get_json("PAPER_POSITIONS") or {}) and any(
                    "MIN_HOLD_TIME_ACTIVE" in b for b in prem_conf_exit["risk_controls"]["block_reasons"]
                ), f"Premature confidence exit inside 180s should be blocked: {prem_conf_exit}"
            finally:
                settings.AI_EXIT_ENABLED = orig_ai_exit_flag

            # C) Chop cooldown vs full-day halt: 3 small losses (-630 total out of -5000) -> 30m cooldown, NOT halted!
            quant_rm.is_halted = False
            quant_rm.daily_pnl = 0.0
            quant_rm.consecutive_losses = 0
            quant_rm.post_trade_cooldown_seconds = 300.0
            for idx_ch in range(3):
                await redis_db.set_json("PAPER_POSITIONS", {"OPT:NIFTY:25850CE": {"net_qty": 65, "avg_price": 170.0}})
                await quant_rm.paper_trader.hydrate_from_redis()
                await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 166.7, "bid": 166.5, "ask": 166.9, "timestamp": time.time()})
                await quant_rm.process_decision({"action": "SELL", "symbol": "OPT:NIFTY:25850CE", "qty": 65, "confidence": 100, "reason": f"Chop scratch {idx_ch + 1}"})
                quant_rm.last_trade_closed_time = 0.0
            assert quant_rm.is_halted is False and quant_rm.post_trade_cooldown_seconds >= 1800.0, (
                f"Small chop losses must trigger 30m cooldown instead of halting full day: halted={quant_rm.is_halted}, cd={quant_rm.post_trade_cooldown_seconds}"
            )
            quant_rm.consecutive_losses = 0
            quant_rm.daily_pnl = 0.0
            quant_rm.post_trade_cooldown_seconds = 300.0

            # D) Narrow ORB disaster stop cap (<= 22% / ₹1625 vs old -55%) & QuantAlpha TREND_PULLBACK_TO_VALUE with RSI=78
            assert orb.disaster_stop_price(170.0) >= 145.0, f"ORB disaster stop must cap max loss cleanly: {orb.disaster_stop_price(170.0)}"
            trend_pb_state = {
                "market_time": "11:15:00",
                "session_context": {"market_time": "11:15:00", "is_market_open": True, "new_entries_allowed": True, "market_session": "MORNING_TREND", "minutes_since_open": 120},
                "indices": {
                    "NIFTY50": {
                        "ltp": 25860.0, "vwap": 25790.0, "spot_eq_vwap": 25790.0, "dist_to_vwap": 70.0,
                        "short_term": {
                            "momentum_5m_pts": 11.5, "momentum_15m_pts": 22.0, "ema9_5m": 25848.0, "ema21_5m": 25812.0,
                            "ema9_dist_pts": 12.0, "ema9_slope_pts": 4.5, "ema_cross_5m": "BULLISH", "atr_5m_pts": 18.0,
                            "adx14_5m": 27.0, "rsi14_5m": 78.2, "rsi_divergence": "NONE", "market_structure": "HH_HL_UPTREND",
                            "orb_state": "ABOVE_ORB_HIGH", "or_width_pts": 92.0, "drop_from_30m_high_pts": 14.0,
                            "drop_from_day_high_pts": 14.0, "bounce_from_day_low_pts": 240.0, "runway_to_vwap_pts": -70.0,
                            "late_call_chase": False, "late_put_chase": False,
                        },
                    },
                    "BANKNIFTY": {"ltp": 64400.0, "short_term": {"momentum_5m_pts": 22.0, "momentum_15m_pts": 45.0}},
                    "INDIAVIX": {"ltp": 14.2, "pct_change": -1.5},
                },
                "orderflow": {"NIFTY_CVD": 45000, "delta_nifty_cvd_1m": 3200, "nifty_cvd_zscore": 1.1, "NIFTY_PCR": 1.25},
                "options_data": {"NIFTY_GEX": -45e9, "NIFTY_MAXPAIN": 25800.0},
                "heavyweights_meta": {"hw_momentum_5m_pct": 0.14, "hw_momentum_15m_pct": 0.32},
                "expiry_context": {"dte_nifty": 1.2},
            }
            trend_pb_state["quant_intel"] = compute_institutional_quant_intel(trend_pb_state)
            q_tpb = evaluate_quant_alpha(trend_pb_state, "NIFTY50")
            assert q_tpb["intraday_regime"] == "TREND_UP" and q_tpb["playbook"] == "TREND_PULLBACK_TO_VALUE" and q_tpb["recommended_action"] == "ENTER_CALL", (
                f"QuantAlpha must trigger TREND_PULLBACK_TO_VALUE on RSI=78 pullback in TREND_UP: {q_tpb}"
            )

            # E) Strict ORB Guard, Lunch-Chop Filter, 5m Pullback-Curl Detection & Structural Index Chandelier Exit
            inside_orb_state = copy.deepcopy(trend_pb_state)
            inside_orb_state["indices"]["NIFTY50"]["short_term"]["orb_state"] = "INSIDE_ORB"
            inside_orb_state["indices"]["NIFTY50"]["short_term"]["pullback_curl_signal"] = "BULLISH_PULLBACK_CURL"
            inside_orb_state["indices"]["NIFTY50"]["short_term"]["bars_5m_count"] = 20
            inside_orb_state["quant_intel"] = compute_institutional_quant_intel(inside_orb_state)
            q_in_orb = evaluate_quant_alpha(inside_orb_state, "NIFTY50")
            assert q_in_orb["recommended_action"] == "OBSERVE", f"INSIDE_ORB pullback must stay blocked: {q_in_orb}"

            lunch_chop_state = copy.deepcopy(trend_pb_state)
            lunch_chop_state["indices"]["NIFTY50"]["short_term"]["adx14_5m"] = 19.0
            lunch_chop_state["quant_intel"] = compute_institutional_quant_intel(lunch_chop_state)
            q_lunch = evaluate_quant_alpha(lunch_chop_state, "NIFTY50")
            assert q_lunch["recommended_action"] == "OBSERVE", f"Low-ADX midday lunch chop must stay blocked: {q_lunch}"

            # Build 65 1m bars (13 x 5m): ORB [25700..25740], steady trend up to ~25860, then 5m bar 12 dips near EMA9 & closes 25825,
            # bar 13 reclaims above bar 12 high -> BULLISH_PULLBACK_CURL + suggested_idx_stop_call
            import datetime as _pb_dt
            import pytz as _pb_pytz
            _pb_ist = _pb_pytz.timezone("Asia/Kolkata")
            pb_bars = []
            t_pb0 = int(_pb_ist.localize(_pb_dt.datetime(2026, 12, 8, 9, 15, 0)).timestamp())
            for bi in range(65):
                b5 = bi // 5
                if b5 < 3:
                    op, hi, lo, cl = 25705.0, 25738.0, 25702.0, 25732.0
                elif b5 < 11:
                    base = 25735.0 + (b5 - 3) * 14.0
                    op, hi, lo, cl = base, base + 12.0, base - 4.0, base + 9.0
                elif b5 == 11:
                    # Pullback 5m bar dipping to test EMA9 with prior 5m high 25828
                    op, hi, lo, cl = 25826.0, 25828.0, 25800.0, 25812.0
                else:
                    # Curl reclaim above 25828 while staying within 1.4x ATR of EMA9
                    op, hi, lo, cl = 25814.0, 25835.0, 25812.0, 25833.0
                pb_bars.append({"timestamp": t_pb0 + bi * 60, "open": op, "high": hi, "low": lo, "close": cl, "volume": 12000})
            st_pb = compute_short_term_technicals(
                pb_bars, spot=25833.0, vwap=25775.0, pdh=25730.0, pdl=25640.0,
                prev_close=25700.0, vix_ltp=14.2, is_open=True, session_date="2026-12-08"
            )
            assert st_pb.get("pullback_curl_signal") == "BULLISH_PULLBACK_CURL", f"Expected BULLISH_PULLBACK_CURL, got {st_pb.get('pullback_curl_signal')}"
            assert st_pb.get("suggested_idx_stop_call") and float(st_pb["suggested_idx_stop_call"]) < 25833.0, f"Invalid idx stop: {st_pb.get('suggested_idx_stop_call')}"

            # Spot Chandelier exit (+4.0 ATR runner protection on structural_index_stop)
            ch_positions = {
                "OPT:NIFTY:25750CE": {
                    "net_qty": 65, "avg_price": 160.0, "entry_time": time.time() - 300,
                    "initial_sl_dist": 35.2, "entry_spot": 25850.0, "entry_atr_5m": 15.0,
                    "highest_spot": 25920.0, "lowest_spot": 25845.0, "structural_index_stop": 25825.0,
                }
            }
            await redis_db.set_json("PAPER_POSITIONS", ch_positions)
            await quant_rm.paper_trader.hydrate_from_redis()
            await redis_db.set_json("LTP:OPT:NIFTY:25750CE", {"ltp": 195.0, "bid": 194.5, "ask": 195.5, "timestamp": time.time()})
            ch_state = {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25894.0, "vwap": 25780.0, "short_term": {"atr_5m_pts": 15.0}}},
            }
            await redis_db.set_json("FULL_MARKET_STATE", ch_state)
            ch_exit = await quant_rm._evaluate_position_risk_rules(
                ch_positions, {"is_market_open": True, "square_off_window": False}
            )
            assert ch_exit and "Structural Index Stop" in str(ch_exit.get("reason")), (
                f"Spot Chandelier (+4.0 ATR=60 -> hi 25920 - 24 = 25896) must stop out spot=25894: {ch_exit}"
            )

            # F) VIX/0-DTE/BankNifty Alignment Filters, +2.8 ATR Index BE Rail, & Hedge-First Option Selling Shield
            low_vix_st = copy.deepcopy(trend_pb_state)
            low_vix_st["indices"]["INDIAVIX"]["ltp"] = 11.8
            low_vix_st["quant_intel"] = compute_institutional_quant_intel(low_vix_st)
            assert evaluate_quant_alpha(low_vix_st, "NIFTY50")["recommended_action"] == "OBSERVE", "Low VIX < 13.0 must block TREND_PULLBACK_TO_VALUE"

            hi_vix_mild = copy.deepcopy(trend_pb_state)
            hi_vix_mild["indices"]["INDIAVIX"]["ltp"] = 21.5
            hi_vix_mild["quant_intel"] = compute_institutional_quant_intel(hi_vix_mild)
            assert evaluate_quant_alpha(hi_vix_mild, "NIFTY50")["recommended_action"] == "OBSERVE", "High VIX > 18.5 non-crash must block TREND_PULLBACK_TO_VALUE"

            dte0_st = copy.deepcopy(trend_pb_state)
            dte0_st["expiry_context"]["dte_nifty"] = 0.35
            dte0_st["quant_intel"] = compute_institutional_quant_intel(dte0_st)
            assert evaluate_quant_alpha(dte0_st, "NIFTY50")["recommended_action"] == "OBSERVE", "0-DTE DTE < 0.7 must block TREND_PULLBACK_TO_VALUE"

            bn_div_st = copy.deepcopy(trend_pb_state)
            bn_div_st["indices"]["BANKNIFTY"] = {
                "ltp": 64100.0, "vwap": 64350.0, "spot_eq_vwap": 64350.0,
                "short_term": {"momentum_5m_pts": -18.0, "momentum_15m_pts": -35.0, "ema_cross_5m": "BEARISH"},
            }
            bn_div_st["quant_intel"] = compute_institutional_quant_intel(bn_div_st)
            assert evaluate_quant_alpha(bn_div_st, "NIFTY50")["recommended_action"] == "OBSERVE", "BankNifty below VWAP / bearish EMA must block CALL"

            crash_vix_st = {
                "market_time": "12:15:00",
                "session_context": {"market_time": "12:15:00", "is_market_open": True, "new_entries_allowed": True, "market_session": "MIDDAY_CONSOLIDATION", "minutes_since_open": 180},
                "indices": {
                    "NIFTY50": {
                        "ltp": 25580.0, "vwap": 25740.0, "spot_eq_vwap": 25740.0, "dist_to_vwap": -160.0,
                        "short_term": {
                            "momentum_5m_pts": -26.0, "momentum_15m_pts": -44.0, "ema9_5m": 25605.0, "ema21_5m": 25665.0,
                            "ema9_dist_pts": -25.0, "ema9_slope_pts": -9.0, "ema_cross_5m": "BEARISH", "atr_5m_pts": 28.0,
                            "adx14_5m": 34.0, "rsi14_5m": 24.0, "rsi_divergence": "NONE", "market_structure": "LH_LL_DOWNTREND",
                            "orb_state": "BELOW_ORB_LOW", "or_width_pts": 80.0, "bounce_from_day_low_pts": 5.0,
                            "drop_from_day_high_pts": 260.0, "late_call_chase": False, "late_put_chase": False,
                        },
                    },
                    "BANKNIFTY": {"ltp": 63500.0, "vwap": 64100.0, "spot_eq_vwap": 64100.0, "short_term": {"momentum_5m_pts": -55.0, "momentum_15m_pts": -110.0, "ema_cross_5m": "BEARISH"}},
                    "INDIAVIX": {"ltp": 24.5, "pct_change": 18.0},
                },
                "orderflow": {"NIFTY_CVD": -85000, "delta_nifty_cvd_1m": -6200, "nifty_cvd_zscore": -1.8, "NIFTY_PCR": 0.72},
                "options_data": {"NIFTY_GEX": -90e9, "NIFTY_MAXPAIN": 25700.0},
                "heavyweights_meta": {"hw_momentum_5m_pct": -0.35, "hw_momentum_15m_pct": -0.70},
                "expiry_context": {"dte_nifty": 1.4},
            }
            crash_vix_st["quant_intel"] = compute_institutional_quant_intel(crash_vix_st)
            assert evaluate_quant_alpha(crash_vix_st, "NIFTY50")["recommended_action"] == "ENTER_PUT", "High-VIX crash waterfall override must stay enabled"

            # +2.8 ATR Index BE Rail (moves structural stop -> entry+2 before +4.0 ATR Chandelier)
            be28_positions = {
                "OPT:NIFTY:25750CE": {
                    "net_qty": 65, "avg_price": 160.0, "entry_time": time.time() - 300,
                    "initial_sl_dist": 35.2, "entry_spot": 25850.0, "entry_atr_5m": 15.0,
                    "highest_spot": 25895.0, "lowest_spot": 25848.0, "structural_index_stop": 25825.0,
                }
            }
            await redis_db.set_json("PAPER_POSITIONS", be28_positions)
            await quant_rm.paper_trader.hydrate_from_redis()
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25850.5, "vwap": 25780.0, "short_term": {"atr_5m_pts": 15.0}}},
            })
            be28_exit = await quant_rm._evaluate_position_risk_rules(
                be28_positions, {"is_market_open": True, "square_off_window": False}
            )
            assert be28_exit and "Structural Index Stop" in str(be28_exit.get("reason")), (
                f"+2.8 ATR Index BE rail (hi 25895 -> stop 25852) must stop out spot=25850.5: {be28_exit}"
            )

            # Hedge-First Option Selling Shield verification
            orig_opt_sell = settings.OPTION_SELLING_ENABLED
            orig_spread_cap = settings.SPREAD_MIN_CAPITAL
            orig_enf_hours = quant_rm.enforce_market_hours
            try:
                quant_rm.enforce_market_hours = False
                quant_rm.is_halted = False
                quant_rm.daily_trades_count = 0
                quant_rm.last_trade_closed_time = 0.0
                await redis_db.set_json("PAPER_POSITIONS", {})
                await quant_rm.paper_trader.hydrate_from_redis()

                settings.OPTION_SELLING_ENABLED = False
                dis_sp = {"action": "SELL_PUT", "symbol": "OPT:NIFTY:25700PE", "hedge_symbol": "OPT:NIFTY:25500PE", "confidence": 94, "entry_confidence": 94}
                await quant_rm.process_decision(dis_sp)
                assert "OPTION_SELLING_DISABLED" in dis_sp["risk_controls"]["block_reasons"], f"Expected OPTION_SELLING_DISABLED: {dis_sp}"

                settings.OPTION_SELLING_ENABLED = True
                naked_sp = {"action": "SELL_PUT", "symbol": "OPT:NIFTY:25700PE", "confidence": 94, "entry_confidence": 94}
                await quant_rm.process_decision(naked_sp)
                assert "NAKED_OPTION_SELL_FORBIDDEN" in naked_sp["risk_controls"]["block_reasons"], f"Expected NAKED_OPTION_SELL_FORBIDDEN: {naked_sp}"

                # Without protective wing in book, direct place_order SELL must remain blocked even with allow_hedged_short=True
                await redis_db.set_json("LTP:OPT:NIFTY:25700PE", {"ltp": 65.0, "bid": 64.5, "ask": 65.5, "timestamp": time.time()})
                await redis_db.set_json("LTP:OPT:NIFTY:25500PE", {"ltp": 25.0, "bid": 24.5, "ask": 25.5, "timestamp": time.time()})
                blk_oid, _ = await quant_rm.paper_trader.place_order("OPT:NIFTY:25700PE", 65, "SELL", allow_hedged_short=True)
                assert blk_oid is None, "Naked short in PaperTrader must NEVER bypass hedge check"

                low_cap_sp = {"action": "SELL_PUT", "symbol": "OPT:NIFTY:25700PE", "hedge_symbol": "OPT:NIFTY:25500PE", "net_credit_pts": 40.0, "confidence": 94, "entry_confidence": 94}
                await quant_rm.process_decision(low_cap_sp)
                assert "SPREAD_CAPITAL_INSUFFICIENT" in low_cap_sp["risk_controls"]["block_reasons"], f"Expected SPREAD_CAPITAL_INSUFFICIENT on 50k cap: {low_cap_sp}"

                settings.SPREAD_MIN_CAPITAL = 40000.0
                good_sp = {"action": "SELL_PUT", "symbol": "OPT:NIFTY:25700PE", "hedge_symbol": "OPT:NIFTY:25500PE", "net_credit_pts": 40.0, "confidence": 94, "entry_confidence": 94}
                await quant_rm.process_decision(good_sp)
                assert good_sp["risk_controls"]["execution_authorized"] is True, f"Valid hedged credit spread should pass: {good_sp}"
                assert int((quant_rm.paper_trader.open_positions.get("OPT:NIFTY:25500PE") or {}).get("net_qty") or 0) == 65
                assert int((quant_rm.paper_trader.open_positions.get("OPT:NIFTY:25700PE") or {}).get("net_qty") or 0) == -65

                # While spread is open, 'One Trade At A Time' blocks any additional entry
                quant_rm.daily_trades_count = 0
                second_sp = {"action": "ENTER_CALL", "symbol": "OPT:NIFTY:25900CE", "confidence": 95, "entry_confidence": 95}
                await quant_rm.process_decision(second_sp)
                assert "OPEN_POSITION_ACTIVE" in second_sp["risk_controls"]["block_reasons"], f"Expected OPEN_POSITION_ACTIVE during open spread: {second_sp}"

                # Wing losing -40% alone must NEVER trigger Hard SL when paired short is profitable (net spread positive!)
                await redis_db.set_json("LTP:OPT:NIFTY:25500PE", {"ltp": 15.0, "bid": 14.5, "ask": 15.5, "timestamp": time.time()})
                await redis_db.set_json("LTP:OPT:NIFTY:25700PE", {"ltp": 32.5, "bid": 32.0, "ask": 33.0, "timestamp": time.time()})
                hold_sp = await quant_rm._evaluate_position_risk_rules(
                    dict(quant_rm.paper_trader.open_positions), {"is_market_open": True, "square_off_window": False}
                )
                assert hold_sp is None, f"Profitable spread must keep protective wing intact instead of triggering standalone wing SL: {hold_sp}"

                # Combined spread loss breaching -SPREAD_MAX_LOSS_INR (-1800) must return CLOSE_SPREAD (short-first close)
                await redis_db.set_json("LTP:OPT:NIFTY:25700PE", {"ltp": 120.0, "bid": 119.0, "ask": 121.0, "timestamp": time.time()})
                close_sp = await quant_rm._evaluate_position_risk_rules(
                    dict(quant_rm.paper_trader.open_positions), {"is_market_open": True, "square_off_window": False}
                )
                assert close_sp and close_sp.get("action") == "CLOSE_SPREAD", f"Expected CLOSE_SPREAD stop: {close_sp}"
                await quant_rm.process_decision(close_sp)
                assert not quant_rm.paper_trader.open_positions, "CLOSE_SPREAD must liquidate both short & wing cleanly"
            finally:
                quant_rm.enforce_market_hours = orig_enf_hours
                settings.OPTION_SELLING_ENABLED = orig_opt_sell
                settings.SPREAD_MIN_CAPITAL = orig_spread_cap
                quant_rm.daily_trades_count = 0
                quant_rm.last_trade_closed_time = 0.0
                await redis_db.set_json("PAPER_POSITIONS", {})
                await quant_rm.paper_trader.hydrate_from_redis()

            # G) Prompt / Brain Fast-Track / RiskManager conflict alignment:
            # - Brain fast-track omits 2.2R take_profit when suggested_index_stop is active
            # - RiskManager skips setting take_profit cap on structural Spot Chandelier positions
            # - System prompt strictly mirrors INSIDE_ORB block, VIX 13.0-18.5, 0-DTE guard & long-only policy
            from strategy_engine.brain import StrategyBrain
            ft_brain = StrategyBrain(mode="PAPER")
            ft_brain.fasttrack_enabled = True
            ft_state = {
                "data_sources": {"data_age_seconds": 1.0},
                "macro_embargo": {"embargo_active": False},
                "indices": {"NIFTY50": {"ltp": 25900.0, "short_term": {"atr_5m_pts": 18.0}}},
                "options_data": {"chain": {"NIFTY": {"25800CE": {"ltp": 180.0, "ask": 180.5, "bid": 179.5, "delta": 0.68, "oi": 2500000, "volume": 500000}}}},
                "quant_signal": {
                    "recommended_action": "ENTER_CALL",
                    "signal_confidence": 94,
                    "micro_score": 32.0,
                    "playbook": "TREND_PULLBACK_TO_VALUE",
                    "validated_playbook": False,
                    "suggested_index_stop": 25855.0,
                    "evidence": ["ABOVE_ORB_HIGH", "BULLISH_PULLBACK_CURL"],
                },
            }
            ft_dec = ft_brain._build_quant_fasttrack_decision(ft_state, orb_ctx, None)
            assert ft_dec and "take_profit" not in ft_dec and ft_dec.get("stop_loss"), (
                f"Structural fast-track decision must omit fixed 2.2R take_profit cap: {ft_dec}"
            )
            ft_state_nosl = copy.deepcopy(ft_state)
            del ft_state_nosl["quant_signal"]["suggested_index_stop"]
            ft_dec_nosl = ft_brain._build_quant_fasttrack_decision(ft_state_nosl, orb_ctx, None)
            assert ft_dec_nosl and float(ft_dec_nosl.get("take_profit") or 0) > 0, (
                f"Non-structural fast-track decision should retain take_profit target: {ft_dec_nosl}"
            )

            # Structural entry via RiskManager must ignore fixed AI take_profit even when strike matches so Chandelier runner isn't capped
            await redis_db.set_json("LTP:OPT:NIFTY:25950CE", {"ltp": 190.0, "bid": 189.5, "ask": 190.5, "timestamp": time.time()})
            struct_dec = {
                "action": "ENTER_CALL",
                "symbol": "OPT:NIFTY:25950CE",
                "lots": 1,
                "confidence": 95,
                "entry_confidence": 95,
                "stop_loss": 165.0,
                "take_profit": 225.0,
                "provider": "tokenrouter",
                "_session_ctx": orb_ctx,
                "_vix_ltp": 14.5,
                "_vix_chg_pct": -1.5,
                "_dte": 2.0,
                "_quant_intel": {"vwap_zscore": 1.1},
                "_orderflow": {"delta_nifty_cvd_1m": 4000},
                "_quant_signal": {
                    "playbook": "TREND_PULLBACK_TO_VALUE",
                    "suggested_index_stop": 25855.0,
                },
                "_short_term": {
                    "atr_5m_pts": 18.0,
                    "orb_state": "ABOVE_ORB_HIGH",
                    "adx14_5m": 26.0,
                    "momentum_5m_pts": 15.0,
                    "momentum_15m_pts": 28.0,
                    "ema_cross_5m": "BULLISH",
                    "ema9_5m": 25890.0,
                    "ema21_5m": 25855.0,
                    "market_structure": "HH_HL_UPTREND",
                },
            }
            quant_rm.enforce_market_hours = False
            quant_rm.daily_trades_count = 0
            quant_rm.daily_pnl = 0.0
            quant_rm.consecutive_losses = 0
            quant_rm.is_halted = False
            quant_rm.last_trade_closed_time = 0.0
            try:
                ok_struct = await quant_rm.process_decision(struct_dec)
                assert ok_struct and struct_dec["risk_controls"]["execution_authorized"] is True, (
                    f"Structural entry should execute in PAPER: {struct_dec}"
                )
                pos_struct = (await redis_db.get_json("PAPER_POSITIONS") or {}).get(struct_dec["symbol"]) or {}
                assert float(pos_struct.get("structural_index_stop") or 0.0) == 25855.0 and not pos_struct.get("take_profit"), (
                    f"Structural Spot Chandelier position must NOT be capped by fixed take_profit: {pos_struct}"
                )
            finally:
                quant_rm.enforce_market_hours = orig_enf_hours
                quant_rm.daily_trades_count = 0
                quant_rm.last_trade_closed_time = 0.0
                await redis_db.set_json("PAPER_POSITIONS", {})
                await quant_rm.paper_trader.hydrate_from_redis()

            aligned_prompt = await StateBuilder().get_system_prompt(is_open=True, session_ctx=orb_ctx)
            for req_phrase in ("NEVER enter trends `INSIDE_ORB`", "VIX 13.0-18.5", "dte_nifty >= 0.7", "OPTION_SELLING_ENABLED=false", "remaining_daily_loss_headroom", "call_wall_strike"):
                assert req_phrase in aligned_prompt, f"System prompt missing aligned rule '{req_phrase}'"

            # H) 4-State Market Brain (Candlestick Reversal, Momentum Deceleration, Neutral Box Breakout,
            # FAST Option Chain LB/SB/SC/LU + Wall Exhaustion + 2x Volume Surge) & Dec 14 Anti-Panic / Capital Fixes
            import datetime as _h_dt
            import pytz as _h_pytz
            _h_ist = _h_pytz.timezone("Asia/Kolkata")
            t_h0 = int(_h_ist.localize(_h_dt.datetime(2026, 12, 14, 9, 15, 0)).timestamp())
            # Build 40 x 1m bars (8 x 5m): ORB [25900..25960], strong drop -160 pts across bars 3-4,
            # decelerating small bars 5-6 (exhaustion_ratio <= 0.48), then 5m bar 7 forms a bullish HAMMER!
            rev_hm_bars = []
            for bi in range(40):
                b5 = bi // 5
                if b5 < 3:
                    op, hi, lo, cl = 25950.0, 25958.0, 25905.0, 25920.0
                elif b5 == 3:
                    op, hi, lo, cl = 25920.0, 25922.0, 25835.0, 25840.0
                elif b5 == 4:
                    op, hi, lo, cl = 25840.0, 25842.0, 25770.0, 25775.0
                elif b5 in (5, 6):
                    # Shrinking selling bodies (momentum deceleration!)
                    op, hi, lo, cl = 25775.0, 25782.0, 25762.0, 25772.0 if b5 == 5 else 25770.0
                else:
                    # 5m HAMMER: long lower wick dipping to 25740, small body closing near high 25792
                    min_i = bi % 5
                    if min_i == 0:
                        op, hi, lo, cl = 25786.0, 25790.0, 25765.0, 25770.0
                    elif min_i in (1, 2):
                        op, hi, lo, cl = 25770.0, 25772.0, 25740.0, 25748.0
                    else:
                        op, hi, lo, cl = 25750.0, 25795.0, 25748.0, 25792.0
                rev_hm_bars.append({"timestamp": t_h0 + bi * 60, "open": op, "high": hi, "low": lo, "close": cl, "volume": 10000})
            st_hm = compute_short_term_technicals(
                rev_hm_bars, spot=25792.0, vwap=25865.0, pdh=25980.0, pdl=25730.0,
                prev_close=25940.0, vix_ltp=15.0, is_open=True, session_date="2026-12-14"
            )
            assert st_hm["candle_pattern"] in ("HAMMER", "DRAGONFLY_DOJI", "BULLISH_ENGULFING") and st_hm["candle_bias"] == "BULLISH", (
                f"Expected bullish reversal candle anatomy: {st_hm}"
            )
            assert st_hm["momentum_deceleration"] == "BULL_DECEL_BOTTOM" and st_hm["exhaustion_ratio"] <= 0.48, (
                f"Expected BULL_DECEL_BOTTOM deceleration: {st_hm}"
            )

            # Neutral Box Breakout inside wide morning ORB (e.g. OR [25750..25960] -> tight box [25810..25835] -> breakout 25848)
            box_bars = []
            for bi in range(60):
                b5 = bi // 5
                if b5 < 3:
                    op, hi, lo, cl = 25940.0, 25955.0, 25755.0, 25820.0
                elif b5 < 6:
                    op, hi, lo, cl = 25818.0, 25834.0, 25810.0, 25822.0
                elif b5 < 11:
                    op, hi, lo, cl = 25820.0, 25832.0, 25812.0, 25824.0
                else:
                    op, hi, lo, cl = 25825.0, 25852.0, 25824.0, 25848.0
                box_bars.append({"timestamp": t_h0 + bi * 60, "open": op, "high": hi, "low": lo, "close": cl, "volume": 10000})
            st_box = compute_short_term_technicals(
                box_bars, spot=25848.0, vwap=25820.0, pdh=25960.0, pdl=25740.0,
                prev_close=25880.0, vix_ltp=14.8, is_open=True, session_date="2026-12-14"
            )
            assert st_box["orb_state"] == "INSIDE_ORB" and st_box["neutral_box_active"] is True and st_box["neutral_box_breakout"] == "BULL_BREAKOUT", (
                f"Expected Neutral Box BULL_BREAKOUT inside wide ORB: {st_box}"
            )

            # FAST Option Chain LB/SB/SC/LU + Put Wall Exhaustion + >= 1.8x Strike Volume Surge + FAILED_AUCTION_REVERSAL unlock
            fast_oc_state = {
                "market_time": "12:25:00",
                "session_context": {"market_time": "12:25:00", "is_market_open": True, "new_entries_allowed": True, "market_session": "MIDDAY_CONSOLIDATION", "minutes_since_open": 190},
                "indices": {
                    "NIFTY50": {
                        "ltp": 25810.0, "vwap": 25855.0, "spot_eq_vwap": 25855.0, "dist_to_vwap": -45.0,
                        "short_term": {
                            "momentum_5m_pts": 18.0, "momentum_15m_pts": 16.0, "ema9_5m": 25798.0, "ema21_5m": 25825.0,
                            "ema9_dist_pts": 12.0, "ema_cross_5m": "BEARISH", "atr_5m_pts": 18.0, "adx14_5m": 22.0,
                            "rsi14_5m": 46.0, "rsi_divergence": "NONE", "market_structure": "BULLISH_CHOCH",
                            "orb_state": "BELOW_ORB_LOW", "bounce_from_30m_low_pts": 48.0, "bounce_from_day_low_pts": 148.0,
                            "drop_from_day_high_pts": 165.0, "late_call_chase": False, "late_put_chase": False,
                            "candle_pattern": "HAMMER", "candle_bias": "BULLISH",
                            "momentum_deceleration": "BULL_DECEL_BOTTOM", "exhaustion_ratio": 0.30,
                        },
                    },
                    "BANKNIFTY": {"ltp": 64250.0, "vwap": 64320.0, "spot_eq_vwap": 64320.0, "short_term": {"momentum_5m_pts": 35.0, "momentum_15m_pts": 30.0, "ema_cross_5m": "BEARISH"}},
                    "INDIAVIX": {"ltp": 14.9, "pct_change": -0.8},
                },
                "orderflow": {"NIFTY_CVD": 20000, "delta_nifty_cvd_1m": 4200, "NIFTY_PCR": 1.15},
                "options_data": {
                    "NIFTY_GEX": -45e9, "NIFTY_MAXPAIN": 25850.0,
                    "NIFTY_CE_OI_SHIFT_15M": -900_000, "NIFTY_PE_OI_SHIFT_15M": 1_800_000,
                    "chain": {
                        "NIFTY": {
                            "25750CE": {"ltp": 145.0, "delta_ltp_1m": 6.5, "oi": 1_000_000, "delta_oi": 120_000, "delta_volume": 40_000, "volume": 400_000},
                            "25750PE": {"ltp": 55.0, "delta_ltp_1m": -5.0, "oi": 9_500_000, "delta_oi": -200_000, "delta_volume": 50_000, "volume": 500_000},
                            "25800CE": {"ltp": 112.0, "delta_ltp_1m": 8.0, "oi": 2_200_000, "delta_oi": 250_000, "delta_volume": 120_000, "volume": 900_000},
                            "25800PE": {"ltp": 82.0, "delta_ltp_1m": -7.2, "oi": 5_000_000, "delta_oi": -350_000, "delta_volume": 55_000, "volume": 450_000},
                            "25850CE": {"ltp": 84.0, "delta_ltp_1m": 5.0, "oi": 4_100_000, "delta_oi": -100_000, "delta_volume": 45_000, "volume": 380_000},
                            "25850PE": {"ltp": 110.0, "delta_ltp_1m": -4.0, "oi": 1_900_000, "delta_oi": -50_000, "delta_volume": 35_000, "volume": 300_000},
                            "25950CE": {"ltp": 40.0, "delta_ltp_1m": 2.0, "oi": 8_500_000, "delta_oi": 400_000, "delta_volume": 30_000, "volume": 250_000},
                        }
                    },
                },
                "heavyweights_meta": {"hw_momentum_5m_pct": 0.20, "hw_momentum_15m_pct": 0.18},
                "expiry_context": {"dte_nifty": 1.5},
            }
            fast_oc_state["quant_intel"] = compute_institutional_quant_intel(fast_oc_state)
            qi_oc = fast_oc_state["quant_intel"]
            assert qi_oc["put_wall_strike"] == 25750 and qi_oc["call_wall_strike"] == 25950, f"Bad walls: {qi_oc}"
            assert qi_oc["atm_ce_trend"] == "LB" and qi_oc["atm_pe_trend"] == "LU", f"Bad quadrants: {qi_oc}"
            assert qi_oc["strike_vol_surge_ratio"] >= 1.8 and qi_oc["premium_exhaustion_signal"] == "PUT_EXHAUSTION_BOTTOM", f"Bad OC surge/exhaust: {qi_oc}"
            q_rev_oc = evaluate_quant_alpha(fast_oc_state, "NIFTY50")
            assert q_rev_oc["market_phase"] == "REVERSAL_WATCH_BOTTOM" and q_rev_oc["playbook"] == "FAILED_AUCTION_REVERSAL" and q_rev_oc["recommended_action"] == "ENTER_CALL", (
                f"Expected Hammer+Decel+PutExhaustion to unlock FAILED_AUCTION_REVERSAL ENTER_CALL: {q_rev_oc}"
            )

            # Neutral Box Breakout unlocks CONSOLIDATION_EXPANSION_BREAKOUT inside INSIDE_ORB, while extended -1.2 ATR flush is blocked
            nbox_state = copy.deepcopy(trend_pb_state)
            nbox_state["market_time"] = "10:35:00"
            nbox_state["session_context"] = {"market_time": "10:35:00", "is_market_open": True, "new_entries_allowed": True, "market_session": "MORNING_TREND", "minutes_since_open": 80}
            nbox_state["indices"]["NIFTY50"]["short_term"].update({
                "orb_state": "INSIDE_ORB", "neutral_box_active": True, "neutral_box_breakout": "BULL_BREAKOUT",
                "consolidation_breakout": "BULLISH_CONSOL_BREAKOUT", "pullback_curl_signal": "", "bars_5m_count": 20,
            })
            nbox_state["quant_intel"] = dict(qi_oc, oi_unwind_signal="NONE", ce_oi_shift_15m=0, pe_oi_shift_15m=0, oi_flow_bias="BALANCED_FLOW", premium_exhaustion_signal="NONE")
            q_nbox = evaluate_quant_alpha(nbox_state, "NIFTY50")
            assert q_nbox["playbook"] == "CONSOLIDATION_EXPANSION_BREAKOUT" and q_nbox["recommended_action"] == "ENTER_CALL", (
                f"Neutral Box Breakout should trigger CONSOLIDATION_EXPANSION_BREAKOUT inside wide ORB: {q_nbox}"
            )
            flush_put_st = copy.deepcopy(trend_pb_state)
            flush_put_st["indices"]["NIFTY50"].update({"ltp": 25660.0, "vwap": 25790.0, "spot_eq_vwap": 25790.0, "dist_to_vwap": -130.0})
            flush_put_st["indices"]["NIFTY50"]["short_term"].update({
                "orb_state": "BELOW_ORB_LOW", "ema9_5m": 25690.0, "ema21_5m": 25735.0, "ema9_dist_pts": -30.0,
                "ema_cross_5m": "BEARISH", "atr_5m_pts": 20.0, "momentum_5m_pts": -24.0, "momentum_15m_pts": -40.0,
                "pullback_curl_signal": "BEARISH_PULLBACK_CURL", "bars_5m_count": 20, "market_structure": "LH_LL_DOWNTREND",
            })
            flush_put_st["indices"]["BANKNIFTY"] = {"ltp": 63900.0, "vwap": 64200.0, "spot_eq_vwap": 64200.0, "short_term": {"momentum_5m_pts": -30.0, "momentum_15m_pts": -60.0, "ema_cross_5m": "BEARISH"}}
            flush_put_st["orderflow"] = {"NIFTY_CVD": -50000, "delta_nifty_cvd_1m": -4000, "NIFTY_PCR": 0.78}
            flush_put_st["quant_intel"] = compute_institutional_quant_intel(flush_put_st)
            q_flush = evaluate_quant_alpha(flush_put_st, "NIFTY50")
            assert q_flush["playbook"] != "TREND_PULLBACK_TO_VALUE", f"Overextended -1.30 ATR flush must NOT fire TREND_PULLBACK_TO_VALUE: {q_flush}"

            # Dec 14 Guardrails: 1) Monthly ₹930 BankNifty rejected on ₹50k balance, 2) STRUCTURAL_STOP_INTACT blocks -0.3R LLM panic EXIT, 3) CHOP_SHIELD 65%
            await redis_db.set_json("SYSTEM_SETTINGS:PAPER_FUNDS", 50000.0)
            from core.database import set_setting as _set_db_setting
            _set_db_setting("PAPER_FUNDS", "50000")
            bn_hi_dte_dec = {
                "action": "ENTER_PUT", "symbol": "OPT:BANKNIFTY:64400PE", "lots": 1, "confidence": 95, "entry_confidence": 95,
                "provider": "quant_alpha_fasttrack", "_session_ctx": orb_ctx, "_dte": 15.0, "_vix_ltp": 15.0, "_vix_chg_pct": -0.5,
                "_quant_intel": {"vwap_zscore": -1.1}, "_orderflow": {"delta_banknifty_cvd_1m": -5000},
                "_short_term": {"atr_5m_pts": 65.0, "orb_state": "BELOW_ORB_LOW", "adx14_5m": 25.0, "momentum_5m_pts": -35.0, "momentum_15m_pts": -65.0, "ema_cross_5m": "BEARISH", "ema9_dist_pts": -20.0, "market_structure": "LH_LL_DOWNTREND"},
            }
            await redis_db.set_json("LTP:OPT:BANKNIFTY:64400PE", {"ltp": 930.0, "bid": 929.0, "ask": 931.0, "timestamp": time.time()})
            await redis_db.set_json("LTP:INDEX:NIFTYBANK", {"ltp": 64250.0, "timestamp": time.time()})
            quant_rm.enforce_market_hours = False
            quant_rm.is_halted = False
            quant_rm.consecutive_losses = 0
            quant_rm.daily_pnl = 0.0
            quant_rm.last_trade_closed_time = 0.0
            await quant_rm.process_decision(bn_hi_dte_dec)
            assert bn_hi_dte_dec["risk_controls"]["execution_authorized"] is False and any("MONTHLY_CONTRACT_CAPITAL_RISK" in r for r in bn_hi_dte_dec["risk_controls"]["block_reasons"]), (
                f"Oversized 15-DTE ₹930 BankNifty lot must be rejected on ₹50k account: {bn_hi_dte_dec['risk_controls']}"
            )
            # Structural Stop Intact blocks premature LLM EXIT at -0.30R while spot stays clear of stop and VWAP
            st_pos_guard = {
                "OPT:NIFTY:26000PE": {
                    "net_qty": 65, "avg_price": 180.0, "entry_time": time.time() - 900,
                    "initial_sl_dist": 25.0, "structural_index_stop": 25910.0,
                }
            }
            await redis_db.set_json("PAPER_POSITIONS", st_pos_guard)
            await quant_rm.paper_trader.hydrate_from_redis()
            await redis_db.set_json("LTP:OPT:NIFTY:26000PE", {"ltp": 172.5, "bid": 172.0, "ask": 173.0, "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {
                "indices": {"NIFTY50": {"ltp": 25820.0, "vwap": 25880.0, "spot_eq_vwap": 25880.0}},
                "quant_signal": {"reversal_detected": "NONE"},
            })
            panic_exit_dec = {"action": "EXIT", "symbol": "OPT:NIFTY:26000PE", "confidence": 42, "provider": "tokenrouter", "_session_ctx": orb_ctx}
            settings.AI_EXIT_ENABLED = True
            try:
                await quant_rm.process_decision(panic_exit_dec)
            finally:
                settings.AI_EXIT_ENABLED = orig_ai_exit_flag
            assert panic_exit_dec["risk_controls"]["execution_authorized"] is False and "STRUCTURAL_STOP_INTACT" in panic_exit_dec["risk_controls"]["block_reasons"], (
                f"Panic -0.30R LLM EXIT must be blocked while spot 25820 < stop 25910 & VWAP 25880: {panic_exit_dec['risk_controls']}"
            )
            await redis_db.set_json("PAPER_POSITIONS", {})
            await quant_rm.paper_trader.hydrate_from_redis()
            quant_rm.consecutive_losses = 3
            quant_rm.daily_pnl = -2800.0
            quant_rm.is_halted = False
            await quant_rm._update_pnl_state()
            assert quant_rm.is_halted is False and quant_rm.cooldown_source == "CHOP_LOSS_COOLDOWN", (
                f"CHOP_SHIELD 65% must NOT halt at -₹2800 (56% of ₹5000): halted={quant_rm.is_halted}, src={quant_rm.cooldown_source}"
            )

            # I) YES SECURITIES Option Risk Hardening Verification:
            # 1. Percentage-normalized Theta Stagnation & Bleed Exit (fixes ₹900+ BankNifty dead-band)
            bn_theta = RiskManager.should_exit_theta_stagnation(930.0, 920.0, 934.0, 916.0, 950.0, structural_index_stop=0.0)
            assert bn_theta and "Theta Protection" in bn_theta, f"₹930 BankNifty 18pt chop over 15m must trigger Theta Protection: {bn_theta}"
            bn_trend = RiskManager.should_exit_theta_stagnation(930.0, 975.0, 980.0, 925.0, 950.0, structural_index_stop=0.0)
            assert bn_trend is None, f"Healthy trending BankNifty must NOT exit on Theta Protection: {bn_trend}"
            st_bleed_skip = RiskManager.should_exit_theta_stagnation(180.0, 170.0, 182.0, 169.0, 1250.0, structural_index_stop=25900.0)
            assert st_bleed_skip is None, f"Structural Spot Chandelier trades must wait for index stop instead of 20m bleed cut: {st_bleed_skip}"
            ai_bleed_cut = RiskManager.should_exit_theta_stagnation(180.0, 170.0, 182.0, 169.0, 1250.0, structural_index_stop=0.0)
            assert ai_bleed_cut and "Theta Decay Bleed Exit" in ai_bleed_cut, f"Non-structural >20m -5.5% bleed must trigger Theta Bleed Cut: {ai_bleed_cut}"

            # 2. Structural disaster SL scaling & Groww anti-gap SL buffer
            assert RiskManager.structural_disaster_sl_pts(190.0) == 41.80
            assert RiskManager.structural_disaster_sl_pts(930.0) == 148.80
            from execution_engine.groww_router import GrowwRouter as _GRCheck
            assert _GRCheck._sl_limit_price(200.0, side="SELL", tick_size=0.05) == 184.0
            assert _GRCheck._sl_limit_price(30.0, side="SELL", tick_size=0.05) == 27.0

            # 3. Pre-trade R:R floor, OI-wall runway check, and daily loss headroom guard
            rr_bad = RiskManager.validate_pretrade_rr_and_runway(
                raw_action="ENTER_CALL", est_px=190.0, est_sl_pts=25.0, ai_sl_val=165.0, ai_tp_val=210.0,
                ai_strike_matched=True, has_struct_stop=False, has_validated_sig=False, min_rr=1.4,
                spot_now=25900.0, atr_entry=18.0, idx_scale=1.0, qi={"call_wall": 26100.0}, squeeze_unwind_ok=False,
            )
            assert rr_bad and "POOR_RISK_REWARD_RATIO" in rr_bad, f"0.8R target must be rejected: {rr_bad}"
            oi_bad = RiskManager.validate_pretrade_rr_and_runway(
                raw_action="ENTER_CALL", est_px=190.0, est_sl_pts=20.0, ai_sl_val=170.0, ai_tp_val=230.0,
                ai_strike_matched=True, has_struct_stop=False, has_validated_sig=False, min_rr=1.4,
                spot_now=25990.0, atr_entry=18.0, idx_scale=1.0, qi={"call_wall_strike": 26000.0, "oi_unwind_signal": ""}, squeeze_unwind_ok=False,
            )
            assert oi_bad and "OI_WALL_RUNWAY_CAPPED" in oi_bad, f"Buying 10pt below intact CE wall_strike must be blocked: {oi_bad}"

            # BankNifty index isolation: NIFTY LONG_GAMMA_PIN / call_wall_strike must never leak onto BANKNIFTY
            bn_isolated_st = {
                "indices": {
                    "NIFTY50": {"ltp": 25990.0, "short_term": {"atr_5m_pts": 18.0}},
                    "BANKNIFTY": {
                        "ltp": 64500.0, "spot_eq_vwap": 64300.0, "dist_to_vwap": 200.0,
                        "short_term": {
                            "atr_5m_pts": 55.0, "orb_state": "ABOVE_ORB_HIGH", "ema_cross_5m": "BULLISH",
                            "market_structure": "HH_HL_UPTREND", "momentum_5m_pts": 45.0, "momentum_15m_pts": 95.0,
                            "adx14_5m": 28.0, "ema9_5m": 64470.0, "ema9_dist_pts": 30.0, "pullback_curl_signal": "BULLISH_PULLBACK_CURL", "bars_5m_count": 20,
                        },
                    },
                },
                "orderflow": {"delta_banknifty_cvd_1m": 3200},
                "quant_intel": {"gamma_regime": "LONG_GAMMA_PIN", "pin_risk": "HIGH", "seller_trap_risk": "HIGH_CALL_WRITER_CAP", "call_wall_strike": 26000.0},
            }
            q_bn_iso = evaluate_quant_alpha(bn_isolated_st, "BANKNIFTY")
            assert q_bn_iso["intraday_regime"] != "EXPIRY_PIN" and q_bn_iso["recommended_action"] == "ENTER_CALL", (
                f"NIFTY EXPIRY_PIN/seller_trap must not leak onto BANKNIFTY signal: {q_bn_iso}"
            )
            bn_veto_leak = await quant_rm._check_anti_late_chase("ENTER_CALL", "OPT:BANKNIFTY:64400CE", {
                "confidence": 95, "_session_ctx": orb_ctx, "_vix_ltp": 14.5, "_vix_chg_pct": 0.0,
                "_short_term": bn_isolated_st["indices"]["BANKNIFTY"]["short_term"],
                "_quant_intel": bn_isolated_st["quant_intel"],
                "_orderflow": bn_isolated_st["orderflow"],
            }, False)
            assert bn_veto_leak is None, f"NIFTY pin/seller_trap must not veto valid BANKNIFTY entry: {bn_veto_leak}"

            exec_synced = await quant_rm.sync_execution_state()
            assert "remaining_daily_loss_headroom" in exec_synced and float(exec_synced.get("min_pretrade_rr") or 0) >= 1.4, (
                f"sync_execution_state missing headroom/min_pretrade_rr: {exec_synced}"
            )

            quant_rm.consecutive_losses = 0
            quant_rm.daily_pnl = -4200.0
            quant_rm.is_halted = False
            quant_rm.last_trade_closed_time = 0.0
            await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 190.0, "bid": 189.5, "ask": 190.5, "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {"indices": {"NIFTY50": {"ltp": 25920.0, "short_term": {"atr_5m_pts": 18.0}}}})
            hd_dec = {
                "action": "ENTER_CALL", "symbol": "OPT:NIFTY:25850CE", "lots": 1, "confidence": 95, "entry_confidence": 95,
                "stop_loss": 168.0, "take_profit": 230.0, "provider": "tokenrouter", "_session_ctx": orb_ctx,
                "_vix_ltp": 14.5, "_vix_chg_pct": -0.5, "_dte": 2.0, "_quant_intel": {"vwap_zscore": 0.9},
                "_orderflow": {"delta_nifty_cvd_1m": 3500},
                "_short_term": {"atr_5m_pts": 18.0, "orb_state": "ABOVE_ORB_HIGH", "adx14_5m": 24.0, "momentum_5m_pts": 18.0, "momentum_15m_pts": 26.0, "ema_cross_5m": "BULLISH", "ema9_5m": 25910.0, "ema21_5m": 25890.0, "market_structure": "HH_HL_UPTREND"},
            }
            await quant_rm.process_decision(hd_dec)
            assert hd_dec["risk_controls"]["execution_authorized"] is False and "DAILY_RISK_HEADROOM_EXCEEDED" in hd_dec["risk_controls"]["block_reasons"], (
                f"Opening a ₹1600-risk trade with only ₹800 remaining daily headroom must be blocked: {hd_dec['risk_controls']}"
            )
            quant_rm.enforce_market_hours = orig_enf_hours
            quant_rm.consecutive_losses = 0
            quant_rm.daily_pnl = 0.0
            quant_rm.is_halted = False

            # Regression test: execute StrategyBrain.start() open-market branch once so undefined names like `execution_state` fail CI immediately
            import strategy_engine.brain as brain_mod
            orig_win_fn = brain_mod.get_active_market_window_status
            orig_brain_err = brain_mod.logger.error
            brain_open = brain_mod.StrategyBrain(mode="PAPER")
            brain_open.risk_manager = quant_rm
            captured_avail_cap = []
            brain_errors = []
            orig_ft_fn = brain_open._build_quant_fasttrack_decision
            orig_sync_fn = quant_rm.sync_execution_state

            def _spy_ft(state_dict, session_ctx, server_factor_audit, avail_capital=None):
                captured_avail_cap.append(avail_capital)
                return orig_ft_fn(state_dict, session_ctx, server_factor_audit, avail_capital=avail_capital)

            async def _spy_sync():
                return await orig_sync_fn()

            async def _fake_state():
                return {
                    "session_context": {
                        "is_market_open": True,
                        "market_session": "MORNING_TREND",
                        "trade_date": "2026-12-15",
                        "new_entries_allowed": True,
                    },
                    "analysis_window": None,
                    "indices": {
                        "NIFTY50": {"ltp": 25950.0, "short_term": {"atr_5m_pts": 18.0, "momentum_5m_pts": 2.0, "orb_state": "INSIDE_ORB"}},
                        "BANKNIFTY": {"ltp": 64200.0, "short_term": {"atr_5m_pts": 50.0, "momentum_5m_pts": 5.0, "orb_state": "INSIDE_ORB"}},
                    },
                    "options_data": {"chain": {}},
                    "orderflow": {},
                    "quant_intel": {},
                    "portfolio": {},
                }

            async def _fake_prompt(is_open=True, analysis_window=None, session_ctx=None):
                return "TEST_SYSTEM_PROMPT"

            async def _fake_pub_status():
                return None

            async def _fake_mon():
                try:
                    await asyncio.sleep(10.0)
                except asyncio.CancelledError:
                    return

            async def _fake_init():
                return True

            async def _fake_llm(*args, **kwargs):
                brain_open.is_running = False
                return {
                    "decision_id": "DEC_OPEN_REGRESS",
                    "action": "OBSERVE",
                    "direction": "NEUTRAL",
                    "setup": "NONE",
                    "symbol": "",
                    "lots": 0,
                    "confidence": 0,
                    "direction_confidence": 0,
                    "setup_confidence": 0,
                    "entry_confidence": 0,
                    "reason": "Open-market StrategyBrain loop regression check OK",
                    "provider": "test",
                    "timestamp": "2026-12-15T10:00:00+05:30",
                }

            def _capture_err(msg, *args, **kwargs):
                brain_errors.append(str(msg))
                return orig_brain_err(msg, *args, **kwargs)

            orig_rm_init = quant_rm.initialize
            orig_rm_mon = quant_rm.monitor_open_positions
            try:
                brain_mod.get_active_market_window_status = lambda: (True, 0.0)
                brain_mod.logger.error = _capture_err
                brain_open._build_quant_fasttrack_decision = _spy_ft
                brain_open.state_builder.build_market_state_dict = _fake_state
                brain_open.state_builder.get_system_prompt = _fake_prompt
                brain_open.llm_client.publish_status = _fake_pub_status
                brain_open.llm_client.get_decision = _fake_llm
                quant_rm.sync_execution_state = _spy_sync
                quant_rm.initialize = _fake_init
                quant_rm.monitor_open_positions = _fake_mon
                await asyncio.wait_for(brain_open.start(), timeout=5.0)
                await brain_open.stop()
            finally:
                brain_mod.get_active_market_window_status = orig_win_fn
                brain_mod.logger.error = orig_brain_err
                quant_rm.sync_execution_state = orig_sync_fn
                quant_rm.initialize = orig_rm_init
                quant_rm.monitor_open_positions = orig_rm_mon

            assert not brain_errors, f"StrategyBrain.start() must complete open-market loop without errors, got: {brain_errors}"
            assert len(captured_avail_cap) == 1 and captured_avail_cap[0] is not None and float(captured_avail_cap[0]) > 0, (
                f"Expected open-market fast-track check with live capital_available, got: {captured_avail_cap}"
            )
            open_dec = await redis_db.get_json("DECISION:LATEST")
            assert (open_dec or {}).get("decision_id") == "DEC_OPEN_REGRESS", f"Expected persisted open-market decision, got: {open_dec}"

            # J) Dec 15 Forensics Fixes:
            # 1) Default AI_EXIT_ENABLED=false stops LLM panic EXITs in _enforce_contract1, _merge_consensus, & RiskManager while server handles SL/TP/TSL
            orig_ai_exit_j = settings.AI_EXIT_ENABLED
            try:
                settings.AI_EXIT_ENABLED = False
                assert build_ai_trading_policy("PAPER")["ai_exit_enabled"] is False
                sys_prompt_no_exit = await StateBuilder().get_system_prompt(is_open=True, session_ctx=orb_ctx)
                assert "never EXIT" in sys_prompt_no_exit and "1s risk engine" in sys_prompt_no_exit, sys_prompt_no_exit
                c1_no_exit = LLMClient()._enforce_contract1(
                    {"action": "EXIT", "symbol": "OPT:NIFTY:26050PE", "confidence": 42, "timestamp": "2026-12-15T13:54:00+05:30", "reason": "Panic EXIT"},
                    session_ctx=orb_ctx,
                    has_open_position=True,
                    position_age_seconds=65.0,
                    authoritative_server_stamp=True,
                )
                assert c1_no_exit["action"] == "HOLD" and "AI_EXIT_DISABLED:SYSTEM_SL_TP_ACTIVE" in c1_no_exit["risk_controls"]["block_reasons"], c1_no_exit
                assert not str(c1_no_exit["timestamp"]).startswith("2026-12-15T13:54:00"), f"Server clock must override hallucinated LLM timestamp: {c1_no_exit['timestamp']}"
                merged_no_exit = LLMClient()._merge_consensus(
                    [{"action": "HOLD", "symbol": "OPT:NIFTY:26050PE", "confidence": 60, "provider": "groq"}, {"action": "EXIT", "symbol": "OPT:NIFTY:26050PE", "confidence": 42, "provider": "tokenrouter"}],
                    session_ctx=orb_ctx, has_open_position=True, authoritative_server_stamp=True,
                )
                assert merged_no_exit["action"] == "HOLD", f"With AI_EXIT_ENABLED=false, EXIT votes must stay HOLD: {merged_no_exit}"

                dec15_rm = RiskManager(mode="PAPER")
                dec15_rm.enforce_market_hours = False
                dec15_rm.is_halted = False
                dec15_rm._stopped = False

                await redis_db.set_json("PAPER_POSITIONS", {
                    "OPT:NIFTY:26050PE": {
                        "net_qty": 65, "avg_price": 100.42, "initial_sl_dist": 18.0, "entry_time": time.time() - 106.0,
                        "entry_spot": 25947.5, "structural_index_stop": 25986.96, "highest_price": 102.0, "lowest_price": 92.88,
                    }
                })
                await dec15_rm.paper_trader.hydrate_from_redis()
                await redis_db.set_json("LTP:OPT:NIFTY:26050PE", {"ltp": 93.5, "bid": 93.2, "ask": 93.8, "timestamp": time.time()})
                await redis_db.set_json("FULL_MARKET_STATE", {
                    "data_sources": {"last_poll_ts": time.time()},
                    "indices": {"NIFTY50": {"ltp": 25954.3, "spot_eq_vwap": 25914.4, "vwap": 25914.4, "short_term": {"atr_5m_pts": 18.0}}},
                    "quant_signal": {"reversal_detected": "NONE"},
                })
                blk_llm_exit = {"action": "EXIT", "symbol": "OPT:NIFTY:26050PE", "confidence": 42, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await dec15_rm.process_decision(blk_llm_exit)
                assert "OPT:NIFTY:26050PE" in (await redis_db.get_json("PAPER_POSITIONS") or {}) and "AI_EXIT_DISABLED:SYSTEM_SL_TP_ACTIVE" in blk_llm_exit["risk_controls"]["block_reasons"], blk_llm_exit

                # 2) Even if AI_EXIT_ENABLED=True: (a) <180s direct 42% EXIT is blocked by MIN_HOLD_TIME_ACTIVE, (b) post-180s counter-VWAP top-fade PUT stays protected by Chandelier Guard!
                settings.AI_EXIT_ENABLED = True
                blk_106s = {"action": "EXIT", "symbol": "OPT:NIFTY:26050PE", "confidence": 42, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await dec15_rm.process_decision(blk_106s)
                assert any("MIN_HOLD_TIME_ACTIVE" in b for b in blk_106s["risk_controls"]["block_reasons"]), blk_106s

                await redis_db.set_json("PAPER_POSITIONS", {
                    "OPT:NIFTY:26050PE": {
                        "net_qty": 65, "avg_price": 100.42, "initial_sl_dist": 18.0, "entry_time": time.time() - 240.0,
                        "entry_spot": 25947.5, "structural_index_stop": 25986.96, "highest_price": 102.0, "lowest_price": 92.88,
                    }
                })
                await dec15_rm.paper_trader.hydrate_from_redis()
                blk_rev_chand = {"action": "EXIT", "symbol": "OPT:NIFTY:26050PE", "confidence": 42, "provider": "tokenrouter", "_session_ctx": orb_ctx}
                await dec15_rm.process_decision(blk_rev_chand)
                assert "STRUCTURAL_STOP_INTACT" in blk_rev_chand["risk_controls"]["block_reasons"], f"Counter-VWAP PUT above VWAP must stay protected under structural_index_stop: {blk_rev_chand['risk_controls']}"
            finally:
                settings.AI_EXIT_ENABLED = orig_ai_exit_j

            # 3) Universal +₹1,000+ (+1.1R) BE Cost-Lock protects structural_index_stop > 0 trades from turning green -> red
            be_struct_pos = {
                "OPT:NIFTY:26050PE": {
                    "net_qty": 65, "avg_price": 125.0, "initial_sl_dist": 18.0, "entry_time": time.time() - 240.0,
                    "entry_spot": 25930.0, "entry_atr_5m": 18.0, "structural_index_stop": 25980.0,
                    "highest_price": 144.0, "lowest_price": 124.0,
                }
            }
            await redis_db.set_json("PAPER_POSITIONS", be_struct_pos)
            await dec15_rm.paper_trader.hydrate_from_redis()
            await redis_db.set_json("LTP:OPT:NIFTY:26050PE", {"ltp": 129.0, "bid": 128.8, "ask": 129.2, "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25925.0, "spot_eq_vwap": 25915.0, "short_term": {"atr_5m_pts": 18.0}}},
            })
            be_struct_exit = await dec15_rm._evaluate_position_risk_rules(be_struct_pos, {"is_market_open": True, "square_off_window": False})
            assert be_struct_exit and "Breakeven Cost-Lock" in str(be_struct_exit.get("reason")), f"+₹1,235 structural trade must exit at BE+fees instead of turning red: {be_struct_exit}"

            # 4) Dynamic TP Ratchet automatically extends TP + locks profit when spot momentum is running cleanly
            dyn_tp_pos = {
                "OPT:NIFTY:25850CE": {
                    "net_qty": 65, "avg_price": 150.0, "initial_sl_dist": 20.0, "entry_time": time.time() - 240.0,
                    "stop_loss": 130.0, "take_profit": 180.0, "highest_price": 176.5, "lowest_price": 149.0,
                }
            }
            await redis_db.set_json("PAPER_POSITIONS", dyn_tp_pos)
            await dec15_rm.paper_trader.hydrate_from_redis()
            await redis_db.set_json("LTP:OPT:NIFTY:25850CE", {"ltp": 176.5, "bid": 176.2, "ask": 176.8, "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25950.0, "short_term": {"atr_5m_pts": 18.0, "ema9_5m": 25930.0, "momentum_5m_pts": 15.0, "momentum_15m_pts": 22.0}}},
            })
            dyn_tp_res = await dec15_rm._evaluate_position_risk_rules(dyn_tp_pos, {"is_market_open": True, "square_off_window": False})
            assert dyn_tp_res is None and float(dyn_tp_pos["OPT:NIFTY:25850CE"]["take_profit"]) > 180.0 and float(dyn_tp_pos["OPT:NIFTY:25850CE"]["trailing_sl"]) >= 169.0, (
                f"Approaching TP with strong trend momentum must extend TP and raise trailing SL: {dyn_tp_pos}"
            )

            # 5) QuantAlpha 0-DTE chop guard keeps Dec 15 13:47 INSIDE_ORB & 14:36 low-ADX SQUEEZE in OBSERVE
            dec15_sq_chop = copy.deepcopy(trend_pb_state)
            dec15_sq_chop["market_time"] = "14:36:57"
            dec15_sq_chop["session_context"] = {"market_time": "14:36:57", "is_market_open": True, "new_entries_allowed": True, "market_session": "AFTERNOON_SESSION", "minutes_since_open": 321}
            dec15_sq_chop["expiry_context"] = {"dte_nifty": 0.044}
            dec15_sq_chop["indices"]["NIFTY50"]["short_term"].update({"orb_state": "INSIDE_ORB", "adx14_5m": 13.6, "momentum_5m_pts": 10.85, "momentum_15m_pts": 20.25})
            dec15_sq_chop["orderflow"] = {"delta_nifty_cvd_1m": 2262}
            dec15_sq_chop["quant_intel"] = dict(compute_institutional_quant_intel(dec15_sq_chop), oi_unwind_signal="CALL_WRITERS_UNWINDING")
            assert evaluate_quant_alpha(dec15_sq_chop, "NIFTY50")["recommended_action"] == "OBSERVE", "0-DTE ADX=13.6 squeeze chop must stay OBSERVE"

            # 6) Candle accuracy & chart target updates (regular 09:15..15:29 filter, live I1 merge, Spot-stop validation)
            ist_tz_c = IST
            ts_0907 = int(ist_tz_c.localize(_dt.datetime(2026, 12, 15, 9, 7, 0)).timestamp())
            ts_0915 = int(ist_tz_c.localize(_dt.datetime(2026, 12, 15, 9, 15, 0)).timestamp())
            ts_0916 = ts_0915 + 60
            ts_1530 = int(ist_tz_c.localize(_dt.datetime(2026, 12, 15, 15, 30, 0)).timestamp())
            resamp_clean = lmp.resample_ohlc_bars([
                {"timestamp": ts_0907, "open": 25800.0, "high": 25850.0, "low": 25790.0, "close": 25810.0, "volume": 10},
                {"timestamp": ts_0915, "open": 25950.0, "high": 25960.0, "low": 25940.0, "close": 25955.0, "volume": 100},
                {"timestamp": ts_0916, "open": 25955.0, "high": 25965.0, "low": 25952.0, "close": 25962.0, "volume": 120},
                {"timestamp": ts_1530, "open": 25885.0, "high": 25885.0, "low": 25885.0, "close": 25885.0, "volume": 50},
            ], 5)
            assert len(resamp_clean) == 1 and resamp_clean[0]["timestamp"] == ts_0915 and resamp_clean[0]["open"] == 25950.0 and resamp_clean[0]["close"] == 25962.0, f"Pre-open/post-close noise leaked into 5m bar: {resamp_clean}"

            merged_live_bars = lmp.merge_live_tick_into_1m_candles(
                [{"timestamp": ts_0915, "time": "09:15", "open": 25950.0, "high": 25958.0, "low": 25945.0, "close": 25954.0, "volume": 0}],
                {"ltp": 25963.0, "timestamp": ts_0915 + 35, "live_1m": {"timestamp": ts_0915, "open": 25950.0, "high": 25966.0, "low": 25942.0, "close": 25963.0, "volume": 25}},
                today_iso="2026-12-15",
            )
            assert len(merged_live_bars) == 1 and merged_live_bars[0]["high"] == 25966.0 and merged_live_bars[0]["low"] == 25942.0 and merged_live_bars[0]["close"] == 25963.0, merged_live_bars
            ignored_post_close = lmp.merge_live_tick_into_1m_candles(merged_live_bars, {"ltp": 25800.0, "timestamp": ts_1530 + 10}, today_iso="2026-12-15")
            assert len(ignored_post_close) == 1 and ignored_post_close[0]["close"] == 25963.0, "Post-15:30 tick must not mutate closed 09:15 candle"

            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25940.0, "timestamp": time.time()})
            await redis_db.set_json("LTP:OPT:NIFTY:26050PE", {"ltp": 135.0, "bid": 134.8, "ask": 135.2, "timestamp": time.time()})
            await redis_db.set_json("PAPER_POSITIONS", {
                "OPT:NIFTY:26050PE": {"net_qty": 65, "avg_price": 120.0, "stop_loss": 102.0, "breakeven_locked": True, "trailing_sl": 124.5, "entry_time": time.time() - 200.0}
            })
            bad_spot_stop = await dec15_rm.update_position_targets(symbol="OPT:NIFTY:26050PE", structural_index_stop=25920.0)
            assert bad_spot_stop.get("status") == "error", f"PE Spot stop below current Spot must be rejected: {bad_spot_stop}"
            ok_chart_targets = await dec15_rm.update_position_targets(symbol="OPT:NIFTY:26050PE", stop_loss=118.0, take_profit=175.0, structural_index_stop=25975.0)
            assert ok_chart_targets.get("status") == "success" and ok_chart_targets["position"]["custom_stop_loss"] == 118.0 and ok_chart_targets["position"]["take_profit"] == 175.0 and ok_chart_targets["position"]["structural_index_stop"] == 25975.0 and ok_chart_targets["position"]["breakeven_locked"] is False, ok_chart_targets
            reset_chart_targets = await dec15_rm.update_position_targets(symbol="OPT:NIFTY:26050PE", reset_auto=True)
            assert reset_chart_targets.get("status") == "success" and not reset_chart_targets["position"].get("custom_stop_loss") and not reset_chart_targets["position"].get("take_profit") and reset_chart_targets["position"].get("manual_override") is False, reset_chart_targets

            # K) Dec 16 Forensics Fixes:
            # 1) Tighter AI SL updates initial_sl_dist AND BE Cost-Lock caps Nifty requirement at ~+Rs 1,075/lot (+16.54 pts),
            #    so +Rs 1,118 (+17.20 pts) green winners like OPT:NIFTY:25800PE lock cost instead of closing at -Rs 1,322!
            await redis_db.set_json("PAPER_POSITIONS", {})
            await dec15_rm.paper_trader.hydrate_from_redis()
            db_mod.set_setting("PAPER_FUNDS", "50000.0")
            dec15_rm.daily_trades_count = 0
            dec15_rm.last_trade_closed_time = 0.0
            dec15_rm.consecutive_losses = 0
            dec15_rm.daily_pnl = 0.0
            await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25675.85, "timestamp": time.time()})
            await redis_db.set_json("LTP:OPT:NIFTY:25800PE", {"ltp": 225.65, "bid": 225.40, "ask": 225.90, "timestamp": time.time()})
            await redis_db.set_json("GREEKS:OPT:NIFTY:25800PE", {"delta": -0.58, "iv": 14.5, "expiry_date": "2026-12-22"})
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time(), "data_age_seconds": 1.0},
                "indices": {"NIFTY50": {"ltp": 25675.85, "spot_eq_vwap": 25764.09, "vwap": 25764.09, "short_term": {
                    "atr_5m_pts": 20.0, "adx14_5m": 25.9, "orb_state": "BELOW_ORB_LOW", "ema9_5m": 25700.0,
                    "ema_cross_5m": "BEARISH", "market_structure": "LH_LL_DOWNTREND",
                    "momentum_5m_pts": -28.95, "momentum_15m_pts": -34.65, "runway_to_vwap_pts": 88.24,
                }}},
                "orderflow": {"delta_nifty_cvd_1m": -4816},
                "quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "seller_trap_risk": "LOW", "max_pain_dist_pts": -74.0},
            })
            dec16_entry = {
                "action": "ENTER_PUT", "symbol": "OPT:NIFTY:25800PE", "lots": 1, "confidence": 92, "entry_confidence": 92,
                "stop_loss": 205.0, "take_profit": 290.0, "setup": "TREND_PULLBACK_TO_VALUE",
                "_session_ctx": orb_ctx, "_dte": 6.25, "_vix_ltp": 14.65, "_vix_chg_pct": 0.5,
            }
            assert await dec15_rm.process_decision(dec16_entry) is True, f"Dec 16 25800PE entry should succeed: {dec16_entry}"
            filled_sym_25800 = str(dec16_entry.get("symbol") or "OPT:NIFTY:25800PE")
            pos_25800 = (await redis_db.get_json("PAPER_POSITIONS") or {}).get(filled_sym_25800) or {}
            avg_25800 = float(pos_25800.get("avg_price") or 0.0)
            assert abs(float(pos_25800.get("initial_sl_dist") or 0.0) - round(avg_25800 - 205.0, 2)) <= 0.1, (
                f"Expected initial_sl_dist to match applied AI SL risk, got {pos_25800}"
            )
            # Peak +17.20 pts (+Rs 1,118) with ema9_hold_runner=True must arm BE Cost-Lock and exit in profit on pullback
            pos_25800["highest_price"] = round(avg_25800 + 17.20, 2)
            pos_25800["entry_time"] = time.time() - 600.0
            await redis_db.set_json("LTP:OPT:NIFTY:25800PE", {"ltp": round(avg_25800 + 3.5, 2), "bid": round(avg_25800 + 3.3, 2), "ask": round(avg_25800 + 3.7, 2), "timestamp": time.time()})
            await redis_db.set_json("FULL_MARKET_STATE", {
                "data_sources": {"last_poll_ts": time.time()},
                "indices": {"NIFTY50": {"ltp": 25651.2, "spot_eq_vwap": 25753.4, "short_term": {"atr_5m_pts": 20.0, "ema9_5m": 25680.0}}},
            })
            be_saved = await dec15_rm._evaluate_position_risk_rules({"OPT:NIFTY:25800PE": pos_25800}, {"is_market_open": True, "square_off_window": False})
            assert be_saved and "Breakeven Cost-Lock" in str(be_saved.get("reason")), f"+17.20pt (+Rs1118) peak must trigger BE Cost-Lock even with ema9_hold_runner: {be_saved}"

            # 2) HOLD omits take_profit -> RiskManager syncs authoritative server SL/trailing_sl & TP onto HOLD decision
            pos_25800["stop_loss"] = 235.54
            pos_25800["trailing_sl"] = 235.54
            pos_25800["take_profit"] = 267.74
            await redis_db.set_json("PAPER_POSITIONS", {"OPT:NIFTY:25800PE": pos_25800})
            await dec15_rm.paper_trader.hydrate_from_redis()
            hold_sync_dec = {"action": "HOLD", "symbol": "OPT:NIFTY:25800PE", "confidence": 80, "_session_ctx": orb_ctx}
            await dec15_rm.process_decision(hold_sync_dec)
            assert hold_sync_dec.get("stop_loss") == 235.54 and hold_sync_dec.get("take_profit") == 267.74, (
                f"HOLD decision must reflect live server SL/TP instead of tp=None: {hold_sync_dec}"
            )

            # 3) TP-extended ratcheted SL exit logs 'Dynamic Profit-Lock SL Hit' instead of misleading 'Breakeven Cost-Lock SL Hit'
            ratchet_pos = {
                "OPT:NIFTY:25850PE": {
                    "net_qty": 65, "avg_price": 208.69, "initial_sl_dist": 21.0, "entry_time": time.time() - 300.0,
                    "stop_loss": 247.07, "trailing_sl": 247.07, "take_profit": 285.48, "tp_extensions": 2,
                    "breakeven_locked": True, "highest_price": 259.75, "lowest_price": 207.0,
                }
            }
            await redis_db.set_json("LTP:OPT:NIFTY:25850PE", {"ltp": 246.7, "bid": 246.5, "ask": 246.9, "timestamp": time.time()})
            ratchet_exit = await dec15_rm._evaluate_position_risk_rules(ratchet_pos, {"is_market_open": True, "square_off_window": False})
            assert ratchet_exit and "Dynamic Profit-Lock SL Hit" in str(ratchet_exit.get("reason")), (
                f"TP-extended exit at +18.4% must label Dynamic Profit-Lock SL Hit: {ratchet_exit}"
            )

            # 4) Emerging Post-Consolidation ORB Breakdown (15 <= ADX < 20) allowed while INSIDE_ORB chop stays blocked
            dec16_noon_put = {
                "confidence": 96, "entry_confidence": 96,
                "_vix_ltp": 14.59, "_vix_chg_pct": -0.5,
                "_short_term": {
                    "adx14_5m": 15.3, "orb_state": "BELOW_ORB_LOW", "ema_cross_5m": "BEARISH",
                    "market_structure": "LH_LL_DOWNTREND", "momentum_5m_pts": -24.55,
                    "momentum_15m_pts": -22.2, "runway_to_vwap_pts": 64.4,
                },
                "_orderflow": {"delta_nifty_cvd_1m": -8306},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "seller_trap_risk": "LOW"},
            }
            veto_noon_res = await dec15_rm._check_anti_late_chase("ENTER_PUT", "OPT:NIFTY:25850PE", dec16_noon_put)
            assert veto_noon_res is None, (
                f"Confirmed BELOW_ORB_LOW trend breakdown at ADX=15.3 + CVD -8306 must not be blocked: {veto_noon_res}"
            )
            qi_noon = compute_institutional_quant_intel({
                "indices": {"NIFTY50": {"ltp": 25730.2, "short_term": dec16_noon_put["_short_term"]}},
                "orderflow": dec16_noon_put["_orderflow"],
                "options_data": {"chain": {"NIFTY": {}}},
                "heavyweights": {},
            })
            assert qi_noon["breakout_momentum_override"] == "PUT_BREAKOUT_ADX_WAIVED", f"Expected PUT_BREAKOUT_ADX_WAIVED: {qi_noon}"

            dec16_1041_chop = {
                "confidence": 95, "entry_confidence": 95,
                "_short_term": {
                    "adx14_5m": 11.8, "orb_state": "INSIDE_ORB", "ema_cross_5m": "BULLISH",
                    "market_structure": "HH_HL_UPTREND", "momentum_5m_pts": 18.4,
                    "momentum_15m_pts": 30.75, "runway_to_vwap_pts": -27.45,
                },
                "_orderflow": {"delta_nifty_cvd_1m": 9748},
                "_quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR"},
            }
            assert await dec15_rm._check_anti_late_chase("ENTER_CALL", "OPT:NIFTY:25700CE", dec16_1041_chop) == "LOW_TREND_ADX:CHOP_GUARD", (
                "10:41 INSIDE_ORB low-ADX (11.8) fake bounce must still be blocked"
            )

            # 5) StrategyBrain.start() post-LLM fill MUST NOT trigger stale 0.1s Fast-Track duplicate entry or overwrite DECISION:LATEST
            await redis_db.set_json("PAPER_POSITIONS", {})
            await dec15_rm.paper_trader.hydrate_from_redis()
            dec15_rm.daily_trades_count = 0
            dec15_rm.last_trade_closed_time = 0.0
            await redis_db.set_json("LTP:OPT:NIFTY:25800PE", {"ltp": 225.65, "bid": 225.4, "ask": 225.9, "timestamp": time.time()})
            stale_snap = {
                "session_context": {"is_market_open": True, "market_session": "AFTERNOON_SESSION", "trade_date": "2026-12-16", "new_entries_allowed": True},
                "analysis_window": None,
                "data_sources": {"data_age_seconds": 1.0, "last_poll_ts": time.time()},
                "indices": {
                    "NIFTY50": {"ltp": 25675.85, "spot_eq_vwap": 25764.09, "vwap": 25764.09, "short_term": {
                        "atr_5m_pts": 20.0, "adx14_5m": 25.9, "orb_state": "BELOW_ORB_LOW",
                        "ema_cross_5m": "BEARISH", "market_structure": "LH_LL_DOWNTREND",
                        "momentum_5m_pts": -28.95, "momentum_15m_pts": -34.65, "runway_to_vwap_pts": 88.24,
                    }},
                    "BANKNIFTY": {"ltp": 63237.55, "short_term": {"atr_5m_pts": 50.0}},
                    "INDIAVIX": {"ltp": 14.65, "pct_change": 0.5},
                },
                "options_data": {"chain": {"NIFTY": {"25800PE": {"ltp": 225.65, "ask": 225.9, "bid": 225.4, "delta": -0.58, "oi": 2000000, "volume": 500000}}}},
                "orderflow": {"delta_nifty_cvd_1m": -4816},
                "quant_intel": {"gamma_regime": "SHORT_GAMMA_ACCELERATOR", "seller_trap_risk": "LOW", "max_pain_dist_pts": -74.0},
                "quant_signal": {"recommended_action": "ENTER_PUT", "signal_confidence": 95, "micro_score": -73.7, "playbook": "TREND_PULLBACK_TO_VALUE"},
                "expiry_context": {"dte_nifty": 6.25},
                "portfolio": {},
            }
            race_brain = brain_mod.StrategyBrain(mode="PAPER")
            race_brain.risk_manager = dec15_rm
            race_brain.fasttrack_enabled = True
            race_brain._latest_state_dict = copy.deepcopy(stale_snap)
            race_brain._latest_state_ts = time.time()
            race_brain.last_llm_call = time.time() - 15.0
            race_brain._last_fasttrack_ts = 0.0  # first cycle FT check disabled briefly via eval_gap below OR let LLM win turn 1
            race_brain._last_eval_completed_ts = time.time() - 1.0  # mimic just starting with active LLM turn
            ft_calls_after_fill = []
            llm_turn = {"n": 0}
            orig_race_ft = race_brain._build_quant_fasttrack_decision
            orig_race_init = dec15_rm.initialize
            orig_race_mon = dec15_rm.monitor_open_positions
            orig_race_win = brain_mod.get_active_market_window_status
            try:
                async def _race_init():
                    return True
                async def _race_mon():
                    try:
                        await asyncio.sleep(10.0)
                    except asyncio.CancelledError:
                        return
                async def _race_state():
                    return copy.deepcopy(stale_snap)
                async def _race_prompt(**kwargs):
                    return "TEST"
                async def _race_pub():
                    return None
                def _race_ft_spy(*args, **kwargs):
                    ft_calls_after_fill.append(1)
                    return orig_race_ft(*args, **kwargs)
                async def _race_llm(*args, **kwargs):
                    llm_turn["n"] += 1
                    if llm_turn["n"] == 1:
                        return {
                            "decision_id": "DEC_RACE_ENTRY", "action": "ENTER_PUT", "direction": "BEARISH",
                            "setup": "TREND_PULLBACK_TO_VALUE", "symbol": "OPT:NIFTY:25800PE", "lots": 1,
                            "confidence": 92, "entry_confidence": 92, "stop_loss": 205.0, "take_profit": 290.0,
                            "provider": "tokenrouter", "reason": "Race entry test", "timestamp": "2026-12-16T14:01:51+05:30",
                        }
                    race_brain.is_running = False
                    return None
                brain_mod.get_active_market_window_status = lambda: (True, 0.0)
                dec15_rm.initialize = _race_init
                dec15_rm.monitor_open_positions = _race_mon
                race_brain.state_builder.build_market_state_dict = _race_state
                race_brain.state_builder.get_system_prompt = _race_prompt
                race_brain.llm_client.publish_status = _race_pub
                race_brain.llm_client.get_decision = _race_llm
                race_brain._build_quant_fasttrack_decision = _race_ft_spy
                race_brain._last_eval_completed_ts = time.time()  # force LLM branch on cycle 1 before FT triggers
                race_brain._last_fasttrack_ts = time.time() - 30.0
                # Patch asyncio.sleep inside brain_mod only so loop iterations advance deterministically
                orig_b_sleep = brain_mod.asyncio.sleep
                async def _b_sleep(sec):
                    race_brain.last_llm_call = time.time() - 30.0
                    await orig_b_sleep(0.01)
                brain_mod.asyncio.sleep = _b_sleep
                try:
                    await asyncio.wait_for(race_brain.start(), timeout=5.0)
                    await race_brain.stop()
                finally:
                    brain_mod.asyncio.sleep = orig_b_sleep
            finally:
                brain_mod.get_active_market_window_status = orig_race_win
                dec15_rm.initialize = orig_race_init
                dec15_rm.monitor_open_positions = orig_race_mon

            latest_after_race = await redis_db.get_json("DECISION:LATEST")
            assert not ft_calls_after_fill, f"Fast-track must NEVER run behind open LLM entry even with stale snapshot: {ft_calls_after_fill}"
            assert (latest_after_race or {}).get("decision_id") == "DEC_RACE_ENTRY" and (latest_after_race or {}).get("action") == "ENTER_PUT", (
                f"DECISION:LATEST must stay ENTER_PUT DEC_RACE_ENTRY instead of being overwritten by OBSERVE: {latest_after_race}"
            )
            await redis_db.set_json("PAPER_POSITIONS", {})
            await dec15_rm.paper_trader.hydrate_from_redis()
            dec15_rm.daily_trades_count = 0
            dec15_rm.last_trade_closed_time = 0.0

            print("  Orderflow rollover, BVC protection, MIN_HOLD anti-churn, +1.1R BE gate, Chop Cooldown, QuantAlpha Regime+Playbooks, Strict ORB+Pullback Curl+Chandelier, VIX/0-DTE/BN Alignment+Hedge-First Shield, Super-Quant, Black-76 Parity, GrowwWS, L2 Absorption, Volume Profile, Macro Embargo, Dual-Index Fast-Track, Narrow-ORB AI confirmation (+ optional auto mode), AI 90%+ entries & exits (PAPER & LIVE toggle), SMT/RSI Reversal Unblock, Top-Trap Shield, Zombie-OI purge, GIFT gap/parity, Pre-open/Open rollover, Counter-trend shield, Deep-ITM/Seller/BE-TSL/Thesis guards, Groww v1, Mode-Isolation, 1h Closed-Market LLM, Auth Guard & Headless Resilience, Open-Market StrategyBrain.start() Regression, Dec 15 Exit/BE/TP/0-DTE Fixes, Dec 16 BE-Cap/Post-Fill-Race/Low-ADX-Breakout/HOLD-Sync Fixes, and 4-State Candle/Decel/NeutralBox/OC-Matrix/Dec14 Fixes verified cleanly")
        finally:
            db_mod.DB_PATH = orig_db
            rm_mod.DB_PATH = orig_db
            em_mod.DB_PATH = orig_db
            md_mod.DB_PATH = orig_db
            try:
                for p_rem in (tmp_db, os.path.join(tmp_dir, "iso_records.db")):
                    if os.path.exists(p_rem):
                        os.remove(p_rem)
                os.rmdir(tmp_dir)
            except Exception:
                pass
        assert EODSummarizer is not None
        print("  RiskManager non-looping exit and hydration verified cleanly")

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
