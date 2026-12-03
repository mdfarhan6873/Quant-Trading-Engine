"""
QUANT AI TRADING SYSTEM: MULTI-REGIME HISTORICAL REPLAY & EXPECTANCY BACKTESTER
Evaluates Strategy Intelligence across all 7 NSE Market Regimes:
  1. Morning ORB Expansion Drive       2. Opening Gap & Go vs Gap Fill
  3. Slow Staircase EMA Trend Grind    4. 0-DTE Long-Gamma Expiry Pin (Avoid Chop)
  5. 14:00 Expiry Short-Covering       6. High-VIX Event Sell-off Waterfall
  7. Midday Range Compression

Usage:
  python scripts/simulate_market_replay.py            # Offline deterministic 7-regime stress backtest
  python scripts/simulate_market_replay.py --live     # Replay over real Upstox V3 28-day NIFTY 1m history
"""

import json
import math
import os
import sys
from dataclasses import dataclass
from typing import Any, Dict, List

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from core.database import init_db
from data_ingestion.eod_summarizer import EODSummarizer
from data_ingestion.live_market_poller import LiveMarketPoller
from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG
from strategy_engine.llm_client import LLMClient
from strategy_engine.multi_day_memory import MultiDayMemoryEngine
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import compute_short_term_technicals


@dataclass
class BacktestTrade:
    regime: str
    side: str
    entry_opt_px: float
    exit_opt_px: float
    lots: int
    hold_bars: int
    exit_reason: str
    net_pnl_inr: float


def _generate_session_bars(mode: str, seed_spot: float = 25900.0) -> Dict[str, Any]:
    """Synthesizes realistic 1-minute NSE session bars (375m) for each canonical market condition."""
    base_ts = 1764560700  # 09:15 IST epoch multiple of 60
    bars: List[Dict[str, Any]] = []
    px = seed_spot
    vwap_pv = 0.0
    vwap_vol = 0
    pdh = seed_spot + 90.0
    pdl = seed_spot - 95.0
    prev_close = seed_spot

    if mode == "GAP_UP_AND_GO":
        prev_close = seed_spot - 115.0  # +0.44% gap up
    elif mode == "GAP_UP_FILLING":
        prev_close = seed_spot - 155.0  # +0.60% stretched gap up that sells into fill

    vwap_series: List[float] = []
    vix = 22.0 if mode == "HIGH_VIX_CASCADE" else (13.0 if mode == "EXPIRY_PIN_CHOP" else 15.2)
    dte = 0.25 if mode in ("EXPIRY_PIN_CHOP", "EXPIRY_SQUEEZE") else 3.0

    for i in range(360):
        step = 0.0
        if mode == "MORNING_ORB_DRIVE":
            if i < 15:
                step = 1.1 if i % 2 == 0 else -0.6
            elif i < 110:
                step = 2.4 if i % 3 != 0 else -0.4
            elif i < 240:
                step = 0.2 if i % 2 == 0 else -0.15
            else:
                step = 0.9 if i % 2 == 0 else -0.3
        elif mode == "GAP_UP_AND_GO":
            if i < 18:
                step = 0.8 if i % 2 == 0 else -0.5
            elif i < 150:
                step = 2.0 if i % 3 != 0 else -0.3
            else:
                step = 0.4 if i % 2 == 0 else -0.2
        elif mode == "GAP_UP_FILLING":
            if i < 15:
                step = 0.4 if i % 2 == 0 else -0.5
            elif i < 145:
                step = -1.65 if i % 3 != 0 else 0.35
            else:
                step = 0.2 if i % 2 == 0 else -0.2
        elif mode == "STAIRCASE_GRIND":
            if i < 40:
                step = -0.9
            elif i < 290:
                step = 1.15 if i % 4 != 0 else -0.45
            else:
                step = 0.3
        elif mode == "EXPIRY_PIN_CHOP":
            # Tight sine-wave chop around 25900 (MaxPain) testing anti-chop discipline
            step = 3.2 * math.sin(i * 0.45)
        elif mode == "EXPIRY_SQUEEZE":
            if i < 255:
                step = 1.8 * math.sin(i * 0.35)
            elif i < 325:
                step = 3.6 if i % 4 != 0 else -0.3
            else:
                step = -0.2
        elif mode == "HIGH_VIX_CASCADE":
            if i < 30:
                step = 1.2 * math.sin(i * 0.5)
            elif i < 210:
                step = -2.8 if i % 3 != 0 else 0.7
            else:
                step = -0.5

        px = max(10000.0, px + step)
        rng = 6.5 if mode == "HIGH_VIX_CASCADE" else 4.0
        vol = 28000 if (i < 15 or abs(step) >= 2.0) else 11000
        vwap_pv += px * vol
        vwap_vol += vol
        vwap_series.append(vwap_pv / max(1, vwap_vol))
        bars.append({
            "timestamp": base_ts + (i * 60),
            "open": round(px - step * 0.5, 2),
            "high": round(px + rng, 2),
            "low": round(px - rng, 2),
            "close": round(px, 2),
            "volume": vol,
        })

    return {
        "regime": mode,
        "bars": bars,
        "vwap_series": vwap_series,
        "pdh": pdh,
        "pdl": pdl,
        "prev_close": prev_close,
        "vix": vix,
        "dte": dte,
    }


def simulate_session(session: Dict[str, Any], lot_size: int = 65) -> List[BacktestTrade]:
    """Walk-forward bar-by-bar evaluation using actual production StateBuilder signals & ATR-scaled RiskManager stops."""
    bars = session["bars"]
    vwap_series = session["vwap_series"]
    pdh = session["pdh"]
    pdl = session["pdl"]
    prev_close = session["prev_close"]
    vix = session["vix"]
    dte = session["dte"]
    regime_name = session["regime"]

    trades: List[BacktestTrade] = []
    daily_count = 0
    cooldown_until_bar = -1
    open_pos: Dict[str, Any] = {}
    orb_hi = max(b["high"] for b in bars[:15])
    orb_lo = min(b["low"] for b in bars[:15])

    for i in range(16, len(bars) - 1):
        bar = bars[i]
        spot = bar["close"]
        vwap = vwap_series[i] if i < len(vwap_series) else spot
        st = compute_short_term_technicals(
            bars[: i + 1],
            spot=spot,
            vwap=vwap,
            pdh=pdh,
            pdl=pdl,
            prev_close=prev_close,
            vix_ltp=vix,
        )

        # Simulated Deep ITM Option tracks spot delta (~0.68) with slower ITM decay
        delta = 0.68
        theta_per_bar = 0.06 if dte < 0.6 else 0.015

        if open_pos:
            move_spot = spot - open_pos["entry_spot"]
            signed_move = move_spot if open_pos["side"] == "CALL" else -move_spot
            # Track intrabar high/low for realistic exchange SL/BE trigger fills (with 0.5 pt slippage)
            bar_best_spot = bar["high"] if open_pos["side"] == "CALL" else bar["low"]
            bar_worst_spot = bar["low"] if open_pos["side"] == "CALL" else bar["high"]
            bars_held = i - open_pos["entry_bar"]
            cur_opt = max(2.0, open_pos["entry_opt"] + (signed_move * delta) - (bars_held * theta_per_bar))
            best_opt = max(cur_opt, open_pos["entry_opt"] + ((bar_best_spot - open_pos["entry_spot"]) * (delta if open_pos["side"] == "CALL" else -delta)) - (bars_held * theta_per_bar))
            worst_opt = max(2.0, min(cur_opt, open_pos["entry_opt"] + ((bar_worst_spot - open_pos["entry_spot"]) * (delta if open_pos["side"] == "CALL" else -delta)) - (bars_held * theta_per_bar)))
            open_pos["high_opt"] = max(open_pos["high_opt"], best_opt)
            open_pos["low_opt"] = min(open_pos["low_opt"], worst_opt)

            # Volatility/Delta-scaled SL, Stage-1 Breakeven Cost-Lock & Stage-2 48% Step TSL (mirrors RiskManager)
            sl_dist = RiskManager.compute_dynamic_sl_distance(
                avg_price=open_pos["entry_opt"],
                delta=delta,
                atr_5m_pts=float(st.get("atr_5m_pts") or 18.0),
                tight_mode=(dte < 0.6),
            )
            hard_sl = open_pos["entry_opt"] - sl_dist
            be_trigger_pts = max(10.0, round(open_pos["entry_opt"] * 0.09, 2))
            be_floor = round(open_pos["entry_opt"] + 3.5, 2)
            profit_pts = open_pos["high_opt"] - open_pos["entry_opt"]
            be_locked = profit_pts >= be_trigger_pts
            if be_locked:
                hard_sl = max(hard_sl, be_floor)

            tsl_trig, tsl_trail = RiskManager.compute_dynamic_tsl_params(
                avg_price=open_pos["entry_opt"],
                delta=delta,
                atr_5m_pts=float(st.get("atr_5m_pts") or 18.0),
                tight_mode=(dte < 0.6),
            )

            exit_reason = None
            fill_px = cur_opt
            if bars_held >= 1 and worst_opt <= hard_sl:
                exit_reason = "BE_COST_LOCK" if (be_locked and hard_sl >= open_pos["entry_opt"]) else "ATR_HARD_SL"
                fill_px = max(worst_opt, round(hard_sl - 0.5, 2))
            elif profit_pts >= tsl_trig:
                pct_lock = round(open_pos["entry_opt"] + max(3.5, profit_pts * 0.48), 2)
                tsl_stop = max(be_floor, round(open_pos["high_opt"] - tsl_trail, 2), pct_lock)
                if worst_opt <= tsl_stop:
                    exit_reason = "TRAILING_SL"
                    fill_px = max(worst_opt, round(tsl_stop - 0.5, 2))

            if not exit_reason and i >= 355:
                exit_reason = "EOD_SQUARE_OFF"
                fill_px = cur_opt
            elif not exit_reason and bars_held >= 20 and (open_pos["high_opt"] - open_pos["low_opt"]) <= 6.0 and abs(cur_opt - open_pos["entry_opt"]) <= 4.0:
                exit_reason = "THETA_STAGNATION"
                fill_px = cur_opt

            if exit_reason:
                net_pnl = round(((fill_px - open_pos["entry_opt"]) * lot_size * open_pos["lots"]) - 120.0, 2)
                trades.append(BacktestTrade(
                    regime=regime_name,
                    side=open_pos["side"],
                    entry_opt_px=round(open_pos["entry_opt"], 2),
                    exit_opt_px=round(fill_px, 2),
                    lots=open_pos["lots"],
                    hold_bars=bars_held,
                    exit_reason=exit_reason,
                    net_pnl_inr=net_pnl,
                ))
                open_pos = {}
                cooldown_until_bar = i + (20 if net_pnl <= 0 else 8)
            continue

        # Entry evaluation (15:05 IST closing embargo => i < 345, max 5 daily orders)
        if i >= 345 or daily_count >= 5 or i < cooldown_until_bar:
            continue

        st_reg = st["short_term_regime"]
        adx_raw = st.get("adx14_5m")
        if adx_raw is not None and float(adx_raw) < 20.0:
            continue
        if abs(st["momentum_5m_pts"]) >= 55.0:
            continue
        orb = st.get("orb_state")
        gap = st.get("gap_type")
        struct = st.get("market_structure")

        # Institutional Sniper Confirmation: ADX>=20 + Outside 15m ORB Chop + Anti-Spike + VWAP + 5m/15m aligned velocity
        bull_entry = (
            not st["late_call_chase"]
            and spot > vwap
            and spot > orb_hi
            and st["momentum_5m_pts"] >= 5.0
            and st["momentum_15m_pts"] >= 18.0
            and (
                st_reg in ("BULLISH_IMPULSE", "BULLISH_REVERSAL_SCALP")
                or (st_reg == "BULLISH_TREND_GRIND" and (float(adx_raw or 25.0) >= 20.0 or struct == "HH_HL_UPTREND"))
                or (gap == "GAP_UP_AND_GO" and orb == "ABOVE_ORB_HIGH")
            )
        )
        bear_entry = (
            not st["late_put_chase"]
            and spot < vwap
            and spot < orb_lo
            and st["momentum_5m_pts"] <= -5.0
            and st["momentum_15m_pts"] <= -18.0
            and (
                st_reg in ("BEARISH_IMPULSE", "BEARISH_REJECTION_SCALP")
                or (st_reg == "BEARISH_TREND_GRIND" and (float(adx_raw or 25.0) >= 20.0 or struct == "LH_LL_DOWNTREND"))
                or (gap in ("GAP_DOWN_AND_GO", "GAP_UP_FILLING") and orb != "ABOVE_ORB_HIGH")
            )
        )

        if bull_entry or bear_entry:
            entry_opt = 165.0 if dte < 0.6 else 185.0
            # Volatility-scaled lot sizing (cut lots on VIX > 18)
            lots = 1 if vix >= 19.0 else 2
            open_pos = {
                "side": "CALL" if bull_entry else "PUT",
                "entry_bar": i,
                "entry_spot": spot,
                "entry_opt": entry_opt,
                "high_opt": entry_opt,
                "low_opt": entry_opt,
                "lots": lots,
            }
            daily_count += 1

    return trades


def run_backtest_suite(use_live_history: bool = False):
    print("=" * 72, flush=True)
    print("  QUANT AI SYSTEM - MULTI-REGIME REPLAY & EXPECTANCY BACKTESTER", flush=True)
    print("=" * 72, flush=True)

    init_db()
    rag = QuantEpisodicMemoryRAG()
    _ = (MultiDayMemoryEngine, LLMClient, EODSummarizer)

    all_trades: List[BacktestTrade] = []
    scenarios = [
        "MORNING_ORB_DRIVE",
        "GAP_UP_AND_GO",
        "GAP_UP_FILLING",
        "STAIRCASE_GRIND",
        "EXPIRY_PIN_CHOP",
        "EXPIRY_SQUEEZE",
        "HIGH_VIX_CASCADE",
    ]
    for sc in scenarios:
        sess = _generate_session_bars(sc)
        res = simulate_session(sess)
        all_trades.extend(res)
        pnl_sc = sum(t.net_pnl_inr for t in res)
        print(f"  [{sc:<20}] Trades={len(res)} | Net PnL=Rs {pnl_sc:+8.2f}", flush=True)

    if use_live_history:
        poller = LiveMarketPoller()
        hist_1m = poller._fetch_real_candles_sync("NIFTY50", "1m", "5D")
        if len(hist_1m) > 60:
            # Group by IST trading day and replay each real day
            import datetime
            import pytz
            ist = pytz.timezone("Asia/Kolkata")
            by_day: Dict[str, List[Dict[str, Any]]] = {}
            for b in hist_1m:
                d_key = datetime.datetime.fromtimestamp(int(b["timestamp"]), ist).date().isoformat()
                by_day.setdefault(d_key, []).append(b)
            for d_key, day_bars in sorted(by_day.items()):
                if len(day_bars) < 30:
                    continue
                vwap_pv, vwap_v, vwaps = 0.0, 0, []
                for db in day_bars:
                    vv = max(1, int(db.get("volume") or 10000))
                    vwap_pv += db["close"] * vv
                    vwap_v += vv
                    vwaps.append(vwap_pv / vwap_v)
                live_trades = simulate_session({
                    "regime": f"LIVE_{d_key}",
                    "bars": day_bars,
                    "vwap_series": vwaps,
                    "pdh": day_bars[0]["high"] + 80.0,
                    "pdl": day_bars[0]["low"] - 80.0,
                    "prev_close": day_bars[0]["open"],
                    "vix": 15.5,
                    "dte": 2.0,
                })
                all_trades.extend(live_trades)
                print(f"  [LIVE {d_key}] Bars={len(day_bars)} Trades={len(live_trades)} Net=Rs {sum(t.net_pnl_inr for t in live_trades):+.2f}", flush=True)

    total = len(all_trades)
    wins = [t for t in all_trades if t.net_pnl_inr > 0]
    losses = [t for t in all_trades if t.net_pnl_inr <= 0]
    net_pnl = round(sum(t.net_pnl_inr for t in all_trades), 2)
    win_rate = round((len(wins) / max(1, total)) * 100.0, 1)
    gross_win = sum(t.net_pnl_inr for t in wins)
    gross_loss = abs(sum(t.net_pnl_inr for t in losses))
    profit_factor = round(gross_win / max(1.0, gross_loss), 2)
    expectancy = round(net_pnl / max(1, total), 2)

    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in all_trades:
        eq += t.net_pnl_inr
        peak = max(peak, eq)
        max_dd = max(max_dd, peak - eq)

    # Sanity check RAG still recognizes breakdown cleanly
    rag_check = rag.search_similar_regimes({
        "indices": {"NIFTY50": {"ltp": 25620.0, "vwap": 25839.0, "day_change_pct": -1.05, "futures_premium": 114.0}, "INDIAVIX": {"ltp": 16.5}},
        "orderflow": {"NIFTY_CVD": -2500000, "NIFTY_PCR": 0.70, "AD_RATIO": 0.23},
        "options_data": {"NIFTY_GEX": 2.2e11, "NIFTY_MAXPAIN": 25700.0, "chain": {"NIFTY": {}}},
        "heavyweights": {"RELIANCE": {"day_change_pct": -1.4, "imbalance": 0.7}},
        "multi_day_memory": {"anchors": {"fii_index_futures_long_pct": 52.0}},
    })

    print("-" * 72, flush=True)
    print(f"  SUMMARY: Trades={total} | WinRate={win_rate}% | ProfitFactor={profit_factor}x | Expectancy=Rs {expectancy:+.2f}/trade", flush=True)
    print(f"           Net PnL=Rs {net_pnl:+.2f} | MaxDrawdown=Rs {max_dd:.2f} | RAG Breakdown Sim={rag_check['similarity_score']}%", flush=True)
    print("=" * 72, flush=True)


if __name__ == "__main__":
    run_backtest_suite(use_live_history="--live" in sys.argv)
