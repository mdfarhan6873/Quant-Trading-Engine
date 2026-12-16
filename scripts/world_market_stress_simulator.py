"""
JINI AI QUANT SYSTEM — FULL-WORLD 25-REGIME ADVERSARIAL STRESS SIMULATOR
=========================================================================
Simulates every major global & Indian F&O stock-market regime across 5,000+ complete
intraday sessions (~1.8M 1-minute bars, targeting 10,000+ executed Sniper trades)
using the ACTUAL production decision, audit, and risk stack:
  - strategy_engine.state_builder.compute_short_term_technicals
  - strategy_engine.state_builder.compute_institutional_quant_intel
  - strategy_engine.state_builder.compute_32_factor_audit
  - strategy_engine.llm_client.LLMClient._enforce_contract1
  - strategy_engine.risk_manager.RiskManager (all Sniper entry/exit guards + dynamic ATR SL/TSL)
  - Real vollib Black-Scholes option pricing (delta convexity, gamma, IV crush, theta decay)
  - Async RiskManager + PaperTrader integration parity cross-check

Usage:
  python scripts/world_market_stress_simulator.py
  python scripts/world_market_stress_simulator.py --sessions 5000 --workers 10
  python scripts/world_market_stress_simulator.py --sessions 1000 --json-out report.json
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import json
import math
import os
import random
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Tuple

import pytz
from vollib.black_scholes import black_scholes as bs_price
from vollib.black_scholes.greeks.analytical import delta as bs_delta
from vollib.black_scholes.greeks.analytical import gamma as bs_gamma
from vollib.black_scholes.greeks.analytical import theta as bs_theta
from vollib.black_scholes.greeks.analytical import vega as bs_vega

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from core.config import settings
from core.redis_client import redis_db
from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG
from strategy_engine.llm_client import LLMClient
from strategy_engine.market_profile import compute_volume_profile, evaluate_macro_event_embargo
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import (
    compute_32_factor_audit,
    compute_institutional_quant_intel,
    compute_short_term_technicals,
)

IST = pytz.timezone("Asia/Kolkata")
RISK_FREE_RATE = 0.0675
NIFTY_LOT = 65

# Comprehensive taxonomy of 25 real-world equity/index-options regimes
WORLD_SCENARIOS: Tuple[str, ...] = (
    # Group 1: Opening Drives & Gap Mechanics
    "MORNING_ORB_BULL_DRIVE",
    "MORNING_ORB_BEAR_BREAKDOWN",
    "GAP_UP_AND_GO",
    "GAP_UP_TRAP_AND_FILL",
    "GAP_DOWN_AND_FLUSH",
    "GAP_DOWN_SNAPBACK_REVERSAL",
    # Group 2: Multi-Wave Institutional Trends & Pullbacks
    "SLOW_STAIRCASE_UPTREND",
    "SLOW_STAIRCASE_DOWNTREND",
    "PULLBACK_FLAG_CONTINUATION",
    "BEAR_RALLY_LOWER_HIGH_FLUSH",
    "MIDDAY_BREAKOUT_FROM_RANGE",
    "LATE_AFTERNOON_SHORT_COVERING",
    # Group 3: Sideways Chop, Expiry Pins & Liquidity Traps (Must Avoid!)
    "EXPIRY_0DTE_MAXPAIN_PIN_CHOP",
    "MIDDAY_DEAD_SIDEWAYS_BOX",
    "STOP_HUNT_FAKEOUT_WHIPSAW",
    "EXHAUSTION_CLIMAX_TOP_TRAP",
    "FALSE_BREAKDOWN_BEAR_TRAP",
    # Group 4: Macro Shocks, IV Events, Flash Crashes & Feed Glitches
    "MACRO_EVENT_RBI_TWO_WAY_WHIPSAW",
    "VIX_CRUSH_IV_COLLAPSE",
    "FLASH_CRASH_WATERFALL",
    "CRUDE_OIL_GEO_SHOCK_SELLOFF",
    "FII_SQUEEZE_MELT_UP_TREND",
    "WIDE_SPREAD_DATA_GLITCH_STRESS",
    # Group 5: Cross-Asset Divergence & Closing Cutoff
    "BANKNIFTY_DIVERGENCE_CHOP",
    "CLOSING_1505_BREAKOUT_EMBARGO",
)

TRAP_SCENARIOS = {
    "EXPIRY_0DTE_MAXPAIN_PIN_CHOP",
    "MIDDAY_DEAD_SIDEWAYS_BOX",
    "STOP_HUNT_FAKEOUT_WHIPSAW",
    "WIDE_SPREAD_DATA_GLITCH_STRESS",
    "BANKNIFTY_DIVERGENCE_CHOP",
    "CLOSING_1505_BREAKOUT_EMBARGO",
}


@dataclass
class SimTrade:
    scenario: str
    seed: int
    side: str
    symbol: str
    entry_bar: int
    exit_bar: int
    entry_opt_px: float
    exit_opt_px: float
    lots: int
    qty: int
    partial_taken: bool
    exit_reason: str
    net_pnl_inr: float
    hold_bars: int
    vix_at_entry: float
    dte_at_entry: float
    confidence: int


def _bs_option_metrics(
    flag: str,
    spot: float,
    strike: float,
    dte_days: float,
    iv_pct: float,
) -> Tuple[float, float, float, float, float]:
    """Computes genuine Black-Scholes option price + Greeks via Vollib cleanly with intrinsic floor."""
    t_years = max(0.02 / 365.0, float(dte_days) / 365.0)
    sigma = max(0.06, min(1.20, float(iv_pct) / 100.0))
    intrinsic = max(0.0, (spot - strike) if flag == "c" else (strike - spot))
    try:
        px = max(intrinsic + 0.5, float(bs_price(flag, spot, strike, t_years, RISK_FREE_RATE, sigma)))
        dl = float(bs_delta(flag, spot, strike, t_years, RISK_FREE_RATE, sigma))
        gm = float(bs_gamma(flag, spot, strike, t_years, RISK_FREE_RATE, sigma))
        th = float(bs_theta(flag, spot, strike, t_years, RISK_FREE_RATE, sigma))
        vg = float(bs_vega(flag, spot, strike, t_years, RISK_FREE_RATE, sigma))
        return round(px, 2), round(dl, 4), round(gm, 5), round(th, 2), round(vg, 2)
    except Exception:
        fallback_px = max(2.0, intrinsic + (15.0 * max(0.2, dte_days ** 0.5)))
        fallback_d = 0.68 if flag == "c" else -0.68
        return round(fallback_px, 2), fallback_d, 0.0008, -14.0, 10.0


def _synthesize_world_session(scenario: str, seed: int) -> Dict[str, Any]:
    """
    Synthesizes a brutally realistic, adversarial 360-minute (09:15-15:15+ IST) multi-asset
    session featuring stochastic multi-wave pullbacks, fat-tail volatility jumps, occasional
    midday trend failures (~25% of trend seeds), stop-hunts, VIX spikes/crush, and wide spreads.
    """
    rng = random.Random(seed)
    base_spot = round(rng.uniform(24200.0, 26600.0), 1)
    base_ts = 1796269500  # Valid IST 09:15 epoch on 2026-12-03

    is_expiry = scenario in (
        "EXPIRY_0DTE_MAXPAIN_PIN_CHOP",
        "LATE_AFTERNOON_SHORT_COVERING",
        "FALSE_BREAKDOWN_BEAR_TRAP",
    )
    dte_start = rng.uniform(0.18, 0.52) if is_expiry else rng.uniform(1.1, 4.8)
    vix_base = {
        "FLASH_CRASH_WATERFALL": rng.uniform(23.5, 30.0),
        "MACRO_EVENT_RBI_TWO_WAY_WHIPSAW": rng.uniform(20.5, 26.0),
        "VIX_CRUSH_IV_COLLAPSE": rng.uniform(24.0, 28.5),
        "CRUDE_OIL_GEO_SHOCK_SELLOFF": rng.uniform(18.5, 24.0),
        "EXPIRY_0DTE_MAXPAIN_PIN_CHOP": rng.uniform(11.5, 14.5),
        "MIDDAY_DEAD_SIDEWAYS_BOX": rng.uniform(11.8, 14.2),
    }.get(scenario, rng.uniform(13.5, 18.5))

    if scenario in ("GAP_UP_AND_GO", "GAP_UP_TRAP_AND_FILL"):
        prev_close = round(base_spot * (1.0 - rng.uniform(0.0045, 0.0085)), 2)
    elif scenario in (
        "GAP_DOWN_AND_FLUSH",
        "GAP_DOWN_SNAPBACK_REVERSAL",
        "FLASH_CRASH_WATERFALL",
        "CRUDE_OIL_GEO_SHOCK_SELLOFF",
    ):
        prev_close = round(base_spot * (1.0 + rng.uniform(0.0045, 0.0095)), 2)
    else:
        prev_close = round(base_spot + rng.uniform(-35.0, 35.0), 2)

    pdh = round(max(base_spot, prev_close) + rng.uniform(55.0, 125.0), 2)
    pdl = round(min(base_spot, prev_close) - rng.uniform(55.0, 125.0), 2)

    px = base_spot
    vwap_pv = 0.0
    vwap_vol = 0
    cvd_acc = 0

    t_orb = rng.randint(14, 19)
    t_mid = rng.randint(115, 145)
    t_aft = rng.randint(235, 268)
    t_rev = rng.randint(70, 105)
    # ~25% of directional regimes experience an unexpected midday trend-failure / whipsaw reversal!
    trend_fails_midday = (rng.random() < 0.25)
    fail_bar = rng.randint(155, 245)
    wave_offset = rng.randint(0, 48)
    wave_jitter = rng.randint(-5, 6)

    bars: List[Dict[str, Any]] = []
    vwaps: List[float] = []
    per_bar_meta: List[Dict[str, Any]] = []

    def _wave_drift(bar_i: int, dir_s: float, strength: float, wave_len: int = 44) -> Tuple[float, int]:
        """Creates authentic impulse + pullback waves with per-session stochastic phase & duration."""
        eff_len = max(32, wave_len + wave_jitter)
        eff_s = -dir_s if (trend_fails_midday and bar_i >= fail_bar) else dir_s
        phase = (bar_i + wave_offset) % eff_len
        if phase < int(eff_len * 0.66):
            d = eff_s * rng.uniform(strength * 0.7, strength * 1.35)
            c = int(eff_s * rng.randint(3200, 9600))
        else:
            # Healthy/sharp counter-pullback (can shake out tight trailing stops or trigger Thesis Invalidation if trend fails!)
            d = -eff_s * rng.uniform(strength * 0.65, strength * 1.20)
            c = int(-eff_s * rng.randint(1600, 4800)) if not trend_fails_midday else int(-eff_s * rng.randint(3500, 8000))
        return d, c

    for i in range(360):
        noise_amp = 2.6 if vix_base < 16.0 else (3.6 if vix_base < 22.0 else 5.0)
        # Heavy-tailed stochastic ticks (occasional 3-sigma sudden candle jolts)
        jump = rng.choice([-1.0, 1.0]) * rng.uniform(6.0, 14.0) if rng.random() < 0.035 else 0.0
        noise = rng.gauss(0.0, noise_amp * 0.72) + jump
        drift = 0.0
        vol_base = 12000
        dcvd_bias = 0
        vix_now = vix_base + rng.uniform(-0.35, 0.35)
        spread_pts = rng.uniform(1.2, 3.2)
        stale_flag = False
        bn_div_pct = 0.0

        if scenario == "MORNING_ORB_BULL_DRIVE":
            if i < t_orb:
                drift = 1.0 * math.sin(i * 0.6)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.5, wave_len=46)
                vol_base = 24000
        elif scenario == "MORNING_ORB_BEAR_BREAKDOWN":
            if i < t_orb:
                drift = -1.0 * math.sin(i * 0.6)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 2.5, wave_len=46)
                vol_base = 24000
        elif scenario == "GAP_UP_AND_GO":
            if i < t_orb:
                drift = rng.uniform(-0.4, 1.1)
                dcvd_bias = rng.randint(1200, 3800)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.15, wave_len=48)
                vol_base = 22000
        elif scenario == "GAP_UP_TRAP_AND_FILL":
            if i < 14:
                drift = rng.uniform(0.6, 1.9)
                dcvd_bias = rng.randint(-1200, 1400)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 2.3, wave_len=44)
                vol_base = 23000
        elif scenario == "GAP_DOWN_AND_FLUSH":
            if i < t_orb:
                drift = rng.uniform(-1.1, 0.4)
                dcvd_bias = -rng.randint(1200, 3800)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 2.35, wave_len=46)
                vol_base = 24000
        elif scenario == "GAP_DOWN_SNAPBACK_REVERSAL":
            if i < 28:
                drift = -rng.uniform(0.7, 1.8)
                dcvd_bias = -rng.randint(1200, 3500)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.6, wave_len=46)
                vol_base = 26000
        elif scenario == "SLOW_STAIRCASE_UPTREND":
            if i < 20:
                drift = rng.uniform(-0.5, 0.5)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 1.65, wave_len=52)
        elif scenario == "SLOW_STAIRCASE_DOWNTREND":
            if i < 20:
                drift = rng.uniform(-0.5, 0.5)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 1.65, wave_len=52)
        elif scenario == "PULLBACK_FLAG_CONTINUATION":
            if i < 60:
                drift = rng.uniform(1.2, 2.4)
                dcvd_bias = rng.randint(2800, 7200)
            elif i < 105:
                drift = -rng.uniform(0.6, 1.2)
                dcvd_bias = rng.randint(-2000, 500)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.25, wave_len=45)
                vol_base = 23000
        elif scenario == "BEAR_RALLY_LOWER_HIGH_FLUSH":
            if i < 60:
                drift = -rng.uniform(1.2, 2.4)
                dcvd_bias = -rng.randint(2800, 7200)
            elif i < 105:
                drift = rng.uniform(0.6, 1.2)
                dcvd_bias = rng.randint(-500, 2000)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 2.25, wave_len=45)
                vol_base = 23000
        elif scenario == "MIDDAY_BREAKOUT_FROM_RANGE":
            if i < t_mid:
                drift = 2.4 * math.sin(i * 0.42)
                dcvd_bias = rng.randint(-1200, 1200)
            else:
                dir_sign = 1.0 if (seed % 2 == 0) else -1.0
                drift, dcvd_bias = _wave_drift(i, dir_sign, 2.6, wave_len=42)
                vol_base = 26000
        elif scenario == "LATE_AFTERNOON_SHORT_COVERING":
            if i < 190:
                drift = 2.2 * math.sin(i * 0.36)
                dcvd_bias = rng.randint(-1300, 1300)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.9, wave_len=40)
                vol_base = 28000
        elif scenario == "EXPIRY_0DTE_MAXPAIN_PIN_CHOP":
            # Adversarial pin: occasional sharp fakeout bursts inside MaxPain tether
            burst = (5.0 * (1 if (i % 50) < 6 else -1)) if (i % 50) < 12 else 0.0
            drift = 2.8 * math.sin(i * 0.44) + burst
            dcvd_bias = rng.randint(-1800, 1800) if abs(burst) > 0 else rng.randint(-900, 900)
            vol_base = 9500
        elif scenario == "MIDDAY_DEAD_SIDEWAYS_BOX":
            drift = 1.5 * math.sin(i * 0.38)
            dcvd_bias = rng.randint(-900, 900)
            vol_base = 7500
        elif scenario == "STOP_HUNT_FAKEOUT_WHIPSAW":
            cycle = i % 34
            if cycle < 10:
                drift = rng.uniform(2.5, 3.8)
                dcvd_bias = rng.randint(-1200, 2200)  # Occasional borderline trap CVD!
            elif cycle < 20:
                drift = -rng.uniform(2.5, 3.8)
                dcvd_bias = rng.randint(-2200, 1200)
            else:
                drift = rng.uniform(-0.9, 0.9)
                dcvd_bias = rng.randint(-900, 900)
            noise *= 1.25
        elif scenario == "EXHAUSTION_CLIMAX_TOP_TRAP":
            if i < 45:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.1, wave_len=42)
            elif i < 56:
                drift = rng.uniform(6.0, 7.6)
                dcvd_bias = rng.randint(2500, 5500)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 2.6, wave_len=44)
        elif scenario == "FALSE_BREAKDOWN_BEAR_TRAP":
            if i < t_rev:
                drift = -rng.uniform(0.9, 1.9)
                dcvd_bias = -rng.randint(1000, 2600)
            else:
                drift, dcvd_bias = _wave_drift(i, 1.0, 2.65, wave_len=44)
                vol_base = 27000
        elif scenario == "MACRO_EVENT_RBI_TWO_WAY_WHIPSAW":
            if i < 45:
                drift = 1.8 * math.sin(i * 0.5)
                dcvd_bias = rng.randint(-1200, 1200)
            elif i < 88:
                drift = 9.0 * math.sin(i * 0.85)
                dcvd_bias = rng.randint(-3000, 3000)
                vix_now = vix_base + 4.0
                spread_pts = rng.uniform(4.0, 9.0)
            else:
                dir_sign = 1.0 if (seed % 2 == 0) else -1.0
                drift, dcvd_bias = _wave_drift(i, dir_sign, 2.55, wave_len=44)
                vix_now = max(14.5, vix_base - (i - 88) * 0.03)
                vol_base = 29000
        elif scenario == "VIX_CRUSH_IV_COLLAPSE":
            # Real impulse attempts WHILE VIX aggressively collapses -35% intraday (brutal Vega/Theta crush!)
            vix_now = max(14.0, vix_base - (i * 0.036))
            dir_sign = 1.0 if (seed % 2 == 0) else -1.0
            if i < 35:
                drift = dir_sign * 1.4
                dcvd_bias = int(dir_sign * rng.randint(2500, 5000))
            else:
                drift, dcvd_bias = _wave_drift(i, dir_sign, 1.5, wave_len=36)
        elif scenario == "FLASH_CRASH_WATERFALL":
            if i < 25:
                drift = -0.5 + math.sin(i * 0.45)
                dcvd_bias = -rng.randint(900, 2200)
            else:
                drift, dcvd_bias = _wave_drift(i, -1.0, 3.1, wave_len=46)
                vix_now = min(35.0, vix_base + (i - 25) * 0.04)
                spread_pts = rng.uniform(3.5, 7.6)
                vol_base = 34000
        elif scenario == "CRUDE_OIL_GEO_SHOCK_SELLOFF":
            drift, dcvd_bias = _wave_drift(i, -1.0, 2.25, wave_len=46)
            vol_base = 24000
        elif scenario == "FII_SQUEEZE_MELT_UP_TREND":
            drift, dcvd_bias = _wave_drift(i, 1.0, 2.55, wave_len=48)
            vol_base = 25000
        elif scenario == "WIDE_SPREAD_DATA_GLITCH_STRESS":
            drift = rng.uniform(1.5, 2.8) if (i % 2 == 0) else -rng.uniform(1.2, 2.4)
            spread_pts = rng.uniform(8.8, 15.5) if (i % 3 != 0) else rng.uniform(2.5, 4.5)
            stale_flag = (i % 6 == 0)
            dcvd_bias = rng.randint(-2000, 2000)
        elif scenario == "BANKNIFTY_DIVERGENCE_CHOP":
            drift = 1.1 if (i % 4 < 2) else -1.05
            bn_div_pct = -1.45
            dcvd_bias = rng.randint(-1500, 1500)
        elif scenario == "CLOSING_1505_BREAKOUT_EMBARGO":
            if i < 344:
                drift = 1.2 * math.sin(i * 0.35)
                dcvd_bias = rng.randint(-800, 800)
            else:
                drift = 4.5
                dcvd_bias = 9000

        step = drift + noise
        prev_px = px
        px = max(12000.0, px + step)
        bar_open = round(prev_px, 2)
        wick_hi = abs(rng.gauss(noise_amp * 1.1, 1.2))
        wick_lo = abs(rng.gauss(noise_amp * 1.1, 1.2))
        bar_hi = round(max(bar_open, px) + wick_hi, 2)
        bar_lo = round(min(bar_open, px) - wick_lo, 2)
        vol = int(vol_base * rng.uniform(0.75, 1.45))

        vwap_pv += px * vol
        vwap_vol += vol
        vwap_now = vwap_pv / max(1, vwap_vol)
        cvd_acc += dcvd_bias

        bars.append({
            "timestamp": base_ts + (i * 60),
            "open": bar_open,
            "high": bar_hi,
            "low": bar_lo,
            "close": round(px, 2),
            "volume": vol,
        })
        vwaps.append(vwap_now)

        day_chg_pct = round(((px - prev_close) / prev_close) * 100.0, 2)
        bn_chg_pct = round(day_chg_pct + bn_div_pct + rng.uniform(-0.14, 0.14), 2)
        per_bar_meta.append({
            "vix": round(vix_now, 2),
            "vix_chg_pct": round(((vix_now - vix_base) / max(1.0, vix_base)) * 100.0, 2),
            "dte": max(0.05, dte_start - (i / 1440.0)),
            "dcvd": dcvd_bias,
            "cvd": cvd_acc,
            "fut_prem": round(35.0 + (step * 4.5) + (18.0 if dcvd_bias > 2000 else (-35.0 if dcvd_bias < -2000 else 0.0)), 2),
            "day_chg_pct": day_chg_pct,
            "bn_chg_pct": bn_chg_pct,
            "spread": round(spread_pts, 2),
            "stale": stale_flag,
        })

    return {
        "scenario": scenario,
        "seed": seed,
        "base_spot": base_spot,
        "prev_close": prev_close,
        "pdh": pdh,
        "pdl": pdl,
        "bars": bars,
        "vwap_series": vwaps,
        "meta": per_bar_meta,
    }


def _build_bar_state_dict(
    sess: Dict[str, Any],
    idx: int,
    st: Dict[str, Any],
    chain: Dict[str, Any],
    gex_val: float,
    max_pain: float,
    pcr_val: float,
    session_ctx: Dict[str, Any],
    bn_st: Optional[Dict[str, Any]] = None,
    bn_spot_val: float = 0.0,
    bn_vwap_val: float = 0.0,
) -> Dict[str, Any]:
    """Builds a full 32-dimension state_dict matching StateBuilder schema for real factor auditing."""
    bar = sess["bars"][idx]
    m = sess["meta"][idx]
    spot = bar["close"]
    vwap = sess["vwap_series"][idx]
    day_chg = m["day_chg_pct"]
    bn_chg = m["bn_chg_pct"]
    dcvd = m["dcvd"]
    cvd = m["cvd"]
    d_price = round(spot - sess["bars"][idx - 1]["close"], 2)

    is_bull_tape = spot > vwap and dcvd > 1200 and st.get("momentum_5m_pts", 0.0) > 4.0
    is_bear_tape = spot < vwap and dcvd < -1200 and st.get("momentum_5m_pts", 0.0) < -4.0

    ad_ratio = 2.4 if is_bull_tape else (0.42 if is_bear_tape else 1.05)
    it_chg = round(day_chg * 0.9 if abs(bn_chg - day_chg) < 0.8 else -day_chg * 0.5, 2)
    hw_chg_base = day_chg if abs(bn_chg - day_chg) < 0.8 else round((day_chg + bn_chg) * 0.3, 2)
    hw_imb = 1.55 if is_bull_tape else (0.62 if is_bear_tape else 1.02)

    heavyweights = {
        sym: {"day_change_pct": round(hw_chg_base, 2), "weight": wt, "imbalance": hw_imb}
        for sym, wt in (
            ("HDFCBANK", 11.8),
            ("RELIANCE", 9.6),
            ("ICICIBANK", 8.2),
            ("INFY", 6.1),
            ("BHARTIARTL", 4.1),
            ("TCS", 3.9),
        )
    }

    macro_bias = 1.0 if is_bull_tape else (-1.0 if is_bear_tape else 0.0)
    bn_ltp = round(bn_spot_val, 2) if bn_spot_val > 0 else round(spot * 2.46, 2)
    bn_doc: Dict[str, Any] = {"ltp": bn_ltp, "day_change_pct": bn_chg}
    if bn_vwap_val > 0:
        bn_doc["vwap"] = round(bn_vwap_val, 2)
        bn_doc["spot_eq_vwap"] = round(bn_vwap_val, 2)
        bn_doc["dist_to_vwap"] = round(bn_ltp - bn_vwap_val, 2)
    if bn_st:
        bn_doc["short_term"] = bn_st

    return {
        "market_time": session_ctx["market_time"],
        "is_market_open": True,
        "market_session": session_ctx["market_session"],
        "new_entries_allowed": session_ctx["new_entries_allowed"],
        "session_context": session_ctx,
        "data_sources": {"data_age_seconds": 190.0 if m["stale"] else 1.2, "last_poll_ts": float(bar["timestamp"])},
        "expiry_context": {"dte_nifty": round(m["dte"], 3), "dte_nifty_fut": 21.0},
        "indices": {
            "NIFTY50": {
                "ltp": spot,
                "day_change_pct": day_chg,
                "vwap": round(vwap, 2),
                "spot_eq_vwap": round(vwap, 2),
                "dist_to_vwap": round(spot - vwap, 2),
                "futures_ltp": round(spot + m["fut_prem"], 2),
                "futures_premium": m["fut_prem"],
                "volume": bar["volume"] * 120,
                "delta_volume": bar["volume"],
                "delta_price_1m": d_price,
                "short_term": st,
            },
            "BANKNIFTY": bn_doc,
            "NIFTYIT": {"ltp": 32500.0, "day_change_pct": it_chg},
            "INDIAVIX": {"ltp": m["vix"], "pct_change": m["vix_chg_pct"]},
        },
        "options_data": {
            "NIFTY_GEX": gex_val,
            "NIFTY_MAXPAIN": max_pain,
            "NIFTY_CE_OI_SHIFT_15M": int(m.get("ce_oi_shift_15m", 0)),
            "NIFTY_PE_OI_SHIFT_15M": int(m.get("pe_oi_shift_15m", 0)),
            "chain": {"NIFTY": chain},
        },
        "orderflow": {
            "NIFTY_CVD": cvd,
            "delta_nifty_cvd_1m": dcvd,
            "delta_nifty_cvd_3m": m.get("dcvd_3m"),
            "NIFTY_PCR": pcr_val,
            "AD_RATIO": ad_ratio,
            "AD_ADVANCES": 38 if ad_ratio > 1.5 else (12 if ad_ratio < 0.6 else 25),
            "AD_DECLINES": 12 if ad_ratio > 1.5 else (38 if ad_ratio < 0.6 else 25),
        },
        "heavyweights": heavyweights,
        "heavyweights_meta": {
            "count": 6,
            "hw_momentum_5m_pct": float(m.get("hw_mom_5m_pct", 0.0)),
            "hw_momentum_15m_pct": float(m.get("hw_mom_15m_pct", 0.0)),
        },
        "macro": {
            "GIFT_NIFTY": round(spot + (65.0 * macro_bias), 1),
            "GIFT_NIFTY_change": round(55.0 * macro_bias, 1),
            "DXY": 104.2 if macro_bias >= 0 else 105.9,
            "CRUDE": 82.0 if macro_bias >= 0 else 96.5,
            "BOND_10Y": 4.25 if macro_bias >= 0 else 5.05,
        },
        "indian_news": [{"title": "Live global market & NSE liquidity feed active"}],
        "breaking_news": [],
        "institutional": {
            "fii_net_crores": 1250.0 if macro_bias > 0 else (-1450.0 if macro_bias < 0 else 120.0),
            "dii_net_crores": 900.0,
            "date": "SIM",
        },
        "prev_ohlc": {"NIFTY50": {"pdh": sess["pdh"], "pdl": sess["pdl"]}},
    }


def _passes_risk_entry_gates(
    decision: Dict[str, Any],
    st: Dict[str, Any],
    qi: Dict[str, Any],
    of: Dict[str, Any],
    opt_bid: float,
    opt_ask: float,
    data_age_sec: float,
    dte: float,
    orb_state: str,
    vix_chg_pct: float = 0.0,
    vix_ltp: float = 15.0,
    qsig: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """Applies exact production RiskManager entry guardrails; returns None if authorized or veto reason."""
    if data_age_sec > 120.0:
        return "STALE_MARKET_DATA"
    if RiskManager.is_spread_too_wide(opt_bid, opt_ask, max_pts=8.0, max_pct=4.5):
        return "SPREAD_TOO_WIDE"

    raw_action = str(decision.get("action") or "OBSERVE").upper()
    is_call = raw_action == "ENTER_CALL"
    is_put = raw_action == "ENTER_PUT"
    if not (is_call or is_put):
        return "NOT_ENTRY"

    if is_put and bool(st.get("late_put_chase")):
        return "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION"
    if is_call and bool(st.get("late_call_chase")):
        return "ANTI_LATE_CHASE:CALL_AT_EXHAUSTION"

    mom_5m = float(st.get("momentum_5m_pts") or 0.0)
    mom_15m = float(st.get("momentum_15m_pts") or 0.0)
    summary = ((decision.get("factor_audit") or {}).get("summary_metrics") or {})
    total_eval = int(summary.get("total_factors_evaluated") or 0)
    net_align = float(summary.get("net_alignment_pct") or 0.0)
    entry_conf = float(decision.get("entry_confidence") if decision.get("entry_confidence") is not None else (decision.get("confidence") or 0.0))
    has_cvd = "delta_nifty_cvd_1m" in of
    dcvd_1m = int(of.get("delta_nifty_cvd_1m") or 0)
    dcvd_3m = of.get("delta_nifty_cvd_3m")
    dcvd = int(round(0.55 * dcvd_1m + 0.45 * (float(dcvd_3m) / 3.0))) if dcvd_3m is not None else dcvd_1m

    squeeze_unwind_ok = RiskManager.is_verified_squeeze_breakout(
        is_call=is_call,
        is_put=is_put,
        orb_state=orb_state,
        mom_5m_signed=mom_5m,
        mom_15m_signed=mom_15m,
        dcvd=dcvd,
        has_cvd=has_cvd,
        qi=qi,
        entry_conf=entry_conf,
        net_align=net_align,
        total_eval=total_eval,
        idx_scale_v=1.0,
    )
    mean_rev_fade_ok = RiskManager.is_verified_mean_reversion_fade(
        is_call=is_call,
        is_put=is_put,
        orb_state=orb_state,
        st=st,
        qi=qi,
        mom_5m_signed=mom_5m,
        mom_15m_signed=mom_15m,
        dcvd=dcvd,
        has_cvd=has_cvd,
        idx_scale_v=1.0,
        qsig=qsig,
    )

    if is_call and (mom_5m < 5.0 or mom_15m < 15.0):
        return "SNIPER_WEAK_MOMENTUM"
    if is_put and (mom_5m > -5.0 or mom_15m > -15.0):
        return "SNIPER_WEAK_MOMENTUM"

    runway = float(st.get("runway_to_vwap_pts") or 0.0)
    is_counter_vwap = (is_call and runway >= 35.0) or (is_put and runway <= -35.0)
    if is_counter_vwap and not mean_rev_fade_ok:
        if is_call and (mom_5m < 15.0 or mom_15m < 0.0):
            return "COUNTER_TREND_UNCONFIRMED"
        if is_put and (mom_5m > -15.0 or mom_15m > 0.0):
            return "COUNTER_TREND_UNCONFIRMED"

    if is_call and dcvd < 1500:
        return "SNIPER_CVD_UNCONFIRMED"
    if is_put and dcvd > -1500:
        return "SNIPER_CVD_UNCONFIRMED"

    adx_val = st.get("adx14_5m")
    if adx_val is not None and float(adx_val) < 20.0 and not mean_rev_fade_ok:
        adx_f_val = float(adx_val)
        ema_c_adx = str(st.get("ema_cross_5m") or "").upper()
        mkt_st_adx = str(st.get("market_structure") or "").upper()
        brk_ovr_adx = str(qi.get("breakout_momentum_override") or "").upper()
        v_rev_call = is_call and ema_c_adx == "BULLISH" and mkt_st_adx in ("HH_HL_UPTREND", "BULLISH_CHOCH") and orb_state == "ABOVE_ORB_HIGH" and mom_15m >= 40.0 and mom_5m >= 10.0 and dcvd >= 2000
        v_rev_put = is_put and ema_c_adx == "BEARISH" and mkt_st_adx in ("LH_LL_DOWNTREND", "BEARISH_CHOCH") and orb_state == "BELOW_ORB_LOW" and mom_15m <= -40.0 and mom_5m <= -10.0 and dcvd <= -2000
        strong_orb = abs(mom_5m) >= 30.0 and abs(mom_15m) >= 35.0 and ((is_call and dcvd >= 2000) or (is_put and dcvd <= -2000))
        orb_trend_breakout = (
            adx_f_val >= 15.0
            and has_cvd
            and (
                (is_call and orb_state == "ABOVE_ORB_HIGH" and ema_c_adx == "BULLISH" and mkt_st_adx in ("HH_HL_UPTREND", "BULLISH_CHOCH") and mom_5m >= 12.0 and mom_15m >= 20.0 and runway <= -20.0 and dcvd >= 2000)
                or (is_put and orb_state == "BELOW_ORB_LOW" and ema_c_adx == "BEARISH" and mkt_st_adx in ("LH_LL_DOWNTREND", "BEARISH_CHOCH") and mom_5m <= -12.0 and mom_15m <= -20.0 and runway >= 20.0 and dcvd <= -2000)
            )
        )
        brk_override_ok = (is_call and brk_ovr_adx == "CALL_BREAKOUT_ADX_WAIVED" and orb_state == "ABOVE_ORB_HIGH") or (is_put and brk_ovr_adx == "PUT_BREAKOUT_ADX_WAIVED" and orb_state == "BELOW_ORB_LOW")
        if not (strong_orb or v_rev_call or v_rev_put or orb_trend_breakout or brk_override_ok):
            return "LOW_TREND_ADX:CHOP_GUARD"

    setup_u = str(decision.get("setup") or "").upper()
    consol_break_ok = (
        setup_u in ("CONSOLIDATION_EXPANSION_BREAKOUT", "VWAP_ACCEPTANCE_TREND_DRIVE")
        or bool(st.get("consolidation_breakout"))
        or bool(st.get("neutral_box_breakout"))
        or (
            float(st.get("or_width_pts") or 0.0) >= 85.0
            and (adx_val is None or float(adx_val) >= 18.0)
            and ((is_call and mom_15m >= 18.0 and mom_5m >= 8.0) or (is_put and mom_15m <= -18.0 and mom_5m <= -8.0))
            and ((is_call and dcvd >= 1500) or (is_put and dcvd <= -1500) or not has_cvd)
        )
    )
    if orb_state == "INSIDE_ORB" and not consol_break_ok and not mean_rev_fade_ok:
        if not (abs(mom_5m) >= 25.0 and abs(mom_15m) >= 30.0 and ((is_call and dcvd >= 2500) or (is_put and dcvd <= -2500))):
            return "ORB_INSIDE_CHOP_GUARD"

    if abs(mom_5m) >= 55.0:
        return "SNIPER_SPIKE_CHASE"

    gamma_reg = str(qi.get("gamma_regime") or "")
    oi_bias = str(qi.get("oi_flow_bias") or "")
    pin_risk = str(qi.get("pin_risk") or "")
    mp_dist = float(qi.get("max_pain_dist_pts") or 0.0)
    seller_trap = str(qi.get("seller_trap_risk") or "")
    strong_ovr = (adx_val is None or float(adx_val) >= 24.0) and abs(mom_5m) >= 30.0
    if gamma_reg == "LONG_GAMMA_PIN" and oi_bias == "STRADDLE_WRITING_PIN" and not strong_ovr and not mean_rev_fade_ok:
        return "SELLER_WALL_TRAP:STRADDLE_PIN"
    if ((is_put and seller_trap == "HIGH_PUT_WRITER_FLOOR") or (is_call and seller_trap == "HIGH_CALL_WRITER_CAP")) and not strong_ovr:
        return "SELLER_WALL_TRAP:WRITER_DEFENSE"
    if gamma_reg == "LONG_GAMMA_PIN" and pin_risk in ("MODERATE", "HIGH") and not mean_rev_fade_ok:
        opp_pin = (is_call and mp_dist > 10.0) or (is_put and mp_dist < -10.0)
        if opp_pin and not (abs(mom_15m) >= 35.0 and ((is_call and orb_state == "ABOVE_ORB_HIGH") or (is_put and orb_state == "BELOW_ORB_LOW"))):
            return "GAMMA_PIN_HEADWIND"

    # Shared VIX-Crush, Event VIX-Spike, Counter-ORB, and High-VIX VWAP-Magnet shields (exact RiskManager parity)
    shield_veto = RiskManager.evaluate_high_precision_entry_shields(
        is_call=is_call,
        is_put=is_put,
        orb_state=orb_state,
        mom_5m_signed=mom_5m,
        mom_15m_signed=mom_15m,
        dcvd=dcvd,
        has_cvd=has_cvd,
        adx_val=adx_val,
        vix_chg_pct=vix_chg_pct,
        vix_ltp=vix_ltp,
        runway_to_vwap=st.get("runway_to_vwap_pts"),
        idx_scale_v=1.0,
        squeeze_ok=squeeze_unwind_ok,
        counter_orb_reversion_ok=mean_rev_fade_ok,
    )
    if shield_veto:
        return shield_veto.split(":")[0]

    struct_veto = RiskManager.evaluate_extended_trend_and_flow_guards(
        is_call=is_call,
        is_put=is_put,
        st=st,
        qi=qi,
        mom_5m_signed=mom_5m,
        mom_15m_signed=mom_15m,
        dcvd=dcvd,
        has_cvd=has_cvd,
        squeeze_unwind_ok=squeeze_unwind_ok,
        mean_rev_fade_ok=mean_rev_fade_ok,
        idx_scale_v=1.0,
    )
    if struct_veto:
        return struct_veto.split(":")[0]

    return None


def evaluate_bar_session(sess: Dict[str, Any]) -> Dict[str, Any]:
    """Executes one complete bar-by-bar session (used identically for simulated regimes & real Upstox NSE days)."""
    scenario = str(sess["scenario"])
    seed = int(sess["seed"])
    rng = random.Random(seed + 99991)
    llm_guard = LLMClient()
    llm_guard.min_confidence = 90

    bars = sess["bars"]
    vwaps = sess["vwap_series"]
    meta_list = sess["meta"]
    pdh = sess["pdh"]
    pdl = sess["pdl"]
    prev_close = sess["prev_close"]

    trades: List[Dict[str, Any]] = []
    block_counts: Counter[str] = Counter()
    raw_proposals = 0
    raw_naive_wins = 0
    raw_naive_total = 0

    daily_trades = 0
    daily_pnl = 0.0
    consec_losses = 0
    halted_today = False
    cooldown_until = -1
    open_pos: Optional[Dict[str, Any]] = None
    last_st_latency_ms_sum = 0.0
    eval_calls = 0

    for i in range(16, len(bars) - 1):
        bar = bars[i]
        m = meta_list[i]
        spot = bar["close"]
        vwap = vwaps[i]
        hh = 9 + ((15 + i) // 60)
        mm = (15 + i) % 60
        m_time = f"{hh:02d}:{mm:02d}:00"
        mkt_session = "CLOSING_WINDOW" if hh > 15 or (hh == 15 and mm >= 5) else ("SQUARE_OFF_ONLY" if hh == 15 and mm >= 15 else "MID_SESSION")
        session_ctx = {
            "market_time": m_time,
            "trade_date": "2026-12-04",
            "day_of_week": "Friday",
            "is_market_open": True,
            "market_session": mkt_session,
            "new_entries_allowed": i < 345,
            "square_off_window": i >= 355,
        }

        # Monitor active open position every minute with conservative intrabar OHLC checks
        if open_pos is not None:
            bars_held = i - open_pos["entry_bar"]
            flag = "c" if open_pos["side"] == "CALL" else "p"
            strike = open_pos["strike"]
            entry_opt = open_pos["entry_opt"]
            vix_now = m["vix"]
            dte_now = m["dte"]
            best_spot = bar["high"] if open_pos["side"] == "CALL" else bar["low"]
            worst_spot = bar["low"] if open_pos["side"] == "CALL" else bar["high"]

            cur_mid, cur_dl, _, _, _ = _bs_option_metrics(flag, spot, strike, dte_now, vix_now)
            best_mid, _, _, _, _ = _bs_option_metrics(flag, best_spot, strike, dte_now, vix_now)
            worst_mid, _, _, _, _ = _bs_option_metrics(flag, worst_spot, strike, dte_now, vix_now)

            half_sprd = m["spread"] * 0.45
            cur_bid = max(1.0, round(cur_mid - half_sprd, 2))
            best_bid = max(1.0, round(best_mid - half_sprd, 2))
            worst_bid = max(1.0, round(worst_mid - half_sprd, 2))

            # Causal non-lookahead monitoring: test prior-bar SL/TSL before updating intrabar peak from bar[i] high
            st_live = compute_short_term_technicals(
                bars[max(0, i - 140) : i + 1], spot=spot, vwap=vwap, pdh=pdh, pdl=pdl, prev_close=prev_close, vix_ltp=vix_now, is_open=True, session_date=str(sess.get("session_date") or "")
            )
            atr_5m = float(st_live.get("atr_5m_pts") or 20.0)
            tight_mode = dte_now < 0.6
            sl_dist = RiskManager.compute_dynamic_sl_distance(entry_opt, abs(open_pos["entry_delta"]), atr_5m, tight_mode=tight_mode)
            hard_sl = max(1.0, round(entry_opt - sl_dist, 2))
            ema9_live = st_live.get("ema9_5m")
            ema9_hold_runner = bool(
                ema9_live is not None
                and (
                    (open_pos["side"] == "CALL" and spot >= float(ema9_live) + 3.0)
                    or (open_pos["side"] == "PUT" and spot <= float(ema9_live) - 3.0)
                )
            )
            be_pct = 0.145 if ema9_hold_runner else 0.11
            be_cap_pts = round((1075.0 if ema9_hold_runner else 1020.0) / 65.0, 2)
            be_trigger = min(be_cap_pts, max(15.5, round(sl_dist * 1.1, 2), round(entry_opt * be_pct, 2)))
            be_floor = round(entry_opt + 4.5, 2)
            if open_pos["be_locked"]:
                hard_sl = max(hard_sl, be_floor)
            tsl_trig, tsl_trail = RiskManager.compute_dynamic_tsl_params(entry_opt, abs(open_pos["entry_delta"]), atr_5m, tight_mode=tight_mode)

            exit_reason: Optional[str] = None
            exit_px = cur_bid
            slippage = 0.55 if vix_now < 20.0 else 1.05

            if bars_held >= 1 and worst_bid <= hard_sl:
                exit_reason = "BE_COST_LOCK" if (open_pos["be_locked"] and hard_sl >= entry_opt) else "ATR_HARD_SL"
                # Exchange resting SL order fills near trigger (capped at worst intrabar bid with realistic slippage)
                sl_slip = slippage * (1.8 if (hard_sl - worst_bid) >= 25.0 else 1.0)
                exit_px = max(1.0, round(max(worst_bid, hard_sl - sl_slip), 2))
            elif open_pos["trailing_sl"] > 0 and worst_bid <= open_pos["trailing_sl"]:
                exit_reason = "TRAILING_SL"
                exit_px = max(1.0, round(max(worst_bid, open_pos["trailing_sl"] - slippage), 2))
            else:
                open_pos["high_opt"] = max(open_pos["high_opt"], best_bid)
                open_pos["low_opt"] = min(open_pos["low_opt"], worst_bid)
                profit_pts = open_pos["high_opt"] - entry_opt
                if profit_pts >= be_trigger:
                    open_pos["be_locked"] = True
                    hard_sl = max(hard_sl, be_floor)

                # Partial 50% TP on >= 2 lots cleanly
                if open_pos["rem_lots"] >= 2 and not open_pos["partial_taken"] and (best_bid - entry_opt) >= round(tsl_trig * 1.4, 2):
                    book_lots = open_pos["rem_lots"] // 2
                    partial_px = round(entry_opt + round(tsl_trig * 1.4, 2) - 0.35, 2)
                    open_pos["realized_partial_pnl"] += (partial_px - entry_opt) * NIFTY_LOT * book_lots
                    open_pos["partial_lots"] += book_lots
                    open_pos["partial_px_sum"] += partial_px * book_lots
                    open_pos["rem_lots"] -= book_lots
                    open_pos["partial_taken"] = True
                    open_pos["trailing_sl"] = max(open_pos["trailing_sl"], be_floor)

                eff_tsl_trig = max(round(sl_dist * 1.55, 2), round(tsl_trig * 1.25, 2) if ema9_hold_runner else tsl_trig)
                if profit_pts >= eff_tsl_trig:
                    eff_trail = round(tsl_trail * 1.30, 2) if ema9_hold_runner else tsl_trail
                    if profit_pts >= sl_dist * 2.2:
                        lock_ratio = 0.56 if ema9_hold_runner else 0.62
                        r_floor = entry_opt + max(4.5, sl_dist * 1.25)
                        eff_trail = min(eff_trail, max(6.0, round(0.85 * abs(open_pos["entry_delta"]) * atr_5m, 2)))
                    else:
                        lock_ratio = 0.42 if ema9_hold_runner else 0.48
                        r_floor = entry_opt + max(4.5, sl_dist * 0.55)
                    pct_lock = round(entry_opt + max(4.5, profit_pts * lock_ratio), 2)
                    open_pos["trailing_sl"] = max(open_pos["trailing_sl"], be_floor, r_floor, round(open_pos["high_opt"] - eff_trail, 2), pct_lock)

                if i >= 355:
                    exit_reason = "EOD_SQUARE_OFF"
                    exit_px = max(1.0, round(cur_bid - 0.4, 2))
                elif bars_held >= 2:
                    ema9_v = st_live.get("ema9_5m")
                    mom5_v = float(st_live.get("momentum_5m_pts") or 0.0)
                    mom15_v = float(st_live.get("momentum_15m_pts") or 0.0)
                    red_gb = (cur_bid <= entry_opt * 0.985) or (cur_bid < entry_opt and (open_pos["high_opt"] - cur_bid) >= 8.0)
                    if red_gb and ema9_v is not None:
                        red_deep = cur_bid <= entry_opt * 0.96
                        put_vwap_flip = vwap > 0 and spot > (vwap + 4.0) and red_deep and mom5_v >= 18.0
                        call_vwap_flip = vwap > 0 and spot < (vwap - 4.0) and red_deep and mom5_v <= -18.0
                        if open_pos["side"] == "PUT" and spot > float(ema9_v) + 2.0 and mom5_v >= 15.0 and (mom15_v >= 10.0 or put_vwap_flip) and m["dcvd"] > 2500:
                            exit_reason = "THESIS_INVALIDATION"
                            exit_px = max(1.0, round(cur_bid - slippage, 2))
                        elif open_pos["side"] == "CALL" and spot < float(ema9_v) - 2.0 and mom5_v <= -15.0 and (mom15_v <= -10.0 or call_vwap_flip) and m["dcvd"] < -2500:
                            exit_reason = "THESIS_INVALIDATION"
                            exit_px = max(1.0, round(cur_bid - slippage, 2))
                if not exit_reason and bars_held >= 16 and (open_pos["high_opt"] - open_pos["low_opt"]) <= 6.0 and abs(cur_bid - entry_opt) <= 4.0:
                    exit_reason = "THETA_STAGNATION"
                    exit_px = max(1.0, round(cur_bid - 0.35, 2))

            if exit_reason:
                rem_pnl = (exit_px - entry_opt) * NIFTY_LOT * open_pos["rem_lots"]
                total_lots = open_pos["total_lots"]
                brokerage_stt = 70.0 + (35.0 * total_lots)
                net_pnl = round(open_pos["realized_partial_pnl"] + rem_pnl - brokerage_stt, 2)
                w_exit = round((open_pos["partial_px_sum"] + exit_px * open_pos["rem_lots"]) / max(1, total_lots), 2)
                trades.append(
                    asdict(
                        SimTrade(
                            scenario=scenario,
                            seed=seed,
                            side=open_pos["side"],
                            symbol=open_pos["symbol"],
                            entry_bar=open_pos["entry_bar"],
                            exit_bar=i,
                            entry_opt_px=entry_opt,
                            exit_opt_px=w_exit,
                            lots=total_lots,
                            qty=total_lots * NIFTY_LOT,
                            partial_taken=open_pos["partial_taken"],
                            exit_reason=exit_reason,
                            net_pnl_inr=net_pnl,
                            hold_bars=bars_held,
                            vix_at_entry=open_pos["vix_entry"],
                            dte_at_entry=open_pos["dte_entry"],
                            confidence=open_pos["conf"],
                        )
                    )
                )
                daily_pnl += net_pnl
                if net_pnl <= 0:
                    consec_losses += 1
                    cooldown_until = i + (2 if exit_reason == "THESIS_INVALIDATION" else 14)
                else:
                    consec_losses = 0
                    cooldown_until = i + 5
                if daily_pnl <= -5000.0 or consec_losses >= 5 or (consec_losses >= 3 and daily_pnl <= -3250.0):
                    halted_today = True
                elif consec_losses >= 3:
                    cooldown_until = max(cooldown_until, i + 30)
                open_pos = None
            continue

        if halted_today or daily_trades >= 5 or i < cooldown_until:
            continue

        # Evaluate every minute once opening range begins or aggressively test proposals
        t0 = time.perf_counter()
        sess_date_str = str(sess.get("session_date") or "")
        st = compute_short_term_technicals(
            bars[max(0, i - 140) : i + 1],
            spot=spot,
            vwap=vwap,
            pdh=pdh,
            pdl=pdl,
            prev_close=prev_close,
            vix_ltp=m["vix"],
            is_open=True,
            session_date=sess_date_str,
        )
        bn_bars_s = sess.get("bn_bars")
        bn_vwaps_s = sess.get("bn_vwap_series")
        bn_st = None
        bn_spot_v = 0.0
        bn_vwap_v = 0.0
        if bn_bars_s and i < len(bn_bars_s):
            bn_spot_v = float(bn_bars_s[i]["close"])
            bn_vwap_v = float(bn_vwaps_s[i]) if (bn_vwaps_s and i < len(bn_vwaps_s)) else bn_spot_v
            bn_st = compute_short_term_technicals(
                bn_bars_s[max(0, i - 140) : i + 1],
                spot=bn_spot_v,
                vwap=bn_vwap_v,
                prev_close=float(sess.get("bn_prev_close") or bn_bars_s[0]["open"]),
                vix_ltp=m["vix"],
                is_open=True,
                session_date=sess_date_str,
            )

        # Keep realistic 3-5 bar impulse pacing for proposing entries so we test both good and trap setups cleanly
        mom5 = float(st.get("momentum_5m_pts") or 0.0)
        mom15 = float(st.get("momentum_15m_pts") or 0.0)
        propose_call = mom5 >= 4.0 or (spot > vwap and rng.random() < 0.14)
        propose_put = mom5 <= -4.0 or (spot < vwap and rng.random() < 0.14)
        if not (propose_call or propose_put):
            continue

        raw_dir_side = "CALL" if (propose_call and (not propose_put or mom5 >= 0)) else "PUT"
        raw_action = "ENTER_CALL" if raw_dir_side == "CALL" else "ENTER_PUT"
        raw_proposals += 1

        # Also score raw unguarded baseline at the same bar (+12 bars forward) to measure guardrail alpha
        fwd_idx = min(len(bars) - 1, i + 12)
        fwd_move = bars[fwd_idx]["close"] - spot
        raw_naive_total += 1
        if (raw_dir_side == "CALL" and fwd_move > 12.0) or (raw_dir_side == "PUT" and fwd_move < -12.0):
            raw_naive_wins += 1

        atm = int(round(spot / 50.0)) * 50
        ce_p, ce_d, _, _, ce_v = _bs_option_metrics("c", spot, atm, m["dte"], m["vix"])
        pe_p, pe_d, _, _, pe_v = _bs_option_metrics("p", spot, atm, m["dte"], m["vix"] + 0.6)
        bull_flow = spot > vwap and m["dcvd"] > 1200
        bear_flow = spot < vwap and m["dcvd"] < -1200
        chain: Dict[str, Any] = {}
        for off in (-150, -100, -50, 0, 50, 100, 150):
            k_s = atm + off
            c_l, c_dl, _, c_th, c_vg = _bs_option_metrics("c", spot, k_s, m["dte"], m["vix"])
            p_l, p_dl, _, p_th, p_vg = _bs_option_metrics("p", spot, k_s, m["dte"], m["vix"] + 0.6)
            ce_doi = -280_000 if bull_flow and off == 0 else (340_000 if bear_flow or scenario == "EXPIRY_0DTE_MAXPAIN_PIN_CHOP" else 60_000)
            pe_doi = 320_000 if bull_flow or scenario == "EXPIRY_0DTE_MAXPAIN_PIN_CHOP" else (-280_000 if bear_flow else 60_000)
            chain[f"{k_s}CE"] = {
                "ltp": c_l,
                "delta_ltp_1m": round(mom5 * 0.12, 2),
                "volume": 500_000,
                "oi": 4_500_000 if off == 100 else 1_200_000,
                "delta_oi": ce_doi,
                "delta": c_dl,
                "theta": c_th,
                "vega": c_vg,
                "iv": m["vix"],
                "tbq": 180_000 if bull_flow else 80_000,
                "tsq": 95_000 if bull_flow else 120_000,
                "bid": max(1.0, round(c_l - m["spread"] * 0.45, 2)),
                "ask": round(c_l + m["spread"] * 0.55, 2),
                "bid_ask_spread": m["spread"],
            }
            chain[f"{k_s}PE"] = {
                "ltp": p_l,
                "delta_ltp_1m": round(-mom5 * 0.12, 2),
                "volume": 500_000,
                "oi": 4_500_000 if off == -100 else 1_200_000,
                "delta_oi": pe_doi,
                "delta": p_dl,
                "theta": p_th,
                "vega": p_vg,
                "iv": m["vix"] + 0.6,
                "tbq": 180_000 if bear_flow else 80_000,
                "tsq": 95_000 if bear_flow else 120_000,
                "bid": max(1.0, round(p_l - m["spread"] * 0.45, 2)),
                "ask": round(p_l + m["spread"] * 0.55, 2),
                "bid_ask_spread": m["spread"],
            }

        if scenario in ("EXPIRY_0DTE_MAXPAIN_PIN_CHOP", "MIDDAY_DEAD_SIDEWAYS_BOX", "EXHAUSTION_CLIMAX_TOP_TRAP"):
            gex_val = 45e9
            max_pain = sess["base_spot"]
            pcr_val = 1.02
        elif scenario in ("FALSE_BREAKDOWN_BEAR_TRAP",):
            gex_val = 30e9
            max_pain = spot + 90.0
            pcr_val = 1.45
        elif bull_flow:
            gex_val = -32e9
            max_pain = spot - 90.0
            pcr_val = 1.32
        elif bear_flow:
            gex_val = -35e9
            max_pain = spot + 90.0
            pcr_val = 0.68
        else:
            gex_val = 12e9
            max_pain = spot
            pcr_val = 0.96

        state_dict = _build_bar_state_dict(
            sess, i, st, chain, gex_val, max_pain, pcr_val, session_ctx,
            bn_st=bn_st, bn_spot_val=bn_spot_v, bn_vwap_val=bn_vwap_v,
        )
        # Attach real Volume Profile (POC/VAH/VAL) & Macro Event / Flash-Shock Embargo on real NSE replays
        if sess.get("use_quant_alpha_only"):
            bar_dt = datetime.datetime.fromtimestamp(int(bar["timestamp"]), IST)
            state_dict["indices"]["NIFTY50"]["volume_profile"] = compute_volume_profile(
                bars[max(0, i - 180) : i + 1], spot=spot, session_date=sess_date_str, is_banknifty=False
            )
            state_dict["macro_embargo"] = evaluate_macro_event_embargo(
                now_ist=bar_dt,
                candles=bars[max(0, i - 25) : i + 1],
                atr_5m_pts=st.get("atr_5m_pts"),
                is_banknifty=False,
            )
        qi = compute_institutional_quant_intel(state_dict)
        state_dict["quant_intel"] = qi
        qsig = evaluate_quant_alpha(state_dict, "NIFTY50")
        state_dict["quant_signal"] = qsig
        audit = compute_32_factor_audit(state_dict)
        last_st_latency_ms_sum += (time.perf_counter() - t0) * 1000.0
        eval_calls += 1

        # If deterministic QuantAlphaEngine fires an institutional playbook (including Reversals!), follow it;
        # otherwise test noisy proposal against all guards (stress-testing trap rejection!)
        use_alpha_only = bool(sess.get("use_quant_alpha_only", False))
        if qsig["recommended_action"] in ("ENTER_CALL", "ENTER_PUT"):
            raw_action = qsig["recommended_action"]
            raw_dir_side = "CALL" if raw_action == "ENTER_CALL" else "PUT"
            base_conf = int(qsig["signal_confidence"])
            setup_tag = (
                "REVERSAL_TOP_FADE_PUT"
                if (qsig["is_reversal_play"] and raw_dir_side == "PUT")
                else ("REVERSAL_BOTTOM_FADE_CALL" if qsig["is_reversal_play"] else qsig["playbook"])
            )
        elif use_alpha_only:
            block_counts["ALPHA_NO_EDGE"] += 1
            continue
        else:
            align_pct = float(audit["summary_metrics"]["net_alignment_pct"])
            base_conf = int(min(97, max(78, 65 + (align_pct * 0.30) + rng.randint(-4, 5))))
            setup_tag = "ORB_GAP_GO" if st.get("orb_state") != "INSIDE_ORB" else "SCALP_REVERSAL_WITH_FLOW"

        itm_strike = (atm - 100) if raw_dir_side == "CALL" else (atm + 100)
        entry_opt_sym = f"{itm_strike}{'CE' if raw_dir_side == 'CALL' else 'PE'}"
        entry_q = chain.get(entry_opt_sym) or {}
        dec = {
            "action": raw_action,
            "direction": "BULLISH" if raw_dir_side == "CALL" else "BEARISH",
            "symbol": f"OPT:NIFTY:{entry_opt_sym}",
            "confidence": base_conf,
            "entry_confidence": base_conf,
            "lots": 2 if base_conf >= 94 else 1,
            "setup": setup_tag,
        }
        validated = llm_guard._enforce_contract1(
            dec,
            session_ctx=session_ctx,
            server_factor_audit=audit,
            has_open_position=False,
        )
        if not validated["risk_controls"]["execution_authorized"]:
            for r in validated["risk_controls"].get("block_reasons") or ["CONTRACT1_BLOCKED"]:
                block_counts[r.split(":")[0]] += 1
            continue

        veto = _passes_risk_entry_gates(
            validated,
            st,
            qi,
            state_dict["orderflow"],
            opt_bid=float(entry_q.get("bid") or 0.0),
            opt_ask=float(entry_q.get("ask") or 0.0),
            data_age_sec=state_dict["data_sources"]["data_age_seconds"],
            dte=m["dte"],
            orb_state=str(st.get("orb_state") or ""),
            vix_chg_pct=float(m.get("vix_chg_pct") or 0.0),
            vix_ltp=float(m.get("vix") or 15.0),
            qsig=qsig,
        )
        if veto:
            block_counts[veto.split(":")[0]] += 1
            continue

        # Deep ITM target strike (Delta ~0.65-0.75) + Ask/Slippage Entry Fill + Risk-Budget Sizing
        flag = "c" if raw_dir_side == "CALL" else "p"
        entry_mid, entry_dl, _, _, _ = _bs_option_metrics(flag, spot, itm_strike, m["dte"], m["vix"])
        ask_slip = round(m["spread"] * 0.55 + (0.45 if m["vix"] < 20.0 else 0.85), 2)
        entry_fill = round(entry_mid + ask_slip, 2)
        vix_chg_sz = float(m.get("vix_chg_pct") or 0.0)
        max_lots = max(1, int(getattr(settings, "AI_MAX_LOTS", 1) or 1))
        lots = 1 if (m["vix"] >= 20.5 or vix_chg_sz <= -8.0 or consec_losses >= 1 or daily_pnl < 0.0) else min(max_lots, int(validated["lots"]))

        open_pos = {
            "side": raw_dir_side,
            "symbol": validated["symbol"],
            "strike": itm_strike,
            "entry_bar": i,
            "entry_spot": spot,
            "entry_opt": entry_fill,
            "entry_delta": entry_dl,
            "high_opt": entry_fill,
            "low_opt": entry_fill,
            "be_locked": False,
            "trailing_sl": 0.0,
            "partial_taken": False,
            "realized_partial_pnl": 0.0,
            "partial_lots": 0,
            "partial_px_sum": 0.0,
            "total_lots": lots,
            "rem_lots": lots,
            "vix_entry": m["vix"],
            "dte_entry": m["dte"],
            "conf": int(validated["confidence"]),
        }
        daily_trades += 1

    return {
        "scenario": scenario,
        "seed": seed,
        "trades": trades,
        "raw_proposals": raw_proposals,
        "raw_naive_wins": raw_naive_wins,
        "raw_naive_total": raw_naive_total,
        "blocks": dict(block_counts),
        "avg_eval_ms": (last_st_latency_ms_sum / eval_calls) if eval_calls else 0.0,
        "eval_calls": eval_calls,
    }


def simulate_one_session(args: Tuple[str, int]) -> Dict[str, Any]:
    """Worker entry point synthesizing & running one 360-minute scenario."""
    scenario, seed = args
    return evaluate_bar_session(_synthesize_world_session(scenario, seed))


def run_real_nse_history_replay(days_back: int = 58) -> Dict[str, Any]:
    """
    Fetches up to ~40 real Upstox V3 historical 1m NSE trading days for BOTH NIFTY50 & BANKNIFTY + INDIAVIX
    and replays EVERY trading day using our real QuantAlphaEngine + RiskManager + Black-Scholes stack!
    """
    from data_ingestion.live_market_poller import LiveMarketPoller

    poller = LiveMarketPoller()
    nifty_1m = poller._fetch_upstox_candles_sync("NIFTY50", "1m", days_back, "%H:%M", max_bars=20000)
    if len(nifty_1m) < 300:
        nifty_1m = poller._fetch_real_candles_sync("NIFTY50", "1m", "1M", max_bars=12000)
    bn_1m = poller._fetch_upstox_candles_sync("BANKNIFTY", "1m", days_back, "%H:%M", max_bars=20000)
    vix_1h = poller._fetch_upstox_candles_sync("INDIAVIX", "1h", days_back + 5, "%H:%M", max_bars=4000)
    if len(nifty_1m) < 60:
        return {"days": 0, "trades": 0, "net_pnl_inr": 0.0, "win_rate_pct": 0.0, "status": "NO_LIVE_HIST"}

    vix_by_ts = [(int(b["timestamp"]), float(b["close"])) for b in vix_1h] if vix_1h else []
    by_day: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    bn_by_day: Dict[str, Dict[int, Dict[str, Any]]] = defaultdict(dict)
    for b in nifty_1m:
        d_key = datetime.datetime.fromtimestamp(int(b["timestamp"]), IST).date().isoformat()
        by_day[d_key].append(b)
    for b in bn_1m:
        d_key = datetime.datetime.fromtimestamp(int(b["timestamp"]), IST).date().isoformat()
        bn_by_day[d_key][int(b["timestamp"])] = b

    day_rows: List[Dict[str, Any]] = []
    all_trades: List[Dict[str, Any]] = []
    prev_day_close = 0.0
    prev_day_high = 0.0
    prev_day_low = 0.0
    bn_prev_close = 0.0

    for d_key, raw_bars in sorted(by_day.items()):
        if len(raw_bars) < 60:
            if raw_bars:
                prev_day_close = float(raw_bars[-1]["close"])
                prev_day_high = max(float(b["high"]) for b in raw_bars)
                prev_day_low = min(float(b["low"]) for b in raw_bars)
            continue
        bars = [
            {
                **b,
                "volume": max(12000, int(b.get("volume") or int(14000 + abs(float(b["close"]) - float(b["open"])) * 650))),
            }
            for b in raw_bars[:360]
        ]
        # Align BankNifty bars timestamp-by-timestamp for real SMT divergence
        bn_map = bn_by_day.get(d_key) or {}
        bn_bars: List[Dict[str, Any]] = []
        bn_vwaps: List[float] = []
        bn_pv, bn_v = 0.0, 0
        last_bn: Optional[Dict[str, Any]] = None
        for nb in bars:
            bb = bn_map.get(int(nb["timestamp"])) or last_bn
            if bb is not None:
                last_bn = bb
                b_vol = max(6000, int(bb.get("volume") or int(8000 + abs(float(bb["close"]) - float(bb["open"])) * 250)))
                bn_pv += float(bb["close"]) * b_vol
                bn_v += b_vol
                bn_bars.append({**bb, "volume": b_vol})
                bn_vwaps.append(bn_pv / max(1, bn_v))

        p_close = prev_day_close if prev_day_close > 0 else float(bars[0]["open"])
        pdh = prev_day_high if prev_day_high > 0 else max(float(b["high"]) for b in bars[:30]) + 60.0
        pdl = prev_day_low if prev_day_low > 0 else min(float(b["low"]) for b in bars[:30]) - 60.0
        bn_p_close = bn_prev_close if bn_prev_close > 0 else (float(bn_bars[0]["open"]) if bn_bars else 0.0)

        # Realistic NSE Tuesday weekly expiry DTE by day of week (Tue=0.35, Wed=4.5, Thu=3.5, Fri=2.5, Mon=1.3)
        wd = datetime.date.fromisoformat(d_key).weekday()
        day_dte_start = {1: 0.35, 2: 4.5, 3: 3.5, 4: 2.5, 0: 1.3}.get(wd, 2.5)

        vwap_pv, vwap_v, cvd_acc = 0.0, 0, 0
        vwaps: List[float] = []
        meta: List[Dict[str, Any]] = []
        dcvd_hist: List[int] = []
        base_vix = 15.0
        if vix_by_ts:
            t0 = int(bars[0]["timestamp"])
            near_v = [v for ts, v in vix_by_ts if ts <= t0]
            if near_v:
                base_vix = near_v[-1]

        for idx_b, b in enumerate(bars):
            px = float(b["close"])
            op = float(b["open"])
            hi = float(b["high"])
            lo = float(b["low"])
            vol = int(b["volume"])
            vwap_pv += px * vol
            vwap_v += vol
            vwaps.append(vwap_pv / vwap_v)
            body = px - op
            # Candle Close-Location-Value (CLV) orderflow proxy for realistic 1m/3m CVD
            clv = (((px - lo) - (hi - px)) / max(1.0, hi - lo))
            prev3_px = float(bars[max(0, idx_b - 3)]["close"])
            dcvd = int(max(-9000, min(9000, (clv * 4500.0) + (body * 420.0) + ((px - prev3_px) * 140.0))))
            dcvd_hist.append(dcvd)
            dcvd_3m = sum(dcvd_hist[-3:])
            cvd_acc += dcvd
            v_now = base_vix
            if vix_by_ts:
                tb = int(b["timestamp"])
                near_b = [v for ts, v in vix_by_ts if ts <= tb]
                if near_b:
                    v_now = near_b[-1]
            chg_pct = round(((px - p_close) / max(1.0, p_close)) * 100.0, 2)
            bn_chg = round(((float(bn_bars[idx_b]["close"]) - bn_p_close) / max(1.0, bn_p_close)) * 100.0, 2) if (bn_bars and idx_b < len(bn_bars) and bn_p_close > 0) else chg_pct
            meta.append({
                "vix": round(v_now, 2),
                "vix_chg_pct": round(((v_now - base_vix) / max(1.0, base_vix)) * 100.0, 2),
                "dte": max(0.08, day_dte_start - (idx_b / 1440.0)),
                "dcvd": dcvd,
                "dcvd_3m": dcvd_3m,
                "cvd": cvd_acc,
                "fut_prem": round(35.0 + body * 3.0, 2),
                "day_chg_pct": chg_pct,
                "bn_chg_pct": bn_chg,
                "spread": 1.6,
                "stale": False,
            })

        res = evaluate_bar_session({
            "scenario": f"REAL_NSE_{d_key}",
            "session_date": d_key,
            "seed": abs(hash(d_key)) % 100000,
            "base_spot": float(bars[0]["open"]),
            "prev_close": p_close,
            "pdh": pdh,
            "pdl": pdl,
            "bars": bars,
            "vwap_series": vwaps,
            "bn_bars": bn_bars if len(bn_bars) == len(bars) else None,
            "bn_vwap_series": bn_vwaps if len(bn_vwaps) == len(bars) else None,
            "bn_prev_close": bn_p_close,
            "meta": meta,
            "use_quant_alpha_only": True,
        })
        trs = res["trades"]
        all_trades.extend(trs)
        d_pnl = sum(t["net_pnl_inr"] for t in trs)
        day_rows.append({"date": d_key, "bars": len(bars), "trades": len(trs), "pnl": round(d_pnl, 2), "trade_details": trs})
        prev_day_close = float(raw_bars[-1]["close"])
        prev_day_high = max(float(b["high"]) for b in raw_bars)
        prev_day_low = min(float(b["low"]) for b in raw_bars)
        if bn_bars:
            bn_prev_close = float(bn_bars[-1]["close"])

    n = len(all_trades)
    wins = [t for t in all_trades if t["net_pnl_inr"] > 0]
    losses = [t for t in all_trades if t["net_pnl_inr"] <= 0]
    gw = sum(t["net_pnl_inr"] for t in wins)
    gl = abs(sum(t["net_pnl_inr"] for t in losses))
    pf = round((gw / gl) if gl > 0 else (99.0 if gw > 0 else 0.0), 2)
    wr = round((len(wins) / n * 100.0) if n else 0.0, 2)
    eq, pk, mdd = 0.0, 0.0, 0.0
    for t in all_trades:
        eq += t["net_pnl_inr"]
        pk = max(pk, eq)
        mdd = max(mdd, pk - eq)
    return {
        "days": len(day_rows),
        "trades": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": wr,
        "profit_factor": pf,
        "net_pnl_inr": round(sum(t["net_pnl_inr"] for t in all_trades), 2),
        "max_drawdown_inr": round(mdd, 2),
        "avg_win_inr": round((gw / len(wins)) if wins else 0.0, 2),
        "avg_loss_inr": round((gl / len(losses)) if losses else 0.0, 2),
        "per_day": day_rows,
        "status": "OK",
    }


async def verify_async_risk_manager_parity() -> Dict[str, Any]:
    """
    Cross-validates async RiskManager.process_decision + PaperTrader end-to-end across trap,
    chop, wide-spread, stale-feed, and confirmed Sniper breakout scenarios.
    """
    prev_allow = settings.AI_TRADING_ENABLED
    # These scenarios exercise the discretionary gates, which only run when AI entries are enabled
    settings.AI_TRADING_ENABLED = True
    try:
        return await _run_async_risk_manager_parity()
    finally:
        settings.AI_TRADING_ENABLED = prev_allow


async def _run_async_risk_manager_parity() -> Dict[str, Any]:
    rm = RiskManager(mode="PAPER")
    rm.enforce_market_hours = False
    rm.is_halted = False
    await redis_db.set_json("PAPER_POSITIONS", {})
    await redis_db.set_json("LTP:INDEX:NIFTY50", {"ltp": 25800.0})
    await redis_db.set_json("LTP:INDEX:INDIAVIX", {"ltp": 15.0})
    await redis_db.set_json("SYSTEM:EXPIRY:NIFTY", {"expiry_date": "2026-12-08"})
    await redis_db.set_json("LTP:OPT:NIFTY:25700CE", {"ltp": 185.0, "bid": 184.5, "ask": 185.5, "timestamp": time.time()})
    await redis_db.set_json("LTP:OPT:NIFTY:25750CE", {"ltp": 152.0, "bid": 151.5, "ask": 152.5, "timestamp": time.time()})

    bull_sess = _synthesize_world_session("MORNING_ORB_BULL_DRIVE", 101)
    bull_sess["meta"][60]["dcvd"] = 5200
    bull_sess["meta"][60]["day_chg_pct"] = 0.65
    bull_sess["meta"][60]["bn_chg_pct"] = 0.72
    bull_sess["meta"][60]["vix_chg_pct"] = -1.5
    bull_sess["bars"][60]["close"] = max(bull_sess["vwap_series"][60] + 55.0, bull_sess["bars"][60]["close"])
    bull_state = _build_bar_state_dict(
        bull_sess,
        60,
        {
            "momentum_5m_pts": 18.0,
            "momentum_15m_pts": 32.0,
            "adx14_5m": 28.0,
            "orb_state": "ABOVE_ORB_HIGH",
            "ema_cross_5m": "BULLISH",
            "rsi14_5m": 62.0,
            "vwap_zscore": 1.1,
            "drop_from_30m_high_pts": 15.0,
            "gap_type": "BALANCED_OPEN",
            "short_term_regime": "BULLISH_IMPULSE",
            "late_call_chase": False,
            "late_put_chase": False,
            "runway_to_vwap_pts": -45.0,
        },
        {
            "25700CE": {"ltp": 185.0, "delta": 0.68, "iv": 15.0, "tbq": 200000, "tsq": 100000, "bid": 184.5, "ask": 185.5, "bid_ask_spread": 1.0, "oi": 2_000_000, "delta_oi": -250_000},
            "25800CE": {"ltp": 120.0, "delta": 0.52, "iv": 15.0, "tbq": 200000, "tsq": 100000, "bid": 119.5, "ask": 120.5, "bid_ask_spread": 1.0, "oi": 2_000_000, "delta_oi": -200_000},
            "25800PE": {"ltp": 115.0, "delta": -0.48, "iv": 15.5, "tbq": 90000, "tsq": 150000, "bid": 114.5, "ask": 115.5, "bid_ask_spread": 1.0, "oi": 3_000_000, "delta_oi": 450_000},
        },
        gex_val=-32e9,
        max_pain=25700.0,
        pcr_val=1.35,
        session_ctx={"market_time": "10:15:00", "is_market_open": True, "market_session": "MID_SESSION", "new_entries_allowed": True},
    )
    bull_dec = {
        "action": "ENTER_CALL",
        "direction": "BULLISH",
        "symbol": "OPT:NIFTY:25700CE",
        "confidence": 95,
        "entry_confidence": 95,
        "lots": 2,
        "factor_audit": compute_32_factor_audit(bull_state),
        "_session_ctx": bull_state["session_context"],
        "_data_age_seconds": 1.0,
        "_short_term": bull_state["indices"]["NIFTY50"]["short_term"],
        "_quant_intel": compute_institutional_quant_intel(bull_state),
        "_orderflow": bull_state["orderflow"],
    }
    await rm.process_decision(bull_dec)
    approved = bool((bull_dec.get("risk_controls") or {}).get("execution_authorized"))

    # Also test chop trap rejection inside live async RiskManager
    chop_dec = dict(bull_dec)
    chop_dec["symbol"] = "OPT:NIFTY:25800CE"
    chop_dec["_short_term"] = {
        "momentum_5m_pts": 6.0,
        "momentum_15m_pts": 16.0,
        "adx14_5m": 14.2,
        "orb_state": "INSIDE_ORB",
        "late_call_chase": False,
        "late_put_chase": False,
    }
    await rm.process_decision(chop_dec)
    chop_blocked = not bool((chop_dec.get("risk_controls") or {}).get("execution_authorized"))

    vix_crush_dec = dict(bull_dec)
    vix_crush_dec["symbol"] = "OPT:NIFTY:25800CE"
    vix_crush_dec["_vix_chg_pct"] = -6.5
    vix_crush_dec["_short_term"] = {
        "momentum_5m_pts": 10.0,
        "momentum_15m_pts": 18.0,
        "adx14_5m": 25.0,
        "orb_state": "ABOVE_ORB_HIGH",
        "ema_cross_5m": "BULLISH",
        "late_call_chase": False,
        "late_put_chase": False,
    }
    await rm.process_decision(vix_crush_dec)
    vix_crush_blocked = not bool((vix_crush_dec.get("risk_controls") or {}).get("execution_authorized"))

    await redis_db.set_json("PAPER_POSITIONS", {})
    return {"async_entry_authorized": approved, "async_chop_blocked": chop_blocked, "async_vix_crush_blocked": vix_crush_blocked}


def run_world_stress_suite(sessions: int = 5000, workers: int = 8, json_out: str = "", live_history: bool = False) -> Dict[str, Any]:
    """Runs multi-process world market simulation across all 25 regimes and prints institutional accuracy audit."""
    t_start = time.perf_counter()
    jobs: List[Tuple[str, int]] = []
    per_sc = max(1, sessions // len(WORLD_SCENARIOS))
    rem = sessions - (per_sc * len(WORLD_SCENARIOS))
    seed_seq = 10000
    for idx, sc in enumerate(WORLD_SCENARIOS):
        n_sc = per_sc + (1 if idx < rem else 0)
        for k in range(n_sc):
            jobs.append((sc, seed_seq))
            seed_seq += 1

    print("=" * 84, flush=True)
    print(f"  JINI AI QUANT — FULL-WORLD 25-REGIME STRESS SIMULATOR ({len(jobs)} Sessions)", flush=True)
    print(f"  Actual Engine Stack + Vollib Black-Scholes + Spread/Slippage/Brokerage | Workers={workers}", flush=True)
    print("=" * 84, flush=True)

    by_scenario_trades: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    by_scenario_blocks: Dict[str, Counter[str]] = defaultdict(Counter)
    session_results: List[Dict[str, Any]] = []
    total_raw_proposals = 0
    total_raw_naive_wins = 0
    total_raw_naive_total = 0
    total_blocks: Counter[str] = Counter()
    eval_ms_samples: List[float] = []

    with ProcessPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(simulate_one_session, j) for j in jobs]
        done_cnt = 0
        for fut in as_completed(futs):
            res = fut.result()
            session_results.append(res)
            sc = res["scenario"]
            by_scenario_trades[sc].extend(res["trades"])
            for k, v in res["blocks"].items():
                by_scenario_blocks[sc][k] += v
                total_blocks[k] += v
            total_raw_proposals += res["raw_proposals"]
            total_raw_naive_wins += res["raw_naive_wins"]
            total_raw_naive_total += res["raw_naive_total"]
            if res["eval_calls"] > 0:
                eval_ms_samples.append(res["avg_eval_ms"])
            done_cnt += 1
            if done_cnt % 1000 == 0 or done_cnt == len(jobs):
                cur_trades = sum(len(v) for v in by_scenario_trades.values())
                print(
                    f"  Progress: {done_cnt:,}/{len(jobs):,} sessions | Executed Trades={cur_trades:,} | Elapsed={time.perf_counter() - t_start:.1f}s",
                    flush=True,
                )

    all_trades: List[Dict[str, Any]] = []
    print("-" * 84, flush=True)
    print(f"  {'SCENARIO (25 WORLD REGIMES)':<33} {'TRADES':>7} {'WIN%':>7} {'PF':>6} {'NET PNL':>13} {'AVG':>9}", flush=True)
    print("-" * 84, flush=True)

    scenario_summary: Dict[str, Any] = {}
    for sc in WORLD_SCENARIOS:
        trs = by_scenario_trades[sc]
        all_trades.extend(trs)
        n = len(trs)
        wins = [t for t in trs if t["net_pnl_inr"] > 0]
        losses = [t for t in trs if t["net_pnl_inr"] <= 0]
        wr = (len(wins) / n * 100.0) if n else 0.0
        pnl = sum(t["net_pnl_inr"] for t in trs)
        gw = sum(t["net_pnl_inr"] for t in wins)
        gl = abs(sum(t["net_pnl_inr"] for t in losses))
        pf = (gw / gl) if gl > 0 else (99.0 if gw > 0 else 0.0)
        avg_t = (pnl / n) if n else 0.0
        scenario_summary[sc] = {
            "trades": n,
            "win_rate_pct": round(wr, 2),
            "profit_factor": round(pf, 2),
            "net_pnl_inr": round(pnl, 2),
            "avg_pnl_inr": round(avg_t, 2),
            "blocked": sum(by_scenario_blocks[sc].values()),
        }
        print(f"  {sc:<33} {n:>7,} {wr:>6.1f}% {pf:>5.2f}x {pnl:>+13,.0f} {avg_t:>+9,.0f}", flush=True)

    total_n = len(all_trades)
    wins_all = [t for t in all_trades if t["net_pnl_inr"] > 0]
    losses_all = [t for t in all_trades if t["net_pnl_inr"] <= 0]
    win_rate = (len(wins_all) / total_n * 100.0) if total_n else 0.0
    net_pnl = sum(t["net_pnl_inr"] for t in all_trades)
    gw_all = sum(t["net_pnl_inr"] for t in wins_all)
    gl_all = abs(sum(t["net_pnl_inr"] for t in losses_all))
    pf_all = (gw_all / gl_all) if gl_all > 0 else 99.0
    expectancy = (net_pnl / total_n) if total_n else 0.0
    avg_win = (gw_all / len(wins_all)) if wins_all else 0.0
    avg_loss = (gl_all / len(losses_all)) if losses_all else 0.0

    # Chronological mixed-regime calendar order for realistic multi-year Max Drawdown & Streak metrics
    ordered_sessions = sorted(session_results, key=lambda r: r["seed"])
    random.Random(42).shuffle(ordered_sessions)
    chron_trades = [t for sr in ordered_sessions for t in sr["trades"]]
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    cur_streak = 0
    max_loss_streak = 0
    for t in chron_trades:
        eq += t["net_pnl_inr"]
        peak = max(peak, eq)
        max_dd = max(max_dd, peak - eq)
        if t["net_pnl_inr"] <= 0:
            cur_streak += 1
            max_loss_streak = max(max_loss_streak, cur_streak)
        else:
            cur_streak = 0

    exit_dist = Counter(t["exit_reason"] for t in all_trades)
    raw_wr = (total_raw_naive_wins / total_raw_naive_total * 100.0) if total_raw_naive_total else 0.0
    avg_lat_ms = (sum(eval_ms_samples) / len(eval_ms_samples)) if eval_ms_samples else 0.0

    trap_proposals = sum(
        sum(by_scenario_blocks[sc].values()) + len(by_scenario_trades[sc]) for sc in TRAP_SCENARIOS
    )
    trap_executed = sum(len(by_scenario_trades[sc]) for sc in TRAP_SCENARIOS)
    trap_avoidance_pct = ((trap_proposals - trap_executed) / max(1, trap_proposals)) * 100.0

    parity_res = asyncio.run(verify_async_risk_manager_parity())
    live_hist_res: Optional[Dict[str, Any]] = None
    if live_history:
        try:
            live_hist_res = run_real_nse_history_replay()
        except Exception as exc:
            live_hist_res = {"status": f"ERROR: {exc}", "days": 0, "trades": 0}
    elapsed = round(time.perf_counter() - t_start, 2)

    print("=" * 84, flush=True)
    print(f"  TOTAL SESSIONS:       {len(jobs):,}  (~{len(jobs) * 360:,} 1-minute bars simulated)", flush=True)
    print(f"  RAW NOISY PROPOSALS:  {total_raw_proposals:,} (Unfiltered Raw Move Accuracy = {raw_wr:.1f}%)", flush=True)
    print(f"  SNIPER EXECUTED:      {total_n:,} trades ({(total_n / max(1, total_raw_proposals)) * 100:.2f}% acceptance selectivity)", flush=True)
    print(f"  TRAP AVOIDANCE RATE:  {trap_avoidance_pct:.2f}% across chop/expiry-pin/wide-spread/embargo traps", flush=True)
    print(f"  OVERALL WIN RATE:     {win_rate:.2f}%  ({len(wins_all):,} wins / {len(losses_all):,} losses)", flush=True)
    print(f"  PROFIT FACTOR:        {pf_all:.2f}x | Expectancy = Rs {expectancy:+,.2f}/trade", flush=True)
    print(f"  AVG WIN vs AVG LOSS:  Rs +{avg_win:,.2f} vs Rs -{avg_loss:,.2f}", flush=True)
    print(f"  CUMULATIVE NET PNL:   Rs {net_pnl:+,.2f} | Max Drawdown = Rs {max_dd:,.2f} | Max Streak Loss = {max_loss_streak}", flush=True)
    print(f"  ENGINE LATENCY:       {avg_lat_ms:.3f} ms avg per 32-factor evaluation + audit", flush=True)
    print(f"  ASYNC RM PARITY:      {parity_res} | Wall Time = {elapsed}s", flush=True)
    if live_hist_res is not None:
        print(f"  REAL UPSTOX HISTORY:  {live_hist_res.get('status')} | Days={live_hist_res.get('days')} Trades={live_hist_res.get('trades')} Win%={live_hist_res.get('win_rate_pct', 0)}% PF={live_hist_res.get('profit_factor', 0)}x Net=Rs {live_hist_res.get('net_pnl_inr', 0):+,.2f}", flush=True)
    print("-" * 84, flush=True)
    print("  EXIT BREAKDOWN:", dict(exit_dist), flush=True)
    print("  TOP VETO GUARDS:", dict(total_blocks.most_common(10)), flush=True)
    print("=" * 84, flush=True)

    report = {
        "sessions": len(jobs),
        "total_bars": len(jobs) * 360,
        "raw_proposals": total_raw_proposals,
        "raw_unfiltered_win_rate_pct": round(raw_wr, 2),
        "executed_trades": total_n,
        "trap_avoidance_pct": round(trap_avoidance_pct, 2),
        "overall_win_rate_pct": round(win_rate, 2),
        "profit_factor": round(pf_all, 2),
        "expectancy_inr": round(expectancy, 2),
        "net_pnl_inr": round(net_pnl, 2),
        "max_drawdown_inr": round(max_dd, 2),
        "max_loss_streak": max_loss_streak,
        "avg_win_inr": round(avg_win, 2),
        "avg_loss_inr": round(avg_loss, 2),
        "avg_eval_latency_ms": round(avg_lat_ms, 3),
        "exit_breakdown": dict(exit_dist),
        "top_veto_guards": dict(total_blocks.most_common(12)),
        "async_parity": parity_res,
        "live_history": live_hist_res,
        "scenarios": scenario_summary,
        "wall_seconds": elapsed,
    }
    if json_out:
        with open(json_out, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="JINI Quant Full-World 25-Regime Market Stress Simulator")
    parser.add_argument("--sessions", type=int, default=5000, help="Number of full trading sessions to simulate (default: 5000)")
    parser.add_argument("--workers", type=int, default=min(10, max(1, (os.cpu_count() or 4) - 2)), help="Parallel worker processes")
    parser.add_argument("--json-out", type=str, default="", help="Optional path to save full JSON summary metrics")
    parser.add_argument("--live-history", action="store_true", help="Also fetch and replay real Upstox NSE historical 1m days")
    cli_args = parser.parse_args()
    run_world_stress_suite(sessions=cli_args.sessions, workers=cli_args.workers, json_out=cli_args.json_out, live_history=cli_args.live_history)
