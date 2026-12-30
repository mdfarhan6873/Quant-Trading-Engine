"""
JINI Institutional Deterministic Quant Alpha & Multi-Playbook Signal Engine.
Runs in < 2ms per tick on live 32-dimension state to evaluate:
  1. Continuous Intraday Auction Regime (`TREND_UP`, `TREND_DOWN`, `BALANCE_ROTATION`, `EXPIRY_PIN`)
  2. Real-Time Microstructure & Orderflow Score (5m/15m horizon + normalized CVD z-score)
  3. Strict Failed-Auction Top/Bottom Reversal Detector (anti-countertrend locked during strong trends)
  4. High-PF Playbooks:
       - NARROW_ORB_TREND_DAY (validated NIFTY breakout)
       - TREND_PULLBACK_TO_VALUE
       - CONSOLIDATION_EXPANSION_BREAKOUT
       - VWAP_ACCEPTANCE_TREND_DRIVE
       - SQUEEZE_WRITER_UNWIND
       - FAILED_AUCTION_REVERSAL
       - NO_EDGE_WAIT
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from core.config import settings
from strategy_engine.orb_trend_day import PLAYBOOK as ORB_TREND_DAY_PLAYBOOK, build_exit_plan


def extract_structural_sr_levels(
    state_dict: Optional[Dict[str, Any]],
    index_key: str = "NIFTY50",
    *,
    day_high: float = 0.0,
    day_low: float = 0.0,
    spot: float = 0.0,
    short_term: Optional[Dict[str, Any]] = None,
) -> Dict[str, List[Tuple[str, float]]]:
    """
    Collects prior-session & tested intraday structural Support/Resistance barriers (PDL, PDH,
    prior 3-day High/Low, 5-day VWAP, ORB High/Low, and tested Day High/Low >=10m old).
    """
    sd = state_dict if isinstance(state_dict, dict) else {}
    idx_u = "BANKNIFTY" if "BANK" in str(index_key or "").upper() else "NIFTY50"
    sc = 2.5 if idx_u == "BANKNIFTY" else 1.0
    supports: List[Tuple[str, float]] = []
    resistances: List[Tuple[str, float]] = []

    def _add_res(label: str, val: float) -> None:
        if val > 0 and all(abs(val - existing) > (1.5 * sc) for _, existing in resistances):
            resistances.append((label, float(val)))

    def _add_sup(label: str, val: float) -> None:
        if val > 0 and all(abs(val - existing) > (1.5 * sc) for _, existing in supports):
            supports.append((label, float(val)))

    prev_ohlc = (sd.get("prev_ohlc") or {}).get(idx_u) or {}
    if isinstance(prev_ohlc, dict):
        pdh = float(prev_ohlc.get("pdh") or prev_ohlc.get("high") or 0.0)
        pdl = float(prev_ohlc.get("pdl") or prev_ohlc.get("low") or 0.0)
        if pdh > 0:
            _add_res("PDH", pdh)
        if pdl > 0:
            _add_sup("PDL", pdl)

    mdm = sd.get("multi_day_memory") or {}
    market_date = str(sd.get("market_date") or (sd.get("session_context") or {}).get("trade_date") or "")
    h_field = "banknifty_high" if idx_u == "BANKNIFTY" else "nifty_high"
    l_field = "banknifty_low" if idx_u == "BANKNIFTY" else "nifty_low"
    prior_sessions = [
        s for s in (mdm.get("prior_sessions") or [])
        if isinstance(s, dict) and (not market_date or str(s.get("date") or "") != market_date)
    ][-3:]
    p_highs = [float(s[h_field]) for s in prior_sessions if float(s.get(h_field) or 0.0) > 0]
    p_lows = [float(s[l_field]) for s in prior_sessions if float(s.get(l_field) or 0.0) > 0]
    if p_highs:
        _add_res("3D_HIGH", max(p_highs))
    if p_lows:
        _add_sup("3D_LOW", min(p_lows))

    # Fallback to precomputed anchors only when prior_sessions aren't attached AND anchor differs from today's extreme
    anchors = mdm.get("anchors") or {}
    if not p_highs:
        a_hi = float(anchors.get("banknifty_3d_high" if idx_u == "BANKNIFTY" else "nifty_3d_high") or 0.0)
        if a_hi > 0 and (day_high <= 0 or abs(a_hi - day_high) > 0.5):
            _add_res("3D_HIGH", a_hi)
    if not p_lows:
        a_lo = float(anchors.get("banknifty_3d_low" if idx_u == "BANKNIFTY" else "nifty_3d_low") or 0.0)
        if a_lo > 0 and (day_low <= 0 or abs(a_lo - day_low) > 0.5):
            _add_sup("3D_LOW", a_lo)

    spot_f = float(spot or 0.0)
    if spot_f > 0:
        w_vwap = float(anchors.get("banknifty_weekly_vwap" if idx_u == "BANKNIFTY" else "nifty_weekly_vwap") or 0.0)
        if w_vwap > 0:
            if w_vwap >= (spot_f - 2.0 * sc):
                _add_res("5D_VWAP", w_vwap)
            if w_vwap <= (spot_f + 2.0 * sc):
                _add_sup("5D_VWAP", w_vwap)

        st_doc = short_term if isinstance(short_term, dict) else (((sd.get("indices") or {}).get(idx_u) or {}).get("short_term") or {})
        if isinstance(st_doc, dict):
            orb_h = float(st_doc.get("orb_high") or 0.0)
            orb_l = float(st_doc.get("orb_low") or 0.0)
            if orb_h > 0:
                _add_res("ORB_HIGH", orb_h)
            if orb_l > 0:
                _add_sup("ORB_LOW", orb_l)

            dh_age = st_doc.get("day_high_age_mins")
            dh_val = float(day_high or st_doc.get("day_high") or 0.0)
            if dh_val > 0 and dh_age is not None and int(dh_age) >= 15 and spot_f < (dh_val + round(20.0 * sc, 1)):
                _add_res("DAY_HIGH", dh_val)

            dl_age = st_doc.get("day_low_age_mins")
            dl_val = float(day_low or st_doc.get("day_low") or 0.0)
            if dl_val > 0 and dl_age is not None and int(dl_age) >= 15 and spot_f > (dl_val - round(20.0 * sc, 1)):
                _add_sup("DAY_LOW", dl_val)

    return {"supports": supports, "resistances": resistances}


def evaluate_structural_sr_runway(
    action: str,
    spot: float,
    atr_5m: float,
    idx_scale: float = 1.0,
    sr_levels: Optional[Dict[str, List[Tuple[str, float]]]] = None,
    *,
    prev_5m_close: Optional[float] = None,
    allow_intraday_breakout: bool = False,
) -> Optional[str]:
    """
    Blocks ENTER_PUT directly above unbroken Support (PDL / Prior 3D Low / ORB Low / 5D VWAP / tested Day Low)
    and ENTER_CALL directly below unbroken Resistance (PDH / Prior 3D High / ORB High / 5D VWAP / tested Day High)
    without >= 24pt / 1.15 ATR runway (14-20pt on intraday Day High/Low swings unless strong trend acceleration).
    When live prev_5m_close is present, requires an accepted 5m candle close beyond the barrier.
    """
    if spot <= 0 or not isinstance(sr_levels, dict):
        return None
    act_u = str(action or "").upper()
    sc = max(1.0, float(idx_scale or 1.0))
    atr_eff = max(8.0 * sc, float(atr_5m or (20.0 * sc)))
    macro_runway = min(round(32.0 * sc, 1), max(round(24.0 * sc, 1), round(atr_eff * 1.15, 1)))
    intraday_runway = min(round(20.0 * sc, 1), max(round(16.0 * sc, 1), round(atr_eff * 0.85, 1)))
    break_confirm_buf = round(3.0 * sc, 1)
    accept_buf = round(2.0 * sc, 1)
    unconfirmed_band = round(22.0 * sc, 1)
    p5_close = float(prev_5m_close) if (prev_5m_close is not None and float(prev_5m_close or 0.0) > 0) else None

    if act_u == "ENTER_PUT":
        for label, sup in sr_levels.get("supports") or []:
            sup_f = float(sup or 0.0)
            if sup_f <= 0:
                continue
            is_intra = label in ("DAY_HIGH", "DAY_LOW")
            if is_intra and allow_intraday_breakout:
                continue
            req_r = intraday_runway if is_intra else macro_runway
            dist = spot - sup_f
            if -break_confirm_buf < dist < req_r:
                return f"SR_FLOOR_CAP:{label}_{int(round(sup_f))}({dist:+.1f}pt<{req_r:.1f}pt)"
            if (not is_intra) and p5_close is not None and -unconfirmed_band <= dist <= -break_confirm_buf and p5_close >= (sup_f - accept_buf):
                return f"SR_UNCONFIRMED_BREAKDOWN:{label}_{int(round(sup_f))}(5m_close_{p5_close:.1f}>={sup_f:.1f})"
    elif act_u == "ENTER_CALL":
        for label, res in sr_levels.get("resistances") or []:
            res_f = float(res or 0.0)
            if res_f <= 0:
                continue
            is_intra = label in ("DAY_HIGH", "DAY_LOW")
            if is_intra and allow_intraday_breakout:
                continue
            req_r = intraday_runway if is_intra else macro_runway
            dist = res_f - spot
            if -break_confirm_buf < dist < req_r:
                return f"SR_CEILING_CAP:{label}_{int(round(res_f))}({dist:+.1f}pt<{req_r:.1f}pt)"
            if (not is_intra) and p5_close is not None and -unconfirmed_band <= dist <= -break_confirm_buf and p5_close <= (res_f + accept_buf):
                return f"SR_UNCONFIRMED_BREAKOUT:{label}_{int(round(res_f))}(5m_close_{p5_close:.1f}<={res_f:.1f})"
    return None


def can_break_intraday_swing(
    action: str,
    adx_val: Any,
    mom15: float,
    gamma_regime: str = "",
    idx_scale: float = 1.0,
) -> bool:
    """Allows trend continuation through prior same-day highs/lows when ADX>=25 and 15m momentum accelerates."""
    try:
        adx_f = float(adx_val) if adx_val is not None else 0.0
    except (TypeError, ValueError):
        adx_f = 0.0
    if adx_f < 25.0:
        return False
    sc = max(1.0, float(idx_scale or 1.0))
    act_u = str(action or "").upper()
    short_gamma = str(gamma_regime or "").upper() == "SHORT_GAMMA_ACCELERATOR"
    req_m15 = (32.0 if short_gamma else 40.0) * sc
    if act_u == "ENTER_CALL":
        return float(mom15 or 0.0) >= req_m15
    if act_u == "ENTER_PUT":
        return float(mom15 or 0.0) <= -req_m15
    return False


def summarize_structural_sr_barriers(
    spot: float,
    atr_5m: float,
    idx_scale: float = 1.0,
    sr_levels: Optional[Dict[str, List[Tuple[str, float]]]] = None,
) -> Dict[str, Any]:
    """Summarizes closest structural resistance/support and required minimum runway for telemetry and LLM sync."""
    sc = max(1.0, float(idx_scale or 1.0))
    atr_eff = max(8.0 * sc, float(atr_5m or (20.0 * sc)))
    min_runway = min(round(32.0 * sc, 1), max(round(24.0 * sc, 1), round(atr_eff * 1.15, 1)))
    res_candidates = []
    sup_candidates = []
    if spot > 0 and isinstance(sr_levels, dict):
        for label, r_val in sr_levels.get("resistances") or []:
            if float(r_val or 0.0) > 0:
                d = round(float(r_val) - spot, 1)
                if d >= -round(3.0 * sc, 1):
                    res_candidates.append((d, f"{label}:{round(float(r_val), 2)}"))
        for label, s_val in sr_levels.get("supports") or []:
            if float(s_val or 0.0) > 0:
                d = round(spot - float(s_val), 1)
                if d >= -round(3.0 * sc, 1):
                    sup_candidates.append((d, f"{label}:{round(float(s_val), 2)}"))
    nearest_res = min(res_candidates, key=lambda x: x[0]) if res_candidates else None
    nearest_sup = min(sup_candidates, key=lambda x: x[0]) if sup_candidates else None
    return {
        "nearest_resistance": nearest_res[1] if nearest_res else None,
        "res_runway_pts": nearest_res[0] if nearest_res else None,
        "nearest_support": nearest_sup[1] if nearest_sup else None,
        "sup_runway_pts": nearest_sup[0] if nearest_sup else None,
        "min_runway_pts": min_runway,
    }


def evaluate_iv_envelope_exhaustion(
    action: str,
    spot: float,
    envelope_pos: str,
    session_upper: float,
    session_lower: float,
    adx_val: Any,
    mom_5m_signed: float,
    mom_15m_signed: float,
    dcvd: int,
    has_cvd: bool,
    oi_unwind: str = "NONE",
    iv_to_rv: Any = None,
    playbook: str = "",
    idx_scale: float = 1.0,
    is_bn: bool = False,
) -> Optional[str]:
    """
    Blocks weak/low-ADX or expensive-IV continuation entries once 100% of today's
    options-implied expected move (AT_EXPECTED_UPPER / AT_EXPECTED_LOWER) is spent,
    while allowing genuine 2-sigma expansions backed by ADX>=21 + velocity, explosive
    >=22/35pt + >=4000 CVD impulse, or accelerating writer-unwind squeezes.
    """
    if is_bn:
        return None
    act_u = str(action or "").upper()
    env_u = str(envelope_pos or "").upper()
    sc = max(1.0, float(idx_scale or 1.0))
    sup_f = float(session_upper or 0.0)
    slo_f = float(session_lower or 0.0)

    at_upper = act_u == "ENTER_CALL" and (
        env_u == "AT_EXPECTED_UPPER"
        or (sup_f > 0 and spot > 0 and spot >= (sup_f - 12.0))
    )
    at_lower = act_u == "ENTER_PUT" and (
        env_u == "AT_EXPECTED_LOWER"
        or (slo_f > 0 and spot > 0 and spot <= (slo_f + 12.0))
    )
    if not (at_upper or at_lower):
        return None

    oi_u = str(oi_unwind or "NONE").upper()
    pb_u = str(playbook or "").upper()
    squeeze_accel = (
        (
            pb_u == "SQUEEZE_WRITER_UNWIND"
            or (act_u == "ENTER_CALL" and oi_u == "CALL_WRITERS_UNWINDING")
            or (act_u == "ENTER_PUT" and oi_u == "PUT_WRITERS_UNWINDING")
        )
        and (
            (act_u == "ENTER_CALL" and mom_5m_signed >= 18.0 * sc and (not has_cvd or dcvd >= 4000))
            or (act_u == "ENTER_PUT" and mom_5m_signed <= -18.0 * sc and (not has_cvd or dcvd <= -4000))
        )
    )
    explosive_2sigma = (
        (act_u == "ENTER_CALL" and mom_5m_signed >= 22.0 * sc and mom_15m_signed >= 35.0 * sc and (not has_cvd or dcvd >= 4000))
        or (act_u == "ENTER_PUT" and mom_5m_signed <= -22.0 * sc and mom_15m_signed <= -35.0 * sc and (not has_cvd or dcvd <= -4000))
    )
    high_iv_premium = iv_to_rv is not None and float(iv_to_rv) >= 1.50
    req_adx = 22.0 if high_iv_premium else 21.0
    adx_ok = adx_val is not None and float(adx_val) >= req_adx
    flow_ok = (not has_cvd) or (
        (act_u == "ENTER_CALL" and dcvd >= (2500 if high_iv_premium else 1200))
        or (act_u == "ENTER_PUT" and dcvd <= (-2500 if high_iv_premium else -1200))
    )
    adx_trend_expansion = adx_ok and flow_ok and (
        (act_u == "ENTER_CALL" and mom_5m_signed >= 14.0 * sc and mom_15m_signed >= 24.0 * sc)
        or (act_u == "ENTER_PUT" and mom_5m_signed <= -14.0 * sc and mom_15m_signed <= -24.0 * sc)
    )
    if squeeze_accel or explosive_2sigma or adx_trend_expansion:
        return None
    return "IV_ENVELOPE_EXHAUSTION:UPPER" if at_upper else "IV_ENVELOPE_EXHAUSTION:LOWER"


def evaluate_quant_alpha(state_dict: Dict[str, Any], index_key: str = "NIFTY50") -> Dict[str, Any]:
    """
    Computes deterministic institutional microstructure scoring, reversal detection,
    and playbook classification from the live state dictionary.
    """
    indices = state_dict.get("indices") or {}
    idx_doc = indices.get(index_key) or {}
    bn_doc = indices.get("BANKNIFTY") or {}
    vix_doc = indices.get("INDIAVIX") or {}
    st = idx_doc.get("short_term") or {}
    bn_st = bn_doc.get("short_term") or {}
    qi = state_dict.get("quant_intel") or {}
    of = state_dict.get("orderflow") or {}
    opt = state_dict.get("options_data") or {}
    session_ctx = state_dict.get("session_context") or {}

    is_bn = index_key == "BANKNIFTY"
    sc = 2.5 if is_bn else 1.0

    spot = float(idx_doc.get("ltp") or 0.0)
    vwap = float(idx_doc.get("spot_eq_vwap") or idx_doc.get("vwap") or 0.0)
    dist_vwap = float(idx_doc.get("dist_to_vwap") if idx_doc.get("dist_to_vwap") is not None else ((spot - vwap) if (spot > 0 and vwap > 0) else 0.0))

    mom5 = float(st.get("momentum_5m_pts") or 0.0)
    mom15 = float(st.get("momentum_15m_pts") or 0.0)
    ema9 = st.get("ema9_5m")
    ema21 = st.get("ema21_5m")
    ema9_dist = st.get("ema9_dist_pts")
    if ema9_dist is None and ema9 is not None and spot > 0:
        ema9_dist = round(spot - float(ema9), 2)
    ema9_dist_f = float(ema9_dist or 0.0)
    ema9_slope = float(st.get("ema9_slope_pts") or 0.0)
    ema_cross = str(st.get("ema_cross_5m") or "UNAVAILABLE").upper()
    atr_5m = max(8.0 * sc, float(st.get("atr_5m_pts") or (20.0 * sc)))
    adx_val = st.get("adx14_5m")
    adx_f = float(adx_val) if adx_val is not None else 22.0
    rsi_val = st.get("rsi14_5m")
    rsi_f = float(rsi_val) if rsi_val is not None else 50.0
    rsi_div = str(st.get("rsi_divergence") or "NONE").upper()
    mkt_struct = str(st.get("market_structure") or "COMPRESSION").upper()
    orb_state = str(st.get("orb_state") or "INSUFFICIENT_BARS").upper()
    orb_high = float(st.get("orb_high") or 0.0)
    orb_low = float(st.get("orb_low") or 0.0)
    gap_type = str(st.get("gap_type") or "BALANCED_OPEN").upper()
    drop_30m = float(st.get("drop_from_30m_high_pts") or 0.0)
    bounce_30m = float(st.get("bounce_from_30m_low_pts") or 0.0)
    drop_day_hi = float(st.get("drop_from_day_high_pts") or 0.0)
    bounce_day_lo = float(st.get("bounce_from_day_low_pts") or 0.0)
    late_call_chase = bool(st.get("late_call_chase", False))
    late_put_chase = bool(st.get("late_put_chase", False))
    or_width_pts = float(st.get("or_width_pts") or 0.0)
    consol_breakout = str(st.get("consolidation_breakout") or "").upper()
    pullback_curl = str(st.get("pullback_curl_signal") or "").upper()
    has_live_5m_curl = int(st.get("bars_5m_count") or 0) >= 12 and ("pullback_curl_signal" in st)
    dist_ema9_atr = round(ema9_dist_f / max(1.0, atr_5m), 2) if ema9 is not None else 0.0
    candle_pattern = str(st.get("candle_pattern") or "NONE").upper()
    candle_bias = str(st.get("candle_bias") or "NEUTRAL").upper()
    mom_decel = str(st.get("momentum_deceleration") or "NONE").upper()
    exhaustion_ratio = float(st.get("exhaustion_ratio") or 1.0)
    neutral_box_active = bool(st.get("neutral_box_active", False))
    neutral_box_breakout = str(st.get("neutral_box_breakout") or "").upper()
    if not neutral_box_breakout and consol_breakout:
        neutral_box_breakout = "BULL_BREAKOUT" if consol_breakout == "BULLISH_CONSOL_BREAKOUT" else ("BEAR_BREAKDOWN" if consol_breakout == "BEARISH_CONSOL_BREAKOUT" else "")

    # Orderflow (prefer 3m/5m smoothed CVD & normalized z-score when present to resist single-tick noise)
    dcvd_1m = int(of.get("delta_banknifty_cvd_1m" if is_bn else "delta_nifty_cvd_1m") or 0)
    dcvd_3m = of.get("delta_banknifty_cvd_3m" if is_bn else "delta_nifty_cvd_3m")
    dcvd_5m = of.get("delta_banknifty_cvd_5m" if is_bn else "delta_nifty_cvd_5m")
    cvd_z_key = "banknifty_cvd_zscore" if is_bn else "nifty_cvd_zscore"
    cvd_z = float(of.get(cvd_z_key) or 0.0) if (cvd_z_key in of and of.get(cvd_z_key) is not None) else None
    has_cvd = ("delta_banknifty_cvd_1m" if is_bn else "delta_nifty_cvd_1m") in of
    eff_cvd = dcvd_1m
    if dcvd_3m is not None:
        # Blend 1m immediacy (55%) + 3m per-minute rate (45%) for noise-resistant orderflow
        eff_cvd = int(round(0.55 * dcvd_1m + 0.45 * (float(dcvd_3m) / 3.0)))
    elif dcvd_5m is not None:
        eff_cvd = int(round(0.60 * dcvd_1m + 0.40 * (float(dcvd_5m) / 5.0)))

    # Option Chain Live Microstructure (5m & 15m rolling OI shifts — strictly isolated per index)
    if is_bn:
        ce_shift_15m = int(opt.get("BANKNIFTY_CE_OI_SHIFT_15M") or 0)
        pe_shift_15m = int(opt.get("BANKNIFTY_PE_OI_SHIFT_15M") or 0)
        ce_shift_5m = int(opt.get("BANKNIFTY_CE_OI_SHIFT_5M") or 0)
        pe_shift_5m = int(opt.get("BANKNIFTY_PE_OI_SHIFT_5M") or 0)
        oi_unwind = "NONE"
        oi_bias = "BALANCED_FLOW"
        gamma_reg = "NEUTRAL_GAMMA"
        pin_risk = "LOW"
        seller_trap = "LOW"
    else:
        ce_shift_15m = int(qi.get("ce_oi_shift_15m") or opt.get("NIFTY_CE_OI_SHIFT_15M") or 0)
        pe_shift_15m = int(qi.get("pe_oi_shift_15m") or opt.get("NIFTY_PE_OI_SHIFT_15M") or 0)
        ce_shift_5m = int(qi.get("ce_oi_shift_5m") or opt.get("NIFTY_CE_OI_SHIFT_5M") or 0)
        pe_shift_5m = int(qi.get("pe_oi_shift_5m") or opt.get("NIFTY_PE_OI_SHIFT_5M") or 0)
        oi_unwind = str(qi.get("oi_unwind_signal") or "NONE").upper()
        oi_bias = str(qi.get("oi_flow_bias") or "BALANCED_FLOW").upper()
        gamma_reg = str(qi.get("gamma_regime") or "NEUTRAL_GAMMA").upper()
        pin_risk = str(qi.get("pin_risk") or "LOW").upper()
        seller_trap = str(qi.get("seller_trap_risk") or "LOW").upper()
    brk_ovr = str(qi.get("breakout_momentum_override") or "NONE").upper() if not is_bn else "NONE"
    atm_ce_trend = str(qi.get("atm_ce_trend") or "NEUTRAL").upper() if not is_bn else "NEUTRAL"
    atm_pe_trend = str(qi.get("atm_pe_trend") or "NEUTRAL").upper() if not is_bn else "NEUTRAL"
    vol_surge_ratio = float(qi.get("strike_vol_surge_ratio") or 1.0) if not is_bn else 1.0
    prem_exhaust = str(qi.get("premium_exhaustion_signal") or "NONE").upper() if not is_bn else "NONE"
    smt_div = str(qi.get("smt_divergence") or "NONE").upper()
    hw_mom_5m = float(qi.get("hw_momentum_5m_pct") or 0.0)
    hw_mom_15m = float(qi.get("hw_momentum_15m_pct") or 0.0)
    vix_ltp = float(vix_doc.get("ltp") or 15.0)
    vix_chg = float(vix_doc.get("pct_change") or 0.0)
    bn_ltp = float(bn_doc.get("ltp") or 0.0)
    bn_vwap = float(bn_doc.get("spot_eq_vwap") or bn_doc.get("vwap") or 0.0)
    bn_ema_cross = str(bn_st.get("ema_cross_5m") or "UNAVAILABLE").upper()
    exp_ctx = state_dict.get("expiry_context") or {}
    dte_key = "dte_banknifty" if is_bn else "dte_nifty"
    has_explicit_dte = (dte_key in exp_ctx) and (exp_ctx.get(dte_key) is not None)
    dte_nifty = float(exp_ctx.get(dte_key) or 2.0)
    has_live_vix = bool(vix_doc.get("ltp"))

    # Institutional L2 Absorption, Volume Profile (POC/VAH/VAL), ATM IV Velocity & Macro Shock Embargo
    abs_doc = of.get("BANKNIFTY_ABSORPTION" if is_bn else "NIFTY_ABSORPTION") or {}
    l2_abs_sig = str(abs_doc.get("signal") or (qi.get("l2_absorption") if not is_bn else "NONE") or "NONE").upper()
    l2_abs_str = int(abs_doc.get("strength") or (qi.get("l2_absorption_strength") if not is_bn else 0) or 0)
    vol_prof = idx_doc.get("volume_profile") or {}
    va_state = str(vol_prof.get("va_state") or (qi.get("va_state") if not is_bn else "UNAVAILABLE") or "UNAVAILABLE").upper()
    delta_iv_5m = opt.get("NIFTY_DELTA_IV_5M") if not is_bn else None
    delta_ce_iv_5m = (qi.get("delta_ce_iv_5m") if qi.get("delta_ce_iv_5m") is not None else opt.get("NIFTY_DELTA_CE_IV_5M")) if not is_bn else None
    delta_pe_iv_5m = (qi.get("delta_pe_iv_5m") if qi.get("delta_pe_iv_5m") is not None else opt.get("NIFTY_DELTA_PE_IV_5M")) if not is_bn else None
    delta_iv_skew_5m = (qi.get("delta_iv_skew_5m") if qi.get("delta_iv_skew_5m") is not None else opt.get("NIFTY_DELTA_IV_SKEW_5M")) if not is_bn else None
    syn_basis_5m = (qi.get("synthetic_basis_5m") if qi.get("synthetic_basis_5m") is not None else opt.get("NIFTY_SYNTHETIC_BASIS_5M")) if not is_bn else None
    iv_to_rv = qi.get("iv_to_rv_ratio") if not is_bn else None
    vol_regime = str(qi.get("vol_regime") or "UNAVAILABLE").upper() if not is_bn else "UNAVAILABLE"
    session_upper = float(qi.get("session_upper") or 0.0) if not is_bn else 0.0
    session_lower = float(qi.get("session_lower") or 0.0) if not is_bn else 0.0
    envelope_pos = str(qi.get("envelope_position") or "UNAVAILABLE").upper() if not is_bn else "UNAVAILABLE"
    call_gamma_wall = float(qi.get("call_gamma_wall") or opt.get("NIFTY_CALL_GAMMA_WALL") or 0.0) if not is_bn else 0.0
    put_gamma_wall = float(qi.get("put_gamma_wall") or opt.get("NIFTY_PUT_GAMMA_WALL") or 0.0) if not is_bn else 0.0
    macro_emb = state_dict.get("macro_embargo") or {}
    macro_embargo_active = bool(macro_emb.get("embargo_active", False))

    # ------------------------------------------------------------------
    # 1. REAL-TIME MICROSTRUCTURE DIRECTIONAL SCORE (-100 .. +100)
    #    100% intraday 5m/15m flow — ZERO yesterday-close anchoring!
    # ------------------------------------------------------------------
    micro_votes_bull = 0.0
    micro_votes_bear = 0.0
    micro_weight_total = 0.0
    evidence: List[str] = []

    def _vote(w: float, direction: int, tag: str = ""):
        nonlocal micro_votes_bull, micro_votes_bear, micro_weight_total
        micro_weight_total += w
        if direction > 0:
            micro_votes_bull += w
        elif direction < 0:
            micro_votes_bear += w
        if tag and direction != 0:
            evidence.append(tag)

    # (a) 5m Price Momentum (weight 18)
    if mom5 >= 7.0 * sc:
        _vote(18.0, +1, f"MOM5({mom5:+.1f})")
    elif mom5 <= -7.0 * sc:
        _vote(18.0, -1, f"MOM5({mom5:+.1f})")
    else:
        _vote(18.0, 0)

    # (b) 15m Price Momentum (weight 18)
    if mom15 >= 14.0 * sc:
        _vote(18.0, +1, f"MOM15({mom15:+.1f})")
    elif mom15 <= -14.0 * sc:
        _vote(18.0, -1, f"MOM15({mom15:+.1f})")
    else:
        _vote(18.0, 0)

    # (c) Fast EMA9 Position & Slope (weight 16)
    if ema9 is not None:
        if ema9_dist_f >= 2.0 * sc and ema9_slope >= -0.5 * sc:
            _vote(16.0, +1, f"ABOVE_EMA9({ema9_dist_f:+.1f})")
        elif ema9_dist_f <= -2.0 * sc and ema9_slope <= 0.5 * sc:
            _vote(16.0, -1, f"BELOW_EMA9({ema9_dist_f:+.1f})")
        else:
            _vote(16.0, 0)

    # (d) Swing Structure / BOS / CHoCH (weight 14)
    if mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH"):
        _vote(14.0, +1, mkt_struct)
    elif mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH"):
        _vote(14.0, -1, mkt_struct)
    else:
        _vote(14.0, 0)

    # (e) Live Orderflow CVD (weight 16)
    if has_cvd:
        if eff_cvd >= 1500:
            _vote(16.0, +1, f"CVD({eff_cvd:+,})")
        elif eff_cvd <= -1500:
            _vote(16.0, -1, f"CVD({eff_cvd:+,})")
        else:
            _vote(16.0, 0)

    # (f) Live 5m/15m Option Chain OI Flow (weight 14)
    oi_dir = 0
    if oi_unwind == "CALL_WRITERS_UNWINDING" or (pe_shift_15m >= 1_200_000 and pe_shift_15m >= max(ce_shift_15m * 1.6, ce_shift_15m + 800_000)):
        oi_dir = +1
        evidence.append(f"BULL_OI_15M(PE{pe_shift_15m/1e6:+.1f}M/CE{ce_shift_15m/1e6:+.1f}M)")
    elif oi_unwind == "PUT_WRITERS_UNWINDING" or (ce_shift_15m >= 1_200_000 and ce_shift_15m >= max(pe_shift_15m * 1.6, pe_shift_15m + 800_000)):
        oi_dir = -1
        evidence.append(f"BEAR_OI_15M(CE{ce_shift_15m/1e6:+.1f}M/PE{pe_shift_15m/1e6:+.1f}M)")
    elif ce_shift_5m <= -350_000 and pe_shift_5m >= 0:
        oi_dir = +1
        evidence.append(f"CE_UNWIND_5M({ce_shift_5m/1e6:+.2f}M)")
    elif pe_shift_5m <= -350_000 and ce_shift_5m >= 0:
        oi_dir = -1
        evidence.append(f"PE_UNWIND_5M({pe_shift_5m/1e6:+.2f}M)")
    if ce_shift_15m != 0 or pe_shift_15m != 0 or oi_unwind != "NONE":
        _vote(14.0, oi_dir)

    # (g) Live Intraday Heavyweights 5m/15m Momentum (weight 10, if tracked)
    if hw_mom_5m != 0.0 or hw_mom_15m != 0.0:
        if hw_mom_15m >= 0.12 or (hw_mom_5m >= 0.08 and hw_mom_15m >= 0.04):
            _vote(10.0, +1, f"HW15M({hw_mom_15m:+.2f}%)")
        elif hw_mom_15m <= -0.12 or (hw_mom_5m <= -0.08 and hw_mom_15m <= -0.04):
            _vote(10.0, -1, f"HW15M({hw_mom_15m:+.2f}%)")
        else:
            _vote(10.0, 0)

    # (h) BankNifty Inter-Market Confirmation / SMT Divergence (weight 10, for NIFTY)
    if not is_bn and bn_st:
        bn_m5 = float(bn_st.get("momentum_5m_pts") or 0.0)
        bn_m15 = float(bn_st.get("momentum_15m_pts") or 0.0)
        if smt_div == "BEARISH_SMT_DIVERGENCE":
            _vote(12.0, -1, "BEARISH_SMT_DIV")
        elif smt_div == "BULLISH_SMT_DIVERGENCE":
            _vote(12.0, +1, "BULLISH_SMT_DIV")
        elif bn_m5 >= 18.0 and bn_m15 >= 30.0:
            _vote(8.0, +1, "BN_CONFIRM_UP")
        elif bn_m5 <= -18.0 and bn_m15 <= -30.0:
            _vote(8.0, -1, "BN_CONFIRM_DN")
        else:
            _vote(8.0, 0)

    net_micro = micro_votes_bull - micro_votes_bear
    micro_score = round((net_micro / max(1.0, micro_weight_total)) * 100.0, 1)
    active_dir_weight = micro_votes_bull + micro_votes_bear
    micro_alignment_pct = (
        round((max(micro_votes_bull, micro_votes_bear) / max(32.0, active_dir_weight)) * 100.0, 1)
        if active_dir_weight > 0
        else 0.0
    )
    if micro_score >= 22.0 and micro_votes_bull > micro_votes_bear + 12.0:
        micro_bias = "BULLISH"
    elif micro_score <= -22.0 and micro_votes_bear > micro_votes_bull + 12.0:
        micro_bias = "BEARISH"
    else:
        micro_bias = "NEUTRAL"

    # ------------------------------------------------------------------
    # 2. INSTITUTIONAL TOP / BOTTOM REVERSAL DETECTOR (0..100)
    # ------------------------------------------------------------------
    bear_candle_rev = candle_bias == "BEARISH" and candle_pattern in (
        "SHOOTING_STAR", "GRAVESTONE_DOJI", "BEARISH_ENGULFING", "EVENING_STAR",
        "DARK_CLOUD_COVER", "TWEEZER_TOP", "THREE_BLACK_CROWS",
    )
    bull_candle_rev = candle_bias == "BULLISH" and candle_pattern in (
        "HAMMER", "DRAGONFLY_DOJI", "BULLISH_ENGULFING", "MORNING_STAR",
        "PIERCING_LINE", "TWEEZER_BOTTOM", "THREE_WHITE_SOLDIERS",
    )
    bear_decel_rev = (mom_decel == "BEAR_DECEL_TOP") or (prem_exhaust == "CALL_EXHAUSTION_TOP")
    bull_decel_rev = (mom_decel == "BULL_DECEL_BOTTOM") or (prem_exhaust == "PUT_EXHAUSTION_BOTTOM")
    bear_oc_rev = (atm_ce_trend in ("LU", "SB")) and (atm_pe_trend in ("LB", "SC"))
    bull_oc_rev = (atm_pe_trend in ("LU", "SB")) and (atm_ce_trend in ("LB", "SC"))
    at_top_boundary = (not is_bn) and (
        envelope_pos == "AT_EXPECTED_UPPER"
        or (session_upper > 0 and spot >= (session_upper - 12.0))
        or (call_gamma_wall > 0 and -25.0 <= (spot - call_gamma_wall) <= 25.0)
    )
    at_bot_boundary = (not is_bn) and (
        envelope_pos == "AT_EXPECTED_LOWER"
        or (session_lower > 0 and spot <= (session_lower + 12.0))
        or (put_gamma_wall > 0 and -25.0 <= (spot - put_gamma_wall) <= 25.0)
    )
    syn_basis_bear = syn_basis_5m is not None and float(syn_basis_5m) <= -4.5
    syn_basis_bull = syn_basis_5m is not None and float(syn_basis_5m) >= 4.5
    wing_iv_top = (delta_ce_iv_5m is not None and float(delta_ce_iv_5m) <= -0.4) and (
        delta_iv_skew_5m is not None and float(delta_iv_skew_5m) >= 0.4
    )
    wing_iv_bot = (delta_pe_iv_5m is not None and float(delta_pe_iv_5m) <= -0.4) and (
        delta_iv_skew_5m is not None and float(delta_iv_skew_5m) <= -0.4
    )

    bear_rev_score = 0
    bear_rev_reasons: List[str] = []
    prior_bull_ext = (bounce_day_lo >= 80.0 * sc) or (dist_vwap >= 30.0 * sc) or (orb_state == "ABOVE_ORB_HIGH") or at_top_boundary
    if prior_bull_ext and drop_30m >= 25.0 * sc and drop_day_hi >= 25.0 * sc and not late_put_chase:
        if ema9 is not None and ema9_dist_f <= -2.5 * sc:
            bear_rev_score += 22
            bear_rev_reasons.append(f"EMA9_BROKEN({ema9_dist_f:+.1f})")
        if mom5 <= -10.0 * sc and mom15 <= -18.0 * sc:
            bear_rev_score += 22
            bear_rev_reasons.append(f"VEL_FLIP({mom5:+.1f}/{mom15:+.1f})")
        elif mom5 <= -16.0 * sc and mom15 <= -10.0 * sc:
            bear_rev_score += 18
            bear_rev_reasons.append(f"SHARP_DROP({mom5:+.1f})")
        if not has_cvd or eff_cvd <= -1800:
            bear_rev_score += 16
            bear_rev_reasons.append(f"CVD_SELL({eff_cvd:+,})")
        if mkt_struct in ("BEARISH_CHOCH", "LH_LL_DOWNTREND"):
            bear_rev_score += 14
            bear_rev_reasons.append(mkt_struct)
        if smt_div == "BEARISH_SMT_DIVERGENCE":
            bear_rev_score += 16
            bear_rev_reasons.append("BN_BEARISH_SMT")
        if rsi_div == "BEARISH_DIV":
            bear_rev_score += 12
            bear_rev_reasons.append("RSI_BEARISH_DIV")
        if oi_dir < 0 or ce_shift_15m >= 1_500_000 or oi_unwind == "PUT_WRITERS_UNWINDING":
            bear_rev_score += 14
            bear_rev_reasons.append("OPT_CALL_WRITING")
        if hw_mom_15m <= -0.12:
            bear_rev_score += 10
            bear_rev_reasons.append(f"HW_SELL({hw_mom_15m:+.2f}%)")
        if dist_vwap <= -5.0 * sc:
            bear_rev_score += 10
            bear_rev_reasons.append("VWAP_LOST")
        if l2_abs_sig == "BEARISH_ABSORPTION" and l2_abs_str >= 60:
            bear_rev_score += 15
            bear_rev_reasons.append(f"L2_ASK_ABSORB({l2_abs_str})")
        if va_state == "VAH_REJECTION":
            bear_rev_score += 12
            bear_rev_reasons.append("VAH_80PCT_REJECT")
        if bear_candle_rev:
            bear_rev_score += 12
            bear_rev_reasons.append(f"CANDLE:{candle_pattern}")
        if bear_decel_rev:
            bear_rev_score += 12
            bear_rev_reasons.append(f"DECEL:{prem_exhaust if prem_exhaust == 'CALL_EXHAUSTION_TOP' else f'{exhaustion_ratio:.2f}'}")
        if bear_oc_rev:
            bear_rev_score += 14
            bear_rev_reasons.append(f"OC_SHIFT(CE:{atm_ce_trend}/PE:{atm_pe_trend})")
        if at_top_boundary:
            bear_rev_score += 12
            bear_rev_reasons.append("TOP_ENVELOPE_WALL")
        if syn_basis_bear:
            bear_rev_score += 12
            bear_rev_reasons.append(f"BASIS_FLIP({float(syn_basis_5m):+.1f})")
        if wing_iv_top:
            bear_rev_score += 12
            bear_rev_reasons.append("TOP_WING_IV_DIVERGE")

    bull_rev_score = 0
    bull_rev_reasons: List[str] = []
    prior_bear_ext = (drop_day_hi >= 80.0 * sc) or (dist_vwap <= -30.0 * sc) or (orb_state == "BELOW_ORB_LOW") or at_bot_boundary
    if prior_bear_ext and bounce_30m >= 25.0 * sc and bounce_day_lo >= 25.0 * sc and not late_call_chase:
        if ema9 is not None and ema9_dist_f >= 2.5 * sc:
            bull_rev_score += 22
            bull_rev_reasons.append(f"EMA9_RECLAIMED({ema9_dist_f:+.1f})")
        if mom5 >= 10.0 * sc and mom15 >= 18.0 * sc:
            bull_rev_score += 22
            bull_rev_reasons.append(f"VEL_FLIP({mom5:+.1f}/{mom15:+.1f})")
        elif mom5 >= 16.0 * sc and mom15 >= 10.0 * sc:
            bull_rev_score += 18
            bull_rev_reasons.append(f"SHARP_BOUNCE({mom5:+.1f})")
        if not has_cvd or eff_cvd >= 1800:
            bull_rev_score += 16
            bull_rev_reasons.append(f"CVD_BUY({eff_cvd:+,})")
        if mkt_struct in ("BULLISH_CHOCH", "HH_HL_UPTREND"):
            bull_rev_score += 14
            bull_rev_reasons.append(mkt_struct)
        if smt_div == "BULLISH_SMT_DIVERGENCE":
            bull_rev_score += 16
            bull_rev_reasons.append("BN_BULLISH_SMT")
        if rsi_div == "BULLISH_DIV":
            bull_rev_score += 12
            bull_rev_reasons.append("RSI_BULLISH_DIV")
        if oi_dir > 0 or pe_shift_15m >= 1_500_000 or oi_unwind == "CALL_WRITERS_UNWINDING":
            bull_rev_score += 14
            bull_rev_reasons.append("OPT_PUT_WRITING")
        if hw_mom_15m >= 0.12:
            bull_rev_score += 10
            bull_rev_reasons.append(f"HW_BUY({hw_mom_15m:+.2f}%)")
        if dist_vwap >= 5.0 * sc:
            bull_rev_score += 10
            bull_rev_reasons.append("VWAP_RECLAIMED")
        if l2_abs_sig == "BULLISH_ABSORPTION" and l2_abs_str >= 60:
            bull_rev_score += 15
            bull_rev_reasons.append(f"L2_BID_ABSORB({l2_abs_str})")
        if va_state == "VAL_REJECTION":
            bull_rev_score += 12
            bull_rev_reasons.append("VAL_80PCT_REJECT")
        if bull_candle_rev:
            bull_rev_score += 12
            bull_rev_reasons.append(f"CANDLE:{candle_pattern}")
        if bull_decel_rev:
            bull_rev_score += 12
            bull_rev_reasons.append(f"DECEL:{prem_exhaust if prem_exhaust == 'PUT_EXHAUSTION_BOTTOM' else f'{exhaustion_ratio:.2f}'}")
        if bull_oc_rev:
            bull_rev_score += 14
            bull_rev_reasons.append(f"OC_SHIFT(CE:{atm_ce_trend}/PE:{atm_pe_trend})")
        if at_bot_boundary:
            bull_rev_score += 12
            bull_rev_reasons.append("BOT_ENVELOPE_WALL")
        if syn_basis_bull:
            bull_rev_score += 12
            bull_rev_reasons.append(f"BASIS_FLIP({float(syn_basis_5m):+.1f})")
        if wing_iv_bot:
            bull_rev_score += 12
            bull_rev_reasons.append("BOT_WING_IV_DIVERGE")

    bear_rev_confirm_sigs = sum(
        [
            smt_div == "BEARISH_SMT_DIVERGENCE",
            rsi_div == "BEARISH_DIV",
            l2_abs_sig == "BEARISH_ABSORPTION" and l2_abs_str >= 60,
            va_state == "VAH_REJECTION",
            dist_vwap <= -5.0 * sc,
            ce_shift_15m >= 1_500_000 or oi_unwind == "PUT_WRITERS_UNWINDING",
            mom5 <= -20.0 * sc and hw_mom_15m <= -0.10,
            (bear_candle_rev and bear_decel_rev) or (prem_exhaust == "CALL_EXHAUSTION_TOP"),
            bear_oc_rev,
            at_top_boundary,
            syn_basis_bear,
            wing_iv_top,
        ]
    )
    bull_rev_confirm_sigs = sum(
        [
            smt_div == "BULLISH_SMT_DIVERGENCE",
            rsi_div == "BULLISH_DIV",
            l2_abs_sig == "BULLISH_ABSORPTION" and l2_abs_str >= 60,
            va_state == "VAL_REJECTION",
            dist_vwap >= 5.0 * sc,
            pe_shift_15m >= 1_500_000 or oi_unwind == "CALL_WRITERS_UNWINDING",
            mom5 >= 20.0 * sc and hw_mom_15m >= 0.10,
            (bull_candle_rev and bull_decel_rev) or (prem_exhaust == "PUT_EXHAUSTION_BOTTOM"),
            bull_oc_rev,
            at_bot_boundary,
            syn_basis_bull,
            wing_iv_bot,
        ]
    )

    # Require genuine structural failure + multi-pillar confirmation so early counter-trend catches
    # stay in REVERSAL_WATCH until VWAP/EMA or Option Chain wall exhaustion proves reversal!
    bear_inst_catalyst = (
        smt_div == "BEARISH_SMT_DIVERGENCE"
        or rsi_div == "BEARISH_DIV"
        or (l2_abs_sig == "BEARISH_ABSORPTION" and l2_abs_str >= 60)
        or va_state == "VAH_REJECTION"
        or dist_vwap <= -5.0 * sc
        or prem_exhaust == "CALL_EXHAUSTION_TOP"
        or bear_oc_rev
        or at_top_boundary
        or syn_basis_bear
        or wing_iv_top
    )
    bull_inst_catalyst = (
        smt_div == "BULLISH_SMT_DIVERGENCE"
        or rsi_div == "BULLISH_DIV"
        or (l2_abs_sig == "BULLISH_ABSORPTION" and l2_abs_str >= 60)
        or va_state == "VAL_REJECTION"
        or dist_vwap >= 5.0 * sc
        or prem_exhaust == "PUT_EXHAUSTION_BOTTOM"
        or bull_oc_rev
        or at_bot_boundary
        or syn_basis_bull
        or wing_iv_bot
    )
    bear_req_conf = 2 if (prem_exhaust == "CALL_EXHAUSTION_TOP" or (l2_abs_sig == "BEARISH_ABSORPTION" and l2_abs_str >= 60)) else 3
    bull_req_conf = 2 if (prem_exhaust == "PUT_EXHAUSTION_BOTTOM" or (l2_abs_sig == "BULLISH_ABSORPTION" and l2_abs_str >= 60)) else 3
    bear_rev_valid = (
        bear_rev_score >= 82
        and bear_rev_confirm_sigs >= bear_req_conf
        and bear_inst_catalyst
        and adx_f >= 18.0
        and drop_30m >= 30.0 * sc
        and (ema9 is None or ema9_dist_f <= -3.0 * sc)
        and mom5 <= -14.0 * sc
        and mom15 <= -16.0 * sc
        and (not has_cvd or eff_cvd <= -2200)
        and drop_day_hi <= 170.0 * sc
    )
    bull_rev_valid = (
        bull_rev_score >= 82
        and bull_rev_confirm_sigs >= bull_req_conf
        and bull_inst_catalyst
        and adx_f >= 18.0
        and bounce_30m >= 30.0 * sc
        and (ema9 is None or ema9_dist_f >= 3.0 * sc)
        and mom5 >= 14.0 * sc
        and mom15 >= 16.0 * sc
        and (not has_cvd or eff_cvd >= 2200)
        and bounce_day_lo <= 170.0 * sc
    )

    if bear_rev_valid and bear_rev_score >= bull_rev_score:
        reversal_detected = "BEARISH_TOP_REVERSAL"
        reversal_score = min(100, bear_rev_score)
        rev_notes = bear_rev_reasons
    elif bull_rev_valid:
        reversal_detected = "BULLISH_BOTTOM_REVERSAL"
        reversal_score = min(100, bull_rev_score)
        rev_notes = bull_rev_reasons
    else:
        reversal_detected = "NONE"
        reversal_score = min(100, max(bear_rev_score, bull_rev_score))
        rev_notes = []

    # ------------------------------------------------------------------
    # 3. ANTI-CHASE PULLBACK GEOMETRY & MULTI-PLAYBOOK SELECTION
    # ------------------------------------------------------------------
    new_entries_allowed = bool(session_ctx.get("new_entries_allowed", True))
    is_open = bool(session_ctx.get("is_market_open", True))

    # Session time-of-day microstructure gating:
    # - 09:15-09:44 IST (Initial Balance opening stop-hunt window): demand A++ impulse + BankNifty alignment
    # - 13:30-15:05 IST (Afternoon chop/fakeout window): demand stronger 15m momentum or BankNifty confirmation
    m_time_str = str(session_ctx.get("market_time") or state_dict.get("market_time") or "")
    mins_since_open = session_ctx.get("minutes_since_open")
    if mins_since_open is None and ":" in m_time_str:
        try:
            tp = m_time_str.split(":")
            mins_since_open = (int(tp[0]) * 60 + int(tp[1])) - (9 * 60 + 15)
        except Exception:
            mins_since_open = None
    in_initial_balance = mins_since_open is not None and 0 <= int(mins_since_open) < 30
    in_lunch_chop = mins_since_open is not None and 115 <= int(mins_since_open) < 160
    in_afternoon_window = mins_since_open is not None and int(mins_since_open) >= 255
    in_late_chop = mins_since_open is not None and int(mins_since_open) >= 280
    in_pre_embargo_tail = mins_since_open is not None and int(mins_since_open) >= 340
    bn_m5_val = float(bn_st.get("momentum_5m_pts") or 0.0) if bn_st else 0.0
    bn_m15_val = float(bn_st.get("momentum_15m_pts") or 0.0) if bn_st else 0.0
    bn_aligned_bull = is_bn or (not bn_st) or (bn_m5_val >= 8.0 and bn_m15_val >= 15.0)
    bn_aligned_bear = is_bn or (not bn_st) or (bn_m5_val <= -8.0 and bn_m15_val <= -15.0)

    # Avoid chasing already-vertical exhaustion bars far away from EMA9
    not_chasing_call = (abs(mom5) < 48.0 * sc) and (dist_ema9_atr <= 1.70) and (not late_call_chase)
    not_chasing_put = (abs(mom5) < 48.0 * sc) and (dist_ema9_atr >= -1.70) and (not late_put_chase)

    # Avoid buying CALL/PUT directly into an active SMT/L2/VAH-VAL or confirmed RSI reversal trap;
    # stale RSI-only divergence during an un-decelerated impulse breakout (zero candle/decel/OC reversal) is not a reversal trap.
    rsi_bear_trap_ok = rsi_div == "BEARISH_DIV" and (
        mom5 < 18.0 * sc
        or mom15 < 25.0 * sc
        or exhaustion_ratio < 0.65
        or bear_candle_rev
        or bear_decel_rev
        or bear_oc_rev
        or prem_exhaust == "CALL_EXHAUSTION_TOP"
    )
    rsi_bull_trap_ok = rsi_div == "BULLISH_DIV" and (
        mom5 > -18.0 * sc
        or mom15 > -25.0 * sc
        or exhaustion_ratio < 0.65
        or bull_candle_rev
        or bull_decel_rev
        or bull_oc_rev
        or prem_exhaust == "PUT_EXHAUSTION_BOTTOM"
    )
    top_trap_active = (
        (
            smt_div == "BEARISH_SMT_DIVERGENCE"
            or rsi_bear_trap_ok
            or (l2_abs_sig == "BEARISH_ABSORPTION" and l2_abs_str >= 70)
            or va_state == "VAH_REJECTION"
        )
        and drop_day_hi <= 25.0 * sc
        and bounce_day_lo >= 100.0 * sc
        and oi_unwind != "CALL_WRITERS_UNWINDING"
    )
    bottom_trap_active = (
        (
            smt_div == "BULLISH_SMT_DIVERGENCE"
            or rsi_bull_trap_ok
            or (l2_abs_sig == "BULLISH_ABSORPTION" and l2_abs_str >= 70)
            or va_state == "VAL_REJECTION"
        )
        and bounce_day_lo <= 25.0 * sc
        and drop_day_hi >= 100.0 * sc
        and oi_unwind != "PUT_WRITERS_UNWINDING"
    )

    true_pin_trap = (
        gamma_reg == "LONG_GAMMA_PIN"
        and oi_bias == "STRADDLE_WRITING_PIN"
        and pin_risk == "HIGH"
        and abs(mom5) < 25.0 * sc
    )

    # Continuous Intraday Auction Regime Classifier
    if true_pin_trap:
        intraday_regime = "EXPIRY_PIN"
    elif (
        dist_vwap >= 8.0 * sc
        and (ema_cross == "BULLISH" or ema9_dist_f >= 2.0 * sc)
        and mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH", "COMPRESSION")
        and (mom15 >= 10.0 * sc or va_state == "ABOVE_VALUE_AREA")
    ):
        intraday_regime = "TREND_UP"
    elif (
        dist_vwap <= -8.0 * sc
        and (ema_cross == "BEARISH" or ema9_dist_f <= -2.0 * sc)
        and mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH", "COMPRESSION")
        and (mom15 <= -10.0 * sc or va_state == "BELOW_VALUE_AREA")
    ):
        intraday_regime = "TREND_DOWN"
    else:
        intraday_regime = "BALANCE_ROTATION"

    # Explicit 4-State Live Market Phase (`TREND_BULLISH`, `TREND_BEARISH`, `NEUTRAL_RANGE`, `REVERSAL_WATCH_*`, `EXPIRY_PIN`)
    if true_pin_trap:
        market_phase = "EXPIRY_PIN"
    elif bull_rev_valid or mom_decel == "BULL_DECEL_BOTTOM" or prem_exhaust == "PUT_EXHAUSTION_BOTTOM" or (bull_candle_rev and drop_day_hi >= 45.0 * sc):
        market_phase = "REVERSAL_WATCH_BOTTOM"
    elif bear_rev_valid or mom_decel == "BEAR_DECEL_TOP" or prem_exhaust == "CALL_EXHAUSTION_TOP" or (bear_candle_rev and bounce_day_lo >= 45.0 * sc):
        market_phase = "REVERSAL_WATCH_TOP"
    elif intraday_regime == "TREND_UP":
        market_phase = "TREND_BULLISH"
    elif intraday_regime == "TREND_DOWN":
        market_phase = "TREND_BEARISH"
    else:
        market_phase = "NEUTRAL_RANGE"

    # Normalized multi-signal flow acceptance so isolated 1m quote noise doesn't blind trend playbooks
    bull_flow_ok = (not has_cvd) or eff_cvd >= 1200 or (
        eff_cvd >= 0
        and (cvd_z is None or cvd_z >= 0.20)
        and hw_mom_15m >= 0.10
        and (bn_aligned_bull or oi_dir > 0)
    )
    bear_flow_ok = (not has_cvd) or eff_cvd <= -1200 or (
        eff_cvd <= 0
        and (cvd_z is None or cvd_z <= -0.20)
        and hw_mom_15m <= -0.10
        and (bn_aligned_bear or oi_dir < 0)
    )
    post_ib_wide_or = (not in_initial_balance) and or_width_pts >= (85.0 * sc)
    bn_vwap_bull_ok = is_bn or (not bn_st) or (
        (bn_ltp <= 0 or bn_vwap <= 0 or bn_ltp >= bn_vwap - 30.0)
        and (bn_ema_cross != "BEARISH")
    )
    bn_vwap_bear_ok = is_bn or (not bn_st) or (
        (bn_ltp <= 0 or bn_vwap <= 0 or bn_ltp <= bn_vwap + 30.0)
        and (bn_ema_cross != "BULLISH")
    )
    vix_min_long = float(getattr(settings, "LONG_VIX_MIN", 13.0) or 13.0)
    vix_max_long = float(getattr(settings, "LONG_VIX_MAX", 18.5) or 18.5)
    avoid_0dte_long = bool(getattr(settings, "AVOID_0DTE_LONG_ENTRIES", True))
    dte_trend_ok = (not avoid_0dte_long) or (not has_explicit_dte) or (dte_nifty >= 0.7)
    extreme_momentum_override = abs(mom15) >= 38.0 * sc and abs(micro_score) >= 75.0
    strong_orb_adx_override = (
        not in_initial_balance
        and orb_state in ("ABOVE_ORB_HIGH", "BELOW_ORB_LOW")
        and adx_f >= 30.0
        and abs(micro_score) >= 75.0
        and abs(mom5) >= 15.0 * sc
        and abs(mom15) >= 18.0 * sc
    )
    vix_trend_ok = (not has_live_vix) or (vix_min_long <= vix_ltp <= vix_max_long) or extreme_momentum_override or strong_orb_adx_override
    fresh_wide_orb_call = (
        or_width_pts >= 120.0 * sc
        and orb_state == "ABOVE_ORB_HIGH"
        and orb_high > 0.0
        and 0.0 < (spot - orb_high) <= 45.0 * sc
        and adx_f >= 24.0
        and abs(dist_ema9_atr) <= 1.85
    )
    fresh_wide_orb_put = (
        or_width_pts >= 120.0 * sc
        and orb_state == "BELOW_ORB_LOW"
        and orb_low > 0.0
        and 0.0 < (orb_low - spot) <= 45.0 * sc
        and adx_f >= 24.0
        and abs(dist_ema9_atr) <= 1.85
    )
    sr_levels_pre = extract_structural_sr_levels(
        state_dict,
        index_key,
        day_high=float(st.get("day_high") or idx_doc.get("high") or 0.0),
        day_low=float(st.get("day_low") or idx_doc.get("low") or 0.0),
        spot=spot,
        short_term=st,
    )
    prev_5m_c_pre = st.get("prev_5m_close")
    pullback_curl_ok_call = (
        orb_state == "ABOVE_ORB_HIGH"
        and pullback_curl == "BULLISH_PULLBACK_CURL"
        and (-0.45 <= dist_ema9_atr <= (0.92 if is_bn else 1.32))
        and adx_f >= 26.0
        and rsi_f < 78.0
        and mom5 >= 12.0 * sc
        and mom15 >= 18.0 * sc
        and evaluate_structural_sr_runway(
            "ENTER_CALL",
            spot=spot,
            atr_5m=atr_5m,
            idx_scale=sc,
            sr_levels=sr_levels_pre,
            prev_5m_close=prev_5m_c_pre,
            allow_intraday_breakout=can_break_intraday_swing("ENTER_CALL", adx_val, mom15, gamma_reg, sc),
        )
        is None
    )
    pullback_curl_ok_put = (
        orb_state == "BELOW_ORB_LOW"
        and pullback_curl == "BEARISH_PULLBACK_CURL"
        and (-(0.92 if is_bn else 1.32) <= dist_ema9_atr <= 0.45)
        and adx_f >= 26.0
        and rsi_f > 22.0
        and mom5 <= -12.0 * sc
        and mom15 <= -18.0 * sc
        and evaluate_structural_sr_runway(
            "ENTER_PUT",
            spot=spot,
            atr_5m=atr_5m,
            idx_scale=sc,
            sr_levels=sr_levels_pre,
            prev_5m_close=prev_5m_c_pre,
            allow_intraday_breakout=can_break_intraday_swing("ENTER_PUT", adx_val, mom15, gamma_reg, sc),
        )
        is None
    )

    # Anti-countertrend lock: during active trend above/below VWAP + EMA21, only trigger Failed Auction reversals
    # with overwhelming structural failure (score >= 86) or when VWAP/VAH failure is explicit
    bear_trend_lock_ok = (
        (intraday_regime != "TREND_UP")
        or (bear_rev_score >= 82 and bear_rev_confirm_sigs >= 2 and (bear_candle_rev or bear_decel_rev or bear_oc_rev))
        or (bear_rev_score >= 86 and bear_rev_confirm_sigs >= 3)
        or dist_vwap <= -2.0 * sc
    )
    bull_trend_lock_ok = (
        (intraday_regime != "TREND_DOWN")
        or (bull_rev_score >= 82 and bull_rev_confirm_sigs >= 2 and (bull_candle_rev or bull_decel_rev or bull_oc_rev))
        or (bull_rev_score >= 86 and bull_rev_confirm_sigs >= 3)
        or dist_vwap >= 2.0 * sc
    )

    playbook = "NO_EDGE_WAIT"
    rec_action = "OBSERVE"
    rec_dir = "NEUTRAL"
    sig_conf = 0
    is_reversal_play = False
    orb_doc = {} if is_bn else (idx_doc.get("orb_trend_day") or {})
    validated_playbook = False
    exit_plan = None

    rev_0dte_ok = dte_trend_ok or (
        adx_f >= 24.0
        and (not has_cvd or abs(eff_cvd) >= 3000)
        and (reversal_score >= 95 or smt_div != "NONE" or rsi_div != "NONE" or l2_abs_str >= 70)
    )
    # Anti-spike guard for counter-trend reversals: avoid fading *after* a vertical >=1.35 ATR / >=34pt impulse spike
    rev_entry_call_ok = not_chasing_call and (dist_ema9_atr <= 1.35) and (abs(mom5) < 34.0 * sc)
    rev_entry_put_ok = not_chasing_put and (dist_ema9_atr >= -1.35) and (abs(mom5) < 34.0 * sc)
    # Symmetric 0-DTE trend continuation bypass: allow strong institutional trend days (ADX >= 23, aligned VWAP/EMA/CVD)
    # while keeping AVOID_0DTE_LONG_ENTRIES=true blocking choppy/low-ADX expiry theta traps
    trend_0dte_ok = dte_trend_ok or (
        not in_initial_balance
        and adx_f >= 23.0
        and (not has_cvd or abs(eff_cvd) >= 2200)
        and (
            (dist_vwap >= 18.0 * sc and mom15 >= 22.0 * sc and ema_cross == "BULLISH")
            or (dist_vwap <= -18.0 * sc and mom15 <= -22.0 * sc and ema_cross == "BEARISH")
        )
    )
    # On 0-DTE expiry days, require genuine ADX>=22 trend + >=5000 CVD + >=20pt 5m velocity (never waive low-ADX spikes)
    squeeze_0dte_ok = dte_trend_ok or (
        adx_f >= 22.0 and (not has_cvd or abs(eff_cvd) >= 5000) and abs(mom5) >= 20.0 * sc
    )

    in_opening_hour = mins_since_open is not None and int(mins_since_open) < 75
    if not is_open or not new_entries_allowed or in_pre_embargo_tail or macro_embargo_active:
        playbook = "MACRO_EVENT_EMBARGO" if macro_embargo_active else "SESSION_LOCKED"
        if macro_embargo_active and macro_emb.get("reason"):
            evidence.append(str(macro_emb["reason"]))
    elif orb_doc.get("entry_signal") and orb_doc.get("side") in ("CALL", "PUT"):
        playbook = ORB_TREND_DAY_PLAYBOOK
        rec_action = "ENTER_CALL" if orb_doc["side"] == "CALL" else "ENTER_PUT"
        rec_dir = "BULLISH" if orb_doc["side"] == "CALL" else "BEARISH"
        sig_conf = 90
        validated_playbook = True
        exit_plan = build_exit_plan(orb_doc)
        evidence.append(
            f"ORB15_NARROW(w={orb_doc.get('or_width')}<=p40 {orb_doc.get('width_threshold')}, "
            f"break {orb_doc.get('breakout_time')}, stop {orb_doc.get('index_stop')})"
        )
    elif reversal_detected == "BEARISH_TOP_REVERSAL" and bear_trend_lock_ok and rev_0dte_ok and (bn_aligned_bear or prem_exhaust == "CALL_EXHAUSTION_TOP") and rev_entry_put_ok and not in_opening_hour and (not in_lunch_chop or (reversal_score >= 95 and adx_f >= 25.0)):
        playbook = "FAILED_AUCTION_REVERSAL"
        rec_action = "ENTER_PUT"
        rec_dir = "BEARISH"
        sig_conf = min(96, max(90, int(74 + reversal_score * 0.22)))
        is_reversal_play = True
    elif reversal_detected == "BULLISH_BOTTOM_REVERSAL" and bull_trend_lock_ok and rev_0dte_ok and (bn_aligned_bull or prem_exhaust == "PUT_EXHAUSTION_BOTTOM") and rev_entry_call_ok and not in_opening_hour and (not in_lunch_chop or (reversal_score >= 95 and adx_f >= 25.0)):
        playbook = "FAILED_AUCTION_REVERSAL"
        rec_action = "ENTER_CALL"
        rec_dir = "BULLISH"
        sig_conf = min(96, max(90, int(74 + reversal_score * 0.22)))
        is_reversal_play = True
    elif not true_pin_trap:
        # Playbook 1: Verified Writer-Unwind Squeeze
        if (
            oi_unwind == "CALL_WRITERS_UNWINDING"
            and (orb_state == "ABOVE_ORB_HIGH" or dist_vwap >= 18.0 * sc)
            and (gamma_reg == "SHORT_GAMMA_ACCELERATOR" or dist_vwap <= (185.0 if fresh_wide_orb_call else 115.0) * sc)
            and (-1.20 <= dist_ema9_atr <= 1.65)
            and (dist_ema9_atr <= 1.35 or mom5 >= 18.0 * sc)
            and 9.0 * sc <= mom5 < 52.0 * sc
            and mom15 >= 15.0 * sc
            and bull_flow_ok
            and (not has_cvd or eff_cvd >= 1800)
            and (adx_f >= 16.5 or brk_ovr == "CALL_BREAKOUT_ADX_WAIVED" or (not has_cvd or eff_cvd >= 5000))
            and (not in_lunch_chop or adx_f >= 21.0)
            and squeeze_0dte_ok
            and ((not late_call_chase) or (orb_state == "ABOVE_ORB_HIGH" and (not has_cvd or eff_cvd >= 4000) and dist_ema9_atr <= 1.65))
            and seller_trap in ("LOW", "NONE", "")
        ):
            playbook = "SQUEEZE_WRITER_UNWIND"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = 95
            evidence.append("SQUEEZE_UNWIND_CALL")
        elif (
            oi_unwind == "PUT_WRITERS_UNWINDING"
            and (orb_state == "BELOW_ORB_LOW" or dist_vwap <= -18.0 * sc)
            and (gamma_reg == "SHORT_GAMMA_ACCELERATOR" or dist_vwap >= -(185.0 if fresh_wide_orb_put else 115.0) * sc)
            and (-1.65 <= dist_ema9_atr <= 1.20)
            and (dist_ema9_atr >= -1.35 or mom5 <= -18.0 * sc)
            and -52.0 * sc < mom5 <= -9.0 * sc
            and mom15 <= -15.0 * sc
            and bear_flow_ok
            and (not has_cvd or eff_cvd <= -1800)
            and (adx_f >= 16.5 or brk_ovr == "PUT_BREAKOUT_ADX_WAIVED" or (not has_cvd or eff_cvd <= -5000))
            and (not in_lunch_chop or adx_f >= 21.0)
            and squeeze_0dte_ok
            and ((not late_put_chase) or (orb_state == "BELOW_ORB_LOW" and (not has_cvd or eff_cvd <= -4000) and dist_ema9_atr >= -1.65))
            and seller_trap in ("LOW", "NONE", "")
        ):
            playbook = "SQUEEZE_WRITER_UNWIND"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = 95
            evidence.append("SQUEEZE_UNWIND_PUT")

        # Playbook 2: Trend Pullback to Value (High R:R 5m EMA9 pullback curl -> reclaim prior 5m swing bar)
        # Keep Nifty liquidity pullbacks at [-0.45..+1.30 ATR] while clamping illiquid BankNifty spikes to <= 0.92 ATR
        elif (
            micro_bias == "BULLISH"
            and micro_alignment_pct >= (78.0 if in_initial_balance else 72.0)
            and micro_score >= (55.0 if in_initial_balance else 42.0)
            and ema_cross == "BULLISH"
            and dist_vwap >= max(5.0 * sc, atr_5m * 0.25)
            and (not has_live_5m_curl or pullback_curl == "BULLISH_PULLBACK_CURL")
            and orb_state == "ABOVE_ORB_HIGH"
            and ((-0.45 <= dist_ema9_atr <= (0.92 if is_bn else 1.32)))
            and (10.0 if in_initial_balance else 5.0) * sc <= mom5 < 42.0 * sc
            and mom15 >= (20.0 if in_initial_balance else 12.0) * sc
            and (not in_initial_balance or bn_aligned_bull)
            and (not in_lunch_chop or (adx_f >= 23.0 and mom15 >= 18.0 * sc))
            and (not in_afternoon_window or bn_aligned_bull or mom15 >= 24.0 * sc)
            and (not in_late_chop or (bn_aligned_bull and adx_f >= 25.0 and mom15 >= 28.0 * sc))
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bull_ok
            and (adx_f >= 16.5 or mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH"))
            and bull_flow_ok
            and (rsi_f < 84.0 or dist_ema9_atr <= 1.05)
            and (not_chasing_call or pullback_curl_ok_call)
            and not top_trap_active
            and seller_trap != "HIGH_CALL_WRITER_CAP"
        ):
            playbook = "TREND_PULLBACK_TO_VALUE"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = min(96, max(92 if pullback_curl == "BULLISH_PULLBACK_CURL" else 91, int(80 + (micro_score * 0.19))))
        elif (
            micro_bias == "BEARISH"
            and micro_alignment_pct >= (78.0 if in_initial_balance else 72.0)
            and micro_score <= (-55.0 if in_initial_balance else -42.0)
            and ema_cross == "BEARISH"
            and dist_vwap <= -max(5.0 * sc, atr_5m * 0.25)
            and (not has_live_5m_curl or pullback_curl == "BEARISH_PULLBACK_CURL")
            and orb_state == "BELOW_ORB_LOW"
            and ((-(0.92 if is_bn else 1.32) <= dist_ema9_atr <= 0.45))
            and -42.0 * sc < mom5 <= -(10.0 if in_initial_balance else 5.0) * sc
            and mom15 <= -(20.0 if in_initial_balance else 12.0) * sc
            and (not in_initial_balance or bn_aligned_bear)
            and (not in_lunch_chop or (adx_f >= 23.0 and mom15 <= -18.0 * sc))
            and (not in_afternoon_window or bn_aligned_bear or mom15 <= -24.0 * sc)
            and (not in_late_chop or (bn_aligned_bear and adx_f >= 25.0 and mom15 <= -28.0 * sc))
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bear_ok
            and (adx_f >= 16.5 or mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH"))
            and bear_flow_ok
            and (rsi_f > 16.0 or dist_ema9_atr >= -1.05)
            and (not_chasing_put or pullback_curl_ok_put)
            and not bottom_trap_active
            and seller_trap != "HIGH_PUT_WRITER_FLOOR"
        ):
            playbook = "TREND_PULLBACK_TO_VALUE"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = min(96, max(92 if pullback_curl == "BEARISH_PULLBACK_CURL" else 91, int(80 + (abs(micro_score) * 0.19))))

        # Playbook 3: High-Conviction Neutral Box / Consolidation Expansion Breakout
        # Requires live Option Chain confirmation (volume surge >= 1.65x / LB / SC / writer unwind) + tight EMA9 entry!
        elif (
            not in_initial_balance
            and not in_lunch_chop
            and not in_afternoon_window
            and adx_f >= 22.0
            and micro_bias == "BULLISH"
            and micro_alignment_pct >= 78.0
            and micro_score >= 54.0
            and (vol_surge_ratio >= 1.65 or atm_ce_trend in ("LB", "SC") or oi_unwind == "CALL_WRITERS_UNWINDING")
            and (
                (consol_breakout == "BULLISH_CONSOL_BREAKOUT" and orb_state == "ABOVE_ORB_HIGH")
                or neutral_box_breakout == "BULL_BREAKOUT"
            )
            and (-0.25 <= dist_ema9_atr <= 0.90)
            and dist_vwap >= 12.0 * sc
            and mom5 >= 11.0 * sc
            and mom15 >= 22.0 * sc
            and ema9 is not None and ema9_dist_f >= 3.0 * sc and ema_cross == "BULLISH"
            and bn_aligned_bull
            and bull_flow_ok
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bull_ok
            and not_chasing_call
            and not top_trap_active
        ):
            playbook = "CONSOLIDATION_EXPANSION_BREAKOUT"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = min(96, max(91, int(78 + micro_score * 0.20 + (2 if vol_surge_ratio >= 1.8 else 0))))
        elif (
            not in_initial_balance
            and not in_lunch_chop
            and not in_afternoon_window
            and adx_f >= 22.0
            and micro_bias == "BEARISH"
            and micro_alignment_pct >= 78.0
            and micro_score <= -54.0
            and (vol_surge_ratio >= 1.65 or atm_pe_trend in ("LB", "SC") or oi_unwind == "PUT_WRITERS_UNWINDING")
            and (
                (consol_breakout == "BEARISH_CONSOL_BREAKOUT" and orb_state == "BELOW_ORB_LOW")
                or neutral_box_breakout == "BEAR_BREAKDOWN"
            )
            and (-0.90 <= dist_ema9_atr <= 0.25)
            and dist_vwap <= -12.0 * sc
            and mom5 <= -11.0 * sc
            and mom15 <= -22.0 * sc
            and ema9 is not None and ema9_dist_f <= -3.0 * sc and ema_cross == "BEARISH"
            and bn_aligned_bear
            and bear_flow_ok
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bear_ok
            and not_chasing_put
            and not bottom_trap_active
        ):
            playbook = "CONSOLIDATION_EXPANSION_BREAKOUT"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = min(96, max(91, int(78 + abs(micro_score) * 0.20)))

        # Playbook 4: VWAP Acceptance Trend Drive (requires ADX>=21 or verified breakout ADX waiver + EMA cross + clean ORB/broad confirmation)
        elif (
            not in_initial_balance
            and (adx_f >= 21.0 or brk_ovr == "CALL_BREAKOUT_ADX_WAIVED" or (not in_lunch_chop and adx_f >= 19.5 and mom15 >= 35.0 * sc))
            and micro_bias == "BULLISH"
            and micro_alignment_pct >= 78.0
            and micro_score >= 54.0
            and ema_cross == "BULLISH" and mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH")
            and 10.0 * sc <= dist_vwap <= ((185.0 if fresh_wide_orb_call else 125.0) if (brk_ovr == "CALL_BREAKOUT_ADX_WAIVED" or fresh_wide_orb_call or (not late_call_chase and dist_ema9_atr <= 1.65)) else 70.0) * sc
            and ema9 is not None and ema9_dist_f >= 3.0 * sc
            and 10.0 * sc <= mom5 < 42.0 * sc
            and mom15 >= 22.0 * sc
            and (bn_aligned_bull or hw_mom_15m >= 0.14)
            and bull_flow_ok
            and orb_state == "ABOVE_ORB_HIGH"
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bull_ok
            and not_chasing_call
            and not top_trap_active
        ):
            playbook = "VWAP_ACCEPTANCE_TREND_DRIVE"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = min(95, max(91, int(78 + micro_score * 0.20)))
            if brk_ovr == "CALL_BREAKOUT_ADX_WAIVED":
                evidence.append(brk_ovr)
        elif (
            not in_initial_balance
            and (adx_f >= 21.0 or brk_ovr == "PUT_BREAKOUT_ADX_WAIVED" or (not in_lunch_chop and adx_f >= 19.5 and mom15 <= -35.0 * sc))
            and micro_bias == "BEARISH"
            and micro_alignment_pct >= 78.0
            and micro_score <= -54.0
            and ema_cross == "BEARISH" and mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH")
            and -((185.0 if fresh_wide_orb_put else 125.0) if (brk_ovr == "PUT_BREAKOUT_ADX_WAIVED" or fresh_wide_orb_put or (not late_put_chase and dist_ema9_atr >= -1.65)) else 70.0) * sc <= dist_vwap <= -10.0 * sc
            and ema9 is not None and ema9_dist_f <= -3.0 * sc
            and -42.0 * sc < mom5 <= -10.0 * sc
            and mom15 <= -22.0 * sc
            and (bn_aligned_bear or hw_mom_15m <= -0.14)
            and bear_flow_ok
            and orb_state == "BELOW_ORB_LOW"
            and trend_0dte_ok
            and vix_trend_ok
            and bn_vwap_bear_ok
            and not_chasing_put
            and not bottom_trap_active
        ):
            playbook = "VWAP_ACCEPTANCE_TREND_DRIVE"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = min(95, max(91, int(78 + abs(micro_score) * 0.20)))
            if brk_ovr == "PUT_BREAKOUT_ADX_WAIVED":
                evidence.append(brk_ovr)

    # Validated playbooks keep their tested rule unchanged; bonuses and VIX vetoes apply to the rest
    if not validated_playbook:
        # Bonus conviction when Auction Value Area, Live ATM IV Velocity, Cheap IV/RV, or Short-Gamma Accelerator confirms
        if rec_action == "ENTER_CALL":
            if va_state in ("ABOVE_VALUE_AREA", "VAL_REJECTION"):
                sig_conf = min(97, sig_conf + 1)
                evidence.append(f"VP:{va_state}")
            if delta_iv_5m is not None and float(delta_iv_5m) <= -2.0 and not is_reversal_play:
                evidence.append(f"IV_CRUSH_5M({delta_iv_5m:+.2f}%)")
        elif rec_action == "ENTER_PUT":
            if va_state in ("BELOW_VALUE_AREA", "VAH_REJECTION"):
                sig_conf = min(97, sig_conf + 1)
                evidence.append(f"VP:{va_state}")
            if delta_iv_5m is not None and float(delta_iv_5m) >= 1.2:
                sig_conf = min(97, sig_conf + 1)
                evidence.append(f"IV_EXPAND_5M({delta_iv_5m:+.2f}%)")

        if rec_action in ("ENTER_CALL", "ENTER_PUT"):
            if iv_to_rv is not None and float(iv_to_rv) <= 0.95:
                sig_conf = min(97, sig_conf + 1)
                evidence.append(f"CHEAP_VOL(IV/RV={float(iv_to_rv):.2f})")
            if gamma_reg == "SHORT_GAMMA_ACCELERATOR" and not is_reversal_play:
                sig_conf = min(97, sig_conf + 1)
                evidence.append("SHORT_GAMMA_ACCEL")

        # Bounded Empirical Bandit Calibration (strictly N>=8 in state._cluster_bandit_map; -4..+3 pts)
        if not is_bn and rec_action in ("ENTER_CALL", "ENTER_PUT") and sig_conf > 0:
            bmap = state_dict.get("_cluster_bandit_map")
            if isinstance(bmap, dict) and bmap:
                from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG

                b_adj, b_tag = QuantEpisodicMemoryRAG.adjust_from_bandit_map(state_dict, playbook, rec_action, bmap)
                if b_adj != 0 and b_tag:
                    sig_conf = max(85, min(97, sig_conf + b_adj))
                    evidence.append(b_tag)

        # Apply VIX, IV-Crush, Volatility-Drag & Gamma-Wall Runway safety filters
        min_wall_runway = max(18.0, atr_5m * 0.85)
        sr_levels = extract_structural_sr_levels(
            state_dict,
            index_key,
            day_high=float(st.get("day_high") or idx_doc.get("high") or 0.0),
            day_low=float(st.get("day_low") or idx_doc.get("low") or 0.0),
            spot=spot,
            short_term=st,
        )
        sr_barriers = summarize_structural_sr_barriers(spot=spot, atr_5m=atr_5m, idx_scale=sc, sr_levels=sr_levels)
        if rec_action == "ENTER_PUT" and vix_chg <= -5.5 and abs(mom5) < 22.0 * sc:
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, "VIX_PUT_VEGA_HEADWIND")
        elif rec_action == "ENTER_CALL" and vix_chg >= 10.0 and mom5 < 28.0 * sc:
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, "VIX_PANIC_SPIKE_BLOCK")
        elif (
            rec_action in ("ENTER_CALL", "ENTER_PUT")
            and vol_regime == "OVERPRICED_IV_CRUSH"
            and playbook != "SQUEEZE_WRITER_UNWIND"
            and not is_reversal_play
            and abs(mom5) < 28.0 * sc
        ):
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, "IV_CRUSH_OVERPRICED_BLOCK")
        elif (
            rec_action in ("ENTER_CALL", "ENTER_PUT")
            and vol_regime == "HIGH_VAR_WHIPSAW_DRAG"
            and playbook not in ("SQUEEZE_WRITER_UNWIND", "FAILED_AUCTION_REVERSAL")
        ):
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, "VOL_DRAG_WHIPSAW_BLOCK")
        elif (
            not is_bn
            and not is_reversal_play
            and rec_action == "ENTER_CALL"
            and ce_shift_5m > -1_250_000
            and spot > 0
            and any(float(w or 0.0) > spot and 0.0 < (float(w) - spot) < min_wall_runway for w in (qi.get("call_wall_strike"), qi.get("call_wall"), call_gamma_wall))
        ):
            c_wall_blk = min(float(w) for w in (qi.get("call_wall_strike"), qi.get("call_wall"), call_gamma_wall) if float(w or 0.0) > spot)
            rec_action = "OBSERVE"
            rec_dir = "NEUTRAL"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, f"GAMMA_WALL_CAP:{int(c_wall_blk)}")
        elif (
            not is_bn
            and not is_reversal_play
            and rec_action == "ENTER_PUT"
            and pe_shift_5m > -1_250_000
            and spot > 0
            and any(0.0 < float(w or 0.0) < spot and 0.0 < (spot - float(w)) < min_wall_runway for w in (qi.get("put_wall_strike"), qi.get("put_wall"), put_gamma_wall))
        ):
            p_wall_blk = max(float(w) for w in (qi.get("put_wall_strike"), qi.get("put_wall"), put_gamma_wall) if 0.0 < float(w or 0.0) < spot)
            rec_action = "OBSERVE"
            rec_dir = "NEUTRAL"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.insert(0, f"GAMMA_WALL_FLOOR:{int(p_wall_blk)}")

        if rec_action in ("ENTER_CALL", "ENTER_PUT"):
            sr_block = evaluate_structural_sr_runway(
                rec_action,
                spot=spot,
                atr_5m=atr_5m,
                idx_scale=sc,
                sr_levels=sr_levels,
                prev_5m_close=st.get("prev_5m_close"),
                allow_intraday_breakout=can_break_intraday_swing(rec_action, adx_f, mom15, gamma_reg, sc),
            )
            if sr_block:
                rec_action = "OBSERVE"
                rec_dir = "NEUTRAL"
                playbook = "NO_EDGE_WAIT"
                sig_conf = 0
                is_reversal_play = False
                evidence.insert(0, sr_block)

        if rec_action in ("ENTER_CALL", "ENTER_PUT") and not is_reversal_play:
            env_block = evaluate_iv_envelope_exhaustion(
                rec_action,
                spot=spot,
                envelope_pos=envelope_pos,
                session_upper=session_upper,
                session_lower=session_lower,
                adx_val=adx_val,
                mom_5m_signed=mom5,
                mom_15m_signed=mom15,
                dcvd=eff_cvd,
                has_cvd=has_cvd,
                oi_unwind=oi_unwind,
                iv_to_rv=iv_to_rv,
                playbook=playbook,
                idx_scale=sc,
                is_bn=is_bn,
            )
            if env_block:
                rec_action = "OBSERVE"
                rec_dir = "NEUTRAL"
                playbook = "NO_EDGE_WAIT"
                sig_conf = 0
                evidence.insert(0, env_block)

    else:
        sr_levels = extract_structural_sr_levels(
            state_dict,
            index_key,
            day_high=float(st.get("day_high") or idx_doc.get("high") or 0.0),
            day_low=float(st.get("day_low") or idx_doc.get("low") or 0.0),
            spot=spot,
            short_term=st,
        )
        sr_barriers = summarize_structural_sr_barriers(spot=spot, atr_5m=atr_5m, idx_scale=sc, sr_levels=sr_levels)

    suggested_idx_stop = None
    if not validated_playbook:
        if rec_action == "ENTER_CALL" and st.get("suggested_idx_stop_call"):
            suggested_idx_stop = float(st["suggested_idx_stop_call"])
        elif rec_action == "ENTER_PUT" and st.get("suggested_idx_stop_put"):
            suggested_idx_stop = float(st["suggested_idx_stop_put"])

    return {
        "index": index_key,
        "intraday_regime": intraday_regime,
        "market_phase": market_phase,
        "candle_pattern": candle_pattern,
        "candle_bias": candle_bias,
        "momentum_deceleration": mom_decel,
        "exhaustion_ratio": exhaustion_ratio,
        "neutral_box_active": neutral_box_active,
        "neutral_box_breakout": neutral_box_breakout,
        "or_width_pts": or_width_pts,
        "suggested_index_stop": suggested_idx_stop,
        "micro_bias": micro_bias,
        "micro_score": micro_score,
        "micro_alignment_pct": micro_alignment_pct,
        "effective_cvd": eff_cvd,
        "dist_from_ema9_atr": dist_ema9_atr,
        "reversal_detected": reversal_detected,
        "reversal_score": reversal_score,
        "is_reversal_play": is_reversal_play,
        "top_trap_active": top_trap_active,
        "bottom_trap_active": bottom_trap_active,
        "playbook": playbook,
        "recommended_action": rec_action,
        "recommended_direction": rec_dir,
        "signal_confidence": sig_conf,
        "validated_playbook": validated_playbook,
        "iv_to_rv_ratio": iv_to_rv,
        "vol_regime": vol_regime,
        "exit_plan": exit_plan,
        "orb_status": orb_doc.get("status") if orb_doc else None,
        "sr_barriers": sr_barriers,
        "evidence": ((evidence + rev_notes) if validated_playbook else (rev_notes + evidence))[:10],
    }
