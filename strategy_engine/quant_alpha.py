"""
JINI Institutional Deterministic Quant Alpha & Multi-Playbook Signal Engine.
Runs in < 2ms per tick on live 32-dimension state to evaluate:
  1. Real-Time Microstructure & Orderflow Score (5m/15m horizon, immune to yesterday-close anchoring)
  2. Institutional Reversal Detection (SMT BankNifty divergence, RSI divergence, CHoCH, EMA9 break, 15m OI shift)
  3. Pullback-to-Value Entry Geometry (avoids chasing vertical peaks far from EMA9)
  4. Four Explicit Institutional Playbooks:
       - PULLBACK_TREND_CONTINUATION
       - ORB_MOMENTUM_BREAKOUT
       - SQUEEZE_WRITER_UNWIND
       - REVERSAL_EXHAUSTION_FADE
       - VWAP_RECLAIM_BREAKDOWN
       - NO_EDGE_WAIT
  5. NARROW_ORB_TREND_DAY (NIFTY only, see orb_trend_day.py) — the only playbook flagged
     `validated_playbook`. It trades by itself only with ORB_AUTO_EXECUTE; otherwise every playbook
     trades only as an AI entry (AI_TRADING_ENABLED, 90%+ entry confidence).
"""

from __future__ import annotations

from typing import Any, Dict, List

from strategy_engine.orb_trend_day import PLAYBOOK as ORB_TREND_DAY_PLAYBOOK, build_exit_plan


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
    gap_type = str(st.get("gap_type") or "BALANCED_OPEN").upper()
    drop_30m = float(st.get("drop_from_30m_high_pts") or 0.0)
    bounce_30m = float(st.get("bounce_from_30m_low_pts") or 0.0)
    drop_day_hi = float(st.get("drop_from_day_high_pts") or 0.0)
    bounce_day_lo = float(st.get("bounce_from_day_low_pts") or 0.0)
    late_call_chase = bool(st.get("late_call_chase", False))
    late_put_chase = bool(st.get("late_put_chase", False))
    dist_ema9_atr = round(ema9_dist_f / max(1.0, atr_5m), 2) if ema9 is not None else 0.0

    # Orderflow (prefer 3m smoothed CVD when present to avoid coarse REST single-tick inversion)
    dcvd_1m = int(of.get("delta_banknifty_cvd_1m" if is_bn else "delta_nifty_cvd_1m") or 0)
    dcvd_3m = of.get("delta_banknifty_cvd_3m" if is_bn else "delta_nifty_cvd_3m")
    dcvd_5m = of.get("delta_banknifty_cvd_5m" if is_bn else "delta_nifty_cvd_5m")
    has_cvd = ("delta_banknifty_cvd_1m" if is_bn else "delta_nifty_cvd_1m") in of
    eff_cvd = dcvd_1m
    if dcvd_3m is not None:
        # Blend 1m immediacy (55%) + 3m per-minute rate (45%) for noise-resistant orderflow
        eff_cvd = int(round(0.55 * dcvd_1m + 0.45 * (float(dcvd_3m) / 3.0)))
    elif dcvd_5m is not None:
        eff_cvd = int(round(0.60 * dcvd_1m + 0.40 * (float(dcvd_5m) / 5.0)))

    # Option Chain Live Microstructure (5m & 15m rolling OI shifts)
    ce_shift_15m = int(qi.get("ce_oi_shift_15m") or opt.get("NIFTY_CE_OI_SHIFT_15M") or 0)
    pe_shift_15m = int(qi.get("pe_oi_shift_15m") or opt.get("NIFTY_PE_OI_SHIFT_15M") or 0)
    ce_shift_5m = int(qi.get("ce_oi_shift_5m") or opt.get("NIFTY_CE_OI_SHIFT_5M") or 0)
    pe_shift_5m = int(qi.get("pe_oi_shift_5m") or opt.get("NIFTY_PE_OI_SHIFT_5M") or 0)
    oi_unwind = str(qi.get("oi_unwind_signal") or "NONE").upper()
    oi_bias = str(qi.get("oi_flow_bias") or "BALANCED_FLOW").upper()
    gamma_reg = str(qi.get("gamma_regime") or "NEUTRAL_GAMMA").upper()
    pin_risk = str(qi.get("pin_risk") or "LOW").upper()
    seller_trap = str(qi.get("seller_trap_risk") or "LOW").upper()
    smt_div = str(qi.get("smt_divergence") or "NONE").upper()
    hw_mom_5m = float(qi.get("hw_momentum_5m_pct") or 0.0)
    hw_mom_15m = float(qi.get("hw_momentum_15m_pct") or 0.0)
    vix_ltp = float(vix_doc.get("ltp") or 15.0)
    vix_chg = float(vix_doc.get("pct_change") or 0.0)

    # Institutional L2 Absorption, Volume Profile (POC/VAH/VAL), ATM IV Velocity & Macro Shock Embargo
    abs_doc = of.get("BANKNIFTY_ABSORPTION" if is_bn else "NIFTY_ABSORPTION") or {}
    l2_abs_sig = str(abs_doc.get("signal") or qi.get("l2_absorption") or "NONE").upper()
    l2_abs_str = int(abs_doc.get("strength") or qi.get("l2_absorption_strength") or 0)
    vol_prof = idx_doc.get("volume_profile") or {}
    va_state = str(vol_prof.get("va_state") or qi.get("va_state") or "UNAVAILABLE").upper()
    delta_iv_5m = opt.get("NIFTY_DELTA_IV_5M") if not is_bn else None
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
    bear_rev_score = 0
    bear_rev_reasons: List[str] = []
    prior_bull_ext = (bounce_day_lo >= 80.0 * sc) or (dist_vwap >= 30.0 * sc) or (orb_state == "ABOVE_ORB_HIGH")
    if prior_bull_ext and drop_30m >= 22.0 * sc and drop_day_hi >= 22.0 * sc and not late_put_chase:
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

    bull_rev_score = 0
    bull_rev_reasons: List[str] = []
    prior_bear_ext = (drop_day_hi >= 80.0 * sc) or (dist_vwap <= -30.0 * sc) or (orb_state == "BELOW_ORB_LOW")
    if prior_bear_ext and bounce_30m >= 22.0 * sc and bounce_day_lo >= 22.0 * sc and not late_call_chase:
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

    bear_rev_valid = (
        bear_rev_score >= 72
        and (ema9 is None or ema9_dist_f <= -3.0 * sc)
        and mom5 <= -11.0 * sc
        and mom15 <= -16.0 * sc
        and (not has_cvd or eff_cvd <= -2000)
        and drop_day_hi <= 135.0 * sc
    )
    bull_rev_valid = (
        bull_rev_score >= 72
        and (ema9 is None or ema9_dist_f >= 3.0 * sc)
        and mom5 >= 11.0 * sc
        and mom15 >= 16.0 * sc
        and (not has_cvd or eff_cvd >= 2000)
        and bounce_day_lo <= 135.0 * sc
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
        reversal_score = max(bear_rev_score, bull_rev_score)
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
    in_afternoon_window = mins_since_open is not None and int(mins_since_open) >= 255
    in_pre_embargo_tail = mins_since_open is not None and int(mins_since_open) >= 340
    bn_m5_val = float(bn_st.get("momentum_5m_pts") or 0.0) if bn_st else 0.0
    bn_m15_val = float(bn_st.get("momentum_15m_pts") or 0.0) if bn_st else 0.0
    bn_aligned_bull = is_bn or (not bn_st) or (bn_m5_val >= 8.0 and bn_m15_val >= 15.0)
    bn_aligned_bear = is_bn or (not bn_st) or (bn_m5_val <= -8.0 and bn_m15_val <= -15.0)

    # Avoid chasing already-vertical exhaustion bars far away from EMA9
    not_chasing_call = (abs(mom5) < 48.0 * sc) and (dist_ema9_atr <= 1.70) and (not late_call_chase)
    not_chasing_put = (abs(mom5) < 48.0 * sc) and (dist_ema9_atr >= -1.70) and (not late_put_chase)

    # Avoid buying CALL directly into an active Bearish SMT/RSI/L2-Absorption double-top trap!
    top_trap_active = (
        (
            smt_div == "BEARISH_SMT_DIVERGENCE"
            or rsi_div == "BEARISH_DIV"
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
            or rsi_div == "BULLISH_DIV"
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

    playbook = "NO_EDGE_WAIT"
    rec_action = "OBSERVE"
    rec_dir = "NEUTRAL"
    sig_conf = 0
    is_reversal_play = False
    orb_doc = {} if is_bn else (idx_doc.get("orb_trend_day") or {})
    validated_playbook = False
    exit_plan = None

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
    elif reversal_detected == "BEARISH_TOP_REVERSAL" and not_chasing_put and not in_initial_balance:
        playbook = "REVERSAL_EXHAUSTION_FADE"
        rec_action = "ENTER_PUT"
        rec_dir = "BEARISH"
        sig_conf = min(96, max(90, int(74 + reversal_score * 0.22)))
        is_reversal_play = True
    elif reversal_detected == "BULLISH_BOTTOM_REVERSAL" and not_chasing_call and not in_initial_balance:
        playbook = "REVERSAL_EXHAUSTION_FADE"
        rec_action = "ENTER_CALL"
        rec_dir = "BULLISH"
        sig_conf = min(96, max(90, int(74 + reversal_score * 0.22)))
        is_reversal_play = True
    elif not true_pin_trap:
        # Playbook 1: Verified Writer-Unwind Squeeze
        if (
            oi_unwind == "CALL_WRITERS_UNWINDING"
            and orb_state == "ABOVE_ORB_HIGH"
            and 10.0 * sc <= mom5 < 52.0 * sc
            and mom15 >= 15.0 * sc
            and (not has_cvd or eff_cvd >= 3500)
            and not late_call_chase
            and seller_trap in ("LOW", "NONE", "")
        ):
            playbook = "SQUEEZE_WRITER_UNWIND"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = 95
        elif (
            oi_unwind == "PUT_WRITERS_UNWINDING"
            and orb_state == "BELOW_ORB_LOW"
            and -52.0 * sc < mom5 <= -10.0 * sc
            and mom15 <= -15.0 * sc
            and (not has_cvd or eff_cvd <= -3500)
            and not late_put_chase
            and seller_trap in ("LOW", "NONE", "")
        ):
            playbook = "SQUEEZE_WRITER_UNWIND"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = 95

        # Playbook 2: Pullback Trend Continuation (Highest R:R — enters near EMA9/VWAP, NOT at vertical peaks!)
        # Note: Once price decisively crosses VWAP with aligned EMA9/21 + swing structure, stale morning ORB extremes are superseded!
        elif (
            micro_bias == "BULLISH"
            and micro_alignment_pct >= (82.0 if in_initial_balance else 76.0)
            and micro_score >= (62.0 if in_initial_balance else 48.0)
            and ema_cross == "BULLISH"
            and dist_vwap >= 6.0 * sc
            and (
                orb_state == "ABOVE_ORB_HIGH"
                or (dist_vwap >= 12.0 * sc and mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH") and not in_initial_balance)
            )
            and (-0.25 <= dist_ema9_atr <= 1.45)
            and (12.0 if in_initial_balance else 7.0) * sc <= mom5 < 42.0 * sc
            and mom15 >= (26.0 if (in_initial_balance or in_afternoon_window) else 16.0) * sc
            and (not in_initial_balance or bn_aligned_bull)
            and (not in_afternoon_window or bn_aligned_bull or mom15 >= 28.0 * sc)
            and (adx_f >= 18.0 or mkt_struct == "HH_HL_UPTREND")
            and (not has_cvd or eff_cvd >= 1800)
            and rsi_f < 76.0
            and not_chasing_call
            and not top_trap_active
            and seller_trap != "HIGH_CALL_WRITER_CAP"
        ):
            playbook = "PULLBACK_TREND_CONTINUATION"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = min(96, max(91, int(78 + (micro_score * 0.20))))
        elif (
            micro_bias == "BEARISH"
            and micro_alignment_pct >= (82.0 if in_initial_balance else 76.0)
            and micro_score <= (-62.0 if in_initial_balance else -48.0)
            and ema_cross == "BEARISH"
            and dist_vwap <= -6.0 * sc
            and (
                orb_state == "BELOW_ORB_LOW"
                or (dist_vwap <= -12.0 * sc and mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH") and not in_initial_balance)
            )
            and (-1.45 <= dist_ema9_atr <= 0.25)
            and -42.0 * sc < mom5 <= -(12.0 if in_initial_balance else 7.0) * sc
            and mom15 <= -(26.0 if (in_initial_balance or in_afternoon_window) else 16.0) * sc
            and (not in_initial_balance or bn_aligned_bear)
            and (not in_afternoon_window or bn_aligned_bear or mom15 <= -28.0 * sc)
            and (adx_f >= 18.0 or mkt_struct == "LH_LL_DOWNTREND")
            and (not has_cvd or eff_cvd <= -1800)
            and rsi_f > 24.0
            and not_chasing_put
            and not bottom_trap_active
            and seller_trap != "HIGH_PUT_WRITER_FLOOR"
        ):
            playbook = "PULLBACK_TREND_CONTINUATION"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = min(96, max(91, int(78 + (abs(micro_score) * 0.20))))

        # Playbook 3: VWAP Reclaim / Breakdown (Structural acceptance across fair value — requires EMA or structure alignment!)
        elif (
            not in_initial_balance
            and micro_bias == "BULLISH"
            and micro_alignment_pct >= 78.0
            and micro_score >= 52.0
            and (ema_cross == "BULLISH" or mkt_struct in ("HH_HL_UPTREND", "BULLISH_CHOCH"))
            and 6.0 * sc <= dist_vwap <= 45.0 * sc
            and ema9 is not None and ema9_dist_f >= 2.5 * sc
            and 10.0 * sc <= mom5 < 44.0 * sc
            and mom15 >= (26.0 if in_afternoon_window else 22.0) * sc
            and (not in_afternoon_window or bn_aligned_bull)
            and (not has_cvd or eff_cvd >= 2200)
            and orb_state != "INSIDE_ORB"
            and not_chasing_call
            and not top_trap_active
        ):
            playbook = "VWAP_RECLAIM_BREAKDOWN"
            rec_action = "ENTER_CALL"
            rec_dir = "BULLISH"
            sig_conf = min(95, max(91, int(77 + micro_score * 0.20)))
        elif (
            not in_initial_balance
            and micro_bias == "BEARISH"
            and micro_alignment_pct >= 78.0
            and micro_score <= -52.0
            and (ema_cross == "BEARISH" or mkt_struct in ("LH_LL_DOWNTREND", "BEARISH_CHOCH"))
            and -45.0 * sc <= dist_vwap <= -6.0 * sc
            and ema9 is not None and ema9_dist_f <= -2.5 * sc
            and -44.0 * sc < mom5 <= -10.0 * sc
            and mom15 <= -(26.0 if in_afternoon_window else 22.0) * sc
            and (not in_afternoon_window or bn_aligned_bear)
            and (not has_cvd or eff_cvd <= -2200)
            and orb_state != "INSIDE_ORB"
            and not_chasing_put
            and not bottom_trap_active
        ):
            playbook = "VWAP_RECLAIM_BREAKDOWN"
            rec_action = "ENTER_PUT"
            rec_dir = "BEARISH"
            sig_conf = min(95, max(91, int(77 + abs(micro_score) * 0.20)))

    # Validated playbooks keep their tested rule unchanged; bonuses and VIX vetoes apply to the rest
    if not validated_playbook:
        # Bonus conviction when Auction Value Area or Live ATM IV Velocity confirms direction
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

        # Apply VIX safety warnings
        if rec_action == "ENTER_PUT" and vix_chg <= -5.5 and abs(mom5) < 22.0 * sc:
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.append("VIX_PUT_VEGA_HEADWIND")
        elif rec_action == "ENTER_CALL" and vix_chg >= 10.0 and mom5 < 28.0 * sc:
            rec_action = "OBSERVE"
            playbook = "NO_EDGE_WAIT"
            sig_conf = 0
            evidence.append("VIX_PANIC_SPIKE_BLOCK")

    return {
        "index": index_key,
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
        "exit_plan": exit_plan,
        "orb_status": orb_doc.get("status") if orb_doc else None,
        "evidence": ((evidence + rev_notes) if validated_playbook else (rev_notes + evidence))[:8],
    }
