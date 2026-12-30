import asyncio
import datetime
import json
import logging
import math
import sqlite3
import time
from typing import Any, Dict, Optional

import pytz

from core.config import settings
from core.database import DB_PATH, init_db, log_trade
from core.redis_client import redis_db
from execution_engine.paper_trader import PaperTrader
from strategy_engine.orb_trend_day import (
    EXIT_PROFILE as ORB_EXIT_PROFILE,
    TIME_EXIT_HHMM as ORB_TIME_EXIT_HHMM,
    VALIDATED_PLAYBOOKS,
    disaster_stop_price,
    exit_reason as orb_exit_reason,
)
from strategy_engine.quant_alpha import (
    can_break_intraday_swing,
    evaluate_iv_envelope_exhaustion,
    evaluate_structural_sr_runway,
    extract_structural_sr_levels,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")
# Contracts this engine opened in LIVE today; every other Groww position is the user's own and is never adopted
LIVE_OWNED_KEY = "LIVE_ENGINE_OWNED"


class RiskManager:
    """
    Unified Institutional Risk Guard placed strictly between the AI Brain and Execution Routers.
    Enforces identical protection in BOTH PAPER and LIVE modes:
    - Patience Protocol (max 5 trades/day, LLM-driven situational cooldown, consecutive-loss circuit breaker)
    - Minimum Conviction floor & Capital Affordability / VIX-scaled sizing
    - One active position at a time + 15:15 EOD MIS square-off
    - Dynamic ATR/Delta-scaled Hard SL, Partial Target Scale-Out (lots >= 2), Trailing SL & Theta Protection
    - Automatic episode learning into QuantEpisodicMemoryRAG on full position exit
    """

    def __init__(self, mode: str = "PAPER"):
        self.mode = mode.upper()
        self.max_daily_loss = settings.MAX_DAILY_LOSS
        self.max_consecutive_losses = settings.MAX_CONSECUTIVE_LOSSES

        # Execution Engines (PAPER simulation or Groww Trade API v1 SOLE LIVE broker)
        self.paper_trader = PaperTrader()
        self.groww_router = None
        if self.mode == "LIVE":
            self._init_live_routers()

        # State tracking & async re-entrancy guard between Slow Loop (Brain) & Fast Loop (1s SL Monitor)
        self._exec_lock = asyncio.Lock()
        self.daily_pnl = 0.0
        self.consecutive_losses = 0
        self.is_halted = False

        # Anti-Overtrading & LLM-Driven Situational Cooldown State
        self.max_daily_trades = 5
        self.daily_trades_count = 0
        self.current_trade_date = None
        self.last_trade_closed_time = 0.0
        self.default_post_trade_cooldown_seconds = 300.0  # Safety buffer after exit until LLM sets situational cooldown
        self.post_trade_cooldown_seconds = 300.0
        self.min_anti_churn_seconds = 60.0  # Minimal anti-double-fill guard right after exit
        self.cooldown_source = "DEFAULT_BUFFER"
        self.last_exit_meta: Dict[str, Any] = {}
        self.enforce_market_hours = True
        self.max_data_stale_seconds = 120.0
        self.max_entry_spread_pts = 8.0
        self.max_entry_drift_pct = 0.15  # Block entry if option jumped >15% while LLM reasoned
        self._live_eod_squared_off_date: Optional[str] = None
        self._cooldown_was_active: bool = False
        self._entry_rag_contexts: Dict[str, Dict[str, Any]] = {}
        self._last_broker_sync_ts: float = 0.0
        self._last_sl_modify_ts: Dict[str, float] = {}
        self._recent_local_exits: Dict[str, float] = {}
        self._ignored_live_positions: set[str] = set()
        self._stale_quote_warn_ts: Dict[str, float] = {}
        self._cached_live_capital: float = float(getattr(settings, "MAX_CAPITAL", 50000))
        self._live_margin_synced: bool = False
        self._stopped: bool = False
        self._manual_kill_switch_halt: bool = False
        self._last_groww_login_date: Optional[str] = None
        self._last_groww_login_attempt_ts: float = 0.0
        self._live_auth_ready: bool = False

    def _init_live_routers(self):
        from execution_engine.groww_router import GrowwRouter

        if self.groww_router is None:
            self.groww_router = GrowwRouter()

    async def _ensure_live_broker_ready(self, force: bool = False) -> bool:
        """
        Ensures Groww LIVE router is authenticated for today's 06:00 AM IST key cycle.
        Rate-limits retries to once every 60s when unauthenticated so headless 24/7
        deployments recover automatically without manual dashboard clicks.
        """
        if self.mode != "LIVE":
            self._live_auth_ready = True
            return True

        self._init_live_routers()
        if not self.groww_router:
            self._live_auth_ready = False
            return False

        has_custom_day = hasattr(self.groww_router, "_current_session_day")
        cur_day = (
            self.groww_router._current_session_day()
            if has_custom_day
            else datetime.datetime.now(IST).date().isoformat()
        )
        tok = getattr(self.groww_router, "session_token", None)
        tok_date = str(getattr(self.groww_router, "_token_date", "") or "")

        if not force and tok and (not has_custom_day or tok_date == cur_day):
            self._live_auth_ready = True
            return True

        now_ts = time.time()
        from strategy_engine.state_builder import get_active_market_window_status, get_market_session_context

        is_active_win, _ = get_active_market_window_status()
        is_mkt_open = bool(get_market_session_context().get("is_market_open"))
        retry_gap = 60.0 if (is_active_win or is_mkt_open) else 900.0
        if not force and (now_ts - self._last_groww_login_attempt_ts) < retry_gap:
            return self._live_auth_ready

        self._last_groww_login_attempt_ts = now_ts
        if hasattr(settings, "reload_groww_env"):
            settings.reload_groww_env()

        has_creds = bool(
            (getattr(settings, "GROWW_API_KEY", "") or "").strip()
            or (
                (getattr(settings, "GROWW_TOTP_TOKEN", "") or "").strip()
                and (getattr(settings, "GROWW_TOTP_SECRET", "") or "").strip()
            )
            or (getattr(settings, "GROWW_ACCESS_TOKEN", "") or "").strip()
            or getattr(self.groww_router, "api_key", "")
            or (getattr(self.groww_router, "totp_token", "") and getattr(self.groww_router, "totp_secret", ""))
            or getattr(self.groww_router, "access_token", "")
            or tok
        )
        if not has_creds:
            self._live_auth_ready = False
            logger.warning(
                "LIVE Groww credentials pending in .env — engine remains alive headless (new LIVE entries blocked; retrying every 60s)."
            )
            return False

        try:
            ok = bool(await self.groww_router.login()) if hasattr(self.groww_router, "login") else bool(tok)
        except Exception as e:
            logger.warning(f"Groww LIVE login retry exception: {e}")
            ok = False

        self._live_auth_ready = ok
        if ok:
            self._last_groww_login_date = cur_day
        return ok

    def _rollover_trade_date_if_needed(self) -> bool:
        """
        Resets per-day counters on a new IST session date and auto-clears prior-day
        daily-loss / consecutive-loss halts when no manual emergency Kill Switch is active.
        """
        today = datetime.datetime.now(IST).date()
        if self.current_trade_date == today:
            return False
        prev_date = self.current_trade_date
        self.current_trade_date = today
        self.daily_trades_count = 0
        self.daily_pnl = 0.0
        self.consecutive_losses = 0
        self._live_eod_squared_off_date = None
        if prev_date is not None and self.is_halted and not self._manual_kill_switch_halt:
            self.is_halted = False
            logger.info(
                f"Headless Next-Day Rollover ({prev_date} -> {today}): Cleared prior-day risk halt & reset daily counters."
            )
        else:
            logger.info(f"Daily Trade Counter reset for session: {today}")
        return True

    @staticmethod
    def is_spread_too_wide(
        bid: float,
        ask: float,
        max_pts: float = 8.0,
        max_pct: float = 4.5,
    ) -> bool:
        """Blocks illiquid wide-spread fills by both absolute ₹ gap and % of option mid-price."""
        b = float(bid or 0.0)
        a = float(ask or 0.0)
        if b <= 0.0 or a <= b:
            return False
        spread = a - b
        if spread > max_pts:
            return True
        mid = (a + b) * 0.5
        return mid >= 20.0 and ((spread / mid) * 100.0) > max_pct

    @staticmethod
    def structural_disaster_sl_pts(avg_price: float) -> float:
        """Worst-case option disaster SL ceiling (22% for standard options, 16% above ₹400) for structural trades."""
        avg_p = max(1.0, float(avg_price or 0.0))
        pct = 0.16 if avg_p >= 400.0 else 0.22
        return round(avg_p * pct, 2)

    @staticmethod
    def should_exit_theta_stagnation(
        avg_price: float,
        ltp: float,
        highest_price: float,
        lowest_price: float,
        hold_time_sec: float,
        structural_index_stop: float = 0.0,
        idle_since_peak_sec: float = 0.0,
        breakeven_locked: bool = False,
    ) -> Optional[str]:
        """
        Percentage-normalized sideways theta stagnation detector.
        Scales flat-range/net-move bands for high-premium BankNifty options alongside Nifty,
        cuts prolonged >20m non-structural underwater theta bleed, and exits structural trades
        only after >=40m held + >=20m stalled without a favorable high while still underwater.
        """
        if hold_time_sec <= 900.0 or avg_price <= 0:
            return None
        avg_p = max(1.0, float(avg_price))
        range_pts = abs(float(highest_price) - float(lowest_price))
        net_move = abs(float(ltp) - avg_p)
        max_range_pts = max(6.0, round(avg_p * 0.025, 2))
        max_net_pts = max(4.0, round(avg_p * 0.015, 2))
        if range_pts <= max_range_pts and net_move <= max_net_pts:
            return f"Theta Protection Auto-Exit (>15m stagnant option, range={range_pts:.1f}pt <= {max_range_pts:.1f}pt)"
        loss_pts = avg_p - float(ltp)
        if float(structural_index_stop or 0.0) <= 0.0 and hold_time_sec > 1200.0:
            max_favorable = float(highest_price) - avg_p
            if max_favorable < max(6.0, avg_p * 0.03) and loss_pts >= max(8.0, avg_p * 0.045):
                return f"Theta Decay Bleed Exit (>20m underwater -{loss_pts:.1f}pt without >=3% follow-through)"
        if (
            float(structural_index_stop or 0.0) > 0.0
            and not breakeven_locked
            and hold_time_sec >= 2400.0
            and idle_since_peak_sec >= 1200.0
            and loss_pts >= max(4.0, avg_p * 0.025)
        ):
            return (
                f"Structural Theta Bleed Exit (>{int(hold_time_sec // 60)}m held, "
                f"{int(idle_since_peak_sec // 60)}m stalled -{loss_pts:.1f}pt)"
            )
        return None

    @staticmethod
    def resolve_ai_entry_stop_loss(
        entry_px: float,
        dyn_floor_sl: float,
        ai_sl_val: float,
        ai_strike_matched: bool,
        struct_idx_stop: float = 0.0,
    ) -> Optional[float]:
        """
        Accepts a tighter AI-proposed entry stop-loss only when no structural index stop exists,
        the traded strike matches the AI strike, and the stop stays outside a volatility noise floor.
        Prevents stale/delayed fills from accepting hair-trigger stops (< ~6% or < ₹8 below fill).
        """
        if struct_idx_stop > 0 or not ai_strike_matched or entry_px <= 0 or dyn_floor_sl <= 0 or ai_sl_val <= 0:
            return None
        struct_dist = max(1.0, entry_px - dyn_floor_sl)
        min_safe_dist = max(8.0, round(entry_px * 0.06, 2), round(struct_dist * 0.45, 2))
        max_allowed_sl = round(entry_px - min_safe_dist, 2)
        if dyn_floor_sl < ai_sl_val <= max_allowed_sl:
            return round(ai_sl_val, 2)
        return None

    @staticmethod
    def validate_pretrade_rr_and_runway(
        raw_action: str,
        est_px: float,
        est_sl_pts: float,
        ai_sl_val: float,
        ai_tp_val: float,
        ai_strike_matched: bool,
        has_struct_stop: bool,
        has_validated_sig: bool,
        min_rr: float,
        spot_now: float,
        atr_entry: float,
        idx_scale: float,
        qi: Optional[Dict[str, Any]],
        squeeze_unwind_ok: bool,
        sr_levels: Optional[Dict[str, Any]] = None,
        is_reversal_play: bool = False,
        prev_5m_close: Optional[float] = None,
        allow_intraday_breakout: bool = False,
    ) -> Optional[str]:
        """
        Validates planned Reward:Risk ratio on explicit-target discretionary entries, blocks entries
        trapped against unbroken PDH/PDL/Prior-3D/ORB/5D-VWAP/tested-Day Support-Resistance barriers,
        and blocks entries trapped immediately below/above an intact Call/Put OI wall unless active 5m writers are unwinding.
        """
        if not has_validated_sig and not has_struct_stop and est_px > 0 and ai_tp_val > est_px:
            dyn_floor_sl = max(1.0, round(est_px - est_sl_pts, 2))
            vetted_ai_sl = RiskManager.resolve_ai_entry_stop_loss(
                est_px,
                dyn_floor_sl,
                ai_sl_val,
                ai_strike_matched=ai_strike_matched,
                struct_idx_stop=0.0,
            )
            planned_sl = vetted_ai_sl if vetted_ai_sl is not None else dyn_floor_sl
            risk_pts = max(1.0, est_px - planned_sl)
            reward_pts = ai_tp_val - est_px
            rr = reward_pts / risk_pts
            if rr < min_rr:
                return f"POOR_RISK_REWARD_RATIO:{rr:.2f}<{min_rr:.2f}"

        if not has_validated_sig and spot_now > 0 and sr_levels:
            sr_block = evaluate_structural_sr_runway(
                raw_action,
                spot=spot_now,
                atr_5m=atr_entry,
                idx_scale=idx_scale,
                sr_levels=sr_levels,
                prev_5m_close=prev_5m_close,
                allow_intraday_breakout=allow_intraday_breakout,
            )
            if sr_block:
                return sr_block

        if not has_validated_sig and not is_reversal_play and spot_now > 0 and idx_scale <= 1.05:
            qi_d = qi if isinstance(qi, dict) else {}
            ce_shift_5m = int(qi_d.get("ce_oi_shift_5m") or 0)
            pe_shift_5m = int(qi_d.get("pe_oi_shift_5m") or 0)
            min_runway = max(18.0 * idx_scale, round(atr_entry * 0.85, 1))
            if raw_action == "ENTER_CALL" and ce_shift_5m > -1_250_000:
                walls_c = [
                    float(w) for w in (qi_d.get("call_wall_strike"), qi_d.get("call_wall"), qi_d.get("call_gamma_wall"))
                    if float(w or 0.0) > spot_now
                ]
                if walls_c:
                    c_wall = min(walls_c)
                    if 0.0 < (c_wall - spot_now) < min_runway:
                        return f"OI_WALL_RUNWAY_CAPPED:CE_{int(c_wall)}({c_wall - spot_now:.1f}pt<{min_runway:.1f}pt)"
            elif raw_action == "ENTER_PUT" and pe_shift_5m > -1_250_000:
                walls_p = [
                    float(w) for w in (qi_d.get("put_wall_strike"), qi_d.get("put_wall"), qi_d.get("put_gamma_wall"))
                    if 0.0 < float(w or 0.0) < spot_now
                ]
                if walls_p:
                    p_wall = max(walls_p)
                    if 0.0 < (spot_now - p_wall) < min_runway:
                        return f"OI_WALL_RUNWAY_CAPPED:PE_{int(p_wall)}({spot_now - p_wall:.1f}pt<{min_runway:.1f}pt)"
        return None

    @staticmethod
    def compute_gamma_theta_breakeven_pts(
        gamma: float,
        theta: float,
        hold_mins: float = 30.0,
    ) -> Optional[float]:
        """
        From Ito's Lemma: 0.5 * Gamma * (dS)^2 = |Theta| * dt.
        Returns spot move (points) needed over `hold_mins` to pay calendar-day theta decay.
        """
        g = float(gamma or 0.0)
        th = abs(float(theta or 0.0))
        if g <= 1e-7 or th <= 0.01:
            return None
        dt_days = max(1.0, float(hold_mins or 30.0)) / 1440.0
        return round(math.sqrt((2.0 * th * dt_days) / g), 2)

    @staticmethod
    def evaluate_option_selling_vol_edge(qi: Optional[Dict[str, Any]]) -> Optional[str]:
        """Guards defined-risk option selling against underpriced convexity / Short-Gamma acceleration."""
        qi_d = qi if isinstance(qi, dict) else {}
        gamma_reg = str(qi_d.get("gamma_regime") or "").upper()
        vol_reg = str(qi_d.get("vol_regime") or "").upper()
        iv_rv = qi_d.get("iv_to_rv_ratio")
        if vol_reg == "UNDERPRICED_CONVEXITY" or (iv_rv is not None and float(iv_rv) < 1.0):
            return f"SELL_CHEAP_VOL_BLOCKED:IV_RV_{iv_rv}"
        if gamma_reg == "SHORT_GAMMA_ACCELERATOR" and (iv_rv is None or float(iv_rv) < 1.15):
            return "SELL_SHORT_GAMMA_ACCEL_BLOCKED"
        return None

    @staticmethod
    def compute_dynamic_sl_distance(
        avg_price: float,
        delta: float = 0.5,
        atr_5m_pts: float = 20.0,
        tight_mode: bool = False,
    ) -> float:
        """
        Computes volatility- & premium-aware Hard Stop Loss distance (points below avg_price).
        Prevents ₹400 BankNifty options from getting whipsawed while protecting ₹40 0-DTE options.
        """
        avg_p = max(1.0, float(avg_price or 0.0))
        d_abs = max(0.25, min(0.95, abs(float(delta or 0.5))))
        atr_v = max(8.0, float(atr_5m_pts or 20.0))
        raw = d_abs * atr_v * (0.92 if tight_mode else 0.98)
        lo = max(8.0, avg_p * (0.095 if tight_mode else 0.10))
        max_pct = 0.135 if tight_mode else 0.145
        hi = max(lo, min(avg_p * max_pct, 22.0 if tight_mode else (25.0 if avg_p < 220.0 else 30.0)))
        return round(max(lo, min(hi, raw)), 2)

    @staticmethod
    def compute_structural_hard_sl_dist(
        avg_price: float,
        delta: float = 0.5,
        atr_5m_pts: float = 20.0,
        tight_mode: bool = False,
        structural_index_stop: float = 0.0,
        entry_spot: float = 0.0,
        exit_profile: Optional[str] = None,
    ) -> tuple[float, float]:
        """
        Computes (hard_sl_dist, base_r_dist) consistently across Brain, Pre-Trade Risk, and 1s Monitor.
        When a structural index stop is present, projects actual index stop room into option points via live
        delta while bounding inside [1.24x base ATR SL, 19% (<120: 22% disaster) ceiling].
        """
        avg_p = max(1.0, float(avg_price or 0.0))
        sl_dist_base = RiskManager.compute_dynamic_sl_distance(avg_p, delta, atr_5m_pts, tight_mode=tight_mode)
        if float(structural_index_stop or 0.0) <= 0.0:
            return sl_dist_base, sl_dist_base
        disaster_pts = RiskManager.structural_disaster_sl_pts(avg_p)
        if exit_profile:
            return max(sl_dist_base, disaster_pts), sl_dist_base
        max_idx_cap = 65.0 if avg_p >= 400.0 else 28.0
        max_pct_cap = 0.16 if avg_p >= 400.0 else (0.185 if avg_p >= 120.0 else 0.22)
        max_cap = min(disaster_pts, max_idx_cap, round(avg_p * max_pct_cap, 2))
        max_cap = max(sl_dist_base, max_cap)
        struct_floor = round(sl_dist_base * 1.24, 2)
        d_abs = max(0.45, min(0.95, abs(float(delta or 0.5))))
        if float(entry_spot or 0.0) > 0.0:
            idx_gap = abs(float(entry_spot) - float(structural_index_stop))
            proj_pts = round(idx_gap * d_abs * 1.05, 2)
            sl_dist = max(sl_dist_base, min(max_cap, max(struct_floor, proj_pts)))
        else:
            fallback_pct = 0.19 if avg_p < 155.0 else 0.165
            sl_dist = max(sl_dist_base, min(max_cap, max(struct_floor, round(avg_p * fallback_pct, 2))))
        base_r = max(sl_dist_base, min(sl_dist, round(sl_dist_base * 1.20, 2)))
        return round(sl_dist, 2), round(base_r, 2)

    @staticmethod
    def compute_dynamic_tsl_params(
        avg_price: float,
        delta: float = 0.5,
        atr_5m_pts: float = 20.0,
        tight_mode: bool = False,
    ) -> tuple[float, float]:
        """Computes volatility-scaled (tsl_activation_pts, tsl_trail_pts) targeting positive R:R."""
        avg_p = max(1.0, float(avg_price or 0.0))
        d_abs = max(0.25, min(0.95, abs(float(delta or 0.5))))
        atr_v = max(8.0, float(atr_5m_pts or 20.0))
        trig_lo = max(10.0 if tight_mode else 14.0, avg_p * (0.085 if tight_mode else 0.105))
        trig_hi = max(trig_lo, avg_p * (0.14 if tight_mode else 0.18))
        trig_raw = d_abs * atr_v * (0.75 if tight_mode else 0.90)
        trigger_pts = round(max(trig_lo, min(trig_hi, trig_raw)), 2)
        trail_pts = round(max(6.0 if tight_mode else 8.0, min(trigger_pts * 0.78, avg_p * (0.075 if tight_mode else 0.095))), 2)
        return trigger_pts, trail_pts

    @staticmethod
    def is_verified_squeeze_breakout(
        is_call: bool,
        is_put: bool,
        orb_state: str,
        mom_5m_signed: float,
        mom_15m_signed: float,
        dcvd: int,
        has_cvd: bool,
        qi: Optional[Dict[str, Any]],
        entry_conf: float = 90.0,
        net_align: float = 80.0,
        total_eval: int = 0,
        idx_scale_v: float = 1.0,
        runway: float = 0.0,
        factor_veto: bool = False,
        dist_ema9_atr: Optional[float] = None,
    ) -> bool:
        """
        True when an ORB breakout (or wide-OR VWAP-separated breakout with >=25pt 15m
        impulse) is backed by verified multi-strike 15m option-writer capitulation
        (CALL_WRITERS_UNWINDING / PUT_WRITERS_UNWINDING), clean >=5000 CVD impulse,
        non-climax 5m tape, >=90 confidence, and LOW seller-trap risk.
        """
        if not (is_call or is_put) or entry_conf < 90.0:
            return False
        if factor_veto and total_eval >= 16 and net_align < 76.0:
            return False

        qi_d = qi if isinstance(qi, dict) else {}
        if str(qi_d.get("seller_trap_risk") or "LOW").upper() not in ("", "LOW", "NONE"):
            return False

        oi_unwind = str(qi_d.get("oi_unwind_signal") or "").upper()
        if is_call:
            if dist_ema9_atr is not None and float(dist_ema9_atr) > 1.35 and mom_5m_signed < (18.0 * idx_scale_v):
                return False
            orb_ok = (
                orb_state == "ABOVE_ORB_HIGH"
                or (
                    orb_state == "INSIDE_ORB"
                    and runway <= (-18.0 * idx_scale_v)
                    and mom_15m_signed >= (25.0 * idx_scale_v)
                )
            )
            return (
                orb_ok
                and oi_unwind == "CALL_WRITERS_UNWINDING"
                and (12.0 * idx_scale_v) <= mom_5m_signed < (55.0 * idx_scale_v)
                and mom_15m_signed >= (15.0 * idx_scale_v)
                and (not has_cvd or dcvd >= 5000)
            )
        if dist_ema9_atr is not None and float(dist_ema9_atr) < -1.35 and mom_5m_signed > (-18.0 * idx_scale_v):
            return False
        orb_ok = (
            orb_state == "BELOW_ORB_LOW"
            or (
                orb_state == "INSIDE_ORB"
                and runway >= (18.0 * idx_scale_v)
                and mom_15m_signed <= (-25.0 * idx_scale_v)
            )
        )
        return (
            orb_ok
            and oi_unwind == "PUT_WRITERS_UNWINDING"
            and (-55.0 * idx_scale_v) < mom_5m_signed <= (-12.0 * idx_scale_v)
            and mom_15m_signed <= (-15.0 * idx_scale_v)
            and (not has_cvd or dcvd <= -5000)
        )

    @staticmethod
    def is_verified_directional_flow(
        is_call: bool,
        is_put: bool,
        is_bn: bool,
        has_cvd: bool,
        dcvd: int,
        of: Optional[Dict[str, Any]],
        qi: Optional[Dict[str, Any]],
        bn_st: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        Synchronizes RiskManager CVD orderflow confirmation with QuantAlpha's
        multi-pillar bull_flow_ok / bear_flow_ok logic: accepts >=1200 blended CVD,
        or non-negative CVD (>=0) backed by CVD z-score >=0.20, heavyweight 15m
        momentum >=0.10%, and either BankNifty momentum or option OI confirmation
        (mirrored for PUT).
        """
        if not has_cvd:
            return True
        if is_call and dcvd >= 1200:
            return True
        if is_put and dcvd <= -1200:
            return True

        of_d = of if isinstance(of, dict) else {}
        qi_d = qi if isinstance(qi, dict) else {}
        cvd_z_key = "banknifty_cvd_zscore" if is_bn else "nifty_cvd_zscore"
        raw_cvd_z = of_d.get(cvd_z_key)
        cvd_z = float(raw_cvd_z) if (cvd_z_key in of_d and raw_cvd_z is not None) else None
        hw_mom_15m = float(qi_d.get("hw_momentum_15m_pct") or 0.0)

        oi_dir = 0
        if not is_bn:
            oi_unwind = str(qi_d.get("oi_unwind_signal") or "NONE").upper()
            ce_shift_15m = int(qi_d.get("ce_oi_shift_15m") or 0)
            pe_shift_15m = int(qi_d.get("pe_oi_shift_15m") or 0)
            ce_shift_5m = int(qi_d.get("ce_oi_shift_5m") or 0)
            pe_shift_5m = int(qi_d.get("pe_oi_shift_5m") or 0)
            if oi_unwind == "CALL_WRITERS_UNWINDING" or (
                pe_shift_15m >= 1_200_000 and pe_shift_15m >= max(ce_shift_15m * 1.6, ce_shift_15m + 800_000)
            ):
                oi_dir = 1
            elif oi_unwind == "PUT_WRITERS_UNWINDING" or (
                ce_shift_15m >= 1_200_000 and ce_shift_15m >= max(pe_shift_15m * 1.6, pe_shift_15m + 800_000)
            ):
                oi_dir = -1
            elif ce_shift_5m <= -350_000 and pe_shift_5m >= 0:
                oi_dir = 1
            elif pe_shift_5m <= -350_000 and ce_shift_5m >= 0:
                oi_dir = -1

        bn_d = bn_st if isinstance(bn_st, dict) else {}
        bn_m5 = float(bn_d.get("momentum_5m_pts") or 0.0) if bn_d else 0.0
        bn_m15 = float(bn_d.get("momentum_15m_pts") or 0.0) if bn_d else 0.0
        bn_aligned_bull = is_bn or (not bn_d) or (bn_m5 >= 8.0 and bn_m15 >= 15.0)
        bn_aligned_bear = is_bn or (not bn_d) or (bn_m5 <= -8.0 and bn_m15 <= -15.0)

        if is_call:
            return (
                dcvd >= 0
                and (cvd_z is None or cvd_z >= 0.20)
                and hw_mom_15m >= 0.10
                and (bn_aligned_bull or oi_dir > 0)
            )
        if is_put:
            return (
                dcvd <= 0
                and (cvd_z is None or cvd_z <= -0.20)
                and hw_mom_15m <= -0.10
                and (bn_aligned_bear or oi_dir < 0)
            )
        return False

    @staticmethod
    def is_verified_mean_reversion_fade(
        is_call: bool,
        is_put: bool,
        orb_state: str,
        st: Optional[Dict[str, Any]],
        qi: Optional[Dict[str, Any]],
        mom_5m_signed: float,
        mom_15m_signed: float,
        dcvd: int,
        has_cvd: bool,
        idx_scale_v: float = 1.0,
        qsig: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """
        True when an extended intraday move fails a top (ABOVE_ORB_HIGH / extended bounce off low,
        below 5m EMA9, negative 5m/15m velocity & CVD, plus structural CHoCH/SMT/RSI-div/15m-OI catalyst)
        or capitulates off a bottom (BELOW_ORB_LOW / extended drop off high, reclaiming EMA9, positive
        velocity & CVD + catalyst). Unlocks institutional reversal entries without waiting for stale
        morning day-change scorecards, slow EMA21 crosses, or morning ORB breaks!
        """
        st_d = st if isinstance(st, dict) else {}
        qi_d = qi if isinstance(qi, dict) else {}
        qs_d = qsig if isinstance(qsig, dict) else {}

        rev_det = str(qs_d.get("reversal_detected") or "NONE").upper()
        rev_score = int(qs_d.get("reversal_score") or 0)
        if is_put and rev_det == "BEARISH_TOP_REVERSAL" and rev_score >= 68:
            return True
        if is_call and rev_det == "BULLISH_BOTTOM_REVERSAL" and rev_score >= 68:
            return True

        runway = st_d.get("runway_to_vwap_pts")
        runway_f = float(runway) if runway is not None else 0.0
        ema9_dist = st_d.get("ema9_dist_pts")
        oi_unwind = str(qi_d.get("oi_unwind_signal") or "").upper()
        ce_shift = int(qi_d.get("ce_oi_shift_15m") or 0)
        pe_shift = int(qi_d.get("pe_oi_shift_15m") or 0)
        smt_div = str(qi_d.get("smt_divergence") or "NONE").upper()
        rsi_div = str(st_d.get("rsi_divergence") or "NONE").upper()
        mkt_struct = str(st_d.get("market_structure") or "").upper()
        env_pos = str(qi_d.get("envelope_position") or "").upper()
        syn_b5m = qi_d.get("synthetic_basis_5m")
        dce_iv5 = qi_d.get("delta_ce_iv_5m")
        dpe_iv5 = qi_d.get("delta_pe_iv_5m")
        dskew5 = qi_d.get("delta_iv_skew_5m")

        if is_put and orb_state == "ABOVE_ORB_HIGH":
            drop_30m = float(st_d.get("drop_from_30m_high_pts") or 0.0)
            drop_day = float(st_d.get("drop_from_day_high_pts") or drop_30m)
            below_ema9 = ema9_dist is None or float(ema9_dist) <= (-2.5 * idx_scale_v)
            wing_iv_bear = (dce_iv5 is not None and float(dce_iv5) <= -0.4) and (dskew5 is not None and float(dskew5) >= 0.4)
            catalyst = (
                smt_div == "BEARISH_SMT_DIVERGENCE"
                or rsi_div == "BEARISH_DIV"
                or mkt_struct in ("BEARISH_CHOCH", "LH_LL_DOWNTREND")
                or ce_shift >= 1_500_000
                or oi_unwind == "PUT_WRITERS_UNWINDING"
                or runway_f <= (-35.0 * idx_scale_v)
                or abs(mom_5m_signed) >= (20.0 * idx_scale_v)
                or env_pos == "AT_EXPECTED_UPPER"
                or (syn_b5m is not None and float(syn_b5m) <= -4.5)
                or wing_iv_bear
            )
            return (
                drop_30m >= (22.0 * idx_scale_v)
                and drop_day <= (280.0 * idx_scale_v)
                and below_ema9
                and mom_5m_signed <= (-10.0 * idx_scale_v)
                and mom_15m_signed <= (-15.0 * idx_scale_v)
                and (not has_cvd or dcvd <= -1800)
                and catalyst
            )

        if is_call and orb_state == "BELOW_ORB_LOW":
            bounce_30m = float(st_d.get("bounce_from_30m_low_pts") or 0.0)
            bounce_day = float(st_d.get("bounce_from_day_low_pts") or bounce_30m)
            above_ema9 = ema9_dist is None or float(ema9_dist) >= (2.5 * idx_scale_v)
            wing_iv_bull = (dpe_iv5 is not None and float(dpe_iv5) <= -0.4) and (dskew5 is not None and float(dskew5) <= -0.4)
            catalyst = (
                smt_div == "BULLISH_SMT_DIVERGENCE"
                or rsi_div == "BULLISH_DIV"
                or mkt_struct in ("BULLISH_CHOCH", "HH_HL_UPTREND")
                or pe_shift >= 1_500_000
                or oi_unwind == "CALL_WRITERS_UNWINDING"
                or runway_f >= (35.0 * idx_scale_v)
                or mom_5m_signed >= (20.0 * idx_scale_v)
                or env_pos == "AT_EXPECTED_LOWER"
                or (syn_b5m is not None and float(syn_b5m) >= 4.5)
                or wing_iv_bull
            )
            return (
                bounce_30m >= (22.0 * idx_scale_v)
                and bounce_day <= (280.0 * idx_scale_v)
                and above_ema9
                and mom_5m_signed >= (10.0 * idx_scale_v)
                and mom_15m_signed >= (15.0 * idx_scale_v)
                and (not has_cvd or dcvd >= 1800)
                and catalyst
            )
        return False

    @staticmethod
    def evaluate_extended_trend_and_flow_guards(
        is_call: bool,
        is_put: bool,
        st: Optional[Dict[str, Any]],
        qi: Optional[Dict[str, Any]],
        mom_5m_signed: float,
        mom_15m_signed: float,
        dcvd: int,
        has_cvd: bool,
        squeeze_unwind_ok: bool,
        mean_rev_fade_ok: bool,
        idx_scale_v: float = 1.0,
        pullback_curl_chase_ok: bool = False,
    ) -> Optional[str]:
        """Shared EMA21 structure, active EMA9 rollover, SMT/RSI top-trap, EMA9 stretch, 15m writer distribution, and RSI exhaustion shields."""
        st_d = st if isinstance(st, dict) else {}
        qi_d = qi if isinstance(qi, dict) else {}
        ema_cross = str(st_d.get("ema_cross_5m") or "").upper()
        ema9_dist = st_d.get("ema9_dist_pts")
        ema21_dist = st_d.get("ema21_dist_pts")
        runway = float(st_d.get("runway_to_vwap_pts") or 0.0)
        ce_shift_15m = int(qi_d.get("ce_oi_shift_15m") or 0)
        pe_shift_15m = int(qi_d.get("pe_oi_shift_15m") or 0)
        smt_div = str(qi_d.get("smt_divergence") or "NONE").upper()
        rsi_div = str(st_d.get("rsi_divergence") or "NONE").upper()
        drop_day_hi = float(st_d.get("drop_from_day_high_pts") or 0.0)
        bounce_day_lo = float(st_d.get("bounce_from_day_low_pts") or 0.0)
        dist_ema9_atr = st_d.get("dist_from_ema9_atr")
        exh_ratio = float(st_d.get("exhaustion_ratio") if st_d.get("exhaustion_ratio") is not None else 1.0)
        candle_pat = str(st_d.get("candle_pattern") or "NONE").upper()
        candle_bias_s = str(st_d.get("candle_bias") or "NEUTRAL").upper()
        mom_decel_s = str(st_d.get("momentum_deceleration") or "NONE").upper()
        prem_exh_s = str(qi_d.get("premium_exhaustion_signal") or "NONE").upper()
        bear_rev_trap_sig = (
            (candle_bias_s == "BEARISH" and candle_pat in ("SHOOTING_STAR", "GRAVESTONE_DOJI", "BEARISH_ENGULFING", "EVENING_STAR", "DARK_CLOUD_COVER", "TWEEZER_TOP", "THREE_BLACK_CROWS"))
            or mom_decel_s == "BEAR_DECEL_TOP"
            or prem_exh_s == "CALL_EXHAUSTION_TOP"
        )
        bull_rev_trap_sig = (
            (candle_bias_s == "BULLISH" and candle_pat in ("HAMMER", "DRAGONFLY_DOJI", "BULLISH_ENGULFING", "MORNING_STAR", "PIERCING_LINE", "TWEEZER_BOTTOM", "THREE_WHITE_SOLDIERS"))
            or mom_decel_s == "BULL_DECEL_BOTTOM"
            or prem_exh_s == "PUT_EXHAUSTION_BOTTOM"
        )
        rsi_bear_trap = (
            not pullback_curl_chase_ok
            and rsi_div == "BEARISH_DIV"
            and (mom_5m_signed < (18.0 * idx_scale_v) or mom_15m_signed < (25.0 * idx_scale_v) or exh_ratio < 0.65 or bear_rev_trap_sig)
        )
        rsi_bull_trap = (
            not pullback_curl_chase_ok
            and rsi_div == "BULLISH_DIV"
            and (mom_5m_signed > (-18.0 * idx_scale_v) or mom_15m_signed > (-25.0 * idx_scale_v) or exh_ratio < 0.65 or bull_rev_trap_sig)
        )

        # 0. Smart-Money Top/Bottom Divergence Trap Guard (blocks buying CALLs into a double-top while BankNifty diverges!)
        if not squeeze_unwind_ok:
            if is_call and (smt_div == "BEARISH_SMT_DIVERGENCE" or rsi_bear_trap) and drop_day_hi <= (25.0 * idx_scale_v) and bounce_day_lo >= (100.0 * idx_scale_v):
                return "SMART_MONEY_TOP_TRAP:BEARISH_DIVERGENCE"
            if is_put and (smt_div == "BULLISH_SMT_DIVERGENCE" or rsi_bull_trap) and bounce_day_lo <= (25.0 * idx_scale_v) and drop_day_hi >= (100.0 * idx_scale_v):
                return "SMART_MONEY_BOTTOM_TRAP:BULLISH_DIVERGENCE"

        # 0.5 Overextended EMA9 Chase Guard (stops chasing already-extended rallies >= 2.15 ATR above EMA9 without writer unwind)
        if dist_ema9_atr is not None and not squeeze_unwind_ok and not mean_rev_fade_ok:
            e9_atr = float(dist_ema9_atr)
            if is_call and e9_atr >= 2.15 and runway < (-20.0 * idx_scale_v) and bounce_day_lo >= (90.0 * idx_scale_v):
                return "OVEREXTENDED_EMA9_CHASE:WAIT_PULLBACK"
            if is_put and e9_atr <= -2.15 and runway > (20.0 * idx_scale_v) and drop_day_hi >= (90.0 * idx_scale_v):
                return "OVEREXTENDED_EMA9_CHASE:WAIT_PULLBACK"

        # 1. Counter-5m-EMA Structure Guard (waived for verified reversals, writer-unwind squeezes, or when spot has already crossed EMA21 cleanly)
        if not mean_rev_fade_ok and not squeeze_unwind_ok:
            spot_above_ema21 = (
                ema21_dist is not None
                and float(ema21_dist) >= (2.0 * idx_scale_v)
                and (ema9_dist is None or float(ema9_dist) >= (3.0 * idx_scale_v))
            )
            spot_below_ema21 = (
                ema21_dist is not None
                and float(ema21_dist) <= (-2.0 * idx_scale_v)
                and (ema9_dist is None or float(ema9_dist) <= (-3.0 * idx_scale_v))
            )
            vrev_call_ok = (
                ema9_dist is not None
                and float(ema9_dist) >= (8.0 * idx_scale_v)
                and mom_5m_signed >= (18.0 * idx_scale_v)
                and mom_15m_signed >= (18.0 * idx_scale_v)
                and (dcvd >= 3000 or not has_cvd)
            )
            vrev_put_ok = (
                ema9_dist is not None
                and float(ema9_dist) <= (-8.0 * idx_scale_v)
                and mom_5m_signed <= (-18.0 * idx_scale_v)
                and mom_15m_signed <= (-18.0 * idx_scale_v)
                and (dcvd <= -3000 or not has_cvd)
            )
            if is_call and ema_cross == "BEARISH" and not spot_above_ema21 and not vrev_call_ok:
                if not (mom_5m_signed >= (18.0 * idx_scale_v) and mom_15m_signed >= (26.0 * idx_scale_v) and (dcvd >= 3000 or not has_cvd)):
                    return "COUNTER_EMA_STRUCTURE:CALL_BELOW_EMA21"
            if is_put and ema_cross == "BULLISH" and not spot_below_ema21 and not vrev_put_ok:
                if not (mom_5m_signed <= (-18.0 * idx_scale_v) and mom_15m_signed <= (-26.0 * idx_scale_v) and (dcvd <= -3000 or not has_cvd)):
                    return "COUNTER_EMA_STRUCTURE:PUT_ABOVE_EMA21"

        # 2. Active 5m EMA9 Rollover Guard: catch double-top rollovers before slow EMA21 crosses
        if ema9_dist is not None and not squeeze_unwind_ok and not mean_rev_fade_ok:
            e9_d = float(ema9_dist)
            if is_call and e9_d <= (-5.0 * idx_scale_v) and runway < (35.0 * idx_scale_v) and mom_5m_signed < (18.0 * idx_scale_v):
                return "COUNTER_EMA9_ROLLOVER:CALL_BELOW_EMA9"
            if is_put and e9_d >= (5.0 * idx_scale_v) and runway > (-35.0 * idx_scale_v) and mom_5m_signed > (-18.0 * idx_scale_v):
                return "COUNTER_EMA9_ROLLOVER:PUT_ABOVE_EMA9"

        # 3. Live 15m Writer Distribution Trap: block buying against heavy simultaneous opposing writing + unwinding
        if is_call and ce_shift_15m >= 2_500_000 and pe_shift_15m <= -500_000:
            if not (mom_5m_signed >= (28.0 * idx_scale_v) and (not has_cvd or dcvd >= 5000)):
                return "SELLER_DISTRIBUTION_TRAP:CALL_WRITERS_CAPPING"
        if is_put and pe_shift_15m >= 2_500_000 and ce_shift_15m <= -500_000:
            if not (mom_5m_signed <= (-28.0 * idx_scale_v) and (not has_cvd or dcvd <= -5000)):
                return "SELLER_DISTRIBUTION_TRAP:PUT_WRITERS_SUPPORTING"

        # 4. Parabolic RSI / VWAP Exhaustion Guard (waived for verified 15m writer-unwinding squeezes;
        # synchronized to 78.0 / 22.0 on verified TREND_PULLBACK_TO_VALUE EMA9 curls)
        rsi_val = st_d.get("rsi14_5m")
        vwap_z = st_d.get("vwap_zscore")
        if not squeeze_unwind_ok and rsi_val is not None:
            rsi_f = float(rsi_val)
            vwap_z_f = float(vwap_z) if vwap_z is not None else None
            max_call_rsi = 78.0 if pullback_curl_chase_ok else 76.0
            min_put_rsi = 22.0 if pullback_curl_chase_ok else 24.0
            if is_call and rsi_f >= max_call_rsi and (vwap_z_f is None or vwap_z_f >= 1.8) and float(st_d.get("drop_from_30m_high_pts") or 0.0) <= (12.0 * idx_scale_v):
                return "SNIPER_OVEREXTENDED_EXHAUSTION:RSI_HIGH"
            if is_put and rsi_f <= min_put_rsi and (vwap_z_f is None or vwap_z_f <= -1.8) and float(st_d.get("bounce_from_30m_low_pts") or 0.0) <= (12.0 * idx_scale_v):
                return "SNIPER_OVEREXTENDED_EXHAUSTION:RSI_LOW"

        return None

    @staticmethod
    def evaluate_high_precision_entry_shields(
        is_call: bool,
        is_put: bool,
        orb_state: str,
        mom_5m_signed: float,
        mom_15m_signed: float,
        dcvd: int,
        has_cvd: bool,
        adx_val: Any,
        vix_chg_pct: float,
        vix_ltp: float,
        runway_to_vwap: Any,
        idx_scale_v: float = 1.0,
        squeeze_ok: bool = False,
        counter_orb_reversion_ok: bool = False,
    ) -> Optional[str]:
        """Shared structural, VIX-crush, and panic-spike shields used by both live RiskManager and stress tests."""
        def _has_impulse(t5: float, t15: float, tcvd: int) -> bool:
            if is_call:
                return mom_5m_signed >= (t5 * idx_scale_v) and mom_15m_signed >= (t15 * idx_scale_v) and (dcvd >= tcvd or not has_cvd)
            if is_put:
                return mom_5m_signed <= (-t5 * idx_scale_v) and mom_15m_signed <= (-t15 * idx_scale_v) and (dcvd <= -tcvd or not has_cvd)
            return False

        # Block fading ORB extremes prematurely (PUT above ORB High or CALL below ORB Low) unless explosive velocity,
        # verified top/bottom failure, or decisive VWAP break (spot >=12 pts past VWAP in trade direction) confirms
        vwap_broken_dir = (
            runway_to_vwap is not None
            and (
                (is_put and float(runway_to_vwap) >= (12.0 * idx_scale_v) and mom_5m_signed <= (-10.0 * idx_scale_v) and mom_15m_signed <= (-18.0 * idx_scale_v))
                or (is_call and float(runway_to_vwap) <= (-12.0 * idx_scale_v) and mom_5m_signed >= (10.0 * idx_scale_v) and mom_15m_signed >= (18.0 * idx_scale_v))
            )
        )
        if ((is_put and orb_state == "ABOVE_ORB_HIGH") or (is_call and orb_state == "BELOW_ORB_LOW")) and abs(mom_5m_signed) < (30.0 * idx_scale_v) and not counter_orb_reversion_ok and not vwap_broken_dir:
            return "COUNTER_ORB_STRUCTURE:WAIT_BREAK_OR_VWAP"

        # Tiered VIX-Crush / IV-Deflation Vega Guard
        if vix_chg_pct <= -8.0 and not _has_impulse(28.0, 42.0, 5000):
            return "VIX_CRUSH_VEGA_HEADWIND:SEVERE_IV_DEFLATION"
        if vix_chg_pct <= -4.5:
            # On equity rallies, VIX naturally drops -4.5%..-7.0%; allow strong confirmed CALL breakouts (>=14pt 5m & >=25pt 15m + >=3000 CVD)
            # and verified writer-unwind squeezes (>=22pt 5m & >=15pt 15m + >=5000 CVD), while keeping strict IV-crush guard on weak entries & PUTs.
            bull_rally_vol_ok = is_call and vix_chg_pct > -7.2 and _has_impulse(14.0, 25.0, 3000)
            if not (_has_impulse(20.0, 30.0, 3200) or bull_rally_vol_ok or (squeeze_ok and _has_impulse(22.0, 15.0, 5000))):
                return "VIX_CRUSH_VEGA_HEADWIND:LOW_VELOCITY"

        # Event VIX-Spike / Two-Way Whipsaw Guard (block pre-ADX shock spikes & weak CALLs into panic VIX surges)
        if vix_chg_pct >= 10.0:
            if adx_val is None:
                return "EVENT_VIX_SPIKE_WHIPSAW:PRE_ADX_SHOCK"
            if is_call and not _has_impulse(28.0, 40.0, 4500):
                return "EVENT_VIX_SPIKE_WHIPSAW:CALL_INTO_FEAR_SPIKE"

        if vix_ltp >= 20.0 and runway_to_vwap is not None and abs(float(runway_to_vwap)) <= (12.0 * idx_scale_v):
            if not _has_impulse(18.0, 25.0, 3000):
                return "HIGH_VIX_VWAP_CHOP:WAIT_SEPARATION"

        return None

    async def initialize(self) -> bool:
        """Arms the risk manager, hydrates open Paper/Live positions & today's SQLite counts, and authenticates routers."""
        init_db()
        self._stopped = False
        self._manual_kill_switch_halt = False

        today = datetime.datetime.now(IST).date()
        self.current_trade_date = today
        self._restore_daily_counters_from_sqlite(today.isoformat())

        if self.mode == "PAPER":
            await self.paper_trader.hydrate_from_redis()
            for sym, p in list(self.paper_trader.open_positions.items()):
                if int(p.get("net_qty", 0) or 0) == 0:
                    self.paper_trader.open_positions.pop(sym, None)
            await redis_db.set_json("PAPER_POSITIONS", self.paper_trader.open_positions)

        if self.mode == "LIVE":
            if await self._ensure_live_broker_ready(force=True):
                await self._sync_live_positions_from_broker(force=True)
            else:
                logger.error(
                    "Groww LIVE authentication unavailable on boot — keeping StrategyBrain & 60s auth-retry active headless (LIVE entries safely paused)."
                )

        await self.sync_execution_state()
        return True

    def _restore_daily_counters_from_sqlite(self, today_iso: str):
        """Restores today's executed BUY count, realized PnL, consecutive losses, and cooldown across restarts."""
        try:
            conn = sqlite3.connect(DB_PATH, timeout=5.0)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT action, pnl, timestamp FROM trade_logs WHERE timestamp LIKE ? AND mode = ? ORDER BY id ASC",
                (f"{today_iso}%", self.mode),
            )
            rows = cursor.fetchall()
            conn.close()

            buy_count = 0
            realized_pnl = 0.0
            consec_losses = 0
            last_sell_ts = 0.0
            for act, pnl_val, ts_str in rows:
                if act == "BUY":
                    buy_count += 1
                elif act == "SELL":
                    pnl_f = float(pnl_val or 0.0)
                    realized_pnl += pnl_f
                    if pnl_f < 0:
                        consec_losses += 1
                    elif pnl_f > 0:
                        consec_losses = 0
                    try:
                        dt_parsed = datetime.datetime.fromisoformat(ts_str)
                        if dt_parsed.tzinfo is None:
                            dt_parsed = IST.localize(dt_parsed)
                        last_sell_ts = dt_parsed.timestamp()
                    except Exception:
                        pass

            self.daily_trades_count = buy_count
            self.daily_pnl = round(realized_pnl, 2)
            self.consecutive_losses = consec_losses
            if last_sell_ts > 0:
                self.last_trade_closed_time = last_sell_ts
            if self.daily_pnl <= -self.max_daily_loss:
                self.is_halted = True
                logger.critical(f"MAX DAILY LOSS ALREADY EXCEEDED ({self.daily_pnl}). Halted.")
            elif self.consecutive_losses >= 5 or (
                self.max_consecutive_losses > 0
                and self.consecutive_losses >= self.max_consecutive_losses
                and self.daily_pnl <= -(self.max_daily_loss * 0.65)
            ):
                self.is_halted = True
                logger.critical(
                    f"MAX CONSECUTIVE LOSSES + DRAWDOWN REACHED ({self.consecutive_losses}/{self.max_consecutive_losses}, PnL=₹{self.daily_pnl:.2f}). Halted."
                )
            elif self.max_consecutive_losses > 0 and self.consecutive_losses >= self.max_consecutive_losses:
                self.post_trade_cooldown_seconds = max(
                    self.post_trade_cooldown_seconds,
                    float(getattr(settings, "CHOP_COOLDOWN_SECONDS", 1800) or 1800),
                )
                self.cooldown_source = "CHOP_LOSS_COOLDOWN"
                logger.warning(
                    f"CHOP COOLDOWN RESTORED ({self.consecutive_losses} losses on mild drawdown ₹{self.daily_pnl:.2f}): {int(self.post_trade_cooldown_seconds)}s buffer active."
                )
        except Exception as e:
            logger.debug(f"Could not restore daily counters from SQLite: {e}")

    async def on_mode_changed(self, target_mode: str) -> None:
        """
        Resets & re-hydrates all mode-scoped daily counters, positions, and execution state
        so toggling PAPER <-> LIVE never leaks Paper trade counts, PnL, losses, or halts into Live (or vice versa).
        """
        new_mode = str(target_mode or "PAPER").upper()
        self.mode = new_mode
        today = datetime.datetime.now(IST).date()
        self.current_trade_date = today
        self.daily_trades_count = 0
        self.daily_pnl = 0.0
        self.consecutive_losses = 0
        self.last_trade_closed_time = 0.0
        self.last_exit_meta = {}
        self.post_trade_cooldown_seconds = self.default_post_trade_cooldown_seconds
        self.cooldown_source = "DEFAULT_BUFFER"
        self._manual_kill_switch_halt = False
        self.is_halted = False
        self._cooldown_was_active = False
        self._last_broker_sync_ts = 0.0
        self._restore_daily_counters_from_sqlite(today.isoformat())

        if new_mode == "LIVE":
            self._live_margin_synced = False
            if await self._ensure_live_broker_ready(force=True):
                await self._sync_live_positions_from_broker(force=True)
        else:
            await self.paper_trader.hydrate_from_redis()
            for sym, p in list(self.paper_trader.open_positions.items()):
                if int((p or {}).get("net_qty", 0) or 0) == 0:
                    self.paper_trader.open_positions.pop(sym, None)
            await redis_db.set_json("PAPER_POSITIONS", self.paper_trader.open_positions)

        await self.sync_execution_state()

    def _positions_redis_key(self) -> str:
        return "LIVE_POSITIONS" if self.mode == "LIVE" else "PAPER_POSITIONS"

    async def _owned_live_symbols(self) -> Dict[str, str]:
        """
        Today's engine-opened LIVE contracts: internal symbol -> Groww trading symbol ('' until the fill pins it).
        Claims last the whole trading day so a position that briefly vanishes from Groww's positions
        response is re-adopted instead of being left without engine stops.
        """
        doc = await redis_db.get_json(LIVE_OWNED_KEY) or {}
        if doc.get("date") != datetime.datetime.now(IST).date().isoformat():
            return {}
        return {str(k): str(v or "").upper() for k, v in (doc.get("symbols") or {}).items()}

    async def _save_owned_live_symbols(self, owned: Dict[str, str]) -> None:
        await redis_db.set_json(LIVE_OWNED_KEY, {"date": datetime.datetime.now(IST).date().isoformat(), "symbols": owned})

    async def _claim_live_symbol(self, symbol: str, broker_symbol: str = "") -> None:
        owned = await self._owned_live_symbols()
        owned[symbol] = str(broker_symbol or owned.get(symbol) or "").upper()
        await self._save_owned_live_symbols(owned)

    @staticmethod
    def _is_owned_live(owned: Dict[str, str], symbol: str, broker_symbol: str = "") -> bool:
        if symbol not in owned:
            return False
        pinned = owned.get(symbol) or ""
        return not pinned or not broker_symbol or pinned == str(broker_symbol).upper()

    async def _close_owned_live_positions(self) -> None:
        """Cancels this engine's resting Groww orders and squares off its positions; the user's own trades stay untouched."""
        live_now = await redis_db.get_json("LIVE_POSITIONS") or {}
        owned = await self._owned_live_symbols()
        now_t = time.time()
        for sym_k in set(live_now) | set(owned):
            self._recent_local_exits[sym_k] = now_t
        if self.groww_router:
            for ord_row in await self.groww_router.get_open_orders("FNO") or []:
                if ord_row.get("groww_order_id") and self._is_owned_live(
                    owned, str(ord_row.get("internal_symbol") or ""), str(ord_row.get("trading_symbol") or "")
                ):
                    await self.groww_router.cancel_order(ord_row["groww_order_id"], segment="FNO")
            broker_pos = await self.groww_router.get_positions(segment="FNO")
            if broker_pos is None:
                logger.error("Groww positions unavailable: engine LIVE positions were not squared off.")
            for sym_k, bpos in sorted((broker_pos or {}).items(), key=lambda kv: 0 if int((kv[1] or {}).get("net_qty") or 0) < 0 else 1):
                broker_sym = str(bpos.get("broker_symbol") or "")
                if int(bpos.get("net_qty") or 0) != 0 and self._is_owned_live(owned, sym_k, broker_sym):
                    await self.groww_router.close_position(broker_sym or sym_k)
        await redis_db.set_json("LIVE_POSITIONS", {})

    async def _reconcile_external_live_exit(
        self,
        symbol: str,
        prev_pos: Dict[str, Any],
    ):
        """Records PnL, cooldown, SQLite ledger & RAG lesson when a LIVE position closes externally (broker SL/RMS/app)."""
        prev_qty = abs(int(prev_pos.get("net_qty") or 0))
        avg_px = float(prev_pos.get("avg_price") or 0.0)
        if prev_qty <= 0:
            return

        exit_px = float(prev_pos.get("current_ltp") or avg_px)
        exit_reason = "Broker SL / External LIVE Square-Off Reconciled"
        if self.groww_router:
            if hasattr(self.groww_router, "cancel_symbol_exit_orders"):
                known_ids = [s.get("order_id") for s in (prev_pos.get("broker_sl_slices") or []) if isinstance(s, dict)]
                await self.groww_router.cancel_symbol_exit_orders(symbol, known_order_ids=known_ids)
            if hasattr(self.groww_router, "get_orders"):
                orders = await self.groww_router.get_orders(segment="FNO")
                if orders:
                    broker_sym = str(prev_pos.get("broker_symbol") or "").upper()
                    for ord_row in orders:
                        same_sym = (
                            ord_row.get("internal_symbol") == symbol
                            or (broker_sym and ord_row.get("trading_symbol", "").upper() == broker_sym)
                        )
                        if (
                            same_sym
                            and ord_row.get("transaction_type") == "SELL"
                            and ord_row.get("order_status") in getattr(self.groww_router, "TERMINAL_FILLED_STATUSES", {"EXECUTED"})
                        ):
                            fill_p = float(ord_row.get("average_fill_price") or 0.0)
                            if fill_p > 0:
                                exit_px = fill_p
                            if ord_row.get("remark"):
                                exit_reason = f"Groww Broker Close: {ord_row['remark']}"
                            break

        ext_pnl = round((exit_px - avg_px) * prev_qty, 2) if (avg_px > 0 and exit_px > 0) else 0.0
        self.daily_pnl = round(self.daily_pnl + ext_pnl, 2)
        self.last_trade_closed_time = time.time()
        self._recent_local_exits[symbol] = self.last_trade_closed_time
        if ext_pnl < 0:
            self.consecutive_losses += 1
        elif ext_pnl > 0:
            self.consecutive_losses = 0

        entry_ctx = self._entry_rag_contexts.pop(symbol, None) or prev_pos.get("entry_rag")
        await self._update_pnl_state()
        avail = await self._get_available_capital()
        log_trade(symbol, "SELL", prev_qty, round(exit_px, 2), 100, exit_reason, ext_pnl, "LIVE", avail)
        await self._record_closed_episode(
            "SELL",
            ext_pnl,
            exit_reason,
            symbol=symbol,
            entry_ctx=entry_ctx,
            pos_meta={**prev_pos, "exit_price": exit_px},
        )
        logger.warning(f"EXTERNAL LIVE EXIT RECONCILED: {symbol} qty={prev_qty} @ ₹{exit_px:.2f} | PnL=₹{ext_pnl:+.2f}")

    async def _sync_live_positions_from_broker(self, force: bool = False) -> Dict[str, Any]:
        """Synchronizes open FNO positions & Groww margin; detects & reconciles external/broker-SL closes."""
        if self.mode != "LIVE" or not self.groww_router or not hasattr(self.groww_router, "get_positions"):
            return await redis_db.get_json("LIVE_POSITIONS") or {}
        if not await self._ensure_live_broker_ready():
            return await redis_db.get_json("LIVE_POSITIONS") or {}

        now_ts = time.time()
        existing_raw = await redis_db.get_json("LIVE_POSITIONS") or {}
        if not force:
            from strategy_engine.state_builder import get_market_session_context

            has_open = any(abs(int((v or {}).get("net_qty") or 0)) > 0 for v in existing_raw.values())
            sync_interval = 2.0 if (has_open or get_market_session_context().get("is_market_open")) else 60.0
            if (now_ts - self._last_broker_sync_ts) < sync_interval:
                return existing_raw

        self._last_broker_sync_ts = now_ts
        broker_pos = await self.groww_router.get_positions(segment="FNO")
        # Preserve cached LIVE_POSITIONS if Groww API had a transient HTTP/network glitch
        if broker_pos is None:
            return existing_raw

        margins = await self.groww_router.get_margins() if hasattr(self.groww_router, "get_margins") else {}
        if margins and margins.get("option_buy_balance_available") is not None:
            self._cached_live_capital = max(0.0, float(margins.get("option_buy_balance_available") or 0.0))
            self._live_margin_synced = True

        owned = await self._owned_live_symbols()
        # Reconcile any previously open engine LIVE position that closed externally on Groww
        for prev_sym, prev_data in list(existing_raw.items()):
            if abs(int((prev_data or {}).get("net_qty") or 0)) > 0 and prev_sym not in broker_pos:
                recently_closed_locally = (now_ts - self._recent_local_exits.get(prev_sym, 0.0)) < 15.0
                is_engine_pos = self._is_owned_live(owned, prev_sym, str((prev_data or {}).get("broker_symbol") or ""))
                if not recently_closed_locally and is_engine_pos:
                    await self._reconcile_external_live_exit(prev_sym, prev_data)

        merged: Dict[str, Any] = {}
        newly_pinned = False
        for sym, bpos in broker_pos.items():
            prev = existing_raw.get(sym) or {}
            avg_px = float(bpos.get("avg_price") or prev.get("avg_price") or 0.0)
            net_qty = int(bpos.get("net_qty") or 0)
            if net_qty == 0:
                continue
            broker_sym = str(bpos.get("broker_symbol") or "").upper()
            if not self._is_owned_live(owned, sym, broker_sym):
                if (broker_sym or sym) not in self._ignored_live_positions:
                    self._ignored_live_positions.add(broker_sym or sym)
                    logger.info(f"Ignoring Groww position {broker_sym or sym}: not opened by this engine.")
                continue
            if broker_sym and not owned.get(sym):
                owned[sym] = broker_sym
                newly_pinned = True
            cur_ltp = float(prev.get("current_ltp") or avg_px)
            merged[sym] = {
                **prev,
                "symbol": sym,
                "broker_symbol": bpos.get("broker_symbol") or prev.get("broker_symbol"),
                "net_qty": net_qty,
                "avg_price": round(avg_px, 2),
                "current_ltp": round(cur_ltp, 2),
                "realized_pnl": float(bpos.get("realised_pnl") or prev.get("realized_pnl") or 0.0),
                "unrealized_pnl": round((cur_ltp - avg_px) * net_qty, 2) if avg_px > 0 else 0.0,
                "highest_price": float(prev.get("highest_price") or avg_px),
                "lowest_price": float(prev.get("lowest_price") or avg_px),
                "entry_time": float(prev.get("entry_time") or now_ts),
                "product": bpos.get("product") or "MIS",
            }
            if sym in self._entry_rag_contexts and "entry_rag" not in merged[sym]:
                merged[sym]["entry_rag"] = self._entry_rag_contexts[sym]

        if newly_pinned:
            await self._save_owned_live_symbols(owned)
        await redis_db.set_json("LIVE_POSITIONS", merged)
        return merged

    async def _sync_broker_sl_order(
        self,
        symbol: str,
        pos: Dict[str, Any],
        qty: int,
        target_sl: Optional[float] = None,
        force_replace: bool = False,
    ) -> bool:
        """Creates or modifies a resting Groww exchange Stop-Loss order protecting an open LIVE long option."""
        if self.mode != "LIVE" or not self.groww_router or qty <= 0:
            return False
        if not hasattr(self.groww_router, "place_sl_order"):
            return False

        trig = float(target_sl or pos.get("custom_stop_loss") or pos.get("stop_loss") or 0.0)
        if trig <= 0:
            return False
        trig = self.groww_router._round_to_tick(trig, 0.05)

        cur_ltp = float(pos.get("current_ltp") or pos.get("avg_price") or 0.0)
        if cur_ltp > 0 and trig >= cur_ltp - 0.5:
            # Too close to market — local 1s loop will exit immediately instead of risking SL rejection
            return False

        existing_slices = [s for s in (pos.get("broker_sl_slices") or []) if isinstance(s, dict) and s.get("order_id")]
        total_sl_qty = sum(int(s.get("qty") or 0) for s in existing_slices)

        if existing_slices and total_sl_qty == qty and not force_replace and hasattr(self.groww_router, "modify_order"):
            now_ts = time.time()
            if (now_ts - self._last_sl_modify_ts.get(symbol, 0.0)) < 3.0:
                return False
            self._last_sl_modify_ts[symbol] = now_ts
            ok_all = True
            for sl_s in existing_slices:
                mod_ok = await self.groww_router.modify_order(
                    str(sl_s["order_id"]),
                    segment=str(sl_s.get("segment") or "FNO"),
                    quantity=int(sl_s.get("qty") or qty),
                    trigger_price=trig,
                    order_type="SL",
                )
                ok_all = ok_all and mod_ok
            if ok_all:
                pos["broker_sl_trigger"] = trig
                return True

        # Modify failed: verify broker position & SL order status BEFORE replacing (avoid naked short if SL already triggered!)
        if existing_slices:
            if hasattr(self.groww_router, "get_positions"):
                live_pos_map = await self.groww_router.get_positions("FNO")
                if live_pos_map is not None:
                    live_net = int((live_pos_map.get(symbol) or {}).get("net_qty") or 0)
                    if live_net <= 0:
                        logger.info(f"Groww SL modify skipped/aborted for {symbol}: broker position already flat.")
                        pos.pop("broker_sl_slices", None)
                        pos.pop("broker_sl_trigger", None)
                        return False
            if hasattr(self.groww_router, "get_order_detail"):
                terminal_filled = getattr(self.groww_router, "TERMINAL_FILLED_STATUSES", {"EXECUTED", "COMPLETE", "FILLED"})
                for sl_s in existing_slices:
                    d = await self.groww_router.get_order_detail(str(sl_s["order_id"]), segment=str(sl_s.get("segment") or "FNO"))
                    if str((d or {}).get("order_status") or "").upper() in terminal_filled:
                        logger.info(f"Groww SL {sl_s['order_id']} already EXECUTED; skipping replacement.")
                        pos.pop("broker_sl_slices", None)
                        pos.pop("broker_sl_trigger", None)
                        return False
            if hasattr(self.groww_router, "cancel_symbol_exit_orders"):
                await self.groww_router.cancel_symbol_exit_orders(
                    symbol, known_order_ids=[str(s["order_id"]) for s in existing_slices]
                )
                pos.pop("broker_sl_slices", None)
                pos.pop("broker_sl_trigger", None)

        placed = await self.groww_router.place_sl_order(
            symbol, qty, trigger_price=trig, side="SELL", product=str(pos.get("product") or "MIS")
        )
        if placed:
            pos["broker_sl_slices"] = [
                {"order_id": p["order_id"], "qty": p["qty"], "segment": p["segment"]} for p in placed
            ]
            pos["broker_sl_trigger"] = trig
            return True
        return False

    async def _apply_target_updates_unlocked(
        self,
        symbol: str,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
        trailing_offset: Optional[float] = None,
        structural_index_stop: Optional[float] = None,
        reset_auto: bool = False,
        ai_tighten_only: bool = False,
        force_sync: bool = False,
    ) -> Dict[str, Any]:
        """Unlocked implementation updating SL, Target (TP), or TSL offset on an open position & syncing Groww."""
        pos_key = self._positions_redis_key()
        if self.mode == "LIVE":
            positions = await self._sync_live_positions_from_broker(force=force_sync)
        else:
            positions = await redis_db.get_json(pos_key) or {}

        sym_clean = (symbol or "").strip().upper()
        matched_sym = None
        for k, p_val in positions.items():
            if int((p_val or {}).get("net_qty") or 0) == 0:
                continue
            if not sym_clean or k.upper() == sym_clean or str((p_val or {}).get("broker_symbol") or "").upper() == sym_clean:
                matched_sym = k
                break
        if not matched_sym and ai_tighten_only:
            matched_sym = next((k for k, p_val in positions.items() if int((p_val or {}).get("net_qty") or 0) != 0), None)

        if not matched_sym:
            return {"status": "error", "message": "No matching open position found."}

        pos = positions[matched_sym]
        if ai_tighten_only and pos.get("exit_profile") and bool(getattr(settings, "ORB_AUTO_EXECUTE", False)):
            return {"status": "skipped", "message": "Validated exit plan active; AI target updates ignored."}
        net_qty = int(pos.get("net_qty") or 0)
        tick = await self.paper_trader.get_live_quote(matched_sym)
        cur_ltp = float((tick or {}).get("ltp") or pos.get("current_ltp") or pos.get("avg_price") or 0.0)

        if reset_auto:
            pos.pop("custom_stop_loss", None)
            pos.pop("take_profit", None)
            pos.pop("custom_trailing_offset", None)
            pos["manual_override"] = False
        else:
            if stop_loss is not None:
                if ai_tighten_only:
                    cur_best_sl = max(float(pos.get("custom_stop_loss") or 0.0), float(pos.get("stop_loss") or 0.0), float(pos.get("trailing_sl") or 0.0))
                    avg_p = float(pos.get("avg_price") or 0.0)
                    init_sl_dist = float(
                        pos.get("initial_sl_dist")
                        or self.compute_dynamic_sl_distance(avg_p or 100.0, 0.5, 20.0, tight_mode=bool(pos.get("is_expiry_dte") or pos.get("is_scalp")))
                    )
                    be_lock_r = float(getattr(settings, "BREAKEVEN_LOCK_R", 1.1) or 1.1)
                    be_req_ltp = avg_p + max(14.0, round(init_sl_dist * be_lock_r, 2))
                    obs_peak = max(cur_ltp, float(pos.get("highest_price") or 0.0))
                    trying_be_or_profit_lock = avg_p > 0 and float(stop_loss) >= (avg_p * 0.995)
                    if trying_be_or_profit_lock and obs_peak < be_req_ltp:
                        logger.debug(
                            f"Blocked premature AI BE/profit lock for {matched_sym}: sl={stop_loss:.2f}, ltp={cur_ltp:.2f} < +{be_lock_r}R target ₹{be_req_ltp:.2f}"
                        )
                    elif stop_loss > cur_best_sl and (cur_ltp <= 0 or stop_loss < cur_ltp - 0.5):
                        sl_r = round(float(stop_loss), 2)
                        pos["custom_stop_loss"] = sl_r
                        pos["stop_loss"] = sl_r
                        if avg_p > 0 and sl_r >= avg_p:
                            pos["breakeven_locked"] = True
                            pos["trailing_sl"] = max(float(pos.get("trailing_sl") or 0.0), sl_r)
                elif stop_loss <= 0:
                    pos.pop("custom_stop_loss", None)
                elif cur_ltp > 0 and stop_loss >= cur_ltp:
                    return {
                        "status": "error",
                        "message": f"Stop loss ₹{stop_loss:.2f} must be strictly below current LTP ₹{cur_ltp:.2f}.",
                    }
                else:
                    sl_r = round(float(stop_loss), 2)
                    pos["custom_stop_loss"] = sl_r
                    pos["stop_loss"] = sl_r
                    pos["manual_override"] = True
                    avg_p_m = float(pos.get("avg_price") or 0.0)
                    if avg_p_m > 0 and sl_r < avg_p_m:
                        pos["breakeven_locked"] = False
                    if pos.get("trailing_sl") is not None and float(pos["trailing_sl"]) > sl_r:
                        pos["trailing_sl"] = sl_r

            if take_profit is not None:
                if ai_tighten_only:
                    if cur_ltp <= 0 or take_profit > cur_ltp * 1.02:
                        pos["take_profit"] = round(float(take_profit), 2)
                elif take_profit <= 0:
                    pos.pop("take_profit", None)
                elif cur_ltp > 0 and take_profit <= cur_ltp:
                    return {
                        "status": "error",
                        "message": f"Take profit ₹{take_profit:.2f} must be above current LTP ₹{cur_ltp:.2f}.",
                    }
                else:
                    pos["take_profit"] = round(float(take_profit), 2)
                    pos["manual_override"] = True

            if trailing_offset is not None and not ai_tighten_only:
                if trailing_offset <= 0:
                    pos.pop("custom_trailing_offset", None)
                else:
                    pos["custom_trailing_offset"] = round(max(3.0, float(trailing_offset)), 2)

            if structural_index_stop is not None and not ai_tighten_only:
                if structural_index_stop <= 0:
                    pos.pop("structural_index_stop", None)
                else:
                    is_bank_pos = "BANK" in matched_sym.upper()
                    spot_k = "LTP:INDEX:NIFTYBANK" if is_bank_pos else "LTP:INDEX:NIFTY50"
                    spot_tick_now = await redis_db.get_json(spot_k) or {}
                    spot_now_px = float(spot_tick_now.get("ltp") or 0.0)
                    is_put_sym = matched_sym.upper().endswith("PE") or str(pos.get("orb_side") or "").upper() == "PUT"
                    idx_s_r = round(float(structural_index_stop), 2)
                    if spot_now_px > 0 and ((not is_put_sym and idx_s_r >= spot_now_px) or (is_put_sym and idx_s_r <= spot_now_px)):
                        return {
                            "status": "error",
                            "message": (
                                f"Spot stop {idx_s_r:.1f} must stay {'above' if is_put_sym else 'below'} current spot {spot_now_px:.1f}."
                            ),
                        }
                    pos["structural_index_stop"] = idx_s_r
                    if pos.get("exit_profile") == ORB_EXIT_PROFILE:
                        pos["index_stop"] = idx_s_r
                    pos["manual_override"] = True

        if self.mode == "LIVE":
            await self._sync_broker_sl_order(
                matched_sym, pos, abs(net_qty), target_sl=pos.get("custom_stop_loss") or pos.get("stop_loss")
            )
        elif matched_sym in self.paper_trader.open_positions:
            self.paper_trader.open_positions[matched_sym] = dict(pos)

        positions[matched_sym] = pos
        await redis_db.set_json(pos_key, positions)
        await self.sync_execution_state()
        return {"status": "success", "symbol": matched_sym, "position": pos}

    async def update_position_targets(
        self,
        symbol: str,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
        trailing_offset: Optional[float] = None,
        structural_index_stop: Optional[float] = None,
        reset_auto: bool = False,
    ) -> Dict[str, Any]:
        """Thread-safe manual/API endpoint updating SL, Target (TP), Spot Stop, or TSL offset on an open position."""
        async with self._exec_lock:
            return await self._apply_target_updates_unlocked(
                symbol=symbol,
                stop_loss=stop_loss,
                take_profit=take_profit,
                trailing_offset=trailing_offset,
                structural_index_stop=structural_index_stop,
                reset_auto=reset_auto,
                ai_tighten_only=False,
                force_sync=True,
            )

    async def sync_execution_state(self) -> Dict[str, Any]:
        """Persists live execution & risk-budget state to EXECUTION:STATE:LATEST in Redis."""
        from core.database import get_setting
        from strategy_engine.state_builder import get_market_session_context

        session_ctx = get_market_session_context()

        if self.mode == "LIVE":
            positions = await self._sync_live_positions_from_broker()
        else:
            pos_raw = await redis_db.redis.get("PAPER_POSITIONS")
            positions = json.loads(pos_raw) if pos_raw else {}

        open_positions = {}
        total_realized = 0.0
        total_unrealized = 0.0
        for sym, pos in positions.items():
            net_qty = int(pos.get("net_qty", 0) or 0)
            total_realized += float(pos.get("realized_pnl", 0.0) or 0.0)
            if net_qty != 0:
                total_unrealized += float(pos.get("unrealized_pnl", 0.0) or 0.0)
                open_positions[sym] = pos

        if self.mode == "PAPER":
            capital_available = float(get_setting("PAPER_FUNDS", getattr(settings, "MAX_CAPITAL", 50000)))
        else:
            max_cap = float(getattr(settings, "MAX_CAPITAL", 50000))
            capital_available = min(
                max_cap,
                self._cached_live_capital if self._live_margin_synced else max_cap,
            )

        lot_nifty_raw = await redis_db.redis.get("SYSTEM:LOT:NIFTY")
        lot_bank_raw = await redis_db.redis.get("SYSTEM:LOT:BANKNIFTY")
        cooldown_rem = 0
        secs_since_exit = None
        last_exit_ctx = None
        if self.last_trade_closed_time > 0:
            secs_since_exit = round(max(0.0, time.time() - self.last_trade_closed_time), 1)
            cooldown_rem = max(0, int(self.post_trade_cooldown_seconds - secs_since_exit))
            last_exit_ctx = {
                **self.last_exit_meta,
                "seconds_ago": int(secs_since_exit),
                "current_cooldown_target_seconds": int(self.post_trade_cooldown_seconds),
                "cooldown_source": self.cooldown_source,
            }

        live_ready_flag = (
            True
            if self.mode != "LIVE"
            else (
                self._live_auth_ready
                if self._last_groww_login_attempt_ts > 0
                else bool(getattr(self.groww_router, "session_token", None))
            )
        )
        realized_today = round(self.daily_pnl if abs(self.daily_pnl) > 0 else total_realized, 2)
        exec_state = {
            "mode": self.mode,
            "is_halted": self.is_halted,
            "live_auth_ready": bool(live_ready_flag),
            "market_session": session_ctx.get("market_session"),
            "is_market_open": session_ctx.get("is_market_open"),
            "new_entries_allowed": session_ctx.get("new_entries_allowed"),
            "open_positions": open_positions,
            "realized_pnl_today": realized_today,
            "unrealized_pnl": round(total_unrealized, 2),
            "capital_available": round(capital_available, 2),
            "max_daily_loss": round(float(self.max_daily_loss), 2),
            "remaining_daily_loss_headroom": round(max(0.0, float(self.max_daily_loss) + min(0.0, realized_today)), 2),
            "min_pretrade_rr": round(float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4), 2),
            "trades_executed_today": self.daily_trades_count,
            "max_daily_trades": self.max_daily_trades,
            "consecutive_losses": self.consecutive_losses,
            "max_consecutive_losses": self.max_consecutive_losses,
            "cooldown_remaining_seconds": cooldown_rem,
            "cooldown_target_seconds": int(self.post_trade_cooldown_seconds),
            "cooldown_source": self.cooldown_source,
            "last_exit_context": last_exit_ctx,
            "active_lot_size_nifty": int(lot_nifty_raw) if lot_nifty_raw else 65,
            "active_lot_size_banknifty": int(lot_bank_raw) if lot_bank_raw else 30,
            "updated_at": time.time(),
        }
        await redis_db.set_json("EXECUTION:STATE:LATEST", exec_state)
        return exec_state

    async def _check_circuit_breakers(self) -> bool:
        """Halts immediately if Nifty 50 drops >=10% intraday."""
        nifty_raw = await redis_db.redis.get("LTP:INDEX:NIFTY50")
        if not nifty_raw:
            return True

        try:
            tick = json.loads(nifty_raw)
            ltp = float(tick.get("ltp", 0.0) or 0.0)
            prev_close = float(tick.get("close", ltp) or ltp)
            if prev_close > 0:
                drop_pct = ((prev_close - ltp) / prev_close) * 100.0
                if drop_pct >= 10.0:
                    logger.critical(f"CIRCUIT BREAKER TRIGGERED: Market dropped {drop_pct:.2f}%")
                    return False
        except Exception as e:
            logger.error(f"Circuit Breaker Check Failed: {e}")

        return True

    async def _update_pnl_state(self):
        """Enforces MAX_DAILY_LOSS halt and tiered MAX_CONSECUTIVE_LOSSES drawdown vs chop cooldown."""
        if self.daily_pnl <= -self.max_daily_loss:
            logger.critical(f"MAX DAILY LOSS EXCEEDED! PnL: ₹{self.daily_pnl:.2f} <= -₹{self.max_daily_loss:.2f}. Halting.")
            self.is_halted = True
        elif self.consecutive_losses >= 5 or (
            self.max_consecutive_losses > 0
            and self.consecutive_losses >= self.max_consecutive_losses
            and self.daily_pnl <= -(self.max_daily_loss * 0.65)
        ):
            logger.critical(
                f"MAX CONSECUTIVE LOSSES + DRAWDOWN EXCEEDED! {self.consecutive_losses}/{self.max_consecutive_losses} (PnL=₹{self.daily_pnl:.2f}). Halting."
            )
            self.is_halted = True
        elif self.max_consecutive_losses > 0 and self.consecutive_losses >= self.max_consecutive_losses:
            chop_cd = float(getattr(settings, "CHOP_COOLDOWN_SECONDS", 1800) or 1800)
            self.post_trade_cooldown_seconds = max(self.post_trade_cooldown_seconds, chop_cd)
            self.cooldown_source = "CHOP_LOSS_COOLDOWN"
            logger.warning(
                f"CHOP SHIELD TRIGGERED ({self.consecutive_losses} consecutive small losses, PnL=₹{self.daily_pnl:.2f}): "
                f"imposing {int(self.post_trade_cooldown_seconds)}s regime reset cooldown instead of halting session."
            )

    async def process_decision(self, decision: Dict[str, Any]) -> bool:
        """Thread/task-safe entrypoint serialized through `_exec_lock`."""
        async with self._exec_lock:
            return await self._process_decision_unlocked(decision)

    async def _get_available_capital(self) -> float:
        if self.mode == "PAPER":
            from core.database import get_setting

            return float(get_setting("PAPER_FUNDS", getattr(settings, "MAX_CAPITAL", 50000)))
        if self.groww_router and hasattr(self.groww_router, "get_margins") and await self._ensure_live_broker_ready():
            margins = await self.groww_router.get_margins()
            if margins and margins.get("option_buy_balance_available") is not None:
                self._cached_live_capital = max(0.0, float(margins.get("option_buy_balance_available") or 0.0))
                self._live_margin_synced = True
        max_cap = float(getattr(settings, "MAX_CAPITAL", 50000))
        return min(
            max_cap,
            self._cached_live_capital if self._live_margin_synced else max_cap,
        )

    async def _process_decision_unlocked(self, decision: Dict[str, Any]) -> bool:
        self._rollover_trade_date_if_needed()
        if self.is_halted:
            logger.warning("System is HALTED due to risk limit breach. Discarding decision.")
            return False

        raw_action = str(decision.get("action", "OBSERVE")).upper()
        symbol = str(decision.get("symbol") or "").strip()
        confidence = float(decision.get("confidence", 0) or 0)
        entry_conf = decision.get("entry_confidence")
        effective_entry_conf = float(confidence if entry_conf is None else entry_conf)
        reason = decision.get("reason", "No reason provided")
        risk_controls = decision.setdefault("risk_controls", {})
        block_reasons = list(risk_controls.get("block_reasons") or [])

        from strategy_engine.state_builder import get_market_session_context

        session_ctx = decision.get("_session_ctx") or get_market_session_context()
        market_session = session_ctx.get("market_session", "UNKNOWN")
        risk_controls["market_session"] = market_session

        raw_llm_cd = decision.get("cooldown_seconds")
        cooldown_updated = False
        if self.last_trade_closed_time > 0 and raw_llm_cd is not None:
            try:
                requested_cd = max(0.0, min(1800.0, float(raw_llm_cd)))
                elapsed_exit = max(0.0, time.time() - self.last_trade_closed_time)
                # Enforce minimal 60s anti-double-fill safety window immediately after exit
                effective_cd = (
                    self.min_anti_churn_seconds
                    if requested_cd < self.min_anti_churn_seconds and elapsed_exit < self.min_anti_churn_seconds
                    else requested_cd
                )
                self.post_trade_cooldown_seconds = effective_cd
                self.cooldown_source = "LLM_SITUATIONAL"
                risk_controls["llm_cooldown_seconds"] = int(effective_cd)
                cooldown_updated = True
            except (TypeError, ValueError):
                pass

        if raw_action in ["OBSERVE", "HOLD", "NO_TRADE", "PRESERVE_CAPITAL", "ANALYSIS", "MARKET_CLOSED"]:
            risk_controls["execution_authorized"] = False
            risk_controls["max_lots_permitted"] = 0
            if raw_action == "HOLD" and (decision.get("stop_loss") is not None or decision.get("take_profit") is not None):
                try:
                    ai_sl = float(decision["stop_loss"]) if decision.get("stop_loss") else None
                    ai_tp = float(decision["take_profit"]) if decision.get("take_profit") else None
                    if ai_sl or ai_tp:
                        await self._apply_target_updates_unlocked(
                            symbol=symbol, stop_loss=ai_sl, take_profit=ai_tp, ai_tighten_only=True
                        )
                except Exception as e:
                    logger.debug(f"Ignored invalid AI HOLD SL/TP update: {e}")
            if raw_action == "HOLD":
                try:
                    hold_positions = await redis_db.get_json(self._positions_redis_key()) or {}
                    sym_hold_u = str(symbol or "").upper()
                    hold_match = None
                    if sym_hold_u and sym_hold_u in hold_positions and abs(int((hold_positions[sym_hold_u] or {}).get("net_qty") or 0)) > 0:
                        hold_match = (sym_hold_u, hold_positions[sym_hold_u])
                    else:
                        hold_match = next(
                            (
                                (k, p) for k, p in hold_positions.items()
                                if abs(int((p or {}).get("net_qty") or 0)) > 0
                                and (not sym_hold_u or k.upper() == sym_hold_u or str((p or {}).get("broker_symbol") or "").upper() == sym_hold_u)
                            ),
                            None,
                        )
                        if not hold_match:
                            hold_match = next(
                                ((k, p) for k, p in hold_positions.items() if abs(int((p or {}).get("net_qty") or 0)) > 0),
                                None,
                            )
                    if hold_match:
                        h_sym, h_pos = hold_match
                        if not decision.get("symbol"):
                            decision["symbol"] = h_sym
                        srv_sl = float(h_pos.get("stop_loss") or h_pos.get("custom_stop_loss") or 0.0)
                        srv_tsl = float(h_pos.get("trailing_sl") or 0.0)
                        if not h_pos.get("manual_override") and srv_tsl > srv_sl:
                            srv_sl = srv_tsl
                        if srv_sl > 0:
                            decision["stop_loss"] = round(srv_sl, 2)
                        srv_tp = float(h_pos.get("take_profit") or 0.0)
                        if srv_tp > 0:
                            decision["take_profit"] = round(srv_tp, 2)
                except Exception as e:
                    logger.debug(f"Could not sync HOLD SL/TP telemetry: {e}")
            cooldown_rem = 0
            if self.last_trade_closed_time > 0:
                cooldown_rem = max(0, int(self.post_trade_cooldown_seconds - (time.time() - self.last_trade_closed_time)))
            if cooldown_rem > 0:
                risk_controls["post_trade_cooldown_active"] = True
                block_reasons = [r for r in block_reasons if not r.startswith("COOLDOWN_ACTIVE")]
                block_reasons.append(f"COOLDOWN_ACTIVE:{cooldown_rem}s")
            else:
                risk_controls["post_trade_cooldown_active"] = False
                block_reasons = [r for r in block_reasons if not r.startswith("COOLDOWN_ACTIVE")]
            risk_controls["block_reasons"] = block_reasons
            if cooldown_updated:
                await self.sync_execution_state()
            logger.debug(f"Patience Engine: Maintaining {raw_action} state. Zero capital committed.")
            return True

        if raw_action == "CLOSE_ALL":
            logger.critical(f"LLM REQUESTED PORTFOLIO LIQUIDATION. Reason: {reason}")
            await self._trigger_kill_switch_unlocked()
            await self.sync_execution_state()
            return True

        if raw_action == "CLOSE_SPREAD":
            short_sym = str(decision.get("symbol") or "").upper()
            wing_sym = str(decision.get("hedge_symbol") or decision.get("long_hedge_symbol") or "").upper()
            sp_qty = int(decision.get("qty") or 65)
            pos_key_sp = self._positions_redis_key()
            pos_now = await redis_db.get_json(pos_key_sp) or {}
            if not wing_sym and short_sym in pos_now:
                wing_sym = str((pos_now.get(short_sym) or {}).get("paired_symbol") or "").upper()
            if self.mode == "PAPER":
                cl_res = await self.paper_trader.close_hedged_credit_spread(short_sym, wing_sym, sp_qty)
            elif self.groww_router:
                cl_res = await self.groww_router.close_hedged_credit_spread(short_sym, wing_sym, sp_qty, product="MIS")
            else:
                cl_res = {"ok": False, "error": "NO_BROKER_ROUTER"}
            if cl_res.get("ok"):
                if self.mode == "LIVE":
                    live_doc = await redis_db.get_json("LIVE_POSITIONS") or {}
                    live_doc.pop(short_sym, None)
                    live_doc.pop(wing_sym, None)
                    self._recent_local_exits[short_sym] = time.time()
                    self._recent_local_exits[wing_sym] = time.time()
                    await redis_db.set_json("LIVE_POSITIONS", live_doc)
                sp_pnl = float(cl_res.get("total_pnl") or 0.0)
                self.daily_pnl = round(self.daily_pnl + sp_pnl, 2)
                self.last_trade_closed_time = time.time()
                if sp_pnl < 0:
                    self.consecutive_losses += 1
                elif sp_pnl > 0:
                    self.consecutive_losses = 0
                risk_controls["execution_authorized"] = True
                await self.sync_execution_state()
                return True
            risk_controls["execution_authorized"] = False
            return False

        is_short_spread_entry = raw_action in ["SELL_CALL", "SELL_PUT", "SELL_TO_OPEN", "CREDIT_SPREAD", "IRON_CONDOR"] or bool(decision.get("is_short_entry"))
        is_entry = raw_action in ["BUY", "ENTER_CALL", "ENTER_PUT"] or is_short_spread_entry
        is_exit = (raw_action in ["SELL", "EXIT", "REDUCE"]) and not is_short_spread_entry
        action = "BUY" if raw_action in ["BUY", "ENTER_CALL", "ENTER_PUT"] else "SELL_SPREAD" if is_short_spread_entry else "SELL" if is_exit else "HOLD"

        def _deny(code: str, msg: str, result: bool = True) -> bool:
            if code not in block_reasons:
                block_reasons.append(code)
            risk_controls["execution_authorized"] = False
            risk_controls["max_lots_permitted"] = 0
            risk_controls["block_reasons"] = block_reasons
            logger.warning(msg)
            return result

        validated_sig: Optional[Dict[str, Any]] = None
        trade_day = str(session_ctx.get("trade_date") or datetime.datetime.now(IST).date().isoformat())
        if is_entry:
            if self.enforce_market_hours:
                if not session_ctx.get("is_market_open", True):
                    return _deny(
                        f"MARKET_CLOSED:{market_session}",
                        f"SESSION GATE BLOCK: Market closed ({market_session}). Blocking new BUY {symbol}.",
                    )
                if not session_ctx.get("new_entries_allowed", True):
                    return _deny(
                        f"SESSION_EMBARGO:{market_session}",
                        f"CLOSING EMBARGO BLOCK: Phase {market_session} blocks new option buys.",
                    )

            validated_sig = await self._verified_validated_signal(decision, raw_action)
            risk_controls["validated_playbook"] = validated_sig is not None
            if validated_sig is None and not bool(getattr(settings, "AI_TRADING_ENABLED", True)):
                await self.sync_execution_state()
                return _deny(
                    "UNVALIDATED_SETUP_ADVISORY_ONLY",
                    f"ENTRY POLICY: {decision.get('setup') or raw_action} is not a validated playbook and AI_TRADING_ENABLED is off; recorded as advisory only.",
                )
            if validated_sig is not None:
                traded_today = await redis_db.get_json(f"RISK:PLAYBOOK_TRADED:{trade_day}") or []
                if str(decision.get("setup") or "").upper() in traded_today:
                    await self.sync_execution_state()
                    return _deny(
                        "PLAYBOOK_ALREADY_TRADED_TODAY",
                        f"ENTRY POLICY: {decision.get('setup')} already traded on {trade_day} (one trade per session).",
                    )

            data_age = decision.get("_data_age_seconds")
            if data_age is None and self.enforce_market_hours and session_ctx.get("is_market_open", False):
                try:
                    full_st = await redis_db.get_json("FULL_MARKET_STATE") or {}
                    data_age = (full_st.get("data_sources") or {}).get("data_age_seconds")
                except Exception:
                    data_age = None
            if data_age is not None and float(data_age) > self.max_data_stale_seconds:
                return _deny(
                    f"STALE_MARKET_DATA:{int(float(data_age))}s",
                    f"DATA FRESHNESS BLOCK: Feed age {data_age}s > {self.max_data_stale_seconds}s.",
                )

            crit_failures = int(
                decision.get("factor_audit", {})
                .get("summary_metrics", {})
                .get("critical_failures", 0)
                or 0
            )
            if crit_failures > 0 and validated_sig is None:
                await self.sync_execution_state()
                return _deny(
                    f"CRITICAL_FEED_FAILURE:{crit_failures}",
                    f"CONTRACT 1 VETO: {crit_failures} critical failure(s). Blocking entry.",
                )

            if self.daily_trades_count >= self.max_daily_trades:
                await self.sync_execution_state()
                return _deny(
                    f"MAX_DAILY_TRADES:{self.daily_trades_count}/{self.max_daily_trades}",
                    f"ANTI-OVERTRADING SHIELD: {self.daily_trades_count}/{self.max_daily_trades} trades hit.",
                )

            now_ts = time.time()
            elapsed_since_last_exit = now_ts - self.last_trade_closed_time
            if self.last_trade_closed_time > 0 and elapsed_since_last_exit < self.post_trade_cooldown_seconds:
                remaining_cooldown = int(self.post_trade_cooldown_seconds - elapsed_since_last_exit)
                risk_controls["post_trade_cooldown_active"] = True
                await self.sync_execution_state()
                return _deny(
                    f"COOLDOWN_ACTIVE:{remaining_cooldown}s",
                    f"SITUATIONAL COOLDOWN ACTIVE: {remaining_cooldown}s remaining ({self.cooldown_source}).",
                )
            else:
                risk_controls["post_trade_cooldown_active"] = False
                block_reasons = [r for r in block_reasons if not r.startswith("COOLDOWN_ACTIVE")]
                risk_controls["block_reasons"] = block_reasons

            min_conf = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
            if effective_entry_conf < min_conf and validated_sig is None:
                await self.sync_execution_state()
                return _deny(
                    f"LOW_ENTRY_CONFIDENCE:{effective_entry_conf:.0f}<{min_conf}",
                    f"Patience Protocol: Low entry confidence ({effective_entry_conf:.0f}% < {min_conf}%).",
                )

            if self.mode == "LIVE" and not await self._ensure_live_broker_ready():
                await self.sync_execution_state()
                return _deny(
                    "GROWW_AUTH_REQUIRED",
                    "LIVE Trade Blocked: Groww session unauthenticated; headless 60s retry active.",
                )

        ai_requested_symbol = symbol.upper()
        ai_strike_matched = False
            # Auto-resolve ITM option symbol when missing
        if action == "BUY" and (not symbol or symbol in ("NIFTY50", "BANKNIFTY", "NIFTY")):
            idx_key = "BANKNIFTY" if "BANK" in (decision.get("instrument", "") + symbol).upper() else "NIFTY"
            spot_key = "LTP:INDEX:NIFTYBANK" if idx_key == "BANKNIFTY" else "LTP:INDEX:NIFTY50"
            step = 100 if idx_key == "BANKNIFTY" else 50
            spot_tick = await redis_db.get_json(spot_key)
            spot_px = float((spot_tick or {}).get("ltp") or 0.0)
            if spot_px > 0:
                opt_side = "PE" if raw_action == "ENTER_PUT" else "CE"
                near_strike = int(spot_px // step) * step if opt_side == "CE" else int(-(-spot_px // step)) * step
                if opt_side == "CE" and (spot_px - near_strike) < (step * 0.5):
                    near_strike -= step
                elif opt_side == "PE" and (near_strike - spot_px) < (step * 0.5):
                    near_strike += step
                itm2 = near_strike - step if opt_side == "CE" else near_strike + step
                symbol = f"OPT:{idx_key}:{itm2}{opt_side}"
                decision["symbol"] = symbol

        pos_key = self._positions_redis_key()
        if self.mode == "LIVE":
            current_positions = await self._sync_live_positions_from_broker()
        else:
            pos_raw = await redis_db.redis.get(pos_key)
            current_positions = json.loads(pos_raw) if pos_raw else {}

        base_lot = 65
        if symbol and "BANKNIFTY" in symbol:
            lot_raw = await redis_db.redis.get("SYSTEM:LOT:BANKNIFTY")
            base_lot = int(lot_raw) if lot_raw else 30
        elif symbol:
            lot_raw = await redis_db.redis.get("SYSTEM:LOT:NIFTY")
            base_lot = int(lot_raw) if lot_raw else 65

        if is_short_spread_entry:
            # 'One Trade At A Time' applies cleanly to both 1 single option AND 1 paired spread strategy
            if any(abs(int(p.get("net_qty", 0) or 0)) > 0 for p in current_positions.values()):
                await self.sync_execution_state()
                return _deny(
                    "OPEN_POSITION_ACTIVE",
                    "Trade Blocked: Open position active ('One Trade At A Time' rule).",
                )
            # Defined-Risk Option Selling Shield:
            # 1) Never allows unhedged/naked option selling anywhere in PAPER or LIVE.
            # 2) Disabled by default (OPTION_SELLING_ENABLED=false) until live VRP/OI edge & capital >= SPREAD_MIN_CAPITAL.
            if not bool(getattr(settings, "OPTION_SELLING_ENABLED", False)):
                await self.sync_execution_state()
                return _deny(
                    "OPTION_SELLING_DISABLED",
                    "Hedge Shield: Option selling is disabled (OPTION_SELLING_ENABLED=false) to protect capital.",
                )
            hedge_sym = str(decision.get("hedge_symbol") or decision.get("long_hedge_symbol") or "").strip().upper()
            l_idx, l_k, l_side = self.paper_trader._parse_opt_contract(hedge_sym)
            s_idx, s_k, s_side = self.paper_trader._parse_opt_contract(symbol)
            max_wing = int(getattr(settings, "SPREAD_MAX_WING_WIDTH", 200) or 200)
            wing_cap = max_wing * 2 if s_idx == "BANKNIFTY" else max_wing
            wing_w = abs(s_k - l_k)
            valid_spread_hedge = (
                bool(hedge_sym)
                and l_idx == s_idx
                and l_side == s_side
                and l_side in ("CE", "PE")
                and 0 < wing_w <= wing_cap
                and ((s_side == "PE" and l_k < s_k) or (s_side == "CE" and l_k > s_k))
            )
            if not valid_spread_hedge:
                await self.sync_execution_state()
                return _deny(
                    "NAKED_OPTION_SELL_FORBIDDEN",
                    f"Hedge Shield: Refusing short leg {symbol} without valid OTM protective wing ({hedge_sym or 'MISSING'} <= {wing_cap}pts).",
                )
            avail_cap_sp = await self._get_available_capital()
            min_sp_cap = float(getattr(settings, "SPREAD_MIN_CAPITAL", 75000.0) or 75000.0)
            if avail_cap_sp < min_sp_cap:
                await self.sync_execution_state()
                return _deny(
                    "SPREAD_CAPITAL_INSUFFICIENT",
                    f"Hedge Shield: Available capital ₹{avail_cap_sp:.0f} < required ₹{min_sp_cap:.0f} for defined-risk spreads.",
                )
            est_credit = max(0.0, float(decision.get("net_credit_pts") or 0.0))
            worst_wing_loss = round(max(0.0, (wing_w - est_credit)) * base_lot, 2)
            max_sp_loss_inr = float(getattr(settings, "SPREAD_MAX_LOSS_INR", 1800.0) or 1800.0)
            if worst_wing_loss > (max_sp_loss_inr * 6.0) and est_credit <= 0:
                await self.sync_execution_state()
                return _deny(
                    "SPREAD_UNVALIDATED_RISK",
                    f"Hedge Shield: Spread {symbol}/{hedge_sym} missing validated credit & risk budget.",
                )
            await self._update_pnl_state()
            if self.is_halted or not await self._check_circuit_breakers():
                return _deny("RISK_HALTED", "Kill switch or circuit breaker active; blocking spread entry.")
            qi_sell_doc = decision.get("_quant_intel") if isinstance(decision.get("_quant_intel"), dict) else ((await redis_db.get_json("FULL_MARKET_STATE") or {}).get("quant_intel") or {})
            sell_vol_veto = self.evaluate_option_selling_vol_edge(qi_sell_doc)
            if sell_vol_veto:
                await self.sync_execution_state()
                return _deny(sell_vol_veto, f"Volatility Edge Shield ({sell_vol_veto}): refusing spread sale into underpriced or short-gamma acceleration risk.")
            # All spread gates passed -> route strictly via HEDGE-FIRST atomic execution (wing bought FIRST!)
            spread_qty = base_lot
            if self.mode == "LIVE" and self.groww_router and hasattr(self.groww_router, "get_basket_margin"):
                bm = await self.groww_router.get_basket_margin(
                    [{"symbol": hedge_sym, "qty": spread_qty, "side": "BUY"}, {"symbol": symbol, "qty": spread_qty, "side": "SELL"}],
                    product="MIS",
                )
                req_m = float(bm.get("total_requirement") or bm.get("net_margin_required") or bm.get("margin_required") or 0.0)
                if req_m > 0 and req_m > (avail_cap_sp * 0.85):
                    return _deny("SPREAD_MARGIN_EXCEEDED", f"Hedge Shield: Basket margin ₹{req_m:.0f} > 85% of ₹{avail_cap_sp:.0f}.")
            if self.mode == "PAPER":
                sp_res = await self.paper_trader.place_hedged_credit_spread(
                    hedge_sym, symbol, spread_qty, max_wing_width=max_wing, max_loss_inr=max_sp_loss_inr
                )
            elif self.groww_router:
                sp_res = await self.groww_router.place_hedged_credit_spread(hedge_sym, symbol, spread_qty, product="MIS", max_wing_width=max_wing)
            else:
                sp_res = {"ok": False, "error": "NO_BROKER_ROUTER"}
            if not sp_res.get("ok"):
                return _deny(f"SPREAD_EXEC_ABORTED:{sp_res.get('error', 'FAILED')}", f"Hedge-first spread execution aborted safely: {sp_res}")
            if self.mode == "LIVE":
                await self._claim_live_symbol(hedge_sym)
                await self._claim_live_symbol(symbol)
                live_doc = await redis_db.get_json("LIVE_POSITIONS") or {}
                pair_id_live = f"SPREAD_{int(time.time())}"
                live_doc[hedge_sym] = {
                    "symbol": hedge_sym, "net_qty": spread_qty, "avg_price": float(sp_res.get("long_fill") or 0.0),
                    "entry_time": time.time(), "product": "MIS", "spread_pair_id": pair_id_live,
                    "spread_role": "HEDGE_WING", "paired_symbol": symbol, "spread_max_loss_inr": max_sp_loss_inr,
                }
                live_doc[symbol] = {
                    "symbol": symbol, "net_qty": -spread_qty, "avg_price": float(sp_res.get("short_fill") or 0.0),
                    "entry_time": time.time(), "product": "MIS", "spread_pair_id": pair_id_live,
                    "spread_role": "SHORT_LEG", "paired_symbol": hedge_sym, "spread_max_loss_inr": max_sp_loss_inr,
                }
                await redis_db.set_json("LIVE_POSITIONS", live_doc)
            risk_controls["execution_authorized"] = True
            risk_controls["max_lots_permitted"] = 1
            risk_controls["block_reasons"] = []
            self.daily_trades_count += 1
            await self.sync_execution_state()
            return True

        if action == "BUY":
            if any(abs(int(p.get("net_qty", 0) or 0)) > 0 for p in current_positions.values()):
                await self.sync_execution_state()
                return _deny(
                    "OPEN_POSITION_ACTIVE",
                    "Trade Blocked: Open position active ('One Trade At A Time' rule).",
                )

            is_scalp_setup = str(decision.get("setup") or "").upper().startswith("SCALP_")
            if validated_sig is not None:
                chase_veto = await self._macro_embargo_veto(decision)
            else:
                chase_veto = await self._check_anti_late_chase(raw_action, symbol, decision, is_scalp_setup)
            if chase_veto:
                await self.sync_execution_state()
                return _deny(
                    chase_veto,
                    f"Trade Blocked by Anti-Chase Guard ({chase_veto}): exhausted extension or missing scalp momentum.",
                )

            avail_capital = await self._get_available_capital()
            symbol, is_expiry_dte, otm_blocked = await self._enforce_itm_strike_selection(
                symbol, raw_action, decision, avail_capital=avail_capital, base_lot=base_lot
            )
            ai_strike_matched = bool(ai_requested_symbol) and symbol.upper() == ai_requested_symbol
            if otm_blocked:
                await self.sync_execution_state()
                return _deny(
                    "OTM_STRIKE_BLOCKED",
                    f"Safety Shield: Refusing OTM option {symbol}; no liquid affordable ITM contract available.",
                )

            q_tick = await self.paper_trader.get_live_quote(symbol)
            q_bid = float((q_tick or {}).get("bid") or 0.0)
            q_ask = float((q_tick or {}).get("ask") or 0.0)
            if self.is_spread_too_wide(q_bid, q_ask, max_pts=self.max_entry_spread_pts):
                await self.sync_execution_state()
                return _deny(
                    f"SPREAD_TOO_WIDE:{q_ask - q_bid:.2f}",
                    f"Liquidity Guard: {symbol} bid-ask spread ₹{q_ask - q_bid:.2f} > ₹{self.max_entry_spread_pts} or >4.5% mid.",
                )

            # Risk-budget, Drawdown-Adaptive & VIX-scaled lot sizing
            # Throttles immediately to 1 lot while in intraday drawdown or after any loss; scales to 2 lots only when green and AI_MAX_LOTS allows it
            if validated_sig is not None:
                lots = 1
            else:
                lots = max(1, min(2, int(decision.get("lots") or decision.get("qty") or 1)))
                if confidence >= 96 and self.consecutive_losses == 0 and self.daily_pnl >= 0.0:
                    lots = max(lots, 2)
                if self.consecutive_losses >= 1 or self.daily_pnl < 0.0:
                    lots = 1
                lots = min(lots, int(getattr(settings, "AI_MAX_LOTS", 1) or 1))

                vix_tick = await redis_db.get_json("LTP:INDEX:INDIAVIX") or {}
                vix_val = float(vix_tick.get("ltp") or 0.0)
                vix_chg_sz = float(decision.get("_vix_chg_pct") if decision.get("_vix_chg_pct") is not None else (vix_tick.get("pct_change") or 0.0))
                if vix_val >= 20.5 or vix_chg_sz <= -8.0:
                    lots = 1
                elif vix_val >= 18.0 or vix_chg_sz <= -5.5:
                    lots = max(1, lots // 2)
            est_px = q_ask if q_ask > 0 else float((q_tick or {}).get("ltp") or 0.0)
            ref_quotes = decision.get("_ref_opt_quotes") or {}
            ref_px = float(ref_quotes.get(symbol.upper()) or 0.0)
            if ref_px > 0 and est_px > 0 and ((est_px - ref_px) / ref_px) > self.max_entry_drift_pct:
                await self.sync_execution_state()
                return _deny(
                    "PRICE_DRIFT_TOO_HIGH",
                    f"Drift Guard: {symbol} jumped {(est_px - ref_px) / ref_px * 100:.1f}% (₹{ref_px:.2f}->₹{est_px:.2f}) during LLM reasoning.",
                )
            if est_px > 0:
                max_affordable_lots = int(avail_capital / (est_px * base_lot))
                if max_affordable_lots <= 0:
                    await self.sync_execution_state()
                    return _deny(
                        "INSUFFICIENT_CAPITAL",
                        f"Capital Guard: 1 lot of {symbol} (~₹{est_px * base_lot:.0f}) exceeds available balance ₹{avail_capital:.0f}.",
                    )
                # Reject oversized 8+ DTE monthly contracts on < ₹1L accounts & single-lot risks violating daily budget
                dte_explicit = decision.get("_dte")
                if dte_explicit is not None and float(dte_explicit) >= 8.0 and avail_capital < 100000.0 and est_px >= 450.0 and (est_px * base_lot) > (avail_capital * 0.50):
                    await self.sync_execution_state()
                    return _deny(
                        "MONTHLY_CONTRACT_CAPITAL_RISK",
                        f"Risk Guard: Rejecting {symbol} ({float(dte_explicit):.1f}-DTE ~₹{est_px * base_lot:.0f} > 50% of ₹{avail_capital:.0f} balance).",
                    )
                # Cap lot count by instrument-aware per-trade risk budget (real delta/ATR & structural stop) & daily loss headroom
                cap_pct = float(getattr(settings, "MAX_TRADE_RISK_PCT", 0.025) or 0.025)
                trade_risk_budget = max(1250.0, min(self.max_daily_loss * 0.45, avail_capital * cap_pct if avail_capital > 0 else 1500.0))
                idx_entry_key = "BANKNIFTY" if "BANK" in symbol.upper() else "NIFTY50"
                idx_scale_entry = 2.5 if idx_entry_key == "BANKNIFTY" else 1.0
                greek_entry = await redis_db.get_json(f"GREEKS:{symbol}") or {}
                opt_delta_entry = max(0.35, min(0.95, abs(float(greek_entry.get("delta") or 0.60))))
                st_dec_entry = decision.get("_short_term") if isinstance(decision.get("_short_term"), dict) else {}
                st_entry_full = await redis_db.get_json("FULL_MARKET_STATE") or {}
                idx_entry_live = (st_entry_full.get("indices") or {}).get(idx_entry_key) or {}
                st_live_sub = idx_entry_live.get("short_term") if isinstance(idx_entry_live.get("short_term"), dict) else {}
                atr_entry = float(st_dec_entry.get("atr_5m_pts") or st_live_sub.get("atr_5m_pts") or (45.0 if idx_entry_key == "BANKNIFTY" else 20.0))
                spot_entry_px = float(idx_entry_live.get("ltp") or 0.0)

                struct_idx_entry = float((decision.get("_quant_signal") or {}).get("suggested_index_stop") or 0.0)
                worst_sl_pts, est_sl_pts = self.compute_structural_hard_sl_dist(
                    est_px,
                    opt_delta_entry,
                    atr_entry,
                    tight_mode=bool(is_expiry_dte or is_scalp_setup),
                    structural_index_stop=struct_idx_entry,
                    entry_spot=spot_entry_px,
                    exit_profile=validated_sig.get("exit_plan") if isinstance(validated_sig, dict) else None,
                )

                try:
                    ai_sl_chk = float(decision.get("stop_loss") or 0.0)
                    ai_tp_chk = float(decision.get("take_profit") or 0.0)
                except (TypeError, ValueError):
                    ai_sl_chk, ai_tp_chk = 0.0, 0.0
                qi_entry = (decision.get("_quant_intel") if isinstance(decision.get("_quant_intel"), dict) else (st_entry_full.get("quant_intel") or {})) if idx_entry_key == "NIFTY50" else {}
                oi_unw_entry = str((qi_entry or {}).get("oi_unwind_signal") or "").upper()
                sqz_entry_ok = (
                    (raw_action == "ENTER_CALL" and oi_unw_entry == "CALL_WRITERS_UNWINDING")
                    or (raw_action == "ENTER_PUT" and oi_unw_entry == "PUT_WRITERS_UNWINDING")
                )
                rev_entry_ok = (
                    str(decision.get("setup") or "").upper() in ("FAILED_AUCTION_REVERSAL", "REVERSAL_TOP_FADE_PUT", "REVERSAL_BOTTOM_FADE_CALL")
                    or bool((decision.get("_quant_signal") or {}).get("is_reversal_play"))
                )
                gamma_be_30m = self.compute_gamma_theta_breakeven_pts(
                    float(greek_entry.get("gamma") or 0.0),
                    float(greek_entry.get("theta") or 0.0),
                    hold_mins=30.0,
                )
                gamma_reg_e = str((qi_entry or {}).get("gamma_regime") or "").upper()
                abs_m15_e = abs(float(st_dec_entry.get("momentum_15m_pts") or st_live_sub.get("momentum_15m_pts") or 0.0))
                if (
                    gamma_be_30m is not None
                    and gamma_reg_e == "LONG_GAMMA_PIN"
                    and validated_sig is None
                    and not sqz_entry_ok
                    and gamma_be_30m > max(atr_entry * 2.4, abs_m15_e * 2.0, 42.0 * idx_scale_entry)
                ):
                    await self.sync_execution_state()
                    return _deny(
                        f"GAMMA_THETA_SPEED_INSUFFICIENT:{gamma_be_30m:.1f}",
                        f"Convexity Guard: 30m Gamma/Theta breakeven move ({gamma_be_30m:.1f} pts) exceeds index momentum in {gamma_reg_e}.",
                    )
                sr_st_entry = st_dec_entry if st_dec_entry else st_live_sub
                sr_entry_levels = extract_structural_sr_levels(
                    {
                        "prev_ohlc": decision.get("_prev_ohlc") or st_entry_full.get("prev_ohlc") or {},
                        "multi_day_memory": decision.get("_multi_day_memory") or st_entry_full.get("multi_day_memory") or {},
                        "session_context": decision.get("_session_ctx") or st_entry_full.get("session_context") or {},
                        "market_date": st_entry_full.get("market_date"),
                    },
                    index_key=idx_entry_key,
                    day_high=float(st_dec_entry.get("day_high") or st_live_sub.get("day_high") or idx_entry_live.get("high") or 0.0),
                    day_low=float(st_dec_entry.get("day_low") or st_live_sub.get("day_low") or idx_entry_live.get("low") or 0.0),
                    spot=spot_entry_px,
                    short_term=sr_st_entry,
                )
                min_rr_cfg = float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4)
                p5_entry = sr_st_entry.get("prev_5m_close") if isinstance(sr_st_entry, dict) else None
                adx_e_sr = sr_st_entry.get("adx14_5m") if isinstance(sr_st_entry, dict) else None
                m15_e_sr = float((sr_st_entry or {}).get("momentum_15m_pts") or 0.0) if isinstance(sr_st_entry, dict) else 0.0
                rr_veto = self.validate_pretrade_rr_and_runway(
                    raw_action=raw_action,
                    est_px=est_px,
                    est_sl_pts=est_sl_pts,
                    ai_sl_val=ai_sl_chk,
                    ai_tp_val=ai_tp_chk,
                    ai_strike_matched=ai_strike_matched,
                    has_struct_stop=(struct_idx_entry > 0),
                    has_validated_sig=(validated_sig is not None),
                    min_rr=min_rr_cfg,
                    spot_now=spot_entry_px,
                    atr_entry=atr_entry,
                    idx_scale=idx_scale_entry,
                    qi=qi_entry,
                    squeeze_unwind_ok=sqz_entry_ok,
                    sr_levels=sr_entry_levels,
                    is_reversal_play=rev_entry_ok,
                    prev_5m_close=p5_entry,
                    allow_intraday_breakout=can_break_intraday_swing(raw_action, adx_e_sr, m15_e_sr, gamma_reg_e, idx_scale_entry),
                )
                if rr_veto:
                    await self.sync_execution_state()
                    return _deny(
                        rr_veto,
                        f"Risk-Reward Guard ({rr_veto}): insufficient target runway or asymmetric R:R for {symbol}.",
                    )

                per_lot_risk = max(1.0, worst_sl_pts * base_lot)
                lot_risk_ceiling = min(self.max_daily_loss * 0.60, 3000.0) if idx_entry_key == "BANKNIFTY" else min(self.max_daily_loss * 0.45, 2400.0)
                max_single_lot_risk = max(trade_risk_budget * 1.5, lot_risk_ceiling, 1950.0)
                if avail_capital > 0 and per_lot_risk > max_single_lot_risk:
                    await self.sync_execution_state()
                    return _deny(
                        "SINGLE_LOT_RISK_EXCEEDED",
                        f"Risk Guard: 1 lot risk of {symbol} (~₹{per_lot_risk:.0f}) exceeds single-trade limit ₹{max_single_lot_risk:.0f}.",
                    )
                if self.daily_pnl < 0:
                    rem_daily_budget = max(0.0, self.max_daily_loss + self.daily_pnl)
                    if per_lot_risk > (rem_daily_budget * 1.15):
                        await self.sync_execution_state()
                        return _deny(
                            "DAILY_RISK_HEADROOM_EXCEEDED",
                            f"Risk Guard: 1 lot risk ₹{per_lot_risk:.0f} exceeds remaining daily loss headroom ₹{rem_daily_budget:.0f}.",
                        )
                risk_cap_lots = max(1, int(max(trade_risk_budget, self.max_daily_loss * 0.40) / per_lot_risk))
                lots = min(lots, max_affordable_lots, risk_cap_lots)

            decision["lots"] = lots
            qty = lots * base_lot
        elif action == "SELL":
            ai_exit = raw_action in ("EXIT", "REDUCE") and bool(decision.get("provider"))
            is_system_actor = str(decision.get("provider") or "").lower() == "system"
            if ai_exit and not is_system_actor and not bool(getattr(settings, "AI_EXIT_ENABLED", False)):
                return _deny(
                    "AI_EXIT_DISABLED:SYSTEM_SL_TP_ACTIVE",
                    f"Exit Policy: Deterministic 1s SL/BE/TP/TSL engine manages {symbol}; ignoring LLM {raw_action}.",
                )
            if ai_exit and bool(getattr(settings, "ORB_AUTO_EXECUTE", False)):
                fixed_plan_sym = next(
                    (
                        s for s, p in current_positions.items()
                        if int((p or {}).get("net_qty") or 0) != 0 and (p or {}).get("exit_profile")
                    ),
                    None,
                )
                if fixed_plan_sym:
                    return _deny(
                        "FIXED_EXIT_PLAN_ACTIVE",
                        f"Exit Policy: {fixed_plan_sym} follows its validated exit plan; ignoring discretionary {raw_action}.",
                    )
            qty = 0
            requested_qty = int(decision.get("_exact_exit_qty") or 0)
            if ai_exit and symbol and int((current_positions.get(symbol) or {}).get("net_qty", 0) or 0) == 0:
                logger.warning(f"AI {raw_action} named {symbol}, which is not open; closing the open position instead.")
                symbol = ""
            if symbol and symbol in current_positions and int(current_positions[symbol].get("net_qty", 0) or 0) != 0:
                open_q = abs(int(current_positions[symbol]["net_qty"]))
                qty = min(open_q, requested_qty) if requested_qty > 0 else open_q
            elif not symbol:
                for sym_k, p_val in current_positions.items():
                    nq = int(p_val.get("net_qty", 0) or 0)
                    if nq != 0:
                        symbol = sym_k
                        qty = min(abs(nq), requested_qty) if requested_qty > 0 else abs(nq)
                        break
            if qty <= 0 and self.mode == "LIVE" and not ai_exit:
                qty = requested_qty or (int(decision.get("qty") or 0) * base_lot if int(decision.get("lots") or 0) > 0 else int(decision.get("qty") or 0))
            is_partial_req = bool(decision.get("_partial_tp")) and symbol in current_positions and qty < abs(int(current_positions[symbol].get("net_qty") or 0))
            if ai_exit and symbol and symbol in current_positions and not is_partial_req:
                pos_chk = current_positions[symbol]
                entry_ts = float(pos_chk.get("entry_time") or 0.0)
                hold_age = max(0.0, time.time() - entry_ts) if entry_ts > 0 else 999.0
                min_hold_s = max(0, int(getattr(settings, "MIN_HOLD_SECONDS", 180) or 0))
                is_conf_exit = bool(decision.get("_ai_confidence_exit")) or "AI CONFIDENCE EXIT" in str(reason or "").upper()
                avg_chk = float(pos_chk.get("avg_price") or 0.0)
                q_live_x = await self.paper_trader.get_live_quote(symbol)
                ltp_chk = float((q_live_x or {}).get("ltp") or pos_chk.get("current_ltp") or avg_chk)
                sl_d_chk = float(pos_chk.get("initial_sl_dist") or 18.0)
                if (is_conf_exit or confidence < 85) and hold_age < float(min_hold_s):
                    if avg_chk <= 0 or ltp_chk > (avg_chk - sl_d_chk * 0.75):
                        return _deny(
                            f"MIN_HOLD_TIME_ACTIVE:{int(hold_age)}s<{min_hold_s}s",
                            f"Anti-Churn Guard: Blocking premature {raw_action} ({confidence}%) for {symbol} ({int(hold_age)}s < {min_hold_s}s).",
                        )
                struct_stop = float(pos_chk.get("structural_index_stop") or 0.0)
                net_q_chk = int(pos_chk.get("net_qty") or 0)
                if struct_stop > 0 and net_q_chk > 0 and avg_chk > 0:
                    pnl_r = (ltp_chk - avg_chk) / max(10.0, sl_d_chk)
                    st_ref_x = await redis_db.get_json("FULL_MARKET_STATE") or {}
                    idx_x_key = "BANKNIFTY" if "BANK" in symbol.upper() else "NIFTY50"
                    idx_x_doc = (st_ref_x.get("indices") or {}).get(idx_x_key) or {}
                    spot_x = float(idx_x_doc.get("ltp") or 0.0)
                    vwap_x = float(idx_x_doc.get("spot_eq_vwap") or idx_x_doc.get("vwap") or 0.0)
                    qsig_x = st_ref_x.get("quant_signal_banknifty" if idx_x_key == "BANKNIFTY" else "quant_signal") or {}
                    rev_x = str(qsig_x.get("reversal_detected") or "").upper()
                    is_put_p = symbol.upper().endswith("PE")
                    is_call_p = symbol.upper().endswith("CE")
                    entry_spot_x = float(pos_chk.get("entry_spot") or 0.0)
                    spot_clear = (is_put_p and spot_x > 0 and spot_x <= (struct_stop - 2.0)) or (is_call_p and spot_x > 0 and spot_x >= (struct_stop + 2.0))
                    # Counter-VWAP reversals/squeezes enter above VWAP (PUT) or below VWAP (CALL); only enforce VWAP-hold if entered on trend side
                    entered_trend_side_vwap = (
                        entry_spot_x <= 0.0
                        or (is_put_p and entry_spot_x <= vwap_x)
                        or (is_call_p and entry_spot_x >= vwap_x)
                    )
                    vwap_intact = (vwap_x <= 0) or (not entered_trend_side_vwap) or (is_put_p and spot_x < vwap_x) or (is_call_p and spot_x > vwap_x)
                    opp_rev = (is_put_p and rev_x == "BULLISH_BOTTOM_REVERSAL") or (is_call_p and rev_x == "BEARISH_TOP_REVERSAL")
                    if spot_clear and vwap_intact and pnl_r > -0.65 and not opp_rev and (is_conf_exit or confidence < 85):
                        return _deny(
                            "STRUCTURAL_STOP_INTACT",
                            f"Chandelier Guard: Blocking panic {raw_action} ({confidence}%) for {symbol} at {pnl_r:+.2f}R while spot {spot_x:.1f} stays clear of stop {struct_stop:.1f} & VWAP {vwap_x:.1f}.",
                        )
        else:
            qty = 0

        if action == "HOLD" or qty <= 0 or not symbol:
            risk_controls["execution_authorized"] = False
            return True

        await self._update_pnl_state()
        if self.is_halted:
            risk_controls["execution_authorized"] = False
            await self._trigger_kill_switch_unlocked()
            await self.sync_execution_state()
            return False

        if not await self._check_circuit_breakers():
            self._manual_kill_switch_halt = True
            self.is_halted = True
            await self._trigger_kill_switch_unlocked()
            await self.sync_execution_state()
            return _deny(
                "CIRCUIT_BREAKER_TRIGGERED",
                "Market Crash detected. Halting and Liquidating.",
                result=False,
            )

        approved_lots = int(decision.get("lots") or max(1, qty // max(1, base_lot))) if action == "BUY" else 0
        risk_controls["execution_authorized"] = True
        risk_controls["max_lots_permitted"] = approved_lots
        risk_controls["block_reasons"] = []
        logger.info(f"RISK APPROVED [{self.mode}]: Executing {action} {qty} {symbol}")

        order_id = None
        trade_pnl = 0.0
        fill_price = 0.0
        closed_entry_ctx: Optional[Dict[str, Any]] = None
        pos_src = current_positions.get(symbol)
        is_partial_exit = bool(decision.get("_partial_tp")) and pos_src and qty < abs(int(pos_src.get("net_qty") or 0))

        if action == "SELL":
            cached_ctx = self._entry_rag_contexts.get(symbol)
            if not is_partial_exit:
                self._entry_rag_contexts.pop(symbol, None)
            if isinstance(pos_src, dict) and pos_src.get("entry_rag"):
                closed_entry_ctx = pos_src.get("entry_rag")
            elif isinstance(cached_ctx, dict):
                closed_entry_ctx = cached_ctx
            if closed_entry_ctx is None and isinstance(pos_src, dict):
                closed_entry_ctx = {
                    "entry_time": pos_src.get("entry_time"),
                    "setup_tag": "SCALP" if pos_src.get("is_scalp") else "",
                }

        if self.mode == "PAPER":
            order_id, trade_pnl = await self.paper_trader.place_order(symbol, qty, action, "MKT")
            for s_k in list(self.paper_trader.open_positions.keys()):
                if int(self.paper_trader.open_positions[s_k].get("net_qty", 0) or 0) == 0:
                    self.paper_trader.open_positions.pop(s_k, None)
            await redis_db.set_json("PAPER_POSITIONS", self.paper_trader.open_positions)
            if self.paper_trader.trade_log:
                fill_price = float(self.paper_trader.trade_log[-1].get("fill_price", 0.0) or 0.0)
        elif self.mode == "LIVE":
            if self.groww_router:
                if action == "SELL" and hasattr(self.groww_router, "cancel_symbol_exit_orders"):
                    known_ids = [s.get("order_id") for s in ((pos_src or {}).get("broker_sl_slices") or []) if isinstance(s, dict)]
                    await self.groww_router.cancel_symbol_exit_orders(symbol, known_order_ids=known_ids)
                if action == "SELL" and hasattr(self.groww_router, "get_open_orders"):
                    open_ords = await self.groww_router.get_open_orders("FNO")
                    recent_cancels = getattr(self.groww_router, "recently_cancelled_ids", {}) or {}
                    now_chk = time.time()
                    if open_ords and any(
                        (o.get("internal_symbol") == symbol or o.get("trading_symbol", "").upper() == symbol.upper())
                        and o.get("transaction_type") == "SELL"
                        and (now_chk - float(recent_cancels.get(str(o.get("groww_order_id") or ""), 0.0))) > 10.0
                        for o in open_ords
                    ):
                        logger.warning(f"LIVE Exit Guard: Pending SELL order already open on Groww for {symbol}; skipping duplicate SELL.")
                        return True

                est_ref = float(locals().get("est_px", 0.0) or 0.0)
                pos_product = str((pos_src or {}).get("product") or "MIS")
                if action == "BUY":
                    await self._claim_live_symbol(symbol)
                if action == "BUY" and est_ref > 0:
                    mkt_lmt_cap = round(min(est_ref * 1.02, est_ref + 12.0), 2)
                    order_id = await self.groww_router.place_order(symbol, qty, action, "MKT_LMT", price=mkt_lmt_cap, product="MIS")
                else:
                    order_id = await self.groww_router.place_order(symbol, qty, action, "MKT", product=pos_product)

                broker_tsym = ""
                if order_id and hasattr(self.groww_router, "last_order_meta"):
                    meta = self.groww_router.last_order_meta.get(order_id) or {}
                    fill_price = float(meta.get("fill_price") or 0.0)
                    actual_filled = int(meta.get("filled_qty") or 0)
                    broker_tsym = str(meta.get("trading_symbol") or "")
                    if actual_filled > 0:
                        qty = actual_filled

            if order_id and qty > 0:
                if fill_price <= 0:
                    tick = await self.paper_trader.get_live_quote(symbol)
                    fill_price = float(tick.get("ltp", 0.0) or 0.0) if tick else 0.0
                if action == "BUY":
                    exp_flag = bool(locals().get("is_expiry_dte", False))
                    is_scalp_entry = str(decision.get("setup") or "").upper().startswith("SCALP_")
                    entry_rag_ctx = await self._capture_entry_rag_context(raw_action, decision, symbol)
                    if entry_rag_ctx:
                        self._entry_rag_contexts[symbol] = entry_rag_ctx
                    greek_init = await redis_db.get_json(f"GREEKS:{symbol}") or {}
                    st_live_full = await redis_db.get_json("FULL_MARKET_STATE") or {}
                    idx_init = "BANKNIFTY" if "BANKNIFTY" in symbol.upper() else "NIFTY50"
                    atr_init = float((((st_live_full.get("indices") or {}).get(idx_init) or {}).get("short_term") or {}).get("atr_5m_pts") or (45.0 if idx_init == "BANKNIFTY" else 20.0))
                    spot_init = float((st_live_full.get("indices") or {}).get(idx_init, {}).get("ltp") or 0.0)
                    struct_init = float((decision.get("_quant_signal") or {}).get("suggested_index_stop") or 0.0)
                    init_sl_dist, init_r_base = self.compute_structural_hard_sl_dist(
                        fill_price,
                        abs(float(greek_init.get("delta") or 0.6)),
                        atr_init,
                        tight_mode=(exp_flag or is_scalp_entry),
                        structural_index_stop=struct_init,
                        entry_spot=spot_init,
                        exit_profile=validated_sig.get("exit_plan") if isinstance(validated_sig, dict) else None,
                    )
                    init_sl = round(max(1.0, fill_price - init_sl_dist), 2)
                    try:
                        ai_sl_val = float(decision.get("stop_loss") or 0.0)
                    except (TypeError, ValueError):
                        ai_sl_val = 0.0
                    vetted_sl = self.resolve_ai_entry_stop_loss(
                        fill_price,
                        init_sl,
                        ai_sl_val,
                        ai_strike_matched=ai_strike_matched,
                        struct_idx_stop=struct_init,
                    )
                    ai_sl_applied = vetted_sl is not None
                    if ai_sl_applied:
                        init_sl = vetted_sl
                    eff_init_sl_dist = (
                        round(max(1.0, fill_price - init_sl), 2)
                        if ai_sl_applied and fill_price > 0 and init_sl
                        else init_r_base
                    )
                    live_doc = await redis_db.get_json("LIVE_POSITIONS") or {}
                    live_pos = {
                        "symbol": symbol,
                        "broker_symbol": broker_tsym,
                        "net_qty": qty,
                        "avg_price": round(fill_price, 2),
                        "current_ltp": round(fill_price, 2),
                        "highest_price": round(fill_price, 2),
                        "lowest_price": round(fill_price, 2),
                        "stop_loss": init_sl,
                        "initial_sl_dist": eff_init_sl_dist,
                        "setup": str(decision.get("setup") or ""),
                        "entry_spot": float((st_live_full.get("indices") or {}).get(idx_init, {}).get("ltp") or 0.0),
                        "entry_atr_5m": atr_init,
                        "structural_index_stop": float((decision.get("_quant_signal") or {}).get("suggested_index_stop") or 0.0),
                        "entry_time": time.time(),
                        "product": "MIS",
                        "is_expiry_dte": exp_flag,
                        "is_scalp": is_scalp_entry,
                        "entry_rag": entry_rag_ctx,
                    }
                    try:
                        ai_tp_val = float(decision.get("take_profit") or 0.0)
                    except (TypeError, ValueError):
                        ai_tp_val = 0.0
                    if validated_sig is not None:
                        live_pos.update(self._validated_position_fields(decision, validated_sig, fill_price))
                        init_sl = live_pos["stop_loss"]
                    else:
                        if ai_sl_applied:
                            live_pos["custom_stop_loss"] = init_sl
                        if ai_strike_matched and ai_tp_val > fill_price * 1.02 and float(live_pos.get("structural_index_stop") or 0.0) <= 0:
                            live_pos["take_profit"] = round(ai_tp_val, 2)
                    await self._claim_live_symbol(symbol, broker_tsym)
                    await self._sync_broker_sl_order(symbol, live_pos, qty, target_sl=init_sl)
                    live_doc[symbol] = live_pos
                    await redis_db.set_json("LIVE_POSITIONS", live_doc)
                elif action == "SELL":
                    entry_avg = float((pos_src or {}).get("avg_price") or 0.0)
                    if entry_avg > 0 and fill_price > 0:
                        trade_pnl = round((fill_price - entry_avg) * qty, 2)
                    live_doc = await redis_db.get_json("LIVE_POSITIONS") or {}
                    if symbol in live_doc:
                        rem_qty = int(live_doc[symbol].get("net_qty") or 0) - qty
                        if rem_qty <= 0:
                            self._recent_local_exits[symbol] = time.time()
                            live_doc.pop(symbol, None)
                        else:
                            live_doc[symbol]["net_qty"] = rem_qty
                            runner_sl = float(live_doc[symbol].get("trailing_sl") or live_doc[symbol].get("stop_loss") or 0.0)
                            if runner_sl > 0:
                                await self._sync_broker_sl_order(symbol, live_doc[symbol], rem_qty, target_sl=runner_sl, force_replace=True)
                    else:
                        self._recent_local_exits[symbol] = time.time()
                    await redis_db.set_json("LIVE_POSITIONS", live_doc)

        if order_id:
            if action == "BUY":
                self.daily_trades_count += 1
                logger.info(f"Trade Execution Count: {self.daily_trades_count}/{self.max_daily_trades} for today.")
                if validated_sig is not None:
                    traded_key = f"RISK:PLAYBOOK_TRADED:{trade_day}"
                    traded_today = await redis_db.get_json(traded_key) or []
                    setup_done = str(decision.get("setup") or "").upper()
                    if setup_done not in traded_today:
                        traded_today.append(setup_done)
                    await redis_db.set_json(traded_key, traded_today, ex=172800)
                if self.mode == "PAPER":
                    entry_rag_ctx = await self._capture_entry_rag_context(raw_action, decision, symbol)
                    if entry_rag_ctx:
                        self._entry_rag_contexts[symbol] = entry_rag_ctx
            elif action == "SELL":
                self.daily_pnl = round(self.daily_pnl + trade_pnl, 2)
                if not is_partial_exit:
                    closed_now = time.time()
                    self.last_trade_closed_time = closed_now
                    if decision.get("cooldown_seconds") is not None:
                        try:
                            self.post_trade_cooldown_seconds = max(
                                self.min_anti_churn_seconds,
                                min(1800.0, float(decision["cooldown_seconds"])),
                            )
                            self.cooldown_source = "LLM_EXIT_DECISION"
                        except (TypeError, ValueError):
                            self.post_trade_cooldown_seconds = 300.0 if trade_pnl < 0 else 180.0
                            self.cooldown_source = "POST_EXIT_BUFFER"
                    else:
                        is_thesis_inv = "thesis invalidation" in str(reason or "").lower()
                        if is_thesis_inv:
                            # Short flip-ready cooldown (60s) after thesis invalidation so a confirmed reversal is not missed!
                            self.post_trade_cooldown_seconds = self.min_anti_churn_seconds
                            self.cooldown_source = "REVERSAL_FLIP_READY"
                        else:
                            self.post_trade_cooldown_seconds = 300.0 if trade_pnl < 0 else 180.0
                            self.cooldown_source = "POST_EXIT_BUFFER"
                    self.last_exit_meta = {
                        "symbol": symbol,
                        "pnl": round(trade_pnl, 2),
                        "is_loss": trade_pnl < 0,
                        "reason": str(reason or "")[:160],
                        "closed_at": closed_now,
                    }
                    if trade_pnl < 0:
                        self.consecutive_losses += 1
                    elif trade_pnl > 0:
                        self.consecutive_losses = 0
                    logger.info(
                        f"Position Closed (PnL: ₹{trade_pnl:+.2f}, ConsecLoss={self.consecutive_losses}). "
                        f"Situational cooldown buffer={int(self.post_trade_cooldown_seconds)}s ({self.cooldown_source})."
                    )
                    await self._record_closed_episode(
                        raw_action,
                        trade_pnl,
                        reason,
                        symbol=symbol,
                        entry_ctx=closed_entry_ctx,
                        pos_meta={**(pos_src or {}), "exit_price": fill_price} if isinstance(pos_src, dict) else {"exit_price": fill_price},
                    )
                else:
                    logger.info(f"Partial Scale-Out Executed ({qty} {symbol}, PnL: ₹{trade_pnl:+.2f}); trailing runner.")
                await self._update_pnl_state()

            updated_fund = 0.0
            if self.mode == "PAPER":
                from core.database import get_setting, set_setting

                current_fund = float(get_setting("PAPER_FUNDS", getattr(settings, "MAX_CAPITAL", 50000)))
                updated_fund = round(current_fund - 60.0 + trade_pnl, 2)
                set_setting("PAPER_FUNDS", str(updated_fund))
            else:
                updated_fund = await self._get_available_capital()

            if fill_price <= 0:
                tick = await self.paper_trader.get_live_quote(symbol)
                fill_price = float(tick.get("ltp", 0.0) or 0.0) if tick else 0.0

            trade_expiry = ""
            if str(symbol or "").upper().startswith("OPT:"):
                greek_exp = await redis_db.get_json(f"GREEKS:{symbol}") or {}
                trade_expiry = str(greek_exp.get("expiry_date") or greek_exp.get("expiry") or "")
                if not trade_expiry:
                    idx_key = "BANKNIFTY" if "BANKNIFTY" in str(symbol).upper() else "NIFTY"
                    exp_doc = await redis_db.get_json(f"SYSTEM:EXPIRY:{idx_key}") or {}
                    trade_expiry = str(exp_doc.get("expiry_date") or "")

            log_trade(symbol, action, qty, fill_price, int(confidence), reason, trade_pnl, self.mode, updated_fund, trade_expiry)

        if action == "BUY" and order_id is not None and self.mode == "PAPER":
            try:
                is_scalp_entry = str(decision.get("setup") or "").upper().startswith("SCALP_")
                exp_flag = bool(locals().get("is_expiry_dte", False))
                if not exp_flag:
                    exp_flag = await self._is_symbol_expiry_dte(symbol, decision.get("_dte"))
                pos_doc = await redis_db.get_json("PAPER_POSITIONS") or {}
                if symbol in pos_doc:
                    avg_p = float(pos_doc[symbol].get("avg_price") or fill_price or 0.0)
                    st_p_full = await redis_db.get_json("FULL_MARKET_STATE") or {}
                    idx_p = "BANKNIFTY" if "BANKNIFTY" in symbol.upper() else "NIFTY50"
                    atr_p = float((((st_p_full.get("indices") or {}).get(idx_p) or {}).get("short_term") or {}).get("atr_5m_pts") or (45.0 if idx_p == "BANKNIFTY" else 20.0))
                    spot_p = float((st_p_full.get("indices") or {}).get(idx_p, {}).get("ltp") or 0.0)
                    struct_p = float((decision.get("_quant_signal") or {}).get("suggested_index_stop") or 0.0)
                    g_p = await redis_db.get_json(f"GREEKS:{symbol}") or {}
                    init_sl_dist, init_r_p = self.compute_structural_hard_sl_dist(
                        avg_p,
                        abs(float(g_p.get("delta") or 0.6)),
                        atr_p,
                        tight_mode=(exp_flag or is_scalp_entry),
                        structural_index_stop=struct_p,
                        entry_spot=spot_p,
                        exit_profile=validated_sig.get("exit_plan") if isinstance(validated_sig, dict) else None,
                    )
                    init_sl = round(max(1.0, avg_p - init_sl_dist), 2) if avg_p > 0 else None
                    try:
                        ai_sl_val = float(decision.get("stop_loss") or 0.0)
                    except (TypeError, ValueError):
                        ai_sl_val = 0.0
                    vetted_sl = (
                        self.resolve_ai_entry_stop_loss(
                            avg_p,
                            init_sl,
                            ai_sl_val,
                            ai_strike_matched=ai_strike_matched,
                            struct_idx_stop=struct_p,
                        )
                        if init_sl and avg_p > 0
                        else None
                    )
                    ai_sl_applied = vetted_sl is not None
                    if ai_sl_applied:
                        init_sl = vetted_sl
                    eff_init_sl_dist = (
                        round(max(1.0, avg_p - init_sl), 2)
                        if ai_sl_applied and avg_p > 0 and init_sl
                        else init_r_p
                    )
                    pos_doc[symbol]["is_expiry_dte"] = exp_flag
                    pos_doc[symbol]["is_scalp"] = is_scalp_entry
                    pos_doc[symbol]["initial_sl_dist"] = eff_init_sl_dist
                    pos_doc[symbol]["setup"] = str(decision.get("setup") or "")
                    pos_doc[symbol]["entry_spot"] = float((st_p_full.get("indices") or {}).get(idx_p, {}).get("ltp") or 0.0)
                    pos_doc[symbol]["entry_atr_5m"] = atr_p
                    pos_doc[symbol]["structural_index_stop"] = float((decision.get("_quant_signal") or {}).get("suggested_index_stop") or 0.0)
                    if init_sl:
                        pos_doc[symbol]["stop_loss"] = init_sl
                    try:
                        ai_tp_val = float(decision.get("take_profit") or 0.0)
                    except (TypeError, ValueError):
                        ai_tp_val = 0.0
                    if validated_sig is not None and avg_p > 0:
                        pos_doc[symbol].update(self._validated_position_fields(decision, validated_sig, avg_p))
                    else:
                        if ai_sl_applied:
                            pos_doc[symbol]["custom_stop_loss"] = init_sl
                        if ai_strike_matched and avg_p > 0 and ai_tp_val > avg_p * 1.02 and float(pos_doc[symbol].get("structural_index_stop") or 0.0) <= 0:
                            pos_doc[symbol]["take_profit"] = round(ai_tp_val, 2)
                    if symbol in self._entry_rag_contexts:
                        pos_doc[symbol]["entry_rag"] = self._entry_rag_contexts[symbol]
                    await redis_db.set_json("PAPER_POSITIONS", pos_doc)
                    if symbol in self.paper_trader.open_positions:
                        self.paper_trader.open_positions[symbol].update(pos_doc[symbol])
            except Exception as e:
                logger.debug(f"Could not annotate expiry/scalp position metadata: {e}")

        await self.sync_execution_state()
        return order_id is not None

    async def _verified_validated_signal(self, decision: Dict[str, Any], raw_action: str) -> Optional[Dict[str, Any]]:
        """Server-side quant signal backing a validated-playbook entry, or None when the claim does not check out."""
        if not decision.get("validated_playbook") or not bool(getattr(settings, "ORB_AUTO_EXECUTE", False)):
            return None
        setup = str(decision.get("setup") or "").upper()
        if setup not in VALIDATED_PLAYBOOKS:
            return None
        qsig = decision.get("_quant_signal")
        if not isinstance(qsig, dict) or not qsig:
            state_doc = await redis_db.get_json("FULL_MARKET_STATE") or {}
            qsig = state_doc.get("quant_signal") or {}
        plan = qsig.get("exit_plan") if isinstance(qsig.get("exit_plan"), dict) else {}
        side_ok = (raw_action == "ENTER_CALL" and plan.get("side") == "CALL") or (raw_action == "ENTER_PUT" and plan.get("side") == "PUT")
        if (
            bool(qsig.get("validated_playbook"))
            and str(qsig.get("playbook") or "").upper() == setup
            and str(qsig.get("recommended_action") or "").upper() == raw_action
            and side_ok
            and float(plan.get("index_stop") or 0.0) > 0
        ):
            return qsig
        return None

    async def _macro_embargo_veto(self, decision: Dict[str, Any]) -> Optional[str]:
        macro_emb_d = decision.get("_macro_embargo")
        qi = decision.get("_quant_intel")
        if not isinstance(macro_emb_d, dict) or not isinstance(qi, dict):
            state_doc = await redis_db.get_json("FULL_MARKET_STATE") or {}
            if not isinstance(macro_emb_d, dict):
                macro_emb_d = state_doc.get("macro_embargo") or {}
            if not isinstance(qi, dict):
                qi = state_doc.get("quant_intel") or {}
        if bool(qi.get("macro_embargo_active")):
            return str(qi.get("macro_embargo_reason") or "MACRO_EVENT_EMBARGO")
        if bool(macro_emb_d.get("embargo_active")):
            return str(macro_emb_d.get("reason") or "MACRO_EVENT_EMBARGO")
        return None

    @staticmethod
    def _validated_position_fields(decision: Dict[str, Any], validated_sig: Dict[str, Any], entry_price: float) -> Dict[str, Any]:
        plan = dict(validated_sig.get("exit_plan") or {})
        return {
            "exit_profile": plan.get("profile") or ORB_EXIT_PROFILE,
            "setup": str(decision.get("setup") or "").upper(),
            "index_key": plan.get("index_key") or "NIFTY50",
            "orb_side": plan.get("side"),
            "index_stop": plan.get("index_stop"),
            "time_exit": plan.get("time_exit") or ORB_TIME_EXIT_HHMM,
            "stop_loss": disaster_stop_price(entry_price),
        }

    async def _validated_exit_request(
        self,
        symbol: str,
        pos: Dict[str, Any],
        qty: int,
        s_ctx: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """Exit plan of validated-playbook positions: index stop, time exit, disaster premium stop."""
        now = time.time()
        idx_tick = await redis_db.get_json(f"LTP:INDEX:{pos.get('index_key') or 'NIFTY50'}") or {}
        idx_ts = float(idx_tick.get("timestamp") or 0.0)
        if idx_ts > 1e12:
            idx_ts /= 1000.0
        index_ltp = float(idx_tick.get("ltp") or 0.0) if (idx_ts <= 0 or (now - idx_ts) <= 30.0) else 0.0

        avg_price = float(pos.get("avg_price") or 0.0)
        opt_ltp = 0.0
        tick = await self.paper_trader.get_live_quote(symbol)
        if tick:
            t_ts = float(tick.get("timestamp") or 0.0)
            if t_ts > 1e12:
                t_ts /= 1000.0
            if t_ts <= 0 or (now - t_ts) <= 60.0:
                opt_ltp = float(tick.get("ltp") or 0.0)
        if opt_ltp > 0:
            pos["current_ltp"] = opt_ltp
            pos["unrealized_pnl"] = round((opt_ltp - avg_price) * qty, 2)
            pos["highest_price"] = max(float(pos.get("highest_price") or avg_price), opt_ltp)
            pos["lowest_price"] = min(float(pos.get("lowest_price") or avg_price), opt_ltp)

        code = orb_exit_reason(
            side=str(pos.get("orb_side") or ""),
            index_stop=pos.get("index_stop"),
            index_ltp=index_ltp,
            market_time=str(s_ctx.get("market_time") or ""),
            option_ltp=opt_ltp,
            entry_price=avg_price,
            time_exit=str(pos.get("time_exit") or ORB_TIME_EXIT_HHMM),
        )
        if code is None and pos.get("manual_override") and opt_ltp > 0:
            custom_sl = float(pos.get("custom_stop_loss") or 0.0)
            tp_target = float(pos.get("take_profit") or 0.0)
            if custom_sl > 0 and opt_ltp <= custom_sl:
                code = "MANUAL_STOP_LOSS"
            elif tp_target > 0 and opt_ltp >= tp_target:
                code = "MANUAL_TAKE_PROFIT"
        if code is None:
            return None
        logger.warning(
            f"{code} [{self.mode}] {symbol}: index {index_ltp or 'stale'} vs stop {pos.get('index_stop')}, "
            f"option ₹{opt_ltp or 'stale'} (entry ₹{avg_price}) at {s_ctx.get('market_time')}"
        )
        return {
            "action": "SELL",
            "symbol": symbol,
            "qty": abs(qty),
            "confidence": 100,
            "reason": f"{code} ({pos.get('setup') or 'VALIDATED'} exit plan; index {index_ltp or 'n/a'} vs stop {pos.get('index_stop')})",
        }

    async def _check_anti_late_chase(
        self,
        raw_action: str,
        symbol: str,
        decision: Dict[str, Any],
        is_scalp_setup: bool = False,
    ) -> Optional[str]:
        """
        Prevents buying options into exhausted extensions, unconfirmed counter-trend dead-cat bounces,
        gap-fill fades without consensus, or LONG_GAMMA_PIN MaxPain headwinds.
        """
        st = decision.get("_short_term")
        bn_st = decision.get("_bn_short_term")
        qi = decision.get("_quant_intel")
        qsig = decision.get("_quant_signal")
        of = decision.get("_orderflow")
        state_doc = None
        if not isinstance(st, dict) or not st or not isinstance(qi, dict):
            state_doc = await redis_db.get_json("FULL_MARKET_STATE") or {}
            idx_key = "BANKNIFTY" if "BANK" in (symbol + str(decision.get("instrument") or "")).upper() else "NIFTY50"
            if not isinstance(st, dict) or not st:
                st = ((state_doc.get("indices") or {}).get(idx_key) or {}).get("short_term") or {}
            if not isinstance(qi, dict) or not qi:
                qi = state_doc.get("quant_intel") or {}
            if not isinstance(qsig, dict) or not qsig:
                qsig = state_doc.get("quant_signal_banknifty" if idx_key == "BANKNIFTY" else "quant_signal") or {}
            if not isinstance(of, dict) or not of:
                of = state_doc.get("orderflow") or {}
        if not st:
            return None

        sym_u = str(symbol or "").upper()
        act_u = str(raw_action or "").upper()
        is_put = act_u == "ENTER_PUT" or sym_u.endswith("PE")
        is_call = act_u == "ENTER_CALL" or sym_u.endswith("CE")

        # Automated Macro-Event Calendar & Flash-Shock Candle Embargo (RBI MPC, Budget, 3.2*ATR shock bars)
        if isinstance(qi, dict) and bool(qi.get("macro_embargo_active")):
            return str(qi.get("macro_embargo_reason") or "MACRO_EVENT_EMBARGO")
        macro_emb_d = decision.get("_macro_embargo")
        if isinstance(macro_emb_d, dict) and bool(macro_emb_d.get("embargo_active")):
            return str(macro_emb_d.get("reason") or "MACRO_EVENT_EMBARGO")

        # Server-verified NARROW_ORB_TREND_DAY signal (when ORB_AUTO_EXECUTE=false leaves execution to LLM)
        setup_tag_raw = str(decision.get("setup") or "").upper()
        qsig_plan = qsig.get("exit_plan") if isinstance(qsig, dict) and isinstance(qsig.get("exit_plan"), dict) else {}
        validated_orb_llm_ok = (
            setup_tag_raw in VALIDATED_PLAYBOOKS
            and isinstance(qsig, dict)
            and bool(qsig.get("validated_playbook"))
            and str(qsig.get("playbook") or "").upper() == setup_tag_raw
            and str(qsig.get("recommended_action") or "").upper() == act_u
            and float(qsig_plan.get("index_stop") or 0.0) > 0
        )

        mom_5m_signed = float(st.get("momentum_5m_pts") or 0.0)
        mom_15m_signed = float(st.get("momentum_15m_pts") or 0.0)
        mom_5m = abs(mom_5m_signed)
        mom_15m = abs(mom_15m_signed)

        summary = ((decision.get("factor_audit") or {}).get("summary_metrics") or {})
        total_eval = int(summary.get("total_factors_evaluated") or 0)
        net_align = float(summary.get("net_alignment_pct") or 0.0)
        dom_bias = str(summary.get("dominant_bias") or "").upper()
        factor_veto = bool(getattr(settings, "AI_FACTOR_VETO", False))
        entry_conf = float(decision.get("entry_confidence") if decision.get("entry_confidence") is not None else (decision.get("confidence") or 0.0))

        gap_type = str(st.get("gap_type") or qi.get("gap_type") or "")
        orb_state = str(st.get("orb_state") or qi.get("orb_state") or "")
        is_bn = "BANK" in (symbol + str(decision.get("instrument") or "")).upper()
        idx_scale_v = 2.5 if is_bn else 1.0
        qi_opt = {} if is_bn else qi
        if not isinstance(bn_st, dict) or not bn_st:
            bn_st = (((state_doc or {}).get("indices") or {}).get("BANKNIFTY") or {}).get("short_term") or {} if not is_bn else {}
        runway = float(st.get("runway_to_vwap_pts") or 0.0)
        cvd_key = "delta_banknifty_cvd_1m" if is_bn else "delta_nifty_cvd_1m"
        cvd_3m_key = "delta_banknifty_cvd_3m" if is_bn else "delta_nifty_cvd_3m"
        has_cvd = isinstance(of, dict) and (cvd_key in of)
        dcvd_1m = int((of or {}).get(cvd_key) or 0)
        dcvd_3m = (of or {}).get(cvd_3m_key)
        dcvd = int(round(0.55 * dcvd_1m + 0.45 * (float(dcvd_3m) / 3.0))) if dcvd_3m is not None else dcvd_1m
        dir_flow_ok = self.is_verified_directional_flow(
            is_call=is_call,
            is_put=is_put,
            is_bn=is_bn,
            has_cvd=has_cvd,
            dcvd=dcvd,
            of=of,
            qi=(qi_opt or {"smt_divergence": qi.get("smt_divergence"), "hw_momentum_15m_pct": qi.get("hw_momentum_15m_pct")}) if is_bn else qi,
            bn_st=bn_st,
        )

        # Pre-evaluate verified Squeeze & Reversal-Fade flags BEFORE day-anchored scorecard/ORB/EMA gates
        # so confirmed top/bottom reversals & writer-unwind breakouts are NEVER dead-code-blocked!
        atr_st_chk = max(8.0 * idx_scale_v, float(st.get("atr_5m_pts") or (20.0 * idx_scale_v)))
        dist_e9_atr_chk = st.get("dist_from_ema9_atr")
        if dist_e9_atr_chk is None and st.get("ema9_dist_pts") is not None:
            dist_e9_atr_chk = float(st["ema9_dist_pts"]) / atr_st_chk
        squeeze_unwind_ok = self.is_verified_squeeze_breakout(
            is_call=is_call,
            is_put=is_put,
            orb_state=orb_state,
            mom_5m_signed=mom_5m_signed,
            mom_15m_signed=mom_15m_signed,
            dcvd=dcvd,
            has_cvd=has_cvd,
            qi=qi_opt,
            entry_conf=entry_conf,
            net_align=net_align,
            total_eval=total_eval,
            idx_scale_v=idx_scale_v,
            runway=runway,
            factor_veto=factor_veto,
            dist_ema9_atr=float(dist_e9_atr_chk) if dist_e9_atr_chk is not None else None,
        )
        oi_unwind_chk = str((qi_opt or {}).get("oi_unwind_signal") or "").upper()
        seller_trap_chk = str((qi_opt or {}).get("seller_trap_risk") or "LOW").upper()
        squeeze_orb_late_ok = (
            not is_bn
            and not factor_veto
            and seller_trap_chk in ("", "LOW", "NONE")
            and entry_conf >= 92.0
            and dist_e9_atr_chk is not None
            and (
                (
                    is_call
                    and orb_state == "ABOVE_ORB_HIGH"
                    and oi_unwind_chk == "CALL_WRITERS_UNWINDING"
                    and 9.0 <= mom_5m_signed < 52.0
                    and mom_15m_signed >= 15.0
                    and (not has_cvd or dcvd >= 4000)
                    and float(dist_e9_atr_chk) <= 1.65
                    and (float(dist_e9_atr_chk) <= 1.35 or mom_5m_signed >= 18.0)
                )
                or (
                    is_put
                    and orb_state == "BELOW_ORB_LOW"
                    and oi_unwind_chk == "PUT_WRITERS_UNWINDING"
                    and -52.0 < mom_5m_signed <= -9.0
                    and mom_15m_signed <= -15.0
                    and (not has_cvd or dcvd <= -4000)
                    and float(dist_e9_atr_chk) >= -1.65
                    and (float(dist_e9_atr_chk) >= -1.35 or mom_5m_signed <= -18.0)
                )
            )
        )

        rsi_chk = float(st.get("rsi14_5m") if st.get("rsi14_5m") is not None else 50.0)
        adx_chk_pb = float(st.get("adx14_5m") or 0.0) if st.get("adx14_5m") is not None else 0.0
        curl_chk = str(st.get("pullback_curl_signal") or "").upper()
        pullback_curl_chase_ok = False
        if (
            setup_tag_raw == "TREND_PULLBACK_TO_VALUE"
            and dist_e9_atr_chk is not None
            and adx_chk_pb >= 26.0
            and (
                (
                    is_call
                    and orb_state == "ABOVE_ORB_HIGH"
                    and curl_chk == "BULLISH_PULLBACK_CURL"
                    and -0.45 <= float(dist_e9_atr_chk) <= (0.92 if is_bn else 1.32)
                    and rsi_chk < 78.0
                    and mom_5m_signed >= 12.0 * idx_scale_v
                    and mom_15m_signed >= 18.0 * idx_scale_v
                    and (not has_cvd or dcvd >= 1800)
                )
                or (
                    is_put
                    and orb_state == "BELOW_ORB_LOW"
                    and curl_chk == "BEARISH_PULLBACK_CURL"
                    and -(0.92 if is_bn else 1.32) <= float(dist_e9_atr_chk) <= 0.45
                    and rsi_chk > 22.0
                    and mom_5m_signed <= -12.0 * idx_scale_v
                    and mom_15m_signed <= -18.0 * idx_scale_v
                    and (not has_cvd or dcvd <= -1800)
                )
            )
        ):
            spot_pb = (
                float(decision.get("_spot_px") or 0.0)
                or float((decision.get("_short_term") or {}).get("spot") or 0.0)
                or float((((state_doc or {}).get("indices") or {}).get("BANKNIFTY" if is_bn else "NIFTY50") or {}).get("ltp") or 0.0)
            )
            sr_ctx_pb = {
                "prev_ohlc": decision.get("_prev_ohlc") or (state_doc or {}).get("prev_ohlc") or {},
                "multi_day_memory": decision.get("_multi_day_memory") or (state_doc or {}).get("multi_day_memory") or {},
                "session_context": decision.get("_session_ctx") or (state_doc or {}).get("session_context") or {},
                "market_date": (state_doc or {}).get("market_date"),
            }
            if spot_pb > 0 and (sr_ctx_pb["prev_ohlc"] or sr_ctx_pb["multi_day_memory"]):
                sr_lvls_pb = extract_structural_sr_levels(
                    sr_ctx_pb,
                    index_key="BANKNIFTY" if is_bn else "NIFTY50",
                    day_high=float(st.get("day_high") or 0.0),
                    day_low=float(st.get("day_low") or 0.0),
                    spot=spot_pb,
                    short_term=st,
                )
                pullback_curl_chase_ok = (
                    evaluate_structural_sr_runway(
                        raw_action,
                        spot=spot_pb,
                        atr_5m=atr_st_chk,
                        idx_scale=idx_scale_v,
                        sr_levels=sr_lvls_pb,
                        prev_5m_close=st.get("prev_5m_close"),
                        allow_intraday_breakout=can_break_intraday_swing(raw_action, adx_chk_pb, mom_15m_signed, str((qi_opt or {}).get("gamma_regime") or "").upper(), idx_scale_v),
                    )
                    is None
                )
            else:
                pullback_curl_chase_ok = True

        if is_put and bool(st.get("late_put_chase")) and not validated_orb_llm_ok and not squeeze_unwind_ok and not squeeze_orb_late_ok and not pullback_curl_chase_ok:
            return "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION"
        if is_call and bool(st.get("late_call_chase")) and not validated_orb_llm_ok and not squeeze_unwind_ok and not squeeze_orb_late_ok and not pullback_curl_chase_ok:
            return "ANTI_LATE_CHASE:CALL_AT_EXHAUSTION"
        mean_rev_fade_ok = self.is_verified_mean_reversion_fade(
            is_call=is_call,
            is_put=is_put,
            orb_state=orb_state,
            st=st,
            qi=(qi_opt or {"smt_divergence": qi.get("smt_divergence"), "hw_momentum_15m_pct": qi.get("hw_momentum_15m_pct")}) if is_bn else qi,
            mom_5m_signed=mom_5m_signed,
            mom_15m_signed=mom_15m_signed,
            dcvd=dcvd,
            has_cvd=has_cvd,
            idx_scale_v=idx_scale_v,
            qsig=qsig,
        )

        if is_scalp_setup and not mean_rev_fade_ok:
            if st.get("short_term_regime") == "RANGE_CHOP" and mom_5m < 15.0 and mom_15m < 25.0:
                return "SCALP_LOW_VELOCITY"

        # Positive runway >= 35 means spot is >= 35 pts BELOW VWAP (counter-trend for CALL)
        # Negative runway <= -35 means spot is >= 35 pts ABOVE VWAP (counter-trend for PUT)
        is_counter_vwap = (is_call and runway >= 35.0) or (is_put and runway <= -35.0)
        if not mean_rev_fade_ok and (is_scalp_setup or is_counter_vwap) and st.get("momentum_15m_pts") is not None:
            if is_call and (mom_5m_signed < 15.0 or mom_15m_signed < 0.0):
                return "COUNTER_TREND_UNCONFIRMED:CALL_NEG_15M"
            if is_put and (mom_5m_signed > -15.0 or mom_15m_signed > 0.0):
                return "COUNTER_TREND_UNCONFIRMED:PUT_POS_15M"

        # Sniper Velocity Gate: demand aligned 5m & 15m directional impulse (no flat chop or dead-cat drift)
        if st.get("momentum_5m_pts") is not None and st.get("momentum_15m_pts") is not None:
            if is_call and (mom_5m_signed < (5.0 * idx_scale_v) or mom_15m_signed < (15.0 * idx_scale_v)):
                return "SNIPER_WEAK_MOMENTUM:CALL_UNCONFIRMED"
            if is_put and (mom_5m_signed > (-5.0 * idx_scale_v) or mom_15m_signed > (-15.0 * idx_scale_v)):
                return "SNIPER_WEAK_MOMENTUM:PUT_UNCONFIRMED"

        # Institutional Orderflow (1m/3m Futures CVD + multi-pillar flow) confirmation
        if has_cvd and not validated_orb_llm_ok and not dir_flow_ok:
            if is_call:
                return "SNIPER_CVD_UNCONFIRMED:CALL_NEGATIVE_TAPE"
            if is_put:
                return "SNIPER_CVD_UNCONFIRMED:PUT_POSITIVE_TAPE"

        if is_call and gap_type == "GAP_UP_FILLING" and orb_state != "ABOVE_ORB_HIGH":
            if mom_15m_signed < 25.0 or (factor_veto and summary and net_align < 76.0) or dcvd <= 0:
                return "GAP_FILL_HEADWIND:CALL_IN_GAP_FILL"
        if is_put and gap_type == "GAP_DOWN_FILLING" and orb_state != "BELOW_ORB_LOW":
            if mom_15m_signed > -25.0 or (factor_veto and summary and net_align < 76.0) or dcvd >= 0:
                return "GAP_FILL_HEADWIND:PUT_IN_GAP_FILL"

        # Block low-ADX sideways chop unless high-velocity breakout, confirmed V-reversal,
        # verified breakout override, or post-consolidation outside-ORB trend breakdown/breakout confirms
        adx_val = st.get("adx14_5m")
        if adx_val is not None and float(adx_val) < 20.0 and not mean_rev_fade_ok:
            adx_f_val = float(adx_val)
            ema_c_adx = str(st.get("ema_cross_5m") or "").upper()
            mkt_st_adx = str(st.get("market_structure") or "").upper()
            brk_ovr_adx = str((qi_opt or {}).get("breakout_momentum_override") or "").upper()
            v_rev_call = (
                is_call
                and ema_c_adx == "BULLISH"
                and mkt_st_adx in ("HH_HL_UPTREND", "BULLISH_CHOCH")
                and orb_state == "ABOVE_ORB_HIGH"
                and mom_15m_signed >= (40.0 * idx_scale_v)
                and mom_5m_signed >= (10.0 * idx_scale_v)
                and (dcvd >= 2000 or not has_cvd)
            )
            v_rev_put = (
                is_put
                and ema_c_adx == "BEARISH"
                and mkt_st_adx in ("LH_LL_DOWNTREND", "BEARISH_CHOCH")
                and orb_state == "BELOW_ORB_LOW"
                and mom_15m_signed <= (-40.0 * idx_scale_v)
                and mom_5m_signed <= (-10.0 * idx_scale_v)
                and (dcvd <= -2000 or not has_cvd)
            )
            strong_orb = (
                entry_conf >= 92.0
                and abs(mom_5m_signed) >= (30.0 * idx_scale_v)
                and abs(mom_15m_signed) >= (35.0 * idx_scale_v)
                and ((is_call and dcvd >= 2000) or (is_put and dcvd <= -2000) or not has_cvd)
            )
            orb_trend_breakout = (
                adx_f_val >= 15.0
                and entry_conf >= 92.0
                and has_cvd
                and (
                    (
                        is_call
                        and orb_state == "ABOVE_ORB_HIGH"
                        and ema_c_adx == "BULLISH"
                        and mkt_st_adx in ("HH_HL_UPTREND", "BULLISH_CHOCH")
                        and mom_5m_signed >= (12.0 * idx_scale_v)
                        and mom_15m_signed >= (20.0 * idx_scale_v)
                        and runway <= (-20.0 * idx_scale_v)
                        and dcvd >= 2000
                    )
                    or (
                        is_put
                        and orb_state == "BELOW_ORB_LOW"
                        and ema_c_adx == "BEARISH"
                        and mkt_st_adx in ("LH_LL_DOWNTREND", "BEARISH_CHOCH")
                        and mom_5m_signed <= (-12.0 * idx_scale_v)
                        and mom_15m_signed <= (-20.0 * idx_scale_v)
                        and runway >= (20.0 * idx_scale_v)
                        and dcvd <= -2000
                    )
                )
            )
            brk_override_ok = (
                (is_call and brk_ovr_adx == "CALL_BREAKOUT_ADX_WAIVED" and orb_state == "ABOVE_ORB_HIGH")
                or (is_put and brk_ovr_adx == "PUT_BREAKOUT_ADX_WAIVED" and orb_state == "BELOW_ORB_LOW")
            )
            squeeze_adx_std_ok = (
                setup_tag_raw == "SQUEEZE_WRITER_UNWIND"
                and not is_bn
                and not factor_veto
                and seller_trap_chk in ("", "LOW", "NONE")
                and entry_conf >= 92.0
                and (
                    (
                        is_call
                        and (
                            orb_state == "ABOVE_ORB_HIGH"
                            or (orb_state == "INSIDE_ORB" and runway <= -18.0 and mom_15m_signed >= 25.0)
                        )
                        and oi_unwind_chk == "CALL_WRITERS_UNWINDING"
                        and 9.0 <= mom_5m_signed < 52.0
                        and mom_15m_signed >= 15.0
                        and (not has_cvd or dcvd >= 1800)
                    )
                    or (
                        is_put
                        and (
                            orb_state == "BELOW_ORB_LOW"
                            or (orb_state == "INSIDE_ORB" and runway >= 18.0 and mom_15m_signed <= -25.0)
                        )
                        and oi_unwind_chk == "PUT_WRITERS_UNWINDING"
                        and -52.0 < mom_5m_signed <= -9.0
                        and mom_15m_signed <= -15.0
                        and (not has_cvd or dcvd <= -1800)
                    )
                )
            )
            squeeze_impulse_adx_ok = (
                (not has_cvd)
                or (is_call and (dcvd >= 5000 or brk_ovr_adx == "CALL_BREAKOUT_ADX_WAIVED"))
                or (is_put and (dcvd <= -5000 or brk_ovr_adx == "PUT_BREAKOUT_ADX_WAIVED"))
            )
            squeeze_adx_ok = (squeeze_unwind_ok or squeeze_orb_late_ok or squeeze_adx_std_ok) and (
                adx_f_val >= (14.5 if squeeze_impulse_adx_ok else 16.5)
            )
            vwap_trend_adx_ok = (
                setup_tag_raw == "VWAP_ACCEPTANCE_TREND_DRIVE"
                and adx_f_val >= 19.5
                and entry_conf >= 91.0
                and dir_flow_ok
                and (
                    (is_call and orb_state == "ABOVE_ORB_HIGH" and ema_c_adx == "BULLISH" and mom_15m_signed >= (35.0 * idx_scale_v))
                    or (is_put and orb_state == "BELOW_ORB_LOW" and ema_c_adx == "BEARISH" and mom_15m_signed <= (-35.0 * idx_scale_v))
                )
            )
            hhmm_adx_chk = str((decision.get("_session_ctx") or {}).get("market_time") or (state_doc or {}).get("market_time") or "")[:5]
            outside_lunch_chop = True if len(hhmm_adx_chk) < 5 else not ("11:30" <= hhmm_adx_chk < "13:30")
            pullback_hh_hl_trend_ok = (
                setup_tag_raw == "TREND_PULLBACK_TO_VALUE"
                and adx_f_val >= 14.5
                and outside_lunch_chop
                and entry_conf >= 92.0
                and dir_flow_ok
                and (
                    (
                        is_call
                        and orb_state == "ABOVE_ORB_HIGH"
                        and ema_c_adx == "BULLISH"
                        and mkt_st_adx in ("HH_HL_UPTREND", "BULLISH_CHOCH")
                        and runway <= (-20.0 * idx_scale_v)
                    )
                    or (
                        is_put
                        and orb_state == "BELOW_ORB_LOW"
                        and ema_c_adx == "BEARISH"
                        and mkt_st_adx in ("LH_LL_DOWNTREND", "BEARISH_CHOCH")
                        and runway >= (20.0 * idx_scale_v)
                    )
                )
            )
            if not (strong_orb or v_rev_call or v_rev_put or orb_trend_breakout or brk_override_ok or squeeze_adx_ok or vwap_trend_adx_ok or pullback_hh_hl_trend_ok):
                return "LOW_TREND_ADX:CHOP_GUARD"

        # Sniper Institutional ORB Gate: block entries inside stale morning Opening Range chop
        # UNLESS a post-10:15 consolidation expansion breakout OR wide-OR trend drive confirms!
        setup_u = str(decision.get("setup") or "").upper()
        or_width_v = float(st.get("or_width_pts") or 0.0)
        hhmm_chk = str((decision.get("_session_ctx") or {}).get("market_time") or (state_doc or {}).get("market_time") or "")[:5]
        post_ib = (hhmm_chk >= "10:15") if len(hhmm_chk) == 5 else False
        consol_break_ok = (
            setup_u in ("CONSOLIDATION_EXPANSION_BREAKOUT", "VWAP_ACCEPTANCE_TREND_DRIVE")
            or bool(st.get("consolidation_breakout"))
            or bool(st.get("neutral_box_breakout"))
            or (
                post_ib
                and or_width_v >= (85.0 * idx_scale_v)
                and (adx_val is None or float(adx_val) >= 18.0)
                and ((is_call and mom_15m_signed >= 18.0 * idx_scale_v and mom_5m_signed >= 8.0 * idx_scale_v) or (is_put and mom_15m_signed <= -18.0 * idx_scale_v and mom_5m_signed <= -8.0 * idx_scale_v))
                and ((is_call and dcvd >= 1500) or (is_put and dcvd <= -1500) or not has_cvd)
            )
        )
        if orb_state == "INSIDE_ORB" and not consol_break_ok and not mean_rev_fade_ok and not squeeze_unwind_ok:
            strong_inside_impulse = (
                entry_conf >= 92.0
                and abs(mom_5m_signed) >= (25.0 * idx_scale_v)
                and abs(mom_15m_signed) >= (30.0 * idx_scale_v)
                and ((is_call and dcvd >= 2500) or (is_put and dcvd <= -2500) or not has_cvd)
            )
            if not strong_inside_impulse:
                return "ORB_INSIDE_CHOP_GUARD:WAIT_RANGE_BREAK"

        # Anti-Climax-Spike Chase: block chasing vertical >=55-pt 5m climax spikes (wait for pullback; waived for narrow ORB breakouts)
        if abs(mom_5m_signed) >= (55.0 * idx_scale_v) and not validated_orb_llm_ok:
            return "SNIPER_SPIKE_CHASE:WAIT_PULLBACK"

        # Block option buying into Seller Pin/Wall Defense traps unless ADX >= 24 + explosive impulse or verified reversal confirms
        gamma_reg = str(qi_opt.get("gamma_regime") or "")
        pin_risk = str(qi_opt.get("pin_risk") or "")
        mp_dist = float(qi_opt.get("max_pain_dist_pts") or 0.0)
        oi_bias = str(qi_opt.get("oi_flow_bias") or "")
        seller_trap = str(qi_opt.get("seller_trap_risk") or "")
        adx_ok_break = adx_val is None or float(adx_val) >= 24.0
        strong_seller_override = (
            entry_conf >= 92.0
            and adx_ok_break
            and ((is_call and mom_5m_signed >= 30.0 * idx_scale_v) or (is_put and mom_5m_signed <= -30.0 * idx_scale_v))
        )
        if gamma_reg == "LONG_GAMMA_PIN" and oi_bias == "STRADDLE_WRITING_PIN" and not strong_seller_override and not mean_rev_fade_ok:
            return "SELLER_WALL_TRAP:STRADDLE_PIN"
        if ((is_put and seller_trap == "HIGH_PUT_WRITER_FLOOR") or (is_call and seller_trap == "HIGH_CALL_WRITER_CAP")) and not strong_seller_override:
            return "SELLER_WALL_TRAP:WRITER_DEFENSE"
        if gamma_reg == "LONG_GAMMA_PIN" and pin_risk in ("MODERATE", "HIGH") and not mean_rev_fade_ok:
            opposing_pin = (is_call and mp_dist > 10.0) or (is_put and mp_dist < -10.0)
            strong_breakout = entry_conf >= 92.0 and ((is_call and orb_state == "ABOVE_ORB_HIGH" and mom_15m_signed >= 35.0) or (is_put and orb_state == "BELOW_ORB_LOW" and mom_15m_signed <= -35.0))
            if opposing_pin and not strong_breakout:
                return "GAMMA_PIN_HEADWIND:AGAINST_MAXPAIN"

        # Strict 32-Factor Alignment & Bias Guard when full scorecard evaluated (AI_FACTOR_VETO only)
        # (Waived cleanly for verified top/bottom reversals whose real-time 5m/15m microstructure flipped ahead of yesterday-anchored day_change!)
        if factor_veto and total_eval >= 16 and not mean_rev_fade_ok:
            if net_align < 74.0:
                return "SNIPER_LOW_ALIGNMENT"
            if is_call and dom_bias != "BULLISH":
                return "SCORECARD_BIAS_CONFLICT:NOT_BULLISH"
            if is_put and dom_bias != "BEARISH":
                return "SCORECARD_BIAS_CONFLICT:NOT_BEARISH"
        elif factor_veto and summary and entry_conf < 90.0 and not mean_rev_fade_ok:
            if is_call and dom_bias == "BEARISH" and mom_15m_signed < 35.0:
                return "SCORECARD_BIAS_CONFLICT:BEARISH_DOMINANT"
            if is_put and dom_bias == "BULLISH" and mom_15m_signed > -35.0:
                return "SCORECARD_BIAS_CONFLICT:BULLISH_DOMINANT"

        # VIX-Crush / IV-Deflation Vega Guard & High-VIX VWAP-Magnet Chop Shield
        vix_chg_raw = decision.get("_vix_chg_pct")
        vix_ltp_raw = decision.get("_vix_ltp")
        if vix_chg_raw is None or vix_ltp_raw is None:
            st_doc_ref = state_doc if "state_doc" in locals() and isinstance(state_doc, dict) else await redis_db.get_json("FULL_MARKET_STATE") or {}
            vix_doc_st = (st_doc_ref.get("indices") or {}).get("INDIAVIX") or {}
            if vix_chg_raw is None:
                vix_chg_raw = vix_doc_st.get("pct_change")
            if vix_ltp_raw is None:
                vix_ltp_raw = vix_doc_st.get("ltp")
            if vix_chg_raw is None or vix_ltp_raw is None:
                vix_tick_ref = await redis_db.get_json("LTP:INDEX:INDIAVIX") or {}
                if vix_chg_raw is None:
                    vix_chg_raw = vix_tick_ref.get("pct_change")
                if vix_ltp_raw is None:
                    vix_ltp_raw = vix_tick_ref.get("ltp")
        vix_chg_pct = float(vix_chg_raw or 0.0)
        vix_ltp_f = float(vix_ltp_raw or 0.0)
        shield_veto = self.evaluate_high_precision_entry_shields(
            is_call=is_call,
            is_put=is_put,
            orb_state=orb_state,
            mom_5m_signed=mom_5m_signed,
            mom_15m_signed=mom_15m_signed,
            dcvd=dcvd,
            has_cvd=has_cvd,
            adx_val=adx_val,
            vix_chg_pct=vix_chg_pct,
            vix_ltp=vix_ltp_f,
            runway_to_vwap=st.get("runway_to_vwap_pts"),
            idx_scale_v=idx_scale_v,
            squeeze_ok=squeeze_unwind_ok,
            counter_orb_reversion_ok=mean_rev_fade_ok,
        )
        if shield_veto:
            return shield_veto

        # Episode 8/9 IV-vs-RV Overpriced Crush & High-Var Whipsaw Volatility-Drag Guards
        vol_reg_chk = str((qi_opt or {}).get("vol_regime") or "").upper()
        if (
            vol_reg_chk == "OVERPRICED_IV_CRUSH"
            and not squeeze_unwind_ok
            and not mean_rev_fade_ok
            and not validated_orb_llm_ok
            and abs(mom_5m_signed) < (28.0 * idx_scale_v)
        ):
            return "IV_CRUSH_OVERPRICED_ENTRY:WAIT_DEF"
        if (
            vol_reg_chk == "HIGH_VAR_WHIPSAW_DRAG"
            and not squeeze_unwind_ok
            and not mean_rev_fade_ok
            and not validated_orb_llm_ok
        ):
            return "VOL_DRAG_WHIPSAW_CHOP:WAIT_DRIFT"

        if validated_orb_llm_ok:
            return None

        idx_sr_k = "BANKNIFTY" if is_bn else "NIFTY50"
        ema9_v = st.get("ema9_5m")
        ema9_d_v = st.get("ema9_dist_pts")
        spot_sr = (
            float(decision.get("_spot_px") or 0.0)
            or float((decision.get("_short_term") or {}).get("spot") or 0.0)
            or float((((state_doc or {}).get("indices") or {}).get(idx_sr_k) or {}).get("ltp") or 0.0)
            or ((float(ema9_v) + float(ema9_d_v)) if (ema9_v is not None and ema9_d_v is not None) else 0.0)
        )
        sr_state_ctx = {
            "prev_ohlc": decision.get("_prev_ohlc") or (state_doc or {}).get("prev_ohlc") or {},
            "multi_day_memory": decision.get("_multi_day_memory") or (state_doc or {}).get("multi_day_memory") or {},
            "session_context": decision.get("_session_ctx") or (state_doc or {}).get("session_context") or {},
            "market_date": (state_doc or {}).get("market_date"),
        }
        if spot_sr > 0 and (sr_state_ctx["prev_ohlc"] or sr_state_ctx["multi_day_memory"]):
            sr_lvls_chk = extract_structural_sr_levels(
                sr_state_ctx,
                index_key=idx_sr_k,
                day_high=float(st.get("day_high") or 0.0),
                day_low=float(st.get("day_low") or 0.0),
                spot=spot_sr,
                short_term=st,
            )
            gamma_reg_chk = str((qi_opt or {}).get("gamma_regime") or "").upper()
            sr_veto = evaluate_structural_sr_runway(
                raw_action,
                spot=spot_sr,
                atr_5m=atr_st_chk,
                idx_scale=idx_scale_v,
                sr_levels=sr_lvls_chk,
                prev_5m_close=st.get("prev_5m_close"),
                allow_intraday_breakout=can_break_intraday_swing(raw_action, adx_val, mom_15m_signed, gamma_reg_chk, idx_scale_v),
            )
            if sr_veto:
                return sr_veto

        is_rev_setup_tag = setup_tag_raw in ("FAILED_AUCTION_REVERSAL", "REVERSAL_TOP_FADE_PUT", "REVERSAL_BOTTOM_FADE_CALL")
        if not mean_rev_fade_ok and not is_rev_setup_tag:
            env_veto = evaluate_iv_envelope_exhaustion(
                raw_action,
                spot=spot_sr,
                envelope_pos=str((qi_opt or {}).get("envelope_position") or ""),
                session_upper=float((qi_opt or {}).get("session_upper") or 0.0),
                session_lower=float((qi_opt or {}).get("session_lower") or 0.0),
                adx_val=adx_val,
                mom_5m_signed=mom_5m_signed,
                mom_15m_signed=mom_15m_signed,
                dcvd=dcvd,
                has_cvd=has_cvd,
                oi_unwind=oi_unwind_chk,
                iv_to_rv=(qi_opt or {}).get("iv_to_rv_ratio"),
                playbook=setup_tag_raw,
                idx_scale=idx_scale_v,
                is_bn=is_bn,
            )
            if env_veto:
                return env_veto

        return self.evaluate_extended_trend_and_flow_guards(
            is_call=is_call,
            is_put=is_put,
            st=st,
            qi=qi,
            mom_5m_signed=mom_5m_signed,
            mom_15m_signed=mom_15m_signed,
            dcvd=dcvd,
            has_cvd=has_cvd,
            squeeze_unwind_ok=squeeze_unwind_ok,
            mean_rev_fade_ok=mean_rev_fade_ok,
            idx_scale_v=idx_scale_v,
            pullback_curl_chase_ok=pullback_curl_chase_ok,
        )

    @staticmethod
    def select_optimal_itm_symbol(
        spot_px: float,
        opt_side: str,
        chain: Optional[Dict[str, Any]] = None,
        idx_key: str = "NIFTY",
        avail_capital: Optional[float] = None,
        base_lot: int = 65,
        max_spread_pts: float = 8.0,
        prefer_convexity: bool = False,
    ) -> Optional[str]:
        """Deterministic Deep ITM (or 1-step ITM convexity in SHORT_GAMMA_ACCELERATOR with fair/cheap IV) contract selector."""
        if spot_px <= 0 or opt_side not in ("CE", "PE"):
            return None
        idx_norm = "BANKNIFTY" if "BANK" in str(idx_key or "").upper() else "NIFTY"
        step = 100 if idx_norm == "BANKNIFTY" else 50
        if opt_side == "CE":
            itm1 = int(spot_px // step) * step
            if (spot_px - itm1) < (step * 0.5):
                itm1 -= step
            itm2 = itm1 - step
        else:
            itm1 = int(-(-spot_px // step)) * step
            if (itm1 - spot_px) < (step * 0.5):
                itm1 += step
            itm2 = itm1 + step

        order = (itm1, itm2) if prefer_convexity else (itm2, itm1)
        if isinstance(chain, dict) and chain:
            for s_cand in order:
                c_key = f"{s_cand}{opt_side}"
                q = chain.get(c_key) or {}
                ltp = float(q.get("ltp") or 0.0)
                bid = float(q.get("bid") or 0.0)
                ask = float(q.get("ask") or 0.0)
                eff_px = ask if ask > 0 else ltp
                if eff_px <= 0:
                    continue
                if RiskManager.is_spread_too_wide(bid, ask, max_pts=max_spread_pts):
                    continue
                if avail_capital is not None and avail_capital > 0 and (eff_px * base_lot) > avail_capital:
                    continue
                return f"OPT:{idx_norm}:{s_cand}{opt_side}"
        fallback_k = itm1 if prefer_convexity else itm2
        return f"OPT:{idx_norm}:{fallback_k}{opt_side}"

    async def _is_symbol_expiry_dte(self, symbol: str, explicit_dte: Any = None) -> bool:
        """Checks if an option symbol is on its expiry day (DTE < 0.6)."""
        try:
            if explicit_dte is not None:
                return float(explicit_dte) < 0.6
            idx_key = "BANKNIFTY" if "BANKNIFTY" in str(symbol or "").upper() else "NIFTY"
            exp_doc = await redis_db.get_json(f"SYSTEM:EXPIRY:{idx_key}") or {}
            exp_str = str(exp_doc.get("expiry_date") or "").strip()
            if not exp_str:
                return False
            from data_ingestion.greeks_engine import GreeksEngine

            dte = GreeksEngine().compute_dte_from_date(exp_str)
            return float(dte) < 0.6
        except Exception:
            return False

    async def _enforce_itm_strike_selection(
        self,
        symbol: str,
        raw_action: str,
        decision: Dict[str, Any],
        avail_capital: Optional[float] = None,
        base_lot: int = 65,
    ) -> tuple[str, bool, bool]:
        """
        Upgrades ATM/OTM option entries to Deep ITM (1-2 strikes ITM, Target Delta ~0.60-0.75) across ALL days
        and BOTH PAPER & LIVE modes, subject to liquidity and capital constraints. Returns (symbol, is_expiry, otm_blocked).
        """
        sym_u = str(symbol or "").upper()
        is_expiry = await self._is_symbol_expiry_dte(sym_u, decision.get("_dte"))
        if not sym_u.startswith("OPT:") or not (sym_u.endswith("CE") or sym_u.endswith("PE")):
            return symbol, is_expiry, False

        parts = sym_u.split(":")
        if len(parts) != 3:
            return symbol, is_expiry, False
        idx_key = parts[1]
        opt_side = parts[2][-2:]
        try:
            strike = int(parts[2][:-2])
        except ValueError:
            return symbol, is_expiry, False

        step = 100 if idx_key == "BANKNIFTY" else 50
        spot_key = "LTP:INDEX:NIFTYBANK" if idx_key == "BANKNIFTY" else "LTP:INDEX:NIFTY50"
        spot_tick = await redis_db.get_json(spot_key) or {}
        spot_px = float(spot_tick.get("ltp") or 0.0)
        if spot_px <= 0:
            return symbol, is_expiry, False

        intrinsic = (spot_px - strike) if opt_side == "CE" else (strike - spot_px)
        req_tick = await self.paper_trader.get_live_quote(sym_u)
        req_px = float((req_tick or {}).get("ask") or (req_tick or {}).get("ltp") or 0.0)

        # Already Deep ITM (1.5-3.5 steps intrinsic) with valid liquid quote
        if (step * 1.5) <= intrinsic <= (step * 3.5) and req_px > 0:
            if avail_capital is None or (req_px * base_lot) <= avail_capital:
                return symbol, is_expiry, False

        if opt_side == "CE":
            itm1 = int(spot_px // step) * step
            if (spot_px - itm1) < (step * 0.5):
                itm1 -= step
            itm2 = itm1 - step
        else:
            itm1 = int(-(-spot_px // step)) * step
            if (itm1 - spot_px) < (step * 0.5):
                itm1 += step
            itm2 = itm1 + step

        qi_itm = decision.get("_quant_intel") if isinstance(decision.get("_quant_intel"), dict) else {}
        iv_rv_itm = qi_itm.get("iv_to_rv_ratio")
        is_rev_itm = (
            str(decision.get("setup") or "").upper() in ("FAILED_AUCTION_REVERSAL", "REVERSAL_TOP_FADE_PUT", "REVERSAL_BOTTOM_FADE_CALL")
            or bool((decision.get("_quant_signal") or {}).get("is_reversal_play"))
        )
        prefer_convexity = (
            idx_key == "NIFTY"
            and (
                is_rev_itm
                or (
                    not is_expiry
                    and str(qi_itm.get("gamma_regime") or "").upper() == "SHORT_GAMMA_ACCELERATOR"
                    and iv_rv_itm is not None
                    and float(iv_rv_itm) <= 1.05
                )
            )
        )
        ordered_cands = []
        cand_pair = (itm1, itm2) if prefer_convexity else (itm2, itm1)
        for s_cand in cand_pair:
            c_sym = f"OPT:{idx_key}:{s_cand}{opt_side}"
            if c_sym not in ordered_cands:
                ordered_cands.append(c_sym)

        any_itm_quoted = False
        chosen = None
        for c_sym in ordered_cands:
            t_q = await self.paper_trader.get_live_quote(c_sym)
            if not t_q:
                continue
            c_ltp = float(t_q.get("ltp") or 0.0)
            c_ask = float(t_q.get("ask") or 0.0)
            c_bid = float(t_q.get("bid") or 0.0)
            eff_px = c_ask if c_ask > 0 else c_ltp
            if eff_px <= 0:
                continue
            any_itm_quoted = True
            if self.is_spread_too_wide(c_bid, c_ask, max_pts=self.max_entry_spread_pts):
                continue
            if avail_capital is not None and avail_capital > 0 and (eff_px * base_lot) > avail_capital:
                continue
            chosen = c_sym
            break

        if chosen:
            if chosen != sym_u:
                logger.info(f"Deep ITM Engine [{self.mode}]: Upgraded {symbol} -> ITM {chosen} (spot={spot_px:.1f})")
                decision["symbol"] = chosen
            return chosen, is_expiry, False

        is_otm = (opt_side == "CE" and strike > spot_px) or (opt_side == "PE" and strike < spot_px)
        if is_otm and any_itm_quoted:
            return symbol, is_expiry, True
        return symbol, is_expiry, False

    async def _maybe_upgrade_expiry_itm(
        self,
        symbol: str,
        raw_action: str,
        decision: Dict[str, Any],
    ) -> tuple[str, bool]:
        """Backward-compatible wrapper delegating to unconditional ITM strike selection."""
        chosen, is_expiry, _ = await self._enforce_itm_strike_selection(symbol, raw_action, decision)
        return chosen, is_expiry

    async def _capture_entry_rag_context(
        self,
        raw_action: str,
        decision: Dict[str, Any],
        symbol: str,
    ) -> Optional[Dict[str, Any]]:
        """Snapshots the exact ENTRY-time microstructure vector so RAG never learns from post-exit hindsight states."""
        try:
            from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG

            state_dict = await redis_db.get_json("FULL_MARKET_STATE") or {}
            vec = (
                QuantEpisodicMemoryRAG().extract_microstructure_vector(state_dict).tolist()
                if state_dict
                else None
            )
            setup_v = str(decision.get("setup") or "")
            idx_k = "BANKNIFTY" if "BANKNIFTY" in str(symbol or "").upper() else "NIFTY50"
            entry_spot = float(((state_dict.get("indices") or {}).get(idx_k) or {}).get("ltp") or 0.0) if state_dict else 0.0
            return {
                "entry_vector": vec,
                "entry_action": str(raw_action or ""),
                "setup_tag": setup_v,
                "symbol": str(symbol or ""),
                "regime_cluster": QuantEpisodicMemoryRAG.compute_regime_cluster(state_dict, setup_tag=setup_v, trade_dir=raw_action),
                "entry_spot": entry_spot,
                "entry_time": time.time(),
            }
        except Exception as e:
            logger.debug(f"Could not capture entry RAG context: {e}")
            return None

    async def _record_closed_episode(
        self,
        action: str,
        pnl: float,
        lesson: str,
        symbol: str = "",
        entry_ctx: Optional[Dict[str, Any]] = None,
        pos_meta: Optional[Dict[str, Any]] = None,
    ):
        """Records completed trade outcomes into Quant RAG SQLite vector memory using true ENTRY vector & MFE/MAE."""
        try:
            from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG

            state_dict = await redis_db.get_json("FULL_MARKET_STATE") or {}
            ctx = entry_ctx or {}
            pm = pos_meta or {}
            entry_vec = ctx.get("entry_vector")
            setup_tag = str(ctx.get("setup_tag") or pm.get("setup") or "")
            entry_action = str(ctx.get("entry_action") or action)
            hold_secs = (
                max(0.0, time.time() - float(ctx["entry_time"]))
                if ctx.get("entry_time")
                else 0.0
            )
            avg_p = float(pm.get("avg_price") or pm.get("entry_price") or 0.0)
            exit_p = float(pm.get("exit_price") or pm.get("current_ltp") or 0.0)
            hi_p = float(pm.get("highest_price") or avg_p or 0.0)
            lo_p = float(pm.get("lowest_price") or avg_p or 0.0)
            mfe_pts = round(max(0.0, hi_p - avg_p), 2) if avg_p > 0 else 0.0
            mae_pts = round(max(0.0, avg_p - lo_p), 2) if (avg_p > 0 and lo_p > 0) else 0.0
            idx_k = "BANKNIFTY" if "BANKNIFTY" in str(symbol or "").upper() else "NIFTY50"
            entry_spot = float(ctx.get("entry_spot") or pm.get("entry_spot") or 0.0)
            exit_spot = float(((state_dict.get("indices") or {}).get(idx_k) or {}).get("ltp") or 0.0) if state_dict else 0.0
            regime_cluster = str(ctx.get("regime_cluster") or "")

            if state_dict or entry_vec:
                QuantEpisodicMemoryRAG().record_episode_outcome(
                    state_dict,
                    entry_action,
                    pnl,
                    lesson[:220],
                    symbol=symbol,
                    entry_vector=entry_vec,
                    setup_tag=setup_tag,
                    hold_seconds=hold_secs,
                    entry_price=avg_p,
                    exit_price=exit_p,
                    mfe_pts=mfe_pts,
                    mae_pts=mae_pts,
                    entry_spot=entry_spot,
                    exit_spot=exit_spot,
                    regime_cluster=regime_cluster,
                )
        except Exception as e:
            logger.debug(f"Could not record closed episode: {e}")

    async def _maybe_square_off_live_eod(self, session_ctx: Dict[str, Any]) -> bool:
        """Closes open LIVE MIS positions once per trading day when SQUARE_OFF_ONLY (15:15+ IST) begins."""
        if self.mode != "LIVE" or not self.enforce_market_hours:
            return False
        if not session_ctx.get("square_off_window"):
            return False
        trade_date = str(session_ctx.get("trade_date") or "")
        if not trade_date or self._live_eod_squared_off_date == trade_date:
            return False

        self._live_eod_squared_off_date = trade_date
        logger.warning(
            f"LIVE EOD AUTO SQUARE-OFF ({session_ctx.get('market_time')}): Closing engine positions on Groww before 15:20 broker RMS cutoff."
        )
        await self._close_owned_live_positions()
        await self.sync_execution_state()
        return True

    async def _evaluate_position_risk_rules(
        self,
        positions: Dict[str, Any],
        s_ctx: Dict[str, Any],
    ) -> Optional[Dict[str, Any]]:
        """
        Shared 1-second risk evaluator for BOTH PAPER and LIVE positions:
        0. 15:15+ IST EOD MIS Square-Off
        1. ATR/Delta-scaled or Custom Hard Stop Loss
        2. Fixed Take-Profit Target Exit (`take_profit`) + Partial Target Scale-Out (when qty >= 2 lots)
        3. Dynamic Monotonic Trailing Stop Loss + Breakeven guard after Partial TP
        4. Theta Stagnation Protection (>15m flat range)
        """
        full_state = await redis_db.get_json("FULL_MARKET_STATE") or {}
        lot_n_raw = await redis_db.redis.get("SYSTEM:LOT:NIFTY")
        lot_b_raw = await redis_db.redis.get("SYSTEM:LOT:BANKNIFTY")
        lot_n = int(lot_n_raw) if lot_n_raw else 65
        lot_b = int(lot_b_raw) if lot_b_raw else 30

        for symbol, pos in list(positions.items()):
            qty = int(pos.get("net_qty", 0) or 0)
            if qty == 0:
                positions.pop(symbol, None)
                continue

            spread_role = str(pos.get("spread_role") or "")
            if spread_role == "HEDGE_WING":
                # Never liquidate a spread's protective wing independently while its paired short leg is open
                paired_s = str(pos.get("paired_symbol") or "")
                if paired_s and int((positions.get(paired_s) or {}).get("net_qty") or 0) < 0:
                    w_tick = await self.paper_trader.get_live_quote(symbol)
                    w_ltp = float((w_tick or {}).get("ltp") or pos.get("current_ltp") or pos.get("avg_price") or 0.0)
                    if w_ltp > 0:
                        pos["current_ltp"] = w_ltp
                        pos["unrealized_pnl"] = round((w_ltp - float(pos.get("avg_price") or 0.0)) * qty, 2)
                    continue

            if spread_role == "SHORT_LEG" and qty < 0:
                wing_sym = str(pos.get("paired_symbol") or "")
                wing_pos = positions.get(wing_sym) or {}
                s_tick = await self.paper_trader.get_live_quote(symbol)
                w_tick = await self.paper_trader.get_live_quote(wing_sym) if wing_sym else None
                s_ltp = float((s_tick or {}).get("ltp") or pos.get("current_ltp") or pos.get("avg_price") or 0.0)
                w_ltp = float((w_tick or {}).get("ltp") or wing_pos.get("current_ltp") or wing_pos.get("avg_price") or 0.0)
                s_avg = float(pos.get("avg_price") or 0.0)
                w_avg = float(wing_pos.get("avg_price") or 0.0)
                s_pnl = (s_avg - s_ltp) * abs(qty) if (s_avg > 0 and s_ltp > 0) else 0.0
                w_pnl = (w_ltp - w_avg) * abs(int(wing_pos.get("net_qty") or abs(qty))) if (w_avg > 0 and w_ltp > 0) else 0.0
                combined_sp_pnl = round(s_pnl + w_pnl, 2)
                if s_ltp > 0:
                    pos["current_ltp"] = s_ltp
                    pos["unrealized_pnl"] = round(s_pnl, 2)
                max_sp_loss = float(pos.get("spread_max_loss_inr") or getattr(settings, "SPREAD_MAX_LOSS_INR", 1800.0) or 1800.0)
                if (self.enforce_market_hours and s_ctx.get("square_off_window")) or combined_sp_pnl <= -max_sp_loss:
                    logger.warning(f"HEDGED SPREAD EXIT [{self.mode}] {symbol}/{wing_sym}: net_pnl=₹{combined_sp_pnl:.2f} (limit -₹{max_sp_loss:.0f})")
                    return {
                        "action": "CLOSE_SPREAD",
                        "symbol": symbol,
                        "hedge_symbol": wing_sym,
                        "qty": abs(qty),
                        "confidence": 100,
                        "reason": (
                            f"Spread EOD Auto Square-Off ({s_ctx.get('market_time')} IST)"
                            if s_ctx.get("square_off_window")
                            else f"Hedged Spread Max Loss Stop Hit (₹{combined_sp_pnl:.0f} <= -₹{max_sp_loss:.0f})"
                        ),
                    }
                continue

            side = "SELL" if qty > 0 else "BUY"
            if self.enforce_market_hours and s_ctx.get("square_off_window"):
                logger.warning(
                    f"EOD SQUARE-OFF WINDOW ({s_ctx.get('market_time')}): Closing {symbol} ahead of broker RMS cutoff."
                )
                return {
                    "action": side,
                    "symbol": symbol,
                    "qty": abs(qty),
                    "confidence": 100,
                    "reason": f"EOD Auto Square-Off at 15:15+ ({s_ctx.get('market_time')} IST)",
                }

            avg_price = float(pos.get("avg_price", 0.0) or 0.0)
            if avg_price <= 0:
                continue

            if pos.get("exit_profile") == ORB_EXIT_PROFILE and qty > 0:
                exit_req = await self._validated_exit_request(symbol, pos, qty, s_ctx)
                if exit_req:
                    return exit_req
                continue

            tick = await self.paper_trader.get_live_quote(symbol)
            if not tick:
                continue

            # Guard against evaluating SL/TSL on frozen/stale cached option ticks
            tick_ts = float(tick.get("timestamp") or 0.0)
            if tick_ts > 1e12:
                tick_ts /= 1000.0
            if tick_ts > 0 and (time.time() - tick_ts) > 60.0 and s_ctx.get("is_market_open"):
                if (time.time() - self._stale_quote_warn_ts.get(symbol, 0.0)) >= 15.0:
                    self._stale_quote_warn_ts[symbol] = time.time()
                    logger.warning(
                        f"Stale quote for open {self.mode} position {symbol} ({int(time.time() - tick_ts)}s old) — holding SL checks for fresh tick."
                    )
                continue

            ltp = float(tick.get("ltp", 0.0) or 0.0)
            if ltp <= 0:
                continue

            pos["current_ltp"] = ltp
            pos["unrealized_pnl"] = round((ltp - avg_price) * qty, 2)
            pos.setdefault("highest_price", avg_price)
            pos.setdefault("lowest_price", avg_price)
            pos.setdefault("entry_time", time.time())
            pos.setdefault("last_high_ts", float(pos.get("entry_time") or time.time()))

            if ltp > pos["highest_price"]:
                pos["highest_price"] = ltp
                pos["last_high_ts"] = time.time()
            if ltp < pos["lowest_price"]:
                pos["lowest_price"] = ltp

            hold_time = time.time() - float(pos["entry_time"])
            idle_since_peak_sec = max(0.0, time.time() - float(pos.get("last_high_ts") or pos["entry_time"]))
            is_bank = "BANKNIFTY" in symbol.upper()
            base_lot = lot_b if is_bank else lot_n
            idx_key = "BANKNIFTY" if is_bank else "NIFTY50"
            st_block = ((full_state.get("indices") or {}).get(idx_key) or {}).get("short_term") or {}
            atr_5m = float(st_block.get("atr_5m_pts") or (45.0 if is_bank else 20.0))

            greek_doc = await redis_db.get_json(f"GREEKS:{symbol}") or {}
            opt_delta = abs(float(greek_doc.get("delta") or 0.5))

            if qty > 0:
                tight_mode = bool(pos.get("is_expiry_dte") or pos.get("is_scalp"))
                if not tight_mode:
                    tight_mode = await self._is_symbol_expiry_dte(symbol)

                struct_idx_stop = float(pos.get("structural_index_stop") or 0.0)
                sl_dist, base_r_dist = self.compute_structural_hard_sl_dist(
                    avg_price,
                    opt_delta,
                    atr_5m,
                    tight_mode=tight_mode,
                    structural_index_stop=struct_idx_stop,
                    entry_spot=float(pos.get("entry_spot") or 0.0),
                    exit_profile=pos.get("exit_profile"),
                )
                init_r_raw = float(pos.get("initial_sl_dist") or base_r_dist)
                init_r_dist = min(init_r_raw, base_r_dist) if (struct_idx_stop > 0 and pos.get("initial_sl_dist") is None) else init_r_raw
                tsl_trigger_pts, tsl_trail_pts = self.compute_dynamic_tsl_params(
                    avg_price, opt_delta, atr_5m, tight_mode=tight_mode
                )

                custom_sl = float(pos.get("custom_stop_loss") or 0.0)
                hard_sl = round(custom_sl, 2) if custom_sl > 0 else round(max(1.0, avg_price - sl_dist), 2)
                be_fee_pad = 6.5 if is_bank else 6.0
                be_floor = round(avg_price + be_fee_pad, 2)
                if pos.get("partial_tp_taken") and custom_sl <= 0:
                    hard_sl = max(hard_sl, be_floor)

                profit_pts = float(pos["highest_price"]) - avg_price
                ema9_hold_runner = False
                if full_state and st_block:
                    idx_q_run = (full_state.get("indices") or {}).get(idx_key) or {}
                    sp_run = float(idx_q_run.get("ltp") or 0.0)
                    e9_run = st_block.get("ema9_5m")
                    sc_run = 2.5 if is_bank else 1.0
                    sym_u_run = symbol.upper()
                    if sp_run > 0 and e9_run is not None:
                        e9_f = float(e9_run)
                        if sym_u_run.endswith("CE") and sp_run >= (e9_f + 3.0 * sc_run):
                            ema9_hold_runner = True
                        elif sym_u_run.endswith("PE") and sp_run <= (e9_f - 3.0 * sc_run):
                            ema9_hold_runner = True

                # Index-split Stage-1 Breakeven Cost-Lock:
                # - BankNifty (wide swings / ₹450-650 premiums): keep ₹1,700-₹1,950 (38-65pt) breathing room
                # - NIFTY (lot=65): cap BE trigger at ₹1,170 (18.0pt) / floor 16.0pt so +16..22pt moves
                #   lock zero-loss BE before reversals, while Stage-2 waits until >=26.0pt to avoid choking runners.
                if is_bank:
                    be_lock_r = max(1.15, float(getattr(settings, "BREAKEVEN_LOCK_R", 1.15) or 1.15))
                    be_pct = 0.115 if (ema9_hold_runner or struct_idx_stop > 0) else 0.105
                    be_min_pts = 38.0
                    be_cap_inr = 1950.0 if (ema9_hold_runner or struct_idx_stop > 0) else 1700.0
                else:
                    be_lock_r = max(1.0, float(getattr(settings, "BREAKEVEN_LOCK_R", 1.0) or 1.0))
                    be_pct = 0.10
                    be_min_pts = 16.0
                    be_cap_inr = 1170.0
                be_cap_pts = max(be_min_pts, round(be_cap_inr / max(1, base_lot), 2))
                be_trigger_pts = min(
                    be_cap_pts,
                    max(be_min_pts, round(init_r_dist * be_lock_r, 2), round(avg_price * be_pct, 2)),
                )
                if profit_pts >= be_trigger_pts and not pos.get("manual_override"):
                    prev_tsl_val = float(pos.get("trailing_sl") or 0.0)
                    locked_be = max(prev_tsl_val, be_floor)
                    pos["breakeven_locked"] = True
                    pos["trailing_sl"] = locked_be
                    hard_sl = max(hard_sl, locked_be)

                # Stage-2 Profit-Step Lock (>= 1.50R): wait until +26pt+ (NIFTY) / +58pt+ (BN) so normal pullback
                # waves can develop into real trend runners before ratcheting SL to ~42% of peak gain (+0.55R min).
                step2_trig = max(
                    58.0 if is_bank else 26.0,
                    min(72.0 if is_bank else 32.0, round(init_r_dist * 1.50, 2)),
                )
                if profit_pts >= step2_trig and not pos.get("manual_override"):
                    step2_min_pad = max(be_fee_pad + (6.0 if is_bank else 3.0), round(init_r_dist * 0.55, 2))
                    step2_floor = round(avg_price + max(step2_min_pad, profit_pts * 0.42), 2)
                    prev_step2_val = float(pos.get("trailing_sl") or 0.0)
                    locked_step2 = max(prev_step2_val, step2_floor)
                    pos["breakeven_locked"] = True
                    pos["trailing_sl"] = locked_step2
                    hard_sl = max(hard_sl, locked_step2)

                pos["stop_loss"] = hard_sl

                is_manual_sl = bool(pos.get("manual_override")) and custom_sl > 0
                if (hold_time >= 10.0 or is_manual_sl) and ltp <= hard_sl:
                    is_be_exit = bool(pos.get("breakeven_locked")) and hard_sl >= avg_price
                    is_profit_ratchet_exit = is_be_exit and (
                        int(pos.get("tp_extensions") or 0) > 0
                        or hard_sl > round(be_floor + (5.0 if is_bank else 2.0), 2)
                    )
                    if is_profit_ratchet_exit:
                        logger.warning(f"DYNAMIC PROFIT-LOCK SL HIT [{self.mode}] for {symbol} @ ₹{ltp} (SL ₹{hard_sl})")
                        exit_reason_txt = f"Dynamic Profit-Lock SL Hit (₹{ltp} <= ₹{hard_sl})"
                    elif is_be_exit:
                        logger.warning(f"BREAKEVEN SL HIT [{self.mode}] for {symbol} @ ₹{ltp} (SL ₹{hard_sl})")
                        exit_reason_txt = f"Breakeven Cost-Lock SL Hit (₹{ltp} <= ₹{hard_sl})"
                    else:
                        logger.warning(f"HARD SL HIT [{self.mode}] for {symbol} @ ₹{ltp} (SL ₹{hard_sl})")
                        exit_reason_txt = f"Hard Protective SL Hit (₹{ltp} <= ₹{hard_sl})"
                    return {
                        "action": side,
                        "symbol": symbol,
                        "qty": abs(qty),
                        "confidence": 100,
                        "reason": exit_reason_txt,
                    }

                # Dynamic Take-Profit (TP) auto-ratchet when approaching TP with active trend momentum aligned
                tp_target = float(pos.get("take_profit") or 0.0)
                tp_ext_cnt = int(pos.get("tp_extensions") or 0)
                if struct_idx_stop <= 0 and tp_target > 0 and avg_price < ltp < tp_target and tp_ext_cnt < 2 and full_state and st_block:
                    approach_band = max(3.0, round((tp_target - avg_price) * 0.15, 2))
                    if ltp >= (tp_target - approach_band):
                        idx_q_tp = (full_state.get("indices") or {}).get(idx_key) or {}
                        sp_tp = float(idx_q_tp.get("ltp") or 0.0)
                        e9_tp = st_block.get("ema9_5m")
                        m5_tp = float(st_block.get("momentum_5m_pts") or 0.0)
                        m15_tp = float(st_block.get("momentum_15m_pts") or 0.0)
                        sc_tp = 2.5 if is_bank else 1.0
                        sym_tp = symbol.upper()
                        mom_ok_tp = (
                            sp_tp > 0 and e9_tp is not None
                            and (
                                (sym_tp.endswith("CE") and sp_tp >= (float(e9_tp) + 4.0 * sc_tp) and m5_tp >= 10.0 * sc_tp and m15_tp >= 15.0 * sc_tp)
                                or (sym_tp.endswith("PE") and sp_tp <= (float(e9_tp) - 4.0 * sc_tp) and m5_tp <= -10.0 * sc_tp and m15_tp <= -15.0 * sc_tp)
                            )
                        )
                        if mom_ok_tp:
                            old_tp = tp_target
                            step_tp = round(max(30.0 if is_bank else 12.0, init_r_dist * 0.85), 2)
                            tp_target = round(old_tp + step_tp, 2)
                            pos["take_profit"] = tp_target
                            pos["tp_extensions"] = tp_ext_cnt + 1
                            tp_lock = round(max(be_floor, avg_price + (old_tp - avg_price) * 0.65), 2)
                            pos["breakeven_locked"] = True
                            pos["trailing_sl"] = max(float(pos.get("trailing_sl") or 0.0), tp_lock)
                            pos["stop_loss"] = max(float(pos["stop_loss"]), pos["trailing_sl"])
                            logger.info(f"DYNAMIC TP EXTENDED [{self.mode}] {symbol}: TP ₹{old_tp}->₹{tp_target}, SL locked @ ₹{pos['stop_loss']}")
                if tp_target > 0 and ltp >= tp_target:
                    logger.info(f"TARGET PROFIT HIT [{self.mode}] for {symbol} @ ₹{ltp} (TP ₹{tp_target})")
                    return {
                        "action": side,
                        "symbol": symbol,
                        "qty": abs(qty),
                        "confidence": 100,
                        "reason": f"Target Profit (TP) Hit (₹{ltp} >= ₹{tp_target})",
                    }

                # Partial Profit Scale-Out on multi-lot entries (>= 2 lots)
                total_lots = abs(qty) // max(1, base_lot)
                if total_lots >= 2 and not pos.get("partial_tp_taken") and (ltp - avg_price) >= round(tsl_trigger_pts * 1.4, 2):
                    scale_lots = total_lots // 2
                    scale_qty = scale_lots * base_lot
                    pos["partial_tp_taken"] = True
                    pos["trailing_sl"] = round(avg_price + 3.0, 2)
                    logger.info(f"PARTIAL TP SCALE-OUT [{self.mode}]: Booking {scale_lots} lot(s) of {symbol} @ ₹{ltp}")
                    return {
                        "action": side,
                        "symbol": symbol,
                        "qty": scale_qty,
                        "_exact_exit_qty": scale_qty,
                        "_partial_tp": True,
                        "confidence": 100,
                        "reason": f"Partial Target Scale-Out (+₹{ltp - avg_price:.1f}/pt profit locked)",
                    }

                eff_tsl_trig = max(
                    round(init_r_dist * 1.85, 2),
                    round(tsl_trigger_pts * 1.25, 2) if ema9_hold_runner else round(tsl_trigger_pts * 1.15, 2),
                )
                struct_runner_trig = max(round(eff_tsl_trig * 1.05, 2), round(avg_price * 0.16, 2))
                run_tsl_active = (profit_pts >= eff_tsl_trig) if struct_idx_stop <= 0 else (profit_pts >= struct_runner_trig)
                if pos.get("manual_override") and custom_sl > 0:
                    run_tsl_active = False
                if run_tsl_active:
                    qi_tsl = full_state.get("quant_intel") or {}
                    is_short_gamma_accel = (
                        not is_bank
                        and str(qi_tsl.get("gamma_regime") or "").upper() == "SHORT_GAMMA_ACCELERATOR"
                    )
                    base_trail = float(pos.get("custom_trailing_offset") or tsl_trail_pts)
                    if (struct_idx_stop > 0 or is_short_gamma_accel) and not pos.get("custom_trailing_offset"):
                        trail_dist = round(base_trail * 1.35, 2)
                    else:
                        trail_dist = round(base_trail * 1.30, 2) if (ema9_hold_runner and not pos.get("custom_trailing_offset")) else base_trail
                    if profit_pts >= init_r_dist * 2.2:
                        lock_ratio = 0.48 if (struct_idx_stop > 0 or ema9_hold_runner or is_short_gamma_accel) else 0.55
                        r_floor = avg_price + max(be_fee_pad, init_r_dist * (1.05 if (struct_idx_stop > 0 or ema9_hold_runner) else 1.15))
                        min_atr_trail = max(24.0 if is_bank else 11.0, round((1.45 if ema9_hold_runner else 1.20) * opt_delta * atr_5m, 2))
                        if not pos.get("custom_trailing_offset"):
                            trail_dist = max(trail_dist, min_atr_trail)
                    else:
                        lock_ratio = 0.36 if struct_idx_stop > 0 else (0.40 if ema9_hold_runner else 0.44)
                        r_floor = avg_price + max(be_fee_pad, init_r_dist * (0.45 if struct_idx_stop > 0 else 0.55))
                    pct_lock = round(avg_price + max(be_fee_pad, profit_pts * lock_ratio), 2)
                    trailing_sl = max(be_floor, r_floor, round(float(pos["highest_price"]) - trail_dist, 2), pct_lock)
                    prev_tsl = float(pos.get("trailing_sl") or 0.0)
                    if prev_tsl > 0 and not pos.get("manual_override"):
                        trailing_sl = max(prev_tsl, trailing_sl)
                    pos["breakeven_locked"] = True
                    pos["trailing_sl"] = trailing_sl
                    pos["stop_loss"] = max(float(pos["stop_loss"]), trailing_sl)
                    if ltp <= trailing_sl:
                        logger.info(f"TRAILING SL HIT [{self.mode}] for {symbol} @ ₹{ltp}. Locking in profit!")
                        return {
                            "action": side,
                            "symbol": symbol,
                            "qty": abs(qty),
                            "confidence": 100,
                            "reason": f"Trailing SL Hit (₹{ltp} <= ₹{trailing_sl})",
                        }
                elif pos.get("breakeven_locked") and float(pos.get("trailing_sl") or 0.0) > 0:
                    if ltp <= float(pos["trailing_sl"]):
                        tsl_v = float(pos["trailing_sl"])
                        if tsl_v > round(be_floor + (5.0 if is_bank else 2.0), 2):
                            logger.info(f"DYNAMIC PROFIT-LOCK HIT [{self.mode}] for {symbol} @ ₹{ltp} (floor ₹{tsl_v})")
                            exit_txt = f"Dynamic Profit-Lock SL Hit (₹{ltp} <= ₹{tsl_v})"
                        else:
                            logger.info(f"BREAKEVEN COST-LOCK HIT [{self.mode}] for {symbol} @ ₹{ltp} (floor ₹{tsl_v})")
                            exit_txt = f"Breakeven Cost-Lock Hit (₹{ltp} <= ₹{tsl_v})"
                        return {
                            "action": side,
                            "symbol": symbol,
                            "qty": abs(qty),
                            "confidence": 100,
                            "reason": exit_txt,
                        }

                # Structural Index Stop + Spot Chandelier Trail (+4.0 ATR trigger, 1.6 ATR trail width)
                if struct_idx_stop > 0 and hold_time >= 60.0 and full_state:
                    sp_chk = float(((full_state.get("indices") or {}).get(idx_key) or {}).get("ltp") or 0.0)
                    e_atr = max(8.0 * (2.5 if is_bank else 1.0), float(pos.get("entry_atr_5m") or atr_5m))
                    e_sp = float(pos.get("entry_spot") or sp_chk)
                    sym_u_s = symbol.upper()
                    if sp_chk > 0:
                        hi_s = max(float(pos.get("highest_spot") or sp_chk), sp_chk)
                        lo_s = min(float(pos.get("lowest_spot") or sp_chk), sp_chk)
                        pos["highest_spot"] = hi_s
                        pos["lowest_spot"] = lo_s
                        be_atr_m = float(getattr(settings, "INDEX_BE_ATR_MULT", 2.8) or 0.0)
                        if be_atr_m > 0 and sym_u_s.endswith("CE") and (hi_s - e_sp) >= (e_atr * be_atr_m):
                            struct_idx_stop = max(struct_idx_stop, round(e_sp + 2.0, 2))
                            pos["structural_index_stop"] = struct_idx_stop
                        elif be_atr_m > 0 and sym_u_s.endswith("PE") and (e_sp - lo_s) >= (e_atr * be_atr_m):
                            struct_idx_stop = min(struct_idx_stop, round(e_sp - 2.0, 2))
                            pos["structural_index_stop"] = struct_idx_stop
                        if sym_u_s.endswith("CE") and (hi_s - e_sp) >= (e_atr * 4.0):
                            struct_idx_stop = max(struct_idx_stop, round(hi_s - (e_atr * 1.6), 2))
                            pos["structural_index_stop"] = struct_idx_stop
                        elif sym_u_s.endswith("PE") and (e_sp - lo_s) >= (e_atr * 4.0):
                            struct_idx_stop = min(struct_idx_stop, round(lo_s + (e_atr * 1.6), 2))
                            pos["structural_index_stop"] = struct_idx_stop
                        if (sym_u_s.endswith("CE") and sp_chk < struct_idx_stop) or (sym_u_s.endswith("PE") and sp_chk > struct_idx_stop):
                            logger.warning(f"STRUCTURAL INDEX STOP HIT [{self.mode}] {symbol}: spot={sp_chk} crossed idx_stop={struct_idx_stop}")
                            return {
                                "action": side,
                                "symbol": symbol,
                                "qty": abs(qty),
                                "confidence": 100,
                                "reason": f"Structural Index Stop Hit (spot {sp_chk:.1f} vs {struct_idx_stop:.1f})",
                            }

                if struct_idx_stop <= 0 and hold_time >= 90.0 and not pos.get("manual_override") and full_state:
                    last_poll = float(((full_state.get("data_sources") or {}).get("last_poll_ts") or 0.0))
                    fresh_state = last_poll <= 0 or (time.time() - last_poll) <= 60.0
                    idx_quote = (full_state.get("indices") or {}).get(idx_key) or {}
                    spot_now = float(idx_quote.get("ltp") or 0.0)
                    ema9_v = st_block.get("ema9_5m")
                    mom5_v = float(st_block.get("momentum_5m_pts") or 0.0)
                    mom15_v = float(st_block.get("momentum_15m_pts") or 0.0)
                    dcvd_v = int((full_state.get("orderflow") or {}).get("delta_banknifty_cvd_1m" if is_bank else "delta_nifty_cvd_1m") or 0)
                    sc_idx = 2.5 if is_bank else 1.0
                    red_or_giveback = (ltp <= avg_price * 0.985) or (ltp < avg_price and (float(pos["highest_price"]) - ltp) >= 8.0)
                    if fresh_state and red_or_giveback and spot_now > 0 and ema9_v is not None:
                        sym_u_pos = symbol.upper()
                        vwap_v = float(idx_quote.get("spot_eq_vwap") or idx_quote.get("vwap") or 0.0)
                        red_deep = ltp <= avg_price * 0.96
                        put_vwap_flip = vwap_v > 0 and spot_now > (vwap_v + 4.0 * sc_idx) and red_deep and mom5_v >= (18.0 * sc_idx)
                        call_vwap_flip = vwap_v > 0 and spot_now < (vwap_v - 4.0 * sc_idx) and red_deep and mom5_v <= (-18.0 * sc_idx)
                        put_flipped = sym_u_pos.endswith("PE") and spot_now > (float(ema9_v) + 2.0 * sc_idx) and mom5_v >= (15.0 * sc_idx) and (mom15_v >= (10.0 * sc_idx) or put_vwap_flip) and dcvd_v > 2500
                        call_flipped = sym_u_pos.endswith("CE") and spot_now < (float(ema9_v) - 2.0 * sc_idx) and mom5_v <= (-15.0 * sc_idx) and (mom15_v <= (-10.0 * sc_idx) or call_vwap_flip) and dcvd_v < -2500
                        if put_flipped or call_flipped:
                            logger.warning(
                                f"THESIS INVALIDATION EXIT [{self.mode}] {symbol} @ ₹{ltp}: "
                                f"EMA9/5m/15m/CVD flipped (spot={spot_now}, ema9={ema9_v}, 5m={mom5_v}, 15m={mom15_v}, dcvd={dcvd_v})."
                            )
                            return {
                                "action": side,
                                "symbol": symbol,
                                "qty": abs(qty),
                                "confidence": 100,
                                "reason": f"Thesis Invalidation Exit (EMA9 + 5m/15m Momentum + CVD Reversal @ ₹{ltp})",
                            }

            # Time-Based Auto-Exit (Percentage-normalized Theta Protection & Slow/Structural Underwater Bleed Cut)
            theta_reason = self.should_exit_theta_stagnation(
                avg_price=avg_price,
                ltp=ltp,
                highest_price=float(pos["highest_price"]),
                lowest_price=float(pos["lowest_price"]),
                hold_time_sec=hold_time,
                structural_index_stop=float(pos.get("structural_index_stop") or 0.0),
                idle_since_peak_sec=idle_since_peak_sec,
                breakeven_locked=bool(pos.get("breakeven_locked")),
            )
            if theta_reason:
                logger.info(f"THETA PROTECTION [{self.mode}]: Exiting {symbol}. {theta_reason}")
                return {
                    "action": side,
                    "symbol": symbol,
                    "qty": abs(qty),
                    "confidence": 100,
                    "reason": theta_reason,
                }
        return None

    async def monitor_open_positions(self):
        """
        1-second Fast Risk Loop monitoring BOTH PAPER and LIVE open positions for:
        EOD Square-Off (15:15+ IST), Hard/Custom SL, Target TP, Partial Scale-Out,
        Trailing SL (with Groww exchange SL modify sync) & Theta Protection.
        """
        logger.info(f"Risk Manager Fast Loop ({self.mode}: 15:15 EOD, Dynamic SL/TP/TSL & Broker Sync) Started.")

        while not self._stopped:
            try:
                if self._rollover_trade_date_if_needed():
                    await self.sync_execution_state()
                if self.is_halted:
                    await asyncio.sleep(5.0)
                    continue

                from strategy_engine.state_builder import get_market_session_context

                s_ctx = get_market_session_context()
                pos_key = self._positions_redis_key()
                exit_request = None
                updated_positions = None

                async with self._exec_lock:
                    if self.mode == "LIVE":
                        if s_ctx.get("square_off_window"):
                            await self._maybe_square_off_live_eod(s_ctx)
                        positions = await self._sync_live_positions_from_broker()
                    else:
                        pos_raw = await redis_db.redis.get(pos_key)
                        positions = json.loads(pos_raw) if pos_raw else {}

                    if positions:
                        exit_request = await self._evaluate_position_risk_rules(positions, s_ctx)
                        if exit_request is None and positions:
                            if self.mode == "LIVE":
                                for sym_k, p_val in positions.items():
                                    nq = abs(int((p_val or {}).get("net_qty") or 0))
                                    eff_sl = max(
                                        float((p_val or {}).get("stop_loss") or 0.0),
                                        float((p_val or {}).get("trailing_sl") or 0.0),
                                    )
                                    cur_trig = float((p_val or {}).get("broker_sl_trigger") or 0.0)
                                    cur_ltp = float((p_val or {}).get("current_ltp") or 0.0)
                                    needs_arm = not (p_val or {}).get("broker_sl_slices")
                                    moved_up = eff_sl >= (cur_trig + 1.5)
                                    if nq > 0 and eff_sl > 0 and (needs_arm or moved_up) and (cur_ltp <= 0 or eff_sl < cur_ltp - 1.0):
                                        await self._sync_broker_sl_order(sym_k, p_val, nq, target_sl=eff_sl)
                            updated_positions = positions
                            await redis_db.set_json(pos_key, updated_positions)

                if exit_request is not None:
                    await self.process_decision(exit_request)
                elif updated_positions is not None:
                    await self.sync_execution_state()

                # Keep EXECUTION:STATE:LATEST countdown fresh even when 0 positions are open
                cooldown_now = 0
                if self.last_trade_closed_time > 0:
                    cooldown_now = max(0, int(self.post_trade_cooldown_seconds - (time.time() - self.last_trade_closed_time)))
                if cooldown_now > 0 or self._cooldown_was_active:
                    self._cooldown_was_active = cooldown_now > 0
                    await self.sync_execution_state()

            except Exception as e:
                logger.error(f"Error in Risk Manager Fast Loop: {e}")

            from strategy_engine.state_builder import get_active_market_window_status, get_market_session_context

            is_active_win, secs_to_active = get_active_market_window_status()
            cur_open = bool(get_market_session_context().get("is_market_open"))
            has_pos_now = bool(locals().get("positions"))
            sleep_s = 1.0 if (is_active_win or cur_open or has_pos_now or self._cooldown_was_active) else min(10.0, max(1.0, secs_to_active))
            await asyncio.sleep(sleep_s)

    async def _trigger_kill_switch(self):
        async with self._exec_lock:
            await self._trigger_kill_switch_unlocked()

    async def _trigger_kill_switch_unlocked(self):
        """Fires emergency liquidation safely without racing or deadlocking `_exec_lock`."""
        self._manual_kill_switch_halt = True
        self.is_halted = True
        logger.critical("KILL SWITCH INITIATED: Liquidating the engine's open positions at market!")

        if self.mode == "PAPER":
            pos_raw = await redis_db.redis.get("PAPER_POSITIONS")
            if pos_raw:
                positions = json.loads(pos_raw)
                self.is_halted = False
                for symbol, pos in sorted(positions.items(), key=lambda kv: 0 if int((kv[1] or {}).get("net_qty") or 0) < 0 else 1):
                    qty = int(pos.get("net_qty", 0) or 0)
                    if qty != 0:
                        side = "SELL" if qty > 0 else "BUY"
                        await self._process_decision_unlocked({
                            "action": side,
                            "symbol": symbol,
                            "qty": abs(qty),
                            "confidence": 100,
                            "reason": "KILL SWITCH LIQUIDATION",
                        })
                self.is_halted = True

        elif self.mode == "LIVE":
            await self._close_owned_live_positions()

        await self.sync_execution_state()

    async def shutdown(self):
        self._stopped = True
        self.is_halted = True
        if self.groww_router:
            await self.groww_router.shutdown()
