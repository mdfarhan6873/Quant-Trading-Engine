import asyncio
import datetime
import json
import logging
import math
import time
from collections import deque
from typing import Any, Dict, List, Optional
import pytz

from core.config import settings
from core.redis_client import redis_db
from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG
from strategy_engine.multi_day_memory import MultiDayMemoryEngine

logger = logging.getLogger(__name__)

_upstox_holidays_cache: Dict[datetime.date, str] = {}
_upstox_holidays_last_attempt: float = 0.0
_upstox_holidays_loaded_ok: bool = False

IST = pytz.timezone("Asia/Kolkata")


def _refresh_upstox_nse_holidays_sync() -> Dict[datetime.date, str]:
    """Synchronously fetches NSE holidays in a worker thread (never blocks asyncio event loop)."""
    global _upstox_holidays_cache, _upstox_holidays_last_attempt, _upstox_holidays_loaded_ok
    _upstox_holidays_last_attempt = time.time()
    holidays: Dict[datetime.date, str] = {}
    try:
        import upstox_client

        cfg = upstox_client.Configuration()
        if settings.UPSTOX_DATA_TOKEN:
            cfg.access_token = settings.UPSTOX_DATA_TOKEN
        api = upstox_client.MarketHolidaysAndTimingsApi(upstox_client.ApiClient(cfg))
        resp = api.get_holidays()
        if getattr(resp, "data", None):
            for h in resp.data:
                if "NSE" in (getattr(h, "closed_exchanges", None) or []):
                    raw_dt = getattr(h, "_date", None) or getattr(h, "date", None)
                    desc = str(getattr(h, "description", "") or getattr(h, "holiday_type", "") or "NSE Exchange Holiday")
                    if hasattr(raw_dt, "date"):
                        holidays[raw_dt.date()] = desc
                    elif isinstance(raw_dt, str):
                        try:
                            holidays[datetime.date.fromisoformat(raw_dt[:10])] = desc
                        except Exception:
                            pass
            _upstox_holidays_cache = holidays
            _upstox_holidays_loaded_ok = True
    except Exception as e:
        logger.debug(f"Upstox holidays check skipped: {e}")

    return _upstox_holidays_cache


async def ensure_nse_holidays_loaded() -> Dict[datetime.date, str]:
    """Asynchronously hydrates NSE exchange holidays once per session (retrying every 15m on transient offline failure)."""
    if _upstox_holidays_loaded_ok or (time.time() - _upstox_holidays_last_attempt) < 900.0:
        return _upstox_holidays_cache
    return await asyncio.to_thread(_refresh_upstox_nse_holidays_sync)


def _load_upstox_nse_holidays() -> Dict[datetime.date, str]:
    """Non-blocking cache read for sync session helpers; background refresh handled by ensure_nse_holidays_loaded()."""
    return _upstox_holidays_cache


def _next_trading_day_start(ref_ist: datetime.datetime, holidays: Dict[datetime.date, str]) -> datetime.datetime:
    """Finds the next NSE session start (09:15 IST) skipping weekends and exchange holidays."""
    candidate = ref_ist.date()
    ref_mins = ref_ist.hour * 60 + ref_ist.minute
    # If today is a valid trading day before 09:15 IST, next open is today at 09:15 IST
    if candidate.weekday() < 5 and candidate not in holidays and ref_mins < (9 * 60 + 15):
        return IST.localize(datetime.datetime.combine(candidate, datetime.time(9, 15)))

    candidate = candidate + datetime.timedelta(days=1)
    for _ in range(15):
        if candidate.weekday() < 5 and candidate not in holidays:
            return IST.localize(datetime.datetime.combine(candidate, datetime.time(9, 15)))
        candidate += datetime.timedelta(days=1)
    return IST.localize(datetime.datetime.combine(candidate, datetime.time(9, 15)))


def _last_trading_date(ref_ist: datetime.datetime, holidays: Dict[datetime.date, str]) -> datetime.date:
    """Returns today if current day is a trading day (at/after open), otherwise most recent prior trading day."""
    d = ref_ist.date()
    ref_mins = ref_ist.hour * 60 + ref_ist.minute
    if d.weekday() < 5 and d not in holidays and ref_mins >= (9 * 60 + 15):
        return d
    d -= datetime.timedelta(days=1)
    for _ in range(15):
        if d.weekday() < 5 and d not in holidays:
            return d
        d -= datetime.timedelta(days=1)
    return d


def get_market_session_context(now: Optional[datetime.datetime] = None) -> Dict[str, Any]:
    """
    Computes rich exchange-aware session metadata for NSE Equity & Equity Derivatives (F&O).
    Per NSE circulars NSE/CMTR/74466 & NSE/FAOP/74467 (effective Aug 3, 2026) and broker MIS RMS schedules:
      - Pre-open: 09:00-09:15 IST
      - Continuous F&O data/exchange hours: 09:15-15:40 IST (Cash CAS runs 15:15-15:35 IST; F&O closes 15:40 IST)
      - Closing embargo on fresh option buys: 15:05-15:15 IST (CLOSING_WINDOW — no new entries right before 15:15)
      - Square-off only before broker RMS cutoff: 15:15-15:40 IST (SQUARE_OFF_ONLY — auto-exits ahead of 15:20 Groww / 15:25 Upstox RMS close & post-15:15 decay)
    """
    if now is None:
        now_ist = datetime.datetime.now(IST)
    elif now.tzinfo is None:
        now_ist = IST.localize(now)
    else:
        now_ist = now.astimezone(IST)

    holidays = _load_upstox_nse_holidays()
    today_date = now_ist.date()
    day_name = now_ist.strftime("%A")
    mins = now_ist.hour * 60 + now_ist.minute
    open_mins = 9 * 60 + 15
    close_mins = 15 * 60 + 40

    is_weekend = now_ist.weekday() >= 5
    holiday_name = holidays.get(today_date)
    is_holiday = holiday_name is not None and not is_weekend

    is_open = False
    new_entries_allowed = False
    square_off_window = False
    market_session = "POST_CLOSE"
    session_note = ""

    if is_weekend:
        market_session = "WEEKEND"
    elif is_holiday:
        market_session = "EXCHANGE_HOLIDAY"
    elif mins < 9 * 60:
        market_session = "PRE_MARKET"
    elif mins < open_mins:
        market_session = "PRE_OPEN"
    elif open_mins <= mins < 9 * 60 + 30:
        market_session = "OPENING_DISCOVERY"
        is_open = True
        new_entries_allowed = True
    elif 9 * 60 + 30 <= mins < 11 * 60 + 30:
        market_session = "MORNING_TREND"
        is_open = True
        new_entries_allowed = True
    elif 11 * 60 + 30 <= mins < 13 * 60 + 30:
        market_session = "MIDDAY_CONSOLIDATION"
        is_open = True
        new_entries_allowed = True
    elif 13 * 60 + 30 <= mins < 15 * 60 + 5:
        market_session = "AFTERNOON_SESSION"
        is_open = True
        new_entries_allowed = True
    elif 15 * 60 + 5 <= mins < 15 * 60 + 15:
        market_session = "CLOSING_WINDOW"
        is_open = True
        new_entries_allowed = False
    elif 15 * 60 + 15 <= mins < close_mins:
        market_session = "SQUARE_OFF_ONLY"
        is_open = True
        new_entries_allowed = False
        square_off_window = True
    else:
        market_session = "POST_CLOSE"

    next_open_dt = _next_trading_day_start(now_ist, holidays)
    last_trade_dt = _last_trading_date(now_ist, holidays)

    if is_weekend:
        session_note = (
            f"NSE closed ({day_name} weekend). Showing last session ({last_trade_dt.isoformat()}) settle quotes; "
            f"next session opens {next_open_dt.strftime('%a %d %b %Y %H:%M IST')}."
        )
    elif is_holiday:
        session_note = (
            f"NSE Exchange Holiday ({holiday_name}). Execution disabled; "
            f"next session opens {next_open_dt.strftime('%a %d %b %Y %H:%M IST')}."
        )
    elif market_session in ("PRE_MARKET", "PRE_OPEN"):
        mins_left = max(0, open_mins - mins)
        session_note = f"{market_session.replace('_', ' ')} ({day_name}). Continuous trading opens in {mins_left}m at 09:15 IST."
    elif market_session == "SQUARE_OFF_ONLY":
        mins_left = max(0, close_mins - mins)
        session_note = (
            f"SQUARE-OFF ONLY (Cash CAS active; {mins_left}m to 15:40 F&O close). "
            "All intraday positions auto-squared off at 15:15 ahead of Groww 15:20 / Upstox 15:25 RMS cutoff & decay."
        )
    elif is_open and not new_entries_allowed:
        mins_to_sq = max(0, (15 * 60 + 15) - mins)
        session_note = (
            f"CLOSING EMBARGO ({mins_to_sq}m to 15:15 square-off). "
            "New option entries blocked ahead of post-15:15 illiquidity, decay & broker RMS auto-close."
        )
    elif is_open:
        mins_left = max(0, close_mins - mins)
        session_note = f"Live NSE F&O session ({market_session.replace('_', ' ')}, {mins_left}m remaining until 15:40 IST close)."
    else:
        session_note = (
            f"Post-Close ({day_name} {now_ist.strftime('%H:%M IST')}). F&O settled at 15:40 IST; "
            f"next session opens {next_open_dt.strftime('%a %d %b %Y %H:%M IST')}."
        )

    return {
        "ist_datetime": now_ist.isoformat(),
        "trade_date": today_date.isoformat(),
        "day_of_week": day_name,
        "market_time": now_ist.strftime("%H:%M:%S"),
        "is_weekend": is_weekend,
        "is_holiday": is_holiday,
        "holiday_name": holiday_name,
        "is_market_open": is_open,
        "market_session": market_session,
        "new_entries_allowed": new_entries_allowed,
        "square_off_window": square_off_window,
        "minutes_since_open": (mins - open_mins) if is_open else None,
        "minutes_to_close": max(0, close_mins - mins) if is_open else None,
        "last_trading_date": last_trade_dt.isoformat(),
        "next_market_open": next_open_dt.isoformat(),
        "next_market_open_label": next_open_dt.strftime("%a %d %b %Y 09:15 IST"),
        "session_note": session_note,
    }


def is_market_open(now: Optional[datetime.datetime] = None) -> bool:
    """Checks if Indian NSE F&O markets are open (09:15 to 15:40 IST weekdays, excluding NSE holidays)."""
    return bool(get_market_session_context(now)["is_market_open"])


def get_active_market_window_status(now: Optional[datetime.datetime] = None) -> tuple[bool, float]:
    """
    Returns (is_active_window, seconds_until_next_0830) in IST:
    - True during NSE trading days 08:30:00 - 15:45:00 IST (pre-market warm-up through post-close settlement).
    - False off-hours (15:45:01 - 08:29:59, weekends, and NSE holidays) along with exact seconds until 08:30:00 IST
      on the next trading day so all pollers wake up promptly at 08:30 AM without missing a beat.
    """
    now_ist = datetime.datetime.now(IST) if now is None else (IST.localize(now) if now.tzinfo is None else now.astimezone(IST))
    holidays = _load_upstox_nse_holidays()
    today_date = now_ist.date()
    is_trading_day = today_date.weekday() < 5 and today_date not in holidays
    secs_of_day = (now_ist.hour * 3600) + (now_ist.minute * 60) + now_ist.second

    if is_trading_day and (8 * 3600 + 30 * 60) <= secs_of_day <= (15 * 3600 + 45 * 60):
        return True, 0.0

    # Find next 08:30:00 IST on an exchange trading day
    candidate = today_date if (is_trading_day and secs_of_day < (8 * 3600 + 30 * 60)) else (today_date + datetime.timedelta(days=1))
    for _ in range(15):
        if candidate.weekday() < 5 and candidate not in holidays:
            break
        candidate += datetime.timedelta(days=1)
    next_0830 = IST.localize(datetime.datetime.combine(candidate, datetime.time(8, 30, 0)))
    return False, max(1.0, (next_0830 - now_ist).total_seconds())


def get_analysis_window(now: Optional[datetime.datetime] = None) -> Optional[str]:
    """Returns scheduled pre/post market analysis window name if currently inside one."""
    now_ist = datetime.datetime.now(IST) if now is None else (IST.localize(now) if now.tzinfo is None else now.astimezone(IST))
    holidays = _load_upstox_nse_holidays()

    if now_ist.weekday() >= 5 or now_ist.date() in holidays:
        return None
    if now_ist.hour == 8 and 30 <= now_ist.minute <= 59:
        return "PRE_MARKET_830"
    elif now_ist.hour == 9 and now_ist.minute == 14:
        return "PRE_MARKET_914"
    elif now_ist.hour == 19 and 0 <= now_ist.minute <= 5:
        return "POST_MARKET_1900"
    return None


def _calc_ema(values: List[float], period: int) -> Optional[float]:
    """Computes standard exponential moving average over chronological floats."""
    if not values or len(values) < max(3, min(period, 5)):
        return None
    seed_len = min(len(values), period)
    ema = sum(values[:seed_len]) / float(seed_len)
    alpha = 2.0 / (period + 1.0)
    for val in values[seed_len:]:
        ema = (val * alpha) + (ema * (1.0 - alpha))
    return round(ema, 2)


def _calc_rsi(values: List[float], period: int = 14) -> Optional[float]:
    """Computes Wilder's RSI(14) cleanly across close prices."""
    if not values or len(values) < period + 2:
        return None
    gains: List[float] = []
    losses: List[float] = []
    for i in range(1, len(values)):
        diff = values[i] - values[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for g, l in zip(gains[period:], losses[period:]):
        avg_gain = ((avg_gain * (period - 1)) + g) / period
        avg_loss = ((avg_loss * (period - 1)) + l) / period
    if avg_loss <= 1e-9:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 1)


def _calc_atr_adx(bars_ohlc: List[Dict[str, float]], period: int = 14) -> tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    """Computes Wilder 5m ATR(14), ADX(14), +DI, and -DI from aggregated OHLC bars."""
    if not bars_ohlc or len(bars_ohlc) < 4:
        return None, None, None, None
    trs: List[float] = []
    plus_dms: List[float] = []
    minus_dms: List[float] = []
    for i in range(1, len(bars_ohlc)):
        cur = bars_ohlc[i]
        prev = bars_ohlc[i - 1]
        h, l, pc = cur["high"], cur["low"], prev["close"]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        up_move = cur["high"] - prev["high"]
        dn_move = prev["low"] - cur["low"]
        trs.append(tr)
        plus_dms.append(up_move if (up_move > dn_move and up_move > 0) else 0.0)
        minus_dms.append(dn_move if (dn_move > up_move and dn_move > 0) else 0.0)

    if len(trs) < period:
        atr_simple = round(sum(trs) / max(1, len(trs)), 2)
        return atr_simple, None, None, None

    atr = sum(trs[:period]) / period
    sm_p = sum(plus_dms[:period]) / period
    sm_m = sum(minus_dms[:period]) / period
    dx_list: List[float] = []
    for i in range(period, len(trs)):
        atr = ((atr * (period - 1)) + trs[i]) / period
        sm_p = ((sm_p * (period - 1)) + plus_dms[i]) / period
        sm_m = ((sm_m * (period - 1)) + minus_dms[i]) / period
        if atr > 1e-9:
            pdi = 100.0 * (sm_p / atr)
            mdi = 100.0 * (sm_m / atr)
            denom = pdi + mdi
            dx_list.append((100.0 * abs(pdi - mdi) / denom) if denom > 1e-9 else 0.0)

    atr_out = round(atr, 2)
    pdi_out = round(100.0 * (sm_p / atr), 1) if atr > 1e-9 else None
    mdi_out = round(100.0 * (sm_m / atr), 1) if atr > 1e-9 else None
    if len(dx_list) >= period:
        adx = sum(dx_list[:period]) / period
        for dx in dx_list[period:]:
            adx = ((adx * (period - 1)) + dx) / period
        adx_out: Optional[float] = round(adx, 1)
    elif dx_list:
        adx_out = round(sum(dx_list) / len(dx_list), 1)
    else:
        adx_out = None
    return atr_out, adx_out, pdi_out, mdi_out


def compute_short_term_technicals(
    candles: List[Dict[str, Any]],
    spot: float = 0.0,
    vwap: float = 0.0,
    pdh: float = 0.0,
    pdl: float = 0.0,
    tick_high: float = 0.0,
    tick_low: float = 0.0,
    prev_close: float = 0.0,
    vix_ltp: float = 0.0,
    is_open: Optional[bool] = None,
    session_date: str = "",
    tick_open: float = 0.0,
    is_pre_open: bool = False,
) -> Dict[str, Any]:
    """
    Computes multi-regime intraday technicals (5m/15m momentum, EMA9/21, ATR14, RSI14, ADX14,
    15m ORB, Gap Classifier, HH/HL-LH/LL Market Structure, VWAP std-dev z-score, and
    volatility/index-scaled late-chase flags) independently for NIFTY and BANKNIFTY.
    """
    valid_bars: List[Dict[str, Any]] = []
    for c in candles or []:
        if not isinstance(c, dict):
            continue
        close_px = float(c.get("close") or 0.0)
        if close_px <= 0:
            continue
        high_px = float(c.get("high") or close_px)
        low_px = float(c.get("low") or close_px)
        open_px = float(c.get("open") or close_px)
        ts_val = int(c.get("timestamp") or 0)
        valid_bars.append({
            "timestamp": ts_val,
            "open": open_px,
            "high": high_px,
            "low": low_px,
            "close": close_px,
        })

    if spot <= 0 and valid_bars:
        spot = valid_bars[-1]["close"]

    # Isolate the active trading session inside multi-day 1m caches so yesterday's bars never
    # masquerade as today's highs/lows/momentum right after 09:15 open.
    latest_bar_day = ""
    if valid_bars and valid_bars[-1]["timestamp"] > 0:
        latest_bar_day = datetime.datetime.fromtimestamp(valid_bars[-1]["timestamp"], IST).date().isoformat()
    target_day = session_date if (is_open is True and session_date) else latest_bar_day
    if target_day and valid_bars and valid_bars[-1]["timestamp"] > 0:
        try:
            target_d_obj = datetime.date.fromisoformat(target_day)
            day_start_ts = int(IST.localize(datetime.datetime.combine(target_d_obj, datetime.time(0, 0))).timestamp())
            day_end_ts = day_start_ts + 86400
            today_bars = [b for b in valid_bars if day_start_ts <= b["timestamp"] < day_end_ts]
        except Exception:
            today_bars = [
                b for b in valid_bars
                if b["timestamp"] > 0 and datetime.datetime.fromtimestamp(b["timestamp"], IST).date().isoformat() == target_day
            ]
    else:
        today_bars = valid_bars
    is_prior_session_bars = bool(session_date and latest_bar_day and latest_bar_day != session_date)
    # During PRE_OPEN (09:00-09:15), keep historical bar calculations anchored to prior settle close
    # while evaluating opening gap from live indicative tick_open.
    bar_spot = valid_bars[-1]["close"] if (is_pre_open and is_prior_session_bars and valid_bars and is_open is not True) else spot

    highs = [b["high"] for b in today_bars if b["high"] > 0]
    if tick_high > 0 and not (is_pre_open and is_prior_session_bars):
        highs.append(float(tick_high))
    if bar_spot > 0:
        highs.append(float(bar_spot))
    day_high = round(max(highs), 2) if highs else 0.0

    lows = [b["low"] for b in today_bars if b["low"] > 0]
    if tick_low > 0 and not (is_pre_open and is_prior_session_bars):
        lows.append(float(tick_low))
    if bar_spot > 0:
        lows.append(float(bar_spot))
    day_low = round(min(lows), 2) if lows else 0.0

    drop_from_day_high = round(day_high - bar_spot, 2) if (day_high > 0 and bar_spot > 0) else 0.0
    bounce_from_day_low = round(bar_spot - day_low, 2) if (day_low > 0 and bar_spot > 0) else 0.0

    mom_5m = 0.0
    mom_15m = 0.0
    if bar_spot > 0 and today_bars:
        if len(today_bars) >= 6:
            mom_5m = round(bar_spot - today_bars[-6]["close"], 2)
        elif len(today_bars) >= 2:
            mom_5m = round(bar_spot - today_bars[0]["open"], 2)

        if len(today_bars) >= 16:
            mom_15m = round(bar_spot - today_bars[-16]["close"], 2)
        elif len(today_bars) >= 2:
            mom_15m = round(bar_spot - today_bars[0]["open"], 2)

    recent_30 = today_bars[-30:] if today_bars else ([] if (is_open is True and session_date) else valid_bars[-30:])
    swing_30_high = round(max([b["high"] for b in recent_30] + ([bar_spot] if bar_spot > 0 else [0.0])), 2) if recent_30 else day_high
    swing_30_low_vals = [b["low"] for b in recent_30 if b["low"] > 0] + ([bar_spot] if bar_spot > 0 else [])
    swing_30_low = round(min(swing_30_low_vals), 2) if swing_30_low_vals else day_low
    bounce_30m_low = round(bar_spot - swing_30_low, 2) if (bar_spot > 0 and swing_30_low > 0) else 0.0
    drop_30m_high = round(swing_30_high - bar_spot, 2) if (bar_spot > 0 and swing_30_high > 0) else 0.0

    # Index & VIX volatility scaling: keeps NIFTY (~26k) & BANKNIFTY (~64k) mathematically proportional
    idx_scale = (bar_spot / 25800.0) if bar_spot > 0 else ((spot / 25800.0) if spot > 0 else 1.0)
    vix_mult = max(0.75, min(1.85, (vix_ltp / 15.0) if vix_ltp > 0 else 1.0))
    scale = idx_scale * vix_mult

    # Shift prior-session bars by today's overnight gap when active session bars exist so overnight gaps
    # never fabricate fake bullish/bearish EMA crossovers or RSI overbought signals at morning open.
    bars_for_5m = valid_bars
    n_prior = max(0, len(valid_bars) - len(today_bars))
    if today_bars and n_prior > 0 and not (is_pre_open and is_prior_session_bars):
        prior_close_bar = valid_bars[n_prior - 1]["close"]
        today_open_bar = today_bars[0]["open"]
        gap_shift = today_open_bar - prior_close_bar
        if abs(gap_shift) >= (5.0 * idx_scale):
            bars_for_5m = [
                {
                    "timestamp": b["timestamp"],
                    "open": b["open"] + gap_shift,
                    "high": b["high"] + gap_shift,
                    "low": b["low"] + gap_shift,
                    "close": b["close"] + gap_shift,
                }
                for b in valid_bars[:n_prior]
            ] + valid_bars[n_prior:]

    def _agg_5m_ohlc(src_bars: List[Dict[str, Any]]) -> List[Dict[str, float]]:
        if not src_bars:
            return []
        if src_bars[-1]["timestamp"] > 0:
            bk: Dict[int, Dict[str, float]] = {}
            for b in src_bars:
                b_idx = int(b["timestamp"] // 300) if b["timestamp"] > 0 else 0
                cur_b = bk.get(b_idx)
                if cur_b is None:
                    bk[b_idx] = {"open": b["open"], "high": b["high"], "low": b["low"], "close": b["close"]}
                else:
                    cur_b["high"] = max(cur_b["high"], b["high"])
                    cur_b["low"] = min(cur_b["low"], b["low"])
                    cur_b["close"] = b["close"]
            return [bk[k] for k in sorted(bk.keys())]
        res: List[Dict[str, float]] = []
        for i in range(0, len(src_bars), 5):
            chunk = src_bars[i : i + 5]
            res.append({
                "open": chunk[0]["open"],
                "high": max(x["high"] for x in chunk),
                "low": min(x["low"] for x in chunk),
                "close": chunk[-1]["close"],
            })
        return res

    # Aggregate gap-adjusted 5m OHLC bars for EMA, ATR, RSI, ADX & intraday same-session Market Structure
    bars_5m_ohlc = _agg_5m_ohlc(bars_for_5m)
    today_5m_ohlc = _agg_5m_ohlc(today_bars) if (today_bars and n_prior > 0) else bars_5m_ohlc

    bars_5m = [b["close"] for b in bars_5m_ohlc]
    if bars_5m and bar_spot > 0:
        bars_5m[-1] = bar_spot
        bars_5m_ohlc[-1]["close"] = bar_spot
        bars_5m_ohlc[-1]["high"] = max(bars_5m_ohlc[-1]["high"], bar_spot)
        bars_5m_ohlc[-1]["low"] = min(bars_5m_ohlc[-1]["low"], bar_spot)
        if today_5m_ohlc and today_5m_ohlc is not bars_5m_ohlc:
            today_5m_ohlc[-1]["close"] = bar_spot
            today_5m_ohlc[-1]["high"] = max(today_5m_ohlc[-1]["high"], bar_spot)
            today_5m_ohlc[-1]["low"] = min(today_5m_ohlc[-1]["low"], bar_spot)

    ema9 = _calc_ema(bars_5m, 9)
    ema21 = _calc_ema(bars_5m, 21) if len(bars_5m) >= 10 else None
    ema_tol = round(1.5 * idx_scale, 2)
    if ema9 is not None and ema21 is not None:
        if ema9 > ema21 + ema_tol:
            ema_cross = "BULLISH"
        elif ema9 < ema21 - ema_tol:
            ema_cross = "BEARISH"
        else:
            ema_cross = "FLAT"
    else:
        ema_cross = "UNAVAILABLE"

    atr_5m, adx_5m, plus_di, minus_di = _calc_atr_adx(bars_5m_ohlc, period=14)
    rsi14_5m = _calc_rsi(bars_5m, period=14)

    # Same-session Market Structure (never compare yesterday's swings against today's open)
    market_structure = "COMPRESSION"
    if len(today_5m_ohlc) >= 6:
        s1_h = max(b["high"] for b in today_5m_ohlc[-6:-3])
        s2_h = max(b["high"] for b in today_5m_ohlc[-3:])
        s1_l = min(b["low"] for b in today_5m_ohlc[-6:-3])
        s2_l = min(b["low"] for b in today_5m_ohlc[-3:])
        if s2_h > s1_h + (2.0 * idx_scale) and s2_l >= s1_l - (2.0 * idx_scale):
            market_structure = "HH_HL_UPTREND"
        elif s2_l < s1_l - (2.0 * idx_scale) and s2_h <= s1_h + (2.0 * idx_scale):
            market_structure = "LH_LL_DOWNTREND"
    elif is_open is True and today_bars:
        if len(today_bars) >= 12:
            mid_i = len(today_bars) // 2
            s1_h = max(b["high"] for b in today_bars[:mid_i])
            s2_h = max(b["high"] for b in today_bars[mid_i:])
            s1_l = min(b["low"] for b in today_bars[:mid_i])
            s2_l = min(b["low"] for b in today_bars[mid_i:])
            if s2_h > s1_h + (2.0 * idx_scale) and s2_l >= s1_l - (2.0 * idx_scale):
                market_structure = "HH_HL_UPTREND"
            elif s2_l < s1_l - (2.0 * idx_scale) and s2_h <= s1_h + (2.0 * idx_scale):
                market_structure = "LH_LL_DOWNTREND"
        else:
            market_structure = "OPENING_STRUCTURE_FORMING"

    # 15m Opening Range Breakout (ORB) & Opening Gap Classifier
    orb_high, orb_low, orb_state = 0.0, 0.0, ("OPENING_RANGE_FORMING" if (is_open is True and tick_open > 0) else "INSUFFICIENT_BARS")
    gap_pts, gap_pct, gap_type = 0.0, 0.0, "BALANCED_OPEN"
    if is_pre_open and is_prior_session_bars and tick_open > 0:
        day_open_px = float(tick_open)
    else:
        day_open_px = float(today_bars[0].get("open") or tick_open or spot) if today_bars else float(tick_open or 0.0)
    if prev_close > 0 and day_open_px > 0 and (today_bars or is_open is True or is_pre_open):
        gap_pts = round(day_open_px - prev_close, 2)
        gap_pct = round((gap_pts / prev_close) * 100.0, 2)
    if today_bars:
        orb_slice = today_bars[:15]
        orb_high = round(max(b["high"] for b in orb_slice), 2)
        orb_low = round(min(b["low"] for b in orb_slice), 2)
        if len(today_bars) >= 15 and spot > 0:
            if spot > orb_high + (3.0 * idx_scale):
                orb_state = "ABOVE_ORB_HIGH"
            elif spot < orb_low - (3.0 * idx_scale):
                orb_state = "BELOW_ORB_LOW"
            else:
                orb_state = "INSIDE_ORB"
        elif today_bars:
            orb_state = "OPENING_RANGE_FORMING"

    if (today_bars or is_open is True) and prev_close > 0 and day_open_px > 0:
        if gap_pct >= 0.35:
            gap_type = "GAP_UP_AND_GO" if (spot > vwap and orb_state == "ABOVE_ORB_HIGH") else (
                "GAP_UP_FILLING" if (vwap > 0 and spot < vwap) else "GAP_UP_HOLDING"
            )
        elif gap_pct <= -0.35:
            gap_type = "GAP_DOWN_AND_GO" if (vwap > 0 and spot < vwap and orb_state == "BELOW_ORB_LOW") else (
                "GAP_DOWN_FILLING" if (vwap > 0 and spot > vwap) else "GAP_DOWN_HOLDING"
            )

    # Session VWAP dispersion sigma & z-score
    vwap_sigma, vwap_zscore = 0.0, 0.0
    if vwap > 0 and today_bars and spot > 0:
        sq_diffs = [(b["close"] - vwap) ** 2 for b in today_bars if b["close"] > 0]
        if len(sq_diffs) >= 5:
            vwap_sigma = round(max(5.0 * idx_scale, math.sqrt(sum(sq_diffs) / len(sq_diffs))), 2)
            vwap_zscore = round((spot - vwap) / vwap_sigma, 2)

    runway_to_vwap = round(vwap - spot, 2) if (vwap > 0 and spot > 0) else 0.0

    # Scaled exhaustion thresholds: require BOTH intraday swing extension AND meaningful VWAP stretch
    # so early V-bottom/top wicks do not trigger false exhaustion blocks right on VWAP reclaim.
    ext_thresh = round(135.0 * scale, 1)
    rebound_cap = round(35.0 * scale, 1)
    pdl_pdh_pad = round(15.0 * idx_scale, 1)
    mom_burst = round(35.0 * scale, 1)
    vwap_ext_cap = round(55.0 * scale, 1)
    vwap_bear_extended = (vwap <= 0.0) or ((vwap - spot) >= vwap_ext_cap)
    vwap_bull_extended = (vwap <= 0.0) or ((spot - vwap) >= vwap_ext_cap)
    gap_up_filling = gap_pct >= 0.45 and prev_close > 0 and spot > (prev_close + 15.0 * idx_scale) and mom_15m <= (-35.0 * scale)
    gap_down_filling = gap_pct <= -0.45 and prev_close > 0 and spot < (prev_close - 15.0 * idx_scale) and mom_15m >= (35.0 * scale)

    # Late-chase exhaustion flags (calibrated for gap-fills & V-reversals so real VWAP reclaims aren't trapped)
    late_put_chase = bool(
        spot > 0
        and day_high > 0
        and day_low > 0
        and not gap_up_filling
        and vwap_bear_extended
        and drop_from_day_high >= ext_thresh
        and bounce_from_day_low <= rebound_cap
        and (pdl <= 0 or spot > pdl + pdl_pdh_pad)
        and mom_5m > -mom_burst
    )
    late_call_chase = bool(
        spot > 0
        and day_high > 0
        and day_low > 0
        and not gap_down_filling
        and vwap_bull_extended
        and bounce_from_day_low >= ext_thresh
        and drop_from_day_high <= rebound_cap
        and (pdh <= 0 or spot < pdh - pdl_pdh_pad)
        and mom_5m < mom_burst
    )

    above_ema9 = ema9 is None or spot >= ema9 - (2.0 * idx_scale)
    below_ema9 = ema9 is None or spot <= ema9 + (2.0 * idx_scale)
    scalp_5m_th = round(22.0 * idx_scale, 1)
    imp_5m_th = round(20.0 * idx_scale, 1)
    mom_15m_th = round(35.0 * idx_scale, 1)
    swing_th = round(35.0 * idx_scale, 1)
    grind_low_th = round(65.0 * idx_scale, 1)
    grind_15m_th = round(12.0 * idx_scale, 1)
    grind_5m_th = round(2.0 * idx_scale, 1)

    if (mom_5m >= scalp_5m_th or mom_15m >= mom_15m_th) and bounce_30m_low >= swing_th and above_ema9 and runway_to_vwap >= swing_th:
        st_regime = "BULLISH_REVERSAL_SCALP"
    elif (mom_5m >= imp_5m_th or mom_15m >= mom_15m_th) and above_ema9:
        st_regime = "BULLISH_IMPULSE"
    elif ema_cross == "BULLISH" and above_ema9 and mom_15m >= grind_15m_th and mom_5m >= grind_5m_th and (bounce_from_day_low >= grind_low_th or bounce_30m_low >= swing_th):
        st_regime = "BULLISH_TREND_GRIND"
    elif (mom_5m <= -scalp_5m_th or mom_15m <= -mom_15m_th) and drop_30m_high >= swing_th and below_ema9 and runway_to_vwap <= -swing_th:
        st_regime = "BEARISH_REJECTION_SCALP"
    elif (mom_5m <= -imp_5m_th or mom_15m <= -mom_15m_th) and below_ema9:
        st_regime = "BEARISH_IMPULSE"
    elif ema_cross == "BEARISH" and below_ema9 and mom_15m <= -grind_15m_th and mom_5m <= -grind_5m_th and (drop_from_day_high >= grind_low_th or drop_30m_high >= swing_th):
        st_regime = "BEARISH_TREND_GRIND"
    else:
        st_regime = "RANGE_CHOP"

    return {
        "momentum_5m_pts": mom_5m,
        "momentum_15m_pts": mom_15m,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema_cross_5m": ema_cross,
        "atr_5m_pts": atr_5m,
        "rsi14_5m": rsi14_5m,
        "adx14_5m": adx_5m,
        "plus_di_5m": plus_di,
        "minus_di_5m": minus_di,
        "market_structure": market_structure,
        "orb_high": orb_high,
        "orb_low": orb_low,
        "orb_state": orb_state,
        "gap_pts": gap_pts,
        "gap_pct": gap_pct,
        "gap_type": gap_type,
        "vwap_sigma_pts": vwap_sigma,
        "vwap_zscore": vwap_zscore,
        "swing_30m_high": swing_30_high,
        "swing_30m_low": swing_30_low,
        "bounce_from_30m_low_pts": bounce_30m_low,
        "drop_from_30m_high_pts": drop_30m_high,
        "day_high": day_high,
        "day_low": day_low,
        "drop_from_day_high_pts": drop_from_day_high,
        "bounce_from_day_low_pts": bounce_from_day_low,
        "runway_to_vwap_pts": runway_to_vwap,
        "late_put_chase": late_put_chase,
        "late_call_chase": late_call_chase,
        "short_term_regime": st_regime,
        "bars_5m_count": len(bars_5m),
        "bars_session_date": latest_bar_day or None,
        "is_prior_session_bars": is_prior_session_bars,
    }


def compute_institutional_quant_intel(state_dict: Dict[str, Any]) -> Dict[str, Any]:
    """
    Computes institutional options-desk positioning intelligence:
    - Dealer Gamma Regime (Long-Gamma Mean Revert vs Short-Gamma Accelerator) & Max Pain Pin Risk
    - Live ATM Straddle & 0.85x Market-Implied Expected Move
    - Core ATM±3 CE vs PE ΔOI Flow Skew (Call Writing Cap vs Put Writing Floor vs Short Covering)
    - Weight-Adjusted Heavyweight Index Leadership & Synthesized Quant Playbook
    """
    indices = state_dict.get("indices", {}) or {}
    nifty = indices.get("NIFTY50", {}) or {}
    bank = indices.get("BANKNIFTY", {}) or {}
    opt = state_dict.get("options_data", {}) or {}
    exp_ctx = state_dict.get("expiry_context", {}) or {}
    hw = state_dict.get("heavyweights") or {}
    st = nifty.get("short_term") or {}
    of = state_dict.get("orderflow", {}) or {}

    spot = float(nifty.get("ltp") or 0.0)
    nifty_chg = float(nifty.get("day_change_pct") or 0.0)
    bank_chg = float(bank.get("day_change_pct") or 0.0)
    gex = float(opt.get("NIFTY_GEX") or 0.0)
    max_pain = float(opt.get("NIFTY_MAXPAIN") or 0.0)
    dte_nifty = exp_ctx.get("dte_nifty")
    chain = (opt.get("chain") or {}).get("NIFTY") or {}

    if gex >= 25e9:
        gamma_regime = "LONG_GAMMA_PIN"
    elif gex <= -25e9:
        gamma_regime = "SHORT_GAMMA_ACCELERATOR"
    else:
        gamma_regime = "NEUTRAL_GAMMA"

    mp_dist = round(spot - max_pain, 2) if (spot > 0 and max_pain > 0) else 0.0
    is_exp = bool(dte_nifty is not None and float(dte_nifty) < 0.6)
    if gamma_regime == "LONG_GAMMA_PIN" and max_pain > 0 and abs(mp_dist) <= 55.0 and is_exp:
        pin_risk = "HIGH"
    elif gamma_regime == "LONG_GAMMA_PIN" and max_pain > 0 and abs(mp_dist) <= 75.0:
        pin_risk = "MODERATE"
    else:
        pin_risk = "LOW"

    # ATM Straddle, IV Skew & ATM±3 Core ΔOI Skew
    atm_straddle = 0.0
    implied_move = 0.0
    ce_iv_atm = 0.0
    pe_iv_atm = 0.0
    iv_skew_pct = 0.0
    ce_doi_core = 0
    pe_doi_core = 0
    if spot > 0 and chain:
        atm = int(round(spot / 50.0)) * 50
        atm_ce = chain.get(f"{atm}CE") or {}
        atm_pe = chain.get(f"{atm}PE") or {}
        ce_p = float(atm_ce.get("ltp") or 0.0)
        pe_p = float(atm_pe.get("ltp") or 0.0)
        ce_iv_atm = round(float(atm_ce.get("iv") or 0.0), 2)
        pe_iv_atm = round(float(atm_pe.get("iv") or 0.0), 2)
        if ce_iv_atm > 0 and pe_iv_atm > 0:
            iv_skew_pct = round(pe_iv_atm - ce_iv_atm, 2)
        if ce_p > 0 and pe_p > 0:
            atm_straddle = round(ce_p + pe_p, 2)
            implied_move = round(0.85 * atm_straddle, 1)

        core_set = {atm + (i * 50) for i in range(-3, 4)}
        for k, v in chain.items():
            digits = "".join(ch for ch in k if ch.isdigit())
            strike = int(digits) if digits else 0
            if strike not in core_set:
                continue
            doi = int((v or {}).get("delta_oi") or 0)
            if k.endswith("CE"):
                ce_doi_core += doi
            elif k.endswith("PE"):
                pe_doi_core += doi

    ce_oi_shift_15m = int(opt.get("NIFTY_CE_OI_SHIFT_15M") or 0)
    pe_oi_shift_15m = int(opt.get("NIFTY_PE_OI_SHIFT_15M") or 0)
    ce_unwinding_15m = ce_oi_shift_15m <= -500_000
    pe_unwinding_15m = pe_oi_shift_15m <= -500_000
    if ce_unwinding_15m and pe_unwinding_15m:
        oi_unwind_signal = "TWO_SIDED_UNWIND"
    elif ce_unwinding_15m:
        oi_unwind_signal = "CALL_WRITERS_UNWINDING"
    elif pe_unwinding_15m:
        oi_unwind_signal = "PUT_WRITERS_UNWINDING"
    else:
        oi_unwind_signal = "NONE"

    if (ce_doi_core < -150_000 and pe_doi_core > 0) or (
        ce_oi_shift_15m <= -1_000_000 and pe_doi_core >= 0 and ce_oi_shift_15m < pe_oi_shift_15m
    ):
        oi_flow_bias = "CALL_SHORT_COVERING"
    elif (pe_doi_core < -150_000 and ce_doi_core > 0) or (
        pe_oi_shift_15m <= -1_000_000 and ce_doi_core >= 0 and pe_oi_shift_15m < ce_oi_shift_15m
    ):
        oi_flow_bias = "PUT_UNWINDING_CAPITULATION"
    elif ce_doi_core > 200_000 and ce_doi_core >= max(pe_doi_core * 1.45, pe_doi_core + 200_000) and not ce_unwinding_15m:
        oi_flow_bias = "CALL_WRITING_CAP"
    elif pe_doi_core > 200_000 and pe_doi_core >= max(ce_doi_core * 1.45, ce_doi_core + 200_000) and not pe_unwinding_15m:
        oi_flow_bias = "PUT_WRITING_FLOOR"
    elif ce_doi_core > 250_000 and pe_doi_core > 250_000:
        oi_flow_bias = "STRADDLE_WRITING_PIN"
    else:
        oi_flow_bias = "BALANCED_FLOW"

    vix_chg_pct = float((indices.get("INDIAVIX") or {}).get("pct_change") or 0.0)
    drop_day_hi = float(st.get("drop_from_day_high_pts") or 0.0)
    bounce_day_lo = float(st.get("bounce_from_day_low_pts") or 0.0)
    if gamma_regime == "LONG_GAMMA_PIN" and oi_flow_bias == "STRADDLE_WRITING_PIN":
        seller_trap_risk = "HIGH_STRADDLE_PIN"
    elif not pe_unwinding_15m and (
        (oi_flow_bias == "PUT_WRITING_FLOOR" and gamma_regime == "LONG_GAMMA_PIN")
        or (pe_doi_core >= 5_000_000 and drop_day_hi >= 220.0 and vix_chg_pct <= 0.5)
    ):
        seller_trap_risk = "HIGH_PUT_WRITER_FLOOR"
    elif not ce_unwinding_15m and (
        (oi_flow_bias == "CALL_WRITING_CAP" and gamma_regime == "LONG_GAMMA_PIN")
        or (ce_doi_core >= 5_000_000 and bounce_day_lo >= 220.0 and vix_chg_pct <= 0.5)
    ):
        seller_trap_risk = "HIGH_CALL_WRITER_CAP"
    else:
        seller_trap_risk = "LOW"

    # Weighted heavyweight return vs raw simple average
    weighted_num = 0.0
    weighted_den = 0.0
    simple_sum = 0.0
    hw_cnt = 0
    for item in hw.values():
        if not isinstance(item, dict):
            continue
        chg = float(item.get("day_change_pct") or 0.0)
        wt = float(item.get("weight") or 0.0)
        simple_sum += chg
        hw_cnt += 1
        if wt > 0:
            weighted_num += wt * chg
            weighted_den += wt
    hw_weighted_chg = round(weighted_num / weighted_den, 2) if weighted_den > 0 else (round(simple_sum / hw_cnt, 2) if hw_cnt > 0 else 0.0)

    bn_rel_strength = round(bank_chg - nifty_chg, 2)
    st_regime = str(st.get("short_term_regime") or "RANGE_CHOP")
    dcvd = int(of.get("delta_nifty_cvd_1m") or 0)
    orb_state = str(st.get("orb_state") or "INSUFFICIENT_BARS")
    gap_type = str(st.get("gap_type") or "BALANCED_OPEN")

    if pin_risk == "HIGH" and st_regime == "RANGE_CHOP":
        playbook = "GAMMA_PIN_THETA_TRAP"
    elif gamma_regime == "SHORT_GAMMA_ACCELERATOR" and st_regime in ("BULLISH_IMPULSE", "BEARISH_IMPULSE"):
        playbook = "SHORT_GAMMA_TREND_CASCADE"
    elif gap_type in ("GAP_UP_AND_GO", "GAP_DOWN_AND_GO") and st_regime != "RANGE_CHOP" and pin_risk != "HIGH":
        playbook = "ORB_GAP_GO_TREND"
    elif gap_type in ("GAP_UP_FILLING", "GAP_DOWN_FILLING") and abs(dcvd) > 0:
        playbook = "GAP_FILL_MEAN_REVERT"
    elif st_regime in ("BULLISH_REVERSAL_SCALP", "BEARISH_REJECTION_SCALP") and pin_risk != "HIGH":
        playbook = "SCALP_REVERSAL_WITH_FLOW"
    elif st_regime in ("BULLISH_TREND_GRIND", "BEARISH_TREND_GRIND") and abs(dcvd) > 0 and pin_risk != "HIGH":
        playbook = "TREND_GRIND_CONTINUATION"
    elif gamma_regime == "LONG_GAMMA_PIN" and oi_flow_bias == "STRADDLE_WRITING_PIN":
        playbook = "MEAN_REVERT_RANGE_FADE"
    elif abs(dcvd) >= 1000 and abs(float(st.get("momentum_5m_pts") or 0.0)) >= 20.0:
        playbook = "VWAP_ORDERFLOW_EXPANSION"
    else:
        playbook = "PATIENT_STRUCTURE_MONITOR"

    # Mirror RiskManager's v_rev_call / v_rev_put post-compression ORB breakout exception
    ema_c_brk = str(st.get("ema_cross_5m") or "").upper()
    mkt_st_brk = str(st.get("market_structure") or "").upper()
    mom5_brk = float(st.get("momentum_5m_pts") or 0.0)
    mom15_brk = float(st.get("momentum_15m_pts") or 0.0)
    rsi_brk = float(st.get("rsi14_5m") or 50.0)
    if (
        orb_state == "ABOVE_ORB_HIGH"
        and ema_c_brk == "BULLISH"
        and mkt_st_brk == "HH_HL_UPTREND"
        and mom15_brk >= 40.0
        and 10.0 <= mom5_brk < 55.0
        and rsi_brk < 76.0
        and dcvd >= 2000
        and seller_trap_risk == "LOW"
    ):
        breakout_override = "CALL_BREAKOUT_ADX_WAIVED"
    elif (
        orb_state == "BELOW_ORB_LOW"
        and ema_c_brk == "BEARISH"
        and mkt_st_brk == "LH_LL_DOWNTREND"
        and mom15_brk <= -40.0
        and -55.0 < mom5_brk <= -10.0
        and rsi_brk > 24.0
        and dcvd <= -2000
        and seller_trap_risk == "LOW"
    ):
        breakout_override = "PUT_BREAKOUT_ADX_WAIVED"
    else:
        breakout_override = "NONE"

    return {
        "gamma_regime": gamma_regime,
        "max_pain_dist_pts": mp_dist,
        "pin_risk": pin_risk,
        "atm_straddle_px": atm_straddle,
        "implied_move_pts": implied_move,
        "ce_iv_atm": ce_iv_atm,
        "pe_iv_atm": pe_iv_atm,
        "iv_skew_pct": iv_skew_pct,
        "expected_upper": round(spot + implied_move, 1) if (spot > 0 and implied_move > 0) else 0.0,
        "expected_lower": round(spot - implied_move, 1) if (spot > 0 and implied_move > 0) else 0.0,
        "ce_oi_delta_core": ce_doi_core,
        "pe_oi_delta_core": pe_doi_core,
        "ce_oi_shift_15m": ce_oi_shift_15m,
        "pe_oi_shift_15m": pe_oi_shift_15m,
        "oi_unwind_signal": oi_unwind_signal,
        "oi_flow_bias": oi_flow_bias,
        "seller_trap_risk": seller_trap_risk,
        "breakout_momentum_override": breakout_override,
        "hw_weighted_chg_pct": hw_weighted_chg,
        "banknifty_rel_strength_pct": bn_rel_strength,
        "orb_state": orb_state,
        "gap_type": gap_type,
        "atr_5m_pts": st.get("atr_5m_pts"),
        "adx_5m": st.get("adx14_5m"),
        "rsi_5m": st.get("rsi14_5m"),
        "market_structure": st.get("market_structure"),
        "vwap_zscore": st.get("vwap_zscore"),
        "quant_playbook": playbook,
    }


def compute_spot_eq_vwap(spot: float, vwap_val: float, futures_premium: float) -> float:
    """Projects Futures VWAP into Spot-equivalent coordinates when material Futures carry exists."""
    if spot <= 0 or vwap_val <= 0:
        return round(vwap_val, 2) if vwap_val > 0 else round(spot, 2)
    if abs(futures_premium) > 5.0:
        shifted = vwap_val - futures_premium
        if shifted > 0 and abs(shifted - spot) < spot * 0.08:
            return round(shifted, 2)
    return round(vwap_val, 2)


def compute_32_factor_audit(state_dict: Dict[str, Any]) -> Dict[str, Any]:
    """
    Deterministically evaluates all 32 market intelligence dimensions from live telemetry.
    Ensures summary_metrics.total_factors_evaluated is always 32 (never miscounted as 12)
    and lagging macro inputs never veto live intraday breakouts/breakdowns.
    """
    indices = state_dict.get("indices", {})
    nifty = indices.get("NIFTY50", {})
    bank = indices.get("BANKNIFTY", {})
    it_idx = indices.get("NIFTYIT", {})
    vix = indices.get("INDIAVIX", {})
    of = state_dict.get("orderflow", {})
    opt = state_dict.get("options_data", {})
    chain = (opt.get("chain") or {}).get("NIFTY") or {}
    hw = state_dict.get("heavyweights") or {}
    macro = state_dict.get("macro") or {}
    inst = state_dict.get("institutional") or {}
    prev_ohlc = (state_dict.get("prev_ohlc") or {}).get("NIFTY50") or {}
    session_ctx = state_dict.get("session_context") or get_market_session_context()
    is_open = bool(session_ctx.get("is_market_open"))

    nifty_spot = float(nifty.get("ltp") or 0.0)
    nifty_chg_pct = float(nifty.get("day_change_pct") or 0.0)
    bank_chg_pct = float(bank.get("day_change_pct") or 0.0)
    it_chg_pct = float(it_idx.get("day_change_pct") or 0.0)
    vwap = float(nifty.get("vwap") or 0.0)
    spot_eq_vwap = float(nifty.get("spot_eq_vwap") or 0.0)
    vwap_ref = spot_eq_vwap if spot_eq_vwap > 0 else vwap
    raw_dist = nifty.get("dist_to_vwap")
    dist_vwap = float(raw_dist) if raw_dist is not None else (nifty_spot - vwap_ref if nifty_spot and vwap_ref else 0.0)
    fut_ltp = float(nifty.get("futures_ltp") or 0.0)
    fut_prem = float(nifty.get("futures_premium") or 0.0)
    fut_vol = int(nifty.get("volume") or 0)
    d_vol = int(nifty.get("delta_volume") or 0)
    vix_ltp = float(vix.get("ltp") or 0.0)
    vix_chg = float(vix.get("pct_change") or 0.0)

    # Pick nearest ATM CE and PE contracts deterministically
    atm_ce, atm_pe, atm_ce_key, atm_pe_key = {}, {}, "", ""
    if nifty_spot > 0 and chain:
        best_ce_d, best_pe_d = float("inf"), float("inf")
        for ck, cv in chain.items():
            digits = "".join(ch for ch in ck if ch.isdigit())
            strike = float(digits) if digits else 0.0
            diff = abs(strike - nifty_spot) if strike > 0 else float("inf")
            if ck.endswith("CE") and diff < best_ce_d:
                best_ce_d, atm_ce, atm_ce_key = diff, cv, ck
            elif ck.endswith("PE") and diff < best_pe_d:
                best_pe_d, atm_pe, atm_pe_key = diff, cv, ck

    # Identify top CE/PE OI walls
    top_ce_key, top_ce_oi, top_pe_key, top_pe_oi = "", 0, "", 0
    for ck, cv in chain.items():
        oi_val = int(cv.get("oi") or 0)
        if ck.endswith("CE") and oi_val > top_ce_oi:
            top_ce_key, top_ce_oi = ck, oi_val
        elif ck.endswith("PE") and oi_val > top_pe_oi:
            top_pe_key, top_pe_oi = ck, oi_val

    def _f(
        fid: int,
        name: str,
        category: str,
        available: bool,
        value: str,
        evidence: str,
        critical: bool = True,
        stale: bool = False,
    ) -> Dict[str, Any]:
        status = "UNAVAILABLE" if not available else ("CONFLICTING" if stale else "AVAILABLE")
        return {
            "id": fid,
            "name": name,
            "category": category,
            "status": status,
            "value": value,
            "evidence": evidence if available else "MISSING",
            "critical": critical,
            "stale": stale,
        }

    factors: list[Dict[str, Any]] = []
    # A: Spot & Futures (1-5)
    def _day_dir_with_intraday_check(chg_pct: float, idx_dict: dict, pct_thr: float, m15_thr: float, m5_thr: float) -> str:
        raw = "BULLISH" if chg_pct >= pct_thr else ("BEARISH" if chg_pct <= -pct_thr else "NEUTRAL")
        idx_st = (idx_dict or {}).get("short_term") or {}
        if not idx_st or raw == "NEUTRAL":
            return raw
        cross = str(idx_st.get("ema_cross_5m") or "")
        m15 = float(idx_st.get("momentum_15m_pts") or 0.0)
        m5 = float(idx_st.get("momentum_5m_pts") or 0.0)
        # Neutralize stale morning % change only when BOTH 15m and 5m orderflow confirm an active reversal
        if raw == "BULLISH" and cross == "BEARISH" and m15 <= -m15_thr and m5 <= -m5_thr:
            return "NEUTRAL"
        if raw == "BEARISH" and cross == "BULLISH" and m15 >= m15_thr and m5 >= m5_thr:
            return "NEUTRAL"
        return raw

    ev_spot = "BULLISH" if nifty_chg_pct >= 0.25 else ("BEARISH" if nifty_chg_pct <= -0.25 else "NEUTRAL")
    factors.append(_f(1, "Nifty 50 Spot", "Spot & Futures", nifty_spot > 0, f"{nifty_spot:.2f} ({nifty_chg_pct:+.2f}%)", ev_spot, True))
    ev_bn = _day_dir_with_intraday_check(bank_chg_pct, bank, 0.25, 50.0, 25.0)
    factors.append(_f(2, "BankNifty Spot", "Spot & Futures", float(bank.get("ltp") or 0) > 0, f"{float(bank.get('ltp') or 0):.2f} ({bank_chg_pct:+.2f}%)", ev_bn, True))

    fut_dte = (state_dict.get("expiry_context") or {}).get("dte_nifty_fut")
    if fut_dte is not None and nifty_spot > 0:
        fair_carry = nifty_spot * 0.0675 * (min(max(float(fut_dte), 0.5), 38.0) / 365.0)
    else:
        fair_carry = nifty_spot * 0.0040 if (nifty_spot > 0 and fut_prem > 25.0) else 0.0
    adj_basis = fut_prem - fair_carry
    carry_tag = f" | dte {fut_dte:.0f}d" if fut_dte is not None else ""
    if session_ctx.get("market_session") == "PRE_OPEN":
        ev_basis = "NEUTRAL"
        basis_val = f"Prem {fut_prem:+.1f} (Pre-open fut pending 09:15{carry_tag})"
    else:
        ev_basis = "BULLISH" if adj_basis >= 15.0 else ("BEARISH" if adj_basis <= -15.0 else "NEUTRAL")
        basis_val = f"Prem {fut_prem:+.1f} (adj {adj_basis:+.1f}{carry_tag})"
    factors.append(_f(3, "Futures Cost-of-Carry Basis", "Spot & Futures", fut_ltp > 0, basis_val, ev_basis, True))

    ev_vwap = "BULLISH" if dist_vwap >= 20.0 else ("BEARISH" if dist_vwap <= -20.0 else "NEUTRAL")
    vwap_lbl = f"SpotEq {vwap_ref:.1f} ({dist_vwap:+.1f} pts | Fut {vwap:.1f})" if (spot_eq_vwap > 0 and abs(vwap - vwap_ref) > 1.0) else f"VWAP {vwap_ref:.1f} ({dist_vwap:+.1f} pts)"
    factors.append(_f(4, "VWAP Trend & Distance", "Spot & Futures", vwap_ref > 0 and nifty_spot > 0, vwap_lbl, ev_vwap, True))
    st_ref = nifty.get("short_term") or {}
    d_price = float(nifty.get("delta_price_1m") or 0.0)
    mom5_v = float(st_ref.get("momentum_5m_pts") or 0.0)
    intra_dir = mom5_v if abs(mom5_v) >= 12.0 else (d_price if abs(d_price) >= 4.0 else dist_vwap)
    ev_vol = "BULLISH" if (d_vol > 0 and intra_dir > 5.0) else ("BEARISH" if (d_vol > 0 and intra_dir < -5.0) else "NEUTRAL")
    factors.append(_f(5, "Futures Volume & ΔVol", "Spot & Futures", fut_vol > 0, f"Vol {fut_vol/100000:.1f}L (Δ {d_vol:+d})", ev_vol, is_open))

    # B: Options & Greeks (6-16)
    ce_ltp = float(atm_ce.get("ltp") or 0.0)
    pe_ltp = float(atm_pe.get("ltp") or 0.0)
    ce_dltp = float(atm_ce.get("delta_ltp_1m") or 0.0)
    pe_dltp = float(atm_pe.get("delta_ltp_1m") or 0.0)
    factors.append(_f(6, f"ATM Call ({atm_ce_key or 'CE'})", "Options & Greeks", ce_ltp > 0, f"LTP ₹{ce_ltp:.2f} (Δ1m {ce_dltp:+.2f})", "BULLISH" if ce_dltp > 1.5 else ("BEARISH" if ce_dltp < -1.5 else "NEUTRAL"), True))
    factors.append(_f(7, f"ATM Put ({atm_pe_key or 'PE'})", "Options & Greeks", pe_ltp > 0, f"LTP ₹{pe_ltp:.2f} (Δ1m {pe_dltp:+.2f})", "BEARISH" if pe_dltp > 1.5 else ("BULLISH" if pe_dltp < -1.5 else "NEUTRAL"), True))

    call_wall_strike = float("".join(ch for ch in top_ce_key if ch.isdigit()) or 0)
    put_wall_strike = float("".join(ch for ch in top_pe_key if ch.isdigit()) or 0)
    wall_zone = max(25.0, nifty_spot * 0.0035) if nifty_spot > 0 else 80.0
    if call_wall_strike > 0 and nifty_spot > 0:
        if nifty_spot > call_wall_strike + 15.0:
            ev_cw = "BULLISH"  # Breakout above Call OI Wall triggers short covering
        elif nifty_spot >= call_wall_strike - wall_zone:
            ev_cw = "BEARISH"  # Approaching overhead Call OI Wall resistance
        else:
            ev_cw = "NEUTRAL"
    else:
        ev_cw = "NEUTRAL"
    if put_wall_strike > 0 and nifty_spot > 0:
        if nifty_spot < put_wall_strike - 15.0:
            ev_pw = "BEARISH"  # Breakdown below Put OI Wall support
        elif nifty_spot <= put_wall_strike + wall_zone:
            ev_pw = "BULLISH"  # Defending Put OI Wall floor
        else:
            ev_pw = "NEUTRAL"
    else:
        ev_pw = "NEUTRAL"
    factors.append(_f(8, "Overhead Call OI Wall", "Options & Greeks", bool(top_ce_key), f"{top_ce_key or 'N/A'} OI {top_ce_oi/1e6:.2f}M", ev_cw, False))
    pe_doi = int(atm_pe.get("delta_oi") or 0)
    pe_unwind_thresh = -325_000 if max(top_ce_oi, top_pe_oi) > 500_000 else -50_000
    ev_pw_flow = "BEARISH" if pe_doi < pe_unwind_thresh else ev_pw
    factors.append(_f(9, "Put Wall & ATM ΔOI Flow", "Options & Greeks", bool(top_pe_key), f"{top_pe_key or 'N/A'} OI {top_pe_oi/1e6:.2f}M (ATM dOI {pe_doi:+,})", ev_pw_flow, False))

    sample_opt = atm_pe if ev_spot == "BEARISH" else (atm_ce or atm_pe)
    sample_opt_key = atm_pe_key if sample_opt is atm_pe else (atm_ce_key or atm_pe_key)
    delta_v = float(sample_opt.get("delta") or 0.0)
    ev_delta = ("BULLISH" if (sample_opt is atm_ce and delta_v >= 0.58) else ("BEARISH" if (sample_opt is atm_pe and abs(delta_v) >= 0.58) else "NEUTRAL")) if delta_v != 0 else "NEUTRAL"
    factors.append(_f(10, "ATM Option Delta", "Options & Greeks", delta_v != 0.0, f"{sample_opt_key or 'ATM'} Δ {delta_v:+.3f}", ev_delta, False))

    gex_val = float(opt.get("NIFTY_GEX") or 0.0)
    if gex_val < -25e9:
        ev_gex = "BULLISH" if (dist_vwap > 20.0 and mom5_v > 5.0) else ("BEARISH" if (dist_vwap < -20.0 and mom5_v < -5.0) else "NEUTRAL")
    else:
        ev_gex = "NEUTRAL"  # Positive GEX dampens moves; short gamma accelerates with trend
    factors.append(_f(11, "Dealer Gamma Exposure (GEX)", "Options & Greeks", gex_val != 0.0, f"GEX {gex_val/1e9:.2f}B", ev_gex, False))
    theta_v = float(sample_opt.get("theta") or 0.0)
    factors.append(_f(12, "Option Theta Decay", "Options & Greeks", theta_v != 0.0, f"Theta {theta_v:.2f}/day", "NEUTRAL", False))
    vega_v = float(sample_opt.get("vega") or 0.0)
    factors.append(_f(13, "Option Vega Sensitivity", "Options & Greeks", vega_v != 0.0, f"Vega {vega_v:.2f}", "NEUTRAL", False))
    iv_v = float(sample_opt.get("iv") or 0.0)
    factors.append(_f(14, "Implied Volatility (ATM IV)", "Options & Greeks", iv_v > 0.0, f"IV {iv_v:.2f}%", "NEUTRAL", False))

    pcr_val = float(of.get("NIFTY_PCR") or 0.0)
    ev_pcr = "BEARISH" if 0 < pcr_val < 0.85 else ("BULLISH" if pcr_val >= 1.15 else "NEUTRAL")
    pcr_desc = "Call-heavy" if 0 < pcr_val < 0.90 else ("Put-heavy" if pcr_val >= 1.15 else "Balanced")
    factors.append(_f(15, "Nifty Put-Call Ratio (PCR)", "Options & Greeks", pcr_val > 0.0, f"PCR {pcr_val:.3f} ({pcr_desc})", ev_pcr, True))

    maxpain = float(opt.get("NIFTY_MAXPAIN") or 0.0)
    ev_mp = "BEARISH" if (maxpain > 0 and nifty_spot < maxpain - 50) else ("BULLISH" if (maxpain > 0 and nifty_spot > maxpain + 50) else "NEUTRAL")
    factors.append(_f(16, "Max Pain Strike Anchor", "Options & Greeks", maxpain > 0.0, f"MaxPain {maxpain:.0f} (Spot {nifty_spot - maxpain:+.0f})", ev_mp, False))

    # C: Orderflow & Microstructure (17-20) — polarity-aware CE vs PE Option OBI
    ce_tbq, ce_tsq = int(atm_ce.get("tbq") or 0), int(atm_ce.get("tsq") or 0)
    pe_tbq, pe_tsq = int(atm_pe.get("tbq") or 0), int(atm_pe.get("tsq") or 0)
    ce_obi = (ce_tbq / ce_tsq) if ce_tsq > 0 else None
    pe_obi = (pe_tbq / pe_tsq) if pe_tsq > 0 else None
    first_hw_imb = next((float(v.get("imbalance") or 1.0) for v in hw.values() if isinstance(v, dict) and v.get("imbalance") is not None), 1.0)

    if ce_obi is not None and pe_obi is not None:
        net_obi = ce_obi / max(pe_obi, 0.05)
        depth_str = f"CE {ce_tbq:,}/{ce_tsq:,} | PE {pe_tbq:,}/{pe_tsq:,}"
        obi_val_str = f"CE/PE Skew {net_obi:.2f}x (CE {ce_obi:.2f}x | PE {pe_obi:.2f}x)"
        ev_obi = "BULLISH" if net_obi > 1.25 else ("BEARISH" if net_obi < 0.80 else "NEUTRAL")
        has_depth = True
    elif pe_obi is not None and (sample_opt is atm_pe or ce_obi is None):
        # High bid queue on a PUT reflects bearish demand / hedging, so >1.2x on PE is BEARISH
        depth_str = f"PE TBQ {pe_tbq:,} / TSQ {pe_tsq:,}"
        obi_val_str = f"PE OBI {pe_obi:.2f}x ({'Put-Bid' if pe_obi >= 1.0 else 'Put-Ask'})"
        ev_obi = "BEARISH" if pe_obi > 1.20 else ("BULLISH" if pe_obi < 0.80 else "NEUTRAL")
        has_depth = True
    elif ce_obi is not None:
        depth_str = f"CE TBQ {ce_tbq:,} / TSQ {ce_tsq:,}"
        obi_val_str = f"CE OBI {ce_obi:.2f}x ({'Call-Bid' if ce_obi >= 1.0 else 'Call-Ask'})"
        ev_obi = "BULLISH" if ce_obi > 1.20 else ("BEARISH" if ce_obi < 0.80 else "NEUTRAL")
        has_depth = True
    else:
        tbq = int(sample_opt.get("tbq") or 0)
        tsq = int(sample_opt.get("tsq") or 0)
        has_depth = (tbq + tsq) > 0
        depth_str = f"TBQ {tbq:,} / TSQ {tsq:,}"
        obi_val_str = f"Eq OBI {first_hw_imb:.2f}x"
        ev_obi = "BULLISH" if first_hw_imb > 1.20 else ("BEARISH" if first_hw_imb < 0.80 else "NEUTRAL")

    factors.append(_f(17, "Level 2 Queue Depth", "Orderflow", has_depth or not is_open, depth_str, "NEUTRAL", False))
    factors.append(_f(18, "Order Book Imbalance (OBI)", "Orderflow", has_depth or first_hw_imb > 0, obi_val_str, ev_obi, False))

    cvd = int(of.get("NIFTY_CVD") or 0)
    dcvd = int(of.get("delta_nifty_cvd_1m") or 0)
    ev_cvd = "BULLISH" if (cvd > 1000 or dcvd > 500) else ("BEARISH" if (cvd < -1000 or dcvd < -500) else "NEUTRAL")
    factors.append(_f(19, "Cumulative Volume Delta (CVD)", "Orderflow", "NIFTY_CVD" in of, f"CVD {cvd:+,} (1m {dcvd:+,})", ev_cvd, is_open))

    spread = float(sample_opt.get("bid_ask_spread") or 0.0)
    bid = float(sample_opt.get("bid") or 0.0)
    ask = float(sample_opt.get("ask") or 0.0)
    factors.append(_f(20, "ATM Bid-Ask Spread", "Orderflow", (bid > 0 and ask > 0) or not is_open, f"Bid ₹{bid:.2f}/Ask ₹{ask:.2f} (sprd {spread:.2f})", "NEUTRAL", False))

    # D: Breadth & Heavyweights (21-26)
    hw_items = list(hw.values())
    adv_hw = sum(1 for v in hw_items if float(v.get("day_change_pct") or 0) > 0.15)
    dec_hw = sum(1 for v in hw_items if float(v.get("day_change_pct") or 0) < -0.15)
    ev_hw = "BULLISH" if adv_hw >= dec_hw + 5 else ("BEARISH" if dec_hw >= adv_hw + 5 else "NEUTRAL")
    expected_hw = int((state_dict.get("heavyweights_meta") or {}).get("count") or len(hw) or 27)
    factors.append(_f(21, "Heavyweights Constituent Flow", "Breadth", len(hw_items) >= 5, f"{len(hw_items)}/{expected_hw} ({adv_hw} Up / {dec_hw} Down)", ev_hw, True))
    hw_ranked = sorted(
        hw_items,
        key=lambda v: (float((v or {}).get("weight") or 0.0) + 1.0) * abs(float((v or {}).get("day_change_pct") or 0.0))
        + float((v or {}).get("weight") or 0.0) * 0.01,
        reverse=True,
    )[:8]
    avg_hw_imb = sum(float(v.get("imbalance") or 1.0) for v in hw_ranked) / max(1, len(hw_ranked))
    factors.append(_f(22, "Heavyweights Depth Imbalance", "Breadth", len(hw_items) > 0, f"Top8 Avg OBI {avg_hw_imb:.2f}x", "BULLISH" if avg_hw_imb > 1.25 else ("BEARISH" if avg_hw_imb < 0.8 else "NEUTRAL"), False))

    ad_ratio = float(of.get("AD_RATIO") or 0.0)
    ad_adv = of.get("AD_ADVANCES") or 0
    ad_dec = of.get("AD_DECLINES") or 0
    ev_ad = "BULLISH" if ad_ratio >= 1.8 else ("BEARISH" if 0 < ad_ratio <= 0.55 else "NEUTRAL")
    factors.append(_f(23, "Nifty 50 A/D Ratio", "Breadth", ad_ratio > 0.0, f"A/D {ad_ratio:.2f} ({ad_adv}/{ad_dec})", ev_ad, True))

    bn_sec_dir = _day_dir_with_intraday_check(bank_chg_pct, bank, 0.2001, 50.0, 25.0)
    it_sec_dir = _day_dir_with_intraday_check(it_chg_pct, it_idx, 0.2001, 25.0, 15.0)
    ev_sec = bn_sec_dir if (bn_sec_dir != "NEUTRAL" and bn_sec_dir == it_sec_dir) else "NEUTRAL"
    factors.append(_f(24, "Sectoral Synergy (Bank vs IT)", "Breadth", float(it_idx.get("ltp") or 0) > 0, f"Bank {bank_chg_pct:+.2f}% | IT {it_chg_pct:+.2f}%", ev_sec, True))
    ev_vix = "BEARISH" if (vix_ltp > 18 and vix_chg > 4) else ("BULLISH" if (vix_chg < -4 and nifty_chg_pct > 0.3) else "NEUTRAL")
    factors.append(_f(25, "India VIX Volatility", "Breadth", vix_ltp > 0, f"VIX {vix_ltp:.2f} ({vix_chg:+.2f}%)", ev_vix, False))

    pdh = float(prev_ohlc.get("pdh") or prev_ohlc.get("high") or 0.0)
    pdl = float(prev_ohlc.get("pdl") or prev_ohlc.get("low") or 0.0)
    ev_pd = "BULLISH" if (pdh > 0 and nifty_spot > pdh) else ("BEARISH" if (pdl > 0 and nifty_spot < pdl) else "NEUTRAL")
    factors.append(_f(26, "PDH / PDL Structural Level", "Breadth", pdh > 0 and pdl > 0, f"PDH {pdh:.1f} | PDL {pdl:.1f}", ev_pd, True))

    # E: Global Macro, News & Institutional (27-32) — marked non-critical for intraday execution gating
    gift = macro.get("GIFT_NIFTY")
    gift_chg = float(macro.get("GIFT_NIFTY_change") or 0.0)
    gift_gap = macro.get("GIFT_implied_gap_pts")
    gift_vs_fut = round(float(gift) - fut_ltp, 2) if (gift is not None and fut_ltp > 0) else None
    if not is_open and gift_gap is not None:
        gift_sig = float(gift_gap)
    elif is_open and gift_vs_fut is not None:
        gift_sig = float(gift_vs_fut)
    else:
        gift_sig = gift_chg
    ev_gift = "BULLISH" if gift_sig > 35 else ("BEARISH" if gift_sig < -35 else "NEUTRAL")
    if gift and not is_open and gift_gap is not None:
        gift_val = f"GIFT {gift} (gap {float(gift_gap):+.1f} | chg {gift_chg:+.1f})"
    elif gift and is_open and gift_vs_fut is not None:
        gift_val = f"GIFT {gift} (vs Fut {gift_vs_fut:+.1f} | chg {gift_chg:+.1f})"
    elif gift:
        gift_val = f"GIFT {gift} ({gift_chg:+.1f})"
    else:
        gift_val = "Pending"
    factors.append(_f(27, "GIFT Nifty Benchmark", "Macro & News", gift is not None, gift_val, ev_gift, False))
    dxy = macro.get("DXY")
    factors.append(_f(28, "US Dollar Index (DXY)", "Macro & News", dxy is not None, f"DXY {dxy:.2f}" if dxy else "Pending", "NEUTRAL", False))
    crude = macro.get("CRUDE")
    factors.append(_f(29, "Brent Crude Oil", "Macro & News", crude is not None, f"${crude:.2f}" if crude else "Pending", "NEUTRAL", False))
    us10y = macro.get("BOND_10Y")
    factors.append(_f(30, "US 10Y Treasury Yield", "Macro & News", us10y is not None, f"{us10y:.2f}%" if us10y else "Pending", "NEUTRAL", False))
    all_news = list(state_dict.get("indian_news") or []) + list(state_dict.get("breaking_news") or [])
    factors.append(_f(31, "Live Financial Headlines", "Macro & News", len(all_news) > 0, f"{len(all_news)} headlines ingested", "NEUTRAL", False))

    fii_net = inst.get("fii_net_crores") if inst.get("fii_net_crores") is not None else inst.get("fii_cash")
    dii_net = inst.get("dii_net_crores") if inst.get("dii_net_crores") is not None else inst.get("dii_cash")
    ev_fii = "BULLISH" if (fii_net or 0) > 500 else ("BEARISH" if (fii_net or 0) < -500 else "NEUTRAL")
    factors.append(_f(32, "FII/DII Cash Flow (Lagging EOD)", "Macro & News", fii_net is not None, f"FII {fii_net:+.0f}Cr / DII {(dii_net or 0):+.0f}Cr ({inst.get('date', 'N/A')})" if fii_net is not None else "Pending", ev_fii, False, stale=False))

    available = sum(1 for x in factors if x["status"] == "AVAILABLE")
    conflicting = sum(1 for x in factors if x["status"] == "CONFLICTING")
    unavailable = sum(1 for x in factors if x["status"] == "UNAVAILABLE")
    bullish = sum(1 for x in factors if x["evidence"] == "BULLISH")
    bearish = sum(1 for x in factors if x["evidence"] == "BEARISH")
    neutral = sum(1 for x in factors if x["evidence"] in ("NEUTRAL", "MISSING"))
    hard_unavail = sum(1 for x in factors if x["critical"] and x["status"] == "UNAVAILABLE")
    directional_votes = bullish + bearish
    # Apply a 6-factor participation floor so sparse/dead markets (e.g. 4 bear, 1 bull, 27 neutral) don't read as 80% alignment
    net_alignment_pct = round((max(bullish, bearish) / max(6, directional_votes)) * 100.0, 1) if directional_votes else 0.0
    dominant_bias = "BULLISH" if bullish > bearish + 1 else ("BEARISH" if bearish > bullish + 1 else "NEUTRAL")

    # Category-weighted conviction score (0-100): Price/Futures 30%, Orderflow/Options 40%, Breadth 25%, Macro 5%
    cat_weights = {"Spot & Futures": 0.30, "Options & Greeks": 0.25, "Orderflow": 0.20, "Breadth": 0.20, "Macro & News": 0.05}
    lead_ev = dominant_bias if dominant_bias in ("BULLISH", "BEARISH") else ("BULLISH" if bullish > bearish else ("BEARISH" if bearish > bullish else ""))
    weighted_score = 0.0
    if lead_ev:
        for cat, wt in cat_weights.items():
            cat_items = [x for x in factors if x.get("category") == cat]
            dir_items = [x for x in cat_items if x.get("evidence") in ("BULLISH", "BEARISH")]
            if dir_items:
                aligned = sum(1 for x in dir_items if x.get("evidence") == lead_ev)
                weighted_score += wt * (aligned / max(2, len(dir_items)))
        if dominant_bias == "NEUTRAL" and directional_votes > 0:
            weighted_score *= (abs(bullish - bearish) / float(directional_votes))
    conviction_score = round(min(100.0, weighted_score * 100.0 + (20.0 if (dominant_bias != "NEUTRAL" and directional_votes >= 8 and net_alignment_pct >= 75.0) else 0.0)), 1)

    st_nifty = nifty.get("short_term") or {}
    return {
        "summary_metrics": {
            "total_factors_evaluated": len(factors),
            "available_count": available,
            "conflicting_count": conflicting,
            "unavailable_count": unavailable,
            "bullish_count": bullish,
            "bearish_count": bearish,
            "neutral_count": neutral,
            "critical_failures": hard_unavail,
            "net_alignment_pct": net_alignment_pct,
            "quant_conviction_score": conviction_score,
            "dominant_bias": dominant_bias,
            "session_status": session_ctx.get("market_session"),
            "short_term_regime": st_nifty.get("short_term_regime", "UNKNOWN"),
            "momentum_5m_pts": st_nifty.get("momentum_5m_pts", 0.0),
            "momentum_15m_pts": st_nifty.get("momentum_15m_pts", 0.0),
            "adx_5m": st_nifty.get("adx14_5m"),
            "rsi_5m": st_nifty.get("rsi14_5m"),
            "orb_state": st_nifty.get("orb_state"),
            "gap_type": st_nifty.get("gap_type"),
            "late_put_chase": bool(st_nifty.get("late_put_chase", False)),
            "late_call_chase": bool(st_nifty.get("late_call_chase", False)),
        },
        "factors": factors,
    }


def build_closed_session_fallback_decision(
    state_dict: Dict[str, Any],
    exec_state: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Synthesizes an authoritative, zero-stale situational MARKET_CLOSED briefing
    whenever markets are closed (weekend/holiday/pre-open/post-close) or during embargo,
    so the UI never displays stale prior-day HOLD decisions under today's clock.
    """
    session_ctx = (state_dict or {}).get("session_context") or get_market_session_context()
    indices = (state_dict or {}).get("indices", {})
    nifty = indices.get("NIFTY50", {})
    bank = indices.get("BANKNIFTY", {})
    vix = indices.get("INDIAVIX", {})
    macro = (state_dict or {}).get("macro", {}) or {}
    of = (state_dict or {}).get("orderflow", {}) or {}
    prev_ohlc = ((state_dict or {}).get("prev_ohlc") or {}).get("NIFTY50") or {}
    scorecard = (state_dict or {}).get("factor_scorecard") or compute_32_factor_audit(state_dict or {"session_context": session_ctx})

    n_ltp = float(nifty.get("ltp") or 0.0)
    n_chg = float(nifty.get("day_change_pct") or 0.0)
    bn_ltp = float(bank.get("ltp") or 0.0)
    vix_ltp = float(vix.get("ltp") or 0.0)
    gift = macro.get("GIFT_NIFTY")
    pcr = float(of.get("NIFTY_PCR") or 0.0)
    summary = scorecard.get("summary_metrics", {})
    dominant_bias = summary.get("dominant_bias", "NEUTRAL")
    align_pct = float(summary.get("net_alignment_pct") or 0.0)
    market_session = session_ctx.get("market_session", "POST_CLOSE")
    day_name = session_ctx.get("day_of_week", "")
    last_td = session_ctx.get("last_trading_date", "")
    next_open_lbl = session_ctx.get("next_market_open_label", "next 09:15 IST")

    spot_str = f"₹{n_ltp:,.2f} ({n_chg:+.2f}%)" if n_ltp > 0 else "Unavailable"
    bn_str = f"₹{bn_ltp:,.2f}" if bn_ltp > 0 else "N/A"
    vix_str = f"{vix_ltp:.2f}" if vix_ltp > 0 else "N/A"
    gift_str = f" | GIFT Nifty: {gift}" if gift else ""
    pdh = prev_ohlc.get("pdh") or prev_ohlc.get("high")
    pdl = prev_ohlc.get("pdl") or prev_ohlc.get("low")
    lvl_str = f" | Prev Session PDH/PDL: {pdh:.1f}/{pdl:.1f}" if (pdh and pdl) else ""

    reason = (
        f"[{market_session} — {day_name} {session_ctx.get('trade_date')}] {session_ctx.get('session_note')} "
        f"Last settle snapshot ({last_td}): Nifty {spot_str}, BankNifty {bn_str}, VIX {vix_str}, PCR {pcr:.2f}{gift_str}{lvl_str}. "
        f"Structural bias from {last_td} close: {dominant_bias} ({align_pct:.0f}% alignment across 32 dimensions). "
        f"New trade entries are locked until {next_open_lbl}."
    )

    open_pos = (exec_state or {}).get("open_positions") or {}
    return {
        "decision_id": f"DEC_CLOSED_{session_ctx.get('trade_date', '').replace('-', '')}_{session_ctx.get('market_time', '000000').replace(':', '')}",
        "timestamp": session_ctx.get("ist_datetime"),
        "trade_date": session_ctx.get("trade_date"),
        "day_of_week": day_name,
        "market_session": market_session,
        "instrument": "NIFTY50",
        "timeframe": "1m",
        "action": "MARKET_CLOSED",
        "direction": dominant_bias,
        "setup": f"SESSION_{market_session}",
        "symbol": "",
        "lots": 0,
        "qty": 0,
        "confidence": 0,
        "direction_confidence": round(align_pct) if n_ltp > 0 else 0,
        "setup_confidence": 0,
        "entry_confidence": 0,
        "provider": "session_guard",
        "reason": reason,
        "factor_audit": scorecard,
        "risk_controls": {
            "execution_authorized": False,
            "max_lots_permitted": 0,
            "min_confidence_required": max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90)),
            "market_session": market_session,
            "new_entries_allowed": False,
            "open_positions_count": len(open_pos),
            "block_reasons": [f"MARKET_CLOSED:{market_session}"],
        },
    }


def _to_bool(val: Any, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    return default


def is_decision_stale_for_session(
    decision: Optional[Dict[str, Any]],
    session_ctx: Dict[str, Any],
    has_open_positions: bool = False,
) -> bool:
    """
    Returns True if a cached decision in Redis does not match the current NSE session/date
    or violates live flat-vs-open semantics (e.g., Friday's HOLD shown on Saturday/Sunday).
    """
    if not decision or not isinstance(decision, dict):
        return True
    action = str(decision.get("action") or "").upper()
    if not action:
        return True

    dec_date = str(decision.get("trade_date") or (decision.get("timestamp") or "")[:10] or "")
    cur_date = str(session_ctx.get("trade_date") or "")
    cur_session = str(session_ctx.get("market_session") or "")
    dec_session = str(decision.get("market_session") or "")
    is_open = bool(session_ctx.get("is_market_open", False))

    if not is_open:
        # Intraday directional actions are NEVER valid to display when market is closed
        if action in ("HOLD", "OBSERVE", "ENTER_CALL", "ENTER_PUT", "BUY", "EXIT", "REDUCE", "SELL"):
            return True
        if cur_date and dec_date != cur_date:
            return True
        if dec_session and cur_session and dec_session != cur_session:
            return True
        return False

    # During live trading session: expire yesterday's/closed decisions immediately
    if action in ("MARKET_CLOSED", "ANALYSIS"):
        return True
    if cur_date and dec_date and dec_date != cur_date:
        return True
    if action == "HOLD" and not has_open_positions:
        return True
    return False


def build_session_metrics_payload(session_ctx: Dict[str, Any], feed_status: Dict[str, Any], now_ts: float) -> Dict[str, Any]:
    last_poll_ts = feed_status.get("last_poll_ts")
    age_sec = round(max(0.0, now_ts - float(last_poll_ts)), 1) if last_poll_ts else None
    return {
        "session": session_ctx,
        "data_age_seconds": age_sec,
        "feed_live": bool(age_sec is not None and age_sec <= 90.0),
    }


class StateBuilder:
    """
    Aggregates real-time Redis / In-Memory market metrics across all 32 dimensions,
    pre-computes deterministic numeric deltas, and attaches Multi-Day Memory & Quant RAG precedents.
    Zero fake placeholder prices are injected anywhere.
    """

    def __init__(self):
        self.prev_state: Optional[Dict[str, Any]] = None
        self._history_snapshots: deque = deque(maxlen=60)
        self._oi_history_snapshots: deque = deque(maxlen=240)
        self.memory_engine = MultiDayMemoryEngine()
        self.rag_engine = QuantEpisodicMemoryRAG()

    def _compute_15m_oi_unwind(
        self,
        nifty_chain: Dict[str, Any],
        nifty_spot: float,
        now_ts: float,
    ) -> tuple[int, int]:
        """Computes rolling ~15m strike-matched CE/PE delta_oi shift across ATM±3 Nifty strikes."""
        if nifty_spot <= 0 or not isinstance(nifty_chain, dict) or not nifty_chain:
            return 0, 0

        current_doi_map: Dict[str, int] = {}
        for contract, metrics in nifty_chain.items():
            if isinstance(metrics, dict):
                current_doi_map[str(contract)] = int(metrics.get("delta_oi") or 0)
        if not current_doi_map:
            return 0, 0

        baseline_doi_map: Optional[Dict[str, int]] = None
        best_diff = float("inf")
        for snap_ts, snap_doi in self._oi_history_snapshots:
            age = now_ts - snap_ts
            if 300.0 <= age <= 1200.0:
                diff = abs(age - 900.0)
                if diff < best_diff:
                    best_diff = diff
                    baseline_doi_map = snap_doi

        if baseline_doi_map is None:
            max_warmup_age = 0.0
            for snap_ts, snap_doi in self._oi_history_snapshots:
                age = now_ts - snap_ts
                if 60.0 <= age < 300.0 and age > max_warmup_age:
                    max_warmup_age = age
                    baseline_doi_map = snap_doi

        ce_shift_15m = 0
        pe_shift_15m = 0
        if baseline_doi_map:
            atm = int(round(nifty_spot / 50.0)) * 50
            core_set = {atm + (i * 50) for i in range(-3, 4)}
            for contract, cur_doi in current_doi_map.items():
                if contract not in baseline_doi_map:
                    continue
                digits = "".join(ch for ch in contract if ch.isdigit())
                strike = int(digits) if digits else 0
                if strike not in core_set:
                    continue
                shift = cur_doi - int(baseline_doi_map[contract] or 0)
                if contract.endswith("CE"):
                    ce_shift_15m += shift
                elif contract.endswith("PE"):
                    pe_shift_15m += shift

        if not self._oi_history_snapshots or abs(now_ts - self._oi_history_snapshots[-1][0]) >= 15.0:
            self._oi_history_snapshots.append((now_ts, current_doi_map))

        return ce_shift_15m, pe_shift_15m

    def _get_baseline_snapshot(self, now_ts: float, target_age_sec: float = 60.0) -> Optional[Dict[str, Any]]:
        """Finds a baseline state ~60s old for true 1-minute delta math, falling back to oldest usable snapshot."""
        if not self._history_snapshots:
            return self.prev_state

        best_snap = None
        best_diff = float("inf")
        for snap_ts, snap_state in self._history_snapshots:
            age = now_ts - snap_ts
            if 10.0 <= age <= 180.0:
                diff = abs(age - target_age_sec)
                if diff < best_diff:
                    best_diff = diff
                    best_snap = snap_state

        if best_snap is not None:
            return best_snap
        return self._history_snapshots[0][1] if self._history_snapshots else self.prev_state

    async def build_market_state_dict(self) -> Dict[str, Any]:
        """Builds the structured 32-dimension state dictionary from live feeds in Redis/memory."""
        try:
            # 1. Orderflow Metrics (PCR, CVD, VWAP, A/D Ratio)
            nifty_pcr_raw = await redis_db.redis.get("METRIC:PCR:NIFTY50")
            bank_pcr_raw = await redis_db.redis.get("METRIC:PCR:BANKNIFTY")
            nifty_pcr = float(json.loads(nifty_pcr_raw).get("pcr", 0.0)) if nifty_pcr_raw else 0.0
            bank_pcr = float(json.loads(bank_pcr_raw).get("pcr", 0.0)) if bank_pcr_raw else 0.0

            nifty_cvd_raw = await redis_db.redis.get("METRIC:CVD:NIFTY50")
            bank_cvd_raw = await redis_db.redis.get("METRIC:CVD:BANKNIFTY")
            nifty_cvd = int(json.loads(nifty_cvd_raw).get("cvd", 0)) if nifty_cvd_raw else 0
            bank_cvd = int(json.loads(bank_cvd_raw).get("cvd", 0)) if bank_cvd_raw else 0

            ad_ratio_raw = await redis_db.redis.get("METRIC:AD_RATIO")
            ad_data = json.loads(ad_ratio_raw) if ad_ratio_raw else {}
            ad_ratio = float(ad_data.get("ratio", 0.0)) if ad_data else 0.0

            nifty_vwap_raw = await redis_db.redis.get("METRIC:VWAP:NIFTY50")
            bank_vwap_raw = await redis_db.redis.get("METRIC:VWAP:BANKNIFTY")

            # 2. Greeks & Exposure
            nifty_gex = await redis_db.redis.get("METRIC:GEX:NIFTY")
            nifty_maxpain = await redis_db.redis.get("METRIC:MAX_PAIN:NIFTY")
            banknifty_gex = await redis_db.redis.get("METRIC:GEX:BANKNIFTY")
            banknifty_maxpain = await redis_db.redis.get("METRIC:MAX_PAIN:BANKNIFTY")

            nifty_gex_val = float(json.loads(nifty_gex).get("total_gex", 0.0)) if nifty_gex else 0.0
            nifty_maxpain_val = float(json.loads(nifty_maxpain).get("strike", 0.0)) if nifty_maxpain else 0.0
            banknifty_gex_val = float(json.loads(banknifty_gex).get("total_gex", 0.0)) if banknifty_gex else 0.0
            banknifty_maxpain_val = float(json.loads(banknifty_maxpain).get("strike", 0.0)) if banknifty_maxpain else 0.0

            # 3. Spot Indices, Futures, Volumes, VWAP & VIX
            nifty_spot_raw = await redis_db.redis.get("LTP:INDEX:NIFTY50")
            bank_spot_raw = await redis_db.redis.get("LTP:INDEX:NIFTYBANK")
            nifty_it_raw = await redis_db.redis.get("LTP:INDEX:NIFTYIT")
            vix_spot_raw = await redis_db.redis.get("LTP:INDEX:INDIAVIX")

            nifty_fut_raw = await redis_db.redis.get("LTP:FUT:NIFTY:CURR")
            bank_fut_raw = await redis_db.redis.get("LTP:FUT:BANKNIFTY:CURR")

            nifty_tick = json.loads(nifty_spot_raw) if nifty_spot_raw else {}
            bank_tick = json.loads(bank_spot_raw) if bank_spot_raw else {}
            nifty_it_tick = json.loads(nifty_it_raw) if nifty_it_raw else {}
            vix_tick = json.loads(vix_spot_raw) if vix_spot_raw else {}
            nifty_fut_tick = json.loads(nifty_fut_raw) if nifty_fut_raw else {}
            bank_fut_tick = json.loads(bank_fut_raw) if bank_fut_raw else {}

            nifty_spot = float(nifty_tick.get("ltp", 0.0) or 0.0)
            bank_spot = float(bank_tick.get("ltp", 0.0) or 0.0)
            it_spot = float(nifty_it_tick.get("ltp", 0.0) or 0.0)
            vix_spot = float(vix_tick.get("ltp", 0.0) or 0.0)

            nifty_vol = int(nifty_fut_tick.get("volume", 0) or 0)
            bank_vol = int(bank_fut_tick.get("volume", 0) or 0)
            it_vol = int(nifty_it_tick.get("volume", 0) or 0)

            nifty_fut = float(nifty_fut_tick.get("ltp", 0.0) or 0.0)
            bank_fut = float(bank_fut_tick.get("ltp", 0.0) or 0.0)

            nifty_premium = round(nifty_fut - nifty_spot, 2) if (nifty_spot > 0 and nifty_fut > 0) else 0.0
            bank_premium = round(bank_fut - bank_spot, 2) if (bank_spot > 0 and bank_fut > 0) else 0.0

            vwap_n_doc = json.loads(nifty_vwap_raw) if nifty_vwap_raw else {}
            fut_n_vwap = float(nifty_fut_tick.get("vwap", 0.0) or 0.0)
            fut_n_ts = float(nifty_fut_tick.get("timestamp", 0.0) or 0.0)
            vwap_n_ts = float(vwap_n_doc.get("updated_at", 0.0) or 0.0)
            if fut_n_vwap > 0 and (not vwap_n_doc.get("vwap") or fut_n_ts > vwap_n_ts + 10.0):
                nifty_vwap = fut_n_vwap
            else:
                nifty_vwap = float(vwap_n_doc.get("vwap", 0.0) or fut_n_vwap)
            if nifty_vwap <= 0:
                nifty_vwap = nifty_fut or nifty_spot

            vwap_b_doc = json.loads(bank_vwap_raw) if bank_vwap_raw else {}
            fut_b_vwap = float(bank_fut_tick.get("vwap", 0.0) or 0.0)
            fut_b_ts = float(bank_fut_tick.get("timestamp", 0.0) or 0.0)
            vwap_b_ts = float(vwap_b_doc.get("updated_at", 0.0) or 0.0)
            if fut_b_vwap > 0 and (not vwap_b_doc.get("vwap") or fut_b_ts > vwap_b_ts + 10.0):
                bank_vwap = fut_b_vwap
            else:
                bank_vwap = float(vwap_b_doc.get("vwap", 0.0) or fut_b_vwap)
            if bank_vwap <= 0:
                bank_vwap = bank_fut or bank_spot

            now_ts = time.time()
            baseline = self._get_baseline_snapshot(now_ts, target_age_sec=60.0)

            nifty_spot_eq_vwap = compute_spot_eq_vwap(nifty_spot, nifty_vwap, nifty_premium)
            bank_spot_eq_vwap = compute_spot_eq_vwap(bank_spot, bank_vwap, bank_premium)
            nifty_dist_vwap = round(nifty_spot - nifty_spot_eq_vwap, 2) if (nifty_spot > 0 and nifty_spot_eq_vwap > 0) else 0.0
            bank_dist_vwap = round(bank_spot - bank_spot_eq_vwap, 2) if (bank_spot > 0 and bank_spot_eq_vwap > 0) else 0.0

            nifty_delta_vol = 0
            bank_delta_vol = 0
            it_delta_vol = 0
            nifty_delta_price = 0.0
            bank_delta_price = 0.0
            it_delta_price = 0.0
            nifty_delta_dist_vwap = 0.0
            bank_delta_dist_vwap = 0.0
            vix_delta = float(vix_tick.get("change", 0.0) or 0.0)
            vix_delta_1m = 0.0
            nifty_delta_cvd_1m = 0
            bank_delta_cvd_1m = 0

            if baseline:
                prev_ind = baseline.get("indices", {})
                prev_n = prev_ind.get("NIFTY50", {})
                prev_b = prev_ind.get("BANKNIFTY", {})
                prev_it = prev_ind.get("NIFTYIT", {})
                prev_vix = prev_ind.get("INDIAVIX", {})
                prev_of = baseline.get("orderflow", {})

                if prev_n.get("volume"):
                    nifty_delta_vol = nifty_vol - int(prev_n.get("volume") or nifty_vol)
                if prev_b.get("volume"):
                    bank_delta_vol = bank_vol - int(prev_b.get("volume") or bank_vol)
                if prev_it.get("volume"):
                    it_delta_vol = it_vol - int(prev_it.get("volume") or it_vol)
                if prev_n.get("ltp") and nifty_spot > 0:
                    nifty_delta_price = round(nifty_spot - float(prev_n["ltp"]), 2)
                if prev_b.get("ltp") and bank_spot > 0:
                    bank_delta_price = round(bank_spot - float(prev_b["ltp"]), 2)
                if prev_it.get("ltp") and it_spot > 0:
                    it_delta_price = round(it_spot - float(prev_it["ltp"]), 2)
                if prev_vix.get("ltp") and vix_spot > 0:
                    vix_delta_1m = round(vix_spot - float(prev_vix["ltp"]), 2)
                if prev_n.get("dist_to_vwap") is not None:
                    nifty_delta_dist_vwap = round(nifty_dist_vwap - float(prev_n.get("dist_to_vwap") or 0.0), 2)
                if prev_b.get("dist_to_vwap") is not None:
                    bank_delta_dist_vwap = round(bank_dist_vwap - float(prev_b.get("dist_to_vwap") or 0.0), 2)
                if prev_of.get("NIFTY_CVD") is not None:
                    nifty_delta_cvd_1m = nifty_cvd - int(prev_of.get("NIFTY_CVD") or 0)
                if prev_of.get("BANKNIFTY_CVD") is not None:
                    bank_delta_cvd_1m = bank_cvd - int(prev_of.get("BANKNIFTY_CVD") or 0)

            # 4. Macro Context
            macro_state_raw = await redis_db.redis.get("MACRO_STATE")
            macro_state = json.loads(macro_state_raw) if macro_state_raw else {}

            # 5. Heavyweight Equities (Dynamic NSE Nifty 50 + Bank Nifty constituents & weights)
            try:
                from data_ingestion.live_market_poller import HEAVYWEIGHT_SYMBOLS as _DEFAULT_HW
            except Exception:
                _DEFAULT_HW = [
                    "HDFCBANK", "RELIANCE", "ICICIBANK", "INFY", "ITC",
                    "TCS", "LT", "AXISBANK", "KOTAKBANK", "SBIN",
                    "BHARTIARTL", "HINDUNILVR", "BAJFINANCE", "MARUTI", "M&M",
                    "HCLTECH", "SUNPHARMA", "ONGC", "NTPC", "POWERGRID",
                    "TITAN", "ULTRACEMCO", "COALINDIA", "INDUSINDBK", "PNB", "BANKBARODA",
                ]
            hw_meta = await redis_db.get_json("SYSTEM:HEAVYWEIGHTS") or {}
            heavyweight_symbols = list(hw_meta.get("symbols") or _DEFAULT_HW)
            hw_weights = hw_meta.get("weights") or {}
            heavyweights = {}
            for sym in heavyweight_symbols:
                tick_raw = await redis_db.redis.get(f"LTP:EQ:{sym}")
                if tick_raw:
                    tick = json.loads(tick_raw)
                    imb_raw = await redis_db.redis.get(f"METRIC:IMBALANCE:EQ:{sym}")
                    imb = float(json.loads(imb_raw).get("ratio", tick.get("imbalance", 1.0))) if imb_raw else float(tick.get("imbalance", 1.0))
                    vol = int(tick.get("volume", 0) or 0)
                    delta_vol = 0
                    if baseline:
                        prev_h = baseline.get("heavyweights", {}).get(sym, {})
                        if prev_h.get("volume"):
                            delta_vol = vol - int(prev_h.get("volume") or vol)

                    hw_ltp = float(tick.get("ltp", 0.0) or 0.0)
                    hw_close = float(tick.get("close", 0.0) or 0.0)
                    raw_dc = tick.get("day_change")
                    if raw_dc is None:
                        raw_dc = tick.get("change")
                    hw_dc = float(raw_dc) if raw_dc is not None else (hw_ltp - hw_close if (hw_ltp > 0 and hw_close > 0) else 0.0)
                    raw_dcp = tick.get("day_change_pct")
                    if raw_dcp is None:
                        raw_dcp = tick.get("pct_change")
                    hw_dcp = (
                        float(raw_dcp)
                        if raw_dcp is not None
                        else (((hw_ltp - hw_close) / hw_close) * 100.0 if (hw_ltp > 0 and hw_close > 0) else 0.0)
                    )

                    heavyweights[sym] = {
                        "ltp": hw_ltp,
                        "close": hw_close,
                        "day_change": round(hw_dc, 2),
                        "day_change_pct": round(hw_dcp, 2),
                        "weight": round(float(hw_weights.get(sym) or tick.get("weight") or 0.0), 2),
                        "volume": vol,
                        "delta_volume": delta_vol,
                        "imbalance": round(imb, 2),
                        "source": tick.get("source", "live"),
                    }

            # 6. Portfolio Positions (LIVE broker cache when TRADING_MODE=LIVE, PAPER_POSITIONS otherwise)
            active_mode = str(getattr(settings, "TRADING_MODE", "PAPER") or "PAPER").upper()
            pos_redis_key = "LIVE_POSITIONS" if active_mode == "LIVE" else "PAPER_POSITIONS"
            paper_positions_raw = await redis_db.redis.get(pos_redis_key)
            if not paper_positions_raw and active_mode != "LIVE":
                paper_positions_raw = await redis_db.redis.get("PAPER_POSITIONS")
            portfolio = json.loads(paper_positions_raw) if paper_positions_raw else {}

            # 6.5 Institutional FII/DII & Real Prev Day OHLC
            fii_dii_raw = await redis_db.redis.get("FII_DII_DATA")
            fii_dii = json.loads(fii_dii_raw) if fii_dii_raw else {}
            if fii_dii and "fii_cash" in fii_dii and "fii_net_crores" not in fii_dii:
                fii_dii["fii_net_crores"] = fii_dii["fii_cash"]
            if fii_dii and "dii_cash" in fii_dii and "dii_net_crores" not in fii_dii:
                fii_dii["dii_net_crores"] = fii_dii["dii_cash"]

            prev_ohlc_raw = await redis_db.redis.get("PREV_DAY_OHLC")
            prev_ohlc = json.loads(prev_ohlc_raw) if prev_ohlc_raw else {
                "NIFTY50": {
                    "close": float(nifty_tick.get("close", 0.0) or 0.0),
                    "pdh": float(nifty_tick.get("high", 0.0) or 0.0),
                    "pdl": float(nifty_tick.get("low", 0.0) or 0.0),
                },
                "BANKNIFTY": {
                    "close": float(bank_tick.get("close", 0.0) or 0.0),
                    "pdh": float(bank_tick.get("high", 0.0) or 0.0),
                    "pdl": float(bank_tick.get("low", 0.0) or 0.0),
                },
            }

            await ensure_nse_holidays_loaded()
            session_ctx = get_market_session_context()
            market_time = session_ctx["market_time"]
            market_open = session_ctx["is_market_open"]

            # 7. Option Chain (ATM ± 20 Strikes)
            option_chain: Dict[str, Dict[str, Any]] = {"NIFTY": {}, "BANKNIFTY": {}}

            for idx_name, spot_val, step in (("NIFTY", nifty_spot, 50), ("BANKNIFTY", bank_spot, 100)):
                if spot_val <= 0:
                    continue
                atm = int(round(spot_val / float(step))) * step
                for offset in range(-20, 21):
                    strike = atm + (offset * step)
                    for opt_type in ("CE", "PE"):
                        sym = f"OPT:{idx_name}:{strike}{opt_type}"
                        tick_raw = await redis_db.redis.get(f"LTP:{sym}")
                        if not tick_raw:
                            continue
                        tick = json.loads(tick_raw)
                        vol = int(tick.get("volume", 0) or 0)
                        oi = int(tick.get("oi", 0) or 0)

                        # Preserve exchange-reported intraday Change in OI if available!
                        ltp_val = float(tick.get("ltp", 0.0) or 0.0)
                        delta_oi = int(tick.get("delta_oi", 0) or 0)
                        delta_vol = int(tick.get("delta_volume", 0) or 0)
                        delta_ltp_1m = 0.0
                        if baseline:
                            prev_opt = (
                                baseline.get("options_data", {})
                                .get("chain", {})
                                .get(idx_name, {})
                                .get(f"{strike}{opt_type}", {})
                            )
                            if prev_opt.get("volume"):
                                delta_vol = vol - int(prev_opt.get("volume") or vol)
                            if delta_oi == 0 and prev_opt.get("oi"):
                                delta_oi = oi - int(prev_opt.get("oi") or oi)
                            if prev_opt.get("ltp") and ltp_val > 0:
                                delta_ltp_1m = round(ltp_val - float(prev_opt["ltp"]), 2)

                        greek_raw = await redis_db.redis.get(f"GREEKS:{sym}")
                        greek_data = json.loads(greek_raw) if greek_raw else {}

                        option_chain[idx_name][f"{strike}{opt_type}"] = {
                            "ltp": ltp_val,
                            "delta_ltp_1m": delta_ltp_1m,
                            "volume": vol,
                            "delta_volume": delta_vol,
                            "oi": oi,
                            "delta_oi": delta_oi,
                            "iv": float(greek_data.get("iv", tick.get("iv", 0.0)) or 0.0),
                            "delta": float(greek_data.get("delta", tick.get("delta", 0.0)) or 0.0),
                            "gamma": float(greek_data.get("gamma", tick.get("gamma", 0.0)) or 0.0),
                            "theta": float(greek_data.get("theta", tick.get("theta", 0.0)) or 0.0),
                            "vega": float(greek_data.get("vega", tick.get("vega", 0.0)) or 0.0),
                            "rho": float(greek_data.get("rho", tick.get("rho", 0.0)) or 0.0),
                            "bid": float(tick.get("bid", 0.0) or 0.0),
                            "ask": float(tick.get("ask", 0.0) or 0.0),
                            "tbq": int(tick.get("tbq", 0) or 0),
                            "tsq": int(tick.get("tsq", 0) or 0),
                            "bid_ask_spread": float(tick.get("bid_ask_spread", 0.0) or 0.0),
                        }

            # Feed/Telemetry source summary
            upstox_status = await redis_db.get_json("SYSTEM:UPSTOX_STATUS") or {"connected": False, "token_valid": False}
            feed_status = await redis_db.get_json("SYSTEM:FEED_STATUS") or {}
            llm_status = await redis_db.get_json("SYSTEM:LLM_STATUS") or {}
            analysis_raw = await redis_db.redis.get("LATEST_MARKET_ANALYSIS")
            latest_analysis = json.loads(analysis_raw) if analysis_raw else []

            multi_day_memory = await self.memory_engine.get_multi_day_context(mode=active_mode)
            last_poll_ts = feed_status.get("last_poll_ts")
            data_age_sec = round(max(0.0, now_ts - float(last_poll_ts)), 1) if last_poll_ts else None

            n_candles_doc = await redis_db.get_json("CHART:CANDLES:NIFTY50") or {}
            bn_candles_doc = await redis_db.get_json("CHART:CANDLES:BANKNIFTY") or {}
            n_prev = prev_ohlc.get("NIFTY50") or {}
            bn_prev = prev_ohlc.get("BANKNIFTY") or {}
            is_pre_open = session_ctx.get("market_session") == "PRE_OPEN"
            n_short_term = compute_short_term_technicals(
                n_candles_doc.get("candles") or [],
                spot=nifty_spot,
                vwap=nifty_spot_eq_vwap,
                pdh=float(n_prev.get("pdh") or n_prev.get("high") or 0.0),
                pdl=float(n_prev.get("pdl") or n_prev.get("low") or 0.0),
                tick_high=float(nifty_tick.get("high", 0.0) or 0.0),
                tick_low=float(nifty_tick.get("low", 0.0) or 0.0),
                prev_close=float(nifty_tick.get("close") or n_prev.get("close") or n_prev.get("pdc") or 0.0),
                vix_ltp=vix_spot,
                is_open=market_open,
                session_date=session_ctx.get("trade_date", ""),
                tick_open=float(nifty_tick.get("open", 0.0) or 0.0),
                is_pre_open=is_pre_open,
            )
            bn_short_term = compute_short_term_technicals(
                bn_candles_doc.get("candles") or [],
                spot=bank_spot,
                vwap=bank_spot_eq_vwap,
                pdh=float(bn_prev.get("pdh") or bn_prev.get("high") or 0.0),
                pdl=float(bn_prev.get("pdl") or bn_prev.get("low") or 0.0),
                tick_high=float(bank_tick.get("high", 0.0) or 0.0),
                tick_low=float(bank_tick.get("low", 0.0) or 0.0),
                prev_close=float(bank_tick.get("close") or bn_prev.get("close") or bn_prev.get("pdc") or 0.0),
                vix_ltp=vix_spot,
                is_open=market_open,
                session_date=session_ctx.get("trade_date", ""),
                tick_open=float(bank_tick.get("open", 0.0) or 0.0),
                is_pre_open=is_pre_open,
            )

            dte_nifty = None
            dte_banknifty = None
            dte_nifty_fut = None
            try:
                from data_ingestion.greeks_engine import GreeksEngine

                exp_n_doc = await redis_db.get_json("SYSTEM:EXPIRY:NIFTY") or {}
                exp_bn_doc = await redis_db.get_json("SYSTEM:EXPIRY:BANKNIFTY") or {}
                fut_exp_n_doc = await redis_db.get_json("SYSTEM:FUT_EXPIRY:NIFTY") or {}
                ge = GreeksEngine()
                if exp_n_doc.get("expiry_date"):
                    dte_nifty = round(ge.compute_dte_from_date(exp_n_doc["expiry_date"]), 3)
                if exp_bn_doc.get("expiry_date"):
                    dte_banknifty = round(ge.compute_dte_from_date(exp_bn_doc["expiry_date"]), 3)
                fut_exp_str = str(fut_exp_n_doc.get("expiry_date") or nifty_fut_tick.get("expiry_date") or "").strip()
                if fut_exp_str:
                    dte_nifty_fut = round(ge.compute_dte_from_date(fut_exp_str), 2)
            except Exception:
                pass

            macro_markets = dict(macro_state.get("markets", {}) or {})
            gift_px = macro_markets.get("GIFT_NIFTY")
            if gift_px and not market_open:
                fut_ref = float(nifty_fut or 0.0) or float(n_prev.get("close") or nifty_spot or 0.0)
                if fut_ref > 0:
                    imp_gap = round(float(gift_px) - fut_ref, 2)
                    macro_markets["GIFT_implied_gap_pts"] = imp_gap
                    macro_markets["GIFT_implied_gap_pct"] = round((imp_gap / fut_ref) * 100.0, 2)

            nifty_ce_oi_shift_15m, nifty_pe_oi_shift_15m = self._compute_15m_oi_unwind(
                option_chain.get("NIFTY", {}),
                nifty_spot,
                now_ts,
            )

            state: Dict[str, Any] = {
                "market_time": market_time,
                "ist_datetime": session_ctx["ist_datetime"],
                "market_date": session_ctx["trade_date"],
                "day_of_week": session_ctx["day_of_week"],
                "timestamp": now_ts,
                "is_market_open": market_open,
                "market_session": session_ctx["market_session"],
                "new_entries_allowed": session_ctx["new_entries_allowed"],
                "trading_mode": active_mode,
                "session_context": session_ctx,
                "analysis_window": get_analysis_window(),
                "latest_analysis_context": latest_analysis,
                "multi_day_memory": multi_day_memory,
                "heavyweights_meta": {
                    "symbols": heavyweight_symbols,
                    "weights": hw_weights,
                    "source": hw_meta.get("source", "fallback"),
                    "count": len(heavyweight_symbols),
                },
                "expiry_context": {
                    "dte_nifty": dte_nifty,
                    "dte_banknifty": dte_banknifty,
                    "dte_nifty_fut": dte_nifty_fut,
                    "is_nifty_expiry_day": bool(dte_nifty is not None and dte_nifty < 0.6),
                    "is_banknifty_expiry_day": bool(dte_banknifty is not None and dte_banknifty < 0.6),
                },
                "data_sources": {
                    "redis_connected": redis_db.is_connected,
                    "upstox_ws": upstox_status,
                    "live_poller": feed_status.get("primary_feed", "NSE_OFFICIAL + GROWW + YAHOO"),
                    "last_poll_ts": last_poll_ts,
                    "data_age_seconds": data_age_sec,
                    "nifty_source": nifty_tick.get("source", "offline"),
                    "vix_source": vix_tick.get("source", "offline"),
                    "llm_status": llm_status,
                },
                "indices": {
                    "NIFTY50": {
                        "ltp": nifty_spot,
                        "open": float(nifty_tick.get("open", 0.0) or 0.0),
                        "high": float(nifty_tick.get("high", 0.0) or 0.0),
                        "low": float(nifty_tick.get("low", 0.0) or 0.0),
                        "prev_close": float(nifty_tick.get("close", 0.0) or 0.0),
                        "day_change": float(nifty_tick.get("change", 0.0) or 0.0),
                        "day_change_pct": float(nifty_tick.get("pct_change", 0.0) or 0.0),
                        "delta_price_1m": nifty_delta_price,
                        "volume": nifty_vol,
                        "delta_volume": nifty_delta_vol,
                        "vwap": round(nifty_vwap, 2),
                        "spot_eq_vwap": nifty_spot_eq_vwap,
                        "dist_to_vwap": nifty_dist_vwap,
                        "delta_dist_to_vwap": nifty_delta_dist_vwap,
                        "futures_ltp": round(nifty_fut, 2),
                        "futures_premium": nifty_premium,
                        "short_term": n_short_term,
                        "source": nifty_tick.get("source", "offline"),
                    },
                    "BANKNIFTY": {
                        "ltp": bank_spot,
                        "open": float(bank_tick.get("open", 0.0) or 0.0),
                        "high": float(bank_tick.get("high", 0.0) or 0.0),
                        "low": float(bank_tick.get("low", 0.0) or 0.0),
                        "prev_close": float(bank_tick.get("close", 0.0) or 0.0),
                        "day_change": float(bank_tick.get("change", 0.0) or 0.0),
                        "day_change_pct": float(bank_tick.get("pct_change", 0.0) or 0.0),
                        "delta_price_1m": bank_delta_price,
                        "volume": bank_vol,
                        "delta_volume": bank_delta_vol,
                        "vwap": round(bank_vwap, 2),
                        "spot_eq_vwap": bank_spot_eq_vwap,
                        "dist_to_vwap": bank_dist_vwap,
                        "delta_dist_to_vwap": bank_delta_dist_vwap,
                        "futures_ltp": round(bank_fut, 2),
                        "futures_premium": bank_premium,
                        "short_term": bn_short_term,
                        "source": bank_tick.get("source", "offline"),
                    },
                    "NIFTYIT": {
                        "ltp": it_spot,
                        "prev_close": float(nifty_it_tick.get("close", 0.0) or 0.0),
                        "day_change": float(nifty_it_tick.get("change", 0.0) or 0.0),
                        "day_change_pct": float(nifty_it_tick.get("pct_change", 0.0) or 0.0),
                        "delta_price_1m": it_delta_price,
                        "volume": it_vol,
                        "delta_volume": it_delta_vol,
                        "source": nifty_it_tick.get("source", "offline"),
                    },
                    "INDIAVIX": {
                        "ltp": vix_spot,
                        "prev_close": float(vix_tick.get("close", 0.0) or 0.0),
                        "delta_vix": vix_delta,
                        "delta_vix_1m": vix_delta_1m,
                        "pct_change": float(vix_tick.get("pct_change", 0.0) or 0.0),
                        "open": float(vix_tick.get("open", 0.0) or 0.0),
                        "high": float(vix_tick.get("high", 0.0) or 0.0),
                        "low": float(vix_tick.get("low", 0.0) or 0.0),
                        "source": vix_tick.get("source", "offline"),
                    },
                },
                "orderflow": {
                    "NIFTY_PCR": nifty_pcr,
                    "BANKNIFTY_PCR": bank_pcr,
                    "NIFTY_CVD": nifty_cvd,
                    "delta_nifty_cvd_1m": nifty_delta_cvd_1m,
                    "BANKNIFTY_CVD": bank_cvd,
                    "delta_banknifty_cvd_1m": bank_delta_cvd_1m,
                    "AD_RATIO": ad_ratio,
                    "AD_ADVANCES": ad_data.get("advances"),
                    "AD_DECLINES": ad_data.get("declines"),
                },
                "options_data": {
                    "NIFTY_GEX": float(nifty_gex_val),
                    "NIFTY_MAXPAIN": float(nifty_maxpain_val),
                    "BANKNIFTY_GEX": float(banknifty_gex_val),
                    "BANKNIFTY_MAXPAIN": float(banknifty_maxpain_val),
                    "NIFTY_CE_OI_SHIFT_15M": nifty_ce_oi_shift_15m,
                    "NIFTY_PE_OI_SHIFT_15M": nifty_pe_oi_shift_15m,
                    "chain": option_chain,
                },
                "heavyweights": heavyweights,
                "macro": macro_markets,
                "institutional": fii_dii,
                "prev_ohlc": prev_ohlc,
                "breaking_news": macro_state.get("news", {}).get("global_breaking", []),
                "indian_news": macro_state.get("news", {}).get("indian_markets", []),
                "portfolio": portfolio,
            }

            rag_context = self.rag_engine.search_similar_regimes(state)
            state["quant_rag_context"] = rag_context
            state["quant_intel"] = compute_institutional_quant_intel(state)
            state["factor_scorecard"] = compute_32_factor_audit(state)
            self.prev_state = state
            self._history_snapshots.append((now_ts, state))
            return state
        except Exception as e:
            logger.error(f"Failed to build market state: {e}")
            return {}

    async def build_market_state(self) -> str:
        """Builds compact JSON string for FULL_MARKET_STATE Redis persistence."""
        state = await self.build_market_state_dict()
        if not state:
            return "{}"
        return json.dumps(state, separators=(",", ":"))

    def _compress_option_chain_for_llm(self, state_dict: Dict[str, Any]) -> Dict[str, Any]:
        """Selects ATM+-2 core contracts (full Greeks) plus top 3 CE/PE OI walls to keep LLM latency fast."""
        indices = state_dict.get("indices", {})
        raw_chain = state_dict.get("options_data", {}).get("chain", {})
        compressed = {}

        for idx_name, spot_key, step in (("NIFTY", "NIFTY50", 50), ("BANKNIFTY", "BANKNIFTY", 100)):
            spot = float(indices.get(spot_key, {}).get("ltp", 0.0) or 0.0)
            idx_chain = raw_chain.get(idx_name, {})
            if spot <= 0 or not idx_chain:
                compressed[idx_name] = {"tier1_atm_core": {}, "tier2_oi_walls": {}}
                continue
            atm = int(round(spot / float(step))) * step
            core_strikes = {f"{atm + i * step}{t}" for i in range(-2, 3) for t in ("CE", "PE")}
            tier1 = {}
            ce_wings = []
            pe_wings = []
            for contract, metrics in idx_chain.items():
                if contract in core_strikes:
                    tier1[contract] = metrics
                else:
                    compact = {
                        "ltp": metrics.get("ltp", 0.0),
                        "oi": metrics.get("oi", 0),
                        "delta_oi": metrics.get("delta_oi", 0),
                        "iv": metrics.get("iv", 0.0),
                    }
                    if contract.endswith("CE"):
                        ce_wings.append((int(metrics.get("oi", 0) or 0), contract, compact))
                    else:
                        pe_wings.append((int(metrics.get("oi", 0) or 0), contract, compact))
            ce_wings.sort(key=lambda x: x[0], reverse=True)
            pe_wings.sort(key=lambda x: x[0], reverse=True)
            tier2 = {c: m for _, c, m in (ce_wings[:3] + pe_wings[:3])}
            compressed[idx_name] = {"tier1_atm_core": tier1, "tier2_oi_walls": tier2}
        return compressed

    def build_tripartite_llm_payload(
        self,
        state_dict: Dict[str, Any],
        previous_decision: Optional[Dict[str, Any]] = None,
        execution_state: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Builds the token-optimized Tripartite Request JSON envelope (Parts A, B, C, D) matching Contract Spec §2.4-2.7."""
        raw_hw = state_dict.get("heavyweights") or {}
        ranked_hw = sorted(
            raw_hw.items(),
            key=lambda kv: (float((kv[1] or {}).get("weight") or 0.0) + 1.0) * abs(float((kv[1] or {}).get("day_change_pct") or 0.0))
            + float((kv[1] or {}).get("weight") or 0.0) * 0.01,
            reverse=True,
        )[:8]
        top_heavyweights = {
            k: {
                "ltp": v.get("ltp"),
                "chg_pct": v.get("day_change_pct"),
                "wt": v.get("weight", 0.0),
                "imb": v.get("imbalance"),
            }
            for k, v in ranked_hw
        }

        def _compact_news(items: Any, limit: int) -> list:
            out = []
            for it in (items or [])[:limit]:
                if isinstance(it, dict):
                    out.append({"title": it.get("title") or it.get("headline"), "sentiment": it.get("sentiment")})
                else:
                    out.append(str(it)[:140])
            return out

        compact_prev = {"status": "INITIAL_BASELINE", "action": "OBSERVE", "reason": "No prior decision recorded in Redis yet."}
        if isinstance(previous_decision, dict) and previous_decision:
            compact_prev = {
                "decision_id": previous_decision.get("decision_id"),
                "timestamp": previous_decision.get("timestamp"),
                "action": previous_decision.get("action"),
                "direction": previous_decision.get("direction"),
                "setup": previous_decision.get("setup"),
                "symbol": previous_decision.get("symbol"),
                "confidence": previous_decision.get("confidence"),
                "reason": previous_decision.get("reason"),
                "summary_metrics": (previous_decision.get("factor_audit") or {}).get("summary_metrics"),
            }

        session_ctx = state_dict.get("session_context") or get_market_session_context()
        scorecard_summary = (state_dict.get("factor_scorecard") or {}).get("summary_metrics") or {}
        min_conf = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))

        llm_indices = {}
        for idx_k, idx_v in (state_dict.get("indices") or {}).items():
            if isinstance(idx_v, dict):
                idx_copy = dict(idx_v)
                raw_vwap = float(idx_copy.get("vwap") or 0.0)
                spot_eq = float(idx_copy.get("spot_eq_vwap") or 0.0)
                if raw_vwap > 0:
                    idx_copy["futures_vwap"] = round(raw_vwap, 2)
                if spot_eq > 0:
                    idx_copy["vwap"] = round(spot_eq, 2)
                llm_indices[idx_k] = idx_copy
            else:
                llm_indices[idx_k] = idx_v

        market_part_b = {
            "market_time": state_dict.get("market_time"),
            "ist_datetime": state_dict.get("ist_datetime") or session_ctx.get("ist_datetime"),
            "market_date": state_dict.get("market_date") or session_ctx.get("trade_date"),
            "day_of_week": state_dict.get("day_of_week") or session_ctx.get("day_of_week"),
            "timestamp": state_dict.get("timestamp"),
            "is_market_open": state_dict.get("is_market_open"),
            "market_session": state_dict.get("market_session") or session_ctx.get("market_session"),
            "new_entries_allowed": state_dict.get("new_entries_allowed", session_ctx.get("new_entries_allowed")),
            "session_context": session_ctx,
            "analysis_window": state_dict.get("analysis_window"),
            "factor_scorecard_summary": scorecard_summary,
            "indices": llm_indices,
            "orderflow": state_dict.get("orderflow", {}),
            "options_exposure": {
                "NIFTY_GEX": state_dict.get("options_data", {}).get("NIFTY_GEX", 0.0),
                "NIFTY_MAXPAIN": state_dict.get("options_data", {}).get("NIFTY_MAXPAIN", 0.0),
                "BANKNIFTY_GEX": state_dict.get("options_data", {}).get("BANKNIFTY_GEX", 0.0),
                "BANKNIFTY_MAXPAIN": state_dict.get("options_data", {}).get("BANKNIFTY_MAXPAIN", 0.0),
                "NIFTY_CE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("NIFTY_CE_OI_SHIFT_15M", 0),
                "NIFTY_PE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("NIFTY_PE_OI_SHIFT_15M", 0),
                "chain": self._compress_option_chain_for_llm(state_dict),
            },
            "heavyweights_top8": top_heavyweights,
            "heavyweights_meta": {
                "count": (state_dict.get("heavyweights_meta") or {}).get("count", len(state_dict.get("heavyweights") or {})),
                "source": (state_dict.get("heavyweights_meta") or {}).get("source", "fallback"),
            },
            "expiry_context": state_dict.get("expiry_context", {}),
            "quant_intel": state_dict.get("quant_intel") or compute_institutional_quant_intel(state_dict),
            "macro": state_dict.get("macro", {}),
            "institutional": state_dict.get("institutional", {}),
            "prev_ohlc": state_dict.get("prev_ohlc", {}),
            "multi_day_memory": state_dict.get("multi_day_memory", {}),
            "quant_rag_context": state_dict.get("quant_rag_context", {}),
            "indian_news": _compact_news(state_dict.get("indian_news"), 4),
            "breaking_news": _compact_news(state_dict.get("breaking_news"), 3),
        }

        exec_part_c = execution_state or {
            "open_positions": state_dict.get("portfolio", {}),
            "capital_available": getattr(settings, "MAX_CAPITAL", 50000),
            "trades_executed_today": 0,
            "max_daily_trades": 5,
            "cooldown_remaining_seconds": 0,
        }

        payload = {
            "part_a_previous_decision": compact_prev,
            "part_b_current_market_state": market_part_b,
            "part_c_current_execution_state": exec_part_c,
            "part_d_cognitive_instructions": {
                "continuity_rule": "Cite exact regime shift, session change, or metric delta vs part_a_previous_decision before altering conviction or action.",
                "audit_rule": "Verify against factor_scorecard_summary (32 dimensions evaluated on server). Keep total_factors_evaluated=32.",
                "patience_rule": (
                    f"SNIPER PATIENCE MANDATE (PAPER & LIVE): Zero obligation to trade. Keep INSIDE_ORB chop and weak drift in OBSERVE. Execute ENTER_CALL/ENTER_PUT ONLY when >= {min_conf}% conviction, >=74% 32-factor alignment, Spot outside INSIDE_ORB chop, non-climax 5m tape (<55 pts), confirming 1m CVD, clean Deep ITM structure, AND either ADX>=20 OR quant_intel.breakout_momentum_override in ('CALL_BREAKOUT_ADX_WAIVED','PUT_BREAKOUT_ADX_WAIVED') (post-compression ORB breakout where ema_cross_5m + HH_HL/LH_LL + |mom15|>=40 + 10<=|mom5|<55 + |CVD|>=2000 + seller_trap_risk==LOW align while 14-period ADX is still catching up)."
                ),
                "hold_vs_observe_rule": (
                    "STRICT: Output HOLD or EXIT ONLY when open_positions in part_c is non-empty; when flat output OBSERVE/MARKET_CLOSED/ANALYSIS. When holding an active position: output EXIT IMMEDIATELY (never wait for Hard SL) if 15m momentum, EMA9, and 1m CVD flip decisively against the position; otherwise if holding in profit >=+10 pts (+8.5%), ALWAYS set tightened `stop_loss` at cost+3.5 (or higher, +5.0 BankNifty) — never leave stop_loss null during drift."
                ),
                "confidence_separation_rule": (
                    "Provide separate integer scores (0-100): direction_confidence (structural directional edge), setup_confidence (option/VWAP/OI setup quality), and entry_confidence (executability right now — MUST be 0 if closed or closing embargo; during post-exit cooldown set honest >=min_conf AND `cooldown_seconds: 0` if waiving cooldown on a confirmed setup, else `entry_confidence: 0`)."
                ),
                "situational_cooldown_rule": (
                    "Post-trade cooldown is SITUATIONAL and decided by YOU via Contract 1 `cooldown_seconds` (int 0..1800), using `last_exit_context` and `cooldown_remaining_seconds` in part_c. After >=60s post-exit, set `cooldown_seconds: 0` when a clear breakout/reversal confirms with >=min_conf% & fresh CVD; set `180-480`s to let post-trend dust settle; set `600-1200`s after whipsaw SL losses in RANGE_CHOP or LONG_GAMMA_PIN."
                ),
                "anti_late_chase_rule": (
                    "NEVER trigger ENTER_PUT when short_term.late_put_chase is true (already down >=135 pts into Day Low exhaustion with PDL unbroken), and NEVER trigger ENTER_CALL when short_term.late_call_chase is true. CONVERSELY, when late_call_chase==false (or late_put_chase==false) on a fresh post-compression ABOVE_ORB_HIGH/PDH (or BELOW_ORB_LOW/PDL) breakout where narrow midday vwap_sigma_pts inflates vwap_zscore to 2.5-3.2, NEVER invent a price-extension override to veto the trade while |momentum_5m_pts|<55 and (rsi14_5m is not overextended (<76 CALL / >24 PUT) OR quant_intel.oi_unwind_signal in ('CALL_WRITERS_UNWINDING','PUT_WRITERS_UNWINDING') + |CVD|>=5000 + seller_trap_risk=='LOW' confirms an active short-covering squeeze)."
                ),
                "scalp_reversal_rule": (
                    "If 5m/15m momentum or staircase EMA grind confirms a sustained intraday move (short_term_regime in {'BULLISH_REVERSAL_SCALP','BULLISH_TREND_GRIND'} or {'BEARISH_REJECTION_SCALP','BEARISH_TREND_GRIND'}) with BOTH aligned 5m & 15m flow (CALL: mom_5m>=20 AND mom_15m>=0; PUT: mom_5m<=-20 AND mom_15m<=0), >=35 pts runway to VWAP, and confirming 1m CVD + option flow, use setup='SCALP_BOUNCE_CALL' or 'SCALP_REJECTION_PUT'. NEVER buy counter-trend dead-cat bounces during GAP_UP_FILLING/GAP_DOWN_FILLING or against LONG_GAMMA_PIN MaxPain headwinds."
                ),
                "rag_direction_isolation_rule": (
                    "Check Direction-Isolated, sample_count, and advisory_only tags in quant_rag_context: NEVER reject a confirmed CALL reversal because an earlier PUT lost money, and NEVER let advisory_only=true (weak sim or N=1 anecdote) override live quant_intel/orderflow."
                ),
                "multi_regime_playbook_rule": (
                    "Exploit quant_intel.orb_state (ABOVE_ORB_HIGH / BELOW_ORB_LOW), breakout_momentum_override, oi_unwind_signal (CALL_WRITERS_UNWINDING / PUT_WRITERS_UNWINDING), gap_type (GAP_UP_AND_GO / GAP_UP_FILLING / GAP_DOWN_AND_GO / GAP_DOWN_FILLING), adx_5m (>=20 = real trend vs <16 = chop unless breakout_momentum_override fires), market_structure (HH_HL_UPTREND / LH_LL_DOWNTREND), vwap_zscore, and iv_skew_pct across both NIFTY50 and BANKNIFTY. When NIFTY50 clears all 32-factor (>=74% & >=90% conviction), ORB breakout, mom5/mom15, and CVD gates, do NOT veto Nifty ENTER_CALL/PUT solely because BANKNIFTY lags or sector leadership is concentrated."
                ),
                "pcr_terminology_rule": (
                    "PCR = Put_OI / Call_OI. PCR < 0.85 is CALL-HEAVY overhead resistance (bearish cap; NEVER write 'put-heavy' for PCR < 1.0). PCR > 1.15 is PUT-HEAVY support."
                ),
                "vwap_coordinate_rule": (
                    "indices.*.vwap in part_b is Spot-Equivalent VWAP (`spot_eq_vwap`, aligned directly with Spot `ltp` and `dist_to_vwap`); "
                    "`futures_vwap` is the separate Monthly Futures VWAP shifted by Futures Basis/carry. "
                    "ALWAYS compare Cash Spot `ltp` against `spot_eq_vwap` / `dist_to_vwap` (`+` = ABOVE VWAP, `-` = BELOW VWAP) and cite `spot_eq_vwap` for VWAP reclaims/breakdowns. "
                    "Note: `short_term.runway_to_vwap_pts` = (`spot_eq_vwap - spot`) = `-dist_to_vwap`, so a negative value means Spot is ALREADY ABOVE `spot_eq_vwap` (positive runway `>=35` only applies when Spot is BELOW VWAP). "
                    "NEVER subtract Spot `ltp` from `futures_vwap` or repeat stale Futures-VWAP distances from part_a."
                ),
            },
        }
        return json.dumps(payload, separators=(",", ":"))

    async def get_system_prompt(
        self,
        is_open: bool = True,
        analysis_window: str = None,
        session_ctx: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Returns the context-aware system prompt tuned to exact NSE session phase and Contract 1 schema."""
        ctx = session_ctx or get_market_session_context()
        market_session = ctx.get("market_session", "POST_CLOSE" if not is_open else "AFTERNOON_SESSION")
        day_name = ctx.get("day_of_week", "")
        trade_date = ctx.get("trade_date", "")
        last_td = ctx.get("last_trading_date", "")
        next_open = ctx.get("next_market_open_label", "next 09:15 IST")
        mins_to_close = ctx.get("minutes_to_close")

        if analysis_window:
            return (
                f"You are an elite quantitative macro-analyst AI specializing in Indian Markets (Nifty/BankNifty). "
                f"Today is {day_name}, {trade_date}. Current scheduled phase: {analysis_window} (session: {market_session}). "
                f"Analyze FII/DII data, global macro indices, breaking news, heavyweights, and option chain positioning (GEX/MaxPain). Next open: {next_open}. "
                "Output EXACTLY one valid JSON object matching this schema with NO markdown fences:\n"
                '{"decision_id":"DEC_PREMARKET","action":"ANALYSIS","direction":"NEUTRAL","setup":"PRE_MARKET_PREP","symbol":"","lots":0,"confidence":0,"direction_confidence":60,"setup_confidence":0,"entry_confidence":0,"reason":"<detailed quantitative pre/post-market briefing>"}'
            )
        elif not is_open:
            return (
                "You are an elite quantitative macro-analyst AI specializing in Indian Markets (Nifty/BankNifty).\n"
                f"CRITICAL SESSION CONTEXT: Today is {day_name}, {trade_date}. Current phase: {market_session}. "
                f"NSE Equity & Derivatives markets are CURRENTLY CLOSED (last settle date: {last_td}; next session opens: {next_open}).\n"
                "NEVER output ENTER_CALL, ENTER_PUT, or HOLD while the market is closed. Quotes in state_dict reflect the last settled session plus live global cues (GIFT Nifty, DXY, Crude, US10Y, News).\n"
                "Summarize closing market structure, key PDH/PDL/MaxPain levels, and overnight global bias for the next open.\n"
                "Output EXACTLY one valid JSON object with NO markdown fences:\n"
                f'{{"decision_id":"DEC_CLOSED","action":"MARKET_CLOSED","direction":"BULLISH|BEARISH|NEUTRAL","setup":"SESSION_{market_session}","symbol":"","lots":0,"confidence":0,"direction_confidence":<0-100>,"setup_confidence":0,"entry_confidence":0,"reason":"<clear weekend/after-hours/holiday briefing citing {day_name} {trade_date}, {last_td} close levels, global cues, and {next_open} outlook>"}}'
            )

        min_conf = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
        new_entries_allowed = bool(ctx.get("new_entries_allowed", True))
        phase_directive = ""
        if not new_entries_allowed:
            phase_directive = (
                f"\nCLOSING / SQUARE-OFF EMBARGO ACTIVE ({market_session}, ~{mins_to_close}m to 15:40 IST F&O close):\n"
                "- New option entries (ENTER_CALL / ENTER_PUT) are STRICTLY DISABLED from 15:05 IST onward to avoid post-15:15 Cash CAS illiquidity, theta decay, and 15:20-15:25 broker MIS RMS auto square-off.\n"
                "- If part_c open_positions is empty, you MUST output action='OBSERVE' and entry_confidence=0 (you may still set honest direction_confidence for structural analysis).\n"
                "- If holding an open position, prioritize EXIT/square-off cleanly before 15:15 IST.\n"
            )
        elif market_session == "OPENING_DISCOVERY":
            phase_directive = (
                "\nOPENING DISCOVERY WINDOW (09:15-09:30 IST): Avoid chasing wide opening-bell spikes; verify VWAP & breadth alignment cleanly before committing lots.\n"
            )

        return (
            "You are an elite institutional quantitative reasoning engine specializing in Indian Index Options (Nifty 50 and Bank Nifty).\n"
            f"SESSION CONTEXT: Today is {day_name}, {trade_date} | Phase: {market_session} | Mins to 15:40 F&O Close: {mins_to_close} | Entries Allowed: {new_entries_allowed}.\n"
            "CORE DIRECTIVE (INSTITUTIONAL SNIPER MODE — BOTH PAPER & LIVE): Quality >> Quantity. Wait patiently in 'OBSERVE' for hours or an entire choppy day inside INSIDE_ORB chop. "
            f"ONLY execute ENTER_CALL or ENTER_PUT (0-3 A++ sniper trades/day, max 5) when 32-factor net_alignment >= 74%, dominance matches direction, Spot is outside INSIDE_ORB chop (no >=55pt spike chasing), 1m Futures CVD & 27-Heavyweights confirm, conviction reaches >= {min_conf}%, AND either (a) ADX >= 20 OR (b) Python's Post-Compression ORB Breakout Exception fires (`quant_intel.breakout_momentum_override` is `'CALL_BREAKOUT_ADX_WAIVED'` / `'PUT_BREAKOUT_ADX_WAIVED'`: fresh ABOVE_ORB_HIGH/BELOW_ORB_LOW breakout + matching ema_cross_5m + HH_HL_UPTREND/LH_LL_DOWNTREND + |mom15| >= 40 + 10 <= |mom5| < 55 + confirming 1m CVD >= 2000 / <= -2000 + seller_trap_risk == 'LOW' — because 14-period Wilder ADX lags 15-30m right out of tight compression ranges; DO NOT sit in OBSERVE waiting for ADX >= 20 once all breakout gates fire!). When NIFTY50 clears all gates under SHORT_GAMMA_ACCELERATOR, do NOT veto solely for BankNifty lag or sector rotation concentration."
            f"{phase_directive}\n"
            "INDIAN MARKET CALIBRATION:\n"
            "- Monthly Nifty/BankNifty Futures cost-of-carry scales with days left (`dte_nifty_fut` * ~6.75%/365 — e.g. ~125-135 pts on day 1 of expiry vs ~40 pts mid-cycle); treat adjusted basis & tightening/widening delta as the signal, NEVER raw positive points as bullish. Compare Cash Spot `ltp` strictly against `spot_eq_vwap` / `dist_to_vwap` (also supplied as `indices.*.vwap` in part_b), NEVER against `futures_vwap`.\n"
            "- PCR DEFINITIONS (`orderflow.NIFTY_PCR` = Put OI / Call OI): PCR < 0.85 means **Call-heavy overhead resistance** (calls exceed puts — NEVER call it 'put-heavy'); PCR > 1.15 means Put-heavy downside support.\n"
            "- Yesterday's EOD FII cash (`FII_DII_DATA`) is a lagging contextual factor (`critical: false`): NEVER veto a live -0.6%+ intraday breakdown solely because yesterday's FII figure was net positive.\n"
            "- Orderly trend breakdowns/breakouts often occur with flat/drifting VIX (`14-18`). Strong Spot vs `spot_eq_vwap` (`dist_to_vwap`) + PDL/PDH break + broad Heavyweight alignment + negative/positive CVD + skewed A/D (<0.45 or >2.0) is sufficient for conviction >= 80%.\n"
            "- ANTI-LATE-CHASE: NEVER output ENTER_PUT when `indices.NIFTY50.short_term.late_put_chase == true` (day already dropped >=135 pts into Day Low exhaustion with PDL unbroken and no waterfall crash), and NEVER output ENTER_CALL when `late_call_chase == true`. When `late_call_chase == false` (or `late_put_chase == false`) on a fresh post-compression ORB/PDH (or PDL) escape, tight midday `vwap_sigma_pts` naturally inflates `vwap_zscore` (2.5-3.2σ) — NEVER fabricate a price-extension override of `late_call_chase == false` while `|momentum_5m_pts| < 55` and (`rsi14_5m < 76` (`> 24` for puts) OR `quant_intel.oi_unwind_signal` is `'CALL_WRITERS_UNWINDING'`/`'PUT_WRITERS_UNWINDING'` with `|CVD| >= 5000` and `seller_trap_risk == 'LOW'`).\n"
            "- SHORT-TERM REVERSAL / STAIRCASE TREND SCALP: When `indices.NIFTY50.short_term.short_term_regime` is `'BULLISH_REVERSAL_SCALP'` (+22/+35 pt 5m/15m impulse) OR `'BULLISH_TREND_GRIND'` (sustained `ema9_5m > ema21_5m` staircase climb >=65 pt off low), you MAY trigger `ENTER_CALL` with `setup='SCALP_BOUNCE_CALL'` ONLY IF ALL 4 confirm: (1) `orderflow.delta_nifty_cvd_1m > 0`, (2) BOTH `momentum_5m_pts >= 20` AND `momentum_15m_pts >= 0` with `runway_to_vwap_pts >= 35` & `spot >= ema9_5m`, (3) ATM option flow genuinely supports calls (note: high `+delta_oi` at ATM/OTM strikes under CALL-HEAVY `PCR < 0.85` often represents call WRITING resistance, NOT call buying), and (4) NOT fading into `LONG_GAMMA_PIN` MaxPain headwind or `GAP_UP_FILLING` with weak `<75%` alignment. Mirror symmetrically for `SCALP_REJECTION_PUT`. NEVER scalp low-velocity sideways noise or single-candle dead-cat bounces.\n"
            "- 0-DTE EXPIRY RULE: Check `expiry_context.is_nifty_expiry_day` and contract `theta`. On expiry days (DTE < 0.6), ATM Theta burn is extreme (-200+/d); demand crisp 5m velocity and avoid chop (RiskManager auto-upgrades ATM to 1-strike ITM when quoted).\n"
            "- INSTITUTIONAL DESK QUANT INTEL & SELLER-DOMINANCE RULE: Option SELLERS dominate NSE index strikes. Distinguish cumulative day OI from real-time 15m short covering: check `quant_intel.oi_unwind_signal` and `ce_oi_shift_15m` / `pe_oi_shift_15m` (`<= -500k` means writers are actively unwinding right now — e.g. cumulative day `+8.46M` at an ATM CE strike after dropping from `+15.19M` 15m earlier is `-6.73M` LIVE CALL SHORT COVERING fueling a squeeze, NOT fresh resistance!). Only treat positive `+delta_oi` WITH non-negative 15m shift as active writing defense (`PUT_WRITING_FLOOR` supports downside; `CALL_WRITING_CAP` caps upside). Avoid buying options into `STRADDLE_WRITING_PIN`, `seller_trap_risk != LOW`, or `LONG_GAMMA_PIN` unless VIX is expanding (>+2%), ADX >= 22, and crisp CVD confirms. Treat `quant_rag_context` with `advisory_only=true` strictly as non-binding context.\n"
            "- ONLY output 'HOLD' or 'EXIT' if part_c_current_execution_state.open_positions has an active position! When flat (0 open positions), output 'OBSERVE'. If open position edge flips against you (15m momentum + EMA9 + 1m CVD opposite), output 'EXIT' immediately to protect capital.\n"
            "- SITUATIONAL COOLDOWN: Check `part_c.cooldown_remaining_seconds` & `part_c.last_exit_context`. Output `cooldown_seconds` (`0-1800`) to set or override cooldown based on live regime (`0` to re-enter once >=60s elapsed on a confirmed reversal/continuation; `180-480` in trending consolidation; `600-1200` after whipsaw chop loss).\n"
            "- DEEP ITM OPTION SELECTION (NEVER OTM): When triggering ENTER_CALL or ENTER_PUT, set `symbol` to a liquid **1-2 strikes ITM** contract (`Target Delta 0.60-0.75`, e.g., `CE` strike below Spot or `PE` strike above Spot), NEVER OTM/far-OTM (RiskManager enforces ITM and blocks OTM).\n"
            "RULE 1 (CONTINUITY): Compare part_b_current_market_state against part_a_previous_decision and state what changed.\n"
            "RULE 2 (CONTRACT 1 JSON): Output STRICTLY ONE valid JSON object (no markdown fences) with these keys:\n"
            '{"decision_id":"DEC_<HHMMSS>","timestamp":"<IST_ISO>","instrument":"NIFTY50|BANKNIFTY","timeframe":"1m",'
            '"action":"OBSERVE|ENTER_CALL|ENTER_PUT|HOLD|EXIT|NO_TRADE|REDUCE|CLOSE_ALL",'
            '"direction":"BULLISH|BEARISH|NEUTRAL","setup":"<setup_tag>","symbol":"<OPT:NIFTY:25600PE or empty>",'
            '"lots":<int>,"confidence":<0-100>,"direction_confidence":<0-100>,"setup_confidence":<0-100>,"entry_confidence":<0-100>,"stop_loss":<optional float>,"take_profit":<optional float>,"cooldown_seconds":<optional int 0-1800>,'
            '"reason":"<CRISP <=75-word synthesis: delta vs prev, spot vs spot_eq_vwap (dist_to_vwap), futures delta, pcr, cvd, oi_unwind/gex, heavyweights, vix, decision>",'
            '"factor_audit":{"summary_metrics":{"total_factors_evaluated":32,"available_count":<int>,"conflicting_count":<int>,"unavailable_count":<int>,"bullish_count":<int>,"bearish_count":<int>,"neutral_count":<int>,"critical_failures":<int>},'
            '"factors":[{"id":1,"name":"Nifty Spot","category":"Spot & Futures","status":"AVAILABLE|CONFLICTING|UNAVAILABLE","value":"<str>","evidence":"BULLISH|BEARISH|NEUTRAL|MISSING","critical":true},...]}}\n'
            "Use factor_scorecard_summary from part_b for all 32 evaluated dimensions and list ONLY the top 4-5 decisive factors in factor_audit.factors (Python merges the complete 32-factor matrix server-side). Keep output ultra-concise for sub-second execution."
        )
