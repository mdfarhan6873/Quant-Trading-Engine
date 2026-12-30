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


def _calc_rsi_series(values: List[float], period: int = 14) -> List[Optional[float]]:
    """Computes Wilder's RSI(14) series across close prices."""
    n = len(values)
    out: List[Optional[float]] = [None] * n
    if n < period + 2:
        return out
    gains = [max(values[i] - values[i - 1], 0.0) for i in range(1, n)]
    losses = [max(values[i - 1] - values[i], 0.0) for i in range(1, n)]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    out[period] = 100.0 if avg_loss <= 1e-9 and avg_gain > 0 else (50.0 if avg_loss <= 1e-9 else round(100.0 - (100.0 / (1.0 + avg_gain / avg_loss)), 1))
    for i in range(period, len(gains)):
        avg_gain = ((avg_gain * (period - 1)) + gains[i]) / period
        avg_loss = ((avg_loss * (period - 1)) + losses[i]) / period
        if avg_loss <= 1e-9:
            out[i + 1] = 100.0 if avg_gain > 0 else 50.0
        else:
            rs = avg_gain / avg_loss
            out[i + 1] = round(100.0 - (100.0 / (1.0 + rs)), 1)
    return out


def _calc_session_rsi_series(values: List[float], period: int = 14, atr_seed: float = 15.0) -> List[Optional[float]]:
    """
    Computes session-isolated Wilder RSI(14) seeded neutrally at 50.0 at market open
    so yesterday's closing climax (e.g. RSI=84 at 15:30) never contaminates today's 09:15-11:00 signals.
    """
    n = len(values)
    if n < 3:
        return [None] * n
    diffs = [values[i] - values[i - 1] for i in range(1, n)]
    gains = [max(d, 0.0) for d in diffs]
    losses = [max(-d, 0.0) for d in diffs]
    base_step = max(2.0, float(atr_seed or 15.0) * 0.28)
    out: List[Optional[float]] = [50.0]
    avg_gain = base_step
    avg_loss = base_step
    for g, l in zip(gains, losses):
        avg_gain = ((avg_gain * (period - 1)) + g) / period
        avg_loss = ((avg_loss * (period - 1)) + l) / period
        if avg_loss <= 1e-9:
            out.append(100.0 if avg_gain > 0 else 50.0)
        else:
            rs = avg_gain / avg_loss
            out.append(round(100.0 - (100.0 / (1.0 + rs)), 1))
    return out


def _calc_rsi(values: List[float], period: int = 14) -> Optional[float]:
    """Computes Wilder's RSI(14) cleanly across close prices."""
    series = _calc_rsi_series(values, period=period)
    return series[-1] if series else None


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


def compute_realized_volatility_pct(bars: List[Dict[str, Any]], window_bars: int = 15) -> Optional[float]:
    """
    Computes annualized intraday Realized Volatility (%) from contiguous 1-minute close log returns
    using NSE cash/F&O calendar scaling (252 sessions * 375 mins/day).
    """
    if not bars or len(bars) < 7:
        return None
    tail = bars[-(max(7, int(window_bars)) + 1) :]
    sq_sum = 0.0
    n_rets = 0
    for i in range(1, len(tail)):
        c0 = float(tail[i - 1].get("close") or 0.0)
        c1 = float(tail[i].get("close") or 0.0)
        t0 = int(tail[i - 1].get("timestamp") or 0)
        t1 = int(tail[i].get("timestamp") or 0)
        if c0 <= 0 or c1 <= 0:
            continue
        if t0 > 0 and t1 > 0 and (t1 - t0) > 300:
            continue
        log_r = math.log(c1 / c0)
        if abs(log_r) >= 0.03:
            continue
        sq_sum += log_r * log_r
        n_rets += 1
    if n_rets < 6:
        return None
    rv_annual = math.sqrt((252.0 * 375.0 / n_rets) * sq_sum) * 100.0
    return round(max(1.0, min(150.0, rv_annual)), 2)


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
    day_high = 0.0
    day_high_age_mins: Optional[int] = None
    if highs:
        day_high = round(max(highs), 2)
        hi_ts = max((b["timestamp"] for b in today_bars if round(b["high"], 2) == day_high and b["timestamp"] > 0), default=0)
        latest_ts_hi = int(today_bars[-1]["timestamp"] or 0) if today_bars else 0
        if hi_ts > 0 and latest_ts_hi >= hi_ts:
            day_high_age_mins = int((latest_ts_hi - hi_ts) // 60)

    lows = [b["low"] for b in today_bars if b["low"] > 0]
    if tick_low > 0 and not (is_pre_open and is_prior_session_bars):
        lows.append(float(tick_low))
    if bar_spot > 0:
        lows.append(float(bar_spot))
    day_low = 0.0
    day_low_age_mins: Optional[int] = None
    if lows:
        day_low = round(min(lows), 2)
        lo_ts = max((b["timestamp"] for b in today_bars if round(b["low"], 2) == day_low and b["timestamp"] > 0), default=0)
        latest_ts_lo = int(today_bars[-1]["timestamp"] or 0) if today_bars else 0
        if lo_ts > 0 and latest_ts_lo >= lo_ts:
            day_low_age_mins = int((latest_ts_lo - lo_ts) // 60)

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
    # Capture completed 5m closes BEFORE overwriting [-1] with live bar_spot.
    # If the latest 1m bar closes a 5m bucket (:X4/:X9 IST -> ts % 300 == 240) and
    # the next 1m bar hasn't arrived yet, today_5m_ohlc[-1] IS the latest closed 5m candle.
    raw_last_5m_close = (
        today_5m_ohlc[-1]["close"] if today_5m_ohlc else (bars_5m[-1] if bars_5m else None)
    )
    raw_prev_5m_close = (
        today_5m_ohlc[-2]["close"]
        if len(today_5m_ohlc) >= 2
        else (bars_5m[-2] if len(bars_5m) >= 2 else None)
    )
    last_today_ts = int(today_bars[-1].get("timestamp") or 0) if today_bars else 0
    last_5m_just_closed = last_today_ts > 0 and (last_today_ts % 300) == 240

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
    prev_5m_close = (
        round(float(raw_last_5m_close), 2)
        if (last_5m_just_closed and raw_last_5m_close is not None)
        else (round(float(raw_prev_5m_close), 2) if raw_prev_5m_close is not None else None)
    )
    ema9_prev1 = _calc_ema(bars_5m[:-1], 9) if len(bars_5m) >= 6 else None
    ema9_prev2 = _calc_ema(bars_5m[:-2], 9) if len(bars_5m) >= 7 else None
    ema9_prev3 = _calc_ema(bars_5m[:-3], 9) if len(bars_5m) >= 8 else None
    ema9_slope = round(ema9 - ema9_prev2, 2) if (ema9 is not None and ema9_prev2 is not None) else 0.0
    ema9_slope_3b = round(ema9 - ema9_prev3, 2) if (ema9 is not None and ema9_prev3 is not None) else ema9_slope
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
    # Session-isolated RSI during live intraday sessions prevents yesterday's closing climax
    # (e.g. RSI=84 at 15:30) from falsely locking out today's 09:30-11:00 breakouts.
    today_5m_closes = [b["close"] for b in today_5m_ohlc]
    if is_open is True and n_prior > 0 and len(today_5m_closes) >= 3:
        rsi_series_today = _calc_session_rsi_series(today_5m_closes, period=14, atr_seed=float(atr_5m or (16.0 * idx_scale)))
        rsi14_5m = rsi_series_today[-1]
    else:
        rsi_series_today = _calc_rsi_series(today_5m_closes, period=14) if len(today_5m_closes) >= 16 else _calc_session_rsi_series(today_5m_closes, period=14, atr_seed=float(atr_5m or (16.0 * idx_scale)))
        rsi14_5m = _calc_rsi(bars_5m, period=14)

    # Intraday RSI Divergence detector (catches double-top/double-bottom exhaustion like 11:30 Dec 8!)
    rsi_divergence = "NONE"
    if len(today_5m_ohlc) >= 12 and len(rsi_series_today) == len(today_5m_ohlc):
        prior_slice_h = [b["high"] for b in today_5m_ohlc[:-5]]
        recent_slice_h = [b["high"] for b in today_5m_ohlc[-6:]]
        prior_rsi_h = [float(x) for x in rsi_series_today[:-5] if x is not None]
        recent_rsi_h = [float(x) for x in rsi_series_today[-6:] if x is not None]
        if prior_slice_h and recent_slice_h and prior_rsi_h and recent_rsi_h:
            p_hi, r_hi = max(prior_slice_h), max(recent_slice_h)
            p_rsi_hi, r_rsi_hi = max(prior_rsi_h), max(recent_rsi_h)
            if (
                r_hi >= p_hi - (10.0 * idx_scale)
                and drop_from_day_high <= (48.0 * idx_scale)
                and bounce_from_day_low >= (80.0 * idx_scale)
                and p_rsi_hi >= 66.0
                and r_rsi_hi <= (p_rsi_hi - 4.5)
            ):
                rsi_divergence = "BEARISH_DIV"
            else:
                p_lo = min(b["low"] for b in today_5m_ohlc[:-5])
                r_lo = min(b["low"] for b in today_5m_ohlc[-6:])
                p_rsi_lo, r_rsi_lo = min(prior_rsi_h), min(recent_rsi_h)
                if (
                    r_lo <= p_lo + (10.0 * idx_scale)
                    and bounce_from_day_low <= (48.0 * idx_scale)
                    and drop_from_day_high >= (80.0 * idx_scale)
                    and p_rsi_lo <= 34.0
                    and r_rsi_lo >= (p_rsi_lo + 4.5)
                ):
                    rsi_divergence = "BULLISH_DIV"

    # True Same-Session Swing-Pivot Market Structure with BOS & Change-of-Character (CHoCH)
    # Never mislabels a -493 pt crash below EMA21 as HH_HL_UPTREND on a minor 15m dead-cat bounce!
    market_structure = "COMPRESSION"
    last_swing_high = 0.0
    last_swing_low = 0.0
    struct_tol = 2.0 * idx_scale
    if len(today_5m_ohlc) >= 6:
        win_5m = today_5m_ohlc[-24:]
        swing_highs: List[float] = []
        swing_lows: List[float] = []
        for k in range(1, len(win_5m) - 1):
            if win_5m[k]["high"] >= win_5m[k - 1]["high"] and win_5m[k]["high"] >= win_5m[k + 1]["high"]:
                swing_highs.append(win_5m[k]["high"])
            if win_5m[k]["low"] <= win_5m[k - 1]["low"] and win_5m[k]["low"] <= win_5m[k + 1]["low"]:
                swing_lows.append(win_5m[k]["low"])
        if swing_highs:
            last_swing_high = round(swing_highs[-1], 2)
        if swing_lows:
            last_swing_low = round(swing_lows[-1], 2)

        below_ema21_far = ema21 is not None and bar_spot < (ema21 - 8.0 * idx_scale)
        above_ema21_far = ema21 is not None and bar_spot > (ema21 + 8.0 * idx_scale)
        deep_off_high = bar_spot > 0 and (drop_from_day_high / bar_spot) >= 0.0035
        deep_off_low = bar_spot > 0 and (bounce_from_day_low / bar_spot) >= 0.0035

        # 1. Detect fresh Change of Character (CHoCH) ONLY when reversing out of an opposing trend/extension
        if last_swing_low > 0 and bar_spot < (last_swing_low - struct_tol) and (ema9 is None or bar_spot < ema9 - struct_tol) and (drop_30m_high >= 22.0 * idx_scale):
            if ema_cross == "BULLISH" or (bounce_from_day_low >= 50.0 * idx_scale and len(swing_highs) >= 2 and swing_highs[-1] >= swing_highs[-2] - struct_tol):
                market_structure = "BEARISH_CHOCH"
            else:
                market_structure = "LH_LL_DOWNTREND"
        elif last_swing_high > 0 and bar_spot > (last_swing_high + struct_tol) and (ema9 is None or bar_spot > ema9 + struct_tol) and (bounce_30m_low >= 22.0 * idx_scale):
            if ema_cross == "BEARISH" or (drop_from_day_high >= 50.0 * idx_scale and len(swing_lows) >= 2 and swing_lows[-1] <= swing_lows[-2] + struct_tol):
                market_structure = "BULLISH_CHOCH"
            else:
                market_structure = "HH_HL_UPTREND"
        elif len(swing_highs) >= 2 and len(swing_lows) >= 2:
            sh1, sh2 = swing_highs[-2], swing_highs[-1]
            sl1, sl2 = swing_lows[-2], swing_lows[-1]
            if sh2 > sh1 + struct_tol and sl2 >= sl1 - struct_tol and not (deep_off_high and below_ema21_far):
                market_structure = "HH_HL_UPTREND"
            elif sl2 < sl1 - struct_tol and sh2 <= sh1 + struct_tol and not (deep_off_low and above_ema21_far):
                market_structure = "LH_LL_DOWNTREND"
        if market_structure == "COMPRESSION":
            # Fallback to recent 30m half-window when trend is monotonic with <2 interior fractals
            s1_h = max(b["high"] for b in today_5m_ohlc[-6:-3])
            s2_h = max(b["high"] for b in today_5m_ohlc[-3:])
            s1_l = min(b["low"] for b in today_5m_ohlc[-6:-3])
            s2_l = min(b["low"] for b in today_5m_ohlc[-3:])
            if s2_h > s1_h + struct_tol and s2_l >= s1_l - struct_tol and not (deep_off_high and below_ema21_far):
                market_structure = "HH_HL_UPTREND"
            elif s2_l < s1_l - struct_tol and s2_h <= s1_h + struct_tol and not (deep_off_low and above_ema21_far):
                market_structure = "LH_LL_DOWNTREND"
            elif deep_off_high and ema_cross == "BEARISH" and below_ema21_far:
                market_structure = "LH_LL_DOWNTREND"
            elif deep_off_low and ema_cross == "BULLISH" and above_ema21_far:
                market_structure = "HH_HL_UPTREND"
    elif is_open is True and today_bars:
        if len(today_bars) >= 12:
            mid_i = len(today_bars) // 2
            s1_h = max(b["high"] for b in today_bars[:mid_i])
            s2_h = max(b["high"] for b in today_bars[mid_i:])
            s1_l = min(b["low"] for b in today_bars[:mid_i])
            s2_l = min(b["low"] for b in today_bars[mid_i:])
            if s2_h > s1_h + struct_tol and s2_l >= s1_l - struct_tol:
                market_structure = "HH_HL_UPTREND"
            elif s2_l < s1_l - struct_tol and s2_h <= s1_h + struct_tol:
                market_structure = "LH_LL_DOWNTREND"
        else:
            market_structure = "OPENING_STRUCTURE_FORMING"

    # 15m Opening Range Breakout (ORB) & Opening Gap Classifier
    orb_high, orb_low, or_width_pts, orb_state = 0.0, 0.0, 0.0, ("OPENING_RANGE_FORMING" if (is_open is True and tick_open > 0) else "INSUFFICIENT_BARS")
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
        or_width_pts = round(max(0.0, orb_high - orb_low), 2)
        if len(today_bars) >= 15 and spot > 0:
            if spot > orb_high + (3.0 * idx_scale):
                orb_state = "ABOVE_ORB_HIGH"
            elif spot < orb_low - (3.0 * idx_scale):
                orb_state = "BELOW_ORB_LOW"
            else:
                orb_state = "INSIDE_ORB"
        elif today_bars:
            orb_state = "OPENING_RANGE_FORMING"

    # Post-10:00 IST Consolidation Box Breakout detector (solves stale wide morning OR lockouts)
    consolidation_breakout = ""
    if len(today_bars) >= 35 and spot > 0:
        box_bars = today_bars[-24:-2]
        if box_bars:
            box_hi = max(b["high"] for b in box_bars)
            box_lo = min(b["low"] for b in box_bars)
            box_w = box_hi - box_lo
            atr_cap = max(18.0 * idx_scale, float(atr_5m or (18.0 * idx_scale)) * 2.4)
            if box_w <= atr_cap:
                if spot > box_hi + (2.0 * idx_scale) and mom_5m >= (6.0 * idx_scale):
                    consolidation_breakout = "BULLISH_CONSOL_BREAKOUT"
                elif spot < box_lo - (2.0 * idx_scale) and mom_5m <= (-6.0 * idx_scale):
                    consolidation_breakout = "BEARISH_CONSOL_BREAKOUT"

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
    pdl_break_pad = round(5.0 * idx_scale, 1)
    pdl_break_band = round(35.0 * idx_scale, 1)
    mom_burst = round(35.0 * scale, 1)
    vwap_ext_cap = round(55.0 * scale, 1)
    vwap_bear_extended = (vwap <= 0.0) or ((vwap - spot) >= vwap_ext_cap)
    vwap_bull_extended = (vwap <= 0.0) or ((spot - vwap) >= vwap_ext_cap)
    gap_up_filling = gap_pct >= 0.45 and prev_close > 0 and spot > (prev_close + 15.0 * idx_scale) and mom_15m <= (-35.0 * scale)
    gap_down_filling = gap_pct <= -0.45 and prev_close > 0 and spot < (prev_close - 15.0 * idx_scale) and mom_15m >= (35.0 * scale)
    pdl_active_breakdown = (
        pdl > 0
        and (pdl - pdl_break_band) <= spot <= (pdl - pdl_break_pad)
        and mom_5m <= round(-12.0 * scale, 1)
    )
    pdh_active_breakout = (
        pdh > 0
        and (pdh + pdl_break_pad) <= spot <= (pdh + pdl_break_band)
        and mom_5m >= round(12.0 * scale, 1)
    )

    # Late-chase exhaustion flags (never cleared right ABOVE unbroken PDL or right BELOW unbroken PDH;
    # waived only during active breakdowns/breakouts past the prior-day barrier!)
    late_put_chase = bool(
        spot > 0
        and day_high > 0
        and day_low > 0
        and not gap_up_filling
        and vwap_bear_extended
        and drop_from_day_high >= ext_thresh
        and bounce_from_day_low <= rebound_cap
        and (not pdl_active_breakdown)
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
        and (not pdh_active_breakout)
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
    elif (mom_5m >= (12.0 * idx_scale) and mom_15m >= (24.0 * idx_scale)) and bounce_30m_low >= (25.0 * idx_scale) and above_ema9 and market_structure in ("BULLISH_CHOCH", "HH_HL_UPTREND"):
        st_regime = "BULLISH_REVERSAL_SCALP" if runway_to_vwap >= (15.0 * idx_scale) else "BULLISH_IMPULSE"
    elif (mom_5m >= imp_5m_th or mom_15m >= mom_15m_th) and above_ema9:
        st_regime = "BULLISH_IMPULSE"
    elif ema_cross == "BULLISH" and above_ema9 and mom_15m >= grind_15m_th and mom_5m >= grind_5m_th and (bounce_from_day_low >= grind_low_th or bounce_30m_low >= swing_th):
        st_regime = "BULLISH_TREND_GRIND"
    elif (mom_5m <= -scalp_5m_th or mom_15m <= -mom_15m_th) and drop_30m_high >= swing_th and below_ema9 and runway_to_vwap <= -swing_th:
        st_regime = "BEARISH_REJECTION_SCALP"
    elif (mom_5m <= (-12.0 * idx_scale) and mom_15m <= (-24.0 * idx_scale)) and drop_30m_high >= (25.0 * idx_scale) and below_ema9 and market_structure in ("BEARISH_CHOCH", "LH_LL_DOWNTREND"):
        st_regime = "BEARISH_REJECTION_SCALP" if runway_to_vwap <= (-15.0 * idx_scale) else "BEARISH_IMPULSE"
    elif (mom_5m <= -imp_5m_th or mom_15m <= -mom_15m_th) and below_ema9:
        st_regime = "BEARISH_IMPULSE"
    elif ema_cross == "BEARISH" and below_ema9 and mom_15m <= -grind_15m_th and mom_5m <= -grind_5m_th and (drop_from_day_high >= grind_low_th or drop_30m_high >= swing_th):
        st_regime = "BEARISH_TREND_GRIND"
    else:
        st_regime = "RANGE_CHOP"

    ema9_dist = round(spot - ema9, 2) if (spot > 0 and ema9 is not None) else None
    ema21_dist = round(spot - ema21, 2) if (spot > 0 and ema21 is not None) else None
    dist_from_ema9_atr = round(ema9_dist / max(1.0, float(atr_5m or (15.0 * idx_scale))), 2) if ema9_dist is not None else 0.0

    # 5m Pullback-Curl Trigger & Structural Index Stops (proven across 2024-2026 real NSE data)
    pullback_curl_signal = ""
    suggested_idx_stop_call = None
    suggested_idx_stop_put = None
    atr_f_pb = max(8.0 * idx_scale, float(atr_5m or (18.0 * idx_scale)))
    if len(bars_5m_ohlc) >= 10 and spot > 0 and ema9 is not None and ema21 is not None and vwap > 0:
        prev_5m = bars_5m_ohlc[-2]
        cur_5m = bars_5m_ohlc[-1]
        ref_e9 = float(ema9_prev1 if ema9_prev1 is not None else ema9)
        if (
            spot > vwap + (atr_f_pb * 0.25)
            and ema9 > ema21 + (atr_f_pb * 0.12)
            and ema9_slope_3b > 0
            and spot > ema21
            and float(prev_5m["low"]) <= ref_e9 + (atr_f_pb * 0.35)
            and spot > float(cur_5m["open"])
            and spot > float(prev_5m["high"])
            and (spot - ema9) <= (atr_f_pb * 1.40)
        ):
            pullback_curl_signal = "BULLISH_PULLBACK_CURL"
        elif (
            spot < vwap - (atr_f_pb * 0.25)
            and ema9 < ema21 - (atr_f_pb * 0.12)
            and ema9_slope_3b < 0
            and spot < ema21
            and float(prev_5m["high"]) >= ref_e9 - (atr_f_pb * 0.35)
            and spot < float(cur_5m["open"])
            and spot < float(prev_5m["low"])
            and (ema9 - spot) <= (atr_f_pb * 1.40)
        ):
            pullback_curl_signal = "BEARISH_PULLBACK_CURL"
        raw_call_stop = min(float(prev_5m["low"]), float(cur_5m["low"]), float(ema21)) - (atr_f_pb * 0.25)
        suggested_idx_stop_call = round(max(spot - atr_f_pb * 2.4, min(spot - atr_f_pb * 1.1, raw_call_stop)), 2)
        raw_put_stop = max(float(prev_5m["high"]), float(cur_5m["high"]), float(ema21)) + (atr_f_pb * 0.25)
        suggested_idx_stop_put = round(min(spot + atr_f_pb * 2.4, max(spot + atr_f_pb * 1.1, raw_put_stop)), 2)

    pa_intel = _analyze_5m_price_action(
        bars_5m_ohlc=bars_5m_ohlc,
        today_bars=today_bars,
        today_5m_ohlc=today_5m_ohlc,
        atr_eff=atr_f_pb,
        spot=spot,
        mom_5m=mom_5m,
        consolidation_breakout=consolidation_breakout,
        idx_scale=idx_scale,
    )
    if pa_intel["consolidation_breakout"] and not consolidation_breakout:
        consolidation_breakout = pa_intel["consolidation_breakout"]

    rv_src = today_bars if len(today_bars) >= 7 else valid_bars[-61:]
    rv_15m_pct = compute_realized_volatility_pct(rv_src, window_bars=15)
    rv_60m_pct = compute_realized_volatility_pct(rv_src, window_bars=60)

    return {
        "momentum_5m_pts": mom_5m,
        "momentum_15m_pts": mom_15m,
        "ema9_5m": ema9,
        "ema21_5m": ema21,
        "ema9_dist_pts": ema9_dist,
        "ema21_dist_pts": ema21_dist,
        "ema9_slope_pts": ema9_slope,
        "dist_from_ema9_atr": dist_from_ema9_atr,
        "ema_cross_5m": ema_cross,
        "atr_5m_pts": atr_5m,
        "rsi14_5m": rsi14_5m,
        "rsi_divergence": rsi_divergence,
        "adx14_5m": adx_5m,
        "plus_di_5m": plus_di,
        "minus_di_5m": minus_di,
        "market_structure": market_structure,
        "last_swing_high": last_swing_high,
        "last_swing_low": last_swing_low,
        "orb_high": orb_high,
        "orb_low": orb_low,
        "or_width_pts": or_width_pts,
        "consolidation_breakout": consolidation_breakout,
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
        "day_high_age_mins": day_high_age_mins,
        "day_low": day_low,
        "day_low_age_mins": day_low_age_mins,
        "prev_5m_close": prev_5m_close,
        "drop_from_day_high_pts": drop_from_day_high,
        "bounce_from_day_low_pts": bounce_from_day_low,
        "runway_to_vwap_pts": runway_to_vwap,
        "late_put_chase": late_put_chase,
        "late_call_chase": late_call_chase,
        "short_term_regime": st_regime,
        "pullback_curl_signal": pullback_curl_signal,
        "suggested_idx_stop_call": suggested_idx_stop_call,
        "suggested_idx_stop_put": suggested_idx_stop_put,
        "candle_pattern": pa_intel["candle_pattern"],
        "candle_bias": pa_intel["candle_bias"],
        "momentum_deceleration": pa_intel["momentum_deceleration"],
        "exhaustion_ratio": pa_intel["exhaustion_ratio"],
        "neutral_box_active": pa_intel["neutral_box_active"],
        "neutral_box_high": pa_intel["neutral_box_high"],
        "neutral_box_low": pa_intel["neutral_box_low"],
        "neutral_box_breakout": pa_intel["neutral_box_breakout"],
        "bars_5m_count": len(bars_5m),
        "bars_session_date": latest_bar_day or None,
        "is_prior_session_bars": is_prior_session_bars,
        "rv_15m_pct": rv_15m_pct,
        "rv_60m_pct": rv_60m_pct,
    }


def _bar_anatomy(bar: Dict[str, Any]) -> tuple[float, float, float, float, float, float, float, float]:
    """Returns (open, high, low, close, range, body, upper_wick, lower_wick) for a 5m OHLC candle."""
    o = float(bar.get("open") or 0.0)
    h = float(bar.get("high") or o)
    l = float(bar.get("low") or o)
    c = float(bar.get("close") or o)
    rng = max(0.01, h - l)
    body = abs(c - o)
    uwick = max(0.0, h - max(o, c))
    lwick = max(0.0, min(o, c) - l)
    return o, h, l, c, rng, body, uwick, lwick


def _analyze_5m_price_action(
    bars_5m_ohlc: List[Dict[str, float]],
    today_bars: List[Dict[str, Any]],
    today_5m_ohlc: List[Dict[str, float]],
    atr_eff: float,
    spot: float,
    mom_5m: float,
    consolidation_breakout: str,
    idx_scale: float,
) -> Dict[str, Any]:
    """Detects 5m candlestick reversal patterns, momentum deceleration (exhaustion_ratio), and Neutral Box ranges."""
    candle_pattern = "NONE"
    candle_bias = "NEUTRAL"
    momentum_deceleration = "NONE"
    exhaustion_ratio = 1.0
    neutral_box_active = False
    neutral_box_high = 0.0
    neutral_box_low = 0.0
    neutral_box_breakout = ""
    box_consol_brk = ""

    if len(bars_5m_ohlc) >= 4:
        b3, b2, b1 = bars_5m_ohlc[-3], bars_5m_ohlc[-2], bars_5m_ohlc[-1]
        o3, h3, l3, c3, r3, bd3, _, _ = _bar_anatomy(b3)
        o2, h2, l2, c2, r2, bd2, uw2, lw2 = _bar_anatomy(b2)
        o1, h1, l1, c1, r1, bd1, uw1, lw1 = _bar_anatomy(b1)

        ctx_bars = bars_5m_ohlc[-7:-1] if len(bars_5m_ohlc) >= 7 else bars_5m_ohlc[:-1]
        prior_hi = max(float(b["high"]) for b in ctx_bars)
        prior_lo = min(float(b["low"]) for b in ctx_bars)
        prior_drop = prior_hi - min(l2, l1, c2)
        prior_rise = max(h2, h1, c2) - prior_lo
        min_trend_leg = max(12.0 * idx_scale, atr_eff * 0.65)
        pad = 2.0 * idx_scale

        # Evaluate single-bar pin/doji on current bar (or just-closed b2 while b1 is forming inside b2)
        single_bar = b1
        if r1 < atr_eff * 0.35 and r2 >= atr_eff * 0.40 and (l1 >= l2 - pad or h1 <= h2 + pad):
            single_bar = b2
        os_, hs_, ls_, cs_, rs_, bds_, uws_, lws_ = _bar_anatomy(single_bar)

        if prior_drop >= min_trend_leg:
            if c3 < o3 and bd3 >= 0.40 * r3 and bd2 <= 0.35 * r2 and l2 <= c3 + pad and c1 > o1 and bd1 >= 0.40 * r1 and c1 >= (o3 + c3) * 0.5:
                candle_pattern, candle_bias = "MORNING_STAR", "BULLISH"
            elif c2 < o2 and c1 > o1 and bd1 >= max(3.0 * idx_scale, bd2 * 1.08) and o1 <= c2 + pad and c1 >= o2:
                candle_pattern, candle_bias = "BULLISH_ENGULFING", "BULLISH"
            elif lws_ >= max(4.0 * idx_scale, bds_ * 2.0) and uws_ <= 0.25 * rs_ and rs_ >= atr_eff * 0.35 and cs_ >= ls_ + 0.55 * rs_:
                candle_pattern = "DRAGONFLY_DOJI" if bds_ <= 0.14 * rs_ else "HAMMER"
                candle_bias = "BULLISH"
            elif c2 < o2 and bd2 >= 0.45 * r2 and c1 > o1 and o1 <= l2 + pad and (o2 + c2) * 0.5 <= c1 < o2:
                candle_pattern, candle_bias = "PIERCING_LINE", "BULLISH"
            elif c2 < o2 and c1 > o1 and abs(l2 - l1) <= 2.5 * idx_scale and bd1 >= 0.35 * r1:
                candle_pattern, candle_bias = "TWEEZER_BOTTOM", "BULLISH"
            elif c3 > o3 and c2 > o2 and c1 > o1 and c1 > c2 > c3 and min(bd3 / r3, bd2 / r2, bd1 / r1) >= 0.45:
                candle_pattern, candle_bias = "THREE_WHITE_SOLDIERS", "BULLISH"

        if candle_pattern == "NONE" and prior_rise >= min_trend_leg:
            if c3 > o3 and bd3 >= 0.40 * r3 and bd2 <= 0.35 * r2 and h2 >= c3 - pad and c1 < o1 and bd1 >= 0.40 * r1 and c1 <= (o3 + c3) * 0.5:
                candle_pattern, candle_bias = "EVENING_STAR", "BEARISH"
            elif c2 > o2 and c1 < o1 and bd1 >= max(3.0 * idx_scale, bd2 * 1.08) and o1 >= c2 - pad and c1 <= o2:
                candle_pattern, candle_bias = "BEARISH_ENGULFING", "BEARISH"
            elif uws_ >= max(4.0 * idx_scale, bds_ * 2.0) and lws_ <= 0.25 * rs_ and rs_ >= atr_eff * 0.35 and cs_ <= hs_ - 0.55 * rs_:
                candle_pattern = "GRAVESTONE_DOJI" if bds_ <= 0.14 * rs_ else "SHOOTING_STAR"
                candle_bias = "BEARISH"
            elif c2 > o2 and bd2 >= 0.45 * r2 and c1 < o1 and o1 >= h2 - pad and o2 < c1 <= (o2 + c2) * 0.5:
                candle_pattern, candle_bias = "DARK_CLOUD_COVER", "BEARISH"
            elif c2 > o2 and c1 < o1 and abs(h2 - h1) <= 2.5 * idx_scale and bd1 >= 0.35 * r1:
                candle_pattern, candle_bias = "TWEEZER_TOP", "BEARISH"
            elif c3 < o3 and c2 < o2 and c1 < o1 and c1 < c2 < c3 and min(bd3 / r3, bd2 / r2, bd1 / r1) >= 0.45:
                candle_pattern, candle_bias = "THREE_BLACK_CROWS", "BEARISH"

    if len(bars_5m_ohlc) >= 6:
        early_bars = bars_5m_ohlc[-6:-3]
        late_bars = bars_5m_ohlc[-3:]
        early_imp = max(abs(float(b["close"]) - float(b["open"])) for b in early_bars)
        down_leg = float(early_bars[0]["open"]) - float(late_bars[-1]["close"])
        up_leg = float(late_bars[-1]["close"]) - float(early_bars[0]["open"])
        if down_leg >= atr_eff * 0.8 and early_imp >= atr_eff * 0.55:
            avg_late_bear = sum(max(0.0, float(b["open"]) - float(b["close"])) for b in late_bars) / 3.0
            ratio = round(avg_late_bear / max(1.0, early_imp), 2)
            late_lo = min(float(b["low"]) for b in late_bars)
            prior_lo_win = min(float(b["low"]) for b in bars_5m_ohlc[-5:])
            if ratio <= 0.48 and (late_lo >= prior_lo_win - 3.5 * idx_scale or float(late_bars[-1]["close"]) > float(late_bars[-1]["open"])):
                momentum_deceleration = "BULL_DECEL_BOTTOM"
                exhaustion_ratio = ratio
        elif up_leg >= atr_eff * 0.8 and early_imp >= atr_eff * 0.55:
            avg_late_bull = sum(max(0.0, float(b["close"]) - float(b["open"])) for b in late_bars) / 3.0
            ratio = round(avg_late_bull / max(1.0, early_imp), 2)
            late_hi = max(float(b["high"]) for b in late_bars)
            prior_hi_win = max(float(b["high"]) for b in bars_5m_ohlc[-5:])
            if ratio <= 0.48 and (late_hi <= prior_hi_win + 3.5 * idx_scale or float(late_bars[-1]["close"]) < float(late_bars[-1]["open"])):
                momentum_deceleration = "BEAR_DECEL_TOP"
                exhaustion_ratio = ratio

    if len(today_5m_ohlc) >= 6 and spot > 0:
        box_5m = today_5m_ohlc[-6:-1]
        b5_hi = max(float(b["high"]) for b in box_5m)
        b5_lo = min(float(b["low"]) for b in box_5m)
        b5_w = b5_hi - b5_lo
        box_cap = max(18.0 * idx_scale, atr_eff * 2.2)
        if 0 < b5_w <= box_cap:
            neutral_box_active = True
            neutral_box_high = round(b5_hi, 2)
            neutral_box_low = round(b5_lo, 2)
            if spot > b5_hi + (2.5 * idx_scale) and mom_5m >= (6.0 * idx_scale):
                neutral_box_breakout = "BULL_BREAKOUT"
                box_consol_brk = "BULLISH_CONSOL_BREAKOUT"
            elif spot < b5_lo - (2.5 * idx_scale) and mom_5m <= (-6.0 * idx_scale):
                neutral_box_breakout = "BEAR_BREAKDOWN"
                box_consol_brk = "BEARISH_CONSOL_BREAKOUT"

    if not neutral_box_breakout and consolidation_breakout:
        if consolidation_breakout == "BULLISH_CONSOL_BREAKOUT":
            neutral_box_breakout = "BULL_BREAKOUT"
        elif consolidation_breakout == "BEARISH_CONSOL_BREAKOUT":
            neutral_box_breakout = "BEAR_BREAKDOWN"

    return {
        "candle_pattern": candle_pattern,
        "candle_bias": candle_bias,
        "momentum_deceleration": momentum_deceleration,
        "exhaustion_ratio": exhaustion_ratio,
        "neutral_box_active": neutral_box_active,
        "neutral_box_high": neutral_box_high,
        "neutral_box_low": neutral_box_low,
        "neutral_box_breakout": neutral_box_breakout,
        "consolidation_breakout": box_consol_brk,
    }


def _analyze_option_chain_matrix(
    chain: Dict[str, Any],
    spot: float,
    ce_oi_shift_15m: int,
    pe_oi_shift_15m: int,
) -> Dict[str, Any]:
    """
    FAST Option Chain Matrix: classifies ATM CE/PE quadrant (LB/SB/SC/LU),
    identifies active Call/Put OI walls, flags >=1.8x strike volume surges,
    and detects Put/Call Premium Exhaustion near OI walls.
    """
    out = {
        "call_wall_strike": 0,
        "put_wall_strike": 0,
        "atm_ce_trend": "NEUTRAL",
        "atm_pe_trend": "NEUTRAL",
        "strike_vol_surge_ratio": 1.0,
        "premium_exhaustion_signal": "NONE",
    }
    if not chain or spot <= 0:
        return out

    atm = int(round(spot / 50.0)) * 50

    def _quad(m: Dict[str, Any]) -> str:
        d1m = float(m.get("delta_ltp_1m") or m.get("ltp_change") or 0.0)
        doi = int(m.get("delta_oi") or 0)
        if d1m > 0.05 and doi > 0:
            return "LB"
        if d1m < -0.05 and doi > 0:
            return "SB"
        if d1m > 0.05 and doi < 0:
            return "SC"
        if d1m < -0.05 and doi < 0:
            return "LU"
        return "NEUTRAL"

    atm_ce = chain.get(f"{atm}CE") or {}
    atm_pe = chain.get(f"{atm}PE") or {}
    out["atm_ce_trend"] = _quad(atm_ce)
    out["atm_pe_trend"] = _quad(atm_pe)

    best_ce_oi, best_pe_oi = -1, -1
    all_dvols: List[float] = []
    near_dvols: List[float] = []
    all_vols: List[float] = []
    near_vols: List[float] = []

    for k, v in chain.items():
        if not isinstance(v, dict):
            continue
        digits = "".join(ch for ch in str(k) if ch.isdigit())
        strike = int(digits) if digits else 0
        if strike <= 0:
            continue
        oi = int(v.get("oi") or 0)
        if str(k).endswith("CE") and strike >= atm - 50 and oi > best_ce_oi:
            best_ce_oi = oi
            out["call_wall_strike"] = strike
        elif str(k).endswith("PE") and strike <= atm + 50 and oi > best_pe_oi:
            best_pe_oi = oi
            out["put_wall_strike"] = strike

        dv = abs(float(v.get("delta_volume") or 0.0))
        vol = abs(float(v.get("volume") or 0.0))
        if dv > 0:
            all_dvols.append(dv)
            if abs(strike - atm) <= 100:
                near_dvols.append(dv)
        if vol > 0:
            all_vols.append(vol)
            if abs(strike - atm) <= 100:
                near_vols.append(vol)

    if len(all_dvols) >= 4 and near_dvols:
        sorted_v = sorted(all_dvols)
        med = sorted_v[len(sorted_v) // 2]
        if med > 0:
            out["strike_vol_surge_ratio"] = round(max(near_dvols) / med, 2)
    elif len(all_vols) >= 4 and near_vols:
        sorted_v = sorted(all_vols)
        med = sorted_v[len(sorted_v) // 2]
        if med > 0 and max(near_vols) > med:
            out["strike_vol_surge_ratio"] = round(max(near_vols) / med, 2)

    cw = out["call_wall_strike"]
    pw = out["put_wall_strike"]
    ce_d1m = float(atm_ce.get("delta_ltp_1m") or atm_ce.get("ltp_change") or 0.0)
    pe_d1m = float(atm_pe.get("delta_ltp_1m") or atm_pe.get("ltp_change") or 0.0)
    ce_doi = int(atm_ce.get("delta_oi") or 0)
    pe_doi = int(atm_pe.get("delta_oi") or 0)

    near_put_wall = pw > 0 and -25.0 <= (spot - pw) <= 65.0
    near_call_wall = cw > 0 and -65.0 <= (spot - cw) <= 25.0

    put_premium_fading = (
        out["atm_pe_trend"] in ("LU", "SB")
        or (pe_d1m < -0.5 and pe_doi <= 0)
        or (pe_oi_shift_15m >= 1_200_000 and pe_d1m <= 0.0)
    )
    call_premium_fading = (
        out["atm_ce_trend"] in ("LU", "SB")
        or (ce_d1m < -0.5 and ce_doi <= 0)
        or (ce_oi_shift_15m >= 1_200_000 and ce_d1m <= 0.0)
    )
    if near_put_wall and put_premium_fading and (out["atm_ce_trend"] in ("SC", "LB") or ce_d1m > 0.3):
        out["premium_exhaustion_signal"] = "PUT_EXHAUSTION_BOTTOM"
    elif near_call_wall and call_premium_fading and (out["atm_pe_trend"] in ("SC", "LB") or pe_d1m > 0.3):
        out["premium_exhaustion_signal"] = "CALL_EXHAUSTION_TOP"

    return out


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
    gex_ratio_raw = opt.get("NIFTY_GEX_RATIO")
    zero_gamma_strike = float(opt.get("NIFTY_ZERO_GAMMA") or 0.0)
    max_pain = float(opt.get("NIFTY_MAXPAIN") or 0.0)
    dte_nifty = exp_ctx.get("dte_nifty")
    chain = (opt.get("chain") or {}).get("NIFTY") or {}

    if gex_ratio_raw is not None and float(opt.get("NIFTY_TOTAL_ABS_GEX") or 0.0) > 0:
        gex_ratio = float(gex_ratio_raw)
        if gex_ratio >= 0.18 and gex >= 25e9:
            gamma_regime = "LONG_GAMMA_PIN"
        elif gex_ratio <= -0.18 and gex <= -25e9:
            gamma_regime = "SHORT_GAMMA_ACCELERATOR"
        else:
            gamma_regime = "NEUTRAL_GAMMA"
    elif gex >= 25e9:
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

    # ATM Straddle, IV Skew, Expected Move Envelope & ATM±3 Core ΔOI Skew
    atm_strike = int(round(spot / 50.0)) * 50 if spot > 0 else 0
    atm_straddle = 0.0
    implied_move = 0.0
    ce_iv_atm = 0.0
    pe_iv_atm = 0.0
    iv_skew_pct = 0.0
    ce_doi_core = 0
    pe_doi_core = 0
    if spot > 0 and chain:
        atm = atm_strike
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

    atm_iv_pct = (
        round((ce_iv_atm + pe_iv_atm) * 0.5, 2)
        if (ce_iv_atm > 0 and pe_iv_atm > 0)
        else (ce_iv_atm or pe_iv_atm)
    )
    rv_15m_pct = st.get("rv_15m_pct")
    rv_60m_pct = st.get("rv_60m_pct")
    ref_rv_pct = float(rv_60m_pct if rv_60m_pct is not None else (rv_15m_pct or 0.0))
    iv_to_rv_ratio = round(atm_iv_pct / max(1.0, ref_rv_pct), 2) if (atm_iv_pct > 0 and ref_rv_pct > 1.0) else None
    delta_iv_5m_val = opt.get("NIFTY_DELTA_IV_5M")
    mom15_vol = float(st.get("momentum_15m_pts") or 0.0)
    adx_vol = float(st.get("adx14_5m") or 25.0)
    if rv_15m_pct is not None and float(rv_15m_pct) >= 22.0 and abs(mom15_vol) < 12.0 and adx_vol < 17.5:
        vol_regime = "HIGH_VAR_WHIPSAW_DRAG"
    elif iv_to_rv_ratio is not None:
        if iv_to_rv_ratio >= 1.30 and delta_iv_5m_val is not None and float(delta_iv_5m_val) <= -1.0:
            vol_regime = "OVERPRICED_IV_CRUSH"
        elif iv_to_rv_ratio <= 0.95:
            vol_regime = "UNDERPRICED_CONVEXITY"
        elif iv_to_rv_ratio >= 1.25:
            vol_regime = "ELEVATED_IV_PREMIUM"
        else:
            vol_regime = "FAIR_VOLATILITY"
    else:
        vol_regime = "UNAVAILABLE"

    call_gamma_wall = float(opt.get("NIFTY_CALL_GAMMA_WALL") or 0.0)
    put_gamma_wall = float(opt.get("NIFTY_PUT_GAMMA_WALL") or 0.0)
    zero_gamma_side = (
        ("ABOVE_ZERO_GAMMA" if spot > zero_gamma_strike else ("BELOW_ZERO_GAMMA" if spot < zero_gamma_strike else "AT_ZERO_GAMMA"))
        if (spot > 0 and zero_gamma_strike > 0)
        else "UNAVAILABLE"
    )
    session_anchor = float(nifty.get("open") or 0.0) or float(nifty.get("prev_close") or 0.0) or float(nifty.get("spot_eq_vwap") or 0.0)
    session_upper = round(session_anchor + implied_move, 1) if (session_anchor > 0 and implied_move > 0) else 0.0
    session_lower = round(session_anchor - implied_move, 1) if (session_anchor > 0 and implied_move > 0) else 0.0
    if spot > 0 and session_upper > 0 and spot >= (session_upper - 12.0):
        envelope_position = "AT_EXPECTED_UPPER"
    elif spot > 0 and session_lower > 0 and spot <= (session_lower + 12.0):
        envelope_position = "AT_EXPECTED_LOWER"
    elif session_upper > 0 and session_lower > 0:
        envelope_position = "INSIDE_ENVELOPE"
    else:
        envelope_position = "UNAVAILABLE"

    ce_oi_shift_15m = int(opt.get("NIFTY_CE_OI_SHIFT_15M") or 0)
    pe_oi_shift_15m = int(opt.get("NIFTY_PE_OI_SHIFT_15M") or 0)
    ce_oi_shift_5m = int(opt.get("NIFTY_CE_OI_SHIFT_5M") or 0)
    pe_oi_shift_5m = int(opt.get("NIFTY_PE_OI_SHIFT_5M") or 0)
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

    # Prioritize LIVE 15m strike-matched OI shifts over stale full-day cumulative OI changes
    # (prevents massive 29:1 fresh Call writing like +9.44M CE vs +0.33M PE from being mislabeled STRADDLE_WRITING_PIN!)
    live_15m_active = abs(ce_oi_shift_15m) >= 500_000 or abs(pe_oi_shift_15m) >= 500_000
    if (ce_doi_core < -150_000 and pe_doi_core > 0) or (
        ce_oi_shift_15m <= -1_000_000 and pe_oi_shift_15m >= -250_000 and ce_oi_shift_15m < pe_oi_shift_15m
    ):
        oi_flow_bias = "CALL_SHORT_COVERING"
    elif (pe_doi_core < -150_000 and ce_doi_core > 0) or (
        pe_oi_shift_15m <= -1_000_000 and ce_oi_shift_15m >= -250_000 and pe_oi_shift_15m < ce_oi_shift_15m
    ):
        oi_flow_bias = "PUT_UNWINDING_CAPITULATION"
    elif live_15m_active and ce_oi_shift_15m >= 1_200_000 and ce_oi_shift_15m >= max(pe_oi_shift_15m * 1.75, pe_oi_shift_15m + 1_000_000):
        oi_flow_bias = "CALL_WRITING_CAP"
    elif live_15m_active and pe_oi_shift_15m >= 1_200_000 and pe_oi_shift_15m >= max(ce_oi_shift_15m * 1.75, ce_oi_shift_15m + 1_000_000):
        oi_flow_bias = "PUT_WRITING_FLOOR"
    elif live_15m_active and ce_oi_shift_15m >= 750_000 and pe_oi_shift_15m >= 750_000:
        oi_flow_bias = "STRADDLE_WRITING_PIN"
    elif ce_doi_core > 200_000 and ce_doi_core >= max(pe_doi_core * 1.45, pe_doi_core + 200_000) and not ce_unwinding_15m:
        oi_flow_bias = "CALL_WRITING_CAP"
    elif pe_doi_core > 200_000 and pe_doi_core >= max(ce_doi_core * 1.45, ce_doi_core + 200_000) and not pe_unwinding_15m:
        oi_flow_bias = "PUT_WRITING_FLOOR"
    elif not live_15m_active and ce_doi_core > 250_000 and pe_doi_core > 250_000:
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

    # Weighted heavyweight return vs raw simple average + Smart-Money Inter-Market Divergence (NIFTY vs BANKNIFTY)
    bn_st = bank.get("short_term") or {}
    bn_spot = float(bank.get("ltp") or 0.0)
    smt_divergence = "NONE"
    if spot > 0 and bn_spot > 0 and st and bn_st:
        n_drop_pct = (drop_day_hi / spot) * 100.0
        n_bnc_pct = (bounce_day_lo / spot) * 100.0
        bn_drop_hi = float(bn_st.get("drop_from_day_high_pts") or 0.0)
        bn_bnc_lo = float(bn_st.get("bounce_from_day_low_pts") or 0.0)
        bn_drop_pct = (bn_drop_hi / bn_spot) * 100.0
        bn_bnc_pct = (bn_bnc_lo / bn_spot) * 100.0
        bn_dist_vwap = float(bank.get("dist_to_vwap") or 0.0)
        bn_e9d = float(bn_st.get("ema9_dist_pts") or 0.0)
        # Bearish SMT: Nifty making/near day high while BankNifty failed significantly below its high & weak vs VWAP/EMA9
        if n_drop_pct <= 0.25 and (bn_drop_pct - n_drop_pct) >= 0.22 and bn_drop_pct >= 0.30 and (bn_dist_vwap <= 10.0 or bn_e9d <= -10.0):
            smt_divergence = "BEARISH_SMT_DIVERGENCE"
        # Bullish SMT: Nifty making/near day low while BankNifty held well above its low & strong vs VWAP/EMA9
        elif n_bnc_pct <= 0.25 and (bn_bnc_pct - n_bnc_pct) >= 0.22 and bn_bnc_pct >= 0.30 and (bn_dist_vwap >= -10.0 or bn_e9d >= 10.0):
            smt_divergence = "BULLISH_SMT_DIVERGENCE"

    hw_mom_5m = float((state_dict.get("heavyweights_meta") or {}).get("hw_momentum_5m_pct") or 0.0)
    hw_mom_15m = float((state_dict.get("heavyweights_meta") or {}).get("hw_momentum_15m_pct") or 0.0)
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

    # Mirror RiskManager's v_rev / orb_trend_breakout post-compression ORB breakout exceptions
    ema_c_brk = str(st.get("ema_cross_5m") or "").upper()
    mkt_st_brk = str(st.get("market_structure") or "").upper()
    mom5_brk = float(st.get("momentum_5m_pts") or 0.0)
    mom15_brk = float(st.get("momentum_15m_pts") or 0.0)
    rsi_brk = float(st.get("rsi14_5m") or 50.0)
    adx_brk = float(st.get("adx14_5m") or 0.0)
    runway_brk = float(st.get("runway_to_vwap_pts") or 0.0)
    if (
        orb_state == "ABOVE_ORB_HIGH"
        and ema_c_brk == "BULLISH"
        and mkt_st_brk in ("HH_HL_UPTREND", "BULLISH_CHOCH")
        and rsi_brk < 76.0
        and dcvd >= 2000
        and seller_trap_risk == "LOW"
        and (
            (mom15_brk >= 40.0 and 10.0 <= mom5_brk < 55.0)
            or (adx_brk >= 15.0 and mom15_brk >= 20.0 and 12.0 <= mom5_brk < 55.0 and runway_brk <= -20.0)
        )
    ):
        breakout_override = "CALL_BREAKOUT_ADX_WAIVED"
    elif (
        orb_state == "BELOW_ORB_LOW"
        and ema_c_brk == "BEARISH"
        and mkt_st_brk in ("LH_LL_DOWNTREND", "BEARISH_CHOCH")
        and rsi_brk > 24.0
        and dcvd <= -2000
        and seller_trap_risk == "LOW"
        and (
            (mom15_brk <= -40.0 and -55.0 < mom5_brk <= -10.0)
            or (adx_brk >= 15.0 and mom15_brk <= -20.0 and -55.0 < mom5_brk <= -12.0 and runway_brk >= 20.0)
        )
    ):
        breakout_override = "PUT_BREAKOUT_ADX_WAIVED"
    else:
        breakout_override = "NONE"

    oc_matrix = _analyze_option_chain_matrix(chain, spot, ce_oi_shift_15m, pe_oi_shift_15m)
    eff_call_gamma_wall = call_gamma_wall if call_gamma_wall > 0 else float(oc_matrix.get("call_wall_strike") or 0.0)
    eff_put_gamma_wall = put_gamma_wall if put_gamma_wall > 0 else float(oc_matrix.get("put_wall_strike") or 0.0)

    return {
        "gamma_regime": gamma_regime,
        "max_pain_dist_pts": mp_dist,
        "pin_risk": pin_risk,
        "atm_strike": atm_strike,
        "atm_straddle_px": atm_straddle,
        "implied_move_pts": implied_move,
        "ce_iv_atm": ce_iv_atm,
        "pe_iv_atm": pe_iv_atm,
        "atm_iv_pct": atm_iv_pct,
        "rv_15m_pct": rv_15m_pct,
        "rv_60m_pct": rv_60m_pct,
        "iv_to_rv_ratio": iv_to_rv_ratio,
        "vol_regime": vol_regime,
        "iv_skew_pct": iv_skew_pct,
        "expected_upper": round(spot + implied_move, 1) if (spot > 0 and implied_move > 0) else 0.0,
        "expected_lower": round(spot - implied_move, 1) if (spot > 0 and implied_move > 0) else 0.0,
        "session_upper": session_upper,
        "session_lower": session_lower,
        "envelope_position": envelope_position,
        "call_gamma_wall": eff_call_gamma_wall,
        "put_gamma_wall": eff_put_gamma_wall,
        "zero_gamma_side": zero_gamma_side,
        "delta_ce_iv_5m": opt.get("NIFTY_DELTA_CE_IV_5M"),
        "delta_pe_iv_5m": opt.get("NIFTY_DELTA_PE_IV_5M"),
        "delta_iv_skew_5m": opt.get("NIFTY_DELTA_IV_SKEW_5M"),
        "synthetic_basis_pts": opt.get("NIFTY_SYNTHETIC_BASIS_PTS"),
        "synthetic_basis_5m": opt.get("NIFTY_SYNTHETIC_BASIS_5M"),
        "ce_oi_delta_core": ce_doi_core,
        "pe_oi_delta_core": pe_doi_core,
        "ce_oi_shift_5m": ce_oi_shift_5m,
        "pe_oi_shift_5m": pe_oi_shift_5m,
        "ce_oi_shift_15m": ce_oi_shift_15m,
        "pe_oi_shift_15m": pe_oi_shift_15m,
        "oi_unwind_signal": oi_unwind_signal,
        "oi_flow_bias": oi_flow_bias,
        "call_wall_strike": oc_matrix["call_wall_strike"],
        "put_wall_strike": oc_matrix["put_wall_strike"],
        "atm_ce_trend": oc_matrix["atm_ce_trend"],
        "atm_pe_trend": oc_matrix["atm_pe_trend"],
        "strike_vol_surge_ratio": oc_matrix["strike_vol_surge_ratio"],
        "premium_exhaustion_signal": oc_matrix["premium_exhaustion_signal"],
        "seller_trap_risk": seller_trap_risk,
        "zero_gamma_strike": zero_gamma_strike,
        "smt_divergence": smt_divergence,
        "hw_momentum_5m_pct": hw_mom_5m,
        "hw_momentum_15m_pct": hw_mom_15m,
        "l2_absorption": (of.get("NIFTY_ABSORPTION") or {}).get("signal", "NONE"),
        "l2_absorption_strength": int((of.get("NIFTY_ABSORPTION") or {}).get("strength") or 0),
        "delta_iv_5m": opt.get("NIFTY_DELTA_IV_5M"),
        "va_state": (nifty.get("volume_profile") or {}).get("va_state", "UNAVAILABLE"),
        "poc": (nifty.get("volume_profile") or {}).get("dev_poc", 0.0),
        "vah": (nifty.get("volume_profile") or {}).get("dev_vah", 0.0),
        "val": (nifty.get("volume_profile") or {}).get("dev_val", 0.0),
        "macro_embargo_active": bool((state_dict.get("macro_embargo") or {}).get("embargo_active", False)),
        "macro_embargo_reason": (state_dict.get("macro_embargo") or {}).get("reason"),
        "breakout_momentum_override": breakout_override,
        "hw_weighted_chg_pct": hw_weighted_chg,
        "banknifty_rel_strength_pct": bn_rel_strength,
        "orb_state": orb_state,
        "gap_type": gap_type,
        "atr_5m_pts": st.get("atr_5m_pts"),
        "adx_5m": st.get("adx14_5m"),
        "rsi_5m": st.get("rsi14_5m"),
        "rsi_divergence": st.get("rsi_divergence", "NONE"),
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

    st_ref = nifty.get("short_term") or {}
    d_price = float(nifty.get("delta_price_1m") or 0.0)
    mom5_v = float(st_ref.get("momentum_5m_pts") or 0.0)
    mom15_v = float(st_ref.get("momentum_15m_pts") or 0.0)
    dcvd = int(of.get("delta_nifty_cvd_1m") or 0)
    nifty_ema9 = st_ref.get("ema9_5m")
    ema9_dist_v = st_ref.get("ema9_dist_pts")
    if ema9_dist_v is None and nifty_ema9 is not None and nifty_spot > 0:
        ema9_dist_v = nifty_spot - float(nifty_ema9)
    below_ema9_now = ema9_dist_v is not None and float(ema9_dist_v) <= -3.0
    above_ema9_now = ema9_dist_v is not None and float(ema9_dist_v) >= 3.0
    st_reg_u = str(st_ref.get("short_term_regime") or "").upper()
    ema_cross_u = str(st_ref.get("ema_cross_5m") or "").upper()
    intraday_bear_flip = mom5_v <= -12.0 and mom15_v <= -25.0 and (below_ema9_now or ema_cross_u == "BEARISH" or "BEARISH" in st_reg_u)
    intraday_bull_flip = mom5_v >= 12.0 and mom15_v >= 25.0 and (above_ema9_now or ema_cross_u == "BULLISH" or "BULLISH" in st_reg_u)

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
        e9d = idx_st.get("ema9_dist_pts")
        m15 = float(idx_st.get("momentum_15m_pts") or 0.0)
        m5 = float(idx_st.get("momentum_5m_pts") or 0.0)
        # Neutralize stale morning % change when 15m and 5m flow + EMA9/EMA21 confirm an active reversal
        if raw == "BULLISH" and (cross == "BEARISH" or (e9d is not None and float(e9d) <= -3.0)) and m15 <= -m15_thr and m5 <= -m5_thr:
            return "NEUTRAL"
        if raw == "BEARISH" and (cross == "BULLISH" or (e9d is not None and float(e9d) >= 3.0)) and m15 >= m15_thr and m5 >= m5_thr:
            return "NEUTRAL"
        return raw

    ev_spot = _day_dir_with_intraday_check(nifty_chg_pct, nifty, 0.25, 25.0, 12.0)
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
    if (ev_vwap == "BULLISH" and intraday_bear_flip) or (ev_vwap == "BEARISH" and intraday_bull_flip):
        ev_vwap = "NEUTRAL"
    vwap_lbl = f"SpotEq {vwap_ref:.1f} ({dist_vwap:+.1f} pts | Fut {vwap:.1f})" if (spot_eq_vwap > 0 and abs(vwap - vwap_ref) > 1.0) else f"VWAP {vwap_ref:.1f} ({dist_vwap:+.1f} pts)"
    factors.append(_f(4, "VWAP Trend & Distance", "Spot & Futures", vwap_ref > 0 and nifty_spot > 0, vwap_lbl, ev_vwap, True))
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
    ce_shift_15m = int(opt.get("NIFTY_CE_OI_SHIFT_15M") or 0)
    pe_shift_15m = int(opt.get("NIFTY_PE_OI_SHIFT_15M") or 0)
    ce_dom_writing = ce_shift_15m >= 1_500_000 and ce_shift_15m >= max(pe_shift_15m * 1.75, pe_shift_15m + 1_000_000)
    pe_dom_writing = pe_shift_15m >= 1_500_000 and pe_shift_15m >= max(ce_shift_15m * 1.75, ce_shift_15m + 1_000_000)
    if ce_shift_15m <= -500_000:
        ev_cw = "BULLISH"
    elif ce_dom_writing or (ce_shift_15m >= 1_000_000 and mom5_v <= -8.0):
        ev_cw = "BEARISH"
    factors.append(_f(8, "Overhead Call OI Wall", "Options & Greeks", bool(top_ce_key), f"{top_ce_key or 'N/A'} OI {top_ce_oi/1e6:.2f}M", ev_cw, False))
    pe_doi = int(atm_pe.get("delta_oi") or 0)
    pe_unwind_thresh = -325_000 if max(top_ce_oi, top_pe_oi) > 500_000 else -50_000
    if pe_doi < pe_unwind_thresh or pe_shift_15m <= -500_000:
        ev_pw_flow = "BEARISH"
    elif pe_dom_writing and mom5_v >= 6.0 and not intraday_bear_flip:
        ev_pw_flow = "BULLISH"
    elif ce_dom_writing and mom5_v <= 0.0:
        ev_pw_flow = "NEUTRAL"
    else:
        ev_pw_flow = "NEUTRAL" if (ev_pw == "BULLISH" and intraday_bear_flip) else ev_pw
    factors.append(_f(9, "Put Wall & ATM ΔOI Flow", "Options & Greeks", bool(top_pe_key), f"{top_pe_key or 'N/A'} OI {top_pe_oi/1e6:.2f}M (ATM dOI {pe_doi:+,})", ev_pw_flow, False))

    sample_opt = atm_pe if (ev_spot == "BEARISH" or intraday_bear_flip) else (atm_ce or atm_pe)
    sample_opt_key = atm_pe_key if sample_opt is atm_pe else (atm_ce_key or atm_pe_key)
    delta_v = float(sample_opt.get("delta") or 0.0)
    ev_delta = ("BULLISH" if (sample_opt is atm_ce and delta_v >= 0.58) else ("BEARISH" if (sample_opt is atm_pe and abs(delta_v) >= 0.58) else "NEUTRAL")) if delta_v != 0 else "NEUTRAL"
    factors.append(_f(10, "ATM Option Delta", "Options & Greeks", delta_v != 0.0, f"{sample_opt_key or 'ATM'} Δ {delta_v:+.3f}", ev_delta, False))

    gex_val = float(opt.get("NIFTY_GEX") or 0.0)
    if gex_val < -25e9:
        if (dist_vwap > 20.0 and mom5_v > 5.0 and not intraday_bear_flip) or (intraday_bull_flip and dcvd >= 2000):
            ev_gex = "BULLISH"
        elif (dist_vwap < -20.0 and mom5_v < -5.0 and not intraday_bull_flip) or (intraday_bear_flip and dcvd <= -2000):
            ev_gex = "BEARISH"
        else:
            ev_gex = "NEUTRAL"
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
    dcvd_3m = of.get("delta_nifty_cvd_3m")
    eff_dcvd = int(round(0.55 * dcvd + 0.45 * (float(dcvd_3m) / 3.0))) if dcvd_3m is not None else dcvd
    if cvd > 1000:
        ev_cvd = "BEARISH" if eff_dcvd <= -3000 else ("NEUTRAL" if eff_dcvd <= -1200 else "BULLISH")
    elif cvd < -1000:
        ev_cvd = "BULLISH" if eff_dcvd >= 3000 else ("NEUTRAL" if eff_dcvd >= 1200 else "BEARISH")
    else:
        ev_cvd = "BULLISH" if eff_dcvd > 500 else ("BEARISH" if eff_dcvd < -500 else "NEUTRAL")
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
    if (ev_hw == "BULLISH" and intraday_bear_flip and dcvd <= -1500) or (ev_hw == "BEARISH" and intraday_bull_flip and dcvd >= 1500):
        ev_hw = "NEUTRAL"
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
    if (ev_ad == "BULLISH" and intraday_bear_flip and dcvd <= -1500) or (ev_ad == "BEARISH" and intraday_bull_flip and dcvd >= 1500):
        ev_ad = "NEUTRAL"
    factors.append(_f(23, "Nifty 50 A/D Ratio", "Breadth", ad_ratio > 0.0, f"A/D {ad_ratio:.2f} ({ad_adv}/{ad_dec})", ev_ad, True))

    bn_sec_dir = _day_dir_with_intraday_check(bank_chg_pct, bank, 0.2001, 50.0, 25.0)
    it_sec_dir = _day_dir_with_intraday_check(it_chg_pct, it_idx, 0.2001, 25.0, 15.0)
    ev_sec = bn_sec_dir if (bn_sec_dir != "NEUTRAL" and bn_sec_dir == it_sec_dir) else "NEUTRAL"
    factors.append(_f(24, "Sectoral Synergy (Bank vs IT)", "Breadth", float(it_idx.get("ltp") or 0) > 0, f"Bank {bank_chg_pct:+.2f}% | IT {it_chg_pct:+.2f}%", ev_sec, True))
    ev_vix = "BEARISH" if (vix_ltp > 18 and vix_chg > 4) else ("BULLISH" if (vix_chg < -4 and nifty_chg_pct > 0.3 and not intraday_bear_flip) else "NEUTRAL")
    factors.append(_f(25, "India VIX Volatility", "Breadth", vix_ltp > 0, f"VIX {vix_ltp:.2f} ({vix_chg:+.2f}%)", ev_vix, False))

    pdh = float(prev_ohlc.get("pdh") or prev_ohlc.get("high") or 0.0)
    pdl = float(prev_ohlc.get("pdl") or prev_ohlc.get("low") or 0.0)
    ev_pd = "BULLISH" if (pdh > 0 and nifty_spot > pdh and not intraday_bear_flip) else ("BEARISH" if (pdl > 0 and nifty_spot < pdl and not intraday_bull_flip) else "NEUTRAL")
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
    qi_ref = state_dict.get("quant_intel") or {}
    qsig_ref = state_dict.get("quant_signal") or {}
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
            "micro_bias": qsig_ref.get("micro_bias", dominant_bias),
            "micro_score": qsig_ref.get("micro_score", 0.0),
            "micro_alignment_pct": qsig_ref.get("micro_alignment_pct", net_alignment_pct),
            "reversal_detected": qsig_ref.get("reversal_detected", "NONE"),
            "reversal_score": qsig_ref.get("reversal_score", 0),
            "active_playbook": qsig_ref.get("playbook", qi_ref.get("quant_playbook", "NO_EDGE_WAIT")),
            "recommended_action": qsig_ref.get("recommended_action", "OBSERVE"),
            "smt_divergence": qi_ref.get("smt_divergence", "NONE"),
            "rsi_divergence": st_nifty.get("rsi_divergence", "NONE"),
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


def build_ai_trading_policy(mode: str) -> Dict[str, Any]:
    return {
        "mode": str(mode or "PAPER").upper(),
        "enabled": bool(getattr(settings, "AI_TRADING_ENABLED", True)),
        "min_entry_confidence": max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90)),
        "max_lots": int(getattr(settings, "AI_MAX_LOTS", 1) or 1),
        "orb_auto_execute": bool(getattr(settings, "ORB_AUTO_EXECUTE", False)),
        "factor_veto": bool(getattr(settings, "AI_FACTOR_VETO", False)),
        "hold_min_confidence": int(getattr(settings, "AI_HOLD_MIN_CONFIDENCE", 55) or 0),
        "ai_exit_enabled": bool(getattr(settings, "AI_EXIT_ENABLED", False)),
        "quant_fasttrack_enabled": bool(getattr(settings, "QUANT_FASTTRACK_ENABLED", True)),
        "min_pretrade_rr": round(float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4), 2),
        "max_trade_risk_pct": round(float(getattr(settings, "MAX_TRADE_RISK_PCT", 0.025) or 0.025), 4),
        "option_selling_enabled": bool(getattr(settings, "OPTION_SELLING_ENABLED", False)),
    }


def ai_entry_policy_text(mode: str) -> str:
    policy = build_ai_trading_policy(mode)
    scope = "for other setups " if policy["orb_auto_execute"] else ""
    if policy["enabled"]:
        money = "real money" if policy["mode"] == "LIVE" else "paper money"
        return (
            f"Your ENTER_* calls {scope}EXECUTE in {policy['mode']} ({money}) when `entry_confidence >= {policy['min_entry_confidence']}` and every risk gate passes "
            f"(max {policy['max_lots']} lot, hard stop, breakeven lock, trailing stop), so give {policy['min_entry_confidence']}+ only when the data truly agrees."
        )
    return f"Your ENTER_* calls {scope}are recorded as advisory and are NOT executed in {policy['mode']}, so keep confidence honest."


def execution_policy_text(mode: str) -> str:
    hold_floor = int(getattr(settings, "AI_HOLD_MIN_CONFIDENCE", 55) or 0)
    min_hold_s = int(getattr(settings, "MIN_HOLD_SECONDS", 180) or 180)
    ai_exit_on = bool(getattr(settings, "AI_EXIT_ENABLED", False))
    sell_note = (
        "Defined-risk spreads enabled."
        if bool(getattr(settings, "OPTION_SELLING_ENABLED", False))
        else "OPTION_SELLING_ENABLED=false: Long Deep ITM BUY CALL/PUT ONLY (never propose short/sell entries)."
    )
    if bool(getattr(settings, "ORB_AUTO_EXECUTE", False)):
        orb = (
            "The server executes the validated NARROW_ORB_TREND_DAY playbook itself (1 lot, index stop at the far side of the opening range, "
            "15:10 time exit) and ignores EXIT/REDUCE or SL/TP edits for that position."
        )
        exits = (
            "Never output EXIT for an open NARROW_ORB_TREND_DAY position."
            if ai_exit_on
            else "All exits, +1.1R breakeven lock, trailing SL/TP and Chandelier protection are managed automatically by the server 1s risk engine; output HOLD (not EXIT) while open."
        )
        held = "any other open trade"
    else:
        orb = (
            "The NARROW_ORB_TREND_DAY breakout (`quant_signal.validated_playbook == true`) is a signal only: the server never trades it by itself, "
            "so enter it only when the live option chain, OI shifts, volume and CVD confirm it."
        )
        exits = (
            "Output EXIT for any open position as soon as its scenario weakens; the exit executes at once."
            if ai_exit_on
            else "All exits, +1.1R breakeven lock, trailing SL/TP and Chandelier protection are managed automatically by the server 1s risk engine; output HOLD (never EXIT) while open."
        )
        held = "an open trade"
    hold = (
        f" While holding {held}, set `confidence` to how sure you are it still works; below {hold_floor}% the server closes it at once (after MIN_HOLD_SECONDS={min_hold_s}s). {sell_note}"
        if (ai_exit_on and hold_floor > 0)
        else f" While holding {held}, keep outputting HOLD and let the server SL/BE/Trailing SL engine manage the exit. {sell_note}"
    )
    return f"{orb} {ai_entry_policy_text(mode)} {exits}{hold}"


class StateBuilder:
    """
    Aggregates real-time Redis / In-Memory market metrics across all 32 dimensions,
    pre-computes deterministic numeric deltas, and attaches Multi-Day Memory & Quant RAG precedents.
    Zero fake placeholder prices are injected anywhere.
    """

    def __init__(self):
        self.prev_state: Optional[Dict[str, Any]] = None
        self._history_snapshots: deque = deque(maxlen=240)
        self._last_hist_append_ts: float = 0.0
        self._oi_history_snapshots: deque = deque(maxlen=240)
        self._bn_oi_history_snapshots: deque = deque(maxlen=240)
        self._ema_basis: Dict[str, float] = {}
        self._last_fut_ts: Dict[str, float] = {}
        self.memory_engine = MultiDayMemoryEngine()
        self.rag_engine = QuantEpisodicMemoryRAG()

    def _compute_oi_shift_window(
        self,
        chain: Dict[str, Any],
        spot: float,
        now_ts: float,
        history_buf: deque,
        step: int = 50,
        target_sec: float = 900.0,
        min_age: float = 300.0,
        max_age: float = 1200.0,
        record_snapshot: bool = True,
    ) -> tuple[int, int]:
        """Computes rolling strike-matched CE/PE OI shift across ATM±3 strikes (prefers actual OI, else delta_oi)."""
        if spot <= 0 or not isinstance(chain, dict) or not chain:
            return 0, 0

        current_map: Dict[str, int] = {}
        for contract, metrics in chain.items():
            if isinstance(metrics, dict):
                oi_v = int(metrics.get("oi") or 0)
                doi_v = int(metrics.get("delta_oi") or 0)
                current_map[str(contract)] = oi_v if oi_v > 0 else doi_v
        if not current_map:
            return 0, 0

        baseline_map: Optional[Dict[str, int]] = None
        best_diff = float("inf")
        for snap_ts, snap_vals in history_buf:
            age = now_ts - snap_ts
            if min_age <= age <= max_age:
                diff = abs(age - target_sec)
                if diff < best_diff:
                    best_diff = diff
                    baseline_map = snap_vals

        if baseline_map is None:
            max_warmup_age = 0.0
            for snap_ts, snap_vals in history_buf:
                age = now_ts - snap_ts
                if 45.0 <= age < min_age and age > max_warmup_age:
                    max_warmup_age = age
                    baseline_map = snap_vals

        ce_shift = 0
        pe_shift = 0
        if baseline_map:
            atm = int(round(spot / float(step))) * step
            core_set = {atm + (i * step) for i in range(-3, 4)}
            for contract, cur_v in current_map.items():
                if contract not in baseline_map:
                    continue
                digits = "".join(ch for ch in contract if ch.isdigit())
                strike = int(digits) if digits else 0
                if strike not in core_set:
                    continue
                shift = cur_v - int(baseline_map[contract] or 0)
                if contract.endswith("CE"):
                    ce_shift += shift
                elif contract.endswith("PE"):
                    pe_shift += shift

        if record_snapshot and (not history_buf or abs(now_ts - history_buf[-1][0]) >= 15.0):
            history_buf.append((now_ts, current_map))

        return ce_shift, pe_shift

    def _compute_15m_oi_unwind(
        self,
        nifty_chain: Dict[str, Any],
        nifty_spot: float,
        now_ts: float,
    ) -> tuple[int, int]:
        """Computes rolling ~15m strike-matched CE/PE OI shift across ATM±3 Nifty strikes."""
        return self._compute_oi_shift_window(
            nifty_chain,
            nifty_spot,
            now_ts,
            self._oi_history_snapshots,
            step=50,
            target_sec=900.0,
            min_age=300.0,
            max_age=1200.0,
            record_snapshot=True,
        )

    def _get_baseline_snapshot(
        self,
        now_ts: float,
        target_age_sec: float = 60.0,
        min_age_sec: float = 10.0,
        max_age_sec: float = 180.0,
        allow_oldest_fallback: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """Finds a baseline state near `target_age_sec` old for rolling 1m/3m/5m/15m delta math."""
        if not self._history_snapshots:
            return self.prev_state if allow_oldest_fallback else None

        best_snap = None
        best_diff = float("inf")
        for snap_ts, snap_state in self._history_snapshots:
            age = now_ts - snap_ts
            if min_age_sec <= age <= max_age_sec:
                diff = abs(age - target_age_sec)
                if diff < best_diff:
                    best_diff = diff
                    best_snap = snap_state

        if best_snap is not None:
            return best_snap
        if not allow_oldest_fallback:
            return None
        return self._history_snapshots[0][1] if self._history_snapshots else self.prev_state

    def _update_smoothed_basis(self, idx_key: str, raw_basis: float, fut_ts: float) -> float:
        """
        Maintains an EWMA-smoothed futures basis that ONLY updates when the futures tick
        actually refreshes, preventing spot_eq_vwap from shifting 1-for-1 with spot and
        freezing dist_to_vwap whenever REST futures polls lag spot.
        """
        if abs(raw_basis) <= 1e-6:
            return 0.0
        prev_b = self._ema_basis.get(idx_key)
        prev_ts = self._last_fut_ts.get(idx_key, 0.0)
        if prev_b is None:
            self._ema_basis[idx_key] = raw_basis
            self._last_fut_ts[idx_key] = fut_ts
            return raw_basis
        if fut_ts > prev_ts or fut_ts <= 0.0:
            # Cap single-update basis jump to avoid stale-lag spikes while tracking real carry shifts
            delta_b = max(-18.0, min(18.0, raw_basis - prev_b))
            smoothed = round(prev_b + (0.25 * delta_b), 2)
            self._ema_basis[idx_key] = smoothed
            self._last_fut_ts[idx_key] = fut_ts
            return smoothed
        return prev_b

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
            nifty_cvd_doc = json.loads(nifty_cvd_raw) if nifty_cvd_raw else {}
            bank_cvd_doc = json.loads(bank_cvd_raw) if bank_cvd_raw else {}
            nifty_cvd = int(nifty_cvd_doc.get("cvd", 0) or 0)
            bank_cvd = int(bank_cvd_doc.get("cvd", 0) or 0)
            nifty_cvd_z = nifty_cvd_doc.get("cvd_zscore")
            bank_cvd_z = bank_cvd_doc.get("cvd_zscore")
            nifty_cvd_5m_fallback = nifty_cvd_doc.get("delta_5m")
            bank_cvd_5m_fallback = bank_cvd_doc.get("delta_5m")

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

            nifty_gex_doc = json.loads(nifty_gex) if nifty_gex else {}
            banknifty_gex_doc = json.loads(banknifty_gex) if banknifty_gex else {}
            nifty_gex_val = float(nifty_gex_doc.get("total_gex", 0.0) or 0.0)
            nifty_total_abs_gex = float(nifty_gex_doc.get("total_abs_gex", 0.0) or 0.0)
            nifty_gex_ratio = nifty_gex_doc.get("gex_ratio")
            nifty_zero_gamma = float(nifty_gex_doc.get("zero_gamma_strike", 0.0) or 0.0)
            nifty_call_gamma_wall = float(nifty_gex_doc.get("call_gamma_wall", 0.0) or 0.0)
            nifty_put_gamma_wall = float(nifty_gex_doc.get("put_gamma_wall", 0.0) or 0.0)
            nifty_maxpain_val = float(json.loads(nifty_maxpain).get("strike", 0.0)) if nifty_maxpain else 0.0
            banknifty_gex_val = float(banknifty_gex_doc.get("total_gex", 0.0) or 0.0)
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
            baseline_3m = self._get_baseline_snapshot(now_ts, target_age_sec=180.0, min_age_sec=110.0, max_age_sec=260.0, allow_oldest_fallback=False)
            baseline_5m = self._get_baseline_snapshot(now_ts, target_age_sec=300.0, min_age_sec=210.0, max_age_sec=420.0, allow_oldest_fallback=False)
            baseline_15m = self._get_baseline_snapshot(now_ts, target_age_sec=900.0, min_age_sec=600.0, max_age_sec=1200.0, allow_oldest_fallback=False)

            smooth_n_prem = self._update_smoothed_basis("NIFTY50", nifty_premium, fut_n_ts)
            smooth_b_prem = self._update_smoothed_basis("BANKNIFTY", bank_premium, fut_b_ts)
            nifty_spot_eq_vwap = compute_spot_eq_vwap(nifty_spot, nifty_vwap, smooth_n_prem)
            bank_spot_eq_vwap = compute_spot_eq_vwap(bank_spot, bank_vwap, smooth_b_prem)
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
            nifty_delta_cvd_3m = None
            nifty_delta_cvd_5m = None
            bank_delta_cvd_5m = None
            if baseline_3m and (baseline_3m.get("orderflow") or {}).get("NIFTY_CVD") is not None:
                nifty_delta_cvd_3m = nifty_cvd - int(baseline_3m["orderflow"]["NIFTY_CVD"] or 0)
            if baseline_5m and (baseline_5m.get("orderflow") or {}).get("NIFTY_CVD") is not None:
                nifty_delta_cvd_5m = nifty_cvd - int(baseline_5m["orderflow"]["NIFTY_CVD"] or 0)
            if baseline_5m and (baseline_5m.get("orderflow") or {}).get("BANKNIFTY_CVD") is not None:
                bank_delta_cvd_5m = bank_cvd - int(baseline_5m["orderflow"]["BANKNIFTY_CVD"] or 0)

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

            # Feed/Telemetry source summary + L2 Absorption + Custom Macro Calendar
            upstox_status = await redis_db.get_json("SYSTEM:UPSTOX_STATUS") or {"connected": False, "token_valid": False}
            groww_feed_status = await redis_db.get_json("SYSTEM:GROWW_FEED_STATUS") or {"connected": False, "token_valid": False, "mode": "standby"}
            feed_status = await redis_db.get_json("SYSTEM:FEED_STATUS") or {}
            llm_status = await redis_db.get_json("SYSTEM:LLM_STATUS") or {}
            nifty_abs_doc = await redis_db.get_json("METRIC:ABSORPTION:NIFTY50") or {"signal": "NONE", "strength": 0}
            bn_abs_doc = await redis_db.get_json("METRIC:ABSORPTION:BANKNIFTY") or {"signal": "NONE", "strength": 0}
            custom_macro_events = await redis_db.get_json("SYSTEM:MACRO_EVENTS") or []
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

            nifty_ce_oi_shift_5m, nifty_pe_oi_shift_5m = self._compute_oi_shift_window(
                option_chain.get("NIFTY", {}),
                nifty_spot,
                now_ts,
                self._oi_history_snapshots,
                step=50,
                target_sec=300.0,
                min_age=120.0,
                max_age=480.0,
                record_snapshot=False,
            )
            nifty_ce_oi_shift_15m, nifty_pe_oi_shift_15m = self._compute_15m_oi_unwind(
                option_chain.get("NIFTY", {}),
                nifty_spot,
                now_ts,
            )
            bn_ce_oi_shift_15m, bn_pe_oi_shift_15m = self._compute_oi_shift_window(
                option_chain.get("BANKNIFTY", {}),
                bank_spot,
                now_ts,
                self._bn_oi_history_snapshots,
                step=100,
                target_sec=900.0,
                min_age=300.0,
                max_age=1200.0,
                record_snapshot=True,
            )

            # Weight-adjusted 5m & 15m intraday heavyweight momentum (immune to stale morning gains)
            def _hw_window_mom(base_snap: Optional[Dict[str, Any]]) -> float:
                if not base_snap or not heavyweights:
                    return 0.0
                prev_hws = base_snap.get("heavyweights") or {}
                num, den = 0.0, 0.0
                for sym_h, cur_h in heavyweights.items():
                    ph = prev_hws.get(sym_h) or {}
                    p0 = float(ph.get("ltp") or 0.0)
                    p1 = float((cur_h or {}).get("ltp") or 0.0)
                    wt = float((cur_h or {}).get("weight") or 1.0)
                    if p0 > 0 and p1 > 0:
                        num += ((p1 - p0) / p0 * 100.0) * max(0.5, wt)
                        den += max(0.5, wt)
                return round(num / den, 3) if den > 0 else 0.0

            hw_mom_5m_pct = _hw_window_mom(baseline_5m)
            hw_mom_15m_pct = _hw_window_mom(baseline_15m)

            # Institutional Volume Profile (Developing + Prior Day POC/VAH/VAL) & Macro Event / Flash-Shock Embargo
            from strategy_engine.market_profile import compute_volume_profile, evaluate_macro_event_embargo

            n_vol_profile = compute_volume_profile(
                n_candles_doc.get("candles") or [],
                spot=nifty_spot,
                session_date=session_ctx.get("trade_date", ""),
                is_banknifty=False,
            )
            bn_vol_profile = compute_volume_profile(
                bn_candles_doc.get("candles") or [],
                spot=bank_spot,
                session_date=session_ctx.get("trade_date", ""),
                is_banknifty=True,
            )

            # Validated narrow opening-range breakout playbook (width history refreshed daily by the poller)
            from strategy_engine.orb_trend_day import evaluate_narrow_orb

            orb_hist_doc = await redis_db.get_json("METRIC:ORB_HIST:NIFTY50") or {}
            n_orb = evaluate_narrow_orb(
                n_candles_doc.get("candles") or [],
                session_date=session_ctx.get("trade_date", ""),
                width_history=orb_hist_doc.get("widths") if orb_hist_doc.get("as_of") == session_ctx.get("trade_date") else None,
                now_ts=now_ts,
                data_ts=float(n_candles_doc.get("updated_at") or 0.0) or None,
            )
            now_ist_dt = datetime.datetime.now(IST)
            breaking_items = macro_state.get("news", {}).get("global_breaking", [])
            macro_embargo = evaluate_macro_event_embargo(
                now_ist=now_ist_dt,
                candles=n_candles_doc.get("candles") or [],
                atr_5m_pts=n_short_term.get("atr_5m_pts"),
                breaking_news=breaking_items,
                custom_events=custom_macro_events if isinstance(custom_macro_events, list) else None,
                is_banknifty=False,
            )

            # Live 5-minute ATM Implied Volatility velocity, wing skew velocity & Put-Call Parity synthetic basis
            nifty_delta_iv_5m = None
            nifty_delta_ce_iv_5m = None
            nifty_delta_pe_iv_5m = None
            nifty_delta_iv_skew_5m = None
            nifty_syn_basis_pts = None
            nifty_syn_basis_5m = None
            if nifty_spot > 0 and option_chain.get("NIFTY"):
                from data_ingestion.greeks_engine import GreeksEngine

                atm_iv_k = int(round(nifty_spot / 50.0)) * 50
                cur_ce_iv = float((option_chain["NIFTY"].get(f"{atm_iv_k}CE") or {}).get("iv") or 0.0)
                cur_pe_iv = float((option_chain["NIFTY"].get(f"{atm_iv_k}PE") or {}).get("iv") or 0.0)
                cur_atm_iv = (cur_ce_iv + cur_pe_iv) * 0.5 if (cur_ce_iv > 0 and cur_pe_iv > 0) else (cur_ce_iv or cur_pe_iv)
                strike_px_map: Dict[float, Dict[str, float]] = {}
                for ck_m, cv_m in option_chain["NIFTY"].items():
                    dig_m = "".join(ch for ch in ck_m if ch.isdigit())
                    if not dig_m or not isinstance(cv_m, dict):
                        continue
                    k_f = float(dig_m)
                    leg_s = "CE" if ck_m.endswith("CE") else ("PE" if ck_m.endswith("PE") else "")
                    px_f = float(cv_m.get("ltp") or 0.0)
                    if leg_s and px_f > 0:
                        strike_px_map.setdefault(k_f, {})[leg_s] = px_f
                if strike_px_map:
                    syn_f = GreeksEngine.estimate_synthetic_forward(nifty_spot, strike_px_map)
                    if syn_f > 0:
                        nifty_syn_basis_pts = round(syn_f - nifty_spot, 2)

                if baseline_5m:
                    prev_qi5 = baseline_5m.get("quant_intel") or {}
                    prev_ce_iv = float(prev_qi5.get("ce_iv_atm") or 0.0)
                    prev_pe_iv = float(prev_qi5.get("pe_iv_atm") or 0.0)
                    prev_atm_iv = (prev_ce_iv + prev_pe_iv) * 0.5 if (prev_ce_iv > 0 and prev_pe_iv > 0) else (prev_ce_iv or prev_pe_iv)
                    if cur_atm_iv > 0 and prev_atm_iv > 0:
                        nifty_delta_iv_5m = round(cur_atm_iv - prev_atm_iv, 2)
                    if cur_ce_iv > 0 and prev_ce_iv > 0:
                        nifty_delta_ce_iv_5m = round(cur_ce_iv - prev_ce_iv, 2)
                    if cur_pe_iv > 0 and prev_pe_iv > 0:
                        nifty_delta_pe_iv_5m = round(cur_pe_iv - prev_pe_iv, 2)
                    if cur_ce_iv > 0 and cur_pe_iv > 0 and prev_ce_iv > 0 and prev_pe_iv > 0:
                        nifty_delta_iv_skew_5m = round((cur_pe_iv - cur_ce_iv) - (prev_pe_iv - prev_ce_iv), 2)
                    prev_syn_basis = prev_qi5.get("synthetic_basis_pts")
                    if nifty_syn_basis_pts is not None and prev_syn_basis is not None:
                        nifty_syn_basis_5m = round(nifty_syn_basis_pts - float(prev_syn_basis), 2)

            state: Dict[str, Any] = {
                "market_time": market_time,
                "ist_datetime": session_ctx["ist_datetime"],
                "market_date": session_ctx["trade_date"],
                "day_of_week": session_ctx["day_of_week"],
                "timestamp": now_ts,
                "is_market_open": market_open,
                "market_session": session_ctx["market_session"],
                "new_entries_allowed": session_ctx["new_entries_allowed"] and (not bool(macro_embargo.get("embargo_active"))),
                "macro_embargo": macro_embargo,
                "trading_mode": active_mode,
                "ai_trading": build_ai_trading_policy(active_mode),
                "session_context": session_ctx,
                "analysis_window": get_analysis_window(),
                "latest_analysis_context": latest_analysis,
                "multi_day_memory": multi_day_memory,
                "heavyweights_meta": {
                    "symbols": heavyweight_symbols,
                    "weights": hw_weights,
                    "source": hw_meta.get("source", "fallback"),
                    "count": len(heavyweight_symbols),
                    "hw_momentum_5m_pct": hw_mom_5m_pct,
                    "hw_momentum_15m_pct": hw_mom_15m_pct,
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
                    "groww_ws": groww_feed_status,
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
                        "volume_profile": n_vol_profile,
                        "orb_trend_day": n_orb,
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
                        "volume_profile": bn_vol_profile,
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
                    "delta_nifty_cvd_3m": nifty_delta_cvd_3m,
                    "delta_nifty_cvd_5m": nifty_delta_cvd_5m if nifty_delta_cvd_5m is not None else nifty_cvd_5m_fallback,
                    "nifty_cvd_zscore": nifty_cvd_z,
                    "BANKNIFTY_CVD": bank_cvd,
                    "delta_banknifty_cvd_1m": bank_delta_cvd_1m,
                    "delta_banknifty_cvd_5m": bank_delta_cvd_5m if bank_delta_cvd_5m is not None else bank_cvd_5m_fallback,
                    "banknifty_cvd_zscore": bank_cvd_z,
                    "AD_RATIO": ad_ratio,
                    "AD_ADVANCES": ad_data.get("advances"),
                    "AD_DECLINES": ad_data.get("declines"),
                    "NIFTY_ABSORPTION": nifty_abs_doc,
                    "BANKNIFTY_ABSORPTION": bn_abs_doc,
                },
                "options_data": {
                    "NIFTY_GEX": float(nifty_gex_val),
                    "NIFTY_TOTAL_ABS_GEX": float(nifty_total_abs_gex),
                    "NIFTY_GEX_RATIO": nifty_gex_ratio,
                    "NIFTY_ZERO_GAMMA": float(nifty_zero_gamma),
                    "NIFTY_CALL_GAMMA_WALL": float(nifty_call_gamma_wall),
                    "NIFTY_PUT_GAMMA_WALL": float(nifty_put_gamma_wall),
                    "NIFTY_DELTA_IV_5M": nifty_delta_iv_5m,
                    "NIFTY_DELTA_CE_IV_5M": nifty_delta_ce_iv_5m,
                    "NIFTY_DELTA_PE_IV_5M": nifty_delta_pe_iv_5m,
                    "NIFTY_DELTA_IV_SKEW_5M": nifty_delta_iv_skew_5m,
                    "NIFTY_SYNTHETIC_BASIS_PTS": nifty_syn_basis_pts,
                    "NIFTY_SYNTHETIC_BASIS_5M": nifty_syn_basis_5m,
                    "NIFTY_MAXPAIN": float(nifty_maxpain_val),
                    "BANKNIFTY_GEX": float(banknifty_gex_val),
                    "BANKNIFTY_MAXPAIN": float(banknifty_maxpain_val),
                    "NIFTY_CE_OI_SHIFT_5M": nifty_ce_oi_shift_5m,
                    "NIFTY_PE_OI_SHIFT_5M": nifty_pe_oi_shift_5m,
                    "NIFTY_CE_OI_SHIFT_15M": nifty_ce_oi_shift_15m,
                    "NIFTY_PE_OI_SHIFT_15M": nifty_pe_oi_shift_15m,
                    "BANKNIFTY_CE_OI_SHIFT_15M": bn_ce_oi_shift_15m,
                    "BANKNIFTY_PE_OI_SHIFT_15M": bn_pe_oi_shift_15m,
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

            from strategy_engine.quant_alpha import evaluate_quant_alpha

            rag_context = self.rag_engine.search_similar_regimes(state, include_bandit_map=True)
            bandit_map = rag_context.pop("_bandit_map", {})
            state["quant_rag_context"] = rag_context
            state["_cluster_bandit_map"] = bandit_map
            state["quant_intel"] = compute_institutional_quant_intel(state)
            state["quant_signal"] = evaluate_quant_alpha(state, "NIFTY50")
            state["quant_signal_banknifty"] = evaluate_quant_alpha(state, "BANKNIFTY")
            state["factor_scorecard"] = compute_32_factor_audit(state)
            self.prev_state = state
            if not self._history_snapshots or (now_ts - self._last_hist_append_ts) >= 5.0:
                self._last_hist_append_ts = now_ts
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

    def _compress_option_chain_for_llm(
        self,
        state_dict: Dict[str, Any],
        open_positions: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Selects ATM+-2 core contracts (plus any open position's contract) with depth & full Greeks, and top 3 CE/PE OI walls."""
        indices = state_dict.get("indices", {})
        raw_chain = state_dict.get("options_data", {}).get("chain", {})
        open_by_idx: Dict[str, set[str]] = {"NIFTY": set(), "BANKNIFTY": set()}
        pos_map = open_positions if isinstance(open_positions, dict) else (state_dict.get("portfolio") or {})
        if isinstance(pos_map, dict):
            for sym_k, p_val in pos_map.items():
                if abs(int((p_val or {}).get("net_qty", (p_val or {}).get("qty", 0)) or 0)) <= 0:
                    continue
                parts = str(sym_k or "").upper().split(":")
                if len(parts) == 3 and parts[0] == "OPT" and parts[1] in open_by_idx:
                    open_by_idx[parts[1]].add(parts[2])
        compressed = {}

        for idx_name, spot_key, step in (("NIFTY", "NIFTY50", 50), ("BANKNIFTY", "BANKNIFTY", 100)):
            spot = float(indices.get(spot_key, {}).get("ltp", 0.0) or 0.0)
            idx_chain = raw_chain.get(idx_name, {})
            if spot <= 0 or not idx_chain:
                compressed[idx_name] = {"tier1_atm_core": {}, "tier2_oi_walls": {}}
                continue
            atm = int(round(spot / float(step))) * step
            core_strikes = {f"{atm + i * step}{t}" for i in range(-2, 3) for t in ("CE", "PE")} | open_by_idx[idx_name]
            tier1 = {}
            ce_wings = []
            pe_wings = []
            for contract, metrics in idx_chain.items():
                if contract in core_strikes:
                    tier1[contract] = {
                        "ltp": metrics.get("ltp", 0.0),
                        "bid": metrics.get("bid", 0.0),
                        "ask": metrics.get("ask", 0.0),
                        "d1m": metrics.get("delta_ltp_1m", 0.0),
                        "vol": metrics.get("volume", 0),
                        "vol1m": metrics.get("delta_volume", 0),
                        "oi": metrics.get("oi", 0),
                        "doi": metrics.get("delta_oi", 0),
                        "tbq": metrics.get("tbq", 0),
                        "tsq": metrics.get("tsq", 0),
                        "iv": metrics.get("iv", 0.0),
                        "delta": metrics.get("delta", 0.0),
                        "gamma": metrics.get("gamma", 0.0),
                        "theta": metrics.get("theta", 0.0),
                        "vega": metrics.get("vega", 0.0),
                        "sprd": metrics.get("bid_ask_spread", 0.0),
                    }
                else:
                    compact = {
                        "ltp": metrics.get("ltp", 0.0),
                        "vol": metrics.get("volume", 0),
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
                "stop_loss": previous_decision.get("stop_loss"),
                "take_profit": previous_decision.get("take_profit"),
                "reason": previous_decision.get("reason"),
                "summary_metrics": (previous_decision.get("factor_audit") or {}).get("summary_metrics"),
            }

        session_ctx = state_dict.get("session_context") or get_market_session_context()
        scorecard_summary = (state_dict.get("factor_scorecard") or {}).get("summary_metrics") or {}
        factor_votes = {
            str(f.get("name")): f.get("evidence")
            for f in ((state_dict.get("factor_scorecard") or {}).get("factors") or [])
            if isinstance(f, dict) and f.get("name")
        }
        min_conf = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
        min_rr_prompt = round(float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4), 2)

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
            "factor_votes": factor_votes,
            "indices": llm_indices,
            "orderflow": state_dict.get("orderflow", {}),
            "options_exposure": {
                "NIFTY_GEX": state_dict.get("options_data", {}).get("NIFTY_GEX", 0.0),
                "NIFTY_GEX_RATIO": state_dict.get("options_data", {}).get("NIFTY_GEX_RATIO"),
                "NIFTY_ZERO_GAMMA": state_dict.get("options_data", {}).get("NIFTY_ZERO_GAMMA", 0.0),
                "NIFTY_CALL_GAMMA_WALL": state_dict.get("options_data", {}).get("NIFTY_CALL_GAMMA_WALL", 0.0),
                "NIFTY_PUT_GAMMA_WALL": state_dict.get("options_data", {}).get("NIFTY_PUT_GAMMA_WALL", 0.0),
                "NIFTY_MAXPAIN": state_dict.get("options_data", {}).get("NIFTY_MAXPAIN", 0.0),
                "NIFTY_DELTA_IV_5M": state_dict.get("options_data", {}).get("NIFTY_DELTA_IV_5M"),
                "NIFTY_SYNTHETIC_BASIS_5M": state_dict.get("options_data", {}).get("NIFTY_SYNTHETIC_BASIS_5M"),
                "BANKNIFTY_GEX": state_dict.get("options_data", {}).get("BANKNIFTY_GEX", 0.0),
                "BANKNIFTY_MAXPAIN": state_dict.get("options_data", {}).get("BANKNIFTY_MAXPAIN", 0.0),
                "NIFTY_CE_OI_SHIFT_5M": state_dict.get("options_data", {}).get("NIFTY_CE_OI_SHIFT_5M", 0),
                "NIFTY_PE_OI_SHIFT_5M": state_dict.get("options_data", {}).get("NIFTY_PE_OI_SHIFT_5M", 0),
                "NIFTY_CE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("NIFTY_CE_OI_SHIFT_15M", 0),
                "NIFTY_PE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("NIFTY_PE_OI_SHIFT_15M", 0),
                "BANKNIFTY_CE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("BANKNIFTY_CE_OI_SHIFT_15M", 0),
                "BANKNIFTY_PE_OI_SHIFT_15M": state_dict.get("options_data", {}).get("BANKNIFTY_PE_OI_SHIFT_15M", 0),
                "chain": self._compress_option_chain_for_llm(
                    state_dict,
                    open_positions=(execution_state or {}).get("open_positions") if isinstance(execution_state, dict) else None,
                ),
            },
            "heavyweights_top8": top_heavyweights,
            "heavyweights_meta": {
                "count": (state_dict.get("heavyweights_meta") or {}).get("count", len(state_dict.get("heavyweights") or {})),
                "hw_momentum_5m_pct": (state_dict.get("heavyweights_meta") or {}).get("hw_momentum_5m_pct", 0.0),
                "hw_momentum_15m_pct": (state_dict.get("heavyweights_meta") or {}).get("hw_momentum_15m_pct", 0.0),
                "source": (state_dict.get("heavyweights_meta") or {}).get("source", "fallback"),
            },
            "expiry_context": state_dict.get("expiry_context", {}),
            "macro_embargo": state_dict.get("macro_embargo", {"embargo_active": False}),
            "quant_intel": state_dict.get("quant_intel") or compute_institutional_quant_intel(state_dict),
            "quant_signal": state_dict.get("quant_signal") or {},
            "quant_signal_banknifty": state_dict.get("quant_signal_banknifty") or {},
            "macro": state_dict.get("macro", {}),
            "institutional": state_dict.get("institutional", {}),
            "prev_ohlc": state_dict.get("prev_ohlc", {}),
            "multi_day_memory": state_dict.get("multi_day_memory", {}),
            "quant_rag_context": state_dict.get("quant_rag_context", {}),
            "indian_news": _compact_news(state_dict.get("indian_news"), 4),
            "breaking_news": _compact_news(state_dict.get("breaking_news"), 3),
        }

        min_rr = round(float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4), 2)
        exec_part_c = execution_state or {
            "open_positions": state_dict.get("portfolio", {}),
            "capital_available": getattr(settings, "MAX_CAPITAL", 50000),
            "max_daily_loss": getattr(settings, "MAX_DAILY_LOSS", 5000),
            "remaining_daily_loss_headroom": getattr(settings, "MAX_DAILY_LOSS", 5000),
            "min_pretrade_rr": min_rr,
            "trades_executed_today": 0,
            "max_daily_trades": 5,
            "cooldown_remaining_seconds": 0,
        }

        payload = {
            "part_a_previous_decision": compact_prev,
            "part_b_current_market_state": market_part_b,
            "part_c_current_execution_state": exec_part_c,
            "part_d_cognitive_instructions": {
                "entry_policy_rule": execution_policy_text(state_dict.get("trading_mode") or getattr(settings, "TRADING_MODE", "PAPER")),
                "continuity_rule": "Cite exact regime shift, reversal signal, or metric delta vs part_a_previous_decision.",
                "dual_horizon_rule": (
                    "Separate SESSION bias from 4-STATE LIVE MARKET PHASE (`quant_signal.market_phase` in TREND_BULLISH / TREND_BEARISH / NEUTRAL_RANGE / REVERSAL_WATCH_BOTTOM / REVERSAL_WATCH_TOP / EXPIRY_PIN & `intraday_regime`, `candle_pattern`, `momentum_deceleration`). "
                    "When `quant_signal.playbook == 'FAILED_AUCTION_REVERSAL'` (`reversal_detected` in BEARISH_TOP_REVERSAL / BULLISH_BOTTOM_REVERSAL) confirms via candlestick reversal (`HAMMER`/`ENGULFING`/`MORNING_STAR`/`SHOOTING_STAR`/`EVENING_STAR`) + `momentum_deceleration` (`exhaustion_ratio <= 0.48`) or Option Chain `premium_exhaustion_signal` (`PUT_EXHAUSTION_BOTTOM`/`CALL_EXHAUSTION_TOP`) + EMA9 reclaim/break, execute `ENTER_CALL`/`ENTER_PUT` immediately without waiting for yesterday-anchored bias."
                ),
                "patience_rule": (
                    f"SNIPER EXECUTION (>= {min_conf}%): Trade active Quant Fast-Track playbooks when flow, S/R runway, and trend confirm: `TREND_PULLBACK_TO_VALUE` (EMA9 pullback curl), `CONSOLIDATION_EXPANSION_BREAKOUT` (verified Neutral Box breakout `neutral_box_breakout` + volume/OI/CVD surge), `VWAP_ACCEPTANCE_TREND_DRIVE`, `SQUEEZE_WRITER_UNWIND`, `FAILED_AUCTION_REVERSAL`, OR `quant_intel.breakout_momentum_override`. Strict ORB rule: `TREND_PULLBACK_TO_VALUE` and `VWAP_ACCEPTANCE_TREND_DRIVE` REQUIRE `ABOVE_ORB_HIGH` (CALL) or `BELOW_ORB_LOW` (PUT), whereas `SQUEEZE_WRITER_UNWIND`, `FAILED_AUCTION_REVERSAL`, and verified Neutral Box `CONSOLIDATION_EXPANSION_BREAKOUT` ARE explicitly permitted `INSIDE_ORB` on wide opening-range days (`RANGE_TOO_WIDE`) and are exempt from the `VIX >= 13.0` floor when OI-unwind/reversal/CVD flow confirms (and high-ADX >=30 post-ORB breakouts waive VIX < 13.0 too). Respect `dte_nifty >= 0.7` (or ADX>=22-24 0-DTE rules), require BankNifty `spot_eq_vwap`/`ema_cross_5m` agreement, NEVER buy Calls into `top_trap_active == true`, and NEVER panic EXIT a `structural_index_stop` position before VWAP/structural stop is breached!"
                ),
                "anti_late_chase_rule": (
                    "NEVER trigger ENTER_PUT when `late_put_chase == true` or ENTER_CALL when `late_call_chase == true` (waived for verified `SQUEEZE_WRITER_UNWIND` breakouts outside ORB with `<= 1.65` ATR EMA9 stretch and `>= 4000` CVD, OR clean `TREND_PULLBACK_TO_VALUE` EMA9 pullback curls outside ORB with `ADX >= 26`, RSI headroom, and clear PDH/PDL runway) or `|mom5| >= 50`. At `envelope_position` `AT_EXPECTED_UPPER` (for CALL) or `AT_EXPECTED_LOWER` (for PUT), avoid weak/low-ADX fake breakouts (`IV_ENVELOPE_EXHAUSTION`) unless ADX>=21+velocity, explosive >=22/35pt+>=4000 CVD, or accelerating `SQUEEZE_WRITER_UNWIND` confirms real 2-sigma expansion. Conversely, when `late_call_chase==false` (or `late_put_chase==false`) on a fresh breakout/writer-unwind squeeze, do not fabricate a z-score override while `|mom5|<55`."
                ),
                "hold_vs_observe_rule": (
                    f"STRICT: When flat output OBSERVE or ENTER_CALL/ENTER_PUT (with option-premium `stop_loss` below LTP and `take_profit` above LTP; fixed-target entries MUST offer >= {min_rr}:1 R:R, >= 18pt / 0.85 ATR runway before intact `call_wall_strike`/`put_wall_strike`, and >= 24pt / 1.15 ATR runway before unbroken `prev_ohlc` PDH/PDL, prior 3-day High/Low, `5D_VWAP`, `ORB_HIGH/LOW`, or tested intraday High/Low barriers with a confirmed 5m candle close beyond any broken level, respecting `remaining_daily_loss_headroom` and `quant_signal.sr_barriers`). "
                    "When `quant_signal.recommended_action` proposes an active setup (`SQUEEZE_WRITER_UNWIND`, `FAILED_AUCTION_REVERSAL`, `TREND_PULLBACK_TO_VALUE`, `CONSOLIDATION_EXPANSION_BREAKOUT`, `VWAP_ACCEPTANCE_TREND_DRIVE`), DO NOT veto it solely because `validated_playbook == false`, `orb_status == RANGE_TOO_WIDE`, or because `SQUEEZE_WRITER_UNWIND`/`FAILED_AUCTION_REVERSAL` fires `INSIDE_ORB` or with `VIX < 13.0`; veto with OBSERVE ONLY if actual S/R barriers (`PDH/PDL`, `3D_HIGH/LOW`, `5D_VWAP`, unconfirmed 5m close), intact gamma walls (`<18pt` without `-1.25M` 5m unwind), 0-DTE low-ADX chop, or conflicting/decaying tape invalidates it. "
                    "Output HOLD ONLY when `part_c.open_positions` is non-empty (server 1s RiskManager handles all exits via Hard SL, +1.1R BE lock, Trailing SL/TP & Chandelier unless AI_EXIT_ENABLED=true). On every HOLD, monitor R-multiple progress (`avg_price`, `current_ltp`, `highest_price`, `stop_loss`, `trailing_sl`, `take_profit`, `unrealized_pnl`) plus live orderflow/depth: "
                    "NEVER tighten `stop_loss` to breakeven before +1.1R open profit (+20 to +25 pts); tighten `stop_loss` above `avg_price` ONLY once +1.1R+ profit locks profit (never lower it), use extended >= +4.5R `take_profit` on structural Spot Chandelier trends, and state the SL/profit-lock plan in `reason`."
                ),
                "vwap_coordinate_rule": (
                    "indices.*.vwap in part_b is Spot-Equivalent VWAP (`spot_eq_vwap`, aligned directly with Spot `ltp` and `dist_to_vwap`); compare Cash Spot strictly against `spot_eq_vwap`, NEVER `futures_vwap`. Prioritize LIVE 5m/15m OI shifts (`NIFTY_CE_OI_SHIFT_5M/15M`, `NIFTY_PE_OI_SHIFT_5M/15M`) over stale cumulative OI. PCR < 0.85 = Call-heavy resistance; PCR > 1.15 = Put-heavy support."
                ),
                "rag_and_cooldown_rule": (
                    "Ignore `advisory_only=true` N=1 RAG anecdotes and `[Process-Valid Flip]` entries (normal flips are NOT mistakes). Weight `quant_rag_context.cluster_bandit_summary` (when N >= 5) and `distilled_mistakes` (`PROCESS_MISTAKE` / `EXIT_TIMING_LEAK`) for sizing/caution alongside `missed_opportunities_summary`. Set situational `cooldown_seconds` (`0` to re-enter after >=60s on confirmed reversal/breakout; `180-480` after trend; `600-900` after chop whipsaw). Always select liquid 1-2 strike Deep ITM contracts (never OTM)."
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
                "Summarize closing market structure, key PDH/PDL/MaxPain levels, and overnight global bias for the next open in <= 120 words.\n"
                "Output EXACTLY one valid JSON object with NO markdown fences:\n"
                f'{{"decision_id":"DEC_CLOSED","action":"MARKET_CLOSED","direction":"BULLISH|BEARISH|NEUTRAL","setup":"SESSION_{market_session}","symbol":"","lots":0,"confidence":0,"direction_confidence":<0-100>,"setup_confidence":0,"entry_confidence":0,"reason":"<clear weekend/after-hours/holiday briefing citing {day_name} {trade_date}, {last_td} close levels, global cues, and {next_open} outlook>"}}'
            )

        min_conf = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
        min_rr_prompt = round(float(getattr(settings, "MIN_PRETRADE_RR", 1.4) or 1.4), 2)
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

        entry_policy = (
            "ENTRY POLICY: `quant_signal.playbook == 'NARROW_ORB_TREND_DAY'` with `validated_playbook == true` is the only setup validated on untouched history. "
            f"{execution_policy_text(getattr(settings, 'TRADING_MODE', 'PAPER'))}\n"
        )

        return (
            "You are an elite institutional quantitative trading engine for Indian Index Options (Nifty 50 & Bank Nifty).\n"
            f"SESSION: {day_name}, {trade_date} | Phase: {market_session} | Mins to 15:40 Close: {mins_to_close} | Entries Allowed: {new_entries_allowed}.\n"
            f"{phase_directive}"
            f"{entry_policy}"
            "SUPER-QUANT EXECUTION PLAYBOOKS (Use `part_b.quant_signal` (`market_phase`, `intraday_regime`, `playbook`, `micro_score`) + `quant_intel` (Option Chain `LB/SB/SC/LU`, `premium_exhaustion_signal`, `strike_vol_surge_ratio`) + 5m `candle_pattern`/`momentum_deceleration`):\n"
            f"1. TREND PULLBACK & NEUTRAL-BOX BREAKOUT (`>= {min_conf}%`): Trade WITH active `intraday_regime` (`TREND_UP` / `TREND_DOWN`) via `TREND_PULLBACK_TO_VALUE` (tight EMA9 pullback curl `-0.4..+0.85` ATR CALL / `-0.85..+0.4` ATR PUT), `CONSOLIDATION_EXPANSION_BREAKOUT` (verified Neutral Box breakout `neutral_box_breakout` + Option Chain/CVD/volume surge confirmation), `VWAP_ACCEPTANCE_TREND_DRIVE`, or `SQUEEZE_WRITER_UNWIND`. ORB & VIX ALIGNMENT: `TREND_PULLBACK_TO_VALUE` and `VWAP_ACCEPTANCE_TREND_DRIVE` require `ABOVE_ORB_HIGH` (CALL) or `BELOW_ORB_LOW` (PUT), whereas `SQUEEZE_WRITER_UNWIND`, `FAILED_AUCTION_REVERSAL`, and verified Neutral Box `CONSOLIDATION_EXPANSION_BREAKOUT` ARE explicitly permitted `INSIDE_ORB` on wide opening-range days (`RANGE_TOO_WIDE`) and are VIX `< 13.0` exempt when confirmed by OI unwind/reversal/CVD flow (do NOT veto Fast-Track `SQUEEZE_WRITER_UNWIND` or `FAILED_AUCTION_REVERSAL` solely for `INSIDE_ORB`, `RANGE_TOO_WIDE`, `validated_playbook=false`, or `VIX < 13.0`); require `dte_nifty >= 0.7` (or ADX>=22-24 0-DTE rules), BankNifty `spot_eq_vwap`/`ema_cross_5m` agreement, `adx14_5m >= 23` in 11:10-11:55 lunch chop, and NEVER chase vertical spikes (`|mom5| >= 50`)!\n"
            "2. REVERSAL WATCH -> CONFIRMED REVERSAL (`FAILED_AUCTION_REVERSAL` / `REVERSAL_TOP_FADE_PUT` / `REVERSAL_BOTTOM_FADE_CALL`): Enter counter-trend when `quant_signal.reversal_detected` fires on momentum deceleration (`momentum_deceleration` / `exhaustion_ratio <= 0.48`), candlestick reversal (`candle_pattern`), Option Chain `premium_exhaustion_signal` (`PUT_EXHAUSTION_BOTTOM`/`CALL_EXHAUSTION_TOP`), `envelope_position` (`AT_EXPECTED_UPPER`/`AT_EXPECTED_LOWER` / `call_gamma_wall`/`put_gamma_wall`), Put-Call Parity basis shift (`synthetic_basis_5m`), wing-IV divergence (`delta_ce_iv_5m`/`delta_pe_iv_5m`), or SMT/RSI/L2/VAH-VAL failure + EMA9 reclaim/break.\n"
            "3. WRITER-UNWIND SQUEEZE (`SQUEEZE_WRITER_UNWIND`): Execute cleanly when `quant_intel.oi_unwind_signal` (`CALL_WRITERS_UNWINDING`/`PUT_WRITERS_UNWINDING`, 15m OI <= -500k) or `CALL_BREAKOUT_ADX_WAIVED`/`PUT_BREAKOUT_ADX_WAIVED` or `atm_ce_trend`/`atm_pe_trend` SC/LB aligns with fresh rolling CVD & heavyweight momentum.\n"
            "4. TRUE GAMMA PIN / NEUTRAL RANGE HOLD: Stay in `OBSERVE` during `EXPIRY_PIN` or compressed `NEUTRAL_RANGE` chop until a verified box breakout or confirmed reversal fires.\n"
            "CORE RULES:\n"
            "- OPTION CHAIN & VOLATILITY EDGE: Track `atm_ce_trend`/`atm_pe_trend` (`LB`/`SB`/`SC`/`LU`), OI & Gamma walls (`call_wall_strike`/`call_gamma_wall`, `put_wall_strike`/`put_gamma_wall`), `zero_gamma_strike`, `premium_exhaustion_signal`, `strike_vol_surge_ratio` (`>= 1.8x`), live 5m/15m OI shifts, `tbq`/`tsq`, `iv_to_rv_ratio` / `vol_regime` (prefer option buying when `iv_to_rv_ratio <= 0.95` or `SHORT_GAMMA_ACCELERATOR`; avoid trend chases into `OVERPRICED_IV_CRUSH`, `HIGH_VAR_WHIPSAW_DRAG`, or weak low-ADX continuation breakouts at `AT_EXPECTED_UPPER`/`AT_EXPECTED_LOWER` `IV_ENVELOPE_EXHAUSTION` without real 2-sigma expansion/squeeze), `NIFTY_DELTA_IV_5M`, `synthetic_basis_5m`, and Black-76 Greeks. PCR < 0.85 = Call-heavy resistance; PCR > 1.15 = Put-heavy support.\n"
            "- VWAP COORDINATES: Compare Cash Spot strictly against `spot_eq_vwap` (`indices.*.vwap` / `dist_to_vwap`), NEVER `futures_vwap`.\n"
            f"- POSITION MANAGEMENT: Active mode is Deep ITM Option BUYING (`ENTER_CALL` / `ENTER_PUT`, never shorting when `OPTION_SELLING_ENABLED=false`). Always pick liquid 1-2 strike Deep ITM contracts (never OTM; avoid illiquid high-premium 10+ DTE Monthly contracts on small accounts), check `part_c.remaining_daily_loss_headroom`, `call_wall_strike`/`put_wall_strike` runway (>= 18pt / 0.85 ATR unless active 5m writers are unwinding <= -1.25M), and unbroken `prev_ohlc` PDH/PDL / prior 3-day High/Low / 5D-VWAP / OR-High-Low support-resistance barriers (NEVER short PUT directly above unbroken PDL/3D-low or buy CALL directly below unbroken PDH/3D-high/tested Day-High with < 24pt / 1.15 ATR runway — wait for a confirmed 5m close beyond the barrier, and check `quant_signal.sr_barriers`), and include option-premium `stop_loss` and `take_profit` on every `ENTER_*` offering >= {min_rr_prompt}:1 R:R (or an extended >= +4.5R stretch `take_profit` on structural trends so server +1.1R Option BE, Dynamic TSL/TP & +4.0 ATR Spot Chandelier trail runners automatically). Output `HOLD` when `part_c.open_positions` is non-empty (and `OBSERVE` when flat); server RiskManager handles all exits deterministically (`AI_EXIT_ENABLED=false`). When proposing SL updates on `HOLD`, NEVER drag `stop_loss` to breakeven before +1.1R open profit; once >= +1.1R raise `stop_loss` above `avg_price` to lock profit (never lower it).\n"
            "- IGNORE `advisory_only=true` N=1 RAG anecdotes. Set situational `cooldown_seconds` (0..1800).\n"
            "OUTPUT STRICTLY ONE valid JSON object (no markdown fences):\n"
            '{"decision_id":"DEC_<HHMMSS>","timestamp":"<IST_ISO>","instrument":"NIFTY50|BANKNIFTY","timeframe":"1m",'
            '"action":"OBSERVE|ENTER_CALL|ENTER_PUT|HOLD|EXIT|NO_TRADE|REDUCE|CLOSE_ALL",'
            '"direction":"BULLISH|BEARISH|NEUTRAL","setup":"<setup_tag>","symbol":"<OPT:NIFTY:26100PE or empty>",'
            '"lots":<int>,"confidence":<0-100>,"direction_confidence":<0-100>,"setup_confidence":<0-100>,"entry_confidence":<0-100>,"stop_loss":<optional float>,"take_profit":<optional float>,"cooldown_seconds":<optional int 0-1800>,'
            '"reason":"<CRISP <=85-word quant synthesis: delta vs prev, quant_signal playbook/micro_score, spot vs spot_eq_vwap, ema9/structure, cvd/depth, 5m/15m oi shift, smt/hw, decision (and on ENTER/HOLD: SL, profit-lock & target plan)>",'
            '"factor_audit":{"summary_metrics":{"total_factors_evaluated":32,"available_count":<int>,"conflicting_count":<int>,"unavailable_count":<int>,"bullish_count":<int>,"bearish_count":<int>,"neutral_count":<int>,"critical_failures":<int>},'
            '"factors":[{"id":1,"name":"Nifty Spot","category":"Spot & Futures","status":"AVAILABLE|CONFLICTING|UNAVAILABLE","value":"<str>","evidence":"BULLISH|BEARISH|NEUTRAL|MISSING","critical":true},...]}}\n'
            "Use factor_scorecard_summary and factor_votes (each factor's BULLISH/BEARISH/NEUTRAL/MISSING vote) from part_b for all 32 evaluated dimensions and list ONLY the top 4-5 decisive factors in factor_audit.factors (Python merges the complete 32-factor matrix server-side)."
        )
