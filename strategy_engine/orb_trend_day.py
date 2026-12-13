"""
Narrow opening-range breakout ("trend day") playbook for NIFTY weekly options.

Rule:
  * Opening range (OR) = high / low of the 09:15-09:29 one-minute bars.
  * Trade only when today's OR width is at or below the 40th percentile of the previous
    20 sessions' OR widths (at least 10 sessions of history required).
  * Entry: first completed 1-minute close beyond the OR between 09:30 and 14:44
    (above the OR high -> CALL, below the OR low -> PUT) with a 2-strike ITM option, 1 lot.
  * Exit: index trades back to the opposite side of the OR, otherwise time exit at 15:10.
    The wide premium stop only guards against feed failures.
  * One trade per session.

The rule was validated with exactly these exits. The generic premium stop, breakeven lock,
partial take-profit, trailing stop and thesis/theta exits were not part of it, so positions
opened from this playbook are managed by `exit_reason()` alone.
"""

from __future__ import annotations

import datetime
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Optional

import pytz

IST = pytz.timezone("Asia/Kolkata")

PLAYBOOK = "NARROW_ORB_TREND_DAY"
VALIDATED_PLAYBOOKS = frozenset({PLAYBOOK})
EXIT_PROFILE = "ORB_INDEX_STOP_TIME_EXIT"
INDEX_KEY = "NIFTY50"
STRIKE_STEP = 50
ITM_STEPS = 2

OR_MINUTES = 15
NARROW_PERCENTILE = 0.40
HISTORY_SESSIONS = 20
MIN_HISTORY_SESSIONS = 10
ENTRY_FIRST_MINUTE = 15  # 09:30
ENTRY_LAST_MINUTE = 329  # 14:44
TIME_EXIT_HHMM = "15:10"
# Entries are only taken close to the breakout bar's close; later fills are a different trade.
MAX_SIGNAL_AGE_SEC = 180.0
# Cap catastrophic premium drawdown at 22% (and/or Rupee cap) so a bad gap/feed never causes a -55% wipeout
DISASTER_STOP_FRACTION = 0.22
MAX_ORB_RUPEE_RISK = 1625.0
SESSION_LAST_MINUTE = 374  # 15:29


def _bar_ts(bar: Dict[str, Any]) -> Optional[float]:
    ts = bar.get("timestamp")
    if ts is None:
        return None
    try:
        ts_f = float(ts)
    except (TypeError, ValueError):
        return None
    return ts_f / 1000.0 if ts_f > 1e12 else ts_f


def _session_minute(dt_ist: datetime.datetime) -> int:
    return (dt_ist.hour * 60 + dt_ist.minute) - (9 * 60 + 15)


def minute_to_hhmm(minute: int) -> str:
    total = 9 * 60 + 15 + int(minute)
    return f"{total // 60:02d}:{total % 60:02d}"


def session_bars(
    candles: Iterable[Dict[str, Any]],
    session_date: str,
    now_ts: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Completed bars of `session_date` (IST) within 09:15-15:29, keyed by minute since 09:15."""
    by_minute: Dict[int, Dict[str, Any]] = {}
    for bar in candles or []:
        ts = _bar_ts(bar)
        if ts is None:
            continue
        if now_ts is not None and ts + 60.0 > now_ts:
            continue
        dt = datetime.datetime.fromtimestamp(ts, IST)
        if dt.date().isoformat() != session_date:
            continue
        minute = _session_minute(dt)
        if not 0 <= minute <= SESSION_LAST_MINUTE:
            continue
        try:
            by_minute[minute] = {
                "minute": minute,
                "ts": ts,
                "high": float(bar["high"]),
                "low": float(bar["low"]),
                "close": float(bar["close"]),
            }
        except (KeyError, TypeError, ValueError):
            continue
    return [by_minute[m] for m in sorted(by_minute)]


def opening_range(bars: List[Dict[str, Any]]) -> Optional[Dict[str, float]]:
    """09:15-09:29 high/low from 1m or 5m bars; None when the window is not fully covered."""
    orb = [b for b in bars if b["minute"] < OR_MINUTES]
    if len(orb) < 3 or orb[0]["minute"] != 0 or orb[-1]["minute"] < OR_MINUTES - 5:
        return None
    hi = max(b["high"] for b in orb)
    lo = min(b["low"] for b in orb)
    return {"high": hi, "low": lo, "width": hi - lo}


def compute_or_width_history(
    candles: Iterable[Dict[str, Any]],
    today_iso: str,
    sessions: int = HISTORY_SESSIONS,
) -> Dict[str, List[Any]]:
    """Opening-range widths of the sessions before `today_iso` (oldest first, at most `sessions`)."""
    by_day: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for bar in candles or []:
        ts = _bar_ts(bar)
        if ts is None:
            continue
        dt = datetime.datetime.fromtimestamp(ts, IST)
        day = dt.date().isoformat()
        if day >= today_iso:
            continue
        minute = _session_minute(dt)
        if 0 <= minute < OR_MINUTES:
            try:
                by_day[day].append({"minute": minute, "high": float(bar["high"]), "low": float(bar["low"])})
            except (KeyError, TypeError, ValueError):
                continue
    days: List[str] = []
    widths: List[float] = []
    for day in sorted(by_day):
        rng = opening_range(sorted(by_day[day], key=lambda b: b["minute"]))
        if rng is not None and rng["width"] > 0:
            days.append(day)
            widths.append(round(rng["width"], 2))
    return {"days": days[-sessions:], "widths": widths[-sessions:]}


def narrow_threshold(widths: Optional[Iterable[Any]]) -> Optional[float]:
    clean: List[float] = []
    for w in widths or []:
        try:
            w_f = float(w)
        except (TypeError, ValueError):
            continue
        if w_f > 0:
            clean.append(w_f)
    clean = clean[-HISTORY_SESSIONS:]
    if len(clean) < MIN_HISTORY_SESSIONS:
        return None
    ordered = sorted(clean)
    return ordered[int(NARROW_PERCENTILE * len(ordered))]


def evaluate_narrow_orb(
    candles: Iterable[Dict[str, Any]],
    session_date: str,
    width_history: Optional[Iterable[Any]],
    now_ts: Optional[float] = None,
    data_ts: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Signal state for `session_date`. A bar counts only once it had closed both by `now_ts` and by
    `data_ts` (when the candles were fetched), so a bar fetched mid-minute is never read as final;
    the signal age is measured against `now_ts`.
    """
    complete_ts = now_ts
    if data_ts is not None and data_ts > 0:
        complete_ts = data_ts if now_ts is None else min(now_ts, data_ts)
    bars = session_bars(candles, session_date, now_ts=complete_ts)
    if now_ts is not None:
        now_minute = _session_minute(datetime.datetime.fromtimestamp(now_ts, IST))
    else:
        now_minute = (bars[-1]["minute"] + 1) if bars else 0

    doc: Dict[str, Any] = {
        "playbook": PLAYBOOK,
        "index_key": INDEX_KEY,
        "session_date": session_date,
        "status": "WAITING_OPENING_RANGE",
        "entry_signal": False,
        "side": None,
        "time_exit": TIME_EXIT_HHMM,
    }
    rng = opening_range(bars)
    if rng is None:
        if now_minute >= OR_MINUTES:
            doc["status"] = "OPENING_RANGE_UNAVAILABLE"
        return doc

    hist_list = list(width_history or [])
    threshold = narrow_threshold(hist_list)
    doc.update({
        "or_high": round(rng["high"], 2),
        "or_low": round(rng["low"], 2),
        "or_width": round(rng["width"], 2),
        "width_threshold": round(threshold, 2) if threshold is not None else None,
        "history_sessions": min(len(hist_list), HISTORY_SESSIONS),
    })
    if threshold is None:
        doc["status"] = "INSUFFICIENT_HISTORY"
        return doc

    narrow = rng["width"] <= threshold
    doc["narrow"] = narrow
    breakout = None
    for bar in bars:
        if bar["minute"] < ENTRY_FIRST_MINUTE:
            continue
        if bar["minute"] > ENTRY_LAST_MINUTE:
            break
        if bar["close"] > rng["high"]:
            breakout = (bar, "CALL")
            break
        if bar["close"] < rng["low"]:
            breakout = (bar, "PUT")
            break

    if not narrow:
        doc["status"] = "RANGE_TOO_WIDE"
        return doc
    if breakout is None:
        doc["status"] = "ARMED" if now_minute <= ENTRY_LAST_MINUTE + 1 else "NO_BREAKOUT"
        return doc

    bar, side = breakout
    doc.update({
        "side": side,
        "breakout_time": minute_to_hhmm(bar["minute"]),
        "breakout_close": round(bar["close"], 2),
        "index_stop": round(rng["low"] if side == "CALL" else rng["high"], 2),
    })
    last_close = bars[-1]["close"]
    still_beyond = last_close > rng["high"] if side == "CALL" else last_close < rng["low"]
    age_sec = max(0.0, (now_ts - (bar["ts"] + 60.0))) if now_ts is not None else 0.0
    doc["signal_age_sec"] = round(age_sec, 1)
    if age_sec <= MAX_SIGNAL_AGE_SEC and still_beyond:
        doc["status"] = "TRIGGERED"
        doc["entry_signal"] = True
    else:
        doc["status"] = "TRIGGERED_EARLIER"
    return doc


def itm_strike(spot: float, side: str, step: int = STRIKE_STEP, itm_steps: int = ITM_STEPS) -> int:
    atm = int(round(float(spot) / step)) * step
    return atm - itm_steps * step if side == "CALL" else atm + itm_steps * step


def disaster_stop_price(entry_price: float, lot_size: int = 65, max_rupee_risk: float = MAX_ORB_RUPEE_RISK) -> float:
    entry = float(entry_price or 0.0)
    pct_stop = entry * (1.0 - DISASTER_STOP_FRACTION)
    if lot_size > 0 and max_rupee_risk > 0 and entry > 0:
        cap_stop = entry - (float(max_rupee_risk) / float(lot_size))
        return round(max(0.05, pct_stop, cap_stop), 2)
    return round(max(0.05, pct_stop), 2)


def build_exit_plan(signal_doc: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "profile": EXIT_PROFILE,
        "index_key": signal_doc.get("index_key") or INDEX_KEY,
        "side": signal_doc.get("side"),
        "index_stop": signal_doc.get("index_stop"),
        "time_exit": TIME_EXIT_HHMM,
        "session_date": signal_doc.get("session_date"),
    }


def exit_reason(
    side: str,
    index_stop: Optional[float],
    index_ltp: Optional[float],
    market_time: str,
    option_ltp: Optional[float] = None,
    entry_price: Optional[float] = None,
    time_exit: str = TIME_EXIT_HHMM,
) -> Optional[str]:
    """Exit trigger for an open position of this playbook, or None to keep holding."""
    hhmm = str(market_time or "")[:5]
    if len(hhmm) == 5 and hhmm >= str(time_exit or TIME_EXIT_HHMM)[:5]:
        return "ORB_TIME_EXIT_1510"
    stop = float(index_stop or 0.0)
    ltp = float(index_ltp or 0.0)
    if stop > 0 and ltp > 0:
        if (side == "CALL" and ltp <= stop) or (side == "PUT" and ltp >= stop):
            return "ORB_INDEX_STOP"
    entry = float(entry_price or 0.0)
    opt = float(option_ltp or 0.0)
    if entry > 0 and 0 < opt <= disaster_stop_price(entry):
        return "ORB_DISASTER_STOP"
    return None
