"""
Walk-forward backtest of the NARROW_ORB_TREND_DAY playbook through the production signal and exit
functions (strategy_engine.orb_trend_day) on real NIFTY 1-minute candles.

Option P&L uses the Black-Scholes premium of the 2-strike ITM weekly option priced from the bar's
index level, India VIX and days to the era-correct weekly expiry (Thursday before 2025-09-01,
Tuesday after, shifted for holidays), plus spread, slippage and brokerage. Historical option quotes
are not available, so the fills are modelled rather than recorded.

Periods: train 2022-23 (rule discovery), validation 2024-01..2025-08 (rule selection),
holdout 2025-09..2026-03 (run once after selection), then 2026-04 onward.

Usage:
  python scripts/backtest_orb_trend_day.py
  python scripts/backtest_orb_trend_day.py --refresh --start 2022-01-01
  python scripts/backtest_orb_trend_day.py --cache path/to/candles.json --json-out orb_report.json
"""

from __future__ import annotations

import argparse
import bisect
import datetime
import json
import math
import os
import statistics
import sys
import time
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strategy_engine import orb_trend_day as orb  # noqa: E402
from scripts.world_market_stress_simulator import NIFTY_LOT, _bs_option_metrics  # noqa: E402

DEFAULT_CACHE = os.path.join("data_db", "backtest_cache", "nifty_vix_1m.json")
UPSTOX_KEYS = {"NIFTY50": "NSE_INDEX|Nifty 50", "INDIAVIX": "NSE_INDEX|India VIX"}
PERIODS: Tuple[Tuple[str, str, str], ...] = (
    ("train", "2022-01-01", "2023-12-31"),
    ("validation", "2024-01-01", "2025-08-31"),
    ("holdout", "2025-09-01", "2026-03-31"),
    ("2026_after_holdout", "2026-04-01", "2099-12-31"),
)
TUESDAY_EXPIRY_FROM = datetime.date(2025, 9, 1)
DTE_BY_TRADING_DAYS = {0: 0.35, 1: 1.3, 2: 2.5, 3: 3.5, 4: 4.5}
MIN_SESSION_BARS = 300
SPREAD = 1.6
BROKERAGE_PER_TRADE = 70.0 + 35.0
INDEX_STOP_SLIPPAGE_PTS = 2.0
FALLBACK_VIX = 15.0


def fetch_upstox_history(start: datetime.date, end: datetime.date, token: str) -> Dict[str, List[List[float]]]:
    import httpx

    out: Dict[str, List[List[float]]] = {}
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    with httpx.Client(timeout=30.0) as client:
        for name, key in UPSTOX_KEYS.items():
            by_ts: Dict[int, List[float]] = {}
            cur_to = end
            while cur_to >= start:
                cur_from = max(start, cur_to - datetime.timedelta(days=27))
                url = (
                    f"https://api.upstox.com/v3/historical-candle/{quote(key, safe='')}"
                    f"/minutes/1/{cur_to.isoformat()}/{cur_from.isoformat()}"
                )
                resp = None
                for attempt in range(5):
                    resp = client.get(url, headers=headers)
                    if resp.status_code != 429:
                        break
                    time.sleep(4 + 4 * attempt)
                if resp is not None and resp.status_code == 200:
                    for c in resp.json().get("data", {}).get("candles", []):
                        if len(c) >= 5 and c[4] is not None:
                            ts = int(datetime.datetime.fromisoformat(str(c[0])).timestamp())
                            by_ts[ts] = [ts, float(c[1]), float(c[2]), float(c[3]), float(c[4])]
                else:
                    print(f"  {name} {cur_from}..{cur_to}: HTTP {getattr(resp, 'status_code', None)}")
                cur_to = cur_from - datetime.timedelta(days=1)
                time.sleep(0.2)
            out[name] = [by_ts[k] for k in sorted(by_ts)]
            print(f"  fetched {name}: {len(out[name])} bars")
    return out


def load_candles(cache_path: str, start: datetime.date, end: datetime.date, refresh: bool) -> Dict[str, List[List[float]]]:
    if os.path.exists(cache_path) and not refresh:
        with open(cache_path) as f:
            return json.load(f)
    from core.config import settings

    token = getattr(settings, "UPSTOX_DATA_TOKEN", "")
    if not token:
        raise SystemExit(f"No candle cache at {cache_path} and UPSTOX_DATA_TOKEN is not set.")
    print(f"Fetching NIFTY + India VIX 1m candles {start}..{end} from Upstox V3 ...")
    data = fetch_upstox_history(start, end, token)
    os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
    with open(cache_path, "w") as f:
        json.dump(data, f, separators=(",", ":"))
    return data


def group_sessions(rows: List[List[float]]) -> Dict[str, List[Dict[str, Any]]]:
    by_day: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        ts = int(r[0])
        dt = datetime.datetime.fromtimestamp(ts, orb.IST)
        minute = (dt.hour * 60 + dt.minute) - (9 * 60 + 15)
        if 0 <= minute <= orb.SESSION_LAST_MINUTE:
            by_day[dt.date().isoformat()].append(
                {"timestamp": ts, "open": float(r[1]), "high": float(r[2]), "low": float(r[3]), "close": float(r[4])}
            )
    return {d: sorted(v, key=lambda b: b["timestamp"]) for d, v in by_day.items()}


def expiry_for(day: datetime.date, trading_days: List[datetime.date], td_set: set) -> datetime.date:
    cands = []
    for weekday, valid in ((3, lambda x: x < TUESDAY_EXPIRY_FROM), (1, lambda x: x >= TUESDAY_EXPIRY_FROM)):
        sched = day + datetime.timedelta(days=(weekday - day.weekday()) % 7)
        if valid(sched):
            cands.append(sched)
    sched = min(cands)
    if sched > trading_days[-1] or sched in td_set:
        return sched
    j = bisect.bisect_right(trading_days, sched) - 1
    exp = trading_days[j] if j >= 0 else sched
    return exp if exp >= day else day


def simulate_day(
    day_iso: str,
    day_candles: List[Dict[str, Any]],
    width_history: List[float],
    vix_at: Callable[[float], float],
    dte_start: float,
) -> Optional[Dict[str, Any]]:
    bars = orb.session_bars(day_candles, day_iso)
    if not bars:
        return None
    eod = orb.evaluate_narrow_orb(day_candles, day_iso, width_history, now_ts=bars[-1]["ts"] + 61.0)
    if not eod.get("side"):
        return None
    brk_bar = next(b for b in bars if orb.minute_to_hhmm(b["minute"]) == eod["breakout_time"])
    live = orb.evaluate_narrow_orb(day_candles, day_iso, width_history, now_ts=brk_bar["ts"] + 61.0)
    if not live.get("entry_signal"):
        raise AssertionError(f"{day_iso}: breakout at {eod['breakout_time']} was not live-triggerable: {live}")

    def dte(bar: Dict[str, Any]) -> float:
        return max(0.08, dte_start - bar["minute"] / 1440.0)

    side = live["side"]
    flag = "c" if side == "CALL" else "p"
    spot = brk_bar["close"]
    strike = orb.itm_strike(spot, side)
    vix_e = vix_at(brk_bar["ts"])
    entry_px = _bs_option_metrics(flag, spot, strike, dte(brk_bar), vix_e)[0] + SPREAD * 0.55 + (0.45 if vix_e < 20 else 0.85)
    stop = float(live["index_stop"])

    exit_bar, exit_spot, reason = bars[-1], bars[-1]["close"], "SESSION_END"
    for bar in bars:
        if bar["minute"] <= brk_bar["minute"]:
            continue
        worst = bar["low"] if side == "CALL" else bar["high"]
        opt_worst = _bs_option_metrics(flag, worst, strike, dte(bar), vix_at(bar["ts"]))[0]
        code = orb.exit_reason(
            side, stop, worst, orb.minute_to_hhmm(bar["minute"]) + ":30", option_ltp=opt_worst, entry_price=entry_px
        )
        if code == "ORB_INDEX_STOP":
            slip = -INDEX_STOP_SLIPPAGE_PTS if side == "CALL" else INDEX_STOP_SLIPPAGE_PTS
            exit_bar, exit_spot, reason = bar, stop + slip, code
            break
        if code == "ORB_DISASTER_STOP":
            exit_bar, exit_spot, reason = bar, worst, code
            break
        code = orb.exit_reason(side, stop, bar["close"], orb.minute_to_hhmm(bar["minute"] + 1) + ":00")
        if code:
            exit_bar, exit_spot, reason = bar, bar["close"], code
            break

    vix_x = vix_at(exit_bar["ts"])
    exit_mid = _bs_option_metrics(flag, exit_spot, strike, dte(exit_bar), vix_x)[0]
    exit_px = max(0.05, exit_mid - SPREAD * 0.45 - (0.55 if vix_x < 20 else 1.05))
    pnl = (exit_px - entry_px) * NIFTY_LOT - BROKERAGE_PER_TRADE
    return {
        "date": day_iso,
        "side": side,
        "entry_time": live["breakout_time"],
        "exit_time": orb.minute_to_hhmm(exit_bar["minute"]),
        "reason": reason,
        "or_width": live["or_width"],
        "width_threshold": live["width_threshold"],
        "strike": strike,
        "entry_px": round(entry_px, 2),
        "exit_px": round(exit_px, 2),
        "index_move": round((exit_spot - spot) * (1 if side == "CALL" else -1), 2),
        "pnl": round(pnl, 2),
    }


def summarize(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    pnls = [t["pnl"] for t in trades]
    n = len(pnls)
    if not n:
        return {"trades": 0}
    gains = sum(p for p in pnls if p > 0)
    losses = -sum(p for p in pnls if p <= 0)
    sd = statistics.stdev(pnls) if n > 1 else 0.0
    equity = peak = max_dd = 0.0
    for p in pnls:
        equity += p
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)
    halves: Dict[str, List[float]] = defaultdict(list)
    for t in trades:
        halves[f"{t['date'][:4]}H{1 if int(t['date'][5:7]) <= 6 else 2}"].append(t["pnl"])
    half_pf = {}
    for k, v in sorted(halves.items()):
        h_loss = -sum(p for p in v if p <= 0)
        half_pf[k] = round(sum(p for p in v if p > 0) / h_loss, 2) if h_loss else None
    return {
        "trades": n,
        "win_rate_pct": round(100.0 * sum(1 for p in pnls if p > 0) / n, 1),
        "profit_factor": round(gains / losses, 2) if losses else None,
        "net_inr": round(sum(pnls)),
        "expectancy_inr": round(sum(pnls) / n),
        "t_stat": round(statistics.mean(pnls) / (sd / math.sqrt(n)), 2) if sd > 0 else 0.0,
        "max_drawdown_inr": round(max_dd),
        "worst_trade_inr": round(min(pnls)),
        "index_stop_pct": round(100.0 * sum(1 for t in trades if t["reason"] == "ORB_INDEX_STOP") / n, 1),
        "avg_index_move_pts": round(statistics.mean(t["index_move"] for t in trades), 2),
        "profit_factor_by_half_year": half_pf,
    }


def run_backtest(data: Dict[str, List[List[float]]]) -> Dict[str, Any]:
    sessions = group_sessions(data["NIFTY50"])
    vix_rows = data.get("INDIAVIX") or []
    vix_ts = [int(r[0]) for r in vix_rows]
    vix_px = [float(r[4]) for r in vix_rows]

    def vix_at(ts: float) -> float:
        j = bisect.bisect_right(vix_ts, int(ts)) - 1
        return vix_px[j] if j >= 0 else FALLBACK_VIX

    trading_days = sorted(datetime.date.fromisoformat(d) for d, bars in sessions.items() if len(bars) >= MIN_SESSION_BARS)
    td_set = set(trading_days)
    widths: List[float] = []
    width_days: List[str] = []
    trades: List[Dict[str, Any]] = []
    history_checks = 0

    for idx, day in enumerate(trading_days):
        day_iso = day.isoformat()
        day_candles = sessions[day_iso]
        hist = widths[-orb.HISTORY_SESSIONS:]
        if idx % 25 == 0 and len(width_days) >= orb.HISTORY_SESSIONS:
            window = [b for d in width_days[-orb.HISTORY_SESSIONS:] for b in sessions[d]]
            assert orb.compute_or_width_history(window, day_iso)["widths"] == hist, f"Width history drift on {day_iso}"
            history_checks += 1

        exp = expiry_for(day, trading_days, td_set)
        n_td = sum(1 for td in trading_days if day < td <= exp) if exp > day else 0
        trade = simulate_day(day_iso, day_candles, hist, vix_at, DTE_BY_TRADING_DAYS.get(n_td, 5.5))
        if trade:
            trades.append(trade)

        rng = orb.opening_range(orb.session_bars(day_candles, day_iso))
        if rng and rng["width"] > 0:
            widths.append(round(rng["width"], 2))
            width_days.append(day_iso)

    report: Dict[str, Any] = {
        "sessions": len(trading_days),
        "first_session": trading_days[0].isoformat() if trading_days else None,
        "last_session": trading_days[-1].isoformat() if trading_days else None,
        "history_self_checks": history_checks,
        "periods": {},
    }
    for name, lo, hi in PERIODS:
        p_trades = [t for t in trades if lo <= t["date"] <= hi]
        if p_trades:
            report["periods"][name] = {"range": [lo, min(hi, report["last_session"])], **summarize(p_trades)}
    report["all_periods"] = summarize(trades)
    report["trades"] = trades
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description="Backtest the NARROW_ORB_TREND_DAY playbook on real NIFTY candles.")
    ap.add_argument("--cache", default=DEFAULT_CACHE, help="Candle cache JSON ({'NIFTY50': [[ts,o,h,l,c],...], 'INDIAVIX': [...]})")
    ap.add_argument("--start", default="2022-01-01")
    ap.add_argument("--end", default=(datetime.date.today() - datetime.timedelta(days=1)).isoformat())
    ap.add_argument("--refresh", action="store_true", help="Refetch candles from Upstox even when a cache exists")
    ap.add_argument("--json-out", default="", help="Write the full report (including every trade) to this path")
    args = ap.parse_args()

    data = load_candles(args.cache, datetime.date.fromisoformat(args.start), datetime.date.fromisoformat(args.end), args.refresh)
    t0 = time.perf_counter()
    report = run_backtest(data)
    print(
        f"\nNARROW_ORB_TREND_DAY backtest: {report['sessions']} sessions {report['first_session']}..{report['last_session']} "
        f"({report['history_self_checks']} width-history self-checks, {time.perf_counter() - t0:.1f}s)"
    )
    header = f"{'period':<20}{'trades':>7}{'WR%':>7}{'PF':>6}{'net ₹':>11}{'exp ₹':>8}{'t':>7}{'maxDD ₹':>10}{'worst ₹':>10}{'stop%':>7}"
    print(header)
    rows = list(report["periods"].items()) + [("all", report["all_periods"])]
    for name, s in rows:
        if not s.get("trades"):
            continue
        print(
            f"{name:<20}{s['trades']:>7}{s['win_rate_pct']:>7}{s['profit_factor'] or 0:>6}{s['net_inr']:>11,}"
            f"{s['expectancy_inr']:>8,}{s['t_stat']:>7}{s['max_drawdown_inr']:>10,}{s['worst_trade_inr']:>10,}{s['index_stop_pct']:>7}"
        )
    print("\nProfit factor by half-year:")
    print("  " + "  ".join(f"{k}:{v}" for k, v in report["all_periods"].get("profit_factor_by_half_year", {}).items()))
    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump(report, f, indent=2)
        print(f"\nFull report written to {args.json_out}")


if __name__ == "__main__":
    main()
