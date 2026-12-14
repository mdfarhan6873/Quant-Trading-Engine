"""
Real-market historical NSE 1-minute production replay (Dec 8-11, Nov-Dec 2026, & Full 2024-2026 OOS).

Replays real cached Upstox V3 1-minute OHLC bars using our exact production QuantAlpha +
RiskManager structural index-stop & Spot Chandelier stack with initial capital ₹50,000.

Usage:
  python scripts/replay_production_days.py --fetch
  python scripts/replay_production_days.py --start 2026-12-08 --end 2026-12-11
  python scripts/replay_production_days.py --start 2026-11-01 --end 2026-12-11
  python scripts/replay_production_days.py --full-history
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import sys
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Dict, List
from urllib.parse import quote

import pytz

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts.world_market_stress_simulator import (
    NIFTY_LOT,
    _bs_option_metrics,
    _build_bar_state_dict,
    _passes_risk_entry_gates,
)
from strategy_engine.llm_client import LLMClient
from strategy_engine.market_profile import compute_volume_profile, evaluate_macro_event_embargo
from strategy_engine.quant_alpha import evaluate_quant_alpha
from strategy_engine.risk_manager import RiskManager
from strategy_engine.state_builder import (
    compute_32_factor_audit,
    compute_institutional_quant_intel,
    compute_short_term_technicals,
    get_market_session_context,
)

IST = pytz.timezone("Asia/Kolkata")
DEC_CACHE = os.path.join("data_db", "backtest_cache", "dec_2026_1m.json")
FULL_CACHE = os.path.join("data_db", "backtest_cache", "nifty_vix_1m.json")


def fetch_dec_candles(start_iso: str = "2026-11-01", end_iso: str = "2026-12-12") -> Dict[str, List[List[float]]]:
    import httpx
    from core.config import settings

    token = getattr(settings, "UPSTOX_DATA_TOKEN", "") or getattr(settings, "UPSTOX_ANALYTICS_TOKEN", "")
    if not token:
        raise RuntimeError("UPSTOX_DATA_TOKEN not configured in .env")

    keys = {
        "NIFTY50": "NSE_INDEX|Nifty 50",
        "BANKNIFTY": "NSE_INDEX|Nifty Bank",
        "INDIAVIX": "NSE_INDEX|India VIX",
    }
    headers = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    out: Dict[str, List[List[float]]] = {}
    start_d = datetime.date.fromisoformat(start_iso)
    end_d = datetime.date.fromisoformat(end_iso)

    with httpx.Client(timeout=30.0) as client:
        for name, key in keys.items():
            by_ts: Dict[int, List[float]] = {}
            cur_to = end_d
            while cur_to >= start_d:
                cur_from = max(start_d, cur_to - datetime.timedelta(days=25))
                url = (
                    f"https://api.upstox.com/v3/historical-candle/{quote(key, safe='')}"
                    f"/minutes/1/{cur_to.isoformat()}/{cur_from.isoformat()}"
                )
                resp = client.get(url, headers=headers)
                if resp.status_code == 200:
                    for c in resp.json().get("data", {}).get("candles", []):
                        if len(c) >= 5 and c[4] is not None:
                            ts = int(datetime.datetime.fromisoformat(str(c[0])).timestamp())
                            vol = int(c[5]) if len(c) > 5 and c[5] is not None else 0
                            by_ts[ts] = [ts, float(c[1]), float(c[2]), float(c[3]), float(c[4]), vol]
                cur_to = cur_from - datetime.timedelta(days=1)
                time.sleep(0.15)
            out[name] = [by_ts[k] for k in sorted(by_ts)]
    os.makedirs(os.path.dirname(DEC_CACHE), exist_ok=True)
    with open(DEC_CACHE, "w", encoding="utf-8") as f:
        json.dump(out, f)
    return out


def _group_by_day(rows: List[List[float]]) -> Dict[str, List[Dict[str, Any]]]:
    by_day: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        ts = int(r[0])
        d_iso = datetime.datetime.fromtimestamp(ts, IST).date().isoformat()
        v = int(r[5]) if len(r) > 5 and r[5] else max(12000, int(14000 + abs(float(r[4]) - float(r[1])) * 650))
        by_day[d_iso].append({
            "timestamp": ts,
            "open": float(r[1]),
            "high": float(r[2]),
            "low": float(r[3]),
            "close": float(r[4]),
            "volume": v,
        })
    return by_day


def _replay_one_session(task) -> Dict[str, Any]:
    d_iso, bars, bn_bars, p_close, pdh, pdl, bn_p_close, v_slice = task
    llm_guard = LLMClient()
    llm_guard.min_confidence = 90

    wd = datetime.date.fromisoformat(d_iso).weekday()
    if d_iso >= "2025-09-01":
        dte_start = {1: 0.35, 2: 4.5, 3: 3.5, 4: 2.5, 0: 1.3}.get(wd, 2.5)
    else:
        dte_start = {3: 0.35, 4: 4.5, 0: 3.5, 1: 2.5, 2: 1.3}.get(wd, 2.5)

    vwap_pv, vwap_v, cvd_acc = 0.0, 0, 0
    vwaps, meta, dcvd_hist = [], [], []
    base_vix = v_slice[-1][1] if v_slice else 15.0
    bn_vwaps, bn_pv, bn_v = [], 0.0, 0
    for bb in (bn_bars or []):
        bv = max(6000, int(bb.get("volume") or 8000))
        bn_pv += bb["close"] * bv
        bn_v += bv
        bn_vwaps.append(bn_pv / max(1, bn_v))

    v_idx = 0
    for idx_b, b in enumerate(bars):
        px, op, hi, lo, vol = b["close"], b["open"], b["high"], b["low"], int(b["volume"])
        vwap_pv += px * vol
        vwap_v += vol
        vwaps.append(vwap_pv / max(1, vwap_v))
        clv = (((px - lo) - (hi - px)) / max(1.0, hi - lo))
        prev3 = bars[max(0, idx_b - 3)]["close"]
        dcvd = int(max(-9000, min(9000, (clv * 4200.0) + ((px - op) * 420.0) + ((px - prev3) * 140.0))))
        dcvd_hist.append(dcvd)
        cvd_acc += dcvd
        while v_idx + 1 < len(v_slice) and v_slice[v_idx + 1][0] <= b["timestamp"]:
            v_idx += 1
        v_now = v_slice[v_idx][1] if v_slice else base_vix
        bn_chg = (
            round(((bn_bars[idx_b]["close"] - bn_p_close) / max(1.0, bn_p_close)) * 100.0, 2)
            if (bn_bars and idx_b < len(bn_bars) and bn_p_close > 0)
            else 0.0
        )
        meta.append({
            "vix": round(v_now, 2),
            "vix_chg_pct": round(((v_now - base_vix) / max(1.0, base_vix)) * 100.0, 2),
            "dte": max(0.08, dte_start - idx_b / 1440.0),
            "dcvd": dcvd,
            "dcvd_3m": sum(dcvd_hist[-3:]),
            "cvd": cvd_acc,
            "fut_prem": round(35.0 + (px - op) * 3.0, 2),
            "day_chg_pct": round(((px - p_close) / max(1.0, p_close)) * 100.0, 2),
            "bn_chg_pct": bn_chg,
            "spread": 1.4,
            "stale": False,
        })

    sess = {
        "scenario": f"REAL_NSE_{d_iso}",
        "session_date": d_iso,
        "seed": abs(hash(d_iso)) % 10000,
        "base_spot": bars[0]["open"],
        "prev_close": p_close,
        "pdh": pdh,
        "pdl": pdl,
        "bars": bars,
        "vwap_series": vwaps,
        "bn_bars": bn_bars if (bn_bars and len(bn_bars) == len(bars)) else None,
        "bn_vwap_series": bn_vwaps if (bn_bars and len(bn_bars) == len(bars)) else None,
        "bn_prev_close": bn_p_close,
        "meta": meta,
    }

    trades: List[Dict[str, Any]] = []
    open_pos = None
    daily_trades = 0
    daily_pnl = 0.0
    consec_losses = 0
    halted = False
    cooldown_bar = -1
    last_checked_5m = -1

    for i in range(18, len(bars)):
        bar = bars[i]
        m = meta[i]
        spot = bar["close"]
        vwap = vwaps[i]
        dte_now = m["dte"]
        vix_now = m["vix"]
        bar_dt = datetime.datetime.fromtimestamp(int(bar["timestamp"]), IST)
        hhmm = bar_dt.strftime("%H:%M")

        is_5m_close = ((i + 1) % 5 == 0)
        if not is_5m_close and open_pos is None:
            continue

        session_ctx = get_market_session_context(bar_dt)
        st_live = compute_short_term_technicals(
            bars[: i + 1],
            spot=spot,
            vwap=vwap,
            pdh=pdh,
            pdl=pdl,
            prev_close=p_close,
            vix_ltp=vix_now,
            is_open=True,
            session_date=d_iso,
        )

        if open_pos is not None:
            bh = i - open_pos["entry_bar"]
            flag = "c" if open_pos["side"] == "CALL" else "p"
            cur_mid, _, _, _, _ = _bs_option_metrics(flag, spot, open_pos["strike"], dte_now, vix_now)
            cur_bid = max(1.0, round(cur_mid - m["spread"] * 0.45, 2))
            ep = open_pos["entry_opt"]
            slip = 0.55 if vix_now < 20.0 else 1.05

            open_pos["hi_spot"] = max(open_pos["hi_spot"], bar["high"])
            open_pos["lo_spot"] = min(open_pos["lo_spot"], bar["low"])
            e_atr = max(8.0, float(open_pos["entry_atr"]))

            exr = None
            exp = cur_bid
            if bh >= 1 and cur_bid <= ep * 0.78:
                exr = "OPT_DISASTER_22"
                exp = max(1.0, round(cur_bid - slip, 2))
            elif hhmm >= "15:10":
                exr = "TIME_EXIT_1510"
                exp = max(1.0, round(cur_bid - 0.4, 2))
            elif is_5m_close and open_pos["struct_stop"] > 0:
                # Completed 5-minute Structural Index Stop + +2.8 ATR Index BE Rail + Spot Chandelier (+4.0 ATR / 1.6 ATR width)
                if open_pos["side"] == "CALL":
                    if (open_pos["hi_spot"] - open_pos["entry_spot"]) >= (e_atr * 2.8):
                        open_pos["struct_stop"] = max(open_pos["struct_stop"], round(open_pos["entry_spot"] + 2.0, 2))
                    if (open_pos["hi_spot"] - open_pos["entry_spot"]) >= (e_atr * 4.0):
                        open_pos["struct_stop"] = max(open_pos["struct_stop"], round(open_pos["hi_spot"] - (e_atr * 1.6), 2))
                    if spot < open_pos["struct_stop"]:
                        exr = "CHANDELIER" if open_pos["struct_stop"] > open_pos["orig_stop"] else "STRUCT_IDX_STOP"
                        exp = max(1.0, round(cur_bid - slip, 2))
                else:
                    if (open_pos["entry_spot"] - open_pos["lo_spot"]) >= (e_atr * 2.8):
                        open_pos["struct_stop"] = min(open_pos["struct_stop"], round(open_pos["entry_spot"] - 2.0, 2))
                    if (open_pos["entry_spot"] - open_pos["lo_spot"]) >= (e_atr * 4.0):
                        open_pos["struct_stop"] = min(open_pos["struct_stop"], round(open_pos["lo_spot"] + (e_atr * 1.6), 2))
                    if spot > open_pos["struct_stop"]:
                        exr = "CHANDELIER" if open_pos["struct_stop"] < open_pos["orig_stop"] else "STRUCT_IDX_STOP"
                        exp = max(1.0, round(cur_bid - slip, 2))

            if exr:
                pnl = round((exp - ep) * NIFTY_LOT - 120.0, 2)
                trades.append({
                    "date": d_iso,
                    "side": open_pos["side"],
                    "symbol": open_pos["symbol"],
                    "t_in": open_pos["t_in"],
                    "t_out": hhmm,
                    "hold_m": bh,
                    "ep": ep,
                    "xp": exp,
                    "exit_reason": exr,
                    "playbook": open_pos["pb"],
                    "net_pnl_inr": pnl,
                })
                daily_pnl += pnl
                consec_losses = (consec_losses + 1) if pnl <= 0 else 0
                cooldown_bar = i + (30 if consec_losses >= 3 else (10 if pnl <= 0 else 5))
                if daily_pnl <= -5000.0 or consec_losses >= 5 or (consec_losses >= 3 and daily_pnl <= -3250.0):
                    halted = True
                open_pos = None
            continue

        if (
            not is_5m_close
            or halted
            or daily_trades >= 2
            or i < cooldown_bar
            or hhmm < "09:45"
            or hhmm > "13:50"
            or ("11:10" <= hhmm <= "11:55")
            or not session_ctx["new_entries_allowed"]
        ):
            continue

        cur_5m_bucket = i // 5
        if cur_5m_bucket == last_checked_5m:
            continue
        last_checked_5m = cur_5m_bucket

        bn_st = (
            compute_short_term_technicals(
                bn_bars[max(0, i - 140) : i + 1],
                spot=bn_bars[i]["close"],
                vwap=bn_vwaps[i],
                prev_close=bn_p_close,
                vix_ltp=vix_now,
                is_open=True,
                session_date=d_iso,
            )
            if (bn_bars and i < len(bn_bars))
            else None
        )
        atm = int(round(spot / 50.0)) * 50
        chain = {}
        for off in (-150, -100, -50, 0, 50, 100, 150):
            ks = atm + off
            cl, cd, _, _, _ = _bs_option_metrics("c", spot, ks, dte_now, vix_now)
            pl, pd_, _, _, _ = _bs_option_metrics("p", spot, ks, dte_now, vix_now + 0.6)
            chain[f"{ks}CE"] = {"ltp": cl, "oi": 1200000, "delta_oi": 60000, "delta": cd, "bid": max(1.0, cl - 0.6), "ask": cl + 0.8}
            chain[f"{ks}PE"] = {"ltp": pl, "oi": 1200000, "delta_oi": 60000, "delta": pd_, "bid": max(1.0, pl - 0.6), "ask": pl + 0.8}

        sd = _build_bar_state_dict(
            sess,
            i,
            st_live,
            chain,
            -32e9 if spot > vwap else 12e9,
            spot,
            1.0,
            session_ctx,
            bn_st=bn_st,
            bn_spot_val=bn_bars[i]["close"] if bn_bars else 0,
            bn_vwap_val=bn_vwaps[i] if bn_vwaps else 0,
        )
        sd["indices"]["NIFTY50"]["volume_profile"] = compute_volume_profile(bars[max(0, i - 180) : i + 1], spot=spot, session_date=d_iso)
        sd["macro_embargo"] = evaluate_macro_event_embargo(now_ist=bar_dt, candles=bars[max(0, i - 25) : i + 1], atr_5m_pts=st_live.get("atr_5m_pts"))
        sd["quant_intel"] = compute_institutional_quant_intel(sd)
        qsig = evaluate_quant_alpha(sd, "NIFTY50")
        sd["quant_signal"] = qsig
        if qsig["recommended_action"] not in ("ENTER_CALL", "ENTER_PUT"):
            continue
        if qsig["playbook"] not in ("TREND_PULLBACK_TO_VALUE", "SQUEEZE_WRITER_UNWIND", "CONSOLIDATION_EXPANSION_BREAKOUT", "FAILED_AUCTION_REVERSAL"):
            continue

        side = "CALL" if qsig["recommended_action"] == "ENTER_CALL" else "PUT"
        symbol = RiskManager.select_optimal_itm_symbol(spot, "CE" if side == "CALL" else "PE", chain=chain, idx_key="NIFTY")
        strike = int(symbol.split(":")[-1][:-2])
        dec = {
            "action": qsig["recommended_action"],
            "confidence": qsig["signal_confidence"],
            "entry_confidence": qsig["signal_confidence"],
            "lots": 1,
            "setup": qsig["playbook"],
            "symbol": symbol,
        }
        aud = compute_32_factor_audit(sd)
        val = llm_guard._enforce_contract1(dec, session_ctx=session_ctx, server_factor_audit=aud, has_open_position=False)
        if not val["risk_controls"]["execution_authorized"]:
            continue
        q_pick = chain.get(symbol.split(":")[-1]) or {"bid": 100.0, "ask": 101.4}
        veto = _passes_risk_entry_gates(
            val,
            st_live,
            sd["quant_intel"],
            sd["orderflow"],
            float(q_pick.get("bid") or 100.0),
            float(q_pick.get("ask") or 101.4),
            1.0,
            dte_now,
            str(st_live.get("orb_state") or ""),
            m["vix_chg_pct"],
            vix_now,
            qsig=qsig,
        )
        if veto:
            continue

        em, _, _, _, _ = _bs_option_metrics("c" if side == "CALL" else "p", spot, strike, dte_now, vix_now)
        entry_px = round(em + 1.25, 2)
        if entry_px <= 35.0:
            continue
        s_stop = float(qsig.get("suggested_index_stop") or (spot - 25.0 if side == "CALL" else spot + 25.0))
        open_pos = {
            "side": side,
            "strike": strike,
            "symbol": symbol,
            "entry_bar": i,
            "entry_spot": spot,
            "entry_opt": entry_px,
            "entry_atr": float(st_live.get("atr_5m_pts") or 20.0),
            "struct_stop": s_stop,
            "orig_stop": s_stop,
            "hi_spot": bar["high"],
            "lo_spot": bar["low"],
            "t_in": hhmm,
            "pb": qsig["playbook"],
        }
        daily_trades += 1

    return {
        "date": d_iso,
        "open": bars[0]["open"],
        "close": bars[-1]["close"],
        "high": max(b["high"] for b in bars),
        "low": min(b["low"] for b in bars),
        "trades": trades,
    }


def run_replay(cache_path: str, start_date: str, end_date: str, initial_capital: float = 50000.0, verbose: bool = True) -> Dict[str, Any]:
    raw = json.load(open(cache_path, encoding="utf-8"))
    n_by_day = _group_by_day(raw.get("NIFTY50") or [])
    bn_by_day = _group_by_day(raw.get("BANKNIFTY") or [])
    v_r = [(int(r[0]), float(r[4])) for r in (raw.get("INDIAVIX") or [])]

    all_days = sorted(d for d, b in n_by_day.items() if len(b) >= 60)
    target_days = [d for d in all_days if start_date <= d <= end_date]
    if not target_days:
        print(f"No cached days in {start_date}..{end_date}")
        return {"days": 0}

    tasks = []
    for d_iso in target_days:
        bars = n_by_day[d_iso][:365]
        idx = all_days.index(d_iso)
        pd = all_days[idx - 1] if idx > 0 else d_iso
        pb = n_by_day[pd]
        p_close, pdh, pdl = pb[-1]["close"], max(b["high"] for b in pb), min(b["low"] for b in pb)
        bn_bars, bn_p_close = [], 0.0
        if bn_by_day and d_iso in bn_by_day:
            bmap = {b["timestamp"]: b for b in bn_by_day[d_iso]}
            last = None
            for nb in bars:
                bb = bmap.get(nb["timestamp"]) or last
                if bb:
                    last = bb
                    bn_bars.append({**bb, "volume": max(6000, int(bb.get("volume") or 8000))})
            bn_p_bars = bn_by_day.get(pd) or []
            bn_p_close = bn_p_bars[-1]["close"] if bn_p_bars else 0.0
        t0, t1 = bars[0]["timestamp"] - 7200, bars[-1]["timestamp"]
        v_slice = [x for x in v_r if t0 <= x[0] <= t1] or [(0, 15.0)]
        tasks.append((d_iso, bars, bn_bars, p_close, pdh, pdl, bn_p_close, v_slice))

    print("=" * 86)
    print(f"  REAL NSE 1-MIN REPLAY: {target_days[0]} .. {target_days[-1]} ({len(target_days)} sessions)")
    print(f"  Initial Capital: Rs {initial_capital:,.2f} | Paper Fee Model: Rs 120/RT + Spread/Slippage")
    print("=" * 86)

    with ProcessPoolExecutor(max_workers=min(10, len(tasks))) as ex:
        day_outs = list(ex.map(_replay_one_session, tasks))

    capital = float(initial_capital)
    eq_peak = capital
    max_dd = 0.0
    all_trades: List[Dict[str, Any]] = []
    for d_out in day_outs:
        trs = d_out["trades"]
        day_net = 0.0
        for t in trs:
            day_net += t["net_pnl_inr"]
            capital = round(capital + t["net_pnl_inr"], 2)
            eq_peak = max(eq_peak, capital)
            max_dd = max(max_dd, eq_peak - capital)
            all_trades.append(t)
        if verbose or trs:
            print(
                f"  [{d_out['date']}] NIFTY {d_out['open']:.1f}->{d_out['close']:.1f} "
                f"(H={d_out['high']:.1f} L={d_out['low']:.1f}) | Trades={len(trs)} | "
                f"Day Net=Rs {day_net:+,.2f} | Fund=Rs {capital:,.2f}"
            )
            for t in trs:
                print(
                    f"      {t['side']:<4} {t['symbol']:<18} {t['t_in']}->{t['t_out']} ({t['hold_m']}m) "
                    f"Px {t['ep']:.1f}->{t['xp']:.1f} | {t['exit_reason']:<15} | Net=Rs {t['net_pnl_inr']:+,.2f}"
                )

    n = len(all_trades)
    wins = [t for t in all_trades if t["net_pnl_inr"] > 0]
    losses = [t for t in all_trades if t["net_pnl_inr"] <= 0]
    gw = sum(t["net_pnl_inr"] for t in wins)
    gl = abs(sum(t["net_pnl_inr"] for t in losses))
    pf = round((gw / gl) if gl > 0 else (99.0 if gw > 0 else 0.0), 2)
    wr = round((len(wins) / n * 100.0) if n else 0.0, 2)
    net_total = round(capital - initial_capital, 2)
    print("-" * 86)
    print(f"  SUMMARY ({target_days[0]}..{target_days[-1]}): Trades={n} ({len(wins)}W/{len(losses)}L) | WinRate={wr}% | PF={pf}x")
    print(f"  Start Fund: Rs {initial_capital:,.2f} -> End Fund: Rs {capital:,.2f} (Net: Rs {net_total:+,.2f}, MaxDD: Rs {max_dd:,.2f})")
    print("=" * 86)
    return {
        "days": len(day_outs),
        "trades": n,
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": wr,
        "profit_factor": pf,
        "start_fund": initial_capital,
        "end_fund": capital,
        "net_pnl": net_total,
        "max_dd": round(max_dd, 2),
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--fetch", action="store_true")
    p.add_argument("--start", default="2026-12-08")
    p.add_argument("--end", default="2026-12-11")
    p.add_argument("--fund", type=float, default=50000.0)
    p.add_argument("--full-history", action="store_true")
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args()
    if args.fetch:
        fetch_dec_candles("2026-11-01", "2026-12-12")
    if args.full_history:
        run_replay(FULL_CACHE, "2024-01-01", "2026-10-31", args.fund, verbose=False)
        run_replay(DEC_CACHE, "2026-11-01", "2026-12-11", args.fund, verbose=True)
    else:
        cache_p = DEC_CACHE if args.start >= "2026-11-01" and os.path.exists(DEC_CACHE) else FULL_CACHE
        run_replay(cache_p, args.start, args.end, args.fund, verbose=not args.quiet)
