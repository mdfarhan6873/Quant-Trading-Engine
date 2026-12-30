import asyncio
from datetime import datetime
import hmac
import json
import logging
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import pytz
import uvicorn

IST = pytz.timezone("Asia/Kolkata")

from core.config import settings
import core.database as db_module
from core.database import get_setting, resolve_trading_mode, set_setting
from core.health_monitor import wait_for_initial_feeds
from core.logger import configure_root_logging
from core.redis_client import redis_db
from strategy_engine.state_builder import (
    build_closed_session_fallback_decision,
    get_market_session_context,
    is_decision_stale_for_session,
)
from data_ingestion.daily_node import DailyDataNode
from data_ingestion.greeks_engine import GreeksEngine
from data_ingestion.groww_feed_node import GrowwFeedNode
from data_ingestion.live_market_poller import LiveMarketPoller
from data_ingestion.macro_node import MacroDataNode
from data_ingestion.orderflow_engine import OrderflowEngine
from data_ingestion.primary_node import PrimaryDataNode
from strategy_engine.brain import StrategyBrain


class ModeUpdate(BaseModel):
    mode: str


class PaperFundsUpdate(BaseModel):
    funds: float


class ClosePositionRequest(BaseModel):
    symbol: Optional[str] = None


class PositionTargetsUpdate(BaseModel):
    symbol: str = ""
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None
    trailing_offset: Optional[float] = None
    structural_index_stop: Optional[float] = None
    reset_auto: bool = False


configure_root_logging(logging.INFO)
logger = logging.getLogger("API")

# Global backend engine instances
daily_node = DailyDataNode()
orderflow_engine = OrderflowEngine()
greeks_engine = GreeksEngine()
live_poller = LiveMarketPoller(greeks_engine=greeks_engine)
primary_node = PrimaryDataNode()
groww_feed_node = GrowwFeedNode()
macro_node = MacroDataNode()
settings.TRADING_MODE = resolve_trading_mode(settings.TRADING_MODE)
ai_brain = StrategyBrain(mode=settings.TRADING_MODE)

_brain_task: Optional[asyncio.Task] = None
_ws_state_lock = asyncio.Lock()
_brain_lifecycle_lock = asyncio.Lock()


async def _ensure_brain_started() -> None:
    """Starts the AI Brain loop under a lock so duplicate tasks cannot be spawned."""
    global _brain_task
    async with _brain_lifecycle_lock:
        if _brain_task is None or _brain_task.done():
            _brain_task = asyncio.create_task(ai_brain.start())


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("=" * 60)
    logger.info("BOOTING AI SCALPING ENGINE & REAL-TIME FASTAPI SERVER")
    logger.info("=" * 60)

    try:
        await asyncio.wait_for(redis_db.connect(), timeout=5.0)
        logger.info("✓ Docker Redis In-Memory Store: ONLINE")
    except Exception as e:
        logger.warning(f"⚠️ Docker Redis unavailable ({e}). Using In-Memory Store Failover.")

    # Boot ALL live ingestion, computation, and AI nodes unconditionally
    # (redis_db seamlessly handles Docker Redis when online OR memory shim when offline)
    logger.info("Starting Real-Time Data Nodes (NSE + Groww + Yahoo + Upstox + Orderflow + Greeks)...")
    bg_tasks = [
        asyncio.create_task(daily_node.run()),
        asyncio.create_task(live_poller.run()),
        asyncio.create_task(macro_node.run()),
        asyncio.create_task(orderflow_engine.run()),
        asyncio.create_task(greeks_engine.run()),
        asyncio.create_task(primary_node.run()),
        asyncio.create_task(groww_feed_node.run()),
    ]

    # Wait briefly for initial spot/macro/option feeds so first WS frame & AI briefing have complete data
    await wait_for_initial_feeds()

    logger.info("Starting Strategy Engine (AI Brain)...")
    await _ensure_brain_started()

    yield

    logger.info("Shutting down AI Trading Engine...")
    try:
        await daily_node.stop()
        await live_poller.stop()
        await macro_node.stop()
        await primary_node.stop()
        await groww_feed_node.stop()
        await ai_brain.stop()
        orderflow_engine.is_running = False
        greeks_engine.is_running = False
        for t in bg_tasks:
            t.cancel()
        if _brain_task and not _brain_task.done():
            _brain_task.cancel()
        await redis_db.close()
    except Exception:
        pass


app = FastAPI(lifespan=lifespan, title="AI Trading Engine API")

_raw_cors = str(getattr(settings, "CORS_ALLOW_ORIGINS", "*") or "*").strip()
_cors_origins = [o.strip() for o in _raw_cors.split(",") if o.strip()] or ["*"]
_allow_creds = "*" not in _cors_origins

app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=_allow_creds,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _has_groww_credentials() -> bool:
    """Checks whether any supported Groww Trade API credential set is configured."""
    return bool(
        getattr(settings, "GROWW_API_KEY", "")
        or getattr(settings, "GROWW_ACCESS_TOKEN", "")
        or (getattr(settings, "GROWW_TOTP_TOKEN", "") and getattr(settings, "GROWW_TOTP_SECRET", ""))
    )


async def _require_api_auth(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")) -> None:
    """Enforces optional X-API-Key protection on mutating routes when API_AUTH_TOKEN is configured."""
    expected = str(getattr(settings, "API_AUTH_TOKEN", "") or "").strip()
    if not expected:
        return
    if not x_api_key or not hmac.compare_digest(x_api_key.strip(), expected):
        raise HTTPException(status_code=401, detail="Unauthorized: invalid or missing X-API-Key")


@app.get("/healthz")
async def health_ping():
    """Lightweight unauthenticated liveness check for AWS Lightsail / Caddy / Load Balancers."""
    return {
        "status": "ok",
        "mode": getattr(ai_brain.risk_manager, "mode", settings.TRADING_MODE),
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: Optional[str] = Query(default=None)):
    """
    Streams authentic live market data across all 32 dimensions, portfolio state,
    and AI decision contracts to the frontend Dashboard every 1 second.
    """
    expected = str(getattr(settings, "API_AUTH_TOKEN", "") or "").strip()
    if expected:
        provided = (token or websocket.headers.get("x-api-key") or "").strip()
        if not provided or not hmac.compare_digest(provided, expected):
            await websocket.close(code=1008)
            return
    await websocket.accept()
    logger.info("Dashboard WebSocket client connected.")

    try:
        while True:
            full_state = {}
            positions = {}
            exec_state = {}
            last_signal = {}
            decision_latest = {}

            try:
                full_state_raw = await asyncio.wait_for(redis_db.redis.get("FULL_MARKET_STATE"), timeout=0.8)
                if full_state_raw:
                    full_state = json.loads(full_state_raw)

                active_mode = getattr(ai_brain.risk_manager, "mode", settings.TRADING_MODE)
                pos_key = f"{active_mode}_POSITIONS"
                positions = await asyncio.wait_for(redis_db.get_json(pos_key), timeout=0.5) or {}
                exec_state = await asyncio.wait_for(redis_db.get_json("EXECUTION:STATE:LATEST"), timeout=0.5) or {}
                last_signal = await asyncio.wait_for(redis_db.get_json("LATEST_AI_SIGNAL"), timeout=0.5) or {}
                decision_latest = await asyncio.wait_for(redis_db.get_json("DECISION:LATEST"), timeout=0.5) or last_signal
            except Exception:
                pass

            raw_funds = get_setting("PAPER_FUNDS", str(getattr(settings, "MAX_CAPITAL", 50000)))
            try:
                paper_funds_val = round(float(raw_funds), 2)
            except Exception:
                paper_funds_val = float(getattr(settings, "MAX_CAPITAL", 50000))

            # Build or refresh real live state when missing or session-mismatched (e.g., cached Friday session on weekend)
            live_session = get_market_session_context()
            state_stale = (
                not full_state
                or not full_state.get("indices", {}).get("NIFTY50", {}).get("ltp")
                or full_state.get("market_date") != live_session.get("trade_date")
                or full_state.get("market_session") != live_session.get("market_session")
            )
            if state_stale:
                async with _ws_state_lock:
                    cached_raw = await asyncio.wait_for(redis_db.redis.get("FULL_MARKET_STATE"), timeout=0.5)
                    if cached_raw:
                        cached_state = json.loads(cached_raw)
                        if (
                            cached_state.get("indices", {}).get("NIFTY50", {}).get("ltp")
                            and cached_state.get("market_date") == live_session.get("trade_date")
                            and cached_state.get("market_session") == live_session.get("market_session")
                        ):
                            full_state = cached_state
                            state_stale = False
                    if state_stale:
                        fresh_state = await ai_brain.state_builder.build_market_state_dict()
                        if fresh_state and fresh_state.get("indices", {}).get("NIFTY50", {}).get("ltp"):
                            full_state = fresh_state
                            await redis_db.set_json("FULL_MARKET_STATE", full_state)
                        elif full_state:
                            full_state["is_market_open"] = live_session.get("is_market_open")
                            full_state["market_session"] = live_session.get("market_session")
                            full_state["market_date"] = live_session.get("trade_date")
                            full_state["day_of_week"] = live_session.get("day_of_week")
                            full_state["session_context"] = live_session

            has_open_pos = any(abs(int(p.get("net_qty", p.get("qty", 0)) or 0)) > 0 for p in positions.values())
            if not decision_latest or is_decision_stale_for_session(decision_latest, live_session, has_open_positions=has_open_pos):
                if not live_session.get("is_market_open"):
                    decision_latest = build_closed_session_fallback_decision(full_state or {}, exec_state)
                else:
                    n_ltp = full_state.get("indices", {}).get("NIFTY50", {}).get("ltp", 0.0)
                    v_ltp = full_state.get("indices", {}).get("INDIAVIX", {}).get("ltp", 0.0)
                    min_conf = max(90, int(getattr(ai_brain.llm_client, "min_confidence", 90) or 90))
                    decision_latest = {
                        "decision_id": "DEC_LIVE_MONITORING",
                        "timestamp": live_session.get("ist_datetime"),
                        "trade_date": live_session.get("trade_date"),
                        "day_of_week": live_session.get("day_of_week"),
                        "market_session": live_session.get("market_session"),
                        "action": "OBSERVE",
                        "direction": "NEUTRAL",
                        "setup": "PATIENCE_PROTOCOL",
                        "symbol": "",
                        "lots": 0,
                        "confidence": 0,
                        "direction_confidence": 0,
                        "setup_confidence": 0,
                        "entry_confidence": 0,
                        "reason": (
                            f"Live telemetry synchronized (NIFTY: ₹{n_ltp:,.2f}, India VIX: {v_ltp:.2f}, Session: {live_session.get('market_session')}). "
                            f"Awaiting >= {min_conf}% multi-factor alignment before entry."
                        ),
                        "factor_audit": full_state.get("factor_scorecard"),
                        "risk_controls": {
                            "execution_authorized": False,
                            "max_lots_permitted": 0,
                            "min_confidence_required": min_conf,
                            "market_session": live_session.get("market_session"),
                            "block_reasons": [],
                        },
                    }
                last_signal = decision_latest

            payload = {
                "market_state": full_state,
                "positions": positions,
                "last_signal": last_signal,
                "last_decision": decision_latest,
                "status": "ONLINE" if full_state.get("indices", {}).get("NIFTY50", {}).get("ltp") else "WARMING_UP",
                "trading_mode": getattr(ai_brain.risk_manager, "mode", "PAPER"),
                "paper_funds": paper_funds_val,
                "execution_state": exec_state,
            }

            await websocket.send_json(payload)
            await asyncio.sleep(1)

    except WebSocketDisconnect:
        logger.info("Dashboard WebSocket disconnected.")
    except RuntimeError as e:
        if "close" in str(e).lower():
            logger.info("Dashboard WebSocket disconnected.")
        else:
            logger.error(f"WebSocket error: {e}")
    except Exception as e:
        logger.error(f"WebSocket error: {e}")


_CANDLE_MEM_CACHE: dict[str, tuple[float, dict]] = {}
_CANDLE_INFLIGHT: dict[str, asyncio.Task] = {}


def _candle_cache_ttl(iv_lower: str, range_clean: str) -> float:
    if iv_lower in ("1d", "1wk", "1w") or range_clean in ("6M", "1Y", "5Y", "MAX"):
        return 900.0
    if iv_lower in ("15m", "30m", "1h", "60m"):
        return 30.0
    return 3.0


@app.get("/api/candles/{symbol}")
async def get_market_candles(
    symbol: str = "NIFTY50",
    interval: str = "1m",
    range: str = "1D",
    _auth: None = Depends(_require_api_auth),
):
    """Returns cached or live exchange intraday (1m..1h) and long-term (1d/1wk) OHLC candles quickly without API stampedes."""
    sym_upper = symbol.strip().upper()
    iv_clean = interval.strip()
    iv_lower = iv_clean.lower()
    range_clean = range.strip().upper()
    resample_mins_map = {"3m": 3, "5m": 5, "15m": 15, "30m": 30}
    today_iso = datetime.now(IST).date().isoformat()
    server_now_ts = int(time.time())

    # Option Contract OHLC Candles (e.g. OPT:NIFTY:26050PE) with live WS 1m tick merge
    if sym_upper.startswith("OPT:"):
        opt_keys_doc = await redis_db.get_json("SYSTEM:OPT_KEYS") or {}
        inst_key = str(opt_keys_doc.get(sym_upper) or "")
        if not inst_key:
            m_opt = re.match(r"^OPT:([A-Z]+):(\d+)(CE|PE)$", sym_upper)
            if m_opt:
                inst_key = primary_node.token_manager.find_option_instrument_key(
                    m_opt.group(1), float(m_opt.group(2)), m_opt.group(3)
                )
        cache_opt_key = f"OPT:{sym_upper}:1m:{range_clean}"
        now_loop_ts = asyncio.get_running_loop().time()
        mem_opt = _CANDLE_MEM_CACHE.get(cache_opt_key)
        base_1m: list = []
        if mem_opt and (now_loop_ts - mem_opt[0]) < 3.0 and mem_opt[1].get("candles"):
            base_1m = list(mem_opt[1]["candles"])
        elif inst_key:
            fetch_iv = iv_lower if iv_lower in ("1h", "60m") else "1m"
            base_1m = await asyncio.to_thread(
                live_poller.fetch_option_candles_sync, sym_upper, inst_key, fetch_iv, range_clean
            )
            if base_1m:
                if len(_CANDLE_MEM_CACHE) > 64:
                    _CANDLE_MEM_CACHE.clear()
                _CANDLE_MEM_CACHE[cache_opt_key] = (now_loop_ts, {"candles": base_1m})

        is_daily_or_weekly = iv_lower in ("1h", "60m", "1d", "1wk", "1w")
        is_intraday_bar = iv_lower not in ("1d", "1wk", "1w")
        if is_intraday_bar:
            base_1m = live_poller.filter_trading_session_candles(base_1m, intraday=True)
        live_opt_tick = await redis_db.get_json(f"LTP:{sym_upper}")
        if not is_daily_or_weekly:
            base_1m = live_poller.merge_live_tick_into_1m_candles(base_1m, live_opt_tick, today_iso=today_iso)
            bars_opt = (
                live_poller.resample_ohlc_bars(base_1m, resample_mins_map[iv_lower])
                if iv_lower in resample_mins_map
                else base_1m
            )
        else:
            bars_opt = base_1m
        return {
            "symbol": sym_upper,
            "interval": iv_clean,
            "range": range_clean,
            "candles": bars_opt,
            "server_ts": server_now_ts,
            "source": "option_live" if bars_opt else "unavailable",
        }

    if "BANK" in sym_upper:
        norm_sym = "BANKNIFTY"
    elif "VIX" in sym_upper:
        norm_sym = "INDIAVIX"
    elif "IT" in sym_upper:
        norm_sym = "NIFTYIT"
    else:
        norm_sym = "NIFTY50"

    # Instant 0-external-API path for 1D intraday timeframes derived from live 1m Redis stream
    if norm_sym in ("NIFTY50", "BANKNIFTY") and range_clean == "1D" and iv_lower in ("1m", "3m", "5m", "15m", "30m"):
        cached = await redis_db.get_json(f"CHART:CANDLES:{norm_sym}")
        if cached and cached.get("candles"):
            clean_cached = live_poller.filter_trading_session_candles(cached["candles"], intraday=True)
            tick_key = "INDEX:NIFTYBANK" if norm_sym == "BANKNIFTY" else "INDEX:NIFTY50"
            live_tick = await redis_db.get_json(f"LTP:{tick_key}")
            fresh_1m = live_poller.merge_live_tick_into_1m_candles(
                clean_cached, live_tick, today_iso=today_iso
            )
            if fresh_1m:
                if iv_lower == "1m":
                    return {
                        "symbol": norm_sym,
                        "interval": "1m",
                        "range": "1D",
                        "candles": fresh_1m,
                        "server_ts": server_now_ts,
                        "source": "live_cache",
                    }
                resampled = live_poller.resample_ohlc_bars(fresh_1m, resample_mins_map[iv_lower])
                if resampled:
                    return {
                        "symbol": norm_sym,
                        "interval": iv_clean,
                        "range": "1D",
                        "candles": resampled,
                        "server_ts": server_now_ts,
                        "source": "live_cache_resampled",
                    }

    ttl = _candle_cache_ttl(iv_lower, range_clean)
    cache_key = f"{norm_sym}:{iv_lower}:{range_clean}"
    now_ts = asyncio.get_running_loop().time()

    mem_hit = _CANDLE_MEM_CACHE.get(cache_key)
    if mem_hit and (now_ts - mem_hit[0]) < ttl and mem_hit[1].get("candles"):
        is_intraday_cached = iv_lower not in ("1d", "1wk", "1w")
        bars_hit = live_poller.filter_trading_session_candles(mem_hit[1].get("candles") or [], intraday=is_intraday_cached)
        if bars_hit:
            return {**mem_hit[1], "candles": bars_hit, "server_ts": server_now_ts, "source": f"{mem_hit[1].get('source', 'cache')}_fast"}

    redis_key = f"CHART:CACHE:{cache_key}"
    redis_hit = await redis_db.get_json(redis_key)
    if redis_hit and redis_hit.get("candles"):
        is_intraday_cached = iv_lower not in ("1d", "1wk", "1w")
        bars_hit = live_poller.filter_trading_session_candles(redis_hit.get("candles") or [], intraday=is_intraday_cached)
        if bars_hit:
            cleaned_hit = {**redis_hit, "candles": bars_hit}
            _CANDLE_MEM_CACHE[cache_key] = (now_ts, cleaned_hit)
            return {**cleaned_hit, "server_ts": server_now_ts, "source": "redis_cache"}

    task = _CANDLE_INFLIGHT.get(cache_key)
    if task is None or task.done():
        async def _load():
            bars = await asyncio.to_thread(live_poller._fetch_real_candles_sync, norm_sym, iv_clean, range_clean)
            bars = live_poller.filter_trading_session_candles(bars, intraday=(iv_lower not in ("1d", "1wk", "1w")))
            doc = {
                "symbol": norm_sym,
                "interval": iv_clean,
                "range": range_clean,
                "candles": bars,
                "server_ts": int(time.time()),
                "source": "exchange_direct",
            }
            if bars:
                if len(_CANDLE_MEM_CACHE) > 64:
                    _CANDLE_MEM_CACHE.clear()
                _CANDLE_MEM_CACHE[cache_key] = (asyncio.get_running_loop().time(), doc)
                await redis_db.set_json(redis_key, doc, expire=int(ttl))
            return doc

        task = asyncio.create_task(_load())
        _CANDLE_INFLIGHT[cache_key] = task

    try:
        res_doc = await task
        return {**res_doc, "server_ts": int(time.time())}
    finally:
        if _CANDLE_INFLIGHT.get(cache_key) is task and task.done():
            _CANDLE_INFLIGHT.pop(cache_key, None)


@app.post("/api/kill_switch")
async def trigger_kill_switch(_auth: None = Depends(_require_api_auth)):
    """Emergency route to square off the engine's positions and halt the system."""
    logger.critical("KILL SWITCH TRIGGERED VIA API!")
    await ai_brain.risk_manager._trigger_kill_switch()
    ai_brain.is_running = False
    await redis_db.set_json(
        "DECISION:LATEST",
        {
            "decision_id": "EMERGENCY_HALT",
            "action": "CLOSE_ALL",
            "direction": "NEUTRAL",
            "setup": "KILL_SWITCH",
            "symbol": "",
            "lots": 0,
            "confidence": 100,
            "reason": "Emergency Kill Switch activated via API — engine positions liquidated and risk engine halted.",
        },
    )
    return {"status": "success", "message": "Kill switch activated. Engine positions closed."}


@app.post("/api/system/reset_halt")
async def reset_halt_state(_auth: None = Depends(_require_api_auth)):
    """Resumes RiskManager after an emergency or consecutive-loss halt."""
    ai_brain.risk_manager._manual_kill_switch_halt = False
    ai_brain.risk_manager._stopped = False
    ai_brain.risk_manager.is_halted = False
    ai_brain.risk_manager.consecutive_losses = 0
    await _ensure_brain_started()
    if ai_brain.is_running and (ai_brain._monitor_task is None or ai_brain._monitor_task.done()):
        ai_brain._monitor_task = asyncio.create_task(ai_brain.risk_manager.monitor_open_positions())
    await ai_brain.risk_manager.sync_execution_state()
    return {"status": "success", "message": "System halt cleared and execution state synchronized."}


@app.post("/api/close_position")
async def close_single_position(payload: ClosePositionRequest, _auth: None = Depends(_require_api_auth)):
    """Squares off an open position in PAPER or LIVE mode cleanly without triggering permanent kill-switch halt."""
    rm = ai_brain.risk_manager
    target_sym = (payload.symbol or "").strip()
    active_mode = str(rm.mode or "PAPER").upper()

    if active_mode == "LIVE":
        await rm._sync_live_positions_from_broker(force=True)

    positions = await redis_db.get_json(f"{active_mode}_POSITIONS") or {}
    closed_any = False
    for sym, pos in list(positions.items()):
        qty = int(pos.get("net_qty", pos.get("qty", 0)) or 0)
        if qty == 0 or (target_sym and sym != target_sym):
            continue
        await rm.process_decision({
            "action": "SELL" if qty > 0 else "BUY",
            "symbol": sym,
            "qty": abs(qty),
            "confidence": 100,
            "reason": f"Manual {active_mode} Square-Off via Dashboard",
        })
        closed_any = True

    if active_mode == "LIVE" and not closed_any and not target_sym and rm.groww_router:
        await rm._close_owned_live_positions()
        await rm.sync_execution_state()
        return {"status": "success", "message": "Live square-off request dispatched."}

    if not closed_any and active_mode == "LIVE":
        await rm.sync_execution_state()

    return {
        "status": "success" if closed_any else "noop",
        "message": (
            f"Squared off open {active_mode} position{' for ' + target_sym if target_sym else ''}."
            if closed_any
            else "Position already flat."
        ),
    }


@app.post("/api/position/targets")
async def update_open_position_targets(payload: PositionTargetsUpdate, _auth: None = Depends(_require_api_auth)):
    """Updates Stop Loss, Take Profit, Structural Spot Stop, or Trailing Offset on an open position and syncs Groww."""
    rm = ai_brain.risk_manager
    res = await rm.update_position_targets(
        symbol=payload.symbol,
        stop_loss=payload.stop_loss,
        take_profit=payload.take_profit,
        trailing_offset=payload.trailing_offset,
        structural_index_stop=payload.structural_index_stop,
        reset_auto=payload.reset_auto,
    )
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("message") or "Failed to update position targets.")
    return res


@app.post("/api/set_mode")
async def set_trading_mode(payload: ModeUpdate, _auth: None = Depends(_require_api_auth)):
    """Toggles between PAPER and LIVE trading mode (Groww Trade API v1 ONLY for live execution)."""
    target_mode = payload.mode.upper()
    if target_mode not in ["PAPER", "LIVE"]:
        return {"status": "error", "message": "Invalid mode."}

    rm = ai_brain.risk_manager
    if target_mode == "LIVE":
        if hasattr(settings, "reload_groww_env"):
            settings.reload_groww_env()
        if not _has_groww_credentials():
            return {"status": "error", "message": "MISSING_CREDENTIALS"}
        try:
            from execution_engine.groww_router import GrowwRouter

            if rm.groww_router:
                for fn_name in ("shutdown", "close"):
                    fn = getattr(rm.groww_router, fn_name, None)
                    if callable(fn):
                        try:
                            await fn()
                        except Exception:
                            pass
                        break

            rm.groww_router = None
            groww_router = GrowwRouter()
            groww_ok = await groww_router.login()
            if not groww_ok:
                auth_err = str(getattr(groww_router, "last_auth_error", "") or "").strip()
                await groww_router.shutdown()
                return {
                    "status": "error",
                    "message": f"LIVE_BROKER_AUTH_FAILED: {auth_err}" if auth_err else "LIVE_BROKER_AUTH_FAILED",
                }
            rm.groww_router = groww_router
        except Exception as e:
            logger.error(f"Failed to init Groww live router: {e}")
            return {"status": "error", "message": f"LIVE_INIT_ERROR: {e}"}

    set_setting("TRADING_MODE", target_mode)
    settings.TRADING_MODE = target_mode
    ai_brain.mode = target_mode
    ai_brain.llm_client.min_confidence = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
    await rm.on_mode_changed(target_mode)

    # Refresh FULL_MARKET_STATE immediately so portfolio, multi_day_memory.engine_experience, and trading_mode match
    try:
        fresh_state = await asyncio.wait_for(ai_brain.state_builder.build_market_state_dict(), timeout=2.5)
        if fresh_state and fresh_state.get("indices", {}).get("NIFTY50", {}).get("ltp"):
            await redis_db.set_json("FULL_MARKET_STATE", fresh_state)
    except Exception as e:
        logger.debug(f"Immediate FULL_MARKET_STATE refresh on mode toggle skipped: {e}")

    logger.warning(f"TRADING MODE SWITCHED TO: {target_mode} (min_conf={ai_brain.llm_client.min_confidence}%, live_broker=GROWW)")
    return {"status": "success", "message": f"Trading mode set to {target_mode}", "mode": target_mode}


@app.get("/api/paper_funds")
async def get_paper_funds(_auth: None = Depends(_require_api_auth)):
    funds = get_setting("PAPER_FUNDS", "50000.0")
    return {"funds": float(funds)}


@app.post("/api/paper_funds")
async def update_paper_funds(payload: PaperFundsUpdate, _auth: None = Depends(_require_api_auth)):
    if payload.funds <= 0 or payload.funds > 100_000_000:
        return {"status": "error", "message": "Funds must be a positive finite amount up to ₹10 Cr."}
    set_setting("PAPER_FUNDS", str(round(float(payload.funds), 2)))
    await ai_brain.risk_manager.sync_execution_state()
    logger.info(f"Paper trading funds updated to {payload.funds}")
    return {"status": "success", "funds": payload.funds}


def _safe_hold_seconds(entry_ts: Optional[str], exit_ts: Optional[str]) -> Optional[int]:
    if not entry_ts or not exit_ts:
        return None
    try:
        return max(0, int((datetime.fromisoformat(exit_ts) - datetime.fromisoformat(entry_ts)).total_seconds()))
    except Exception:
        return None


def _extract_ist_date(ts_str: Optional[str]) -> str:
    if not ts_str:
        return ""
    try:
        dt = datetime.fromisoformat(str(ts_str).strip())
        if dt.tzinfo is not None:
            dt = dt.astimezone(IST)
        return dt.date().isoformat()
    except Exception:
        raw = str(ts_str).strip()[:10]
        return raw if len(raw) == 10 else ""


def _symbol_expiry_index(symbol: str) -> str:
    su = str(symbol or "").upper()
    if not su.startswith("OPT:"):
        return ""
    if "BANKNIFTY" in su:
        return "BANKNIFTY"
    if "NIFTY" in su:
        return "NIFTY"
    return ""


def _normalize_expiry_iso(raw_exp: Optional[str]) -> str:
    """Normalizes DD-Mon-YYYY ('08-Dec-2026'), ISO-8601, or DD-MM-YYYY expiry strings to YYYY-MM-DD."""
    s = str(raw_exp or "").strip()
    if not s:
        return ""
    head = s[:10]
    for fmt in ("%Y-%m-%d", "%Y/%m/%d"):
        try:
            return datetime.strptime(head, fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    for fmt in ("%d-%b-%Y", "%d %b %Y", "%d-%b-%y", "%d %b %y", "%d-%m-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date().isoformat()
    except ValueError:
        return s.upper()


def _classify_trade_quote_status(
    symbol: str,
    trade_ts: Optional[str],
    expiry_date: Optional[str],
    today_ist: str,
    active_expiries: Optional[dict[str, str]] = None,
) -> tuple[bool, str]:
    """Determines if a historical trade belongs to today's active non-expired contract session."""
    exp_str = _normalize_expiry_iso(expiry_date)
    idx_key = _symbol_expiry_index(symbol)
    active_exp = _normalize_expiry_iso((active_expiries or {}).get(idx_key))
    today_iso = _normalize_expiry_iso(today_ist) or str(today_ist or "").strip()[:10]

    if exp_str:
        if len(exp_str) == 10 and exp_str[4] == "-" and exp_str < today_iso:
            return False, "EXPIRED"
        if active_exp and exp_str != active_exp:
            return False, "EXPIRED"

    t_date = _extract_ist_date(trade_ts)
    if t_date and t_date < today_iso:
        return False, "PRIOR_SESSION"

    return True, "LIVE"


def _pair_round_trip_trades(
    chronological_trades: list[dict],
    live_ltp_map: dict[str, Optional[float]],
    today_ist: Optional[str] = None,
    active_expiries: Optional[dict[str, str]] = None,
) -> list[dict]:
    """Pairs sequential BUY/SELL rows into round-trip trade summaries without applying active LTP to older/expired rows."""
    today_str = today_ist or datetime.now(IST).date().isoformat()
    open_lots: dict[tuple[str, str], list[dict]] = {}
    paired: list[dict] = []

    for row in chronological_trades:
        mode = str(row.get("mode") or "PAPER").upper()
        sym = str(row.get("symbol") or "")
        act = str(row.get("action") or "").upper()
        key = (mode, sym)

        if act == "BUY":
            open_lots.setdefault(key, []).append(row)
        elif act == "SELL":
            queue = open_lots.get(key) or []
            entry = queue.pop(0) if queue else None
            entry_px = float(entry["price"]) if entry and entry.get("price") is not None else None
            exit_px = float(row.get("price") or 0.0)
            qty = int(row.get("qty") or (entry.get("qty") if entry else 0) or 0)
            recorded_pnl = float(row.get("pnl") or 0.0)
            gross_pnl = (
                round(recorded_pnl, 2)
                if recorded_pnl != 0.0 or entry_px is None
                else round((exit_px - entry_px) * qty, 2)
            )
            brokerage = 120.0 if (mode == "PAPER" and entry is not None) else (60.0 if mode == "PAPER" else 0.0)
            net_pnl = round(gross_pnl - brokerage, 2)

            row_exp = str(row.get("expiry_date") or (entry.get("expiry_date") if entry else "") or "")
            ref_ts = row.get("timestamp") or (entry.get("timestamp") if entry else None)
            is_live_quote, quote_status = _classify_trade_quote_status(
                sym, ref_ts, row_exp, today_str, active_expiries
            )
            live_ltp = live_ltp_map.get(sym) if is_live_quote else None
            if_held_pnl = (
                round((live_ltp - entry_px) * qty, 2)
                if (is_live_quote and live_ltp is not None and entry_px is not None)
                else None
            )
            paired.append({
                "id": f"{entry.get('id') if entry else 'X'}-{row.get('id')}",
                "status": "CLOSED",
                "side": "LONG",
                "mode": mode,
                "symbol": sym,
                "qty": qty,
                "entry_time": entry.get("timestamp") if entry else None,
                "entry_price": entry_px,
                "exit_time": row.get("timestamp"),
                "exit_price": exit_px,
                "hold_seconds": _safe_hold_seconds(entry.get("timestamp") if entry else None, row.get("timestamp")),
                "current_ltp": live_ltp,
                "quote_status": quote_status,
                "expiry_date": row_exp or None,
                "gross_pnl": gross_pnl,
                "brokerage": brokerage,
                "net_pnl": net_pnl,
                "if_held_pnl": if_held_pnl,
                "fund_after": float(row.get("fund_balance") or 0.0),
                "confidence": int((entry or row).get("confidence") or 0),
                "entry_reason": entry.get("reason") if entry else None,
                "exit_reason": row.get("reason"),
            })

    # Any unmatched BUY still open
    for (_, sym), entries in open_lots.items():
        for entry in entries:
            entry_px = float(entry.get("price") or 0.0)
            qty = int(entry.get("qty") or 0)
            row_exp = str(entry.get("expiry_date") or "")
            is_live_quote, quote_status = _classify_trade_quote_status(
                sym, entry.get("timestamp"), row_exp, today_str, active_expiries
            )
            live_ltp = live_ltp_map.get(sym) if is_live_quote else None
            unrealized = round(((live_ltp if live_ltp is not None else entry_px) - entry_px) * qty, 2)
            paired.append({
                "id": f"OPEN-{entry.get('id')}",
                "status": "OPEN",
                "side": "LONG",
                "mode": str(entry.get("mode") or "PAPER").upper(),
                "symbol": sym,
                "qty": qty,
                "entry_time": entry.get("timestamp"),
                "entry_price": entry_px,
                "exit_time": None,
                "exit_price": None,
                "hold_seconds": None,
                "current_ltp": live_ltp,
                "quote_status": quote_status,
                "expiry_date": row_exp or None,
                "gross_pnl": unrealized,
                "brokerage": 60.0 if str(entry.get("mode") or "").upper() == "PAPER" else 0.0,
                "net_pnl": unrealized,
                "if_held_pnl": unrealized if is_live_quote else None,
                "fund_after": float(entry.get("fund_balance") or 0.0),
                "confidence": int(entry.get("confidence") or 0),
                "entry_reason": entry.get("reason"),
                "exit_reason": None,
            })

    paired.reverse()
    return paired


@app.get("/api/trades")
async def get_trades(
    mode: str = "ALL",
    start_date: str = None,
    end_date: str = None,
    _auth: None = Depends(_require_api_auth),
):
    db_path = db_module.DB_PATH
    if not os.path.exists(db_path):
        active_mode = str(getattr(ai_brain.risk_manager, "mode", settings.TRADING_MODE) or "PAPER").upper()
        req_mode = str(mode or "ALL").strip().upper()
        eff_mode = active_mode if req_mode == "ACTIVE" else req_mode
        return {"trades": [], "round_trips": [], "mode": eff_mode, "active_mode": active_mode}

    try:
        conn = sqlite3.connect(db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        active_mode = str(getattr(ai_brain.risk_manager, "mode", settings.TRADING_MODE) or "PAPER").upper()
        req_mode = str(mode or "ALL").strip().upper()
        effective_mode = active_mode if req_mode == "ACTIVE" else req_mode

        query = "SELECT * FROM trade_logs WHERE 1=1"
        params = []
        if effective_mode != "ALL":
            query += " AND UPPER(COALESCE(mode, 'PAPER')) = ?"
            params.append(effective_mode)
        if start_date:
            query += " AND timestamp >= ?"
            params.append(start_date)
        if end_date:
            query += " AND timestamp <= ?"
            params.append(end_date)

        query += " ORDER BY id DESC LIMIT 2000"
        cursor.execute(query, params)
        rows = cursor.fetchall()
        trades = [dict(row) for row in rows]
        conn.close()

        # Enrich ONLY today's active non-expired option trades with live LTP from Redis
        today_ist = datetime.now(IST).date().isoformat()
        exp_n_doc, exp_bn_doc = await asyncio.gather(
            redis_db.get_json("SYSTEM:EXPIRY:NIFTY"),
            redis_db.get_json("SYSTEM:EXPIRY:BANKNIFTY"),
            return_exceptions=True,
        )
        active_expiries: dict[str, str] = {}
        if isinstance(exp_n_doc, dict) and exp_n_doc.get("expiry_date"):
            active_expiries["NIFTY"] = _normalize_expiry_iso(exp_n_doc["expiry_date"])
        if isinstance(exp_bn_doc, dict) and exp_bn_doc.get("expiry_date"):
            active_expiries["BANKNIFTY"] = _normalize_expiry_iso(exp_bn_doc["expiry_date"])

        live_ltp_map: dict[str, Optional[float]] = {}
        eligible_syms = sorted({
            str(t.get("symbol") or "")
            for t in trades
            if t.get("symbol")
            and _classify_trade_quote_status(
                str(t.get("symbol") or ""),
                t.get("timestamp"),
                t.get("expiry_date"),
                today_ist,
                active_expiries,
            )[0]
        })
        if eligible_syms:
            quotes = await asyncio.gather(
                *(ai_brain.risk_manager.paper_trader.get_live_quote(sym) for sym in eligible_syms),
                return_exceptions=True,
            )
            for sym, tick in zip(eligible_syms, quotes):
                if isinstance(tick, dict):
                    ltp_val = float(tick.get("ltp") or 0.0)
                    live_ltp_map[sym] = round(ltp_val, 2) if ltp_val > 0 else None
                else:
                    live_ltp_map[sym] = None

        for t in trades:
            sym_t = str(t.get("symbol") or "")
            is_live_q, q_status = _classify_trade_quote_status(
                sym_t, t.get("timestamp"), t.get("expiry_date"), today_ist, active_expiries
            )
            t["quote_status"] = q_status
            t["current_ltp"] = live_ltp_map.get(sym_t) if is_live_q else None

        round_trips = _pair_round_trip_trades(
            list(reversed(trades)),
            live_ltp_map,
            today_ist=today_ist,
            active_expiries=active_expiries,
        )
        return {"trades": trades, "round_trips": round_trips, "mode": effective_mode, "active_mode": active_mode}
    except Exception as e:
        logger.error(f"Failed to fetch trades: {e}")
        return {"trades": [], "round_trips": [], "error": str(e)}


@app.get("/api/system/health")
async def get_system_health(_auth: None = Depends(_require_api_auth)):
    """Diagnostics for subsystem health across DB, Docker Redis, Upstox, and NSE/Groww Poller."""
    health = {
        "database_connected": False,
        "redis_connected": redis_db.is_connected,
        "broker_configured": False,
        "data_receiving": False,
        "upstox_token_valid": False,
        "live_poller_active": False,
        "errors": [],
    }

    db_path = db_module.DB_PATH
    if os.path.exists(db_path):
        health["database_connected"] = True
    else:
        health["errors"].append("SQLite Database 'trading_records.db' not found.")

    try:
        if redis_db.is_connected:
            await redis_db.redis.ping()
        else:
            health["errors"].append("Docker Redis offline — operating on In-Memory Store Failover.")

        keys = await redis_db.redis.keys("LTP:*")
        if keys:
            health["data_receiving"] = True
        else:
            health["errors"].append("No live market ticks cached yet.")

        up_status = await redis_db.get_json("SYSTEM:UPSTOX_STATUS")
        if up_status and up_status.get("token_valid"):
            health["upstox_token_valid"] = True
        else:
            health["errors"].append("Upstox Analytics/Feed offline — using NSE + Groww + Yahoo live feeds.")

        feed_status = await redis_db.get_json("SYSTEM:FEED_STATUS")
        if feed_status and feed_status.get("nifty_ltp"):
            health["live_poller_active"] = True

        llm_status = await redis_db.get_json("SYSTEM:LLM_STATUS")
        health["llm_status"] = llm_status or {
            "healthy": False,
            "configured_cloud_count": 0,
            "active_providers": [],
            "action_required": "LLM status initializing...",
        }
        if llm_status and llm_status.get("action_required"):
            health["errors"].append(llm_status["action_required"])
    except Exception as e:
        health["errors"].append(f"Health probe exception: {e}")

    if hasattr(settings, "reload_groww_env"):
        settings.reload_groww_env()
    active_mode = getattr(ai_brain.risk_manager, "mode", settings.TRADING_MODE)
    has_groww = _has_groww_credentials()
    health["live_broker"] = "GROWW"
    health["analytics_data_source"] = "UPSTOX_ANALYTICS"
    health["groww_session_active"] = bool(
        ai_brain.risk_manager.groww_router and getattr(ai_brain.risk_manager.groww_router, "session_token", None)
    )
    if has_groww:
        health["broker_configured"] = True
    elif str(active_mode).upper() == "LIVE":
        health["errors"].append(
            "Groww LIVE credentials missing (configure GROWW_TOTP_TOKEN + GROWW_TOTP_SECRET, GROWW_API_KEY + GROWW_API_SECRET, or GROWW_ACCESS_TOKEN)."
        )

    session_ctx = get_market_session_context()
    health["active_mode"] = active_mode
    health["is_market_open"] = session_ctx.get("is_market_open")
    health["market_session"] = session_ctx.get("market_session")
    health["new_entries_allowed"] = session_ctx.get("new_entries_allowed")
    health["is_halted"] = getattr(ai_brain.risk_manager, "is_halted", False)
    health["daily_trades_count"] = getattr(ai_brain.risk_manager, "daily_trades_count", 0)
    health["daily_pnl"] = getattr(ai_brain.risk_manager, "daily_pnl", 0.0)
    return health


@app.get("/api/system/logs")
async def get_system_logs(_auth: None = Depends(_require_api_auth)):
    log_path = os.path.join(os.path.dirname(__file__), "logs", "trading_engine.log")
    if not os.path.exists(log_path):
        return {"logs": ["Log file not initialized yet."]}

    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.readlines()
            return {"logs": lines[-100:]}
    except Exception as e:
        return {"logs": [f"Failed to read logs: {e}"]}


@app.post("/api/eod_snapshot")
async def trigger_eod_snapshot(_auth: None = Depends(_require_api_auth)):
    try:
        from data_ingestion.eod_summarizer import EODSummarizer
        summarizer = EODSummarizer()
        result = await summarizer.generate_and_save_eod_snapshot(llm_client=getattr(ai_brain, "llm_client", None))
        return {"status": "success", "result": result}
    except Exception as e:
        logger.error(f"Failed to trigger EOD snapshot: {e}")
        return {"status": "error", "message": str(e)}


@app.get("/api/quant_rag")
async def get_quant_rag_status(_auth: None = Depends(_require_api_auth)):
    try:
        from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG
        rag = QuantEpisodicMemoryRAG()
        full_state_raw = await redis_db.redis.get("FULL_MARKET_STATE")
        state_dict = json.loads(full_state_raw) if full_state_raw else {}
        precedents = rag.search_similar_regimes(state_dict)
        return {"status": "success", "precedents": precedents}
    except Exception as e:
        logger.error(f"Failed to fetch Quant RAG: {e}")
        return {"status": "error", "message": str(e)}


if __name__ == "__main__":
    uvicorn.run(
        "api:app",
        host="0.0.0.0",
        port=int(getattr(settings, "API_PORT", 8000) or 8000),
        reload=False,
        workers=1,
    )
