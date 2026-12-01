import asyncio
import datetime
import json
import logging
import sqlite3
import time
from typing import Any, Dict, Optional

import pytz

from core.config import settings
from core.database import DB_PATH, init_db, log_trade
from core.redis_client import redis_db
from execution_engine.paper_trader import PaperTrader

logger = logging.getLogger(__name__)


class RiskManager:
    """
    The ultimate safeguard placed strictly between the LLM Brain and Execution Engine.
    Enforces:
    - Patience Protocol (max 3 trades/day persisted in SQLite across restarts, 20m cooldown)
    - Minimum Conviction floor (configurable PAPER floor >=70%, strict LIVE floor >=90%)
    - One position at a time + Hard Stop Loss (-25% / -30pt) + Trailing SL (+15/-10) + Theta Guard
    - Automatic episode learning into QuantEpisodicMemoryRAG when positions close
    """

    def __init__(self, mode: str = "PAPER"):
        self.mode = mode.upper()
        self.max_daily_loss = settings.MAX_DAILY_LOSS
        self.max_consecutive_losses = settings.MAX_CONSECUTIVE_LOSSES

        # Execution Engines
        self.paper_trader = PaperTrader()
        if self.mode == "LIVE":
            from execution_engine.fallback_router import DhanFallbackRouter
            from execution_engine.groww_router import GrowwRouter

            self.groww_router = GrowwRouter()
            self.dhan_router = DhanFallbackRouter()
        else:
            self.groww_router = None
            self.dhan_router = None

        # State tracking & async re-entrancy guard between Slow Loop (Brain) & Fast Loop (1s SL Monitor)
        self._exec_lock = asyncio.Lock()
        self.daily_pnl = 0.0
        self.consecutive_losses = 0
        self.is_halted = False

        # Anti-Overtrading & Patience Engine State
        self.max_daily_trades = 3
        self.daily_trades_count = 0
        self.current_trade_date = None
        self.last_trade_closed_time = 0.0
        self.post_trade_cooldown_seconds = 1200.0  # 20-minute mandatory observation cooldown
        self.enforce_market_hours = True
        self.max_data_stale_seconds = 120.0
        self.max_entry_spread_pts = 8.0
        self._live_eod_squared_off_date: Optional[str] = None
        self._cooldown_was_active: bool = False
        self._entry_rag_contexts: Dict[str, Dict[str, Any]] = {}

    async def initialize(self) -> bool:
        """Arms the risk manager, hydrates open Paper positions & today's SQLite counts, and authenticates routers."""
        init_db()

        tz = pytz.timezone("Asia/Kolkata")
        today = datetime.datetime.now(tz).date()
        self.current_trade_date = today
        self._restore_daily_counters_from_sqlite(today.isoformat())

        if self.mode == "PAPER":
            await self.paper_trader.hydrate_from_redis()
            # Clean up any zero-qty phantom entries leftover in PAPER_POSITIONS if clean
            for sym, p in list(self.paper_trader.open_positions.items()):
                if int(p.get("net_qty", 0) or 0) == 0:
                    self.paper_trader.open_positions.pop(sym, None)
            await redis_db.set_json("PAPER_POSITIONS", self.paper_trader.open_positions)

        if self.mode == "LIVE":
            success = await self.groww_router.login()
            if not success:
                logger.critical("Failed to authenticate Primary Router. Halting system.")
                self.is_halted = True
                return False

        await self.sync_execution_state()
        return True

    def _restore_daily_counters_from_sqlite(self, today_iso: str):
        """Restores today's executed BUY count, realized PnL, and last SELL cooldown across server restarts."""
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
            last_sell_ts = 0.0
            tz_ist = pytz.timezone("Asia/Kolkata")
            for act, pnl_val, ts_str in rows:
                if act == "BUY":
                    buy_count += 1
                elif act == "SELL":
                    realized_pnl += float(pnl_val or 0.0)
                    try:
                        dt_parsed = datetime.datetime.fromisoformat(ts_str)
                        if dt_parsed.tzinfo is None:
                            dt_parsed = tz_ist.localize(dt_parsed)
                        last_sell_ts = dt_parsed.timestamp()
                    except Exception:
                        pass

            self.daily_trades_count = buy_count
            self.daily_pnl = round(realized_pnl, 2)
            if last_sell_ts > 0:
                self.last_trade_closed_time = last_sell_ts
            if self.daily_pnl <= -self.max_daily_loss:
                self.is_halted = True
                logger.critical(f"MAX DAILY LOSS ALREADY EXCEEDED ({self.daily_pnl}). Halted.")
        except Exception as e:
            logger.debug(f"Could not restore daily counters from SQLite: {e}")

    async def sync_execution_state(self) -> Dict[str, Any]:
        """Persists live execution & risk-budget state to EXECUTION:STATE:LATEST in Redis."""
        from core.database import get_setting
        from strategy_engine.state_builder import get_market_session_context

        session_ctx = get_market_session_context()

        pos_raw = await redis_db.redis.get("PAPER_POSITIONS") if self.mode == "PAPER" else None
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
            capital_available = float(getattr(settings, "MAX_CAPITAL", 50000))

        lot_nifty_raw = await redis_db.redis.get("SYSTEM:LOT:NIFTY")
        lot_bank_raw = await redis_db.redis.get("SYSTEM:LOT:BANKNIFTY")
        cooldown_rem = 0
        if self.last_trade_closed_time > 0:
            cooldown_rem = max(0, int(self.post_trade_cooldown_seconds - (time.time() - self.last_trade_closed_time)))

        exec_state = {
            "mode": self.mode,
            "is_halted": self.is_halted,
            "market_session": session_ctx.get("market_session"),
            "is_market_open": session_ctx.get("is_market_open"),
            "new_entries_allowed": session_ctx.get("new_entries_allowed"),
            "open_positions": open_positions,
            "realized_pnl_today": round(self.daily_pnl if abs(self.daily_pnl) > 0 else total_realized, 2),
            "unrealized_pnl": round(total_unrealized, 2),
            "capital_available": round(capital_available, 2),
            "trades_executed_today": self.daily_trades_count,
            "max_daily_trades": self.max_daily_trades,
            "cooldown_remaining_seconds": cooldown_rem,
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
        """Enforces MAX_DAILY_LOSS across closed + active positions."""
        if self.daily_pnl <= -self.max_daily_loss:
            logger.critical(f"MAX DAILY LOSS EXCEEDED! PnL: {self.daily_pnl}. Halting.")
            self.is_halted = True

    async def process_decision(self, decision: Dict[str, Any]) -> bool:
        """Thread/task-safe entrypoint serialized through `_exec_lock`."""
        async with self._exec_lock:
            return await self._process_decision_unlocked(decision)

    async def _process_decision_unlocked(self, decision: Dict[str, Any]) -> bool:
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

        tz = pytz.timezone("Asia/Kolkata")
        today = datetime.datetime.now(tz).date()
        if self.current_trade_date != today:
            self.current_trade_date = today
            self.daily_trades_count = 0
            self.daily_pnl = 0.0
            logger.info(f"Daily Trade Counter reset for session: {today}")

        if raw_action in ["OBSERVE", "HOLD", "NO_TRADE", "PRESERVE_CAPITAL", "ANALYSIS", "MARKET_CLOSED"]:
            risk_controls["execution_authorized"] = False
            risk_controls["max_lots_permitted"] = 0
            cooldown_rem = 0
            if self.last_trade_closed_time > 0:
                cooldown_rem = max(0, int(self.post_trade_cooldown_seconds - (time.time() - self.last_trade_closed_time)))
            if cooldown_rem > 0:
                risk_controls["post_trade_cooldown_active"] = True
                if not any(r.startswith("COOLDOWN_ACTIVE") for r in block_reasons):
                    block_reasons.append(f"COOLDOWN_ACTIVE:{cooldown_rem}s")
            else:
                block_reasons = [r for r in block_reasons if not r.startswith("COOLDOWN_ACTIVE")]
            risk_controls["block_reasons"] = block_reasons
            logger.debug(f"Patience Engine: Maintaining {raw_action} state. Zero capital committed.")
            return True

        if raw_action == "CLOSE_ALL":
            logger.critical(f"LLM REQUESTED PORTFOLIO LIQUIDATION. Reason: {reason}")
            await self._trigger_kill_switch_unlocked()
            await self.sync_execution_state()
            return True

        is_entry = raw_action in ["BUY", "ENTER_CALL", "ENTER_PUT"]
        is_exit = raw_action in ["SELL", "EXIT", "REDUCE"]
        action = "BUY" if is_entry else "SELL" if is_exit else "HOLD"

        def _deny(code: str, msg: str, result: bool = True) -> bool:
            if code not in block_reasons:
                block_reasons.append(code)
            risk_controls["execution_authorized"] = False
            risk_controls["max_lots_permitted"] = 0
            risk_controls["block_reasons"] = block_reasons
            logger.warning(msg)
            return result

        if is_entry:
            # Independent Session / Market Hours / Closing Window Embargo Gate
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

            # Data freshness gate during live session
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
            if crit_failures > 0:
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
                    f"PATIENCE ENGINE LOCKOUT: Cooldown active ({remaining_cooldown}s remaining).",
                )

            min_conf = 90 if self.mode == "LIVE" else max(70, int(getattr(settings, "LLM_MIN_CONFIDENCE", 78) or 78))
            if effective_entry_conf < min_conf:
                await self.sync_execution_state()
                return _deny(
                    f"LOW_ENTRY_CONFIDENCE:{effective_entry_conf:.0f}<{min_conf}",
                    f"Patience Protocol: Low entry confidence ({effective_entry_conf:.0f}% < {min_conf}%).",
                )

        # Auto-resolve ATM option symbol if missing
        if action == "BUY" and (not symbol or symbol in ("NIFTY50", "BANKNIFTY", "NIFTY")):
            idx_key = "BANKNIFTY" if "BANK" in (decision.get("instrument", "") + symbol).upper() else "NIFTY"
            spot_key = "LTP:INDEX:NIFTYBANK" if idx_key == "BANKNIFTY" else "LTP:INDEX:NIFTY50"
            step = 100 if idx_key == "BANKNIFTY" else 50
            spot_tick = await redis_db.get_json(spot_key)
            spot_px = float((spot_tick or {}).get("ltp") or 0.0)
            if spot_px > 0:
                atm = int(round(spot_px / float(step))) * step
                opt_side = "PE" if raw_action == "ENTER_PUT" else "CE"
                symbol = f"OPT:{idx_key}:{atm}{opt_side}"
                decision["symbol"] = symbol

        if action == "BUY":
            if "BANKNIFTY" in symbol:
                lot_raw = await redis_db.redis.get("SYSTEM:LOT:BANKNIFTY")
                base_lot = int(lot_raw) if lot_raw else 30
            else:
                lot_raw = await redis_db.redis.get("SYSTEM:LOT:NIFTY")
                base_lot = int(lot_raw) if lot_raw else 65
            lots = max(1, int(decision.get("lots") or decision.get("qty") or 1))
            if confidence >= 95:
                from core.database import get_setting

                max_capital = float(
                    get_setting("PAPER_FUNDS", getattr(settings, "MAX_CAPITAL", 50000))
                    if self.mode == "PAPER"
                    else getattr(settings, "MAX_CAPITAL", 50000)
                )
                tick = await self.paper_trader.get_live_quote(symbol)
                price = float(tick.get("ltp", 0.0) or 0.0) if tick else 0.0
                target_lots = 5 if confidence >= 97 else 3
                if price > 0:
                    max_affordable_lots = int(max_capital / (price * base_lot))
                    lots = max(1, min(target_lots, max_affordable_lots))
                else:
                    lots = target_lots
            qty = lots * base_lot
        elif action == "SELL":
            qty = 0
            if self.mode == "PAPER":
                pos_raw = await redis_db.redis.get("PAPER_POSITIONS")
                positions = json.loads(pos_raw) if pos_raw else {}
                if symbol and symbol in positions and int(positions[symbol].get("net_qty", 0) or 0) != 0:
                    qty = abs(int(positions[symbol]["net_qty"]))
                elif not symbol:
                    for sym_k, p_val in positions.items():
                        nq = int(p_val.get("net_qty", 0) or 0)
                        if nq != 0:
                            symbol = sym_k
                            qty = abs(nq)
                            break
            else:
                qty = int(decision.get("qty", 0) or 0)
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

        if action == "BUY":
            pos_raw = await redis_db.redis.get("PAPER_POSITIONS") if self.mode == "PAPER" else None
            if pos_raw:
                positions = json.loads(pos_raw)
                if any(abs(int(p.get("net_qty", 0) or 0)) > 0 for p in positions.values()):
                    await self.sync_execution_state()
                    return _deny(
                        "OPEN_POSITION_ACTIVE",
                        "Trade Blocked: Open position active ('One Trade At A Time' rule).",
                    )

            # Hardware Anti-Late-Chase & Low-Velocity Contrarian Scalp Guard
            is_scalp_setup = str(decision.get("setup") or "").upper().startswith("SCALP_")
            chase_veto = await self._check_anti_late_chase(raw_action, symbol, decision, is_scalp_setup)
            if chase_veto:
                await self.sync_execution_state()
                return _deny(
                    chase_veto,
                    f"Trade Blocked by Anti-Chase Guard ({chase_veto}): exhausted extension or missing scalp momentum.",
                )

            # 0-DTE Expiry 1-Strike ITM Protection (avoids severe ATM expiry theta burn when ITM quote is active)
            symbol, is_expiry_dte = await self._maybe_upgrade_expiry_itm(symbol, raw_action, decision)

            # Option bid-ask liquidity check
            try:
                q_tick = await self.paper_trader.get_live_quote(symbol)
                q_bid = float((q_tick or {}).get("bid") or 0.0)
                q_ask = float((q_tick or {}).get("ask") or 0.0)
                if q_bid > 0 and q_ask > q_bid and (q_ask - q_bid) > self.max_entry_spread_pts:
                    await self.sync_execution_state()
                    return _deny(
                        f"SPREAD_TOO_WIDE:{q_ask - q_bid:.2f}",
                        f"Liquidity Guard: {symbol} bid-ask spread ₹{q_ask - q_bid:.2f} > ₹{self.max_entry_spread_pts}.",
                    )
            except Exception:
                pass

        if not await self._check_circuit_breakers():
            self.is_halted = True
            await self._trigger_kill_switch_unlocked()
            await self.sync_execution_state()
            return _deny(
                "CIRCUIT_BREAKER_TRIGGERED",
                "Market Crash detected. Halting and Liquidating.",
                result=False,
            )

        approved_lots = int(decision.get("lots") or 1) if action == "BUY" else 0
        risk_controls["execution_authorized"] = True
        risk_controls["max_lots_permitted"] = approved_lots
        risk_controls["block_reasons"] = []
        logger.info(f"RISK APPROVED: Executing {action} {qty} {symbol}")

        order_id = None
        trade_pnl = 0.0
        closed_entry_ctx: Optional[Dict[str, Any]] = None
        if action == "SELL":
            pos_src = self.paper_trader.open_positions.get(symbol) if self.mode == "PAPER" else None
            cached_ctx = self._entry_rag_contexts.pop(symbol, None)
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
            # Remove closed zero-qty keys cleanly so stale monitor loops cannot revive them
            for s_k in list(self.paper_trader.open_positions.keys()):
                if int(self.paper_trader.open_positions[s_k].get("net_qty", 0) or 0) == 0:
                    self.paper_trader.open_positions.pop(s_k, None)
            await redis_db.set_json("PAPER_POSITIONS", self.paper_trader.open_positions)
        elif self.mode == "LIVE":
            order_id = await self.groww_router.place_order(symbol, qty, action, "MKT")
            if not order_id and getattr(settings, "DHAN_ACCESS_TOKEN", ""):
                logger.error("Primary Router Failed. Routing to Fallback (Dhan)...")
                order_id = await self.dhan_router.place_order(symbol, qty, action, "MKT")

        if order_id:
            if action == "BUY":
                self.daily_trades_count += 1
                logger.info(f"Trade Execution Count: {self.daily_trades_count}/{self.max_daily_trades} for today.")
                entry_rag_ctx = await self._capture_entry_rag_context(raw_action, decision, symbol)
                if entry_rag_ctx:
                    self._entry_rag_contexts[symbol] = entry_rag_ctx
            elif action == "SELL":
                self.last_trade_closed_time = time.time()
                self.daily_pnl = round(self.daily_pnl + trade_pnl, 2)
                logger.info(f"Position Closed (PnL: ₹{trade_pnl:+.2f}). 20-minute observation lockout activated.")
                await self._record_closed_episode(
                    raw_action, trade_pnl, reason, symbol=symbol, entry_ctx=closed_entry_ctx
                )

            updated_fund = 0.0
            if self.mode == "PAPER":
                from core.database import get_setting, set_setting

                current_fund = float(get_setting("PAPER_FUNDS", getattr(settings, "MAX_CAPITAL", 50000)))
                updated_fund = round(current_fund - 60.0 + trade_pnl, 2)
                set_setting("PAPER_FUNDS", str(updated_fund))

            fill_price = 0.0
            if self.mode == "PAPER" and self.paper_trader.trade_log:
                fill_price = float(self.paper_trader.trade_log[-1].get("fill_price", 0.0) or 0.0)
            if fill_price <= 0:
                tick = await self.paper_trader.get_live_quote(symbol)
                fill_price = float(tick.get("ltp", 0.0) or 0.0) if tick else 0.0

            log_trade(symbol, action, qty, fill_price, int(confidence), reason, trade_pnl, self.mode, updated_fund)

        if action == "BUY" and order_id is not None and self.mode == "PAPER":
            try:
                is_scalp_entry = str(decision.get("setup") or "").upper().startswith("SCALP_")
                exp_flag = bool(locals().get("is_expiry_dte", False))
                if not exp_flag:
                    exp_flag = await self._is_symbol_expiry_dte(symbol, decision.get("_dte"))
                pos_doc = await redis_db.get_json("PAPER_POSITIONS") or {}
                if symbol in pos_doc:
                    pos_doc[symbol]["is_expiry_dte"] = exp_flag
                    pos_doc[symbol]["is_scalp"] = is_scalp_entry
                    if symbol in self._entry_rag_contexts:
                        pos_doc[symbol]["entry_rag"] = self._entry_rag_contexts[symbol]
                    await redis_db.set_json("PAPER_POSITIONS", pos_doc)
                    if symbol in self.paper_trader.open_positions:
                        self.paper_trader.open_positions[symbol]["is_expiry_dte"] = exp_flag
                        self.paper_trader.open_positions[symbol]["is_scalp"] = is_scalp_entry
                        if symbol in self._entry_rag_contexts:
                            self.paper_trader.open_positions[symbol]["entry_rag"] = self._entry_rag_contexts[symbol]
            except Exception as e:
                logger.debug(f"Could not annotate expiry/scalp position metadata: {e}")

        await self.sync_execution_state()
        return order_id is not None

    async def _check_anti_late_chase(
        self,
        raw_action: str,
        symbol: str,
        decision: Dict[str, Any],
        is_scalp_setup: bool = False,
    ) -> Optional[str]:
        """Prevents buying options into exhausted intraday extensions (Day Low PUT chase / Day High CALL chase)."""
        st = decision.get("_short_term")
        if not isinstance(st, dict):
            state_doc = await redis_db.get_json("FULL_MARKET_STATE") or {}
            idx_key = "BANKNIFTY" if "BANK" in (symbol + str(decision.get("instrument") or "")).upper() else "NIFTY50"
            st = ((state_doc.get("indices") or {}).get(idx_key) or {}).get("short_term") or {}
        if not st:
            return None

        sym_u = str(symbol or "").upper()
        act_u = str(raw_action or "").upper()
        is_put = act_u == "ENTER_PUT" or sym_u.endswith("PE")
        is_call = act_u == "ENTER_CALL" or sym_u.endswith("CE")

        if is_put and bool(st.get("late_put_chase")):
            return "ANTI_LATE_CHASE:PUT_AT_EXHAUSTION"
        if is_call and bool(st.get("late_call_chase")):
            return "ANTI_LATE_CHASE:CALL_AT_EXHAUSTION"

        if is_scalp_setup:
            mom_5m = abs(float(st.get("momentum_5m_pts") or 0.0))
            mom_15m = abs(float(st.get("momentum_15m_pts") or 0.0))
            if st.get("short_term_regime") == "RANGE_CHOP" and mom_5m < 15.0 and mom_15m < 25.0:
                return "SCALP_LOW_VELOCITY"
        return None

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

    async def _maybe_upgrade_expiry_itm(
        self,
        symbol: str,
        raw_action: str,
        decision: Dict[str, Any],
    ) -> tuple[str, bool]:
        """On 0-DTE expiry days (DTE < 0.6), shifts ATM/OTM option entries 1 strike ITM when quoted in Redis."""
        sym_u = str(symbol or "").upper()
        if not sym_u.startswith("OPT:") or not (sym_u.endswith("CE") or sym_u.endswith("PE")):
            return symbol, False

        is_expiry = await self._is_symbol_expiry_dte(sym_u, decision.get("_dte"))
        if not is_expiry:
            return symbol, False

        parts = sym_u.split(":")
        if len(parts) != 3:
            return symbol, True
        idx_key = parts[1]
        opt_side = parts[2][-2:]
        try:
            strike = int(parts[2][:-2])
        except ValueError:
            return symbol, True

        step = 100 if idx_key == "BANKNIFTY" else 50
        spot_key = "LTP:INDEX:NIFTYBANK" if idx_key == "BANKNIFTY" else "LTP:INDEX:NIFTY50"
        spot_tick = await redis_db.get_json(spot_key) or {}
        spot_px = float(spot_tick.get("ltp") or 0.0)
        if spot_px <= 0:
            return symbol, True

        needs_upgrade = (
            (opt_side == "CE" and strike >= (spot_px - step * 0.5))
            or (opt_side == "PE" and strike <= (spot_px + step * 0.5))
        )
        if not needs_upgrade:
            return symbol, True

        itm_strike = strike - step if opt_side == "CE" else strike + step
        candidate = f"OPT:{idx_key}:{itm_strike}{opt_side}"
        itm_tick = await self.paper_trader.get_live_quote(candidate)
        if itm_tick and float(itm_tick.get("ltp") or 0.0) > 0:
            logger.info(f"0-DTE Expiry Protection: Upgraded {symbol} -> 1-strike ITM {candidate}")
            decision["symbol"] = candidate
            return candidate, True
        return symbol, True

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
            return {
                "entry_vector": vec,
                "entry_action": str(raw_action or ""),
                "setup_tag": str(decision.get("setup") or ""),
                "symbol": str(symbol or ""),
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
    ):
        """Records completed trade outcomes into Quant RAG SQLite vector memory using true ENTRY vector."""
        try:
            from strategy_engine.episodic_memory import QuantEpisodicMemoryRAG

            state_dict = await redis_db.get_json("FULL_MARKET_STATE") or {}
            ctx = entry_ctx or {}
            entry_vec = ctx.get("entry_vector")
            setup_tag = str(ctx.get("setup_tag") or "")
            entry_action = str(ctx.get("entry_action") or action)
            hold_secs = (
                max(0.0, time.time() - float(ctx["entry_time"]))
                if ctx.get("entry_time")
                else 0.0
            )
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
            f"LIVE EOD AUTO SQUARE-OFF ({session_ctx.get('market_time')}): Closing live positions before 15:20/15:25 broker RMS cutoff."
        )
        if self.groww_router:
            await self.groww_router.close_all_positions()
        if self.dhan_router and getattr(settings, "DHAN_ACCESS_TOKEN", ""):
            await self.dhan_router.close_all_positions()
        await self.sync_execution_state()
        return True

    async def monitor_open_positions(self):
        """
        1-second Fast Risk Loop monitoring open positions for:
        0. EOD Auto Square-Off at 15:15+ IST (SQUARE_OFF_ONLY) for BOTH Paper & Live MIS positions
        1. Hard Stop Loss (-25% or -30 pts below avg entry once held >= 10s)
        2. Trailing Stop Loss (+15pt activation / -10pt trail from high)
        3. Time-Based Theta Protection (exit only if held >15 mins in narrow <=6pt stagnation)
        """
        logger.info("Risk Manager Fast Loop (15:15 EOD Square-Off, Hard SL, TSL & Theta Protection) Started.")

        while not self.is_halted:
            try:
                from strategy_engine.state_builder import get_market_session_context

                s_ctx = get_market_session_context()

                if self.mode == "LIVE":
                    async with self._exec_lock:
                        await self._maybe_square_off_live_eod(s_ctx)
                elif self.mode == "PAPER":
                    exit_request = None
                    updated_positions = None

                    async with self._exec_lock:
                        pos_raw = await redis_db.redis.get("PAPER_POSITIONS")
                        positions = json.loads(pos_raw) if pos_raw else {}

                        for symbol, pos in list(positions.items()):
                            qty = int(pos.get("net_qty", 0) or 0)
                            if qty == 0:
                                positions.pop(symbol, None)
                                continue

                            side = "SELL" if qty > 0 else "BUY"

                            # 0. EOD Intraday Square-Off Window (15:15+ IST — before 15:20/15:25 broker RMS & CAS illiquidity)
                            if self.enforce_market_hours and s_ctx.get("square_off_window"):
                                logger.warning(
                                    f"EOD SQUARE-OFF WINDOW ({s_ctx.get('market_time')}): Closing {symbol} ahead of broker RMS cutoff."
                                )
                                exit_request = {
                                    "action": side,
                                    "symbol": symbol,
                                    "qty": abs(qty),
                                    "confidence": 100,
                                    "reason": f"EOD Auto Square-Off at 15:15+ ({s_ctx.get('market_time')} IST)",
                                }
                                break

                            avg_price = float(pos.get("avg_price", 0.0) or 0.0)
                            if avg_price <= 0:
                                continue

                            tick = await self.paper_trader.get_live_quote(symbol)
                            if not tick:
                                continue

                            ltp = float(tick.get("ltp", 0.0) or 0.0)
                            if ltp <= 0:
                                continue

                            pos["current_ltp"] = ltp
                            pos["unrealized_pnl"] = round((ltp - avg_price) * qty, 2)
                            pos.setdefault("highest_price", avg_price)
                            pos.setdefault("lowest_price", avg_price)
                            pos.setdefault("entry_time", time.time())

                            if ltp > pos["highest_price"]:
                                pos["highest_price"] = ltp
                            if ltp < pos["lowest_price"]:
                                pos["lowest_price"] = ltp

                            hold_time = time.time() - float(pos["entry_time"])

                            # 1. Hard Stop Loss & 2. Trailing Stop Loss (tighter thresholds on 0-DTE expiry / scalp setups)
                            if qty > 0:
                                tight_mode = bool(pos.get("is_expiry_dte") or pos.get("is_scalp"))
                                if not tight_mode:
                                    tight_mode = await self._is_symbol_expiry_dte(symbol)
                                sl_pct = 0.80 if tight_mode else 0.75
                                sl_pts = 25.0 if tight_mode else 30.0
                                tsl_trigger_pts = 10.0 if tight_mode else 15.0
                                tsl_trail_pts = 6.0 if tight_mode else 10.0

                                hard_sl = round(max(avg_price * sl_pct, avg_price - sl_pts), 2)
                                pos["stop_loss"] = hard_sl
                                if hold_time >= 10.0 and ltp <= hard_sl:
                                    logger.warning(f"HARD SL HIT for {symbol} @ {ltp} (SL ₹{hard_sl})")
                                    exit_request = {
                                        "action": side,
                                        "symbol": symbol,
                                        "qty": abs(qty),
                                        "confidence": 100,
                                        "reason": f"Hard Protective SL Hit (₹{ltp} <= ₹{hard_sl})",
                                    }
                                    break

                                # 2. Trailing Stop Loss (TSL)
                                profit_pts = float(pos["highest_price"]) - avg_price
                                if profit_pts >= tsl_trigger_pts:
                                    trailing_sl = round(float(pos["highest_price"]) - tsl_trail_pts, 2)
                                    pos["trailing_sl"] = trailing_sl
                                    if ltp <= trailing_sl:
                                        logger.info(f"TRAILING SL HIT for {symbol} at {ltp}. Locking in profit!")
                                        exit_request = {
                                            "action": side,
                                            "symbol": symbol,
                                            "qty": abs(qty),
                                            "confidence": 100,
                                            "reason": f"Trailing SL Hit (₹{ltp} <= ₹{trailing_sl})",
                                        }
                                        break

                            # 3. Time-Based Auto-Exit (Theta Protection — only after 15 mins of genuine sideways stagnation)
                            if hold_time > 900.0:
                                range_pts = abs(float(pos["highest_price"]) - float(pos["lowest_price"]))
                                net_move = abs(ltp - avg_price)
                                if range_pts <= 6.0 and net_move <= 4.0:
                                    logger.info(
                                        f"THETA PROTECTION: Exiting {symbol}. Stagnant for {int(hold_time)}s (range={range_pts:.1f}pt, move={net_move:.1f}pt)."
                                    )
                                    exit_request = {
                                        "action": side,
                                        "symbol": symbol,
                                        "qty": abs(qty),
                                        "confidence": 100,
                                        "reason": "Theta Protection Auto-Exit (>15m stagnant option)",
                                    }
                                    break

                        if exit_request is None and positions:
                            updated_positions = positions
                            await redis_db.set_json("PAPER_POSITIONS", updated_positions)

                    # Execute exit OUTSIDE position snapshot write so stale quantities never overwrite Redis!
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

            await asyncio.sleep(1.0)

    async def _trigger_kill_switch(self):
        async with self._exec_lock:
            await self._trigger_kill_switch_unlocked()

    async def _trigger_kill_switch_unlocked(self):
        """Fires emergency liquidation safely without racing or deadlocking `_exec_lock`."""
        self.is_halted = True
        logger.critical("KILL SWITCH INITIATED: Liquidating all open positions at market!")

        if self.mode == "PAPER":
            pos_raw = await redis_db.redis.get("PAPER_POSITIONS")
            if pos_raw:
                positions = json.loads(pos_raw)
                self.is_halted = False
                for symbol, pos in list(positions.items()):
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
            if self.groww_router:
                await self.groww_router.close_all_positions()
            if self.dhan_router:
                await self.dhan_router.close_all_positions()

        await self.sync_execution_state()

    async def shutdown(self):
        self.is_halted = True
        if self.groww_router:
            await self.groww_router.shutdown()
        if self.dhan_router:
            await self.dhan_router.shutdown()
