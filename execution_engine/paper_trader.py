import asyncio
import logging
import json
import uuid
import time
from typing import Dict, Any, Optional
from core.redis_client import redis_db

logger = logging.getLogger(__name__)

class PaperTrader:
    """
    Paper Trading Execution Engine.
    Simulates real market fills by matching against live top-of-book (Bid/Ask).
    Incorporates slippage penalties and tracks simulated PnL in SQLite/CSV.
    """
    def __init__(self):
        self.open_positions: Dict[str, Dict[str, Any]] = {}
        self.trade_log = []
        self.slippage_bps = 2  # 2 basis points slippage for Nifty options

    async def hydrate_from_redis(self):
        """Synchronizes in-memory position book with Redis PAPER_POSITIONS so restarts preserve entry avg_price & PnL."""
        saved = await redis_db.get_json("PAPER_POSITIONS")
        if isinstance(saved, dict):
            self.open_positions = saved
        
    async def get_live_quote(self, symbol: str) -> Optional[Dict[str, Any]]:
        """Fetches the absolute latest tick data from Redis, normalizing optional LTP:/OPT: prefixes."""
        clean_sym = symbol[4:] if symbol.startswith("LTP:") else symbol
        candidates = [f"LTP:{clean_sym}"]
        if not clean_sym.startswith(("OPT:", "INDEX:", "FUT:", "EQ:")):
            if clean_sym.startswith("BANKNIFTY") and (clean_sym.endswith("CE") or clean_sym.endswith("PE")):
                strike_part = clean_sym[len("BANKNIFTY"):]
                candidates.append(f"LTP:OPT:BANKNIFTY:{strike_part}")
            elif clean_sym.startswith("NIFTY") and (clean_sym.endswith("CE") or clean_sym.endswith("PE")):
                strike_part = clean_sym[len("NIFTY"):]
                candidates.append(f"LTP:OPT:NIFTY:{strike_part}")
        for key in candidates:
            tick = await redis_db.get_json(key)
            if tick:
                return tick
        return None

    @staticmethod
    def _extract_top_of_book(tick: Dict[str, Any], side: str) -> float:
        """Extracts best ask (for BUY) or best bid (for SELL) across Upstox/NSE/legacy depth schemas."""
        ltp = float(tick.get("ltp") or 0.0)
        depth = tick.get("bid_ask") or {}
        levels = depth.get("depth") if isinstance(depth, dict) else None

        if side.upper() == "BUY":
            direct_ask = float(tick.get("ask") or 0.0)
            if direct_ask > 0:
                return direct_ask
            if isinstance(levels, list) and levels:
                lvl_ask = float(levels[0].get("askP") or levels[0].get("askPrice") or 0.0)
                if lvl_ask > 0:
                    return lvl_ask
            asks = depth.get("asks", []) if isinstance(depth, dict) else []
            if asks:
                legacy_ask = float(asks[0].get("price") or 0.0)
                if legacy_ask > 0:
                    return legacy_ask
            return ltp

        direct_bid = float(tick.get("bid") or 0.0)
        if direct_bid > 0:
            return direct_bid
        if isinstance(levels, list) and levels:
            lvl_bid = float(levels[0].get("bidP") or levels[0].get("bidPrice") or 0.0)
            if lvl_bid > 0:
                return lvl_bid
        bids = depth.get("bids", []) if isinstance(depth, dict) else []
        if bids:
            legacy_bid = float(bids[0].get("price") or 0.0)
            if legacy_bid > 0:
                return legacy_bid
        return ltp

    @staticmethod
    def _parse_opt_contract(symbol: str) -> tuple[str, int, str]:
        """Extracts (underlying, strike, side) from canonical OPT:<IDX>:<STRIKE><CE|PE> symbol."""
        parts = str(symbol or "").upper().split(":")
        core = parts[-1]
        opt_side = "CE" if core.endswith("CE") else "PE" if core.endswith("PE") else ""
        strike_str = core[:-2] if opt_side else ""
        idx = parts[1] if len(parts) >= 3 else ("BANKNIFTY" if "BANK" in core else "NIFTY")
        return idx, (int(strike_str) if strike_str.isdigit() else 0), opt_side

    def _has_matching_long_hedge(self, short_symbol: str, qty: int) -> bool:
        """Verifies a protective long wing of the same underlying & option type (>= qty) is held in PAPER."""
        s_idx, s_strike, s_side = self._parse_opt_contract(short_symbol)
        if not s_side or s_strike <= 0:
            return False
        for sym, pos in self.open_positions.items():
            if sym.upper() == short_symbol.upper():
                continue
            nq = int((pos or {}).get("net_qty") or 0)
            if nq < qty:
                continue
            h_idx, h_strike, h_side = self._parse_opt_contract(sym)
            if h_idx != s_idx or h_side != s_side or h_strike <= 0:
                continue
            if (s_side == "PE" and h_strike < s_strike) or (s_side == "CE" and h_strike > s_strike):
                return True
        return False

    async def place_order(
        self,
        symbol: str,
        qty: int,
        side: str,
        order_type: str = "MKT",
        price: float = 0.0,
        allow_hedged_short: bool = False,
    ) -> tuple[Optional[str], float]:
        """
        Simulates an order execution based on REAL live order book depth.
        Enforces strict Long-Only Option Buying protection unless an equal/greater protective OTM wing
        is already verified in open positions via `allow_hedged_short=True`.
        Returns (order_id, realized_pnl_for_this_trade).
        """
        tick = await self.get_live_quote(symbol)
        # Always synchronize with Redis PAPER_POSITIONS before evaluating fills or exits
        await self.hydrate_from_redis()

        side_u = side.upper()
        if not tick:
            existing_pos = self.open_positions.get(symbol) or {}
            fallback_px = float(price or existing_pos.get("current_ltp") or existing_pos.get("avg_price") or 0.0)
            if side_u == "SELL" and fallback_px > 0 and not allow_hedged_short:
                tick = {"ltp": fallback_px}
            else:
                logger.error(f"PaperTrade: Cannot execute {symbol}, no live tick available.")
                return None, 0.0
        if side_u == "SELL":
            existing_qty = int((self.open_positions.get(symbol) or {}).get("net_qty", 0) or 0)
            if existing_qty <= 0:
                if not allow_hedged_short or not self._has_matching_long_hedge(symbol, qty):
                    logger.warning(f"PaperTrade Blocked: Cannot SELL {symbol} without verified long wing hedge (net_qty={existing_qty}).")
                    return None, 0.0
            elif qty > existing_qty:
                logger.warning(f"PaperTrade Clamped: Reducing SELL {symbol} qty {qty} -> {existing_qty} to avoid accidental short flip.")
                qty = existing_qty

        ltp = float(tick.get("ltp") or price or 0.0)
        if side_u == "BUY":
            best_ask = self._extract_top_of_book(tick, "BUY") or ltp
            fill_price = best_ask * (1 + (self.slippage_bps / 10000))
        else:
            best_bid = self._extract_top_of_book(tick, "SELL") or ltp
            fill_price = best_bid * (1 - (self.slippage_bps / 10000))

        fill_price = round(fill_price, 2)
        order_id = f"PAPER_{uuid.uuid4().hex[:8].upper()}"

        logger.info(f"PAPER FILL: {side_u} {qty} {symbol} @ ₹{fill_price} (Order: {order_id})")

        # Update internal positions
        trade_pnl = await self._update_position(symbol, qty, side_u, fill_price)

        return order_id, trade_pnl

    async def _update_position(self, symbol: str, qty: int, side: str, fill_price: float) -> float:
        """Maintains the simulated position book and calculates realized PnL. Returns the PnL of this specific trade."""
        if symbol not in self.open_positions:
            self.open_positions[symbol] = {
                "net_qty": 0,
                "avg_price": 0.0,
                "current_ltp": fill_price,
                "realized_pnl": 0.0,
                "unrealized_pnl": 0.0,
                "entry_time": time.time(),
            }

        pos = self.open_positions[symbol]

        # Calculate new net qty and average price
        prev_qty = int(pos.get("net_qty", 0) or 0)
        prev_avg = float(pos.get("avg_price", 0.0) or 0.0)

        trade_qty = qty if side.upper() == "BUY" else -qty
        new_qty = prev_qty + trade_qty

        trade_pnl = 0.0

        if prev_qty == 0:
            # New position
            pos["avg_price"] = fill_price
            pos["entry_time"] = time.time()
            pos["highest_price"] = fill_price
            pos["lowest_price"] = fill_price
        elif (prev_qty > 0 and trade_qty > 0) or (prev_qty < 0 and trade_qty < 0):
            # Adding to position
            total_value = (abs(prev_qty) * prev_avg) + (abs(trade_qty) * fill_price)
            pos["avg_price"] = total_value / abs(new_qty)
        else:
            # Reducing or closing position
            closed_qty = min(abs(prev_qty), abs(trade_qty))

            # Realized PnL Calculation
            if prev_qty > 0: # We were long, now selling
                pnl = (fill_price - prev_avg) * closed_qty
            else: # We were short, now buying
                pnl = (prev_avg - fill_price) * closed_qty

            trade_pnl = round(pnl, 2)
            pos["realized_pnl"] = round(float(pos.get("realized_pnl", 0.0) or 0.0) + trade_pnl, 2)

            # If reversed
            if abs(trade_qty) > abs(prev_qty):
                pos["avg_price"] = fill_price

        pos["net_qty"] = new_qty
        pos["current_ltp"] = fill_price
        pos["unrealized_pnl"] = 0.0 if new_qty == 0 else round((fill_price - pos["avg_price"]) * new_qty, 2)
        pos["updated_at"] = time.time()

        # Log the trade internally
        self.trade_log.append({
            "timestamp": time.time(),
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "fill_price": fill_price,
            "realized_pnl": round(trade_pnl, 2),
        })

        # Remove flat positions cleanly so Redis never retains zero-qty ghosts
        if new_qty == 0:
            self.open_positions.pop(symbol, None)

        # Save state to Redis so UI can render it
        await redis_db.set_json("PAPER_POSITIONS", self.open_positions)
        return trade_pnl
        
    async def place_hedged_credit_spread(
        self,
        long_hedge_symbol: str,
        short_symbol: str,
        qty: int,
        max_wing_width: int = 200,
        max_loss_inr: float = 1800.0,
    ) -> Dict[str, Any]:
        """
        Executes a defined-risk credit spread in Paper mode strictly HEDGE-FIRST:
        1. Buys protective OTM wing first and verifies fill.
        2. Only then sells short leg inside `max_wing_width`; rolls back wing on failure.
        3. Tags both legs as ONE paired spread so RiskManager never stops out the wing alone.
        """
        l_idx, l_k, l_side = self._parse_opt_contract(long_hedge_symbol)
        s_idx, s_k, s_side = self._parse_opt_contract(short_symbol)
        wing_cap = max_wing_width * 2 if s_idx == "BANKNIFTY" else max_wing_width
        wing_w = abs(s_k - l_k)
        valid_wing = (
            l_idx == s_idx and l_side == s_side and l_side in ("CE", "PE")
            and 0 < wing_w <= wing_cap
            and ((s_side == "PE" and l_k < s_k) or (s_side == "CE" and l_k > s_k))
        )
        if not valid_wing or qty <= 0:
            return {"ok": False, "error": "INVALID_SPREAD_GEOMETRY"}

        long_oid, _ = await self.place_order(long_hedge_symbol, qty, "BUY", "MKT")
        if not long_oid:
            return {"ok": False, "error": "HEDGE_WING_BUY_FAILED"}
        long_fill = float((self.open_positions.get(long_hedge_symbol) or {}).get("avg_price") or 0.0)

        short_oid, _ = await self.place_order(short_symbol, qty, "SELL", "MKT", allow_hedged_short=True)
        if not short_oid:
            # Atomic rollback: never leave an orphaned leg if short leg fails
            await self.place_order(long_hedge_symbol, qty, "SELL", "MKT")
            return {"ok": False, "error": "SHORT_LEG_FAILED_WING_ROLLEDBACK"}
        short_fill = float((self.open_positions.get(short_symbol) or {}).get("avg_price") or 0.0)

        pair_id = f"SPREAD_{uuid.uuid4().hex[:8].upper()}"
        if long_hedge_symbol in self.open_positions:
            self.open_positions[long_hedge_symbol].update({
                "spread_pair_id": pair_id,
                "spread_role": "HEDGE_WING",
                "paired_symbol": short_symbol,
                "spread_max_loss_inr": float(max_loss_inr),
            })
        if short_symbol in self.open_positions:
            self.open_positions[short_symbol].update({
                "spread_pair_id": pair_id,
                "spread_role": "SHORT_LEG",
                "paired_symbol": long_hedge_symbol,
                "spread_max_loss_inr": float(max_loss_inr),
            })
        await redis_db.set_json("PAPER_POSITIONS", self.open_positions)

        return {
            "ok": True,
            "pair_id": pair_id,
            "long_order_id": long_oid,
            "short_order_id": short_oid,
            "long_fill": long_fill,
            "short_fill": short_fill,
            "net_credit": round(short_fill - long_fill, 2),
            "wing_width": wing_w,
        }

    async def close_hedged_credit_spread(self, short_symbol: str, long_hedge_symbol: str, qty: int) -> Dict[str, Any]:
        """Closes SHORT leg FIRST, verifies exit, and only then closes protective OTM BUY wing."""
        buy_oid, pnl_short = await self.place_order(short_symbol, qty, "BUY", "MKT")
        if not buy_oid:
            return {"ok": False, "error": "SHORT_COVER_FAILED_KEPT_HEDGE"}
        sell_oid, pnl_long = await self.place_order(long_hedge_symbol, qty, "SELL", "MKT")
        return {
            "ok": bool(sell_oid),
            "short_close_id": buy_oid,
            "long_close_id": sell_oid,
            "total_pnl": round(pnl_short + pnl_long, 2),
        }

    async def close_all_positions(self) -> bool:
        """Paper Trade Kill Switch: Closes SHORT legs BEFORE LONG protective wings to stay hedged."""
        logger.critical("PAPER KILL SWITCH: Liquidating all open positions cleanly (shorts first, then long wings)!")
        await self.hydrate_from_redis()
        short_items = [(s, abs(int(p["net_qty"]))) for s, p in list(self.open_positions.items()) if int(p.get("net_qty") or 0) < 0]
        long_items = [(s, abs(int(p["net_qty"]))) for s, p in list(self.open_positions.items()) if int(p.get("net_qty") or 0) > 0]
        for sym, q in short_items:
            await self.place_order(sym, q, "BUY", "MKT")
        if long_items:
            await asyncio.gather(*[self.place_order(sym, q, "SELL", "MKT") for sym, q in long_items])
        logger.critical("Paper Portfolio Liquidated.")
        return True
