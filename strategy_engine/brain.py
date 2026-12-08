import asyncio
import logging
import time
import datetime
from typing import Any, Dict, Optional
import pytz
from core.config import settings
from strategy_engine.state_builder import (
    StateBuilder,
    build_closed_session_fallback_decision,
    get_active_market_window_status,
    get_market_session_context,
    is_decision_stale_for_session,
)
from strategy_engine.llm_client import LLMClient
from strategy_engine.risk_manager import RiskManager
from core.redis_client import redis_db

logger = logging.getLogger(__name__)

class StrategyBrain:
    """
    The core Slow Loop of the trading system.
    Runs every 1-5 seconds.
    Compresses Redis state -> Queries LLM -> Validates Risk -> Executes Trade.
    """
    def __init__(self, mode: str = "PAPER"):
        self.mode = mode
        self.polling_interval = 15.0  # Adapted dynamically: 2s open market, 15s off-hours
        self.is_running = False
        self._monitor_task = None
        self.last_state_hash: str = ""
        self.last_llm_call: float = 0.0
        self.last_closed_llm_call: float = 0.0
        self.closed_llm_interval_seconds: float = 3600.0  # Strict 1-hour cadence during closed market
        self._last_failed_window_ts: Dict[str, float] = {}
        self._was_breakout_hot: bool = False
        
        self.state_builder = StateBuilder()
        self.llm_client = LLMClient()
        self.risk_manager = RiskManager(mode=self.mode)

    @staticmethod
    def compute_live_eval_timing(
        state_dict: Optional[Dict[str, Any]],
        has_open_positions: bool,
    ) -> tuple[bool, float]:
        """
        Event-driven LLM pacing:
        - Open position: 10s cadence for fast trailing / exit protection.
        - Active breakout/squeeze (ORB breakout + momentum/CVD, writer unwinding,
          short-gamma cascade, or >=88 scorecard conviction): 12s fast sniper scan.
        - Quiet chop / balanced range: 35s cadence to save RPM & tokens.
        """
        if not isinstance(state_dict, dict) or not state_dict:
            return False, 10.0 if has_open_positions else 35.0

        qi = state_dict.get("quant_intel") or {}
        of = state_dict.get("orderflow") or {}
        indices = state_dict.get("indices") or {}
        summary = ((state_dict.get("factor_scorecard") or {}).get("summary_metrics") or {})

        oi_unwind = str(qi.get("oi_unwind_signal") or "NONE").upper()
        brk_ovr = str(qi.get("breakout_momentum_override") or "NONE").upper()
        gamma_reg = str(qi.get("gamma_regime") or "").upper()
        score_conv = float(summary.get("quant_conviction_score") or 0.0)

        idx_hot = False
        for idx_key, cvd_key, scale in (("NIFTY50", "delta_nifty_cvd_1m", 1.0), ("BANKNIFTY", "delta_banknifty_cvd_1m", 2.5)):
            st = (indices.get(idx_key) or {}).get("short_term") or {}
            orb_state = str(st.get("orb_state") or "").upper()
            mom5 = abs(float(st.get("momentum_5m_pts") or 0.0))
            dcvd = abs(int(of.get(cvd_key) or 0))
            if orb_state in ("ABOVE_ORB_HIGH", "BELOW_ORB_LOW") and (mom5 >= (12.0 * scale) or dcvd >= 3000):
                idx_hot = True
                break

        breakout_hot = (
            oi_unwind in ("CALL_WRITERS_UNWINDING", "PUT_WRITERS_UNWINDING")
            or brk_ovr in ("CALL_BREAKOUT_ADX_WAIVED", "PUT_BREAKOUT_ADX_WAIVED")
            or gamma_reg == "SHORT_GAMMA_ACCELERATOR"
            or score_conv >= 88.0
            or idx_hot
        )
        if has_open_positions:
            return breakout_hot, 10.0
        return breakout_hot, (12.0 if breakout_hot else 35.0)

    async def _stamp_closed_llm_ts(self, now_ts: float) -> None:
        """Records off-hours LLM timestamp in memory & Redis so 1-hour spacing survives restarts."""
        self.last_llm_call = now_ts
        self.last_closed_llm_call = now_ts
        try:
            await redis_db.redis.set("SYSTEM:LAST_CLOSED_LLM_TS", str(now_ts), ex=86400)
        except Exception:
            pass

    @staticmethod
    def should_trigger_closed_llm(
        now_ist: datetime.datetime,
        session_ctx: Dict[str, Any],
        last_closed_ts: float,
        existing_signal: Optional[Dict[str, Any]],
        interval_seconds: float = 3600.0,
    ) -> bool:
        """
        Enforces strict 1-hour closed-market LLM cadence 24/7 while reserving
        08:30 AM (PRE_MARKET_830) and 09:00 AM (PRE_OPEN) transitions cleanly.
        """
        cur_mins = now_ist.hour * 60 + now_ist.minute
        cur_session_name = str(session_ctx.get("market_session") or "")
        elapsed = (now_ist.timestamp() - last_closed_ts) if last_closed_ts > 0 else float("inf")

        near_premarket_830 = (
            not session_ctx.get("is_weekend")
            and not session_ctx.get("is_holiday")
            and (7 * 60 + 45) <= cur_mins < (8 * 60 + 30)
            and last_closed_ts > 0
            and elapsed < (interval_seconds * 2.0)
        )
        if near_premarket_830:
            return False

        preopen_transition = (
            cur_session_name == "PRE_OPEN"
            and str((existing_signal or {}).get("market_session") or "") != "PRE_OPEN"
        )
        if preopen_transition:
            return True

        return last_closed_ts <= 0.0 or elapsed >= interval_seconds

    async def start(self):
        """Initializes the Brain and begins the trading loop."""
        logger.info(f"INITIALIZING AI BRAIN IN [{self.mode}] MODE USING [DUAL-BRAIN CONSENSUS]")
        
        if not await self.risk_manager.initialize():
            logger.critical("Failed to arm Risk Manager. System cannot start.")
            return

        await self.llm_client.publish_status()
        self.is_running = True
        logger.info(f"AI Brain Online. Polling every {self.polling_interval} seconds.")

        # Start the Fast Loop in the background for Trailing SL & Theta Protection
        if self._monitor_task is None or self._monitor_task.done():
            self._monitor_task = asyncio.create_task(self.risk_manager.monitor_open_positions())

        import json
        import hashlib

        while self.is_running:
            try:
                start_time = time.time()

                # 1. State Compression (Eyes)
                state_dict = await self.state_builder.build_market_state_dict()
                market_state = json.dumps(state_dict, separators=(",", ":")) if state_dict else "{}"
                await redis_db.redis.set("FULL_MARKET_STATE", market_state)

                session_ctx = state_dict.get("session_context") or get_market_session_context()
                is_open = bool(session_ctx.get("is_market_open", False))
                is_active_win, secs_to_active = get_active_market_window_status()
                analysis_window = state_dict.get("analysis_window", None)
                server_factor_audit = state_dict.get("factor_scorecard")
                self.polling_interval = 2.0 if is_active_win else 15.0

                system_prompt = await self.state_builder.get_system_prompt(
                    is_open=is_open,
                    analysis_window=analysis_window,
                    session_ctx=session_ctx,
                )

                state_hash = hashlib.md5(market_state.encode()).hexdigest()
                ref_opt_quotes: dict[str, float] = {}
                try:
                    raw_chain = ((state_dict.get("options_data") or {}).get("chain") or {})
                    for idx_k, und_k in (("NIFTY", "NIFTY"), ("BANKNIFTY", "BANKNIFTY")):
                        for sk, sv in (raw_chain.get(idx_k) or {}).items():
                            ltp_v = float((sv or {}).get("ltp") or 0.0)
                            if ltp_v > 0:
                                ref_opt_quotes[f"OPT:{und_k}:{str(sk).upper()}"] = ltp_v
                except Exception:
                    pass
                raw_portfolio = state_dict.get("portfolio") or {}
                has_open_positions = any(
                    abs(int(p.get("net_qty", p.get("qty", 0)) or 0)) > 0
                    for p in raw_portfolio.values()
                ) if isinstance(raw_portfolio, dict) else False

                time_since_last_call = time.time() - self.last_llm_call
                decision = None
                is_analysis_call = False
                should_call_llm = False

                prev_decision = await redis_db.get_json("DECISION:LATEST")
                # Always recompute live execution state (cooldown countdown, market_session, capital) before LLM evaluation
                exec_state = await self.risk_manager.sync_execution_state()
                decision_stale = is_decision_stale_for_session(
                    prev_decision, session_ctx, has_open_positions=has_open_positions
                )
                llm_prev = None if decision_stale else prev_decision
                tripartite_payload = (
                    self.state_builder.build_tripartite_llm_payload(
                        state_dict,
                        previous_decision=llm_prev,
                        execution_state=exec_state,
                    )
                    if state_dict
                    else "{}"
                )

                tz = pytz.timezone("Asia/Kolkata")
                now_ist = datetime.datetime.now(tz)
                today_str = session_ctx.get("trade_date") or now_ist.date().isoformat()

                if analysis_window:
                    ran_key = f"ANALYSIS_RAN:{analysis_window}:{today_str}"
                    already_ran = await redis_db.redis.get(ran_key)
                    win_fail_ts = float(self._last_failed_window_ts.get(analysis_window, 0.0) or 0.0)
                    win_cooldown_ok = win_fail_ts <= 0.0 or (time.time() - win_fail_ts) >= 120.0
                    if not already_ran and win_cooldown_ok:
                        logger.info(f"Triggering Scheduled Market Analysis: {analysis_window}")
                        self.last_llm_call = time.time()
                        should_call_llm = True
                        decision = await self.llm_client.get_decision(
                            system_prompt,
                            tripartite_payload,
                            session_ctx=session_ctx,
                            server_factor_audit=server_factor_audit,
                            has_open_position=has_open_positions,
                        )
                        if decision:
                            self._last_failed_window_ts.pop(analysis_window, None)
                            await self._stamp_closed_llm_ts(time.time())
                            await redis_db.redis.set(ran_key, "1", ex=86400)
                            history_raw = await redis_db.redis.get("LATEST_MARKET_ANALYSIS")
                            history = json.loads(history_raw) if history_raw else []
                            if not isinstance(history, list):
                                history = [history]
                            history.append({
                                "window": analysis_window,
                                "time": now_ist.isoformat(),
                                "analysis": decision,
                            })
                            history = history[-3:]
                            await redis_db.redis.set("LATEST_MARKET_ANALYSIS", json.dumps(history))
                        else:
                            self._last_failed_window_ts[analysis_window] = time.time()
                        is_analysis_call = True
                    else:
                        logger.debug(f"Scheduled window {analysis_window} already handled/cooling down for {today_str}; skipping duplicate LLM call.")
                elif not is_open:
                    # Trigger automatic once-daily EOD closing archival after 15:42 IST on non-holiday weekdays
                    if (
                        not session_ctx.get("is_weekend")
                        and not session_ctx.get("is_holiday")
                        and (now_ist.hour > 15 or (now_ist.hour == 15 and now_ist.minute >= 42))
                    ):
                        eod_key = f"EOD_RAN:{today_str}"
                        if not await redis_db.redis.get(eod_key) and state_dict:
                            try:
                                from data_ingestion.eod_summarizer import EODSummarizer

                                await EODSummarizer().generate_and_save_eod_snapshot()
                                await redis_db.redis.set(eod_key, "1", ex=86400)
                            except Exception as eod_err:
                                logger.debug(f"Auto EOD snapshot skipped: {eod_err}")

                    existing_signal = await redis_db.get_json("LATEST_AI_SIGNAL")
                    signal_stale = is_decision_stale_for_session(
                        existing_signal, session_ctx, has_open_positions=has_open_positions
                    )
                    now_ts = time.time()
                    redis_closed_ts_raw = await redis_db.redis.get("SYSTEM:LAST_CLOSED_LLM_TS")
                    try:
                        redis_closed_ts = float(redis_closed_ts_raw) if redis_closed_ts_raw else 0.0
                    except (TypeError, ValueError):
                        redis_closed_ts = 0.0
                    last_closed_ts = max(self.last_closed_llm_call, redis_closed_ts)
                    elapsed_closed = (now_ts - last_closed_ts) if last_closed_ts > 0 else float("inf")
                    cur_session_name = str(session_ctx.get("market_session") or "")

                    closed_due = bool(state_dict) and self.should_trigger_closed_llm(
                        now_ist=now_ist,
                        session_ctx=session_ctx,
                        last_closed_ts=last_closed_ts,
                        existing_signal=existing_signal,
                        interval_seconds=self.closed_llm_interval_seconds,
                    )
                    if closed_due and (self.last_llm_call == 0.0 or (now_ts - self.last_llm_call) >= 120.0):
                        self.last_llm_call = now_ts
                        should_call_llm = True
                        decision = await self.llm_client.get_decision(
                            system_prompt,
                            tripartite_payload,
                            session_ctx=session_ctx,
                            server_factor_audit=server_factor_audit,
                            has_open_position=has_open_positions,
                        )
                        if decision:
                            await self._stamp_closed_llm_ts(time.time())
                            if session_ctx.get("market_session"):
                                decision.setdefault("trade_date", session_ctx.get("trade_date"))
                                decision["market_session"] = session_ctx.get("market_session")
                        elif signal_stale:
                            decision = build_closed_session_fallback_decision(state_dict, exec_state)
                        is_analysis_call = True
                    elif state_dict and signal_stale:
                        # Zero-token deterministic refresh while waiting for next 1-hour LLM window (or 08:30 AM)
                        decision = build_closed_session_fallback_decision(state_dict, exec_state)
                        is_analysis_call = True
                    else:
                        next_mins = max(0, int((self.closed_llm_interval_seconds - elapsed_closed) // 60)) if last_closed_ts > 0 else 60
                        logger.debug(f"Market closed ({cur_session_name}). Skipping LLM call (next 1h briefing in ~{next_mins}m).")
                else:
                    breakout_hot, eval_interval = self.compute_live_eval_timing(state_dict, has_open_positions)
                    just_ignited = (not self._was_breakout_hot) and breakout_hot and time_since_last_call >= 8.0
                    self._was_breakout_hot = breakout_hot
                    if decision_stale or time_since_last_call >= eval_interval or just_ignited:
                        should_call_llm = True
                        self.last_state_hash = state_hash
                        self.last_llm_call = time.time()
                        decision = await self.llm_client.get_decision(
                            system_prompt,
                            tripartite_payload,
                            session_ctx=session_ctx,
                            server_factor_audit=server_factor_audit,
                            has_open_position=has_open_positions,
                        )
                    else:
                        logger.debug(f"Throttling LLM query to preserve rate limits (Next call in {eval_interval - time_since_last_call:.1f}s)")

                if decision:
                    if is_open and not is_analysis_call:
                        # Run Risk Gauntlet BEFORE finalizing persistence so risk_controls reflect final approval
                        orig_action = str(decision.get("action") or "OBSERVE").upper()
                        idx_k = "BANKNIFTY" if "BANK" in (str(decision.get("symbol") or "") + str(decision.get("instrument") or "")).upper() else "NIFTY50"
                        decision["_session_ctx"] = session_ctx
                        decision["_data_age_seconds"] = (state_dict.get("data_sources") or {}).get("data_age_seconds")
                        decision["_ref_opt_quotes"] = ref_opt_quotes
                        decision["_short_term"] = ((state_dict.get("indices") or {}).get(idx_k) or {}).get("short_term") or {}
                        decision["_quant_intel"] = state_dict.get("quant_intel") or {}
                        decision["_orderflow"] = state_dict.get("orderflow") or {}
                        await self.risk_manager.process_decision(decision)
                        for tmp_k in ("_session_ctx", "_data_age_seconds", "_ref_opt_quotes", "_short_term", "_quant_intel", "_orderflow"):
                            decision.pop(tmp_k, None)
                        if orig_action in ("ENTER_CALL", "ENTER_PUT", "BUY") and not (decision.get("risk_controls") or {}).get("execution_authorized"):
                            decision["blocked_action"] = orig_action
                            decision["action"] = "OBSERVE"
                            decision["lots"] = 0
                            decision["qty"] = 0
                            decision["entry_confidence"] = 0
                            decision["symbol"] = ""

                    # Never allow a slow in-flight LLM HOLD response to overwrite flat post-SL state
                    if str(decision.get("action") or "").upper() == "HOLD":
                        pos_k_now = f"{getattr(self.risk_manager, 'mode', 'PAPER')}_POSITIONS"
                        live_pos_now = await redis_db.get_json(pos_k_now) or {}
                        if not any(abs(int((p or {}).get("net_qty", 0) or 0)) > 0 for p in live_pos_now.values()):
                            decision["action"] = "OBSERVE"
                            decision["symbol"] = ""
                            decision["lots"] = 0
                            decision["qty"] = 0
                            decision["entry_confidence"] = 0
                            decision["reason"] = f"[FLAT POST-EXIT HOLD NORMALIZED TO OBSERVE] {decision.get('reason', '')}"

                    await redis_db.set_json("LATEST_AI_SIGNAL", decision)
                    await redis_db.set_json("DECISION:LATEST", decision)
                    dec_id = decision.get("decision_id") or f"DEC_{today_str}_{int(time.time())}"
                    await redis_db.set_json(f"DECISION:HISTORY:{dec_id}", decision, ex=86400)

                    timeline_key = f"DECISION:TIMELINE:{today_str}"
                    timeline = await redis_db.get_json(timeline_key) or []
                    if not isinstance(timeline, list):
                        timeline = []
                    timeline.append({
                        "decision_id": dec_id,
                        "timestamp": decision.get("timestamp"),
                        "action": decision.get("action"),
                        "symbol": decision.get("symbol"),
                        "confidence": decision.get("confidence"),
                        "provider": decision.get("provider"),
                    })
                    await redis_db.set_json(timeline_key, timeline[-120:], ex=86400)

                    if is_analysis_call:
                        logger.info(f"ANALYSIS REPORT GENERATED: {decision.get('reason')}")
                    else:
                        logger.info(f"LLM DECISION [{decision.get('provider')}]: {decision.get('action')} {decision.get('symbol')} ({decision.get('confidence')}%)")
                elif should_call_llm:
                    logger.warning("LLM returned no valid decision this cycle (check SYSTEM:LLM_STATUS).")
                    
                # 4. Latency tracking
                latency = time.time() - start_time
                logger.debug(f"Slow Loop Cycle Time: {latency:.2f}s")
                
                # Dynamic sleep to maintain exact polling interval & wake up promptly at 08:30 AM IST
                sleep_time = max(0.1, self.polling_interval - latency)
                if not is_active_win and secs_to_active > 0:
                    sleep_time = min(sleep_time, max(1.0, secs_to_active))
                await asyncio.sleep(sleep_time)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Strategy Brain Exception: {e}")
                await asyncio.sleep(self.polling_interval)

    async def stop(self):
        self.is_running = False
        if self._monitor_task and not self._monitor_task.done():
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
        await self.risk_manager.shutdown()
        await self.llm_client.shutdown()
        logger.info("AI Brain Offline.")
