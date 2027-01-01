import asyncio
import logging
import time
import datetime
from typing import Any, Dict, List, Optional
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
from strategy_engine.orb_trend_day import VALIDATED_PLAYBOOKS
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
        self._state_publisher_task = None
        self._latest_state_dict: Dict[str, Any] = {}
        self._latest_state_ts: float = 0.0
        self.last_state_hash: str = ""
        self.last_llm_call: float = 0.0
        self.last_closed_llm_call: float = 0.0
        self.closed_llm_interval_seconds: float = 3600.0  # Strict 1-hour cadence during closed market
        self._last_failed_window_ts: Dict[str, float] = {}
        self._was_breakout_hot: bool = False
        self._last_fasttrack_ts: float = 0.0
        self._last_eval_completed_ts: float = 0.0
        self.fasttrack_enabled: bool = bool(settings.QUANT_FASTTRACK_ENABLED)
        self.fasttrack_require_llm: bool = bool(getattr(settings, "QUANT_FASTTRACK_REQUIRE_LLM", True))
        self.fasttrack_llm_timeout_s: float = 30.0 if self.fasttrack_require_llm else 1.5

        self.state_builder = StateBuilder()
        self.llm_client = LLMClient()
        self.risk_manager = RiskManager(mode=self.mode)

    @staticmethod
    def _normalize_blocked_entry_decision(
        decision: Dict[str, Any],
        orig_action: str,
        block_reasons: Optional[List[str]] = None,
    ) -> bool:
        """
        Normalizes a risk-blocked entry into OBSERVE while zeroing only entry_confidence
        and preserving directional confidence so subsequent LLM cycles do not anchor at 0%.
        Returns True if persistence should be skipped because an open position already exists.
        """
        blk = list(block_reasons if block_reasons is not None else ((decision.get("risk_controls") or {}).get("block_reasons") or []))
        skip_dup = "OPEN_POSITION_ACTIVE" in blk
        decision["blocked_action"] = orig_action
        decision["action"] = "OBSERVE"
        decision["lots"] = 0
        decision["qty"] = 0
        decision["confidence"] = int(
            round(max(0.0, min(100.0, float(decision.get("direction_confidence") or decision.get("confidence") or 0))))
        )
        decision["entry_confidence"] = 0
        decision["symbol"] = ""
        return skip_dup

    @staticmethod
    def _extract_index_spots(state_dict: Optional[Dict[str, Any]]) -> Dict[str, float]:
        """Captures current NIFTY50 and BANKNIFTY spot prices prior to an async LLM call."""
        indices = (state_dict or {}).get("indices") if isinstance(state_dict, dict) else {}
        if not isinstance(indices, dict):
            return {}
        spots: Dict[str, float] = {}
        for k in ("NIFTY50", "BANKNIFTY"):
            try:
                val = float((indices.get(k) or {}).get("ltp") or 0.0)
            except (TypeError, ValueError):
                val = 0.0
            if val > 0:
                spots[k] = val
        return spots

    @staticmethod
    def _evaluate_llm_entry_freshness(
        decision: Dict[str, Any],
        orig_action: str,
        req_ts: float,
        req_spots: Dict[str, float],
        live_state: Optional[Dict[str, Any]],
        max_latency_s: float = 50.0,
    ) -> Optional[str]:
        """
        Rejects new LLM entry signals whose reasoning exceeded safe latency or whose underlying
        index moved materially away from the prompt snapshot while waiting for failover.
        """
        if req_ts <= 0:
            return None
        entry_actions = {
            "ENTER_CALL", "ENTER_PUT", "BUY",
            "SELL_CALL", "SELL_PUT", "SELL_TO_OPEN", "CREDIT_SPREAD", "IRON_CONDOR",
        }
        if orig_action not in entry_actions:
            return None
        prov = str(decision.get("provider") or "").lower()
        if prov in ("quant_alpha_fasttrack", "orb_trend_day", "system"):
            return None

        elapsed_s = max(0.0, time.time() - req_ts)
        if elapsed_s > max_latency_s:
            return f"STALE_LLM_TIMEOUT:{int(elapsed_s)}s>{int(max_latency_s)}s"

        sym_u = (str(decision.get("symbol") or "") + " " + str(decision.get("instrument") or "")).upper()
        idx_k = "BANKNIFTY" if "BANK" in sym_u else "NIFTY50"
        scale = 2.5 if idx_k == "BANKNIFTY" else 1.0
        spot_before = float(req_spots.get(idx_k) or 0.0)
        try:
            spot_after = float((((live_state or {}).get("indices") or {}).get(idx_k) or {}).get("ltp") or 0.0)
        except (TypeError, ValueError):
            spot_after = 0.0
        if spot_before > 0 and spot_after > 0:
            drift = spot_after - spot_before
            adverse_cap = 12.0 * scale
            chase_cap = 18.0 * scale
            if orig_action in ("ENTER_CALL", "BUY"):
                if drift <= -adverse_cap:
                    return f"STALE_LLM_ADVERSE_DRIFT:{spot_before:.1f}->{spot_after:.1f}"
                if drift >= chase_cap:
                    return f"STALE_LLM_CHASE_DRIFT:{spot_before:.1f}->{spot_after:.1f}"
            elif orig_action == "ENTER_PUT":
                if drift >= adverse_cap:
                    return f"STALE_LLM_ADVERSE_DRIFT:{spot_before:.1f}->{spot_after:.1f}"
                if drift <= -chase_cap:
                    return f"STALE_LLM_CHASE_DRIFT:{spot_before:.1f}->{spot_after:.1f}"
        return None

    async def _resolve_fasttrack_with_llm(
        self,
        fast_cand: Dict[str, Any],
        system_prompt: str,
        tripartite_payload: str,
        *,
        session_ctx: Dict[str, Any],
        server_factor_audit: Optional[Dict[str, Any]],
        req_spots: Dict[str, float],
    ) -> tuple[Dict[str, Any], bool, float, Dict[str, float]]:
        """
        Resolves a QuantAlpha Fast-Track candidate through the LLM confirmation gate.
        When QUANT_FASTTRACK_REQUIRE_LLM=True (and cloud LLM keys exist), every non-validated
        Fast-Track signal asks the live LLM and strictly respects any LLM OBSERVE/opposite veto
        or timeout instead of executing blind bypass entries.
        """
        if fast_cand.get("validated_playbook"):
            return fast_cand, False, 0.0, {}

        require_llm = bool(getattr(settings, "QUANT_FASTTRACK_REQUIRE_LLM", True))
        has_cloud_llm = bool(getattr(self.llm_client, "has_any_cloud_key", lambda: False)())
        timeout_s = float(getattr(self, "fasttrack_llm_timeout_s", 30.0 if require_llm else 1.5) or 0.0)
        if require_llm and timeout_s < 10.0 and has_cloud_llm:
            timeout_s = 30.0

        if (not require_llm) and (int(fast_cand.get("confidence") or 0) >= 92 or timeout_s <= 0.0):
            dec_bypass = dict(fast_cand)
            dec_bypass["_log_fasttrack_exec"] = True
            return dec_bypass, False, 0.0, {}

        llm_fast: Optional[Dict[str, Any]] = None
        llm_req_ts = time.time()
        llm_wait_budget = max(4.0, timeout_s - 2.0) if timeout_s >= 10.0 else max(4.0, timeout_s + 2.0)
        try:
            llm_fast = await asyncio.wait_for(
                self.llm_client.get_decision(
                    system_prompt,
                    tripartite_payload,
                    session_ctx=session_ctx,
                    server_factor_audit=server_factor_audit,
                    has_open_position=False,
                    position_age_seconds=None,
                    max_total_wait_s=llm_wait_budget,
                ),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError:
            if not (require_llm and has_cloud_llm):
                logger.info(
                    f"Fast-Track QuantAlpha: LLM > {timeout_s:.1f}s — executing verified "
                    f"{fast_cand['action']} {fast_cand['symbol']} ({fast_cand['confidence']}%) without latency drift!"
                )
        except Exception as ft_err:
            logger.debug(f"Fast-Track LLM confirmation notice: {ft_err}")

        if llm_fast:
            llm_act = str(llm_fast.get("action") or "OBSERVE").upper()
            llm_auth = bool((llm_fast.get("risk_controls") or {}).get("execution_authorized"))
            if llm_act == fast_cand["action"] and llm_auth:
                logger.info(
                    f"Fast-Track QuantAlpha Confirmed by LLM: {llm_act} {llm_fast.get('symbol') or fast_cand.get('symbol')} "
                    f"(conf={llm_fast.get('confidence')}%)"
                )
                return llm_fast, True, llm_req_ts, dict(req_spots or {})

            # LLM vetoed (OBSERVE / opposite direction / sub-threshold confidence): ALWAYS respect LLM!
            veto_dec = dict(llm_fast)
            veto_dec["blocked_action"] = fast_cand["action"]
            rc_v = veto_dec.setdefault("risk_controls", {})
            rc_v["execution_authorized"] = False
            rc_v["max_lots_permitted"] = 0
            blks_v = list(rc_v.get("block_reasons") or [])
            if "RESPECT_LLM_VETO" not in blks_v:
                blks_v.append("RESPECT_LLM_VETO")
            rc_v["block_reasons"] = blks_v
            veto_dec["reason"] = f"[RESPECT-LLM VETO of {fast_cand.get('setup')}] {veto_dec.get('reason', '')}"
            logger.info(
                f"Fast-Track Cancelled (Respect-LLM Veto): LLM returned {llm_act} "
                f"({veto_dec.get('setup')}: {str(llm_fast.get('reason', ''))[:110]})"
            )
            return veto_dec, True, llm_req_ts, dict(req_spots or {})

        if require_llm and has_cloud_llm:
            held_dec = dict(fast_cand)
            orig_act = str(held_dec.get("action") or "")
            rc_h = held_dec.setdefault("risk_controls", {})
            rc_h["execution_authorized"] = False
            rc_h["max_lots_permitted"] = 0
            rc_h["block_reasons"] = ["AWAITING_LLM_CONFIRMATION"]
            held_dec["reason"] = (
                f"[FAST-TRACK HELD: Awaiting LLM confirmation — timeout/unavailable] {held_dec.get('reason', '')}"
            )
            self._normalize_blocked_entry_decision(held_dec, orig_act, ["AWAITING_LLM_CONFIRMATION"])
            logger.warning(
                f"Fast-Track Held (Respect-LLM Gate): LLM unavailable/timeout > {timeout_s:.1f}s; "
                f"skipping unconfirmed {orig_act} {fast_cand.get('symbol')}."
            )
            return held_dec, True, llm_req_ts, dict(req_spots or {})

        dec_fb = dict(fast_cand)
        dec_fb["_log_fasttrack_exec"] = True
        return dec_fb, False, 0.0, {}

    def _build_quant_fasttrack_decision(
        self,
        state_dict: Dict[str, Any],
        session_ctx: Dict[str, Any],
        server_factor_audit: Optional[Dict[str, Any]],
        avail_capital: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Deterministic QuantAlpha entry built without waiting for the LLM (NIFTY50 + BANKNIFTY).

        Validated playbooks (orb_trend_day.VALIDATED_PLAYBOOKS) qualify only when ORB_AUTO_EXECUTE
        is on and trade 1 lot with their own exit plan; otherwise the LLM must confirm them. Other A++ signals
        (>=94%, no breaking news) qualify only when QUANT_FASTTRACK_ENABLED is on.
        Both require an open session, no macro embargo and a fresh feed.
        """
        if not isinstance(state_dict, dict):
            return None
        validated_on = bool(getattr(settings, "ORB_AUTO_EXECUTE", False))
        if not (self.fasttrack_enabled or validated_on):
            return None
        if not session_ctx.get("is_market_open") or not session_ctx.get("new_entries_allowed"):
            return None
        if (state_dict.get("macro_embargo") or {}).get("embargo_active"):
            return None
        data_age = (state_dict.get("data_sources") or {}).get("data_age_seconds")
        if data_age is not None and float(data_age) > 30.0:
            return None
        has_breaking_news = bool(state_dict.get("breaking_news"))

        candidates: List[tuple[int, int, float, str, str, int, Dict[str, Any], Dict[str, Any]]] = []
        indices = state_dict.get("indices") or {}
        eff_avail_cap = float(avail_capital if avail_capital is not None else getattr(settings, "MAX_CAPITAL", 50000) or 50000)
        exp_ctx_ft = state_dict.get("expiry_context") or {}
        chain_all_ft = (state_dict.get("options_data") or {}).get("chain") or {}
        for idx_k, opt_pfx, step, sig_key in (
            ("NIFTY50", "NIFTY", 50, "quant_signal"),
            ("BANKNIFTY", "BANKNIFTY", 100, "quant_signal_banknifty"),
        ):
            qsig = state_dict.get(sig_key) or {}
            rec_act = str(qsig.get("recommended_action") or "OBSERVE").upper()
            sig_conf = int(qsig.get("signal_confidence") or 0)
            idx_doc = indices.get(idx_k) or {}
            spot = float(idx_doc.get("ltp") or 0.0)
            if rec_act not in ("ENTER_CALL", "ENTER_PUT") or spot <= 0:
                continue
            validated = (
                validated_on
                and bool(qsig.get("validated_playbook"))
                and str(qsig.get("playbook") or "").upper() in VALIDATED_PLAYBOOKS
            )
            if not validated and not (self.fasttrack_enabled and sig_conf >= 91 and not has_breaking_news):
                continue
            # Avoid oversized illiquid 8+ DTE Monthly BankNifty contracts when capital < ₹1L
            if idx_k == "BANKNIFTY" and not validated and eff_avail_cap < 100000.0:
                bn_chain = chain_all_ft.get("BANKNIFTY") or {}
                dte_bn = float(exp_ctx_ft.get("dte_banknifty") or 2.0)
                if bn_chain:
                    opt_s_chk = "CE" if rec_act == "ENTER_CALL" else "PE"
                    sym_chk = RiskManager.select_optimal_itm_symbol(spot, opt_s_chk, chain=bn_chain, idx_key="BANKNIFTY", base_lot=30)
                    tok_chk = sym_chk.split(":")[-1]
                    q_chk = bn_chain.get(tok_chk) or {}
                    px_chk = float(q_chk.get("ask") or q_chk.get("ltp") or 0.0)
                    if px_chk > 0 and ((dte_bn >= 8.0 and px_chk >= 450.0) or (px_chk * 30.0) > (eff_avail_cap * 0.52)):
                        continue
            score_rank = abs(float(qsig.get("micro_score") or 0.0)) + (10.0 if idx_k == "NIFTY50" else 0.0)
            candidates.append((int(validated), sig_conf, score_rank, idx_k, opt_pfx, step, qsig, idx_doc))

        if not candidates:
            return None

        candidates.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
        validated, sig_conf, _, idx_k, opt_pfx, step, qsig, idx_doc = candidates[0]
        rec_action = str(qsig["recommended_action"]).upper()
        spot = float(idx_doc["ltp"])
        opt_side = "CE" if rec_action == "ENTER_CALL" else "PE"
        chain_idx = (((state_dict.get("options_data") or {}).get("chain") or {}).get(opt_pfx)) or {}
        qi_ft = state_dict.get("quant_intel") or {}
        exp_ft = state_dict.get("expiry_context") or {}
        is_0dte_ft = bool(exp_ft.get("is_nifty_expiry_day"))
        iv_rv_ft = qi_ft.get("iv_to_rv_ratio")
        is_rev = bool(qsig.get("is_reversal_play"))
        prefer_convexity_ft = (
            opt_pfx == "NIFTY"
            and (
                is_rev
                or (
                    not is_0dte_ft
                    and str(qi_ft.get("gamma_regime") or "").upper() == "SHORT_GAMMA_ACCELERATOR"
                    and iv_rv_ft is not None
                    and float(iv_rv_ft) <= 1.05
                )
            )
        )
        symbol = RiskManager.select_optimal_itm_symbol(
            spot_px=spot,
            opt_side=opt_side,
            chain=chain_idx,
            idx_key=opt_pfx,
            base_lot=(30 if idx_k == "BANKNIFTY" else 65),
            prefer_convexity=prefer_convexity_ft,
        )
        if not symbol:
            atm = int(round(spot / float(step))) * step
            itm_strike = (atm - (2 * step)) if opt_side == "CE" else (atm + (2 * step))
            symbol = f"OPT:{opt_pfx}:{itm_strike}{opt_side}"
        strike_tok = symbol.split(":")[-1]
        opt_quote = chain_idx.get(strike_tok) or {}
        opt_ltp = float(opt_quote.get("ask") or opt_quote.get("ltp") or 0.0)
        atr_st = float(((idx_doc.get("short_term") or {}).get("atr_5m_pts")) or (45.0 if idx_k == "BANKNIFTY" else 20.0))
        opt_delta = abs(float(opt_quote.get("delta") or 0.62))
        struct_stop_ft = float(qsig.get("suggested_index_stop") or 0.0)
        sl_px = None
        tp_px = None
        if opt_ltp > 0:
            sl_dist, _ = RiskManager.compute_structural_hard_sl_dist(
                opt_ltp,
                opt_delta,
                atr_st,
                tight_mode=is_0dte_ft,
                structural_index_stop=struct_stop_ft,
                entry_spot=spot,
            )
            sl_px = round(max(1.0, opt_ltp - sl_dist), 2)
            if struct_stop_ft <= 0:
                tp_px = round(opt_ltp + (sl_dist * 2.2), 2)
        playbook = str(qsig.get("playbook") or "QUANT_ALPHA")
        setup_tag = (
            "REVERSAL_TOP_FADE_PUT"
            if (is_rev and opt_side == "PE")
            else ("REVERSAL_BOTTOM_FADE_CALL" if is_rev else playbook)
        )
        ev_tags = ", ".join(str(x) for x in (qsig.get("evidence") or [])[:5])
        raw_dec = {
            "instrument": idx_k,
            "timeframe": "1m",
            "action": rec_action,
            "direction": "BULLISH" if opt_side == "CE" else "BEARISH",
            "setup": setup_tag,
            "symbol": symbol,
            "lots": 1,
            "confidence": sig_conf,
            "direction_confidence": sig_conf,
            "setup_confidence": sig_conf,
            "entry_confidence": sig_conf,
            **({"stop_loss": sl_px} if sl_px is not None else {}),
            **({"take_profit": tp_px} if tp_px is not None else {}),
            "provider": "validated_playbook" if validated else "quant_alpha_fasttrack",
            "reason": (
                f"[{'VALIDATED' if validated else 'FAST-TRACK'} {idx_k} {playbook}] {rec_action} {symbol} (conf={sig_conf}%, micro={qsig.get('micro_score')}, "
                f"rev={qsig.get('reversal_detected')}, spot={spot:.1f} vs VWAP {idx_doc.get('spot_eq_vwap', 0)}): {ev_tags}"
            ),
        }
        if validated:
            raw_dec["validated_playbook"] = True
            raw_dec["exit_plan"] = dict(qsig.get("exit_plan") or {})
        return self.llm_client._enforce_contract1(
            raw_dec,
            session_ctx=session_ctx,
            server_factor_audit=server_factor_audit,
            has_open_position=False,
        )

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
        qsig = state_dict.get("quant_signal") or {}
        of = state_dict.get("orderflow") or {}
        indices = state_dict.get("indices") or {}
        summary = ((state_dict.get("factor_scorecard") or {}).get("summary_metrics") or {})

        oi_unwind = str(qi.get("oi_unwind_signal") or "NONE").upper()
        brk_ovr = str(qi.get("breakout_momentum_override") or "NONE").upper()
        gamma_reg = str(qi.get("gamma_regime") or "").upper()
        env_pos = str(qi.get("envelope_position") or "").upper()
        score_conv = float(summary.get("quant_conviction_score") or 0.0)
        alpha_action = str(qsig.get("recommended_action") or "OBSERVE").upper()
        rev_det = str(qsig.get("reversal_detected") or "NONE").upper()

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
            alpha_action in ("ENTER_CALL", "ENTER_PUT")
            or rev_det != "NONE"
            or env_pos in ("AT_EXPECTED_UPPER", "AT_EXPECTED_LOWER")
            or oi_unwind in ("CALL_WRITERS_UNWINDING", "PUT_WRITERS_UNWINDING")
            or brk_ovr in ("CALL_BREAKOUT_ADX_WAIVED", "PUT_BREAKOUT_ADX_WAIVED")
            or gamma_reg == "SHORT_GAMMA_ACCELERATOR"
            or score_conv >= 88.0
            or idx_hot
        )
        if has_open_positions:
            return breakout_hot, 10.0
        if alpha_action in ("ENTER_CALL", "ENTER_PUT"):
            return True, 12.0
        # Preserve free-tier TokenRouter RPM when flat in NO_EDGE_WAIT; Fast-Track still fires immediately on ENTER_*.
        return breakout_hot, (30.0 if breakout_hot else 55.0)

    async def _stamp_closed_llm_ts(self, now_ts: float) -> None:
        """Records off-hours LLM timestamp in memory & Redis so 1-hour spacing survives restarts."""
        self.last_llm_call = now_ts
        self.last_closed_llm_call = now_ts
        try:
            await redis_db.redis.set("SYSTEM:LAST_CLOSED_LLM_TS", str(now_ts), ex=86400)
        except Exception:
            pass

    async def _maybe_run_or_retry_eod_autopsy(
        self,
        now_ist: datetime.datetime,
        session_ctx: Dict[str, Any],
        state_dict: Optional[Dict[str, Any]],
        today_str: str,
    ) -> None:
        """Runs initial EOD snapshot at >=15:42 IST and retries LLM autopsy (max 5x, >=180s gap) if LLMs timed out."""
        if (
            session_ctx.get("is_weekend")
            or session_ctx.get("is_holiday")
            or not state_dict
            or not (now_ist.hour > 15 or (now_ist.hour == 15 and now_ist.minute >= 42))
        ):
            return

        eod_key = f"EOD_RAN:{today_str}"
        retry_key = f"EOD_AUTOPSY_LLM_RETRY:{today_str}"
        has_cloud = bool(getattr(self.llm_client, "has_any_cloud_key", lambda: False)())

        try:
            from data_ingestion.eod_summarizer import EODSummarizer

            already_ran = bool(await redis_db.redis.get(eod_key))
            if not already_ran:
                snap_res = await EODSummarizer().generate_and_save_eod_snapshot(llm_client=self.llm_client)
                if isinstance(snap_res, dict) and snap_res.get("status") == "SUCCESS":
                    await redis_db.redis.set(eod_key, "1", ex=86400)
                    aut_res = snap_res.get("autopsy") or {}
                    needs_llm = bool(aut_res.get("trades_audited") or aut_res.get("missed_opportunities"))
                    if needs_llm and not aut_res.get("llm_enriched") and has_cloud:
                        await redis_db.set_json(
                            retry_key,
                            {"attempts": 1, "last_ts": time.time()},
                            expire=86400,
                        )
                        logger.warning(
                            f"EOD LLM Autopsy unavailable on initial 15:42 pass for {today_str} "
                            "(deterministic audit saved); scheduling automatic LLM retry."
                        )
                return

            if not has_cloud:
                return
            retry_doc = await redis_db.get_json(retry_key)
            if not isinstance(retry_doc, dict):
                return
            attempts = int(retry_doc.get("attempts") or 0)
            last_ts = float(retry_doc.get("last_ts") or 0.0)
            if attempts >= 5:
                await redis_db.redis.delete(retry_key)
                return
            if (time.time() - last_ts) < 180.0:
                return

            aut_retry = await EODSummarizer().run_post_market_autopsy(
                llm_client=self.llm_client,
                target_date=today_str,
            )
            if isinstance(aut_retry, dict) and aut_retry.get("llm_enriched"):
                await redis_db.redis.delete(retry_key)
                logger.info(
                    f"EOD LLM Autopsy retry #{attempts} succeeded for {today_str} "
                    f"(enriched {aut_retry.get('trades_audited', 0)} trade(s))."
                )
            else:
                next_att = attempts + 1
                if next_att >= 5:
                    await redis_db.redis.delete(retry_key)
                    logger.warning(f"EOD LLM Autopsy retry exhausted after {next_att} attempts for {today_str}.")
                else:
                    await redis_db.set_json(
                        retry_key,
                        {"attempts": next_att, "last_ts": time.time()},
                        expire=86400,
                    )
        except Exception as eod_err:
            logger.debug(f"Auto EOD snapshot/retry skipped: {eod_err}")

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

        # Start non-blocking FULL_MARKET_STATE publisher so Redis & Dashboard stay 1.5s live during LLM awaits
        if self._state_publisher_task is None or self._state_publisher_task.done():
            self._state_publisher_task = asyncio.create_task(self._state_publisher_loop())

        import json
        import hashlib

        while self.is_running:
            try:
                start_time = time.time()

                # 1. Reuse latest sub-2s snapshot from background publisher if fresh, else build immediately
                if self._latest_state_dict and (time.time() - self._latest_state_ts) <= 2.5:
                    state_dict = self._latest_state_dict
                else:
                    state_dict = await self.state_builder.build_market_state_dict()
                    if state_dict:
                        self._latest_state_dict = state_dict
                        self._latest_state_ts = time.time()
                market_state = json.dumps(state_dict, separators=(",", ":")) if state_dict else "{}"
                await redis_db.redis.set("FULL_MARKET_STATE", market_state)

                session_ctx = state_dict.get("session_context") or get_market_session_context()
                is_open = bool(session_ctx.get("is_market_open", False))
                is_active_win, secs_to_active = get_active_market_window_status()
                analysis_window = state_dict.get("analysis_window", None)
                server_factor_audit = state_dict.get("factor_scorecard")
                self.polling_interval = 1.0 if is_active_win else 15.0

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
                exec_state = await self.risk_manager.sync_execution_state()
                live_portfolio = (
                    exec_state.get("open_positions")
                    if isinstance(exec_state, dict) and isinstance(exec_state.get("open_positions"), dict)
                    else state_dict.get("portfolio")
                ) or {}
                has_open_positions = any(
                    abs(int((p or {}).get("net_qty", (p or {}).get("qty", 0)) or 0)) > 0
                    for p in live_portfolio.values()
                ) if isinstance(live_portfolio, dict) else False

                open_pos_ages = []
                if has_open_positions and isinstance(live_portfolio, dict):
                    now_pos_t = time.time()
                    for p in live_portfolio.values():
                        if abs(int((p or {}).get("net_qty", (p or {}).get("qty", 0)) or 0)) > 0 and (p or {}).get("entry_time"):
                            try:
                                open_pos_ages.append(max(0.0, now_pos_t - float(p["entry_time"])))
                            except (TypeError, ValueError):
                                pass
                pos_age_s = min(open_pos_ages) if open_pos_ages else None

                time_since_last_call = time.time() - self.last_llm_call
                decision = None
                is_analysis_call = False
                should_call_llm = False

                prev_decision = await redis_db.get_json("DECISION:LATEST")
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
                llm_req_ts = 0.0
                llm_req_spots: Dict[str, float] = {}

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
                            position_age_seconds=pos_age_s,
                            max_total_wait_s=75.0,
                        )
                        self.last_llm_call = time.time()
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
                    # Trigger automatic once-daily EOD closing archival after 15:42 IST (with bounded LLM retry if initial pass fell back)
                    await self._maybe_run_or_retry_eod_autopsy(now_ist, session_ctx, state_dict, today_str)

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
                            position_age_seconds=pos_age_s,
                            max_total_wait_s=90.0,
                        )
                        self.last_llm_call = time.time()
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
                    just_ignited = (not self._was_breakout_hot) and breakout_hot and time_since_last_call >= 10.0
                    self._was_breakout_hot = breakout_hot

                    # Deterministic QuantAlpha entries: validated playbooks execute directly only with ORB_AUTO_EXECUTE; the opt-in A++ fast-track
                    # (>=94%) races LLM confirmation with a 4.0s timeout so free-LLM lag never misses fast moves.
                    fast_cand = None
                    cd_rem_now = int((exec_state or {}).get("cooldown_remaining_seconds") or 0)
                    eval_gap_ok = self._last_eval_completed_ts <= 0.0 or (time.time() - self._last_eval_completed_ts) >= 3.0
                    if (
                        not has_open_positions
                        and cd_rem_now <= 0
                        and eval_gap_ok
                        and (time.time() - self._last_fasttrack_ts) >= 30.0
                    ):
                        fast_cand = self._build_quant_fasttrack_decision(
                            state_dict,
                            session_ctx,
                            server_factor_audit,
                            avail_capital=(exec_state or {}).get("capital_available") if isinstance(exec_state, dict) else None,
                        )

                    if (
                        fast_cand
                        and fast_cand.get("validated_playbook")
                        and (fast_cand.get("risk_controls") or {}).get("execution_authorized")
                    ):
                        # Validated playbooks execute their tested rule as-is; the LLM cannot veto or resize them
                        self._last_fasttrack_ts = time.time()
                        decision = fast_cand
                        logger.info(
                            f"VALIDATED PLAYBOOK {fast_cand.get('setup')}: {fast_cand['action']} {fast_cand['symbol']} "
                            f"(exit plan {fast_cand.get('exit_plan')})"
                        )
                    elif fast_cand and (fast_cand.get("risk_controls") or {}).get("execution_authorized"):
                        self.last_state_hash = state_hash
                        self.last_llm_call = time.time()
                        self._last_fasttrack_ts = time.time()
                        req_spots_ft = self._extract_index_spots(state_dict)
                        decision, should_call_llm, llm_req_ts, llm_req_spots = await self._resolve_fasttrack_with_llm(
                            fast_cand,
                            system_prompt,
                            tripartite_payload,
                            session_ctx=session_ctx,
                            server_factor_audit=server_factor_audit,
                            req_spots=req_spots_ft,
                        )
                        if should_call_llm:
                            self.last_llm_call = time.time()
                            self._last_fasttrack_ts = time.time()
                    elif decision_stale or time_since_last_call >= eval_interval or just_ignited:
                        should_call_llm = True
                        self.last_state_hash = state_hash
                        llm_req_ts = time.time()
                        llm_req_spots = self._extract_index_spots(state_dict)
                        self.last_llm_call = llm_req_ts
                        decision = await self.llm_client.get_decision(
                            system_prompt,
                            tripartite_payload,
                            session_ctx=session_ctx,
                            server_factor_audit=server_factor_audit,
                            has_open_position=has_open_positions,
                            position_age_seconds=pos_age_s,
                            max_total_wait_s=48.0,
                        )
                        self.last_llm_call = time.time()
                    else:
                        logger.debug(f"Throttling LLM query to preserve rate limits (Next call in {eval_interval - time_since_last_call:.1f}s)")

                if decision:
                    skip_persist_duplicate_open = False
                    if is_open and not is_analysis_call:
                        # Refresh live state post-LLM so slow failover latency cannot push stale metrics or slipped entries through RiskManager
                        orig_action = str(decision.get("action") or "OBSERVE").upper()
                        active_state = state_dict
                        if llm_req_ts > 0:
                            if self._latest_state_dict and self._latest_state_ts > llm_req_ts:
                                active_state = self._latest_state_dict
                            else:
                                try:
                                    latest_redis_state = await redis_db.get_json("FULL_MARKET_STATE")
                                    if isinstance(latest_redis_state, dict) and latest_redis_state:
                                        active_state = latest_redis_state
                                except Exception:
                                    pass
                        stale_code = self._evaluate_llm_entry_freshness(
                            decision,
                            orig_action,
                            llm_req_ts,
                            llm_req_spots,
                            active_state,
                        )
                        if stale_code:
                            logger.warning(
                                f"Stale LLM Entry Rejected ({stale_code}): cancelling delayed {orig_action} {decision.get('symbol')} before execution."
                            )
                            rc_doc = decision.setdefault("risk_controls", {})
                            rc_doc["execution_authorized"] = False
                            rc_doc["max_lots_permitted"] = 0
                            rc_doc["block_reasons"] = [stale_code]
                            decision["reason"] = f"[STALE LLM ENTRY BLOCKED: {stale_code}] {decision.get('reason', '')}"
                            skip_persist_duplicate_open = self._normalize_blocked_entry_decision(
                                decision, orig_action, [stale_code]
                            )
                        else:
                            # Run Risk Gauntlet BEFORE finalizing persistence so risk_controls reflect final approval
                            idx_k = "BANKNIFTY" if "BANK" in (str(decision.get("symbol") or "") + str(decision.get("instrument") or "")).upper() else "NIFTY50"
                            vix_st_doc = (active_state.get("indices") or {}).get("INDIAVIX") or {}
                            decision["_session_ctx"] = (active_state.get("session_context") if isinstance(active_state.get("session_context"), dict) else None) or session_ctx
                            decision["_data_age_seconds"] = (active_state.get("data_sources") or {}).get("data_age_seconds")
                            decision["_ref_opt_quotes"] = ref_opt_quotes
                            decision["_short_term"] = ((active_state.get("indices") or {}).get(idx_k) or {}).get("short_term") or {}
                            decision["_bn_short_term"] = ((active_state.get("indices") or {}).get("BANKNIFTY") or {}).get("short_term") or {}
                            decision["_quant_intel"] = active_state.get("quant_intel") or {}
                            decision["_quant_signal"] = active_state.get("quant_signal_banknifty" if idx_k == "BANKNIFTY" else "quant_signal") or {}
                            decision["_macro_embargo"] = active_state.get("macro_embargo") or {}
                            decision["_orderflow"] = active_state.get("orderflow") or {}
                            decision["_prev_ohlc"] = active_state.get("prev_ohlc") or {}
                            decision["_multi_day_memory"] = active_state.get("multi_day_memory") or {}
                            decision["_spot_px"] = float(((active_state.get("indices") or {}).get(idx_k) or {}).get("ltp") or 0.0)
                            if vix_st_doc.get("ltp") is not None:
                                decision["_vix_ltp"] = float(vix_st_doc["ltp"])
                            if vix_st_doc.get("pct_change") is not None:
                                decision["_vix_chg_pct"] = float(vix_st_doc["pct_change"])
                            exp_dte_key = "dte_banknifty" if idx_k == "BANKNIFTY" else "dte_nifty"
                            exp_ctx_doc = active_state.get("expiry_context") or {}
                            if exp_ctx_doc.get(exp_dte_key) is not None:
                                decision["_dte"] = float(exp_ctx_doc[exp_dte_key])
                            await self.risk_manager.process_decision(decision)
                            log_ft_exec = bool(decision.pop("_log_fasttrack_exec", False))
                            for tmp_k in ("_session_ctx", "_data_age_seconds", "_ref_opt_quotes", "_short_term", "_bn_short_term", "_quant_intel", "_quant_signal", "_macro_embargo", "_orderflow", "_prev_ohlc", "_multi_day_memory", "_spot_px", "_vix_ltp", "_vix_chg_pct", "_dte"):
                                decision.pop(tmp_k, None)
                            rc_after = decision.get("risk_controls") or {}
                            exec_auth = bool(rc_after.get("execution_authorized"))
                            blk_after = list(rc_after.get("block_reasons") or [])
                            if exec_auth and orig_action in (
                                "ENTER_CALL", "ENTER_PUT", "BUY", "SELL", "EXIT", "REDUCE", "CLOSE_ALL",
                                "SELL_CALL", "SELL_PUT", "SELL_TO_OPEN", "CREDIT_SPREAD", "IRON_CONDOR", "CLOSE_SPREAD",
                            ):
                                self._latest_state_dict = {}
                                self._latest_state_ts = 0.0
                            if log_ft_exec and exec_auth:
                                logger.info(
                                    f"Fast-Track QuantAlpha Zero-Drift Execution: {orig_action} {decision.get('symbol')} "
                                    f"({decision.get('confidence')}%) executed cleanly."
                                )
                            if orig_action in ("ENTER_CALL", "ENTER_PUT", "BUY") and not exec_auth:
                                skip_persist_duplicate_open = self._normalize_blocked_entry_decision(
                                    decision, orig_action, blk_after
                                )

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

                    if not skip_persist_duplicate_open:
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

                    self._last_eval_completed_ts = time.time()

                    if is_analysis_call:
                        logger.info(f"ANALYSIS REPORT GENERATED: {decision.get('reason')}")
                    else:
                        logger.info(f"LLM DECISION [{decision.get('provider')}]: {decision.get('action')} {decision.get('symbol')} ({decision.get('confidence')}%)")
                elif should_call_llm:
                    self._last_eval_completed_ts = time.time()
                    logger.warning("LLM returned no valid decision this cycle (check SYSTEM:LLM_STATUS).")

                if not self.is_running:
                    break

                # 4. Latency tracking
                latency = time.time() - start_time
                logger.debug(f"Slow Loop Cycle Time: {latency:.2f}s")

                # Dynamic sleep to maintain polling interval & prevent instant post-LLM spin cycles
                min_cycle_pause = self.polling_interval if (should_call_llm or decision is not None) else 0.1
                sleep_time = max(min_cycle_pause, self.polling_interval - latency)
                if not is_active_win and secs_to_active > 0:
                    sleep_time = min(sleep_time, max(1.0, secs_to_active))
                await asyncio.sleep(sleep_time)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Strategy Brain Exception: {e}")
                await asyncio.sleep(self.polling_interval)

    async def _state_publisher_loop(self):
        """Continuously publishes FULL_MARKET_STATE every 1.5s (open) so UI/WS never freeze during LLM calls."""
        import json

        while self.is_running:
            t0 = time.time()
            try:
                st_doc = await self.state_builder.build_market_state_dict()
                if st_doc:
                    self._latest_state_dict = st_doc
                    self._latest_state_ts = time.time()
                    await redis_db.redis.set("FULL_MARKET_STATE", json.dumps(st_doc, separators=(",", ":")))
                is_active_win, _ = get_active_market_window_status()
                interval = 1.0 if is_active_win else 10.0
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"Background state publisher notice: {e}")
                interval = 3.0
            elapsed = time.time() - t0
            await asyncio.sleep(max(0.25, interval - elapsed))

    async def stop(self):
        self.is_running = False
        for task_ref in (self._monitor_task, self._state_publisher_task):
            if task_ref and not task_ref.done():
                task_ref.cancel()
                try:
                    await task_ref
                except asyncio.CancelledError:
                    pass
        await self.risk_manager.shutdown()
        await self.llm_client.shutdown()
        logger.info("AI Brain Offline.")
