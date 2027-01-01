import asyncio
import datetime
import json
import logging
import re
import time
import uuid
from typing import Any, Dict, List, Optional

import httpx
import pytz

from core.config import settings
from core.redis_client import redis_db
from strategy_engine.orb_trend_day import VALIDATED_PLAYBOOKS

logger = logging.getLogger(__name__)

# Keys only the server may set on a decision; stripped from model output
_SERVER_ONLY_DECISION_KEYS = ("validated_playbook", "exit_plan")


class LLMClient:
    """
    Multi-provider Quant Brain client supporting free & paid LLM providers:
    - Free Cloud APIs: Groq (gsk_...), Google Gemini (AIza...), OpenRouter (:free), Cerebras
    - Free Local LLM: Ollama (http://127.0.0.1:11434)
    - Paid Optional: Anthropic Claude
    Enforces Contract 1 JSON normalization, independent factor_audit summary_metrics recalculation,
    and deterministic execution safety locks.
    """

    def __init__(self):
        self.tokenrouter_keys: List[str] = self._collect_tokenrouter_keys()
        self.tokenrouter_key = self.tokenrouter_keys[0] if self.tokenrouter_keys else ""
        self._tokenrouter_key_cooldowns: Dict[int, float] = {}
        self._tokenrouter_active_slot: int = 0
        self._last_http_meta: Dict[str, Dict[str, Any]] = {}
        self.tokenrouter_base_url = (
            getattr(settings, "TOKENROUTER_BASE_URL", "https://api.tokenrouter.com/v1") or "https://api.tokenrouter.com/v1"
        ).strip().rstrip("/")
        self.tokenrouter_model = (
            getattr(settings, "TOKENROUTER_MODEL", "deepseek/deepseek-v4.1-flash-1017-free")
            or "deepseek/deepseek-v4.1-flash-1017-free"
        ).strip()
        self.tokenrouter_fallback_model = (
            getattr(settings, "TOKENROUTER_FALLBACK_MODEL", "deepseek/deepseek-v4.1-flash-1214-free")
            or ""
        ).strip()
        self._tokenrouter_model_cooldowns: Dict[str, float] = {}
        self._tokenrouter_429_streak: int = 0
        self._model_fail_streaks: Dict[str, int] = {}
        self.freemodel_key = (getattr(settings, "FREEMODEL_API_KEY", "") or "").strip()
        self.freemodel_base_url = (
            getattr(settings, "FREEMODEL_BASE_URL", "https://freemodel.in/v1") or "https://freemodel.in/v1"
        ).strip().rstrip("/")
        self.freemodel_model = (
            getattr(settings, "FREEMODEL_MODEL", "deepseek-v4.1-flash-1017") or "deepseek-v4.1-flash-1017"
        ).strip()
        raw_fm_fallbacks = (
            getattr(
                settings,
                "FREEMODEL_FALLBACK_MODELS",
                "grok-4.7,grok-4.5,deepseek-v4-pro,kimi-k3,glm-5.3-flash",
            )
            or ""
        )
        self.freemodel_fallback_models: List[str] = self._parse_model_list(raw_fm_fallbacks, self.freemodel_model)
        self._freemodel_model_cooldowns: Dict[str, float] = {}
        self.xkiro_key = (getattr(settings, "XKIRO_API_KEY", "") or "").strip()
        self.xkiro_base_url = (
            getattr(settings, "XKIRO_BASE_URL", "https://api.xkiro.com/v1") or "https://api.xkiro.com/v1"
        ).strip().rstrip("/")
        self.xkiro_model = (
            getattr(settings, "XKIRO_MODEL", "qwen/qwen3.8-max:free") or "qwen/qwen3.8-max:free"
        ).strip()
        raw_xk_fallbacks = (
            getattr(
                settings,
                "XKIRO_FALLBACK_MODELS",
                "qwen/qwen3.7-plus:free,qwen/qwen3.8-omni-flash:free,qwen/qwen3.7-max:free,qwen/qwen3.6-max-preview:free,qwen/qwen3.5-397b-a17b:free,qwen/qwen3.5-plus:free",
            )
            or ""
        )
        self.xkiro_fallback_models: List[str] = self._parse_model_list(raw_xk_fallbacks, self.xkiro_model)
        self._xkiro_model_cooldowns: Dict[str, float] = {}
        self.opencode_key = (getattr(settings, "OPENCODE_API_KEY", "") or "").strip()
        self.opencode_base_url = (
            getattr(settings, "OPENCODE_BASE_URL", "https://opencode.ai/inference/openai/v1")
            or "https://opencode.ai/inference/openai/v1"
        ).strip().rstrip("/")
        self.opencode_model = (
            getattr(settings, "OPENCODE_MODEL", "deepseek-v4.1-flash-free") or "deepseek-v4.1-flash-free"
        ).strip()
        raw_oc_fallbacks = (
            getattr(
                settings,
                "OPENCODE_FALLBACK_MODELS",
                "jev-1.13-free,mimo-v2.6-flash-free,big-pickle,crux-alpha-free",
            )
            or ""
        )
        self.opencode_fallback_models: List[str] = self._parse_model_list(raw_oc_fallbacks, self.opencode_model)
        self.opencode_session_id = (getattr(settings, "OPENCODE_SESSION_ID", "ses_jini_quant") or "").strip()
        self._opencode_model_cooldowns: Dict[str, float] = {}
        self.gemini_key = (settings.GEMINI_API_KEY or "").strip()
        self.anthropic_key = (settings.ANTHROPIC_API_KEY or "").strip()
        self.groq_key = (getattr(settings, "GROQ_API_KEY", "") or "").strip()
        self.openrouter_key = (getattr(settings, "OPENROUTER_API_KEY", "") or "").strip()
        self.cerebras_key = (getattr(settings, "CEREBRAS_API_KEY", "") or "").strip()
        self.ollama_base_url = (getattr(settings, "OLLAMA_BASE_URL", "http://127.0.0.1:11434") or "").strip().rstrip("/")
        self.ollama_model = (getattr(settings, "OLLAMA_MODEL", "llama3.1:8b") or "llama3.1:8b").strip()
        # Unified Institutional Sniper minimum confidence across BOTH PAPER & LIVE modes
        self.min_confidence = max(90, int(getattr(settings, "LLM_MIN_CONFIDENCE", 90) or 90))
        self._client: Optional[httpx.AsyncClient] = None
        self._rate_limit_until: Dict[str, float] = {}
        self.provider_status: Dict[str, Dict[str, Any]] = self._init_provider_status()

    @staticmethod
    def _parse_model_list(raw_models: Any, primary_model: str = "") -> List[str]:
        """Parses comma-separated fallback model names while deduplicating against the primary model."""
        models: List[str] = []
        for item in str(raw_models or "").split(","):
            name = item.strip()
            if name and name != primary_model and name not in models:
                models.append(name)
        return models

    def _get_tokenrouter_models(self) -> List[str]:
        """Returns ordered, deduplicated primary + fallback TokenRouter models."""
        primary = (self.tokenrouter_model or "").strip() or "deepseek/deepseek-v4.1-flash-1017-free"
        models = [primary]
        for fb in self._parse_model_list(self.tokenrouter_fallback_model, primary):
            models.append(fb)
        return models

    @staticmethod
    def _collect_tokenrouter_keys() -> List[str]:
        """Collects ordered, deduplicated TokenRouter API keys from primary, secondary, and CSV env settings."""
        raw_candidates: List[str] = []
        for attr in ("TOKENROUTER_API_KEY", "TOKENROUTER_API_KEY_2"):
            val = (getattr(settings, attr, "") or "").strip()
            if val:
                raw_candidates.append(val)
        csv_keys = (getattr(settings, "TOKENROUTER_API_KEYS", "") or "").strip()
        if csv_keys:
            for item in csv_keys.split(","):
                item_s = item.strip()
                if item_s:
                    raw_candidates.append(item_s)
        deduped: List[str] = []
        for k in raw_candidates:
            if k not in deduped:
                deduped.append(k)
        return deduped

    def _record_model_failure(self, provider: str, model: str, base_cooldown: float = 120.0) -> float:
        """Applies bounded exponential cooldown on repeated 5xx/timeout failures to skip dead models cleanly."""
        k = f"{provider}:{model}"
        streak = int(self._model_fail_streaks.get(k, 0) or 0) + 1
        self._model_fail_streaks[k] = streak
        return min(600.0, float(base_cooldown) * (2 ** min(2, streak - 1)))

    def _clear_model_failure(self, provider: str, model: str) -> None:
        self._model_fail_streaks.pop(f"{provider}:{model}", None)

    def _is_provider_cooling(self, provider: str) -> bool:
        return time.time() < float(self._rate_limit_until.get(provider, 0.0) or 0.0)

    def _mark_rate_limited(self, provider: str, response: Optional[httpx.Response] = None, default_secs: float = 90.0):
        wait_sec = default_secs
        if response is not None:
            raw_ra = response.headers.get("retry-after") or response.headers.get("Retry-After")
            if raw_ra:
                try:
                    wait_sec = max(15.0, min(300.0, float(raw_ra)))
                except Exception:
                    wait_sec = default_secs
        self._rate_limit_until[provider] = time.time() + wait_sec
        logger.warning(f"{provider.upper()} rate-limited (429): pausing calls for {int(wait_sec)}s to respect quota.")

    def _init_provider_status(self) -> Dict[str, Dict[str, Any]]:
        gemini_hint = None
        if self.gemini_key and not self.gemini_key.startswith("AIza"):
            gemini_hint = "Key does not start with 'AIza' (Google AI Studio API key required)."

        return {
            "tokenrouter": {
                "configured": bool(self.tokenrouter_keys or self.tokenrouter_key),
                "key_slots": len(self.tokenrouter_keys) if self.tokenrouter_keys else (1 if self.tokenrouter_key else 0),
                "active_key_slot": f"1/{max(1, len(self.tokenrouter_keys))}" if (self.tokenrouter_keys or self.tokenrouter_key) else None,
                "free_tier": True,
                "model": self.tokenrouter_model,
                "status": "READY" if (self.tokenrouter_keys or self.tokenrouter_key) else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
            },
            "xkiro": {
                "configured": bool(self.xkiro_key),
                "free_tier": True,
                "role": "BACKUP_FALLBACK",
                "model": self.xkiro_model,
                "status": "STANDBY_BACKUP" if self.xkiro_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
                "remaining_tokens": None,
                "token_limit": None,
            },
            "freemodel": {
                "configured": bool(self.freemodel_key),
                "free_tier": True,
                "role": "BACKUP_FALLBACK",
                "model": self.freemodel_model,
                "status": "STANDBY_BACKUP" if self.freemodel_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
                "remaining_tokens": None,
                "token_limit": None,
            },
            "opencode": {
                "configured": bool(self.opencode_key),
                "free_tier": True,
                "role": "BACKUP_FALLBACK",
                "model": self.opencode_model,
                "status": "STANDBY_BACKUP" if self.opencode_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
                "remaining_tokens": None,
                "token_limit": None,
            },
            "groq": {
                "configured": bool(self.groq_key),
                "free_tier": True,
                "model": getattr(settings, "GROQ_MODEL", "llama-3.3-70b-versatile"),
                "status": "READY" if self.groq_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
            },
            "gemini": {
                "configured": bool(self.gemini_key),
                "free_tier": True,
                "model": "gemini-2.5-flash",
                "status": "READY" if self.gemini_key else "NOT_CONFIGURED",
                "last_error": gemini_hint,
                "latency_ms": None,
            },
            "openrouter": {
                "configured": bool(self.openrouter_key),
                "free_tier": True,
                "model": getattr(settings, "OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free"),
                "status": "READY" if self.openrouter_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
            },
            "cerebras": {
                "configured": bool(self.cerebras_key),
                "free_tier": True,
                "model": getattr(settings, "CEREBRAS_MODEL", "llama-3.3-70b"),
                "status": "READY" if self.cerebras_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
            },
            "anthropic": {
                "configured": bool(self.anthropic_key),
                "free_tier": False,
                "model": "claude-3-5-sonnet-20241022",
                "status": "READY" if self.anthropic_key else "NOT_CONFIGURED",
                "last_error": None,
                "latency_ms": None,
            },
            "ollama": {
                "configured": bool(self.ollama_base_url),
                "free_tier": True,
                "model": self.ollama_model,
                "status": "STANDBY_LOCAL",
                "last_error": None,
                "latency_ms": None,
            },
        }

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(45.0, connect=6.0))
        return self._client

    def _has_uncooled_backup_provider(self, exclude: Optional[set] = None) -> bool:
        """Returns True if at least one cloud backup failover provider is configured and not cooling."""
        ex = exclude or set()
        backups = (
            ("xkiro", self.xkiro_key),
            ("freemodel", self.freemodel_key),
            ("opencode", self.opencode_key),
        )
        return any(name not in ex and bool(key) and not self._is_provider_cooling(name) for name, key in backups)

    def has_any_cloud_key(self) -> bool:
        return any(
            bool(k)
            for k in (
                self.tokenrouter_keys or self.tokenrouter_key,
                self.xkiro_key,
                self.freemodel_key,
                self.opencode_key,
                self.groq_key,
                self.gemini_key,
                self.openrouter_key,
                self.cerebras_key,
                self.anthropic_key,
            )
        )

    async def publish_status(self):
        """Persists LLM provider health & actionable setup guidance to SYSTEM:LLM_STATUS in Redis."""
        active_ok = [name for name, st in self.provider_status.items() if st.get("status") == "OK"]
        configured = [name for name, st in self.provider_status.items() if st.get("configured") and name != "ollama"]
        auth_issues = [
            f"{name}: {st.get('last_error')}"
            for name, st in self.provider_status.items()
            if name != "ollama" and st.get("configured") and st.get("status") in ("AUTH_ERROR", "QUOTA_EXHAUSTED")
        ]
        transient_issues = [
            f"{name}: {st.get('last_error') or st.get('status')}"
            for name, st in self.provider_status.items()
            if name != "ollama"
            and st.get("configured")
            and st.get("last_error")
            and st.get("status") not in ("OK", "AUTH_ERROR", "QUOTA_EXHAUSTED", "NOT_CONFIGURED", "STANDBY_BACKUP")
        ]

        action_required = None
        transient_warning = None
        if not configured and not active_ok:
            action_required = (
                "No cloud LLM API key configured. Add a FREE XKIRO_API_KEY, TOKENROUTER_API_KEY, FREEMODEL_API_KEY, "
                "GROQ_API_KEY, GEMINI_API_KEY (AIza...), OPENROUTER_API_KEY, or run local Ollama in .env."
            )
        elif auth_issues and not active_ok and not transient_issues:
            action_required = (
                f"LLM quota/key issue ({'; '.join(auth_issues)}). "
                "Check .env LLM API key / top-up quota (xKiro, TokenRouter, FreeModel, Groq, or Gemini)."
            )
        elif transient_issues and not active_ok:
            extra = f"; {'; '.join(auth_issues)}" if auth_issues else ""
            transient_warning = f"Retrying next cycle ({'; '.join(transient_issues)}{extra})."

        payload = {
            "healthy": len(active_ok) > 0,
            "configured_cloud_count": len(configured),
            "active_providers": active_ok,
            "action_required": action_required,
            "transient_warning": transient_warning,
            "providers": self.provider_status,
            "updated_at": time.time(),
        }
        await redis_db.set_json("SYSTEM:LLM_STATUS", payload)
        return payload

    @staticmethod
    def _monotonic() -> float:
        return time.monotonic()

    async def _fetch_raw_cloud_decisions(
        self,
        system_prompt: str,
        user_content: str,
        deadline_ts: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """Runs the configured TokenRouter/cloud -> FreeModel -> Ollama failover cascade and returns parsed raw JSON dicts."""
        tasks: List[tuple[str, Any]] = []
        if (self.tokenrouter_keys or self.tokenrouter_key) and not self._is_provider_cooling("tokenrouter"):
            tasks.append(("tokenrouter", self._call_tokenrouter(system_prompt, user_content, deadline_ts=deadline_ts)))
        if self.groq_key and not self._is_provider_cooling("groq"):
            tasks.append((
                "groq",
                self._call_openai_compatible(
                    "groq",
                    "https://api.groq.com/openai/v1/chat/completions",
                    self.groq_key,
                    getattr(settings, "GROQ_MODEL", "llama-3.3-70b-versatile"),
                    system_prompt,
                    user_content,
                ),
            ))
        if self.gemini_key and not self._is_provider_cooling("gemini"):
            tasks.append(("gemini", self._call_gemini(system_prompt, user_content)))
        if self.openrouter_key and not self._is_provider_cooling("openrouter"):
            tasks.append((
                "openrouter",
                self._call_openai_compatible(
                    "openrouter",
                    "https://openrouter.ai/api/v1/chat/completions",
                    self.openrouter_key,
                    getattr(settings, "OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free"),
                    system_prompt,
                    user_content,
                    extra_headers={
                        k: v
                        for k, v in {
                            "HTTP-Referer": (getattr(settings, "PUBLIC_APP_URL", "") or "").strip(),
                            "X-Title": "JINI Quant Terminal",
                        }.items()
                        if v
                    },
                ),
            ))
        if self.cerebras_key and not self._is_provider_cooling("cerebras"):
            tasks.append((
                "cerebras",
                self._call_openai_compatible(
                    "cerebras",
                    "https://api.cerebras.ai/v1/chat/completions",
                    self.cerebras_key,
                    getattr(settings, "CEREBRAS_MODEL", "llama-3.3-70b"),
                    system_prompt,
                    user_content,
                ),
            ))
        if self.anthropic_key and not self._is_provider_cooling("anthropic"):
            tasks.append(("anthropic", self._call_anthropic(system_prompt, user_content)))

        valid_decisions: List[Dict[str, Any]] = []
        if tasks:
            results = await asyncio.gather(*(t[1] for t in tasks), return_exceptions=True)
            for (name, _), res in zip(tasks, results):
                if isinstance(res, dict):
                    res["provider"] = name
                    valid_decisions.append(res)

        if valid_decisions:
            for b_name, b_key in (("xkiro", self.xkiro_key), ("freemodel", self.freemodel_key), ("opencode", self.opencode_key)):
                if b_key and self.provider_status.get(b_name, {}).get("status") == "OK":
                    self.provider_status[b_name].update({"status": "STANDBY_BACKUP", "last_error": None})

        backup_chain = (
            ("xkiro", self.xkiro_key, self.xkiro_model, self._call_xkiro),
            ("freemodel", self.freemodel_key, self.freemodel_model, self._call_freemodel),
            ("opencode", self.opencode_key, self.opencode_model, self._call_opencode),
        )
        for b_name, b_key, b_model, b_fn in backup_chain:
            if valid_decisions:
                break
            if not b_key or self._is_provider_cooling(b_name):
                continue
            rem_budget = (deadline_ts - self._monotonic()) if deadline_ts is not None else None
            if rem_budget is not None and rem_budget < 12.0:
                logger.warning(
                    f"Skipping {b_name.upper()} backup this cycle: remaining cascade budget {rem_budget:.1f}s < 12.0s; letting next fresh tick retry."
                )
                break
            logger.info(
                f"Primary LLM unavailable/cooling down — failing over immediately to {b_name.upper()} backup ({b_model})."
            )
            b_res = await b_fn(system_prompt, user_content, deadline_ts=deadline_ts)
            if isinstance(b_res, dict):
                b_res["provider"] = b_name
                valid_decisions.append(b_res)

        if not valid_decisions and self.ollama_base_url:
            ollama_res = await self._call_ollama(system_prompt, user_content)
            if isinstance(ollama_res, dict):
                ollama_res["provider"] = "ollama"
                valid_decisions.append(ollama_res)

        return valid_decisions

    async def generate_structured_json(
        self,
        system_prompt: str,
        user_content: str,
        max_total_wait_s: Optional[float] = 40.0,
    ) -> Optional[Dict[str, Any]]:
        """Runs multi-provider LLM failover for offline EOD post-mortem synthesis without Contract-1 trade enforcement."""
        deadline_ts = (
            (self._monotonic() + float(max_total_wait_s))
            if (max_total_wait_s is not None and float(max_total_wait_s) > 0)
            else None
        )
        raw_list = await self._fetch_raw_cloud_decisions(system_prompt, user_content, deadline_ts=deadline_ts)
        await self.publish_status()
        return raw_list[0] if raw_list else None

    async def get_decision(
        self,
        system_prompt: str,
        market_state_json: str,
        previous_decision_json: Optional[str] = None,
        session_ctx: Optional[Dict[str, Any]] = None,
        server_factor_audit: Optional[Dict[str, Any]] = None,
        has_open_position: Optional[bool] = None,
        position_age_seconds: Optional[float] = None,
        max_total_wait_s: Optional[float] = 52.0,
    ) -> Optional[Dict[str, Any]]:
        """
        Queries all configured cloud LLM providers concurrently (with local Ollama fallback).
        Enforces Contract 1 audit checks, deterministic multi-brain consensus, and a bounded
        wall-clock cascade budget so multi-model timeouts never execute stale market snapshots.
        """
        deadline_ts = (
            (self._monotonic() + float(max_total_wait_s))
            if (max_total_wait_s is not None and float(max_total_wait_s) > 0)
            else None
        )
        # Support both pre-formatted Tripartite JSON and legacy callers passing state + previous_decision_json
        if '"part_b_current_market_state"' in market_state_json:
            user_content = market_state_json
        elif previous_decision_json:
            user_content = (
                "=== IMMUTABLE PREVIOUS DECISION RECORD ===\n"
                f"{previous_decision_json}\n"
                "==========================================\n\n"
                "=== LIVE MARKET STATE MATRIX ===\n"
                f"{market_state_json}"
            )
        else:
            user_content = market_state_json

        valid_decisions = await self._fetch_raw_cloud_decisions(system_prompt, user_content, deadline_ts=deadline_ts)
        await self.publish_status()

        if not valid_decisions:
            logger.warning("No configured LLM provider returned a valid JSON decision.")
            return None

        if len(valid_decisions) == 1:
            return self._enforce_contract1(
                valid_decisions[0],
                session_ctx=session_ctx,
                server_factor_audit=server_factor_audit,
                has_open_position=has_open_position,
                position_age_seconds=position_age_seconds,
                authoritative_server_stamp=True,
            )

        # Multi-brain Consensus (2+ active providers)
        return self._merge_consensus(
            valid_decisions,
            session_ctx=session_ctx,
            server_factor_audit=server_factor_audit,
            has_open_position=has_open_position,
            position_age_seconds=position_age_seconds,
            authoritative_server_stamp=True,
        )

    def _merge_consensus(
        self,
        decisions: List[Dict[str, Any]],
        session_ctx: Optional[Dict[str, Any]] = None,
        server_factor_audit: Optional[Dict[str, Any]] = None,
        has_open_position: Optional[bool] = None,
        position_age_seconds: Optional[float] = None,
        authoritative_server_stamp: bool = False,
    ) -> Dict[str, Any]:
        """Merges 2+ valid provider decisions with safety-first consensus while preserving Contract 1 audit."""
        ai_exit_enabled = bool(getattr(settings, "AI_EXIT_ENABLED", False))
        primary = next((d for d in decisions if d.get("factor_audit")), decisions[0])
        raw_actions = [str(d.get("action", "OBSERVE")).upper() for d in decisions]
        if not ai_exit_enabled and has_open_position is True:
            actions = [
                ("HOLD" if (a in ("EXIT", "REDUCE", "CLOSE_ALL", "SELL") and str(d.get("provider") or "").lower() != "system") else a)
                for d, a in zip(decisions, raw_actions)
            ]
        else:
            actions = raw_actions
        reasons = [f"[{d.get('provider', 'llm').upper()}] {d.get('reason', 'N/A')}" for d in decisions]
        enforce_kw = {
            "session_ctx": session_ctx,
            "server_factor_audit": server_factor_audit,
            "has_open_position": has_open_position,
            "position_age_seconds": position_age_seconds,
            "authoritative_server_stamp": authoritative_server_stamp,
        }

        if any(a == "CLOSE_ALL" for a in actions):
            merged = dict(primary)
            merged.update({
                "action": "CLOSE_ALL",
                "symbol": "",
                "lots": 0,
                "qty": 0,
                "confidence": 100,
                "reason": " | ".join(reasons),
                "provider": "+".join(d.get("provider", "llm") for d in decisions),
            })
            return self._enforce_contract1(merged, **enforce_kw)

        if any(a in ("ANALYSIS", "MARKET_CLOSED") for a in actions):
            merged = dict(primary)
            closed_mode = "MARKET_CLOSED" if "MARKET_CLOSED" in actions else "ANALYSIS"
            merged.update({
                "action": closed_mode,
                "symbol": "" if closed_mode == "MARKET_CLOSED" else primary.get("symbol", "MACRO"),
                "lots": 0,
                "qty": 0,
                "confidence": 0 if closed_mode == "MARKET_CLOSED" else round(sum(float(d.get("confidence", 0)) for d in decisions) / len(decisions), 1),
                "entry_confidence": 0,
                "reason": " | ".join(reasons),
                "provider": "+".join(d.get("provider", "llm") for d in decisions),
            })
            return self._enforce_contract1(merged, **enforce_kw)

        # Any provider's exit closes the trade; entries still need every provider to agree
        exit_votes = [d for d, a in zip(decisions, actions) if a in ("EXIT", "REDUCE", "SELL")]
        if exit_votes and has_open_position is not False:
            merged = dict(exit_votes[0])
            merged.update({
                "reason": " | ".join(reasons),
                "provider": "+".join(d.get("provider", "llm") for d in decisions),
            })
            return self._enforce_contract1(merged, **enforce_kw)

        first_action = actions[0]
        first_sym = decisions[0].get("symbol", "")
        all_agree = all(a == first_action and d.get("symbol", "") == first_sym for a, d in zip(actions, decisions))
        avg_conf = round(sum(float(d.get("confidence", 0)) for d in decisions) / len(decisions), 1)
        avg_dir = round(sum(float(d.get("direction_confidence", d.get("confidence", 0)) or 0) for d in decisions) / len(decisions), 1)
        avg_setup = round(sum(float(d.get("setup_confidence", d.get("confidence", 0)) or 0) for d in decisions) / len(decisions), 1)
        avg_entry = round(sum(float(d.get("entry_confidence", d.get("confidence", 0)) or 0) for d in decisions) / len(decisions), 1)

        merged = dict(primary)
        merged["provider"] = "+".join(d.get("provider", "llm") for d in decisions)
        merged["reason"] = " | ".join(reasons)
        merged["direction_confidence"] = avg_dir
        merged["setup_confidence"] = avg_setup
        cd_vals = [d.get("cooldown_seconds") for d in decisions if d.get("cooldown_seconds") is not None]
        if cd_vals:
            try:
                merged["cooldown_seconds"] = int(round(max(float(v) for v in cd_vals)))
            except (TypeError, ValueError):
                pass

        if all_agree and first_action not in ("OBSERVE", "HOLD", "NO_TRADE", "MARKET_CLOSED"):
            merged["confidence"] = avg_conf
            merged["entry_confidence"] = avg_entry
            return self._enforce_contract1(merged, **enforce_kw)

        hold_confs = [float(d["confidence"]) for d in decisions if d.get("confidence") is not None]
        if all_agree and first_action == "HOLD" and hold_confs:
            merged["confidence"] = min(hold_confs)
            hold_sls = []
            for d in decisions:
                try:
                    v = float(str(d.get("stop_loss")).replace("₹", "").replace(",", "").strip()) if d.get("stop_loss") is not None else 0.0
                    if v > 0:
                        hold_sls.append(v)
                except (TypeError, ValueError):
                    pass
            if hold_sls:
                merged["stop_loss"] = max(hold_sls)

        if not all_agree:
            merged["action"] = "OBSERVE"
            merged["direction"] = "NEUTRAL"
            merged["symbol"] = ""
            merged["lots"] = 0
            merged["qty"] = 0
            merged["confidence"] = min(float(d.get("confidence", 60)) for d in decisions)
            merged["entry_confidence"] = 0
            merged["reason"] = f"MULTI-BRAIN DIVERGENCE ({'/'.join(actions)} -> OBSERVE): " + " | ".join(reasons)

        return self._enforce_contract1(merged, **enforce_kw)

    def _enforce_contract1(
        self,
        decision: Dict[str, Any],
        session_ctx: Optional[Dict[str, Any]] = None,
        server_factor_audit: Optional[Dict[str, Any]] = None,
        has_open_position: Optional[bool] = None,
        position_age_seconds: Optional[float] = None,
        authoritative_server_stamp: bool = False,
    ) -> Dict[str, Any]:
        """Recomputes factor_audit.summary_metrics independently in Python, separates confidences, and enforces session/audit locks."""
        tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.datetime.now(tz)

        if authoritative_server_stamp:
            decision["timestamp"] = now_ist.isoformat()
            if str(decision.get("action", "")).upper() not in ("ANALYSIS", "MARKET_CLOSED"):
                decision["decision_id"] = f"DEC_{now_ist.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:4].upper()}"
        decision.setdefault("decision_id", f"DEC_{now_ist.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:4].upper()}")
        decision.setdefault("timestamp", now_ist.isoformat())
        decision.setdefault("instrument", "NIFTY50")
        decision.setdefault("timeframe", "1m")
        decision.setdefault("direction", "NEUTRAL")
        decision.setdefault("setup", "REGIME_OBSERVATION")

        if session_ctx:
            decision["trade_date"] = session_ctx.get("trade_date")
            decision["day_of_week"] = session_ctx.get("day_of_week")
            decision["market_session"] = session_ctx.get("market_session")

        action = str(decision.get("action", "OBSERVE")).upper()
        confidence = int(round(max(0.0, min(100.0, float(decision.get("confidence", 0) or 0)))))
        dir_conf = decision.get("direction_confidence")
        setup_conf = decision.get("setup_confidence")
        entry_conf = decision.get("entry_confidence")

        dir_conf_val = int(round(max(0.0, min(100.0, float(confidence if dir_conf is None else dir_conf)))))
        setup_conf_val = int(round(max(0.0, min(100.0, float(confidence if setup_conf is None else setup_conf)))))
        if entry_conf is None:
            entry_conf_val = confidence if action in ("ENTER_CALL", "ENTER_PUT", "BUY") else 0
        else:
            entry_conf_val = int(round(max(0.0, min(100.0, float(entry_conf)))))

        lots = int(decision.get("lots", decision.get("qty", 0)) or 0)
        block_reasons: List[str] = []

        # Merge authoritative server 32-factor audit when supplied; preserve small-list synthetic check if None
        llm_audit = decision.get("factor_audit") if isinstance(decision.get("factor_audit"), dict) else None
        if isinstance(server_factor_audit, dict) and isinstance(server_factor_audit.get("factors"), list):
            merged_audit = {
                "summary_metrics": dict(server_factor_audit.get("summary_metrics") or {}),
                "factors": list(server_factor_audit["factors"]),
            }
            if llm_audit and isinstance(llm_audit.get("factors"), list) and llm_audit["factors"]:
                merged_audit["llm_highlights"] = llm_audit["factors"]
            decision["factor_audit"] = merged_audit

        # Recalculate factor_audit summary_metrics deterministically
        audit = decision.get("factor_audit")
        hard_unavailable = 0
        critical_conflicts = 0
        if isinstance(audit, dict) and isinstance(audit.get("factors"), list) and audit["factors"]:
            factors = audit["factors"]
            available = sum(1 for f in factors if str(f.get("status", "")).upper() == "AVAILABLE")
            conflicting = sum(1 for f in factors if str(f.get("status", "")).upper() == "CONFLICTING")
            unavailable = sum(1 for f in factors if str(f.get("status", "")).upper() == "UNAVAILABLE")
            bullish = sum(1 for f in factors if str(f.get("evidence", "")).upper() == "BULLISH")
            bearish = sum(1 for f in factors if str(f.get("evidence", "")).upper() == "BEARISH")
            neutral = sum(1 for f in factors if str(f.get("evidence", "")).upper() in ("NEUTRAL", "MISSING"))
            hard_unavailable = sum(
                1 for f in factors
                if bool(f.get("critical")) and str(f.get("status", "")).upper() == "UNAVAILABLE"
            )
            critical_conflicts = sum(
                1 for f in factors
                if bool(f.get("critical")) and str(f.get("status", "")).upper() == "CONFLICTING"
            )
            # Only fail Contract 1 on broken/unavailable critical feeds or >2 major critical conflicts
            critical_failures = hard_unavailable + max(0, critical_conflicts - 2)
            existing_sm = audit.get("summary_metrics") if isinstance(audit.get("summary_metrics"), dict) else {}
            directional_votes = bullish + bearish
            net_align = existing_sm.get("net_alignment_pct")
            if net_align is None and directional_votes > 0:
                net_align = round((max(bullish, bearish) / max(1, directional_votes)) * 100.0, 1)

            audit["summary_metrics"] = {
                **existing_sm,
                "total_factors_evaluated": len(factors),
                "available_count": available,
                "conflicting_count": conflicting,
                "unavailable_count": unavailable,
                "bullish_count": bullish,
                "bearish_count": bearish,
                "neutral_count": neutral,
                "critical_failures": critical_failures,
                "net_alignment_pct": net_align if net_align is not None else 0.0,
            }

        # Normalize ambiguous HOLD when flat (no open positions)
        if action == "HOLD" and has_open_position is False:
            action = "OBSERVE"
            decision["action"] = "OBSERVE"
            lots = 0
            entry_conf_val = 0
            block_reasons.append("FLAT_HOLD_NORMALIZED_TO_OBSERVE")

        # Hard session gate when closed or closing embargo
        if session_ctx:
            is_open = bool(session_ctx.get("is_market_open", True))
            new_entries_allowed = bool(session_ctx.get("new_entries_allowed", True))
            mkt_phase = session_ctx.get("market_session", "UNKNOWN")
            if not is_open and action in ("ENTER_CALL", "ENTER_PUT", "BUY", "HOLD", "OBSERVE"):
                if action != "MARKET_CLOSED":
                    decision["action"] = "MARKET_CLOSED"
                action = decision["action"]
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                confidence = 0
                block_reasons.append(f"MARKET_CLOSED:{mkt_phase}")
            elif is_open and not new_entries_allowed and action in ("ENTER_CALL", "ENTER_PUT", "BUY"):
                decision["action"] = "OBSERVE"
                action = "OBSERVE"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                block_reasons.append(f"SESSION_EMBARGO:{mkt_phase}")
                decision["reason"] = f"[SESSION GUARD: {mkt_phase} blocks new option entries] {decision.get('reason', '')}"

        ai_exit_enabled = bool(getattr(settings, "AI_EXIT_ENABLED", False))
        is_system_actor = str(decision.get("provider") or "").lower() == "system"
        hold_floor = int(getattr(settings, "AI_HOLD_MIN_CONFIDENCE", 55) or 0)
        min_hold_secs = max(0, int(getattr(settings, "MIN_HOLD_SECONDS", 180) or 0))
        inside_min_hold = position_age_seconds is not None and float(position_age_seconds) < float(min_hold_secs)
        if action in ("EXIT", "REDUCE", "CLOSE_ALL", "SELL") and has_open_position is True and not is_system_actor:
            if not ai_exit_enabled:
                decision["blocked_action"] = action
                action = "HOLD"
                decision["action"] = "HOLD"
                block_reasons.append("AI_EXIT_DISABLED:SYSTEM_SL_TP_ACTIVE")
                decision["reason"] = f"[AI EXIT DISABLED: Server 1s SL/TP/TSL manages exits] {decision.get('reason', '')}"
            elif inside_min_hold and confidence < 85:
                decision["blocked_action"] = action
                action = "HOLD"
                decision["action"] = "HOLD"
                block_reasons.append(f"EXIT_BLOCKED_IN_MIN_HOLD:{int(float(position_age_seconds))}s<{min_hold_secs}s")
                decision["reason"] = f"[ANTI-CHURN MIN_HOLD ({int(float(position_age_seconds))}s<{min_hold_secs}s): holding] {decision.get('reason', '')}"
        elif (
            ai_exit_enabled
            and action == "HOLD"
            and has_open_position is True
            and hold_floor > 0
            and decision.get("confidence") is not None
            and confidence < hold_floor
        ):
            if inside_min_hold:
                block_reasons.append(f"HOLD_CONF_LOW_IN_MIN_WINDOW:{int(float(position_age_seconds))}s<{min_hold_secs}s")
            else:
                action = "EXIT"
                decision["action"] = "EXIT"
                decision["_ai_confidence_exit"] = True
                decision["reason"] = f"[AI CONFIDENCE EXIT: {confidence}% < {hold_floor}%] {decision.get('reason', '')}"

        is_entry = action in ("ENTER_CALL", "ENTER_PUT", "BUY")
        min_conf_req = max(90, int(getattr(self, "min_confidence", 90) or 90))
        execution_authorized = False
        if is_entry:
            effective_entry_conf = entry_conf_val if decision.get("entry_confidence") is not None else confidence
            dir_u = str(decision.get("direction") or "").upper()
            dir_mismatch = (
                (action == "ENTER_CALL" and dir_u == "BEARISH")
                or (action == "ENTER_PUT" and dir_u == "BULLISH")
            )
            audit_sm = (audit or {}).get("summary_metrics") or {} if isinstance(audit, dict) else {}
            total_eval = int(audit_sm.get("total_factors_evaluated") or 0)
            net_align_v = float(audit_sm.get("net_alignment_pct") or 0.0)
            dom_bias_v = str(audit_sm.get("dominant_bias") or "").upper()
            micro_bias_v = str(audit_sm.get("micro_bias") or "").upper()
            micro_align_v = float(audit_sm.get("micro_alignment_pct") or 0.0)
            rev_det_v = str(audit_sm.get("reversal_detected") or "NONE").upper()
            setup_u = str(decision.get("setup") or "").upper()
            # Validated playbooks were tested without the factor-audit / confidence vetoes; RiskManager re-verifies the claim
            validated_entry = bool(decision.get("validated_playbook")) and setup_u in VALIDATED_PLAYBOOKS

            # Allow verified real-time top/bottom reversals & microstructure flips without waiting for
            # yesterday-anchored full-day 32-factor scorecard bias to erase the morning's entire gain!
            verified_reversal_bypass = (
                (
                    action == "ENTER_PUT"
                    and (
                        rev_det_v == "BEARISH_TOP_REVERSAL"
                        or (
                            (
                                setup_u.startswith("REVERSAL_")
                                or setup_u.startswith("SCALP_REJECTION")
                                or setup_u == "FAILED_AUCTION_REVERSAL"
                            )
                            and micro_bias_v == "BEARISH"
                            and micro_align_v >= 68.0
                        )
                    )
                )
                or (
                    action == "ENTER_CALL"
                    and (
                        rev_det_v == "BULLISH_BOTTOM_REVERSAL"
                        or (
                            (
                                setup_u.startswith("REVERSAL_")
                                or setup_u.startswith("SCALP_BOUNCE")
                                or setup_u == "FAILED_AUCTION_REVERSAL"
                            )
                            and micro_bias_v == "BULLISH"
                            and micro_align_v >= 68.0
                        )
                    )
                )
            )
            bias_mismatch_32 = (
                bool(getattr(settings, "AI_FACTOR_VETO", False))
                and total_eval >= 16
                and not verified_reversal_bypass
                and (
                    net_align_v < 74.0
                    or (action == "ENTER_CALL" and dom_bias_v != "BULLISH")
                    or (action == "ENTER_PUT" and dom_bias_v != "BEARISH")
                )
            )
            if dir_mismatch:
                decision["blocked_action"] = action
                decision["action"] = "OBSERVE"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                block_reasons.append(f"DIRECTION_ACTION_CONFLICT:{action}_VS_{dir_u}")
                decision["reason"] = f"[PYTHON AUDIT GUARDRAIL: {action} conflicts with direction={dir_u}] {decision.get('reason', '')}"
            elif validated_entry:
                execution_authorized = True
            elif hard_unavailable > 0:
                decision["action"] = "OBSERVE"
                decision["direction"] = "NEUTRAL"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                block_reasons.append(f"CRITICAL_FEED_UNAVAILABLE:{hard_unavailable}")
                decision["reason"] = f"[PYTHON AUDIT GUARDRAIL: {hard_unavailable} critical feed(s) unavailable] {decision.get('reason', '')}"
            elif critical_conflicts > 2:
                decision["action"] = "OBSERVE"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                block_reasons.append(f"CRITICAL_CONFLICTS:{critical_conflicts}")
                decision["reason"] = f"[PYTHON AUDIT GUARDRAIL: {critical_conflicts} critical conflicts (>2 max)] {decision.get('reason', '')}"
            elif bias_mismatch_32:
                decision["blocked_action"] = action
                decision["action"] = "OBSERVE"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                if net_align_v < 74.0:
                    block_reasons.append(f"SNIPER_LOW_FACTOR_ALIGNMENT:{net_align_v:.1f}<74.0")
                    decision["reason"] = f"[SNIPER PATIENCE GUARD: 32-factor alignment {net_align_v:.1f}% < 74%] {decision.get('reason', '')}"
                else:
                    block_reasons.append(f"SNIPER_BIAS_MISMATCH:{action}_VS_{dom_bias_v}")
                    decision["reason"] = f"[SNIPER PATIENCE GUARD: {action} conflicts with 32-factor bias {dom_bias_v}] {decision.get('reason', '')}"
            elif effective_entry_conf < min_conf_req:
                decision["action"] = "OBSERVE"
                decision["symbol"] = ""
                lots = 0
                entry_conf_val = 0
                block_reasons.append(f"LOW_ENTRY_CONFIDENCE:{effective_entry_conf}<{min_conf_req}")
                decision["reason"] = (
                    f"[PATIENCE GUARDRAIL: Entry confidence {effective_entry_conf:.0f}% < {min_conf_req}%] "
                    f"{decision.get('reason', '')}"
                )
            else:
                execution_authorized = True
        elif action in ("EXIT", "REDUCE", "CLOSE_ALL", "SELL"):
            execution_authorized = True

        decision["lots"] = lots
        decision["qty"] = lots
        decision["confidence"] = confidence
        decision["direction_confidence"] = dir_conf_val
        decision["setup_confidence"] = setup_conf_val
        decision["entry_confidence"] = entry_conf_val
        for price_k in ("stop_loss", "take_profit"):
            if price_k in decision:
                raw_p = decision.get(price_k)
                try:
                    clean_p = float(str(raw_p).replace("₹", "").replace(",", "").strip()) if raw_p is not None else 0.0
                    if clean_p > 0:
                        decision[price_k] = round(clean_p, 2)
                    else:
                        decision.pop(price_k, None)
                except (TypeError, ValueError):
                    decision.pop(price_k, None)
        cd_val: Optional[int] = None
        if decision.get("cooldown_seconds") is not None:
            try:
                cd_val = int(round(max(0.0, min(1800.0, float(decision["cooldown_seconds"])))))
                decision["cooldown_seconds"] = cd_val
            except (TypeError, ValueError):
                decision.pop("cooldown_seconds", None)
                cd_val = None
        rc_doc = {
            "execution_authorized": execution_authorized,
            "max_lots_permitted": lots if execution_authorized else 0,
            "min_confidence_required": self.min_confidence,
            "block_reasons": block_reasons,
            "market_session": session_ctx.get("market_session") if session_ctx else decision.get("market_session"),
            "new_entries_allowed": session_ctx.get("new_entries_allowed") if session_ctx else True,
        }
        if cd_val is not None:
            rc_doc["llm_cooldown_seconds"] = cd_val
        decision["risk_controls"] = rc_doc
        return decision

    async def _call_tokenrouter(
        self,
        system_prompt: str,
        user_content: str,
        deadline_ts: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Calls TokenRouter OpenAI-compatible free models with automatic failover across:
        1) Configured API keys (primary -> secondary on HTTP 429 limit / 401 / 403), and
        2) Optional secondary allowed model within a bounded wall-clock cascade budget.
        """
        keys = list(self.tokenrouter_keys)
        if self.tokenrouter_key and self.tokenrouter_key not in keys:
            keys.insert(0, self.tokenrouter_key)
        if not keys:
            return None

        if deadline_ts is None:
            deadline_ts = self._monotonic() + 42.0

        url = f"{self.tokenrouter_base_url}/chat/completions"
        models = self._get_tokenrouter_models()

        now_ts = time.time()
        n_keys = len(keys)
        slot_order = [(self._tokenrouter_active_slot + offset) % n_keys for offset in range(n_keys)]
        active_models = [m for m in models if now_ts >= float(self._tokenrouter_model_cooldowns.get(m, 0.0) or 0.0)]
        if not active_models:
            active_models = list(models)

        all_rate_limited = True
        earliest_resume = float("inf")
        auth_failed_slots: set[int] = set()
        key_429_hits: Dict[int, float] = {}
        attempts_made = 0

        for m_idx, model_name in enumerate(active_models):
            check_ts = time.time()
            candidate_slots = [
                idx
                for idx in slot_order
                if idx not in auth_failed_slots
                and check_ts >= float(self._tokenrouter_key_cooldowns.get(idx, 0.0) or 0.0)
            ]
            if not candidate_slots:
                candidate_slots = [idx for idx in slot_order if idx not in auth_failed_slots]
            if not candidate_slots:
                break

            slots_429_on_model: List[tuple[int, float]] = []
            budget_exhausted = False
            for s_pos, slot_idx in enumerate(candidate_slots):
                rem_budget = deadline_ts - self._monotonic()
                if attempts_made > 0 and rem_budget < 12.0:
                    logger.warning(
                        f"TOKENROUTER cascade budget exhausted ({rem_budget:.1f}s remaining < 12.0s); halting retries this cycle."
                    )
                    budget_exhausted = True
                    break
                attempts_made += 1
                has_next_tr = (m_idx < len(active_models) - 1) or (s_pos < len(candidate_slots) - 1)
                has_backup = self._has_uncooled_backup_provider()
                if (has_next_tr or has_backup) and rem_budget >= 25.0:
                    cap_s = 15.0 if has_backup else 20.0
                    req_timeout = min(cap_s, max(8.0, rem_budget - 13.0))
                else:
                    req_timeout = min(28.0, max(8.0, rem_budget))
                api_key = keys[slot_idx]
                self.provider_status["tokenrouter"]["model"] = model_name
                self.provider_status["tokenrouter"]["active_key_slot"] = f"{slot_idx + 1}/{n_keys}"
                res = await self._call_openai_compatible(
                    "tokenrouter",
                    url,
                    api_key,
                    model_name,
                    system_prompt,
                    user_content,
                    defer_error_status=True,
                    request_timeout=req_timeout,
                )
                if isinstance(res, dict):
                    self._clear_model_failure("tokenrouter", model_name)
                    self._tokenrouter_429_streak = 0
                    now_ok = time.time()
                    for bad_slot, wait_s in slots_429_on_model:
                        self._tokenrouter_key_cooldowns[bad_slot] = now_ok + wait_s
                    self._tokenrouter_key_cooldowns.pop(slot_idx, None)
                    self._tokenrouter_active_slot = slot_idx
                    if m_idx > 0:
                        logger.info(
                            f"TOKENROUTER failover model {model_name} succeeded (key#{slot_idx + 1}/{n_keys})."
                        )
                    return res

                meta = self._last_http_meta.get("tokenrouter") or {}
                code = int(meta.get("status_code") or 0)
                if code == 429:
                    wait_sec = float(meta.get("wait_sec") or 90.0)
                    cd_until = time.time() + wait_sec
                    slots_429_on_model.append((slot_idx, wait_sec))
                    key_429_hits[slot_idx] = max(key_429_hits.get(slot_idx, 0.0), wait_sec)
                    earliest_resume = min(earliest_resume, cd_until)
                    if s_pos < len(candidate_slots) - 1:
                        logger.warning(
                            f"TOKENROUTER key#{slot_idx + 1}/{n_keys} rate/limit reached (429) on {model_name}: automatically shifting to next backup key..."
                        )
                    continue
                elif code in (401, 403):
                    all_rate_limited = False
                    cd_until = time.time() + 300.0
                    self._tokenrouter_key_cooldowns[slot_idx] = cd_until
                    auth_failed_slots.add(slot_idx)
                    earliest_resume = min(earliest_resume, cd_until)
                    logger.warning(
                        f"TOKENROUTER key#{slot_idx + 1}/{n_keys} auth rejected ({code}): shifting to next backup key..."
                    )
                    continue
                else:
                    # Model/worker outage (ReadTimeout/5xx/404/parse): cool this model with exponential backoff and pivot
                    all_rate_limited = False
                    base_cd = 300.0 if code in (400, 404) else 120.0
                    model_cd = self._record_model_failure("tokenrouter", model_name, base_cooldown=base_cd)
                    self._tokenrouter_model_cooldowns[model_name] = time.time() + model_cd
                    earliest_resume = min(earliest_resume, time.time() + 60.0)
                    if m_idx < len(active_models) - 1:
                        rem_next = deadline_ts - self._monotonic()
                        if rem_next < 12.0:
                            logger.warning(
                                f"TOKENROUTER cascade budget exhausted ({rem_next:.1f}s remaining < 12.0s); halting retries this cycle."
                            )
                            budget_exhausted = True
                            break
                        err_lbl = code or meta.get("err_txt") or "ERR"
                        logger.warning(
                            f"TOKENROUTER model {model_name} unavailable ({err_lbl}): shifting to failover model {active_models[m_idx + 1]}..."
                        )
                    break

            if budget_exhausted:
                break

            if slots_429_on_model and len(slots_429_on_model) >= len(candidate_slots):
                model_wait = max(w for _, w in slots_429_on_model)
                self._tokenrouter_model_cooldowns[model_name] = time.time() + model_wait
                if m_idx < len(active_models) - 1:
                    logger.warning(
                        f"TOKENROUTER model {model_name} rate-limited (429) across active keys: shifting to failover model {active_models[m_idx + 1]}..."
                    )

        # All available keys/models exhausted or failed this cycle -> apply cooldown cleanly so FreeModel/backup activates
        if all_rate_limited and n_keys > 0:
            now_rl = time.time()
            self._tokenrouter_429_streak += 1
            for slot_idx, wait_s in key_429_hits.items():
                self._tokenrouter_key_cooldowns[slot_idx] = now_rl + wait_s
            self._tokenrouter_model_cooldowns.clear()
            cd_target = earliest_resume if earliest_resume < float("inf") else (now_rl + 90.0)
            escalated_wait = min(300.0, 90.0 * (2 ** min(2, max(0, self._tokenrouter_429_streak - 1))))
            wait_secs = max(15.0, cd_target - now_rl, escalated_wait)
            self._rate_limit_until["tokenrouter"] = now_rl + wait_secs
            self.provider_status["tokenrouter"].update({
                "status": "RATE_LIMITED",
                "last_error": f"HTTP 429 rate/token limit reached across all {n_keys} TokenRouter keys (cooling down {int(wait_secs)}s)",
            })
            logger.warning(f"TOKENROUTER: all {n_keys} keys rate-limited (429); cooling down for {int(wait_secs)}s.")
        elif self._last_http_meta.get("tokenrouter"):
            meta = self._last_http_meta["tokenrouter"]
            code = int(meta.get("status_code") or 0)
            cd_target = earliest_resume if earliest_resume < float("inf") else (time.time() + 60.0)
            cool_secs = max(15.0, cd_target - time.time())
            self._rate_limit_until["tokenrouter"] = time.time() + cool_secs
            self.provider_status["tokenrouter"].update({
                "status": "AUTH_ERROR" if code in (401, 403) else "ERROR",
                "last_error": meta.get("err_txt") or f"All {n_keys} TokenRouter key(s) failed this cycle",
                "latency_ms": meta.get("latency_ms"),
            })
        return None

    async def _call_openai_model_cascade(
        self,
        provider_name: str,
        base_url: str,
        api_key: str,
        primary_model: str,
        fallback_models: List[str],
        model_cooldowns: Dict[str, float],
        system_prompt: str,
        user_content: str,
        *,
        deadline_ts: Optional[float] = None,
        extra_headers: Optional[Dict[str, str]] = None,
        default_budget_s: float = 50.0,
        max_single_timeout: float = 18.0,
        fallback_timeout: float = 28.0,
        has_downstream_backup: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Shared multi-model cascading caller bounded by wall-clock budget and per-model cooldowns."""
        if not api_key:
            return None

        if deadline_ts is None:
            deadline_ts = self._monotonic() + float(default_budget_s)

        url = f"{base_url.rstrip('/')}/chat/completions"
        all_models: List[str] = [primary_model]
        for fb in fallback_models:
            if fb and fb not in all_models:
                all_models.append(fb)

        now_ts = time.time()
        active_models = [m for m in all_models if now_ts >= float(model_cooldowns.get(m, 0.0) or 0.0)]
        if not active_models:
            active_models = all_models

        all_rate_limited = True
        earliest_resume = float("inf")
        p_label = provider_name.upper()

        for idx, model_name in enumerate(active_models):
            rem_budget = deadline_ts - self._monotonic()
            if idx > 0 and rem_budget < 12.0:
                logger.warning(
                    f"{p_label} failover cascade budget exhausted ({rem_budget:.1f}s remaining < 12.0s); halting remaining models this cycle."
                )
                break

            has_more = (idx < len(active_models) - 1) or has_downstream_backup
            if has_more and rem_budget >= 25.0:
                req_timeout = min(float(max_single_timeout), max(10.0, rem_budget - 12.5))
            else:
                req_timeout = min(float(fallback_timeout), max(10.0, rem_budget))

            self.provider_status[provider_name]["model"] = model_name
            res = await self._call_openai_compatible(
                provider_name,
                url,
                api_key,
                model_name,
                system_prompt,
                user_content,
                extra_headers=extra_headers,
                defer_error_status=True,
                request_timeout=req_timeout,
            )
            if isinstance(res, dict):
                self._clear_model_failure(provider_name, model_name)
                model_cooldowns.pop(model_name, None)
                return res

            meta = self._last_http_meta.get(provider_name) or {}
            code = int(meta.get("status_code") or 0)
            err_lower = str(meta.get("err_txt") or "").lower()

            is_free_gate_429 = (
                code == 429
                and (
                    meta.get("error_type") == "FreeUsageLimitError"
                    or "freeusagelimit" in err_lower
                    or "opencode go" in err_lower
                    or "free usage limit reached" in err_lower
                )
            )
            if is_free_gate_429:
                self._rate_limit_until[provider_name] = time.time() + 1800.0
                self.provider_status[provider_name].update({
                    "status": "QUOTA_EXHAUSTED",
                    "last_error": meta.get("err_txt") or "HTTP 429 FreeUsageLimitError (OpenCode Go / balance required)",
                    "latency_ms": meta.get("latency_ms"),
                })
                logger.warning(
                    f"{p_label} free-tier usage restricted externally ({model_name}); cooling {p_label} 1800s."
                )
                return None

            is_model_403 = code == 403 and bool(meta.get("model_scoped"))
            if code in (401, 402) or (code == 403 and not is_model_403):
                all_rate_limited = False
                if code == 402:
                    self._rate_limit_until[provider_name] = time.time() + float(meta.get("wait_sec") or 900.0)
                self.provider_status[provider_name].update({
                    "status": "QUOTA_EXHAUSTED" if code == 402 else "AUTH_ERROR",
                    "last_error": meta.get("err_txt") or f"HTTP {code}",
                    "latency_ms": meta.get("latency_ms"),
                })
                return None
            elif code == 429:
                wait_sec = float(meta.get("wait_sec") or 90.0)
                cd_until = time.time() + wait_sec
                model_cooldowns[model_name] = cd_until
                earliest_resume = min(earliest_resume, cd_until)
            else:
                all_rate_limited = False
                base_cd = 1800.0 if (is_model_403 or code == 404) else 120.0
                cd_sec = (
                    base_cd
                    if (is_model_403 or code == 404)
                    else self._record_model_failure(provider_name, model_name, base_cooldown=base_cd)
                )
                cd_until = time.time() + cd_sec
                model_cooldowns[model_name] = cd_until
                earliest_resume = min(earliest_resume, time.time() + min(180.0, cd_sec))

            if idx < len(active_models) - 1:
                rem_next = deadline_ts - self._monotonic()
                if rem_next < 12.0:
                    logger.warning(
                        f"{p_label} model {model_name} unavailable ({code or 'ERR'}); cascade budget exhausted ({rem_next:.1f}s remaining < 12.0s), halting retries this cycle."
                    )
                    break
                logger.warning(
                    f"{p_label} model {model_name} unavailable ({code or 'ERR'}): shifting to backup model {active_models[idx + 1]}..."
                )

        meta = self._last_http_meta.get(provider_name) or {}
        if all_rate_limited:
            cd_target = earliest_resume if earliest_resume < float("inf") else (time.time() + 90.0)
            wait_secs = max(15.0, cd_target - time.time())
            self._rate_limit_until[provider_name] = time.time() + wait_secs
            self.provider_status[provider_name].update({
                "status": "RATE_LIMITED",
                "last_error": f"HTTP 429 across {p_label} models (cooling {int(wait_secs)}s)",
                "latency_ms": meta.get("latency_ms"),
            })
        elif meta:
            self.provider_status[provider_name].update({
                "status": "ERROR",
                "last_error": meta.get("err_txt") or f"All {p_label} models failed this cycle",
                "latency_ms": meta.get("latency_ms"),
            })
        return None

    async def _call_xkiro(
        self,
        system_prompt: str,
        user_content: str,
        deadline_ts: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Calls xKiro free/promo OpenAI-compatible gateway with Qwen multi-model failover."""
        return await self._call_openai_model_cascade(
            "xkiro",
            self.xkiro_base_url,
            self.xkiro_key,
            self.xkiro_model,
            self.xkiro_fallback_models,
            self._xkiro_model_cooldowns,
            system_prompt,
            user_content,
            deadline_ts=deadline_ts,
            default_budget_s=45.0,
            max_single_timeout=18.0,
            fallback_timeout=28.0,
            has_downstream_backup=self._has_uncooled_backup_provider({"xkiro"}),
        )

    async def _call_freemodel(
        self,
        system_prompt: str,
        user_content: str,
        deadline_ts: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Calls FreeModel backup with automatic model failover bounded by wall-clock budget."""
        return await self._call_openai_model_cascade(
            "freemodel",
            self.freemodel_base_url,
            self.freemodel_key,
            self.freemodel_model,
            self.freemodel_fallback_models,
            self._freemodel_model_cooldowns,
            system_prompt,
            user_content,
            deadline_ts=deadline_ts,
            default_budget_s=50.0,
            max_single_timeout=16.0,
            fallback_timeout=42.0,
            has_downstream_backup=self._has_uncooled_backup_provider({"xkiro", "freemodel"}),
        )

    async def _call_opencode(
        self,
        system_prompt: str,
        user_content: str,
        deadline_ts: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Calls OpenCode Inference OpenAI-compatible endpoint cleanly with FreeUsageLimit protection."""
        oc_headers = {"x-opencode-session": self.opencode_session_id} if self.opencode_session_id else None
        return await self._call_openai_model_cascade(
            "opencode",
            self.opencode_base_url,
            self.opencode_key,
            self.opencode_model,
            self.opencode_fallback_models,
            self._opencode_model_cooldowns,
            system_prompt,
            user_content,
            deadline_ts=deadline_ts,
            extra_headers=oc_headers,
            default_budget_s=35.0,
            max_single_timeout=16.0,
            fallback_timeout=28.0,
            has_downstream_backup=False,
        )

    async def _call_openai_compatible(
        self,
        provider_name: str,
        url: str,
        api_key: str,
        model: str,
        system_prompt: str,
        user_content: str,
        extra_headers: Optional[Dict[str, str]] = None,
        defer_error_status: bool = False,
        request_timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """Shared caller for OpenAI-compatible free/paid endpoints (TokenRouter, Groq, OpenRouter, Cerebras)."""
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        if extra_headers:
            headers.update(extra_headers)

        model_lower = str(model or "").lower()
        supports_thinking_toggle = provider_name in ("tokenrouter", "freemodel") and (
            "deepseek" in model_lower or "glm" in model_lower
        )
        base_payload: Dict[str, Any] = {
            "model": model,
            "temperature": 0.0,
            "max_tokens": 2400 if supports_thinking_toggle or provider_name in ("tokenrouter", "groq", "cerebras") else 3200,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_content},
            ],
        }
        payload: Dict[str, Any] = {
            **base_payload,
            "response_format": {"type": "json_object"},
        }
        if supports_thinking_toggle:
            # Disable extended <think> chains on DeepSeek / GLM models for fast latency & zero wasted reasoning tokens
            payload["thinking"] = {"type": "disabled"}

        post_kwargs: Dict[str, Any] = {"headers": headers, "json": payload}
        if request_timeout is not None:
            post_kwargs["timeout"] = max(4.0, float(request_timeout))
        elif provider_name == "tokenrouter":
            # Allow 28s for rich 32-factor DeepSeek reasoning while still capping stalled workers
            post_kwargs["timeout"] = 28.0
        elif provider_name == "freemodel":
            post_kwargs["timeout"] = 42.0

        t0 = time.time()
        try:
            response = await self.client.post(url, **post_kwargs)
            if response.status_code in (400, 422):
                err_lower = response.text.lower()
                fallback_payload = dict(payload)
                changed = False
                if "thinking" in fallback_payload and any(
                    tok in err_lower
                    for tok in ("thinking", "reasoning", "unknown", "unrecognized", "unsupported", "extra", "invalid", "not permitted")
                ):
                    fallback_payload.pop("thinking", None)
                    changed = True
                if "response_format" in fallback_payload and (
                    "response_format" in err_lower or (response.status_code == 400 and not changed and "json" in err_lower)
                ):
                    fallback_payload.pop("response_format", None)
                    changed = True
                if changed:
                    fallback_kwargs = dict(post_kwargs, json=fallback_payload)
                    response = await self.client.post(url, **fallback_kwargs)

            latency_ms = round((time.time() - t0) * 1000, 1)
            rem_tok_raw = response.headers.get("x-ratelimit-remaining-tokens")
            lim_tok_raw = response.headers.get("x-ratelimit-limit-tokens")
            if rem_tok_raw is not None:
                try:
                    self.provider_status[provider_name]["remaining_tokens"] = int(float(rem_tok_raw))
                except Exception:
                    pass
            if lim_tok_raw is not None:
                try:
                    self.provider_status[provider_name]["token_limit"] = int(float(lim_tok_raw))
                except Exception:
                    pass

            if response.status_code == 200:
                data = response.json()
                choices = data.get("choices") or []
                message = (choices[0].get("message") or {}) if choices else {}
                text_response = message.get("content") or message.get("reasoning_content") or message.get("reasoning") or ""
                parsed = self._parse_json(text_response)
                self._last_http_meta[provider_name] = {"status_code": 200, "latency_ms": latency_ms}
                self.provider_status[provider_name].update({
                    "model": model,
                    "status": "OK" if parsed else "PARSE_ERROR",
                    "last_error": None if parsed else "Invalid JSON payload from model",
                    "latency_ms": latency_ms,
                })
                return parsed
            elif response.status_code == 402:
                err_code = ""
                err_msg = response.text[:260]
                try:
                    err_obj = (response.json() or {}).get("error") or {}
                    err_code = str(err_obj.get("code") or "")
                    if err_obj.get("message"):
                        err_msg = str(err_obj["message"])[:220]
                except Exception:
                    pass
                cooldown_s = 60.0 if err_code == "prompt_exceeds_quota" else 900.0
                self._rate_limit_until[provider_name] = time.time() + cooldown_s
                label = f"HTTP 402 ({err_code or 'quota_exhausted'}): {err_msg}"
                self._last_http_meta[provider_name] = {"status_code": 402, "wait_sec": cooldown_s, "err_txt": label, "latency_ms": latency_ms}
                if not defer_error_status:
                    self.provider_status[provider_name].update({
                        "status": "QUOTA_EXHAUSTED",
                        "last_error": label,
                        "latency_ms": latency_ms,
                    })
                logger.error(f"{provider_name.upper()} Quota Exhausted ({err_code or '402'}): {err_msg} (cooling {int(cooldown_s)}s)")
                return None
            elif response.status_code in (401, 403):
                err_txt = response.text[:260]
                err_code = ""
                model_scoped = False
                try:
                    err_obj = (response.json() or {}).get("error") or {}
                    err_code = str(err_obj.get("code") or "")
                    if err_obj.get("message"):
                        err_txt = str(err_obj["message"])[:220]
                except Exception:
                    pass
                err_low = f"{err_code} {err_txt}".lower()
                if response.status_code == 403 and any(
                    tok in err_low
                    for tok in ("model_discontinued", "permission_denied", "model_not_found", "premium model", "paying customers", "free promotion")
                ):
                    model_scoped = True
                self._last_http_meta[provider_name] = {
                    "status_code": response.status_code,
                    "err_txt": f"HTTP {response.status_code}: {err_txt}",
                    "latency_ms": latency_ms,
                    "model_scoped": model_scoped,
                    "error_code": err_code,
                }
                if not defer_error_status:
                    self.provider_status[provider_name].update({
                        "status": "AUTH_ERROR",
                        "last_error": f"HTTP {response.status_code}: {err_txt}",
                        "latency_ms": latency_ms,
                    })
                logger.error(f"{provider_name.upper()} Auth Error ({response.status_code}): {err_txt}")
                return None
            elif response.status_code == 429:
                raw_ra = response.headers.get("retry-after") or response.headers.get("Retry-After")
                wait_sec = 90.0
                if raw_ra:
                    try:
                        wait_sec = max(15.0, min(300.0, float(raw_ra)))
                    except Exception:
                        wait_sec = 90.0
                err_type = ""
                err_msg = ""
                try:
                    err_obj = (response.json() or {}).get("error") or {}
                    err_type = str(err_obj.get("type") or err_obj.get("code") or "")
                    err_msg = str(err_obj.get("message") or "")[:200]
                except Exception:
                    pass
                err_lbl = f"HTTP 429 ({err_type}): {err_msg}" if err_type and err_msg else "HTTP 429 rate/token limit reached"
                self._last_http_meta[provider_name] = {
                    "status_code": 429,
                    "wait_sec": wait_sec,
                    "err_txt": err_lbl,
                    "error_type": err_type,
                    "latency_ms": latency_ms,
                }
                if not defer_error_status:
                    self._mark_rate_limited(provider_name, response)
                    self.provider_status[provider_name].update({
                        "status": "RATE_LIMITED",
                        "last_error": f"{err_lbl} (cooling down)",
                        "latency_ms": latency_ms,
                    })
                return None
            else:
                err_txt = response.text[:260]
                self._last_http_meta[provider_name] = {"status_code": response.status_code, "err_txt": f"HTTP {response.status_code}: {err_txt}", "latency_ms": latency_ms}
                if not defer_error_status:
                    self.provider_status[provider_name].update({
                        "status": "ERROR",
                        "last_error": f"HTTP {response.status_code}: {err_txt}",
                        "latency_ms": latency_ms,
                    })
                logger.error(f"{provider_name.upper()} Error ({response.status_code}): {err_txt}")
                return None
        except Exception as e:
            err_msg = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            self._last_http_meta[provider_name] = {"status_code": 0, "err_txt": err_msg[:260]}
            if not defer_error_status:
                self.provider_status[provider_name].update({
                    "status": "UNAVAILABLE",
                    "last_error": err_msg[:260],
                })
            logger.error(f"{provider_name.upper()} Request Failed: {err_msg}")
            return None

    async def _call_gemini(self, system_prompt: str, user_content: str) -> Optional[Dict[str, Any]]:
        """Calls Google Gemini API with automatic dynamic model fallback."""
        if not self.gemini_key:
            return None

        models_to_try = [
            "gemini-2.5-flash",
            "gemini-2.0-flash",
            "gemini-2.5-flash-lite",
        ]

        payload = {
            "system_instruction": {"parts": {"text": system_prompt}},
            "contents": [{"parts": [{"text": user_content}]}],
            "generationConfig": {
                "response_mime_type": "application/json",
                "temperature": 0.0,
                "maxOutputTokens": 1500,
            },
        }

        for model in models_to_try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={self.gemini_key}"
            t0 = time.time()
            try:
                response = await self.client.post(url, json=payload)
                latency_ms = round((time.time() - t0) * 1000, 1)
                if response.status_code == 200:
                    data = response.json()
                    text_response = data["candidates"][0]["content"]["parts"][0]["text"]
                    parsed = self._parse_json(text_response)
                    self.provider_status["gemini"].update({
                        "model": model,
                        "status": "OK" if parsed else "PARSE_ERROR",
                        "last_error": None if parsed else "Invalid JSON payload",
                        "latency_ms": latency_ms,
                    })
                    return parsed
                elif response.status_code in (400, 401, 403):
                    err_txt = response.text[:180]
                    is_auth = "API key not valid" in err_txt or response.status_code in (401, 403)
                    self.provider_status["gemini"].update({
                        "status": "AUTH_ERROR" if is_auth else "ERROR",
                        "last_error": f"HTTP {response.status_code}: {err_txt}",
                        "latency_ms": latency_ms,
                    })
                    logger.error(f"Gemini API Error ({model}): {response.status_code} - {err_txt}")
                    if is_auth:
                        return None
                elif response.status_code in (429, 500, 502, 503, 404):
                    if response.status_code == 429:
                        self._mark_rate_limited("gemini", response)
                    self.provider_status["gemini"].update({
                        "status": "RATE_LIMITED" if response.status_code == 429 else "ERROR",
                        "last_error": f"HTTP {response.status_code} on {model}",
                        "latency_ms": latency_ms,
                    })
                    logger.warning(f"Gemini {model} unavailable ({response.status_code}). Trying next...")
                    continue
            except Exception as e:
                self.provider_status["gemini"].update({
                    "status": "UNAVAILABLE",
                    "last_error": str(e)[:180],
                })
                logger.error(f"Gemini Request Failed ({model}): {e}")
                continue

        return None

    async def _call_anthropic(self, system_prompt: str, user_content: str) -> Optional[Dict[str, Any]]:
        """Calls Anthropic Claude API."""
        if not self.anthropic_key:
            return None

        url = "https://api.anthropic.com/v1/messages"
        headers = {
            "x-api-key": self.anthropic_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        models = ["claude-3-5-sonnet-20241022", "claude-3-haiku-20240307"]
        for model in models:
            payload = {
                "model": model,
                "max_tokens": 2500,
                "temperature": 0.0,
                "system": system_prompt,
                "messages": [{"role": "user", "content": user_content}],
            }
            t0 = time.time()
            try:
                response = await self.client.post(url, headers=headers, json=payload)
                latency_ms = round((time.time() - t0) * 1000, 1)
                if response.status_code == 200:
                    data = response.json()
                    text_response = data["content"][0]["text"]
                    parsed = self._parse_json(text_response)
                    self.provider_status["anthropic"].update({
                        "model": model,
                        "status": "OK" if parsed else "PARSE_ERROR",
                        "last_error": None if parsed else "Invalid JSON payload",
                        "latency_ms": latency_ms,
                    })
                    return parsed
                elif response.status_code in (429, 500, 502, 503):
                    continue
                else:
                    self.provider_status["anthropic"].update({
                        "status": "AUTH_ERROR" if response.status_code in (401, 403) else "ERROR",
                        "last_error": f"HTTP {response.status_code}: {response.text[:160]}",
                        "latency_ms": latency_ms,
                    })
                    return None
            except Exception as e:
                self.provider_status["anthropic"].update({"status": "UNAVAILABLE", "last_error": str(e)[:160]})
                continue
        return None

    async def _call_ollama(self, system_prompt: str, user_content: str) -> Optional[Dict[str, Any]]:
        """Queries a local Ollama daemon if installed and running locally (100% free, zero API keys)."""
        try:
            tags_resp = await self.client.get(f"{self.ollama_base_url}/api/tags", timeout=1.5)
            if tags_resp.status_code != 200:
                self.provider_status["ollama"]["status"] = "NOT_RUNNING"
                return None
            models = [m.get("name") for m in tags_resp.json().get("models", []) if m.get("name")]
            if not models:
                self.provider_status["ollama"].update({"status": "NO_MODELS", "last_error": "Ollama running but no models pulled."})
                return None
            chosen_model = self.ollama_model if self.ollama_model in models else models[0]
            self.provider_status["ollama"]["model"] = chosen_model

            t0 = time.time()
            chat_resp = await self.client.post(
                f"{self.ollama_base_url}/api/chat",
                json={
                    "model": chosen_model,
                    "format": "json",
                    "stream": False,
                    "options": {"temperature": 0.0},
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_content},
                    ],
                },
                timeout=35.0,
            )
            latency_ms = round((time.time() - t0) * 1000, 1)
            if chat_resp.status_code == 200:
                text_response = chat_resp.json().get("message", {}).get("content", "")
                parsed = self._parse_json(text_response)
                self.provider_status["ollama"].update({
                    "configured": True,
                    "status": "OK" if parsed else "PARSE_ERROR",
                    "last_error": None if parsed else "Invalid JSON payload",
                    "latency_ms": latency_ms,
                })
                return parsed
        except Exception:
            self.provider_status["ollama"].update({"status": "NOT_RUNNING", "last_error": None})
        return None

    def _parse_json(self, text: str) -> Optional[Dict[str, Any]]:
        """Safely parses and normalizes Contract 1 JSON out of an LLM response (stripping reasoning/think blocks)."""
        if not isinstance(text, str) or not text.strip():
            logger.error("LLM returned empty response text.")
            return None
        raw_text = text.strip()
        try:
            # Strip complete <think>...</think> blocks AND unclosed leading </think> reasoning preambles
            cleaned = re.sub(r"<think>.*?</think>", "", raw_text, flags=re.DOTALL | re.IGNORECASE).strip()
            if "</think>" in cleaned.lower():
                idx_end = cleaned.lower().rfind("</think>")
                cleaned = cleaned[idx_end + 8 :].strip()
            if cleaned.startswith("```json"):
                cleaned = cleaned[7:].strip()
            elif cleaned.startswith("```"):
                cleaned = cleaned[3:].strip()
            if cleaned.endswith("```"):
                cleaned = cleaned[:-3].strip()

            decision = None
            try:
                candidate = json.loads(cleaned)
                if isinstance(candidate, dict):
                    decision = candidate
            except json.JSONDecodeError:
                pass

            # Recover JSON object cleanly via incremental JSONDecoder across stray reasoning prose / braces
            if decision is None:
                decoder = json.JSONDecoder()
                fallback_dict = None
                for pos, ch in enumerate(cleaned):
                    if ch != "{":
                        continue
                    try:
                        obj, _ = decoder.raw_decode(cleaned, pos)
                        if isinstance(obj, dict):
                            if "action" in obj or "decision" in obj:
                                decision = obj
                                break
                            if fallback_dict is None:
                                fallback_dict = obj
                    except json.JSONDecodeError:
                        continue
                if decision is None:
                    decision = fallback_dict

            if not isinstance(decision, dict):
                raise json.JSONDecodeError("No valid JSON object decoded", cleaned, 0)

            for k in [k for k in decision if str(k).startswith("_") or k in _SERVER_ONLY_DECISION_KEYS]:
                decision.pop(k, None)

            # Handle Contract 1 nested schema: { "decision": { "action": ... }, "factor_audit": ... }
            if "decision" in decision and isinstance(decision["decision"], dict):
                inner = decision["decision"]
                for k in (
                    "action",
                    "symbol",
                    "confidence",
                    "direction_confidence",
                    "setup_confidence",
                    "entry_confidence",
                    "reason",
                    "lots",
                    "direction",
                    "setup",
                    "stop_loss",
                    "take_profit",
                    "cooldown_seconds",
                ):
                    if k not in decision and k in inner:
                        decision[k] = inner[k]

            if "lots" in decision and "qty" not in decision:
                decision["qty"] = decision["lots"]
            elif "qty" in decision and "lots" not in decision:
                decision["lots"] = decision["qty"]
            else:
                decision.setdefault("lots", 0)
                decision.setdefault("qty", 0)

            decision.setdefault("symbol", "")
            decision.setdefault("confidence", 75)

            valid_actions = {
                "OBSERVE", "ENTER_CALL", "ENTER_PUT", "HOLD",
                "EXIT", "NO_TRADE", "REDUCE", "CLOSE_ALL", "ANALYSIS", "MARKET_CLOSED",
            }
            act = str(decision.get("action", "")).upper()
            decision["action"] = act if act in valid_actions else "OBSERVE"
            return decision
        except json.JSONDecodeError:
            logger.error(f"LLM did not return valid JSON. Raw output: {text[:300]}")
            return None

    async def shutdown(self):
        if self._client and not self._client.is_closed:
            await self._client.aclose()
