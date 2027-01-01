import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config:
    # Groww Trade API (Sole LIVE Order Execution Broker)
    GROWW_API_KEY = os.getenv("GROWW_API_KEY", "")
    GROWW_API_SECRET = os.getenv("GROWW_API_SECRET", "")
    GROWW_TOTP_TOKEN = os.getenv("GROWW_TOTP_TOKEN", "")
    GROWW_TOTP_SECRET = os.getenv("GROWW_TOTP_SECRET", "")
    GROWW_ACCESS_TOKEN = os.getenv("GROWW_ACCESS_TOKEN", "")
    GROWW_BASE_URL = os.getenv("GROWW_BASE_URL", "https://api.groww.in")
    # Groww WebSocket ticks + quote polling; off keeps Groww to order execution while Upstox supplies prices
    GROWW_MARKET_DATA_ENABLED = (os.getenv("GROWW_MARKET_DATA_ENABLED", "false") or "").strip().lower() in ("1", "true", "yes", "on")

    # Upstox Market Data & Analytics Feed (Read-Only Data Only — NEVER used for LIVE order execution)
    UPSTOX_ANALYTICS_TOKEN = os.getenv("UPSTOX_ANALYTICS_TOKEN", "")
    UPSTOX_API_KEY = os.getenv("UPSTOX_API_KEY", "")
    UPSTOX_API_SECRET = os.getenv("UPSTOX_API_SECRET", "")
    UPSTOX_REDIRECT_URI = os.getenv("UPSTOX_REDIRECT_URI", "")
    UPSTOX_ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "")

    @property
    def UPSTOX_DATA_TOKEN(self) -> str:
        """Prefers 1-year read-only Analytics Token for data ingestion, falling back to OAuth token."""
        return (self.UPSTOX_ANALYTICS_TOKEN or self.UPSTOX_ACCESS_TOKEN or "").strip()

    def reload_groww_env(self) -> None:
        """Hot-reloads Groww credentials from `.env` so daily key updates apply without restarting the server."""
        load_dotenv(override=True)
        self.GROWW_API_KEY = (os.getenv("GROWW_API_KEY", "") or "").strip()
        self.GROWW_API_SECRET = (os.getenv("GROWW_API_SECRET", "") or "").strip()
        self.GROWW_TOTP_TOKEN = (os.getenv("GROWW_TOTP_TOKEN", "") or "").strip()
        self.GROWW_TOTP_SECRET = (os.getenv("GROWW_TOTP_SECRET", "") or "").strip()
        self.GROWW_ACCESS_TOKEN = (os.getenv("GROWW_ACCESS_TOKEN", "") or "").strip()
        self.GROWW_BASE_URL = (os.getenv("GROWW_BASE_URL", "https://api.groww.in") or "https://api.groww.in").strip()


    # LLM Providers (Paid & Free Tiers + Local Ollama)
    TOKENROUTER_API_KEY = os.getenv("TOKENROUTER_API_KEY", "")
    TOKENROUTER_API_KEY_2 = os.getenv("TOKENROUTER_API_KEY_2", "")
    TOKENROUTER_API_KEYS = os.getenv("TOKENROUTER_API_KEYS", "")
    TOKENROUTER_BASE_URL = os.getenv("TOKENROUTER_BASE_URL", "https://api.tokenrouter.com/v1")
    TOKENROUTER_MODEL = (
        os.getenv("TOKENROUTER_MODEL", "deepseek/deepseek-v4.1-flash-1017-free")
        or "deepseek/deepseek-v4.1-flash-1017-free"
    ).strip()
    _raw_tr_fb = os.getenv("TOKENROUTER_FALLBACK_MODEL")
    if _raw_tr_fb is None:
        TOKENROUTER_FALLBACK_MODEL = (
            "deepseek/deepseek-v4.1-flash-1214-free"
            if TOKENROUTER_MODEL == "deepseek/deepseek-v4.1-flash-1017-free"
            else ""
        )
    elif _raw_tr_fb.strip().lower() in ("", "none", "off", "disabled"):
        TOKENROUTER_FALLBACK_MODEL = ""
    else:
        TOKENROUTER_FALLBACK_MODEL = _raw_tr_fb.strip()
    FREEMODEL_API_KEY = os.getenv("FREEMODEL_API_KEY", "")
    FREEMODEL_BASE_URL = os.getenv("FREEMODEL_BASE_URL", "https://freemodel.in/v1")
    FREEMODEL_MODEL = os.getenv("FREEMODEL_MODEL", "deepseek-v4.1-flash-1017")
    FREEMODEL_FALLBACK_MODELS = os.getenv(
        "FREEMODEL_FALLBACK_MODELS",
        "grok-4.7,grok-4.5,deepseek-v4-pro,kimi-k3,glm-5.3-flash",
    )
    XKIRO_API_KEY = os.getenv("XKIRO_API_KEY", "")
    XKIRO_BASE_URL = os.getenv("XKIRO_BASE_URL", "https://api.xkiro.com/v1")
    XKIRO_MODEL = (
        os.getenv("XKIRO_MODEL", "qwen/qwen3.8-max:free") or "qwen/qwen3.8-max:free"
    ).strip()
    XKIRO_FALLBACK_MODELS = os.getenv(
        "XKIRO_FALLBACK_MODELS",
        "qwen/qwen3.7-plus:free,qwen/qwen3.8-omni-flash:free,qwen/qwen3.7-max:free,qwen/qwen3.6-max-preview:free,qwen/qwen3.5-397b-a17b:free,qwen/qwen3.5-plus:free",
    )
    OPENCODE_API_KEY = os.getenv("OPENCODE_API_KEY", "")
    OPENCODE_BASE_URL = os.getenv("OPENCODE_BASE_URL", "https://opencode.ai/inference/openai/v1")
    OPENCODE_MODEL = (
        os.getenv("OPENCODE_MODEL", "deepseek-v4.1-flash-free") or "deepseek-v4.1-flash-free"
    ).strip()
    OPENCODE_FALLBACK_MODELS = os.getenv(
        "OPENCODE_FALLBACK_MODELS",
        "jev-1.13-free,mimo-v2.6-flash-free,big-pickle,crux-alpha-free",
    )
    OPENCODE_SESSION_ID = os.getenv("OPENCODE_SESSION_ID", "ses_jini_quant")
    ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
    GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
    GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
    OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
    CEREBRAS_API_KEY = os.getenv("CEREBRAS_API_KEY", "")
    OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
    OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.1:8b")
    OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "meta-llama/llama-3.3-70b-instruct:free")
    GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
    CEREBRAS_MODEL = os.getenv("CEREBRAS_MODEL", "llama-3.3-70b")
    # Unified Institutional Sniper conviction floor across BOTH PAPER and LIVE
    LLM_MIN_CONFIDENCE = max(90, int(os.getenv("LLM_MIN_CONFIDENCE", "90") or 90))
    # QuantAlpha fast-track detects high-conviction setups deterministically every second;
    # QUANT_FASTTRACK_REQUIRE_LLM=true (recommended) requires live LLM confirmation before entry so S/R/wall vetoes are respected.
    QUANT_FASTTRACK_ENABLED = (os.getenv("QUANT_FASTTRACK_ENABLED", "true") or "").strip().lower() in ("1", "true", "yes", "on")
    QUANT_FASTTRACK_REQUIRE_LLM = (os.getenv("QUANT_FASTTRACK_REQUIRE_LLM", "true") or "").strip().lower() in ("1", "true", "yes", "on")
    # true: the validated NARROW_ORB_TREND_DAY playbook trades by itself with its fixed exit plan;
    # false: it is only a signal and the LLM must confirm every entry
    ORB_AUTO_EXECUTE = (os.getenv("ORB_AUTO_EXECUTE", "false") or "").strip().lower() in ("1", "true", "yes", "on")
    # AI (LLM) and other unvalidated entries execute in the active TRADING_MODE only at >= LLM_MIN_CONFIDENCE entry confidence
    # and must still pass every risk gate; false keeps them advisory
    AI_TRADING_ENABLED = (os.getenv("AI_TRADING_ENABLED", "true") or "").strip().lower() in ("1", "true", "yes", "on")
    # Lot cap for AI entries; sizing never goes above 2 lots
    AI_MAX_LOTS = max(1, min(2, int(os.getenv("AI_MAX_LOTS", "1") or 1)))
    # true: AI entries are also blocked unless the 32-factor scorecard agrees (>= 74% alignment, same direction);
    # false: the 32 factor votes are only inputs the AI reads
    AI_FACTOR_VETO = (os.getenv("AI_FACTOR_VETO", "false") or "").strip().lower() in ("1", "true", "yes", "on")
    # An open trade closes when the AI's HOLD confidence in it falls below this (0 disables); gated by MIN_HOLD_SECONDS
    AI_HOLD_MIN_CONFIDENCE = max(0, min(100, int(os.getenv("AI_HOLD_MIN_CONFIDENCE", "55") or 55)))
    # false (recommended): deterministic 1s RiskManager engine (Hard SL, +1.1R BE, Dynamic TSL, Chandelier, Theta, EOD) manages all exits;
    # ignores noisy LLM panic EXITs. true: allows discretionary LLM EXITs (still gated by MIN_HOLD_SECONDS & Chandelier Guard).
    AI_EXIT_ENABLED = (os.getenv("AI_EXIT_ENABLED", "false") or "").strip().lower() in ("1", "true", "yes", "on")
    # Institutional risk discipline: minimum hold window before noisy confidence exits, +1.1R BE gate, per-trade cap & chop cooldown
    MIN_HOLD_SECONDS = max(0, int(os.getenv("MIN_HOLD_SECONDS", "180") or 180))
    BREAKEVEN_LOCK_R = max(0.5, float(os.getenv("BREAKEVEN_LOCK_R", "1.1") or 1.1))
    MAX_TRADE_RISK_PCT = max(0.005, min(0.10, float(os.getenv("MAX_TRADE_RISK_PCT", "0.025") or 0.025)))
    MIN_PRETRADE_RR = max(1.0, min(3.0, float(os.getenv("MIN_PRETRADE_RR", "1.4") or 1.4)))
    CHOP_COOLDOWN_SECONDS = max(60, int(os.getenv("CHOP_COOLDOWN_SECONDS", "1800") or 1800))

    # Empirical NSE PF/Drawdown boosters (732-session OOS calibrated: VIX 13.0-18.5 sweet spot, 0-DTE filter, +2.8 ATR BE rail)
    LONG_VIX_MIN = max(0.0, float(os.getenv("LONG_VIX_MIN", "13.0") or 13.0))
    LONG_VIX_MAX = max(LONG_VIX_MIN, float(os.getenv("LONG_VIX_MAX", "18.5") or 18.5))
    AVOID_0DTE_LONG_ENTRIES = (os.getenv("AVOID_0DTE_LONG_ENTRIES", "true") or "").strip().lower() in ("1", "true", "yes", "on")
    INDEX_BE_ATR_MULT = max(0.0, float(os.getenv("INDEX_BE_ATR_MULT", "2.8") or 2.8))

    # Hedge-First Option Selling Shield (strictly disabled by default; naked shorts are NEVER allowed)
    OPTION_SELLING_ENABLED = (os.getenv("OPTION_SELLING_ENABLED", "false") or "").strip().lower() in ("1", "true", "yes", "on")
    DEFINED_RISK_SPREADS_ONLY = (os.getenv("DEFINED_RISK_SPREADS_ONLY", "true") or "").strip().lower() in ("1", "true", "yes", "on")
    SPREAD_MIN_CAPITAL = max(50000.0, float(os.getenv("SPREAD_MIN_CAPITAL", "75000") or 75000))
    SPREAD_MAX_WING_WIDTH = max(50, int(os.getenv("SPREAD_MAX_WING_WIDTH", "200") or 200))
    SPREAD_MAX_LOSS_INR = max(500.0, float(os.getenv("SPREAD_MAX_LOSS_INR", "1800") or 1800))

    # Macro & News APIs
    NEWS_API_KEY = os.getenv("NEWS_API_KEY", "")
    ALPHA_VANTAGE_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY", "")

    # Redis Config
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
    REDIS_DB = int(os.getenv("REDIS_DB", 0))

    # Risk Limits & Capital
    MAX_CAPITAL = float(os.getenv("MAX_CAPITAL", "50000.0"))
    MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", "5000.0"))
    MAX_CONSECUTIVE_LOSSES = int(os.getenv("MAX_CONSECUTIVE_LOSSES", "3"))

    # Execution Mode (PAPER or LIVE)
    TRADING_MODE = os.getenv("TRADING_MODE", "PAPER")

    # Cloud Deployment Security & Networking (AWS Lightsail + Netlify)
    CORS_ALLOW_ORIGINS = os.getenv("CORS_ALLOW_ORIGINS", "*")
    PUBLIC_APP_URL = (os.getenv("PUBLIC_APP_URL", "") or "").strip()
    API_AUTH_TOKEN = (os.getenv("API_AUTH_TOKEN", "") or "").strip()
    API_PORT = int(os.getenv("PORT", os.getenv("API_PORT", "8000")) or 8000)

settings = Config()
