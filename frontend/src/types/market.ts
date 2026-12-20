export interface Position {
  entry_price?: number;
  avg_price?: number;
  qty?: number;
  net_qty?: number;
  realized_pnl?: number;
  unrealized_pnl?: number;
  symbol?: string;
  current_ltp?: number;
  stop_loss?: number;
  custom_stop_loss?: number | null;
  take_profit?: number | null;
  trailing_sl?: number;
  breakeven_locked?: boolean;
  broker_sl_trigger?: number | null;
  broker_sl_slices?: Array<{ order_id?: string; qty?: number; segment?: string }>;
  partial_tp_taken?: boolean;
  manual_override?: boolean;
  highest_price?: number;
  entry_time?: number;
  lots?: number;
  exit_profile?: string | null;
  setup?: string | null;
  index_key?: string | null;
  orb_side?: "CALL" | "PUT" | string | null;
  index_stop?: number | null;
  structural_index_stop?: number | null;
  initial_sl_dist?: number | null;
  entry_atr_5m?: number | null;
  entry_spot?: number | null;
  is_expiry_dte?: boolean;
  is_scalp?: boolean;
  spread_role?: string;
  paired_symbol?: string;
  spread_max_loss_inr?: number;
  time_exit?: string | null;
}

export type OrbTrendDayStatus =
  | "WAITING_OPENING_RANGE"
  | "OPENING_RANGE_UNAVAILABLE"
  | "INSUFFICIENT_HISTORY"
  | "RANGE_TOO_WIDE"
  | "ARMED"
  | "NO_BREAKOUT"
  | "TRIGGERED"
  | "TRIGGERED_EARLIER";

export interface OrbTrendDayState {
  playbook?: string;
  index_key?: string;
  session_date?: string;
  status?: OrbTrendDayStatus | string;
  entry_signal?: boolean;
  side?: "CALL" | "PUT" | null;
  time_exit?: string;
  or_high?: number;
  or_low?: number;
  or_width?: number;
  width_threshold?: number | null;
  history_sessions?: number;
  narrow?: boolean;
  breakout_time?: string;
  breakout_close?: number;
  index_stop?: number;
  signal_age_sec?: number;
}

export interface LLMProviderStatus {
  configured: boolean;
  free_tier: boolean;
  model: string;
  status: string;
  last_error?: string | null;
  latency_ms?: number | null;
}

export interface LLMStatusSummary {
  healthy: boolean;
  configured_cloud_count: number;
  active_providers: string[];
  action_required?: string | null;
  transient_warning?: string | null;
  providers?: Record<string, LLMProviderStatus>;
  updated_at?: number;
}

export interface FactorAuditItem {
  id?: number;
  factor_id?: number;
  name: string;
  category?: string;
  value: string | number | null;
  status: "AVAILABLE" | "SUPPORTING" | "CONFLICTING" | "NEUTRAL" | "WARNING" | "UNAVAILABLE";
  evidence?: "BULLISH" | "BEARISH" | "NEUTRAL" | "MISSING";
  critical?: boolean;
  weight?: "CRITICAL" | "HIGH" | "MEDIUM" | "LOW";
  analysis?: string;
  decision_impact?: "SUPPORTS" | "CONFLICTS" | "NEUTRAL" | "RISK" | "UNKNOWN";
}

export interface FactorAuditSummary {
  total_factors_required?: number;
  total_factors_evaluated?: number;
  available_count?: number;
  supporting_count?: number;
  bullish_count?: number;
  bearish_count?: number;
  conflicting_count?: number;
  warning_count?: number;
  neutral_count?: number;
  unavailable_count?: number;
  critical_failures?: string[] | number;
  net_alignment_pct?: number;
  dominant_bias?: string;
  session_status?: string;
  win_probability?: number | null;
}

export interface LLMDecisionContract {
  decision_id?: string;
  timestamp?: string;
  trade_date?: string;
  day_of_week?: string;
  market_session?: string;
  instrument?: string;
  timeframe?: string;
  action?: string;
  blocked_action?: string;
  direction?: string;
  setup?: string;
  symbol?: string | null;
  lots?: number;
  confidence?: number;
  direction_confidence?: number;
  setup_confidence?: number;
  entry_confidence?: number;
  stop_loss?: number | null;
  take_profit?: number | null;
  provider?: string;
  factor_audit?: {
    summary_metrics?: FactorAuditSummary;
    factors?: FactorAuditItem[];
  };
  reason?: string;
  risk_controls?: {
    data_quality_passed?: boolean;
    critical_checks_passed?: boolean;
    daily_loss_limit_passed?: boolean;
    position_size_validated?: boolean;
    broker_state_reconciled?: boolean;
    execution_authorized?: boolean;
    validated_playbook?: boolean;
    max_lots_permitted?: number;
    min_confidence_required?: number;
    block_reasons?: string[];
    market_session?: string;
    new_entries_allowed?: boolean;
  };
}

export interface OptionContractData {
  ltp: number;
  volume: number;
  delta_volume?: number;
  oi: number;
  delta_oi?: number;
  iv?: number;
  delta?: number;
  gamma?: number;
  theta?: number;
  vega?: number;
  rho?: number;
  bid?: number;
  ask?: number;
  tbq?: number;
  tsq?: number;
  bid_ask_spread?: number;
}

export interface HeavyweightData {
  ltp: number;
  close?: number;
  day_change?: number;
  day_change_pct?: number;
  weight?: number;
  volume: number;
  delta_volume?: number;
  imbalance: number;
  delta_ltp_1m?: number;
  source?: string;
}

export interface ShortTermTechnicalsData {
  momentum_5m_pts?: number;
  momentum_15m_pts?: number;
  ema9_5m?: number | null;
  ema21_5m?: number | null;
  ema9_slope_pts?: number;
  ema9_dist_pts?: number | null;
  ema_cross_5m?: string;
  adx14_5m?: number | null;
  rsi14_5m?: number | null;
  atr_5m_pts?: number | null;
  rsi_divergence?: string;
  orb_state?: string;
  or_width_pts?: number;
  gap_type?: string;
  market_structure?: string;
  vwap_zscore?: number;
  pullback_curl_signal?: string;
  candle_pattern?: string;
  candle_bias?: string;
  momentum_deceleration?: string;
  exhaustion_ratio?: number;
  neutral_box_active?: boolean;
  neutral_box_breakout?: string;
  consolidation_breakout?: string;
  swing_30m_high?: number;
  swing_30m_low?: number;
  bounce_from_30m_low_pts?: number;
  drop_from_30m_high_pts?: number;
  day_high?: number;
  day_low?: number;
  drop_from_day_high_pts?: number;
  bounce_from_day_low_pts?: number;
  runway_to_vwap_pts?: number;
  late_put_chase?: boolean;
  late_call_chase?: boolean;
  short_term_regime?: string;
  bars_5m_count?: number;
}

export interface QuantIntelData {
  gamma_regime?: string;
  max_pain_dist_pts?: number;
  pin_risk?: string;
  atm_straddle_px?: number;
  implied_move_pts?: number;
  ce_iv_atm?: number;
  pe_iv_atm?: number;
  atm_iv_pct?: number;
  rv_15m_pct?: number | null;
  rv_60m_pct?: number | null;
  iv_to_rv_ratio?: number | null;
  vol_regime?: string;
  iv_skew_pct?: number;
  expected_upper?: number;
  expected_lower?: number;
  session_upper?: number;
  session_lower?: number;
  envelope_position?: string;
  call_gamma_wall?: number;
  put_gamma_wall?: number;
  zero_gamma_side?: string;
  delta_ce_iv_5m?: number | null;
  delta_pe_iv_5m?: number | null;
  delta_iv_skew_5m?: number | null;
  synthetic_basis_pts?: number | null;
  synthetic_basis_5m?: number | null;
  ce_oi_delta_core?: number;
  pe_oi_delta_core?: number;
  ce_oi_shift_5m?: number;
  pe_oi_shift_5m?: number;
  ce_oi_shift_15m?: number;
  pe_oi_shift_15m?: number;
  oi_unwind_signal?: string;
  oi_flow_bias?: string;
  call_wall_strike?: number;
  put_wall_strike?: number;
  atm_ce_trend?: string;
  atm_pe_trend?: string;
  strike_vol_surge_ratio?: number;
  premium_exhaustion_signal?: string;
  seller_trap_risk?: string;
  zero_gamma_strike?: number;
  smt_divergence?: string;
  l2_absorption?: string;
  l2_absorption_strength?: number;
  delta_iv_5m?: number | null;
  va_state?: string;
  breakout_momentum_override?: string;
  hw_weighted_chg_pct?: number;
  banknifty_rel_strength_pct?: number;
  quant_playbook?: string;
}

export interface QuantAlphaSignal {
  market_phase?: string;
  intraday_regime?: string;
  recommended_action?: string;
  signal_confidence?: number;
  micro_score?: number;
  micro_bias?: string;
  micro_alignment_pct?: number;
  playbook?: string;
  validated_playbook?: boolean;
  iv_to_rv_ratio?: number | null;
  vol_regime?: string;
  is_reversal_play?: boolean;
  reversal_detected?: string | null;
  reversal_score?: number;
  suggested_index_stop?: number | null;
  candle_pattern?: string;
  momentum_deceleration?: string;
  exhaustion_ratio?: number;
  neutral_box_breakout?: string;
  evidence?: string[];
  exit_plan?: {
    profile?: string;
    index_key?: string;
    side?: string;
    index_stop?: number;
    time_exit?: string;
  };
}

export interface NewsItemData {
  title?: string;
  headline?: string;
  summary?: string;
  link?: string;
  date?: string;
  source?: string;
  sentiment?: "BULLISH" | "BEARISH" | "NEUTRAL" | "POSITIVE" | "NEGATIVE";
}

export interface MultiDaySessionData {
  date: string;
  regime: string;
  nifty_open?: number;
  nifty_high?: number;
  nifty_low?: number;
  nifty_close?: number;
  banknifty_high?: number;
  banknifty_low?: number;
  banknifty_close?: number;
  fii_net_crores?: number | null;
  dii_net_crores?: number | null;
  oi_insight?: string;
  session_lesson?: string;
}

export interface MultiDayMemoryData {
  rolling_window?: string;
  structural_bias?: string;
  anchors?: {
    nifty_3d_high?: number | null;
    nifty_3d_low?: number | null;
    nifty_weekly_vwap?: number | null;
    banknifty_3d_high?: number | null;
    banknifty_3d_low?: number | null;
    banknifty_weekly_vwap?: number | null;
    fii_3d_net_crores?: number | null;
    fii_index_futures_long_pct?: number | null;
    weekly_expiry_oi_walls?: {
      NIFTY_CALL_WALL?: number;
      NIFTY_PUT_WALL?: number;
      BANKNIFTY_CALL_WALL?: number;
      BANKNIFTY_PUT_WALL?: number;
    };
  };
  prior_sessions?: MultiDaySessionData[];
  engine_experience?: {
    recent_trades_count?: number;
    wins?: number;
    losses?: number;
    win_rate?: string;
    realized_pnl_inr?: number;
    realized_pnl?: number;
    key_lesson?: string;
  };
}

export interface QuantRAGPrecedent {
  regime_id: string;
  name: string;
  similarity_pct: number;
  raw_cosine_sim?: number;
  relevance_tier?: "HIGH" | "MODERATE" | "WEAK_ADVISORY" | string;
  advisory_only?: boolean;
  sample_count?: number;
  trade_dir?: string;
  market_phase: string;
  empirical_win_rate: string;
  historical_outcome: string;
  lesson_learned: string;
  quant_directive: string;
}

export interface QuantRAGContext {
  matched_archetype: string;
  similarity_score: number;
  relevance_tier?: "HIGH" | "MODERATE" | "WEAK_ADVISORY" | string;
  advisory_only?: boolean;
  sample_count?: number;
  direction_cluster_stats?: Record<string, { n: number; wins: number; bayesian_wr?: number; raw_wr?: number }>;
  regimes: QuantRAGPrecedent[];
  key_risk_warning: string;
  quant_directive: string;
}

export interface MarketSessionContext {
  ist_datetime?: string;
  trade_date?: string;
  day_of_week?: string;
  market_time?: string;
  is_weekend?: boolean;
  is_holiday?: boolean;
  holiday_name?: string | null;
  is_market_open?: boolean;
  market_session?: string;
  new_entries_allowed?: boolean;
  square_off_window?: boolean;
  minutes_since_open?: number | null;
  minutes_to_close?: number | null;
  last_trading_date?: string;
  next_market_open?: string;
  next_market_open_label?: string;
  session_note?: string;
}

export interface AiTradingPolicy {
  mode?: string;
  enabled?: boolean;
  ai_exit_enabled?: boolean;
  min_entry_confidence?: number;
  max_lots?: number;
  orb_auto_execute?: boolean;
  factor_veto?: boolean;
  hold_min_confidence?: number;
  quant_fasttrack_enabled?: boolean;
  min_pretrade_rr?: number;
  max_trade_risk_pct?: number;
  option_selling_enabled?: boolean;
}

export interface MarketStateData {
  market_time?: string;
  ist_datetime?: string;
  market_date?: string;
  day_of_week?: string;
  timestamp?: number;
  is_market_open?: boolean;
  market_session?: string;
  new_entries_allowed?: boolean;
  trading_mode?: string;
  ai_trading?: AiTradingPolicy;
  session_context?: MarketSessionContext;
  analysis_window?: string | null;
  data_sources?: {
    redis_connected?: boolean;
    upstox_ws?: { connected?: boolean; token_valid?: boolean; reason?: string; instruments?: number };
    live_poller?: string;
    last_poll_ts?: number;
    data_age_seconds?: number | null;
    nifty_source?: string;
    vix_source?: string;
    llm_status?: LLMStatusSummary;
  };
  multi_day_memory?: MultiDayMemoryData;
  heavyweights_meta?: {
    symbols?: string[];
    weights?: Record<string, number>;
    source?: string;
    count?: number;
  };
  expiry_context?: {
    dte_nifty?: number | null;
    dte_banknifty?: number | null;
    dte_nifty_fut?: number | null;
    is_nifty_expiry_day?: boolean;
    is_banknifty_expiry_day?: boolean;
  };
  quant_intel?: QuantIntelData;
  quant_signal?: QuantAlphaSignal;
  quant_signal_banknifty?: QuantAlphaSignal;
  macro_embargo?: { embargo_active?: boolean; reason?: string | null };
  quant_rag_context?: QuantRAGContext;
  indices?: {
    NIFTY50?: {
      ltp: number;
      open?: number;
      high?: number;
      low?: number;
      prev_close?: number;
      day_change?: number;
      day_change_pct?: number;
      volume: number;
      delta_volume?: number;
      vwap: number;
      spot_eq_vwap?: number;
      futures_ltp?: number;
      futures_premium?: number;
      delta_price_1m?: number;
      dist_to_vwap?: number;
      delta_dist_to_vwap?: number;
      short_term?: ShortTermTechnicalsData;
      orb_trend_day?: OrbTrendDayState;
      source?: string;
    };
    BANKNIFTY?: {
      ltp: number;
      open?: number;
      high?: number;
      low?: number;
      prev_close?: number;
      day_change?: number;
      day_change_pct?: number;
      volume: number;
      delta_volume?: number;
      vwap: number;
      spot_eq_vwap?: number;
      futures_ltp?: number;
      futures_premium?: number;
      delta_price_1m?: number;
      dist_to_vwap?: number;
      short_term?: ShortTermTechnicalsData;
      source?: string;
    };
    NIFTYIT?: {
      ltp: number;
      prev_close?: number;
      day_change?: number;
      day_change_pct?: number;
      volume?: number;
      delta_volume?: number;
      delta_price_1m?: number;
      source?: string;
    };
    INDIAVIX?: {
      ltp: number;
      prev_close?: number;
      delta_vix?: number;
      delta_vix_1m?: number;
      pct_change?: number;
      open?: number;
      high?: number;
      low?: number;
      source?: string;
    };
  };
  orderflow?: {
    NIFTY_PCR: number;
    BANKNIFTY_PCR: number;
    NIFTY_CVD: number;
    delta_nifty_cvd_1m?: number;
    BANKNIFTY_CVD: number;
    delta_banknifty_cvd_1m?: number;
    AD_RATIO: number;
    AD_ADVANCES?: number;
    AD_DECLINES?: number;
  };
  options_data?: {
    NIFTY_GEX: number;
    NIFTY_MAXPAIN: number;
    BANKNIFTY_GEX: number;
    BANKNIFTY_MAXPAIN: number;
    chain?: {
      NIFTY?: Record<string, OptionContractData>;
      BANKNIFTY?: Record<string, OptionContractData>;
    };
  };
  heavyweights?: Record<string, HeavyweightData>;
  macro?: Record<string, number | null>;
  institutional?: {
    fii_net_crores?: number | null;
    dii_net_crores?: number | null;
    fii_cash?: number | null;
    dii_cash?: number | null;
    fii_index_futures?: number | null;
    date?: string | null;
  };
  prev_ohlc?: Record<
    string,
    { open?: number; high?: number; low?: number; close?: number; pdh?: number; pdl?: number; pdc?: number; pivot?: number; r1?: number; s1?: number }
  >;
  breaking_news?: Array<NewsItemData | string>;
  indian_news?: Array<NewsItemData | string>;
  portfolio?: Record<string, Position>;
}

export interface ExecutionStateSummary {
  mode?: string;
  is_halted?: boolean;
  live_auth_ready?: boolean;
  realized_pnl_today?: number;
  unrealized_pnl?: number;
  capital_available?: number;
  max_daily_loss?: number;
  remaining_daily_loss_headroom?: number;
  min_pretrade_rr?: number;
  trades_executed_today?: number;
  max_daily_trades?: number;
  consecutive_losses?: number;
  max_consecutive_losses?: number;
  cooldown_remaining_seconds?: number;
  cooldown_target_seconds?: number;
  cooldown_source?: string;
  updated_at?: number;
}

export interface TradeLogRow {
  id?: number;
  timestamp: string;
  symbol: string;
  action: string;
  qty: number;
  price: number;
  confidence: number;
  pnl: number;
  fund_balance?: number;
  current_ltp?: number | null;
  quote_status?: "LIVE" | "PRIOR_SESSION" | "EXPIRED" | string | null;
  expiry_date?: string | null;
  mode: string;
  reason?: string;
}

export interface RoundTripTrade {
  id: string;
  status: "CLOSED" | "OPEN";
  side: string;
  mode: string;
  symbol: string;
  qty: number;
  entry_time?: string | null;
  entry_price?: number | null;
  exit_time?: string | null;
  exit_price?: number | null;
  hold_seconds?: number | null;
  current_ltp?: number | null;
  quote_status?: "LIVE" | "PRIOR_SESSION" | "EXPIRED" | string | null;
  expiry_date?: string | null;
  gross_pnl: number;
  brokerage: number;
  net_pnl: number;
  if_held_pnl?: number | null;
  fund_after?: number;
  confidence?: number;
  entry_reason?: string | null;
  exit_reason?: string | null;
}

export interface DashboardWebSocketPayload {
  status: string;
  market_state: MarketStateData;
  positions: Record<string, Position>;
  last_signal?: {
    action?: string;
    symbol?: string;
    confidence?: number;
    reason?: string;
    qty?: number;
    lots?: number;
  };
  last_decision?: LLMDecisionContract;
  trading_mode?: string;
  paper_funds?: number;
  execution_state?: ExecutionStateSummary;
}

export interface DimensionHealthItem {
  id: number;
  category: "A" | "B" | "C" | "D" | "E";
  categoryName: string;
  name: string;
  keyPath: string;
  status: "OK" | "WARNING" | "FAIL";
  valueFormatted: string;
  latencyMs: number;
  source: string;
  message: string;
}
