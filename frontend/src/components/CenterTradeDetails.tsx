"use client";

import React, { useState, useEffect } from "react";
import { Briefcase, Crosshair, Bot, ScrollText, XCircle, PauseCircle, ShieldCheck, AlertTriangle, Clock } from "lucide-react";
import { API_CONFIG } from "@/config/api";
import { resolveSpotEqVwap } from "@/utils/healthEvaluator";
import { Position, LLMDecisionContract, MarketStateData, ExecutionStateSummary, TradeLogRow, RoundTripTrade } from "@/types/market";
import { Badge, Card, EmptyState, ExpandableText, Meter, Segmented, Stat, StatusDot, TabButton, Tone, cx } from "@/components/ui/primitives";
import { fmt, fmtInr, fmtInrSigned, fmtPct, fmtSigned, humanize, isNum } from "@/utils/format";
import { PlaybookPanel } from "@/components/PlaybookPanel";
import { isValidatedPosition, marketPhaseTone } from "@/utils/playbook";

interface TargetUpdatePayload {
  symbol: string;
  stop_loss?: number | null;
  take_profit?: number | null;
  trailing_offset?: number | null;
  structural_index_stop?: number | null;
  reset_auto?: boolean;
}

interface CenterTradeDetailsProps {
  positions?: Record<string, Position> | null;
  lastDecision?: LLMDecisionContract | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string };
  marketState?: MarketStateData | null;
  executionState?: ExecutionStateSummary | null;
  tradingMode?: string;
  onSquareOffPosition?: (symbol: string) => Promise<void>;
  onUpdateTargets?: (payload: TargetUpdatePayload) => Promise<boolean>;
  onFocusChart?: (symbol: string) => void;
}

type BottomTab = "playbook" | "positions" | "plan" | "orders";

function formatTs(ts?: string | null): string {
  if (!ts) return "—";
  return ts.slice(0, 19).replace("T", " ");
}

function formatTimeOnly(ts?: string | null): string {
  if (!ts) return "—";
  return ts.slice(11, 19) || ts;
}

function formatDuration(secs?: number | null): string {
  if (typeof secs !== "number" || !Number.isFinite(secs)) return "—";
  const mins = Math.floor(secs / 60);
  const rem = secs % 60;
  if (mins >= 60) return `${Math.floor(mins / 60)}h ${String(mins % 60).padStart(2, "0")}m`;
  return mins > 0 ? `${mins}m ${String(rem).padStart(2, "0")}s` : `${rem}s`;
}

function prettySymbol(sym?: string | null): string {
  const s = String(sym || "");
  const m = s.match(/^OPT:([A-Z]+):(\d+)(CE|PE)$/i);
  return m ? `${m[1].toUpperCase()} ${m[2]} ${m[3].toUpperCase()}` : s;
}

function minutesUntil(hhmm: string, marketTime?: string): number | null {
  const [th, tm] = hhmm.split(":").map(Number);
  const [nh, nm] = String(marketTime || "").split(":").map(Number);
  if (![th, tm, nh, nm].every((n) => Number.isFinite(n))) return null;
  return th * 60 + tm - (nh * 60 + nm);
}

export function CenterTradeDetails({
  positions = {},
  lastDecision,
  lastSignal,
  marketState,
  executionState,
  tradingMode = "PAPER",
  onSquareOffPosition,
  onUpdateTargets,
  onFocusChart,
}: CenterTradeDetailsProps) {
  const [userTab, setUserTab] = useState<BottomTab | null>(null);
  const [historyView, setHistoryView] = useState<"journal" | "raw">("journal");
  const [tradeLogs, setTradeLogs] = useState<TradeLogRow[]>([]);
  const [roundTrips, setRoundTrips] = useState<RoundTripTrade[]>([]);

  const posCount = Object.values(positions || {}).filter((p) => Math.abs(p.net_qty ?? p.qty ?? 0) > 0).length;
  const activeTab: BottomTab = userTab ?? (posCount > 0 ? "positions" : "playbook");
  const decisionKey = lastDecision?.decision_id || "";

  const prevModeRef = React.useRef<string>(tradingMode);

  useEffect(() => {
    let cancelled = false;
    if (prevModeRef.current !== tradingMode) {
      prevModeRef.current = tradingMode;
      setTradeLogs([]);
      setRoundTrips([]);
    }
    const fetchTrades = async () => {
      try {
        const modeParam = encodeURIComponent(String(tradingMode || "PAPER").toUpperCase());
        const res = await fetch(`${API_CONFIG.BASE_URL}/api/trades?mode=${modeParam}`, {
          headers: { ...API_CONFIG.authHeaders() },
        });
        if (res.ok && !cancelled) {
          const d = await res.json();
          setTradeLogs(d.trades || []);
          setRoundTrips(d.round_trips || []);
        }
      } catch {
        // Ignore transient offline errors
      }
    };
    fetchTrades();
    const pollMs = activeTab === "orders" || posCount > 0 ? 10000 : 30000;
    const id = setInterval(fetchTrades, pollMs);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, [posCount, decisionKey, activeTab, tradingMode]);

  const action = lastDecision?.action || lastSignal?.action || "OBSERVE";
  const confidence = lastDecision?.confidence || lastSignal?.confidence || 0;
  const dirConfidence = lastDecision?.direction_confidence ?? confidence;
  const setupConfidence = lastDecision?.setup_confidence ?? confidence;
  const entryConfidence =
    lastDecision?.entry_confidence ?? (action === "MARKET_CLOSED" || action === "OBSERVE" ? 0 : confidence);
  const execAuthorized = Boolean(lastDecision?.risk_controls?.execution_authorized);
  const validatedPlaybook = Boolean(lastDecision?.risk_controls?.validated_playbook);
  const blockReasons = lastDecision?.risk_controls?.block_reasons || [];
  const sessionCtx = marketState?.session_context;
  const aiPolicy = marketState?.ai_trading;
  const aiTrades = Boolean(aiPolicy?.enabled);
  const orbAuto = Boolean(aiPolicy?.orb_auto_execute);
  const aiMinConf = aiPolicy?.min_entry_confidence ?? 90;
  const aiOffNote = orbAuto
    ? "Advisory only: the AI view never places orders. Only the validated playbook auto-executes."
    : "AI trading is off, so no trades are placed.";
  const holdFloor = aiPolicy?.hold_min_confidence ?? 0;
  const aiExitEnabled = Boolean(aiPolicy?.ai_exit_enabled);
  const aiExitNote = !aiExitEnabled
    ? " Deterministic 1s server SL / +1.1R breakeven / dynamic TP & TSL manages exits (AI panic exits disabled)."
    : [
        orbAuto ? "" : " It can close any trade at once.",
        holdFloor > 0 ? ` A trade closes when the AI's confidence in it falls below ${holdFloor}%.` : "",
      ].join("");
  const aiPolicyNote = aiTrades
    ? `The AI places trades only at ${aiMinConf}%+ entry confidence: ${aiPolicy?.max_lots ?? 1} lot, stop-loss, breakeven lock and trailing stop.${aiExitNote}`
    : aiOffNote;
  const reason =
    lastDecision?.reason ||
    lastSignal?.reason ||
    `Evaluating live market dimensions. ${aiTrades ? `The AI trades only at ${aiMinConf}%+ entry confidence.` : aiOffNote}`;
  const setup = lastDecision?.setup || "PATIENCE_PROTOCOL";
  const direction = lastDecision?.direction || "NEUTRAL";

  const posEntries = Object.entries(positions || {}).filter(([, p]) => Math.abs(p.net_qty ?? p.qty ?? 0) > 0);
  const hasPositions = posEntries.length > 0;

  const ind = marketState?.indices;
  const nifty = ind?.NIFTY50;
  const bank = ind?.BANKNIFTY;
  const vix = ind?.INDIAVIX;
  const fl = marketState?.orderflow;
  const qi = marketState?.quant_intel;
  const qNifty = marketState?.quant_signal;
  const qBank = marketState?.quant_signal_banknifty;
  const macroEmbargo = marketState?.macro_embargo;
  const llmStatus = marketState?.data_sources?.llm_status;
  const minRR = executionState?.min_pretrade_rr ?? aiPolicy?.min_pretrade_rr ?? 1.4;
  const remHeadroom = executionState?.remaining_daily_loss_headroom;
  const maxDailyLoss = executionState?.max_daily_loss;

  const aiTone: Tone =
    action.includes("CALL") || action.includes("BUY")
      ? "up"
      : action.includes("PUT") || action.includes("SELL")
        ? "down"
        : action === "HOLD"
          ? "warn"
          : "neutral";

  const closedTrips = roundTrips.filter((r) => r.status === "CLOSED");
  const netTotal = closedTrips.reduce((s, r) => s + (r.net_pnl || 0), 0);
  const wins = closedTrips.filter((r) => (r.net_pnl || 0) > 0);
  const grossWin = wins.reduce((s, r) => s + r.net_pnl, 0);
  const grossLoss = closedTrips.filter((r) => (r.net_pnl || 0) < 0).reduce((s, r) => s - r.net_pnl, 0);
  const winRate = closedTrips.length > 0 ? (wins.length / closedTrips.length) * 100 : null;
  const profitFactor = grossLoss > 0 ? grossWin / grossLoss : null;

  return (
    <div className="flex flex-1 select-none flex-col overflow-hidden">
      <div className="flex h-10 shrink-0 items-center justify-between gap-2 border-b border-line pl-1 pr-3">
        <div className="flex min-w-0 items-center overflow-x-auto overflow-y-hidden">
          <TabButton active={activeTab === "playbook"} onClick={() => setUserTab("playbook")} icon={<Crosshair size={13} />}>
            Playbook
          </TabButton>
          <TabButton
            active={activeTab === "positions"}
            onClick={() => setUserTab("positions")}
            icon={<Briefcase size={13} />}
            count={posEntries.length}
            countTone={posEntries.length > 0 ? "up" : "neutral"}
          >
            Positions
          </TabButton>
          <TabButton active={activeTab === "plan"} onClick={() => setUserTab("plan")} icon={<Bot size={13} />}>
            AI analysis
          </TabButton>
          <TabButton active={activeTab === "orders"} onClick={() => setUserTab("orders")} icon={<ScrollText size={13} />} count={roundTrips.length}>
            Orders
          </TabButton>
        </div>

        <div className="flex shrink-0 items-center gap-2">
          <Badge tone={tradingMode === "LIVE" ? "down" : "accent"}>{tradingMode === "LIVE" ? "Live" : "Paper"}</Badge>
          <span className="hidden items-center gap-1.5 text-[11px] text-muted sm:flex">
            <StatusDot tone="up" pulse />
            Risk monitor active
          </span>
        </div>
      </div>

      <div className="@container flex-1 overflow-y-auto p-3">
        {activeTab === "playbook" && <PlaybookPanel marketState={marketState} positions={positions} />}

        {activeTab === "positions" && (
          <div className="space-y-3">
            {!hasPositions ? (
              <EmptyState icon={<PauseCircle size={17} />} title={`No open ${tradingMode === "LIVE" ? "live" : "paper"} positions`}>
                Capital at risk: ₹0. Positions appear here when a {tradingMode === "LIVE" ? "live Groww" : "paper"} order fills.
                AI view: <span className="font-medium text-fg-2">{humanize(action)}</span>.
              </EmptyState>
            ) : (
              posEntries.map(([symKey, pos]) => {
                const qty = pos.net_qty ?? pos.qty ?? 0;
                const entry = pos.avg_price ?? pos.entry_price ?? 0;
                const ltp = pos.current_ltp ?? entry;
                const pnlPoints = ltp - entry;
                const unrealizedPnL = pnlPoints * qty;
                const pnlPercent = entry > 0 ? ((qty >= 0 ? pnlPoints : -pnlPoints) / entry) * 100 : 0;
                const isProfit = unrealizedPnL >= 0;
                const symbol = pos.symbol || symKey;
                const validated = isValidatedPosition(pos);
                const isBankPos = symbol.toUpperCase().includes("BANK");
                const spot = (isBankPos ? bank?.ltp : nifty?.ltp) ?? 0;
                const activeIdxStop = validated ? pos.index_stop : pos.structural_index_stop;
                const isPutPos = symbol.toUpperCase().endsWith("PE") || pos.orb_side === "PUT";
                const cushion =
                  isNum(activeIdxStop) && activeIdxStop > 0 && spot > 0
                    ? isPutPos
                      ? activeIdxStop - spot
                      : spot - activeIdxStop
                    : null;
                const exitAt = pos.time_exit || "15:10";
                const minsLeft = validated ? minutesUntil(exitAt, marketState?.market_time) : null;
                const hasStructChandelier = !validated && isNum(pos.structural_index_stop) && pos.structural_index_stop > 0;

                return (
                  <Card key={symKey} className="p-4">
                    <div className="flex flex-wrap items-start justify-between gap-3">
                      <div className="flex flex-wrap items-center gap-2">
                        <Badge tone={qty >= 0 ? "up" : "down"}>{qty > 0 ? "Long" : "Short"}</Badge>
                        <span className="num text-[15px] font-semibold text-fg" title={symbol}>
                          {prettySymbol(symbol)}
                        </span>
                        <Badge>
                          {Math.abs(qty)} qty{pos.lots ? ` · ${pos.lots} lot` : ""}
                        </Badge>
                        {validated && <Badge tone="accent">Narrow ORB</Badge>}
                      </div>
                      <div className="text-right">
                        <div className="caps text-muted">Unrealized P&L</div>
                        <div className={cx("num mt-0.5 text-[20px] font-semibold leading-none", isProfit ? "text-up" : "text-down")}>
                          {fmtInrSigned(unrealizedPnL)}
                          <span className="ml-1.5 text-[12px] font-medium">{fmtPct(pnlPercent)}</span>
                        </div>
                      </div>
                    </div>

                    <div className="mt-4 grid grid-cols-2 gap-4 rounded-lg border border-line bg-surface-2 p-3 @lg:grid-cols-3 @3xl:grid-cols-5">
                      <Stat label="Avg entry" value={fmtInr(entry)} />
                      <Stat label="Last price" value={fmtInr(ltp)} tone={isProfit ? "up" : "down"} />
                      {validated ? (
                        <>
                          <Stat
                            label="Index stop"
                            value={fmt(pos.index_stop, 2)}
                            sub={isNum(cushion) ? `${fmt(cushion, 1)} pts cushion` : "NIFTY spot"}
                            tone={isNum(cushion) && cushion < 20 ? "down" : "neutral"}
                          />
                          <Stat
                            label="Time exit"
                            value={`${exitAt} IST`}
                            sub={isNum(minsLeft) && minsLeft > 0 ? `in ${Math.floor(minsLeft / 60)}h ${minsLeft % 60}m` : undefined}
                          />
                          <Stat label="Disaster stop" value={fmtInr(pos.stop_loss)} sub="−55% premium" />
                        </>
                      ) : (
                        <>
                          <Stat
                            label="Stop loss"
                            value={pos.stop_loss ? fmtInr(pos.stop_loss) : "ATR dynamic"}
                            sub={
                              hasStructChandelier
                                ? `Spot stop ${fmt(pos.structural_index_stop, 1)}${isNum(cushion) ? ` (${fmtSigned(cushion, 1)} pts)` : ""}`
                                : tradingMode === "LIVE" && pos.broker_sl_trigger
                                  ? `Groww SL ${fmtInr(pos.broker_sl_trigger)}`
                                  : undefined
                            }
                            tone="down"
                          />
                          <Stat label="Target" value={pos.take_profit ? fmtInr(pos.take_profit) : hasStructChandelier ? "Spot Chandelier" : "Dynamic"} />
                          <Stat
                            label="Trailing stop"
                            value={pos.trailing_sl ? fmtInr(pos.trailing_sl) : hasStructChandelier ? "+2.8 / +4.0 ATR" : "Auto armed"}
                            sub={
                              pos.breakeven_locked || (isNum(pos.trailing_sl) && entry > 0 && pos.trailing_sl >= entry)
                                ? pos.trailing_sl && pos.trailing_sl > entry + 1
                                  ? "Profit locked"
                                  : "Breakeven locked"
                                : undefined
                            }
                            tone={
                              pos.breakeven_locked || (isNum(pos.trailing_sl) && entry > 0 && pos.trailing_sl >= entry)
                                ? "up"
                                : "neutral"
                            }
                          />
                        </>
                      )}
                    </div>

                    <div className="mt-3 flex flex-wrap items-center justify-between gap-2">
                      <span className="flex items-center gap-1.5 text-[11.5px] text-muted">
                        <ShieldCheck size={13} className="text-up" />
                        {validated
                          ? "Exit plan: index stop, 15:10 time exit, broker disaster stop"
                          : hasStructChandelier
                            ? "Risk guard: Structural Spot Chandelier (+2.8 ATR BE / +4.0 ATR Trail) + disaster cap"
                            : "Risk guard: ATR stop, dynamic TSL & %-scaled Theta Protection"}
                      </span>
                      <div className="flex flex-wrap items-center gap-1.5">
                        {onFocusChart && (
                          <button
                            onClick={() => onFocusChart(symbol)}
                            className="inline-flex h-7 items-center gap-1 rounded-md border border-accent/30 bg-accent/10 px-2.5 text-[11.5px] font-medium text-accent transition-colors hover:bg-accent/20"
                            title="Open option chart & drag SL / TP lines directly"
                          >
                            Chart SL/TP
                          </button>
                        )}
                        {onUpdateTargets && !validated && ltp > entry + (isBankPos ? 6.5 : 6.0) && !pos.breakeven_locked && (
                          <button
                            onClick={() => void onUpdateTargets({ symbol, stop_loss: Number((entry + (isBankPos ? 6.5 : 6.0)).toFixed(2)) })}
                            className="inline-flex h-7 items-center gap-1 rounded-md border border-up/30 bg-up/10 px-2.5 text-[11.5px] font-medium text-up transition-colors hover:bg-up/20"
                            title="Move Stop Loss to Breakeven + brokerage cushion"
                          >
                            Move SL → BE
                          </button>
                        )}
                        {onUpdateTargets && pos.manual_override && (
                          <button
                            onClick={() => void onUpdateTargets({ symbol, reset_auto: true })}
                            className="inline-flex h-7 items-center gap-1 rounded-md border border-line bg-surface-2 px-2.5 text-[11.5px] font-medium text-fg-2 transition-colors hover:bg-surface-3"
                            title="Restore automated dynamic SL/BE/TP/TSL rules"
                          >
                            Auto SL/TP
                          </button>
                        )}
                        <button
                          onClick={() => onSquareOffPosition && onSquareOffPosition(symbol)}
                          className="inline-flex h-7 items-center gap-1.5 rounded-md border border-down/30 bg-down/10 px-3 text-[12px] font-medium text-down transition-colors hover:bg-down/20"
                        >
                          <XCircle size={13} />
                          Square off
                        </button>
                      </div>
                    </div>
                  </Card>
                );
              })
            )}
          </div>
        )}

        {activeTab === "plan" && (
          <div className="space-y-3">
            {sessionCtx?.session_note && (!sessionCtx.is_market_open || !sessionCtx.new_entries_allowed) && (
              <div className="flex items-start gap-2 rounded-lg border border-warn/25 bg-warn/10 px-3 py-2 text-[12px] text-fg-2">
                <Clock size={14} className="mt-0.5 shrink-0 text-warn" />
                <span>
                  <span className="font-semibold text-fg">{humanize(sessionCtx.market_session || "CLOSED")}:</span> {sessionCtx.session_note}
                </span>
              </div>
            )}
            {macroEmbargo?.embargo_active && (
              <div className="flex items-start gap-2 rounded-lg border border-down/30 bg-down/10 px-3 py-2 text-[12px] text-fg-2">
                <AlertTriangle size={14} className="mt-0.5 shrink-0 text-down" />
                <span>
                  <span className="font-semibold text-down">Macro embargo active:</span>{" "}
                  {macroEmbargo.reason || "New entries paused during high-impact volatility event."}
                </span>
              </div>
            )}

            <Card className="p-4">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="flex flex-wrap items-center gap-2">
                  <Badge tone={aiTone} dot>
                    {humanize(action)}
                  </Badge>
                  <span className="text-[12px] text-muted">
                    Direction <span className="font-medium text-fg">{humanize(direction)}</span>
                  </span>
                  <span className="text-[12px] text-muted">
                    Setup <span className="num font-medium text-fg">{setup}</span>
                  </span>
                  <Badge tone={execAuthorized ? "up" : blockReasons.length > 0 ? "warn" : "neutral"}>
                    {execAuthorized ? "Authorized" : blockReasons.length > 0 ? `Blocked · ${humanize(blockReasons[0])}` : "Standby"}
                  </Badge>
                  {validatedPlaybook && <Badge tone="accent">Validated playbook</Badge>}
                </div>
                {lastDecision?.provider && <Badge tone="violet">{lastDecision.provider}</Badge>}
              </div>

              <div className="mt-4 grid grid-cols-1 gap-4 @xl:grid-cols-3">
                {(
                  [
                    ["Direction", dirConfidence],
                    ["Setup", setupConfidence],
                    ["Entry", entryConfidence],
                  ] as const
                ).map(([label, value]) => (
                  <div key={label}>
                    <div className="flex items-baseline justify-between text-[11.5px]">
                      <span className="text-muted">{label} confidence</span>
                      <span className="num font-medium text-fg">{value}%</span>
                    </div>
                    <Meter value={value} tone={value >= 70 ? "up" : value >= 50 ? "accent" : "neutral"} className="mt-1.5" />
                  </div>
                ))}
              </div>
            </Card>

            {llmStatus?.action_required && (
              <div className="flex items-start gap-2 rounded-lg border border-warn/25 bg-warn/10 px-3 py-2.5 text-[12px] text-fg-2">
                <AlertTriangle size={14} className="mt-0.5 shrink-0 text-warn" />
                <span>
                  <span className="font-semibold text-fg">LLM provider needs configuration.</span> {llmStatus.action_required}
                </span>
              </div>
            )}
            {!llmStatus?.action_required && llmStatus?.transient_warning && (
              <div className="flex items-start gap-2 rounded-lg border border-line bg-surface-2 px-3 py-2 text-[12px] text-fg-2">
                <AlertTriangle size={13} className="mt-0.5 shrink-0 text-warn" />
                <ExpandableText text={llmStatus.transient_warning} lines={1} minChars={75} className="flex-1" />
              </div>
            )}

            {(qNifty || qBank) && (
              <Card className="p-3.5">
                <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                  <span className="text-[12px] font-semibold text-fg">4-State Quant Brain &amp; Microstructure</span>
                  <div className="flex flex-wrap items-center gap-1.5">
                    {isNum(remHeadroom) && isNum(maxDailyLoss) && (
                      <Badge tone={remHeadroom <= maxDailyLoss * 0.35 ? "down" : "neutral"} title="Remaining daily loss budget before RiskManager halt">
                        Daily headroom {fmtInr(remHeadroom, 0)} / {fmtInr(maxDailyLoss, 0)}
                      </Badge>
                    )}
                    {isNum(executionState?.consecutive_losses) && isNum(executionState?.max_consecutive_losses) && (
                      <Badge tone={(executionState?.consecutive_losses || 0) >= 2 ? "warn" : "neutral"}>
                        Losses {executionState?.consecutive_losses}/{executionState?.max_consecutive_losses}
                      </Badge>
                    )}
                    <Badge tone="accent">Min R:R {minRR.toFixed(1)}:1</Badge>
                  </div>
                </div>
                <div className="grid grid-cols-1 gap-2 @xl:grid-cols-2">
                  {[
                    { label: "NIFTY 50", sig: qNifty, st: nifty?.short_term },
                    { label: "BANK NIFTY", sig: qBank, st: bank?.short_term },
                  ].map(({ label, sig, st }) =>
                    sig ? (
                      <div key={label} className="rounded-md border border-line bg-surface-2 px-3 py-2">
                        <div className="flex flex-wrap items-center justify-between gap-1.5">
                          <span className="text-[11px] font-semibold text-fg">{label}</span>
                          <div className="flex flex-wrap items-center gap-1">
                            {sig.market_phase && <Badge tone={marketPhaseTone(sig.market_phase)}>{humanize(sig.market_phase)}</Badge>}
                            {isNum(sig.micro_score) && (
                              <Badge tone={sig.micro_score >= 22 ? "up" : sig.micro_score <= -22 ? "down" : "neutral"}>
                                score {fmtSigned(sig.micro_score, 0)}
                              </Badge>
                            )}
                          </div>
                        </div>
                        <div className="mt-1.5 flex flex-wrap items-center gap-1.5 text-[11px] text-fg-2">
                          <span className="font-medium text-fg">{humanize(sig.playbook || "NO_EDGE_WAIT")}</span>
                          {sig.reversal_detected && sig.reversal_detected !== "NONE" && (
                            <Badge tone={sig.reversal_detected.includes("BULL") ? "up" : "down"}>
                              {humanize(sig.reversal_detected)} ({sig.reversal_score ?? 0}%)
                            </Badge>
                          )}
                          {st?.candle_pattern && st.candle_pattern !== "NONE" && (
                            <Badge tone={st.candle_bias === "BULLISH" ? "up" : st.candle_bias === "BEARISH" ? "down" : "warn"}>
                              {humanize(st.candle_pattern)}
                            </Badge>
                          )}
                          {st?.momentum_deceleration && st.momentum_deceleration !== "NONE" && (
                            <Badge tone="warn">
                              {humanize(st.momentum_deceleration)}
                              {isNum(st.exhaustion_ratio) ? ` · ${st.exhaustion_ratio.toFixed(2)}` : ""}
                            </Badge>
                          )}
                          {(st?.neutral_box_breakout || st?.neutral_box_active) && (
                            <Badge tone={st.neutral_box_breakout ? "accent" : "info"}>
                              {st.neutral_box_breakout ? humanize(st.neutral_box_breakout) : "Neutral box"}
                            </Badge>
                          )}
                        </div>
                      </div>
                    ) : null,
                  )}
                </div>
              </Card>
            )}

            <Card className="p-4">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="text-[12.5px] font-semibold text-fg">Reasoning</span>
                <span className="num text-[11px] text-muted">
                  Plan {lastDecision?.timestamp ? formatTs(lastDecision.timestamp) : "—"} · clock {marketState?.market_time || "--:--:--"} IST
                </span>
              </div>
              <ExpandableText text={reason} lines={4} minChars={220} className="mt-2 text-[12.5px] leading-relaxed text-fg-2" />

              {blockReasons.length > 0 && (
                <div className="mt-2.5 flex flex-wrap items-center gap-1.5 rounded-md border border-warn/25 bg-warn/10 px-2.5 py-1.5 text-[11px] text-fg-2">
                  <span className="font-semibold text-warn">Risk blocks:</span>
                  {blockReasons.map((br) => (
                    <Badge key={br} tone="warn">
                      {br}
                    </Badge>
                  ))}
                </div>
              )}

              <div className="mt-3 flex flex-wrap gap-1.5">
                {isNum(lastDecision?.stop_loss) && lastDecision.stop_loss > 0 && (
                  <Badge tone="down">AI SL {fmtInr(lastDecision.stop_loss)}</Badge>
                )}
                {isNum(lastDecision?.take_profit) && lastDecision.take_profit > 0 && (
                  <Badge tone="up">AI Target {fmtInr(lastDecision.take_profit)}</Badge>
                )}
                {nifty &&
                  nifty.ltp > 0 &&
                  resolveSpotEqVwap(nifty) > 0 &&
                  (() => {
                    const refVwap = resolveSpotEqVwap(nifty);
                    const diff = typeof nifty.dist_to_vwap === "number" ? nifty.dist_to_vwap : nifty.ltp - refVwap;
                    return <Badge tone={diff >= 0 ? "up" : "down"}>Spot vs VWAP {fmtSigned(diff, 1)} pts</Badge>;
                  })()}
                {vix && vix.ltp > 0 && <Badge tone="warn">India VIX {vix.ltp.toFixed(2)}</Badge>}
                {fl?.NIFTY_PCR ? <Badge tone="info">PCR {fl.NIFTY_PCR.toFixed(2)}</Badge> : null}
                {fl?.AD_RATIO ? <Badge tone="violet">A/D {fl.AD_RATIO.toFixed(2)}</Badge> : null}
                {qi?.atm_straddle_px ? (
                  <Badge>
                    Straddle ₹{qi.atm_straddle_px.toFixed(1)} (±{qi.implied_move_pts?.toFixed(0)} pts)
                  </Badge>
                ) : null}
                {isNum(qi?.iv_to_rv_ratio) && qi.iv_to_rv_ratio > 0 ? (
                  <Badge
                    tone={
                      qi.iv_to_rv_ratio <= 0.95
                        ? "up"
                        : qi.vol_regime === "OVERPRICED_IV_CRUSH" || qi.vol_regime === "HIGH_VAR_WHIPSAW_DRAG"
                          ? "down"
                          : "info"
                    }
                  >
                    IV/RV {qi.iv_to_rv_ratio.toFixed(2)}×{qi.vol_regime ? ` · ${humanize(qi.vol_regime)}` : ""}
                  </Badge>
                ) : null}
                {qi?.zero_gamma_strike ? <Badge tone="info">Zero-γ {qi.zero_gamma_strike.toFixed(0)}</Badge> : null}
                {qi?.envelope_position && qi.envelope_position !== "UNAVAILABLE" && qi.envelope_position !== "INSIDE_ENVELOPE" && (
                  <Badge tone="warn">{humanize(qi.envelope_position)}</Badge>
                )}
                {qi?.gamma_regime && <Badge>{humanize(qi.gamma_regime)}</Badge>}
                {qi?.oi_flow_bias && <Badge>OI flow · {humanize(qi.oi_flow_bias)}</Badge>}
                {(qi?.atm_ce_trend || qi?.atm_pe_trend) && (
                  <Badge tone="info">
                    OC {qi.atm_ce_trend || "—"} CE / {qi.atm_pe_trend || "—"} PE
                  </Badge>
                )}
                {qi?.premium_exhaustion_signal && qi.premium_exhaustion_signal !== "NONE" && (
                  <Badge tone="warn">{humanize(qi.premium_exhaustion_signal)}</Badge>
                )}
                {(qi?.put_wall_strike || qi?.call_wall_strike) && (
                  <Badge>
                    Walls {qi.put_wall_strike || "—"} PE · {qi.call_wall_strike || "—"} CE
                  </Badge>
                )}
                {isNum(qi?.strike_vol_surge_ratio) && qi.strike_vol_surge_ratio >= 1.65 && (
                  <Badge tone="accent">Strike vol {qi.strike_vol_surge_ratio.toFixed(2)}×</Badge>
                )}
              </div>
            </Card>

            <p className="flex items-center gap-1.5 px-1 text-[11.5px] text-muted">
              <Bot size={13} />
              {aiPolicyNote}
            </p>
          </div>
        )}

        {activeTab === "orders" && (
          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <Segmented
                value={historyView}
                onChange={setHistoryView}
                options={[
                  { value: "journal", label: `Trade journal · ${roundTrips.length}` },
                  { value: "raw", label: `Raw orders · ${tradeLogs.length}` },
                ]}
              />
              <span className="text-[11px] text-muted">
                {tradingMode === "LIVE"
                  ? "Live Groww fills · net P&L"
                  : "Paper fills · net P&L includes paper brokerage (₹60 per order)"}
              </span>
            </div>

            {closedTrips.length > 0 && (
              <div className="grid grid-cols-2 gap-4 rounded-lg border border-line bg-surface-2 px-4 py-3 @xl:grid-cols-4">
                <Stat label="Closed trades" value={closedTrips.length} />
                <Stat label="Net P&L" value={fmtInrSigned(netTotal, 0)} tone={netTotal >= 0 ? "up" : "down"} />
                <Stat label="Win rate" value={isNum(winRate) ? `${winRate.toFixed(0)}%` : "—"} sub={`${wins.length} of ${closedTrips.length}`} />
                <Stat
                  label="Profit factor"
                  value={isNum(profitFactor) ? profitFactor.toFixed(2) : wins.length > 0 ? "∞" : "—"}
                  tone={isNum(profitFactor) ? (profitFactor >= 1 ? "up" : "down") : "neutral"}
                />
              </div>
            )}

            {historyView === "journal" ? (
              roundTrips.length === 0 ? (
                <EmptyState icon={<ScrollText size={16} />} title="No round-trip trades yet">
                  Executed {tradingMode === "LIVE" ? "live" : "paper"} trades from the SQLite audit ledger appear here.
                </EmptyState>
              ) : (
                <div className="overflow-x-auto rounded-lg border border-line">
                  <table className="w-full min-w-[820px] text-[12px]">
                    <thead className="bg-surface-2 text-left">
                      <tr className="caps text-muted">
                        <th className="px-3 py-2 font-semibold">Instrument</th>
                        <th className="px-2 py-2 font-semibold">Status</th>
                        <th className="px-2 py-2 text-right font-semibold">Qty</th>
                        <th className="px-2 py-2 text-right font-semibold">Entry</th>
                        <th className="px-2 py-2 text-right font-semibold">Exit</th>
                        <th className="px-2 py-2 text-right font-semibold">Held</th>
                        <th className="px-2 py-2 text-right font-semibold">Net P&L</th>
                        <th className="px-3 py-2 font-semibold">Exit reason</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-line">
                      {roundTrips.map((rt) => {
                        const netProfit = rt.net_pnl >= 0;
                        const quoteDone = rt.quote_status === "EXPIRED" || rt.quote_status === "PRIOR_SESSION";
                        return (
                          <tr key={rt.id} className="transition-colors hover:bg-surface-3/65">
                            <td className="px-3 py-2">
                              <div className="num font-medium text-fg" title={rt.symbol}>
                                {prettySymbol(rt.symbol)}
                              </div>
                              <div className="num text-[10.5px] text-muted">{rt.entry_time ? formatTs(rt.entry_time).slice(0, 10) : "—"}</div>
                            </td>
                            <td className="px-2 py-2">
                              <Badge tone={rt.status === "OPEN" ? "accent" : "neutral"}>{rt.status === "OPEN" ? "Open" : "Closed"}</Badge>
                            </td>
                            <td className="num px-2 py-2 text-right text-fg-2">{rt.qty}</td>
                            <td className="px-2 py-2 text-right">
                              <div className="num text-fg">{isNum(rt.entry_price) ? fmtInr(rt.entry_price) : "—"}</div>
                              <div className="num text-[10.5px] text-muted">{formatTimeOnly(rt.entry_time)}</div>
                            </td>
                            <td className="px-2 py-2 text-right">
                              {rt.status === "OPEN" ? (
                                <>
                                  <div className="num text-accent">
                                    {!quoteDone && isNum(rt.current_ltp) && rt.current_ltp > 0 ? fmtInr(rt.current_ltp) : "Open"}
                                  </div>
                                  <div className="text-[10.5px] text-muted">{quoteDone ? humanize(rt.quote_status) : "live"}</div>
                                </>
                              ) : (
                                <>
                                  <div className="num text-fg">{isNum(rt.exit_price) ? fmtInr(rt.exit_price) : "—"}</div>
                                  <div className="num text-[10.5px] text-muted">{formatTimeOnly(rt.exit_time)}</div>
                                </>
                              )}
                            </td>
                            <td className="num px-2 py-2 text-right text-fg-2">{formatDuration(rt.hold_seconds)}</td>
                            <td className="px-2 py-2 text-right">
                              <div className={cx("num font-semibold", netProfit ? "text-up" : "text-down")}>{fmtInrSigned(rt.net_pnl)}</div>
                              <div className="num text-[10.5px] text-muted" title="Gross P&L before brokerage">
                                gross {fmtInrSigned(rt.gross_pnl, 0)} · fee ₹{rt.brokerage.toFixed(0)}
                              </div>
                            </td>
                            <td className="min-w-[240px] max-w-[360px] px-3 py-2 align-top">
                              <ExpandableText
                                text={rt.exit_reason || (rt.status === "OPEN" ? "Position active" : "—")}
                                lines={2}
                                minChars={52}
                                className="text-fg-2"
                              >
                                {rt.entry_reason && rt.entry_reason !== rt.exit_reason && (
                                  <div className="rounded border border-line bg-surface-2 px-2 py-1 text-[10.5px] leading-snug text-muted">
                                    <span className="font-semibold text-fg-2">Entry: </span>
                                    {rt.entry_reason}
                                  </div>
                                )}
                              </ExpandableText>
                              {typeof rt.fund_after === "number" && rt.fund_after > 0 && (
                                <div className="num mt-0.5 text-[10.5px] text-muted">balance {fmtInr(rt.fund_after, 0)}</div>
                              )}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )
            ) : (
              <div className="overflow-x-auto rounded-lg border border-line">
                <table className="w-full min-w-[760px] text-left text-[12px]">
                  <thead className="bg-surface-2">
                    <tr className="caps text-muted">
                      <th className="px-3 py-2 font-semibold">Time</th>
                      <th className="px-2 py-2 font-semibold">Mode</th>
                      <th className="px-2 py-2 font-semibold">Instrument</th>
                      <th className="px-2 py-2 font-semibold">Side</th>
                      <th className="px-2 py-2 text-right font-semibold">Qty</th>
                      <th className="px-2 py-2 text-right font-semibold">Fill</th>
                      <th className="px-2 py-2 text-right font-semibold">Live LTP</th>
                      <th className="px-2 py-2 text-right font-semibold">Realized</th>
                      <th className="px-2 py-2 text-right font-semibold">Balance</th>
                      <th className="px-3 py-2 font-semibold">Rationale</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-line">
                    {tradeLogs.length === 0 ? (
                      <tr>
                        <td colSpan={10} className="py-8 text-center text-[12px] text-muted">
                          No recorded {tradingMode === "LIVE" ? "live" : "paper"} orders in the audit ledger yet.
                        </td>
                      </tr>
                    ) : (
                      tradeLogs.slice(0, 50).map((t, idx) => (
                        <tr key={t.id || idx} className="transition-colors hover:bg-surface-3/65">
                          <td className="num whitespace-nowrap px-3 py-1.5 text-muted">{formatTs(t.timestamp)}</td>
                          <td className="px-2 py-1.5">
                            <Badge tone={t.mode === "LIVE" ? "down" : "accent"}>{humanize(t.mode)}</Badge>
                          </td>
                          <td className={cx("px-2 py-1.5 font-semibold", t.action === "BUY" ? "text-up" : "text-down")}>
                            {humanize(t.action)}
                          </td>
                          <td className="num whitespace-nowrap px-2 py-1.5 font-medium text-fg" title={t.symbol}>
                            {prettySymbol(t.symbol)}
                          </td>
                          <td className="num px-2 py-1.5 text-right text-fg-2">{t.qty}</td>
                          <td className="num px-2 py-1.5 text-right text-fg">{fmtInr(t.price)}</td>
                          <td className="num px-2 py-1.5 text-right text-accent">
                            {t.quote_status === "EXPIRED" || t.quote_status === "PRIOR_SESSION" ? (
                              <span className="text-faint">—</span>
                            ) : typeof t.current_ltp === "number" && t.current_ltp > 0 ? (
                              fmtInr(t.current_ltp)
                            ) : (
                              "—"
                            )}
                          </td>
                          <td className={cx("num px-2 py-1.5 text-right font-semibold", (t.pnl || 0) >= 0 ? "text-up" : "text-down")}>
                            {t.action === "SELL" ? fmtInrSigned(t.pnl) : <span className="font-normal text-faint">—</span>}
                          </td>
                          <td className="num px-2 py-1.5 text-right text-fg-2">
                            {typeof t.fund_balance === "number" && t.fund_balance > 0 ? fmtInr(t.fund_balance, 0) : "—"}
                          </td>
                          <td className="min-w-[200px] max-w-[320px] px-3 py-1.5 text-muted">
                            <ExpandableText text={t.reason} lines={1} minChars={44} />
                          </td>
                        </tr>
                      ))
                    )}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
