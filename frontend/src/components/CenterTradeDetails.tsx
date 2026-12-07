"use client";

import React, { useState, useEffect } from "react";
import {
  Briefcase, ShieldCheck, CheckCircle2, Target, XCircle, FileText, PauseCircle
} from "lucide-react";
import { API_CONFIG } from "@/config/api";
import { resolveSpotEqVwap } from "@/utils/healthEvaluator";
import {
  Position,
  LLMDecisionContract,
  MarketStateData,
  TradeLogRow,
  RoundTripTrade,
} from "@/types/market";

interface CenterTradeDetailsProps {
  positions?: Record<string, Position> | null;
  lastDecision?: LLMDecisionContract | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string };
  marketState?: MarketStateData | null;
  tradingMode?: string;
  onSquareOffPosition?: (symbol: string) => Promise<void>;
}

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
  return mins > 0 ? `${mins}m ${String(rem).padStart(2, "0")}s` : `${rem}s`;
}

export function CenterTradeDetails({
  positions = {},
  lastDecision,
  lastSignal,
  marketState,
  tradingMode = "PAPER",
  onSquareOffPosition,
}: CenterTradeDetailsProps) {
  const [activeTab, setActiveTab] = useState<"positions" | "plan" | "orders">("positions");
  const [historyView, setHistoryView] = useState<"journal" | "raw">("journal");
  const [tradeLogs, setTradeLogs] = useState<TradeLogRow[]>([]);
  const [roundTrips, setRoundTrips] = useState<RoundTripTrade[]>([]);

  const posCount = Object.values(positions || {}).filter(
    (p) => Math.abs(p.net_qty ?? p.qty ?? 0) > 0
  ).length;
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
  const entryConfidence = lastDecision?.entry_confidence ?? (action === "MARKET_CLOSED" || action === "OBSERVE" ? 0 : confidence);
  const execAuthorized = Boolean(lastDecision?.risk_controls?.execution_authorized);
  const blockReasons = lastDecision?.risk_controls?.block_reasons || [];
  const sessionCtx = marketState?.session_context;
  const reason =
    lastDecision?.reason ||
    lastSignal?.reason ||
    "System evaluating live 32 market dimensions. Entry requires >=90% Sniper multi-factor alignment.";
  const setup = lastDecision?.setup || "PATIENCE_PROTOCOL";
  const direction = lastDecision?.direction || "NEUTRAL";

  const posEntries = Object.entries(positions || {}).filter(
    ([, p]) => Math.abs(p.net_qty ?? p.qty ?? 0) > 0
  );
  const hasPositions = posEntries.length > 0;

  const ind = marketState?.indices;
  const nifty = ind?.NIFTY50;
  const vix = ind?.INDIAVIX;
  const fl = marketState?.orderflow;
  const llmStatus = marketState?.data_sources?.llm_status;

  return (
    <div className="flex-1 flex flex-col bg-slate-50 overflow-hidden select-none font-mono">
      {/* Tab Header Bar */}
      <div className="h-8 bg-white border-b border-slate-200 px-3 flex items-center justify-between text-xs shrink-0">
        <div className="flex items-center gap-1">
          <button
            onClick={() => setActiveTab("positions")}
            className={`px-3 py-1 rounded text-[11px] font-bold tracking-wider flex items-center gap-1.5 transition-colors ${
              activeTab === "positions"
                ? "bg-sky-50 text-sky-700 border-b-2 border-sky-600"
                : "text-slate-500 hover:text-slate-900"
            }`}
          >
            <Briefcase size={12} />
            <span>ACTIVE POSITIONS ({posEntries.length})</span>
          </button>

          <button
            onClick={() => setActiveTab("plan")}
            className={`px-3 py-1 rounded text-[11px] font-bold tracking-wider flex items-center gap-1.5 transition-colors ${
              activeTab === "plan"
                ? "bg-sky-50 text-sky-700 border-b-2 border-sky-600"
                : "text-slate-500 hover:text-slate-900"
            }`}
          >
            <Target size={12} />
            <span>AI TRADE PLAN & REASON</span>
          </button>

          <button
            onClick={() => setActiveTab("orders")}
            className={`px-3 py-1 rounded text-[11px] font-bold tracking-wider flex items-center gap-1.5 transition-colors ${
              activeTab === "orders"
                ? "bg-sky-50 text-sky-700 border-b-2 border-sky-600"
                : "text-slate-500 hover:text-slate-900"
            }`}
          >
            <FileText size={12} />
            <span>ORDER HISTORY ({tradeLogs.length})</span>
            <span
              className={`px-1 py-0.2 rounded text-[9px] font-bold border ${
                tradingMode === "LIVE"
                  ? "bg-rose-50 text-rose-700 border-rose-200"
                  : "bg-sky-50 text-sky-700 border-sky-200"
              }`}
            >
              {tradingMode}
            </span>
          </button>
        </div>

        <div className="text-[10px] text-slate-600 font-semibold flex items-center gap-1.5">
          <span className="w-1.5 h-1.5 rounded-full bg-emerald-500" />
          <span>RISK MONITOR ACTIVE</span>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3 text-xs">
        {/* TAB 1: ACTIVE POSITIONS (NO FAKE TRADES WHEN FLAT!) */}
        {activeTab === "positions" && (
          <div className="space-y-3 h-full">
            {!hasPositions ? (
              <div className="bg-white border border-slate-200 rounded p-5 flex flex-col items-center justify-center text-center gap-2 shadow-2xs">
                <PauseCircle size={22} className="text-sky-600" />
                <div className="text-slate-900 font-bold text-xs tracking-wider">
                  NO ACTIVE OPEN {tradingMode} POSITIONS (CAPITAL AT RISK: ₹0.00)
                </div>
                <div className="text-[11px] text-slate-600 max-w-md leading-relaxed">
                  Patience Protocol engaged — AI state is <span className="text-sky-700 font-bold">{action}</span>.
                  Positions appear here only when a {tradingMode === "LIVE" ? "real Groww live" : "simulated paper"} order fills in the execution router.
                </div>
              </div>
            ) : (
              posEntries.map(([symKey, activePosition]) => {
                const qty = activePosition.net_qty ?? activePosition.qty ?? 0;
                const entry = activePosition.avg_price ?? activePosition.entry_price ?? 0;
                const ltp = activePosition.current_ltp ?? entry;
                const pnlPoints = ltp - entry;
                const unrealizedPnL = pnlPoints * qty;
                const pnlPercent = entry > 0 ? ((qty >= 0 ? pnlPoints : -pnlPoints) / entry) * 100 : 0;
                const isProfit = unrealizedPnL >= 0;

                return (
                  <div key={symKey} className="bg-white border border-slate-200 rounded p-3 shadow-2xs">
                    <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-200">
                      <div className="flex items-center gap-2">
                        <span
                          className={`px-1.5 py-0.5 rounded border text-[10px] font-bold ${
                            qty >= 0
                              ? "bg-emerald-50 text-emerald-700 border-emerald-200"
                              : "bg-rose-50 text-rose-700 border-rose-200"
                          }`}
                        >
                          {qty > 0 ? "LONG" : "SHORT"}
                        </span>
                        <span className="text-slate-900 font-bold text-sm">
                          {activePosition.symbol || symKey}
                        </span>
                        <span className="text-[10px] px-1.5 py-0.5 rounded bg-sky-50 text-sky-700 border border-sky-200 font-mono font-bold">
                          {Math.abs(qty)} Qty
                        </span>
                      </div>

                      <div className="flex items-baseline gap-2">
                        <span className="text-[10px] text-slate-500">UNREALIZED P&L:</span>
                        <span className={`text-base font-extrabold ${isProfit ? "text-emerald-700" : "text-rose-600"}`}>
                          {isProfit ? "+" : ""}₹{unrealizedPnL.toFixed(2)}
                        </span>
                        <span className={`text-[11px] font-bold ${isProfit ? "text-emerald-700" : "text-rose-600"}`}>
                          ({isProfit ? "+" : ""}{pnlPercent.toFixed(2)}%)
                        </span>
                      </div>
                    </div>

                    <div className="grid grid-cols-2 sm:grid-cols-5 gap-2 pt-2.5 text-[11px]">
                      <div className="bg-slate-50 p-2 rounded border border-slate-200">
                        <span className="text-[9px] text-slate-500 block mb-0.5">AVG ENTRY PRICE</span>
                        <span className="font-bold text-slate-900">₹{entry.toFixed(2)}</span>
                      </div>
                      <div className="bg-slate-50 p-2 rounded border border-slate-200">
                        <span className="text-[9px] text-slate-500 block mb-0.5">CURRENT LTP</span>
                        <span className="font-bold text-sky-700">₹{ltp.toFixed(2)}</span>
                      </div>
                      <div className="bg-slate-50 p-2 rounded border border-slate-200">
                        <span className="text-[9px] text-slate-500 block mb-0.5">STOP LOSS (AUTO)</span>
                        <span className="font-bold text-rose-600">
                          {activePosition.stop_loss ? `₹${activePosition.stop_loss.toFixed(2)}` : "ATR Dynamic"}
                        </span>
                        {tradingMode === "LIVE" && activePosition.broker_sl_trigger ? (
                          <span className="block text-[8px] text-emerald-700 font-semibold mt-0.5">
                            GROWW SL @ ₹{activePosition.broker_sl_trigger.toFixed(2)}
                          </span>
                        ) : null}
                      </div>
                      <div className="bg-slate-50 p-2 rounded border border-slate-200">
                        <span className="text-[9px] text-emerald-700 font-bold block mb-0.5">TARGET (TP)</span>
                        <span className="font-bold text-slate-900">
                          {activePosition.take_profit ? `₹${activePosition.take_profit.toFixed(2)}` : "Dynamic TSL"}
                        </span>
                      </div>
                      <div className="bg-slate-50 p-2 rounded border border-slate-200">
                        <span className="text-[9px] text-sky-700 font-bold block mb-0.5">TRAILING SL</span>
                        <span className="font-bold text-slate-900">
                          {activePosition.trailing_sl ? `₹${activePosition.trailing_sl.toFixed(2)}` : "Auto Armed"}
                        </span>
                      </div>
                    </div>

                    <div className="flex items-center justify-between pt-2.5 mt-2 border-t border-slate-200 text-[10px]">
                      <span className="text-slate-500 font-semibold">
                        AUTONOMOUS RISK GUARD: ATR SL + DYNAMIC TSL ACTIVE
                      </span>
                      <button
                        onClick={() => onSquareOffPosition && onSquareOffPosition(activePosition.symbol || symKey)}
                        className="px-3 py-1 rounded bg-rose-50 hover:bg-rose-100 text-rose-700 border border-rose-300 font-bold tracking-wider flex items-center gap-1 transition-colors"
                      >
                        <XCircle size={11} />
                        <span>CLOSE POSITION (SQUARE OFF)</span>
                      </button>
                    </div>
                  </div>
                );
              })
            )}
          </div>
        )}

        {/* TAB 2: AI TRADE PLAN & REASON */}
        {activeTab === "plan" && (
          <div className="space-y-2.5">
            {sessionCtx?.session_note && (!sessionCtx.is_market_open || !sessionCtx.new_entries_allowed) && (
              <div className="bg-amber-50 border border-amber-300 rounded px-2.5 py-1.5 text-[10px] text-amber-900 flex flex-wrap items-center justify-between gap-2">
                <span className="font-bold uppercase text-amber-800">
                  SESSION GUARD ({sessionCtx.market_session || "CLOSED"}):
                </span>
                <span className="text-amber-900">{sessionCtx.session_note}</span>
              </div>
            )}

            <div className="bg-white border border-slate-200 rounded p-2.5 flex flex-wrap items-center justify-between gap-2 shadow-2xs">
              <div className="flex flex-wrap items-center gap-3">
                <div className="flex items-center gap-1.5">
                  <span className="text-[10px] text-slate-500 font-semibold">STATE:</span>
                  <span className="px-2 py-0.5 rounded bg-sky-50 text-sky-700 border border-sky-200 text-[11px] font-bold">
                    {action}
                  </span>
                </div>
                <div className="flex items-center gap-1.5">
                  <span className="text-[10px] text-slate-500 font-semibold">DIRECTION:</span>
                  <span className="text-sky-700 font-bold text-[11px]">{direction}</span>
                </div>
                <div className="flex items-center gap-1.5">
                  <span className="text-[10px] text-slate-500 font-semibold">SETUP:</span>
                  <span className="text-amber-700 font-bold text-[11px]">{setup}</span>
                </div>
                <div className="flex items-center gap-1.5">
                  <span className="text-[10px] text-slate-500 font-semibold">GATE:</span>
                  <span
                    className={`px-1.5 py-0.2 rounded border text-[10px] font-bold ${
                      execAuthorized
                        ? "bg-emerald-50 text-emerald-700 border-emerald-200"
                        : "bg-slate-100 text-slate-700 border-slate-300"
                    }`}
                  >
                    {execAuthorized
                      ? "AUTHORIZED"
                      : blockReasons.length > 0
                        ? `BLOCKED (${blockReasons[0]})`
                        : "STANDBY"}
                  </span>
                </div>
              </div>

              <div className="flex flex-wrap items-center gap-2">
                {lastDecision?.provider && (
                  <span className="text-[10px] px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 font-bold uppercase">
                    {lastDecision.provider}
                  </span>
                )}
                <span className="text-[10px] px-1.5 py-0.5 rounded bg-slate-50 border border-slate-200 text-slate-700 font-semibold">
                  DIR: <strong className="text-sky-700">{dirConfidence}%</strong>
                </span>
                <span className="text-[10px] px-1.5 py-0.5 rounded bg-slate-50 border border-slate-200 text-slate-700 font-semibold">
                  SETUP: <strong className="text-slate-900">{setupConfidence}%</strong>
                </span>
                <span className="text-[10px] px-1.5 py-0.5 rounded bg-slate-50 border border-slate-200 text-slate-700 font-semibold">
                  ENTRY: <strong className={entryConfidence > 0 ? "text-emerald-700" : "text-slate-500"}>{entryConfidence}%</strong>
                </span>
                <ShieldCheck size={14} className={execAuthorized ? "text-emerald-600" : "text-slate-400"} />
              </div>
            </div>

            {llmStatus?.action_required && (
              <div className="bg-amber-50 border border-amber-300 rounded p-2.5 text-[11px] text-amber-900 space-y-1">
                <div className="font-bold text-amber-800 text-[10px] tracking-wider uppercase">
                  LLM PROVIDER CONFIGURATION REQUIRED
                </div>
                <p className="text-[11px] text-amber-800 font-sans leading-relaxed">
                  {llmStatus.action_required}
                </p>
              </div>
            )}

            {!llmStatus?.action_required && llmStatus?.transient_warning && (
              <div className="bg-slate-100 border border-slate-300 rounded px-2.5 py-1.5 text-[10px] text-slate-700 flex items-center justify-between gap-2">
                <span className="text-amber-700 font-bold uppercase shrink-0">LLM RETRY NOTICE:</span>
                <span className="truncate text-slate-700">{llmStatus.transient_warning}</span>
              </div>
            )}

            <div className="bg-white border border-slate-200 rounded p-3 space-y-2 shadow-2xs">
              <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] font-bold text-slate-900">
                <span className="flex items-center gap-1.5 text-sky-700">
                  <CheckCircle2 size={13} className="text-emerald-600" />
                  LIVE FACTOR CONFLUENCE &amp; REASONING
                </span>
                <span className="text-[9px] text-slate-500">
                  PLAN AT: {lastDecision?.timestamp ? formatTs(lastDecision.timestamp) : "--"} IST • CLOCK: {marketState?.market_time || "--:--:--"} IST
                </span>
              </div>

              <p className="text-[11px] text-slate-700 leading-relaxed font-sans bg-slate-50 p-2.5 rounded border border-slate-200">
                {reason}
              </p>

              <div className="flex flex-wrap items-center gap-1.5 pt-1 text-[10px]">
                {nifty && nifty.ltp > 0 && resolveSpotEqVwap(nifty) > 0 && (() => {
                  const refVwap = resolveSpotEqVwap(nifty);
                  const diff = typeof nifty.dist_to_vwap === "number" ? nifty.dist_to_vwap : nifty.ltp - refVwap;
                  return (
                    <span className={`px-2 py-0.5 rounded border font-semibold ${diff >= 0 ? "bg-emerald-50 text-emerald-700 border-emerald-200" : "bg-rose-50 text-rose-700 border-rose-200"}`}>
                      Spot vs VWAP: {diff >= 0 ? "+" : ""}{diff.toFixed(1)} pts
                    </span>
                  );
                })()}
                {vix && vix.ltp > 0 && (
                  <span className="px-2 py-0.5 rounded bg-amber-50 text-amber-800 border border-amber-200 font-semibold">
                    India VIX: {vix.ltp.toFixed(2)}
                  </span>
                )}
                {fl?.NIFTY_PCR ? (
                  <span className="px-2 py-0.5 rounded bg-sky-50 text-sky-700 border border-sky-200 font-semibold">
                    Nifty PCR: {fl.NIFTY_PCR.toFixed(2)}
                  </span>
                ) : null}
                {fl?.AD_RATIO ? (
                  <span className="px-2 py-0.5 rounded bg-purple-50 text-purple-700 border border-purple-200 font-semibold">
                    A/D Ratio: {fl.AD_RATIO.toFixed(2)}
                  </span>
                ) : null}
                {marketState?.quant_intel?.atm_straddle_px ? (
                  <span className="px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold">
                    Straddle: ₹{marketState.quant_intel.atm_straddle_px.toFixed(1)} (±{marketState.quant_intel.implied_move_pts?.toFixed(0)} pts)
                  </span>
                ) : null}
                {marketState?.quant_intel?.gamma_regime && (
                  <span className="px-2 py-0.5 rounded bg-slate-100 text-slate-700 border border-slate-300 font-semibold">
                    {marketState.quant_intel.gamma_regime.replace(/_/g, " ")}
                  </span>
                )}
                {marketState?.quant_intel?.oi_flow_bias && (
                  <span className="px-2 py-0.5 rounded bg-teal-50 text-teal-800 border border-teal-200 font-semibold">
                    OI Flow: {marketState.quant_intel.oi_flow_bias.replace(/_/g, " ")}
                  </span>
                )}
              </div>
            </div>
          </div>
        )}

        {/* TAB 3: TRADE JOURNAL & ORDER HISTORY FROM SQLITE + LIVE OPTION LTP */}
        {activeTab === "orders" && (
          <div className="space-y-2">
            <div className="flex items-center justify-between text-[10px]">
              <div className="flex items-center gap-1">
                <button
                  onClick={() => setHistoryView("journal")}
                  className={`px-2 py-0.5 rounded border font-bold transition-colors ${
                    historyView === "journal"
                      ? "bg-sky-50 text-sky-700 border-sky-300"
                      : "bg-white text-slate-600 border-slate-200 hover:text-slate-900"
                  }`}
                >
                  TRADE JOURNAL ({roundTrips.length})
                </button>
                <button
                  onClick={() => setHistoryView("raw")}
                  className={`px-2 py-0.5 rounded border font-bold transition-colors ${
                    historyView === "raw"
                      ? "bg-sky-50 text-sky-700 border-sky-300"
                      : "bg-white text-slate-600 border-slate-200 hover:text-slate-900"
                  }`}
                >
                  RAW ORDERS ({tradeLogs.length})
                </button>
              </div>
              <span className="text-slate-500">
                {tradingMode === "LIVE"
                  ? "Showing LIVE Groww fills · Net PnL & Live Option LTP"
                  : "Showing PAPER fills · Net PnL includes Paper brokerage (₹60/order) & Live Option LTP"}
              </span>
            </div>

            {historyView === "journal" ? (
              <div className="space-y-2">
                {roundTrips.length === 0 ? (
                  <div className="bg-white border border-slate-200 rounded py-6 text-center text-slate-500 italic text-[10px]">
                    No executed {tradingMode} round-trip trades in SQLite audit ledger yet.
                  </div>
                ) : (
                  roundTrips.map((rt) => {
                    const grossProfit = rt.gross_pnl >= 0;
                    const netProfit = rt.net_pnl >= 0;
                    const ifHeldDiff = rt.if_held_pnl;
                    return (
                      <div key={rt.id} className="bg-white border border-slate-200 rounded p-2.5 space-y-2 text-[10px] shadow-2xs">
                        <div className="flex flex-wrap items-center justify-between gap-2 pb-1.5 border-b border-slate-200">
                          <div className="flex items-center gap-2">
                            <span
                              className={`px-1.5 py-0.5 rounded font-bold border ${
                                rt.status === "OPEN"
                                  ? "bg-sky-50 text-sky-700 border-sky-200"
                                  : "bg-slate-100 text-slate-700 border-slate-300"
                              }`}
                            >
                              {rt.status} · {rt.side}
                            </span>
                            <span className="text-sky-700 font-bold">{rt.mode}</span>
                            <span className="text-slate-900 font-bold text-xs">{rt.symbol}</span>
                            <span className="text-slate-600">{rt.qty} Qty</span>
                            {rt.hold_seconds !== null && rt.hold_seconds !== undefined && (
                              <span className="px-1.5 py-0.2 rounded bg-amber-50 border border-amber-200 text-amber-800 font-semibold">
                                Held {formatDuration(rt.hold_seconds)}
                              </span>
                            )}
                          </div>

                          <div className="flex flex-wrap items-center gap-2.5">
                            <span>
                              <span className="text-slate-500">GROSS: </span>
                              <span className={`font-bold ${grossProfit ? "text-emerald-700" : "text-rose-600"}`}>
                                {grossProfit ? "+" : ""}₹{rt.gross_pnl.toFixed(2)}
                              </span>
                            </span>
                            <span>
                              <span className="text-slate-500">NET (w/ ₹{rt.brokerage.toFixed(0)} fee): </span>
                              <span className={`font-extrabold ${netProfit ? "text-emerald-700" : "text-rose-600"}`}>
                                {netProfit ? "+" : ""}₹{rt.net_pnl.toFixed(2)}
                              </span>
                            </span>
                            {typeof rt.fund_after === "number" && rt.fund_after > 0 && (
                              <span className="px-1.5 py-0.5 rounded bg-slate-100 border border-slate-200 text-slate-900 font-bold">
                                Bal: ₹{rt.fund_after.toLocaleString("en-IN", { maximumFractionDigits: 2 })}
                              </span>
                            )}
                          </div>
                        </div>

                        <div className="grid grid-cols-2 lg:grid-cols-4 gap-2">
                          <div className="bg-slate-50 px-2 py-1.5 rounded border border-slate-200">
                            <div className="text-[9px] text-emerald-700 font-bold">ENTERED</div>
                            <div className="font-bold text-slate-900">
                              {rt.entry_price !== null && rt.entry_price !== undefined ? `₹${rt.entry_price.toFixed(2)}` : "—"}
                            </div>
                            <div className="text-[9px] text-slate-500">{formatTimeOnly(rt.entry_time)} IST</div>
                          </div>

                          <div className="bg-slate-50 px-2 py-1.5 rounded border border-slate-200">
                            <div className="text-[9px] text-rose-600 font-bold">CLOSED</div>
                            <div className="font-bold text-slate-900">
                              {rt.exit_price !== null && rt.exit_price !== undefined ? `₹${rt.exit_price.toFixed(2)}` : "OPEN"}
                            </div>
                            <div className="text-[9px] text-slate-500">{formatTimeOnly(rt.exit_time)} IST</div>
                          </div>

                          <div className="bg-slate-50 px-2 py-1.5 rounded border border-slate-200">
                            {rt.quote_status === "EXPIRED" || rt.quote_status === "PRIOR_SESSION" ? (
                              <>
                                <div className="text-[9px] text-slate-500 font-bold">
                                  {rt.quote_status === "EXPIRED" ? "CONTRACT EXPIRED" : "PRIOR SESSION"}
                                </div>
                                <div className="font-bold text-slate-400">—</div>
                                <div className="text-[9px] text-slate-500">
                                  {rt.quote_status === "EXPIRED"
                                    ? "Settled expiry • N/A"
                                    : "Closed prior day • N/A"}
                                </div>
                              </>
                            ) : (
                              <>
                                <div className="text-[9px] text-sky-700 font-bold">LIVE OPTION LTP</div>
                                <div className="font-bold text-sky-700">
                                  {typeof rt.current_ltp === "number" && rt.current_ltp > 0 ? `₹${rt.current_ltp.toFixed(2)}` : "—"}
                                </div>
                                <div className="text-[9px] text-slate-500">
                                  {typeof ifHeldDiff === "number" ? (
                                    <span className={ifHeldDiff >= 0 ? "text-emerald-700 font-semibold" : "text-rose-600 font-semibold"}>
                                      If Held: {ifHeldDiff >= 0 ? "+" : ""}₹{ifHeldDiff.toFixed(2)}
                                    </span>
                                  ) : (
                                    "Live quote pending"
                                  )}
                                </div>
                              </>
                            )}
                          </div>

                          <div className="bg-slate-50 px-2 py-1.5 rounded border border-slate-200">
                            <div className="text-[9px] text-amber-700 font-bold">EXIT TRIGGER</div>
                            <div className="text-slate-800 truncate font-semibold" title={rt.exit_reason || rt.entry_reason || ""}>
                              {rt.exit_reason || (rt.status === "OPEN" ? "Position Active" : "—")}
                            </div>
                            <div className="text-[9px] text-slate-500 truncate">{rt.entry_time ? formatTs(rt.entry_time).slice(0, 10) : ""}</div>
                          </div>
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            ) : (
              <div className="bg-white border border-slate-200 rounded overflow-x-auto shadow-2xs">
                <table className="w-full text-left text-[10px]">
                  <thead className="bg-slate-50 border-b border-slate-200 text-slate-500">
                    <tr>
                      <th className="py-2 px-2.5">TIMESTAMP</th>
                      <th className="py-2 px-2">MODE</th>
                      <th className="py-2 px-2">SYMBOL</th>
                      <th className="py-2 px-2">SIDE</th>
                      <th className="py-2 px-2">QTY</th>
                      <th className="py-2 px-2">FILL PRICE</th>
                      <th className="py-2 px-2">LIVE LTP</th>
                      <th className="py-2 px-2">REALIZED P&amp;L</th>
                      <th className="py-2 px-2.5 text-right">FUND BAL</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {tradeLogs.length === 0 ? (
                      <tr>
                        <td colSpan={9} className="py-6 text-center text-slate-500 italic">
                          No recorded {tradingMode} trades in SQLite audit ledger yet.
                        </td>
                      </tr>
                    ) : (
                      tradeLogs.slice(0, 50).map((t, idx) => (
                        <tr key={t.id || idx} className="hover:bg-slate-50 text-slate-700">
                          <td className="py-1.5 px-2.5 font-mono text-slate-500">
                            {formatTs(t.timestamp)}
                          </td>
                          <td className="py-1.5 px-2 text-sky-700 font-bold">{t.mode}</td>
                          <td className="py-1.5 px-2 font-bold text-slate-900">{t.symbol}</td>
                          <td className={`py-1.5 px-2 font-bold ${t.action === "BUY" ? "text-emerald-700" : "text-rose-600"}`}>
                            {t.action}
                          </td>
                          <td className="py-1.5 px-2">{t.qty}</td>
                          <td className="py-1.5 px-2 font-semibold text-slate-900">₹{t.price?.toFixed(2)}</td>
                          <td className="py-1.5 px-2 text-sky-700 font-semibold">
                            {t.quote_status === "EXPIRED" || t.quote_status === "PRIOR_SESSION"
                              ? <span className="text-slate-400">—</span>
                              : typeof t.current_ltp === "number" && t.current_ltp > 0
                                ? `₹${t.current_ltp.toFixed(2)}`
                                : "—"}
                          </td>
                          <td className={`py-1.5 px-2 font-bold ${(t.pnl || 0) >= 0 ? "text-emerald-700" : "text-rose-600"}`}>
                            {t.action === "SELL" ? `${t.pnl >= 0 ? "+" : ""}₹${t.pnl.toFixed(2)}` : "—"}
                          </td>
                          <td className="py-1.5 px-2.5 text-right text-slate-900 font-mono font-semibold">
                            {typeof t.fund_balance === "number" && t.fund_balance > 0 ? `₹${t.fund_balance.toLocaleString("en-IN", { maximumFractionDigits: 2 })}` : "—"}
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
