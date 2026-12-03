"use client";

import React, { useState, useEffect } from "react";
import {
  ShieldAlert, Wifi, WifiOff, Clock,
  Edit3, Check, X, Cpu
} from "lucide-react";
import { MarketStateData, LLMDecisionContract, ExecutionStateSummary } from "@/types/market";

interface HeaderIDEProps {
  connected: boolean;
  marketState?: MarketStateData | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string };
  lastDecision?: LLMDecisionContract | null;
  tradingMode?: string;
  paperFunds: number;
  executionState?: ExecutionStateSummary | null;
  onUpdateFunds: (newFunds: number) => Promise<void>;
  onToggleMode: (currentMode?: string) => Promise<void>;
  onKillSwitch: () => Promise<void>;
}

export function HeaderIDE({
  connected,
  marketState,
  lastSignal,
  lastDecision,
  tradingMode = "PAPER",
  paperFunds,
  executionState,
  onUpdateFunds,
  onToggleMode,
  onKillSwitch,
}: HeaderIDEProps) {
  const [istTime, setIstTime] = useState("");
  const [isEditingFunds, setIsEditingFunds] = useState(false);
  const [fundValue, setFundValue] = useState(paperFunds.toString());

  useEffect(() => {
    const updateClock = () => {
      const now = new Date();
      setIstTime(
        now.toLocaleTimeString("en-US", {
          timeZone: "Asia/Kolkata",
          hour12: false,
          hour: "2-digit",
          minute: "2-digit",
          second: "2-digit",
        }) + " IST"
      );
    };
    updateClock();
    const interval = setInterval(updateClock, 1000);
    return () => clearInterval(interval);
  }, []);

  const handleSaveFunds = async () => {
    const parsed = parseFloat(fundValue);
    if (!isNaN(parsed) && parsed > 0) {
      await onUpdateFunds(parsed);
      setIsEditingFunds(false);
    }
  };

  const ind = marketState?.indices;
  const nifty = ind?.NIFTY50;
  const bank = ind?.BANKNIFTY;
  const vix = ind?.INDIAVIX;

  const rawAction = lastDecision?.action || lastSignal?.action || "OBSERVE";
  const execAuth = lastDecision?.risk_controls?.execution_authorized;
  const isEntryBlocked =
    (rawAction.includes("CALL") || rawAction.includes("PUT") || rawAction === "BUY") && execAuth === false;
  const action = isEntryBlocked ? "OBSERVE" : rawAction;
  const isLiveMode = tradingMode === "LIVE";
  const execMatchesMode =
    !executionState?.mode || executionState.mode.toUpperCase() === tradingMode.toUpperCase();
  const displayFunds = isLiveMode
    ? execMatchesMode && typeof executionState?.capital_available === "number"
      ? executionState.capital_available
      : 0
    : paperFunds;
  const dirConfidence = lastDecision?.direction_confidence ?? lastDecision?.confidence ?? lastSignal?.confidence ?? 0;
  const entryConfidence = lastDecision?.entry_confidence ?? lastDecision?.confidence ?? lastSignal?.confidence ?? 0;
  const confidence = action === "MARKET_CLOSED" || action === "ANALYSIS" ? dirConfidence : (lastDecision?.confidence || lastSignal?.confidence || 0);
  const isMarketOpen = marketState?.is_market_open ?? false;
  const marketSession = marketState?.session_context?.market_session || marketState?.market_session || (isMarketOpen ? "LIVE" : "CLOSED");
  const newEntriesAllowed = marketState?.session_context?.new_entries_allowed ?? marketState?.new_entries_allowed ?? isMarketOpen;

  const sessionLabel = isMarketOpen
    ? marketSession === "CLOSING_WINDOW"
      ? "CLOSING EMBARGO"
      : marketSession === "SQUARE_OFF_ONLY"
        ? "SQUARE-OFF ONLY"
        : marketSession === "OPENING_DISCOVERY"
          ? "OPEN • DISCOVERY"
          : "MARKET OPEN"
    : marketSession === "WEEKEND"
      ? "CLOSED • WEEKEND"
      : marketSession === "EXCHANGE_HOLIDAY"
        ? "CLOSED • HOLIDAY"
        : marketSession === "PRE_OPEN" || marketSession === "PRE_MARKET"
          ? marketSession.replace("_", "-")
          : "MARKET CLOSED";

  const stateColor =
    action.includes("CALL") || action.includes("BUY")
      ? "bg-emerald-50 text-emerald-700 border-emerald-300"
      : action.includes("PUT") || action.includes("SELL")
        ? "bg-rose-50 text-rose-700 border-rose-300"
        : action === "HOLD"
          ? "bg-amber-50 text-amber-800 border-amber-300"
          : action === "MARKET_CLOSED"
            ? "bg-slate-100 text-slate-600 border-slate-300"
            : "bg-slate-100 text-slate-700 border-slate-300";

  return (
    <header className="h-11 bg-white border-b border-slate-200 px-3 flex items-center justify-between text-xs select-none shrink-0 font-mono shadow-2xs">
      {/* Left: Brand, Ticker Badges, Market Status */}
      <div className="flex items-center gap-3">
        <div className="flex items-center gap-2 pr-3 border-r border-slate-200">
          <div className="w-5 h-5 rounded bg-gradient-to-tr from-sky-600 to-blue-600 flex items-center justify-center text-[10px] font-bold text-white shadow-xs">
            J
          </div>
          <span className="font-bold tracking-wider text-slate-900 text-[11px]">
            JINI<span className="text-sky-600">_IDE</span>
          </span>
          <span
            className={`text-[9px] px-1 py-0.2 rounded border font-mono font-bold ${
              isLiveMode
                ? "bg-emerald-50 text-emerald-700 border-emerald-200"
                : "bg-sky-50 text-sky-700 border-sky-200"
            }`}
          >
            {isLiveMode ? "LIVE" : "SIM"}
          </span>
        </div>

        {/* Live Ticker Badges: NIFTY, BANK NIFTY, INDIA VIX */}
        <div className="hidden lg:flex items-center gap-2">
          <div className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-50 border border-slate-200">
            <span className="text-[10px] text-slate-500 font-semibold">NIFTY</span>
            <span className="text-[11px] font-bold text-slate-900">
              {nifty && nifty.ltp > 0 ? `₹${nifty.ltp.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : "—"}
            </span>
            {nifty?.day_change !== undefined && nifty.ltp > 0 && (
              <span className={`text-[9px] font-bold ${nifty.day_change >= 0 ? "text-emerald-700" : "text-rose-600"}`}>
                {nifty.day_change >= 0 ? "+" : ""}{nifty.day_change.toFixed(1)} ({nifty.day_change_pct?.toFixed(2)}%)
              </span>
            )}
          </div>

          <div className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-50 border border-slate-200">
            <span className="text-[10px] text-slate-500 font-semibold">BANKNIFTY</span>
            <span className="text-[11px] font-bold text-slate-900">
              {bank && bank.ltp > 0 ? `₹${bank.ltp.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : "—"}
            </span>
            {bank?.day_change !== undefined && bank.ltp > 0 && (
              <span className={`text-[9px] font-bold ${bank.day_change >= 0 ? "text-emerald-700" : "text-rose-600"}`}>
                {bank.day_change >= 0 ? "+" : ""}{bank.day_change.toFixed(1)} ({bank.day_change_pct?.toFixed(2)}%)
              </span>
            )}
          </div>

          <div className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-50 border border-slate-200">
            <span className="text-[10px] text-slate-500 font-semibold">VIX</span>
            <span className="text-[11px] font-bold text-amber-700">
              {vix && vix.ltp > 0 ? vix.ltp.toFixed(2) : "—"}
            </span>
            {vix?.delta_vix !== undefined && vix.ltp > 0 && (
              <span className={`text-[9px] font-bold ${vix.delta_vix <= 0 ? "text-emerald-700" : "text-rose-600"}`}>
                {vix.delta_vix >= 0 ? "+" : ""}{vix.delta_vix.toFixed(2)}
              </span>
            )}
          </div>
        </div>

        {/* Market Open/Closed & Phase Status */}
        <div
          className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-50 border border-slate-200"
          title={marketState?.session_context?.session_note || sessionLabel}
        >
          <span
            className={`w-2 h-2 rounded-full ${
              isMarketOpen
                ? newEntriesAllowed
                  ? "bg-emerald-500 animate-pulse"
                  : "bg-amber-500 animate-pulse"
                : "bg-slate-400"
            }`}
          />
          <span className="text-[10px] tracking-wider font-semibold text-slate-700">
            {sessionLabel}
          </span>
        </div>
      </div>

      {/* Center: Live Clock & AI State Machine Indicator */}
      <div className="flex items-center gap-3">
        <div className={`flex items-center gap-2 px-2.5 py-0.5 rounded border text-[11px] font-bold ${stateColor}`}>
          <Cpu size={12} />
          <span>{action}</span>
          {confidence > 0 && (
            <span className="text-[9px] px-1 rounded bg-slate-900/10 text-slate-900">
              {action === "MARKET_CLOSED" || action === "ANALYSIS" ? `${confidence}% BIAS` : entryConfidence !== confidence ? `${dirConfidence}% DIR / ${entryConfidence}% ENT` : `${confidence}%`}
            </span>
          )}
        </div>

        <div className="hidden sm:flex items-center gap-1 text-slate-600 text-[11px]">
          <Clock size={12} className="text-sky-600" />
          <span>{istTime || "--:--:-- IST"}</span>
        </div>
      </div>

      {/* Right: Trading Mode, Paper Funds, WebSocket, Kill Switch */}
      <div className="flex items-center gap-2">
        <div className="flex items-center gap-1 px-2 py-0.5 rounded bg-slate-50 border border-slate-200">
          <span className="text-[10px] text-slate-500">{isLiveMode ? "LIVE MARGIN:" : "CAPITAL:"}</span>
          {!isLiveMode && isEditingFunds ? (
            <div className="flex items-center gap-1">
              <input
                type="number"
                value={fundValue}
                onChange={(e) => setFundValue(e.target.value)}
                className="w-16 bg-white border border-sky-500 text-slate-900 text-[10px] px-1 py-0.2 rounded font-mono outline-none"
              />
              <button onClick={handleSaveFunds} className="text-emerald-700 hover:text-emerald-600">
                <Check size={11} />
              </button>
              <button onClick={() => setIsEditingFunds(false)} className="text-rose-600 hover:text-rose-500">
                <X size={11} />
              </button>
            </div>
          ) : (
            <div className="flex items-center gap-1.5">
              <span
                className={`text-[11px] font-bold ${
                  displayFunds >= 50000 ? "text-emerald-700" : "text-amber-700"
                }`}
              >
                ₹{displayFunds.toLocaleString("en-IN", { minimumFractionDigits: 0, maximumFractionDigits: 2 })}
              </span>
              {execMatchesMode &&
                typeof executionState?.realized_pnl_today === "number" &&
                (executionState.realized_pnl_today !== 0 || (executionState.trades_executed_today ?? 0) > 0) && (
                  <span
                    className={`text-[9px] font-bold px-1 rounded border ${
                      executionState.realized_pnl_today >= 0
                        ? "bg-emerald-50 text-emerald-700 border-emerald-200"
                        : "bg-rose-50 text-rose-700 border-rose-200"
                    }`}
                    title={`Today's realized ${tradingMode} P&L (${executionState.trades_executed_today ?? 0}/${executionState.max_daily_trades ?? 5} trades)`}
                  >
                    {executionState.realized_pnl_today >= 0 ? "+" : ""}
                    ₹{executionState.realized_pnl_today.toLocaleString("en-IN", { maximumFractionDigits: 0 })}
                  </span>
                )}
              {!isLiveMode && (
                <button
                  onClick={() => {
                    setFundValue(paperFunds.toString());
                    setIsEditingFunds(true);
                  }}
                  className="text-slate-400 hover:text-slate-700 transition-colors"
                  title="Edit paper capital"
                >
                  <Edit3 size={10} />
                </button>
              )}
            </div>
          )}
        </div>

        <button
          onClick={() => onToggleMode(tradingMode)}
          className={`px-2 py-0.5 rounded border text-[10px] font-bold tracking-wider transition-all ${tradingMode === "LIVE"
            ? "bg-rose-50 text-rose-700 border-rose-300 hover:bg-rose-100"
            : "bg-sky-50 text-sky-700 border-sky-300 hover:bg-sky-100"
            }`}
        >
          {tradingMode === "LIVE" ? "● LIVE ROUTE" : "○ PAPER SIM"}
        </button>

        <div
          className="flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-50 border border-slate-200"
          title={connected ? "Live Engine Stream Active" : "Stream Disconnected"}
        >
          {connected ? (
            <>
              <Wifi size={11} className="text-emerald-600" />
              <span className="text-[9px] text-emerald-700 font-bold hidden sm:inline">LIVE</span>
            </>
          ) : (
            <>
              <WifiOff size={11} className="text-rose-600 animate-pulse" />
              <span className="text-[9px] text-rose-600 font-bold hidden sm:inline">OFFLINE</span>
            </>
          )}
        </div>

        <button
          onClick={onKillSwitch}
          className="px-2.5 py-1 rounded bg-rose-600 hover:bg-rose-700 text-white font-bold text-[10px] tracking-wider flex items-center gap-1 transition-all shadow-xs active:scale-95 border border-rose-700"
          title="Emergency Stop: Liquidates all open positions and pauses the engine"
        >
          <ShieldAlert size={12} />
          <span className="hidden sm:inline">KILL SWITCH</span>
        </button>
      </div>
    </header>
  );
}
