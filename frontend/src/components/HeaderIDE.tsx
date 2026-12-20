"use client";

import React, { useState } from "react";
import Link from "next/link";
import { ShieldAlert, Pencil, Check, X, Sun, Moon, ChartColumn, Bot, Crosshair } from "lucide-react";
import { MarketStateData, LLMDecisionContract, ExecutionStateSummary } from "@/types/market";
import type { ThemeName } from "@/hooks/useTheme";
import { Badge, IconButton, Segmented, StatusDot, Tone, cx } from "@/components/ui/primitives";
import { fmt, fmtInr, fmtInrSigned, fmtPct, fmtSigned, humanize, isNum } from "@/utils/format";
import { marketPhaseTone, orbStatusMeta } from "@/utils/playbook";

interface HeaderIDEProps {
  connected: boolean;
  marketState?: MarketStateData | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string };
  lastDecision?: LLMDecisionContract | null;
  tradingMode?: string;
  paperFunds: number;
  executionState?: ExecutionStateSummary | null;
  theme: ThemeName;
  onToggleTheme: () => void;
  onUpdateFunds: (newFunds: number) => Promise<void>;
  onToggleMode: (currentMode?: string) => Promise<void>;
  onKillSwitch: () => Promise<void>;
}

function Ticker({
  label,
  value,
  change,
  changePct,
  invert = false,
}: {
  label: string;
  value?: number;
  change?: number;
  changePct?: number;
  invert?: boolean;
}) {
  const live = isNum(value) && value > 0;
  const good = isNum(change) ? (invert ? change <= 0 : change >= 0) : null;
  return (
    <div
      className="flex flex-col justify-center gap-1 border-l border-line px-3.5 leading-none first:border-l-0"
      title={live && isNum(changePct) ? `${label} ${fmtPct(changePct)} today` : undefined}
    >
      <span className="text-[10px] font-medium tracking-wide text-muted">{label}</span>
      <div className="flex items-baseline gap-1.5">
        <span className="num text-[13px] font-semibold text-fg">{live ? fmt(value, 2) : "—"}</span>
        {live && isNum(change) && (
          <span className={cx("num text-[11px] font-medium", good ? "text-up" : "text-down")}>
            {fmtSigned(change, 2)}
            {isNum(changePct) && <span className="ml-1 hidden opacity-80 2xl:inline">{fmtPct(changePct)}</span>}
          </span>
        )}
      </div>
    </div>
  );
}

export function HeaderIDE({
  connected,
  marketState,
  lastSignal,
  lastDecision,
  tradingMode = "PAPER",
  paperFunds,
  executionState,
  theme,
  onToggleTheme,
  onUpdateFunds,
  onToggleMode,
  onKillSwitch,
}: HeaderIDEProps) {
  const [isEditingFunds, setIsEditingFunds] = useState(false);
  const [fundValue, setFundValue] = useState(paperFunds.toString());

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
  const orb = nifty?.orb_trend_day;
  const orbAuto = Boolean(marketState?.ai_trading?.orb_auto_execute);
  const orbMeta = orbStatusMeta(orb, orbAuto);
  const aiTrades = Boolean(marketState?.ai_trading?.enabled);
  const aiMinConf = marketState?.ai_trading?.min_entry_confidence ?? 90;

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
  const confidence =
    action === "MARKET_CLOSED" || action === "ANALYSIS" ? dirConfidence : lastDecision?.confidence || lastSignal?.confidence || 0;
  const isMarketOpen = marketState?.is_market_open ?? false;
  const marketSession =
    marketState?.session_context?.market_session || marketState?.market_session || (isMarketOpen ? "LIVE" : "CLOSED");
  const newEntriesAllowed =
    marketState?.session_context?.new_entries_allowed ?? marketState?.new_entries_allowed ?? isMarketOpen;

  const sessionLabel = isMarketOpen
    ? marketSession === "CLOSING_WINDOW"
      ? "Closing window"
      : marketSession === "SQUARE_OFF_ONLY"
        ? "Square-off only"
        : marketSession === "OPENING_DISCOVERY"
          ? "Opening discovery"
          : "Market open"
    : marketSession === "WEEKEND"
      ? "Closed · weekend"
      : marketSession === "EXCHANGE_HOLIDAY"
        ? "Closed · holiday"
        : marketSession === "PRE_OPEN" || marketSession === "PRE_MARKET"
          ? "Pre-open"
          : "Market closed";
  const sessionTone: Tone = isMarketOpen ? (newEntriesAllowed ? "up" : "warn") : "neutral";

  const aiTone: Tone =
    action.includes("CALL") || action.includes("BUY")
      ? "up"
      : action.includes("PUT") || action.includes("SELL")
        ? "down"
        : action === "HOLD"
          ? "warn"
          : "neutral";
  const aiConfidenceLabel =
    confidence > 0
      ? action === "MARKET_CLOSED" || action === "ANALYSIS"
        ? `${confidence}% bias`
        : entryConfidence !== confidence
          ? `${dirConfidence}% dir · ${entryConfidence}% entry`
          : `${confidence}%`
      : "";

  const pnlToday = executionState?.realized_pnl_today;
  const remHeadroom = executionState?.remaining_daily_loss_headroom;
  const maxDailyLoss = executionState?.max_daily_loss;
  const consecLosses = executionState?.consecutive_losses ?? 0;
  const maxConsecLosses = executionState?.max_consecutive_losses ?? 3;
  const qPhase = marketState?.quant_signal?.market_phase;
  const qPlaybook = marketState?.quant_signal?.playbook;
  const showPnl =
    execMatchesMode &&
    isNum(pnlToday) &&
    (pnlToday !== 0 || (executionState?.trades_executed_today ?? 0) > 0);

  return (
    <header className="flex h-14 shrink-0 select-none items-center justify-between gap-3 border-b border-line bg-surface px-3">
      {/* Brand + market */}
      <div className="flex min-w-0 items-center gap-3">
        <div className="flex items-center gap-2.5 pr-1">
          <div className="relative flex size-10 shrink-0 items-center justify-center overflow-hidden rounded-full border border-line bg-white p-0.5 shadow-xs">
            <img
              src="/jini-logo.png"
              alt="JINI Quant Terminal"
              className="size-full rounded-full object-contain"
            />
          </div>
          <div className="hidden flex-col leading-none sm:flex">
            <span className="text-[13.5px] font-bold tracking-tight text-fg">JINI</span>
            <span className="mt-0.5 text-[10px] font-medium text-muted">Quant Terminal</span>
          </div>
        </div>

        <div className="hidden h-9 items-center rounded-lg border border-line bg-surface-2 py-1 lg:flex">
          <Ticker label="NIFTY 50" value={nifty?.ltp} change={nifty?.day_change} changePct={nifty?.day_change_pct} />
          <Ticker label="BANK NIFTY" value={bank?.ltp} change={bank?.day_change} changePct={bank?.day_change_pct} />
          <Ticker label="INDIA VIX" value={vix?.ltp} change={vix?.delta_vix} invert />
        </div>

        <div
          className="hidden items-center gap-1.5 rounded-full border border-line bg-surface-2 px-2 py-1 md:flex min-[1360px]:px-2.5"
          title={marketState?.session_context?.session_note || sessionLabel}
        >
          <StatusDot tone={sessionTone} pulse={isMarketOpen} />
          <span className="hidden whitespace-nowrap text-[11px] font-medium text-fg-2 min-[1360px]:inline">{sessionLabel}</span>
        </div>
      </div>

      {/* Engine state */}
      <div className="hidden min-w-0 items-center gap-2 xl:flex">
        <div
          className="flex items-center gap-2 rounded-lg border border-line bg-surface-2 py-1 pl-2 pr-2.5"
          title={`${orbAuto ? "Validated playbook (auto-executes)" : "Breakout signal for the AI"}: ${orbMeta.detail}`}
        >
          <Crosshair size={14} className="text-muted" />
          <div className="flex flex-col leading-none">
            <span className="text-[9.5px] font-medium uppercase tracking-wider text-faint">
              Narrow ORB · {orbAuto ? "auto" : "signal"}
            </span>
            <span className="mt-1 flex items-center gap-1.5 whitespace-nowrap text-[11.5px] font-semibold text-fg">
              <StatusDot tone={orbMeta.tone} pulse={orbMeta.pulse} />
              {orbMeta.label}
            </span>
          </div>
        </div>

        <div
          className="hidden items-center gap-2 rounded-lg border border-line bg-surface-2 py-1 pl-2 pr-2.5 min-[1680px]:flex"
          title={
            lastDecision?.reason ||
            (aiTrades
              ? `AI places trades only at ${aiMinConf}%+ entry confidence`
              : "LLM view: advisory only, never places trades on its own")
          }
        >
          <Bot size={14} className="text-muted" />
          <div className="flex flex-col leading-none">
            <span className="text-[9.5px] font-medium uppercase tracking-wider text-faint">
              {aiTrades ? `AI · trades ${aiMinConf}%+` : "AI view · advisory"}
            </span>
            <span className="mt-1 flex items-center gap-1.5 whitespace-nowrap text-[11.5px] font-semibold text-fg">
              <StatusDot tone={aiTone} />
              {humanize(action)}
              {aiConfidenceLabel && <span className="num font-medium text-muted">{aiConfidenceLabel}</span>}
            </span>
          </div>
        </div>

        {qPhase && (
          <div
            className="hidden items-center gap-2 rounded-lg border border-line bg-surface-2 py-1 pl-2 pr-2.5 min-[1820px]:flex"
            title={`4-State Quant Brain: ${humanize(qPhase)} · Playbook ${humanize(qPlaybook || "NO_EDGE_WAIT")}`}
          >
            <div className="flex flex-col leading-none">
              <span className="text-[9.5px] font-medium uppercase tracking-wider text-faint">4-State · NIFTY</span>
              <span className="mt-1 flex items-center gap-1.5 whitespace-nowrap text-[11.5px] font-semibold text-fg">
                <StatusDot tone={marketPhaseTone(qPhase)} />
                {humanize(qPhase)}
              </span>
            </div>
          </div>
        )}
      </div>

      {/* Account + controls */}
      <div className="flex shrink-0 items-center gap-2">
        <div className="hidden h-9 items-center gap-3 rounded-lg border border-line bg-surface-2 px-2.5 sm:flex">
          <div className="flex flex-col leading-none">
            <span className="text-[9.5px] font-medium uppercase tracking-wider text-faint">
              {isLiveMode ? "Live margin" : "Paper capital"}
            </span>
            {!isLiveMode && isEditingFunds ? (
              <div className="mt-0.5 flex items-center gap-1">
                <input
                  type="number"
                  value={fundValue}
                  autoFocus
                  onChange={(e) => setFundValue(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") void handleSaveFunds();
                    if (e.key === "Escape") setIsEditingFunds(false);
                  }}
                  className="num h-5 w-24 rounded border border-accent/60 bg-surface px-1 text-[12px] text-fg outline-none"
                />
                <button onClick={handleSaveFunds} className="text-up hover:opacity-80" title="Save">
                  <Check size={13} />
                </button>
                <button onClick={() => setIsEditingFunds(false)} className="text-muted hover:text-fg" title="Cancel">
                  <X size={13} />
                </button>
              </div>
            ) : (
              <div className="mt-1 flex items-center gap-1.5">
                <span className="num text-[13px] font-semibold text-fg">
                  ₹{displayFunds.toLocaleString("en-IN", { minimumFractionDigits: 0, maximumFractionDigits: 2 })}
                </span>
                {!isLiveMode && (
                  <button
                    onClick={() => {
                      setFundValue(paperFunds.toString());
                      setIsEditingFunds(true);
                    }}
                    className="text-faint transition-colors hover:text-fg"
                    title="Edit paper capital"
                  >
                    <Pencil size={11} />
                  </button>
                )}
              </div>
            )}
          </div>
          {showPnl && (
            <div
              className="flex flex-col border-l border-line pl-3 leading-none"
              title={`Today's realized ${tradingMode} P&L (${executionState?.trades_executed_today ?? 0}/${executionState?.max_daily_trades ?? 5} trades · Losses ${consecLosses}/${maxConsecLosses}${isNum(remHeadroom) && isNum(maxDailyLoss) ? ` · Daily headroom ${fmtInr(remHeadroom, 0)}/${fmtInr(maxDailyLoss, 0)}` : ""})`}
            >
              <span className="text-[9.5px] font-medium uppercase tracking-wider text-faint">Today</span>
              <span className={cx("num mt-1 text-[13px] font-semibold", (pnlToday ?? 0) >= 0 ? "text-up" : "text-down")}>
                {fmtInrSigned(pnlToday, 0)}
              </span>
            </div>
          )}
        </div>

        <Segmented
          value={isLiveMode ? "LIVE" : "PAPER"}
          onChange={(next) => {
            if (next !== (isLiveMode ? "LIVE" : "PAPER")) void onToggleMode(tradingMode);
          }}
          options={[
            { value: "PAPER", label: "Paper", title: "Simulated paper execution" },
            {
              value: "LIVE",
              label: (
                <>
                  {isLiveMode && <StatusDot tone="down" pulse />}
                  Live
                </>
              ),
              title: "Real broker execution (Groww)",
            },
          ]}
        />

        <Badge
          tone={connected ? "up" : "down"}
          dot
          pulse={!connected}
          title={connected ? "Engine stream connected" : "Engine stream disconnected"}
          className="hidden h-6 md:inline-flex"
        >
          {connected ? "Live" : "Offline"}
        </Badge>

        <div className="flex items-center">
          <IconButton title={theme === "dark" ? "Switch to light theme" : "Switch to dark theme"} onClick={onToggleTheme}>
            {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
          </IconButton>
          <Link
            href="/analysis"
            title="Analytics & diagnostics"
            aria-label="Analytics & diagnostics"
            className="inline-flex size-7 items-center justify-center rounded-md text-muted transition-colors hover:bg-surface-3 hover:text-fg"
          >
            <ChartColumn size={15} />
          </Link>
        </div>

        <button
          onClick={onKillSwitch}
          className="inline-flex h-8 items-center gap-1.5 rounded-md bg-down px-3 text-[12px] font-semibold text-white shadow-sm transition-[filter,transform] hover:brightness-110 active:scale-[0.97]"
          title="Emergency stop: liquidates all open positions and pauses the engine"
        >
          <ShieldAlert size={14} />
          <span className="hidden sm:inline">Kill switch</span>
        </button>
      </div>
    </header>
  );
}
