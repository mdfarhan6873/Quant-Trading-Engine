"use client";

import React from "react";
import { Check, X, Minus, ShieldCheck, Crosshair, FlaskConical } from "lucide-react";
import { MarketStateData, Position } from "@/types/market";
import { Badge, Card, ExpandableText, KV, StatusDot, cx } from "@/components/ui/primitives";
import { fmt, fmtSigned, humanize, isNum } from "@/utils/format";
import { PLAYBOOK_NAME, StepState, isValidatedPosition, marketPhaseTone, orbStatusMeta, orbStepStates } from "@/utils/playbook";

const STEPS = [
  { title: "Opening range", hint: "High and low of 09:15–09:30" },
  { title: "Narrow filter", hint: "Width ≤ 40th percentile of the last 20 sessions" },
  { title: "Breakout", hint: "First 1-minute close beyond the range, by 14:44" },
];
const AUTO_EXIT_STEP = { title: "Managed exit", hint: "Index stop at the far side, or 15:10" };

function StepIcon({ state, index }: { state: StepState; index: number }) {
  const base = "relative flex size-6 shrink-0 items-center justify-center rounded-full ring-1";
  if (state === "done")
    return (
      <span className={cx(base, "bg-up/15 text-up ring-up/30")}>
        <Check size={13} strokeWidth={2.75} />
      </span>
    );
  if (state === "failed")
    return (
      <span className={cx(base, "bg-down/10 text-down ring-down/30")}>
        <X size={13} strokeWidth={2.75} />
      </span>
    );
  if (state === "active")
    return (
      <span className={cx(base, "bg-accent/15 text-accent ring-accent/40")}>
        <span className="absolute inset-0 animate-ping rounded-full bg-accent/20" />
        <span className="num text-[11px] font-semibold">{index + 1}</span>
      </span>
    );
  if (state === "skipped")
    return (
      <span className={cx(base, "bg-surface-2 text-faint ring-line")}>
        <Minus size={12} />
      </span>
    );
  return (
    <span className={cx(base, "bg-surface-2 text-muted ring-line-strong")}>
      <span className="num text-[11px] font-medium">{index + 1}</span>
    </span>
  );
}

interface PlaybookPanelProps {
  marketState?: MarketStateData | null;
  positions?: Record<string, Position> | null;
}

export function PlaybookPanel({ marketState, positions }: PlaybookPanelProps) {
  const orb = marketState?.indices?.NIFTY50?.orb_trend_day;
  const spot = marketState?.indices?.NIFTY50?.ltp ?? 0;
  const ai = marketState?.ai_trading;
  const aiTrades = Boolean(ai?.enabled);
  const orbAuto = Boolean(ai?.orb_auto_execute);
  const fastTrack = Boolean(ai?.quant_fasttrack_enabled);
  const minRR = ai?.min_pretrade_rr ?? 1.4;
  const aiMinConf = ai?.min_entry_confidence ?? 90;
  const qNifty = marketState?.quant_signal;
  const qBank = marketState?.quant_signal_banknifty;
  const qi = marketState?.quant_intel;
  const meta = orbStatusMeta(orb, orbAuto);
  const steps = [...STEPS, orbAuto ? AUTO_EXIT_STEP : { title: "AI decision", hint: `Trades only if the AI confirms at ${aiMinConf}%+` }];
  const orbPosition = Object.values(positions || {}).find(
    (p) => isValidatedPosition(p) && Math.abs(p.net_qty ?? p.qty ?? 0) > 0,
  );
  const states = orbStepStates(orb, Boolean(orbPosition));

  const width = orb?.or_width;
  const threshold = orb?.width_threshold ?? null;
  const hasGauge = isNum(width) && isNum(threshold) && threshold > 0;
  const scaleMax = hasGauge ? threshold * 1.6 : 1;
  const fillPct = hasGauge ? Math.min(100, (width / scaleMax) * 100) : 0;
  const thresholdPct = hasGauge ? (threshold / scaleMax) * 100 : 0;
  const narrow = orb?.narrow ?? (hasGauge ? width <= threshold : undefined);

  const orHigh = orb?.or_high;
  const orLow = orb?.or_low;
  const spotLive = spot > 0;
  const spotVsRange =
    spotLive && isNum(orHigh) && isNum(orLow)
      ? spot > orHigh
        ? { text: `${fmt(spot - orHigh, 1)} pts above the range`, tone: "up" as const }
        : spot < orLow
          ? { text: `${fmt(orLow - spot, 1)} pts below the range`, tone: "down" as const }
          : { text: "inside the range", tone: "neutral" as const }
      : null;
  const side = orb?.side;
  const stopDist = spotLive && isNum(orb?.index_stop) ? spot - orb.index_stop : null;

  const aiRule = `${ai?.max_lots ?? 1} lot, min ${minRR.toFixed(1)}:1 R:R, +2.8 ATR Index BE, Spot Chandelier & %-scaled Theta Protection`;
  const policyLines = orbAuto
    ? [
        aiTrades ? "This playbook places orders at most once per session." : "Only this playbook places orders, at most once per session.",
        aiTrades
          ? `The AI & Quant Fast-Track (${fastTrack ? "ON" : "OFF"}) trade at ${aiMinConf}%+ confidence: ${aiRule}.`
          : "AI and every other setup are logged as advisory. They never trade on their own.",
        ...(aiTrades ? ["One position at a time, so an open AI trade can make this playbook skip its breakout."] : []),
        "Paper and live follow the same rules (Long Deep ITM only while OPTION_SELLING_ENABLED=false).",
      ]
    : [
        aiTrades
          ? `Entries execute at ${aiMinConf}%+ confidence via AI or Quant Fast-Track (${fastTrack ? "ON" : "OFF"}): ${aiRule}.`
          : "AI trading is off, so no trades are placed.",
        "Active 4-State Playbooks: Trend Pullback to Value, VWAP Acceptance Trend Drive, Consolidation Box Breakout, Squeeze Writer Unwind & Failed Auction Reversal.",
        ...(aiTrades && ai?.ai_exit_enabled && (ai?.hold_min_confidence ?? 0) > 0
          ? [`Non-structural trades exit on Theta Protection (>15m flat / >20m bleed) or when AI HOLD drops below ${ai?.hold_min_confidence}%.`]
          : aiTrades && !ai?.ai_exit_enabled
            ? ["All exits are managed deterministically by the server 1s risk engine (Hard SL, BE Cost-Lock, Dynamic TSL/TP & Spot Chandelier; AI exits disabled)."]
            : []),
        "Paper and live follow the same rules (Long Deep ITM only while OPTION_SELLING_ENABLED=false).",
      ];

  return (
    <div className="grid gap-3 @3xl:grid-cols-[minmax(0,1.55fr)_minmax(0,1fr)]">
      <Card className="p-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0">
            <div className="flex items-center gap-2">
              <Crosshair size={15} className="text-accent" />
              <h3 className="text-[14px] font-semibold text-fg">{PLAYBOOK_NAME}</h3>
              <Badge tone="accent">{orbAuto ? "Auto-executes" : "AI confirms"}</Badge>
              {orbPosition && (
                <Badge tone="up" dot>
                  In position
                </Badge>
              )}
            </div>
            <p className="mt-1 text-[12px] text-muted">
              {orbAuto
                ? `NIFTY options, 2 strikes in the money, 1 lot.${aiTrades ? "" : " The only setup allowed to place orders."}`
                : "A breakout signal the AI reads. It never trades by itself."}
            </p>
          </div>
          <div className="flex items-center gap-2 rounded-lg border border-line bg-surface-2 px-2.5 py-1.5">
            <StatusDot tone={meta.tone} pulse={meta.pulse} />
            <span className="text-[12px] font-semibold text-fg">{meta.label}</span>
          </div>
        </div>

        <p className="mt-2 text-[12px] leading-relaxed text-fg-2">{meta.detail}</p>

        <ol className="mt-4 grid grid-cols-2 gap-x-3 gap-y-4 @xl:grid-cols-4">
          {steps.map((step, i) => {
            const st = states[i];
            return (
              <li key={step.title} className="min-w-0">
                <div className="flex items-center gap-2">
                  <StepIcon state={st} index={i} />
                  {i < steps.length - 1 && (
                    <span className={cx("hidden h-px flex-1 md:block", st === "done" ? "bg-up/40" : "bg-line-strong")} />
                  )}
                </div>
                <div className={cx("mt-2 text-[12px] font-semibold", st === "pending" || st === "skipped" ? "text-muted" : "text-fg")}>
                  {step.title}
                </div>
                <div className="mt-0.5 text-[11px] leading-snug text-muted">{step.hint}</div>
              </li>
            );
          })}
        </ol>

        <div className="mt-5 rounded-lg border border-line bg-surface-2 p-3">
          {hasGauge ? (
            <>
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <span className="text-[12px] text-muted">Opening-range width</span>
                <span className="num text-[12px] text-fg">
                  <span className="font-semibold">{fmt(width, 1)} pts</span>
                  <span className="text-muted"> vs {fmt(threshold, 1)} threshold</span>
                </span>
              </div>
              <div className="relative mt-2.5 h-2 rounded-full bg-surface-3">
                <div
                  className={cx("absolute inset-y-0 left-0 rounded-full transition-[width] duration-500", narrow ? "bg-up" : "bg-warn")}
                  style={{ width: `${fillPct}%` }}
                />
                <div
                  className="absolute -bottom-1 -top-1 w-0.5 rounded-full bg-fg-2"
                  style={{ left: `calc(${thresholdPct}% - 1px)` }}
                  title="Narrow threshold (40th percentile)"
                />
              </div>
              <div className="mt-1.5 flex justify-between text-[10.5px] text-muted">
                <span>Narrow: trade the breakout</span>
                <span>Wide: stand aside</span>
              </div>
            </>
          ) : (
            <div className="text-[12px] text-muted">
              {orb?.status === "INSUFFICIENT_HISTORY"
                ? `Building width history (${orb.history_sessions ?? 0} of 10 sessions).`
                : "The width check runs once the 09:15–09:30 range is complete."}
            </div>
          )}
        </div>
      </Card>

      <div className="flex min-w-0 flex-col gap-3">
        <Card className="p-4">
          <div className="mb-1 flex items-center justify-between">
            <span className="caps text-muted">Levels</span>
            {spotVsRange && (
              <span className="text-[11px] text-muted">
                Spot <span className="num text-fg">{fmt(spot, 2)}</span>{" "}
                <span className={spotVsRange.tone === "up" ? "text-up" : spotVsRange.tone === "down" ? "text-down" : "text-fg-2"}>
                  {spotVsRange.text}
                </span>
              </span>
            )}
          </div>
          <div className="divide-y divide-line">
            <KV label="Opening-range high" value={fmt(orHigh, 2)} hint={spotLive && isNum(orHigh) ? fmtSigned(spot - orHigh, 1) : undefined} />
            <KV label="Opening-range low" value={fmt(orLow, 2)} hint={spotLive && isNum(orLow) ? fmtSigned(spot - orLow, 1) : undefined} />
            <KV
              label="Breakout"
              value={side ? `${side} · ${orb?.breakout_time ?? "—"}` : "—"}
              tone={side === "PUT" ? "down" : side === "CALL" ? "up" : undefined}
              hint={isNum(orb?.breakout_close) ? `close ${fmt(orb.breakout_close, 2)}` : undefined}
            />
            {orbAuto && (
              <>
                <KV
                  label="Index stop"
                  value={fmt(orb?.index_stop, 2)}
                  hint={isNum(stopDist) ? `${fmtSigned(stopDist, 1)} from spot` : undefined}
                />
                <KV label="Time exit" value={`${orb?.time_exit || "15:10"} IST`} />
                <KV label="Disaster stop" value="−55% premium" hint="broker SL" />
              </>
            )}
          </div>
        </Card>

        <Card className="p-4">
          <div className="flex items-center gap-2">
            <ShieldCheck size={15} className="text-up" />
            <span className="text-[12.5px] font-semibold text-fg">Execution policy</span>
          </div>
          <ul className="mt-2 space-y-1.5 text-[12px] leading-relaxed text-fg-2">
            {policyLines.map((line) => (
              <li key={line}>{line}</li>
            ))}
          </ul>
          <div className="mt-3 flex items-start gap-2 rounded-md border border-line bg-surface-2 px-2.5 py-2 text-[11px] leading-relaxed text-muted">
            <FlaskConical size={13} className="mt-0.5 shrink-0" />
            <span>
              Backtest Jan 2022 – Mar 2026: <span className="num text-fg-2">521</span> trades, profit factor{" "}
              <span className="num text-fg-2">1.32</span>, win rate <span className="num text-fg-2">42%</span>. Winners are
              larger than losers, so judge it by profit factor rather than win rate.
              {!orbAuto && " That result is for the fully automatic version with fixed exits; AI confirmation and AI exits are not backtested."}
            </span>
          </div>
        </Card>

        {(qNifty || qBank) && (
          <Card className="p-4">
            <div className="mb-2 flex items-center justify-between gap-2">
              <span className="caps text-muted">Super-Quant 4-State Live Signals</span>
              {qi?.oi_unwind_signal && qi.oi_unwind_signal !== "NONE" && (
                <Badge tone="accent">{humanize(qi.oi_unwind_signal)}</Badge>
              )}
            </div>
            <div className="space-y-2">
              {[
                { label: "NIFTY 50", sig: qNifty },
                { label: "BANK NIFTY", sig: qBank },
              ].map(({ label, sig }) =>
                sig ? (
                  <div key={label} className="rounded-md border border-line bg-surface-2 p-2.5 text-[11.5px]">
                    <div className="flex flex-wrap items-center justify-between gap-1.5">
                      <span className="font-semibold text-fg">{label}</span>
                      <div className="flex flex-wrap items-center gap-1">
                        {sig.market_phase && <Badge tone={marketPhaseTone(sig.market_phase)}>{humanize(sig.market_phase)}</Badge>}
                        {sig.recommended_action && sig.recommended_action !== "OBSERVE" && (
                          <Badge tone={sig.recommended_action.includes("CALL") ? "up" : "down"}>
                            {humanize(sig.recommended_action)} · {sig.signal_confidence ?? 0}%
                          </Badge>
                        )}
                      </div>
                    </div>
                    <div className="mt-1 flex flex-wrap items-center justify-between gap-2 text-[11px] text-fg-2">
                      <span>{humanize(sig.playbook || "NO_EDGE_WAIT")}</span>
                      {isNum(sig.suggested_index_stop) && sig.suggested_index_stop > 0 && (
                        <span className="num text-muted">idx stop {fmt(sig.suggested_index_stop, 1)}</span>
                      )}
                    </div>
                    {sig.evidence && sig.evidence.length > 0 && (
                      <ExpandableText
                        text={sig.evidence.join(" · ")}
                        lines={1}
                        minChars={48}
                        className="mt-1 text-[10.5px] text-muted"
                      />
                    )}
                  </div>
                ) : null,
              )}
            </div>
          </Card>
        )}
      </div>
    </div>
  );
}
