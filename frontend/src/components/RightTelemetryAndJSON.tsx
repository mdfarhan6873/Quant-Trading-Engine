"use client";

import React, { useState, useMemo } from "react";
import { Braces, HeartPulse, Copy, Check, Search, Download, ChevronDown, ChevronUp } from "lucide-react";
import { MarketStateData, LLMDecisionContract } from "@/types/market";
import { evaluate32DimensionsHealth } from "@/utils/healthEvaluator";
import { IconButton, Segmented, StatusDot, TabButton, Tone, cx } from "@/components/ui/primitives";

interface RightTelemetryAndJSONProps {
  marketState?: MarketStateData | null;
  lastDecision?: LLMDecisionContract | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string; lots?: number; qty?: number };
}

export function RightTelemetryAndJSON({ marketState, lastDecision, lastSignal }: RightTelemetryAndJSONProps) {
  const [mainTab, setMainTab] = useState<"health" | "json">("health");
  const [jsonMode, setJsonMode] = useState<"input" | "output">("input");
  const [copied, setCopied] = useState(false);
  const [jsonSearch, setJsonSearch] = useState("");
  const [healthFilter, setHealthFilter] = useState<"ALL" | "OK" | "WARNING" | "FAIL">("ALL");
  const [expandedDimId, setExpandedDimId] = useState<number | null>(null);

  const dimensionsHealth = useMemo(() => {
    return evaluate32DimensionsHealth(marketState);
  }, [marketState]);

  const healthyCount = dimensionsHealth.filter((d) => d.status === "OK").length;
  const warningCount = dimensionsHealth.filter((d) => d.status === "WARNING").length;
  const failCount = dimensionsHealth.filter((d) => d.status === "FAIL").length;
  const healthPct = Math.round((healthyCount / 32) * 100);

  const filteredDimensions = dimensionsHealth.filter((d) => {
    if (healthFilter !== "ALL" && d.status !== healthFilter) return false;
    return true;
  });

  // Never fabricate fake ENTER_CALL JSON; display real lastDecision or clean telemetry status
  const outputJson = useMemo(() => {
    if (lastDecision && Object.keys(lastDecision).length > 0) {
      return lastDecision;
    }
    return {
      status: "AWAITING_DECISION",
      action: lastSignal?.action || "OBSERVE",
      confidence: lastSignal?.confidence || 0,
      reason: marketState?.data_sources?.llm_status?.action_required || lastSignal?.reason || "Waiting for next 60s LLM audit cycle.",
      llm_status: marketState?.data_sources?.llm_status || null,
    };
  }, [lastDecision, lastSignal, marketState]);

  const rawJsonString = useMemo(() => {
    const target = jsonMode === "input" ? marketState || {} : outputJson;
    return JSON.stringify(target, null, 2);
  }, [jsonMode, marketState, outputJson]);

  const handleCopy = () => {
    navigator.clipboard.writeText(rawJsonString);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  const handleDownload = () => {
    const blob = new Blob([rawJsonString], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${jsonMode === "input" ? "market_state_input" : "llm_decision_output"}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const healthTone: Tone = healthPct >= 90 ? "up" : healthPct >= 70 ? "warn" : "down";

  return (
    <aside className="flex h-full w-full select-none flex-col overflow-hidden">
      <div className="flex h-10 shrink-0 items-center justify-between border-b border-line pl-1 pr-2">
        <div className="flex items-center">
          <TabButton
            active={mainTab === "health"}
            onClick={() => setMainTab("health")}
            icon={<HeartPulse size={13} />}
            count={`${healthyCount}/32`}
            countTone={healthTone}
          >
            Data health
          </TabButton>
          <TabButton active={mainTab === "json"} onClick={() => setMainTab("json")} icon={<Braces size={13} />}>
            Raw JSON
          </TabButton>
        </div>
        {mainTab === "json" && (
          <div className="flex items-center">
            <IconButton title="Copy JSON" onClick={handleCopy}>
              {copied ? <Check size={14} className="text-up" /> : <Copy size={14} />}
            </IconButton>
            <IconButton title="Download JSON" onClick={handleDownload}>
              <Download size={14} />
            </IconButton>
          </div>
        )}
      </div>

      {mainTab === "json" && (
        <div className="flex flex-1 flex-col overflow-hidden">
          <div className="flex items-center justify-between gap-2 border-b border-line px-3 py-2">
            <Segmented
              size="xs"
              value={jsonMode}
              onChange={setJsonMode}
              options={[
                { value: "input", label: "Market state (input)" },
                { value: "output", label: "AI decision (output)" },
              ]}
            />
            <span className="num text-[10.5px] text-muted">{(rawJsonString.length / 1024).toFixed(1)} KB</span>
          </div>

          <div className="flex items-center gap-2 border-b border-line px-3 py-1.5">
            <Search size={12} className="text-faint" />
            <input
              type="text"
              value={jsonSearch}
              onChange={(e) => setJsonSearch(e.target.value)}
              placeholder="Highlight keys or values…"
              className="h-6 w-full bg-transparent text-[11.5px] text-fg outline-none placeholder:text-faint"
            />
          </div>

          <div className="num flex-1 select-text overflow-auto bg-surface py-2 text-[11px] leading-[1.6] text-fg-2">
            <pre className="whitespace-pre-wrap break-all">
              {rawJsonString.split("\n").map((line, idx) => {
                const isMatch = jsonSearch && line.toLowerCase().includes(jsonSearch.toLowerCase());
                return (
                  <div key={idx} className={cx("flex items-start gap-3 px-2 hover:bg-surface-3/60", isMatch && "bg-warn/15")}>
                    <span className="w-8 shrink-0 select-none text-right text-[10px] text-faint">{idx + 1}</span>
                    <span className="flex-1">
                      {line.includes('"') && !line.includes('":') ? (
                        <span className="text-up">{line}</span>
                      ) : line.includes('":') ? (
                        <>
                          <span className="text-info">{line.split('":')[0]}&quot;</span>:
                          <span className="text-warn">{line.split('":')[1]}</span>
                        </>
                      ) : (
                        line
                      )}
                    </span>
                  </div>
                );
              })}
            </pre>
          </div>
        </div>
      )}

      {mainTab === "health" && (
        <div className="flex flex-1 flex-col overflow-hidden">
          <div className="space-y-3 border-b border-line p-3">
            <div className="flex items-end justify-between">
              <div>
                <div className="text-[11px] text-muted">Data ingestion integrity</div>
                <div className="mt-0.5 flex items-baseline gap-2">
                  <span className={cx("num text-[24px] font-semibold leading-none", healthTone === "up" ? "text-up" : healthTone === "warn" ? "text-warn" : "text-down")}>
                    {healthPct}%
                  </span>
                  <span className="text-[11.5px] text-muted">healthy</span>
                </div>
              </div>
              <div className="num text-right text-[11px] text-muted">
                <div>
                  <span className="text-up">{healthyCount}</span> ok · <span className="text-warn">{warningCount}</span> warn ·{" "}
                  <span className="text-down">{failCount}</span> fail
                </div>
              </div>
            </div>

            <div className="flex h-1.5 w-full gap-0.5 overflow-hidden rounded-full bg-surface-3">
              <div style={{ width: `${(healthyCount / 32) * 100}%` }} className="rounded-full bg-up transition-all duration-500" />
              <div style={{ width: `${(warningCount / 32) * 100}%` }} className="rounded-full bg-warn transition-all duration-500" />
              <div style={{ width: `${(failCount / 32) * 100}%` }} className="rounded-full bg-down transition-all duration-500" />
            </div>

            <Segmented
              size="xs"
              value={healthFilter}
              onChange={setHealthFilter}
              options={[
                { value: "ALL", label: "All 32" },
                { value: "OK", label: `OK ${healthyCount}` },
                { value: "WARNING", label: `Warn ${warningCount}` },
                { value: "FAIL", label: `Fail ${failCount}` },
              ]}
            />
          </div>

          <div className="flex-1 divide-y divide-line overflow-y-auto">
            {filteredDimensions.map((dim) => {
              const tone: Tone = dim.status === "OK" ? "up" : dim.status === "WARNING" ? "warn" : "down";
              const isOpen = expandedDimId === dim.id;
              return (
                <div
                  key={dim.id}
                  onClick={() => setExpandedDimId(isOpen ? null : dim.id)}
                  className="cursor-pointer px-3 py-2 transition-colors hover:bg-surface-3/65"
                  title="Click to expand full diagnostic value & message"
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-2">
                      <StatusDot tone={tone} />
                      <span className="num shrink-0 text-[10.5px] text-faint">{dim.id < 10 ? `0${dim.id}` : dim.id}</span>
                      <span className={cx("text-[12px] font-medium text-fg", !isOpen && "truncate")} title={dim.name}>
                        {dim.name}
                      </span>
                    </div>
                    <div className="flex max-w-[60%] shrink-0 items-center gap-1.5">
                      <span
                        className={cx(
                          "num text-right text-[11.5px] text-fg-2",
                          isOpen ? "break-words whitespace-normal" : "truncate",
                        )}
                        title={dim.valueFormatted}
                      >
                        {dim.valueFormatted}
                      </span>
                      <span className="inline-flex size-4 shrink-0 items-center justify-center rounded border border-line bg-surface text-faint">
                        {isOpen ? <ChevronUp size={10} /> : <ChevronDown size={10} />}
                      </span>
                    </div>
                  </div>
                  <div className="mt-0.5 flex items-start justify-between gap-2 pl-[30px] text-[10.5px] text-muted">
                    <span className={cx("select-text", isOpen ? "whitespace-pre-wrap break-words leading-relaxed" : "truncate")}>
                      {dim.message}
                    </span>
                    <span className="num shrink-0 text-faint">
                      {dim.latencyMs}ms · {dim.source}
                    </span>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </aside>
  );
}
