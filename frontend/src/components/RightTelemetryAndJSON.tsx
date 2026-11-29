"use client";

import React, { useState, useMemo } from "react";
import { FileCode, Activity, Copy, Check, Search, Download } from "lucide-react";
import { MarketStateData, LLMDecisionContract } from "@/types/market";
import { evaluate32DimensionsHealth } from "@/utils/healthEvaluator";

interface RightTelemetryAndJSONProps {
  marketState?: MarketStateData | null;
  lastDecision?: LLMDecisionContract | null;
  lastSignal?: { action?: string; symbol?: string; confidence?: number; reason?: string; lots?: number; qty?: number };
}

export function RightTelemetryAndJSON({
  marketState,
  lastDecision,
  lastSignal,
}: RightTelemetryAndJSONProps) {
  const [mainTab, setMainTab] = useState<"health" | "json">("health");
  const [jsonMode, setJsonMode] = useState<"input" | "output">("input");
  const [copied, setCopied] = useState(false);
  const [jsonSearch, setJsonSearch] = useState("");
  const [healthFilter, setHealthFilter] = useState<"ALL" | "OK" | "WARNING" | "FAIL">("ALL");

  const dimensionsHealth = useMemo(() => {
    return evaluate32DimensionsHealth(marketState);
  }, [marketState]);

  const healthyCount = dimensionsHealth.filter((d) => d.status === "OK").length;
  const warningCount = dimensionsHealth.filter((d) => d.status === "WARNING").length;
  const failCount = dimensionsHealth.filter((d) => d.status === "FAIL").length;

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
      reason:
        marketState?.data_sources?.llm_status?.action_required ||
        lastSignal?.reason ||
        "Waiting for next 60s LLM audit cycle.",
      llm_status: marketState?.data_sources?.llm_status || null,
    };
  }, [lastDecision, lastSignal, marketState]);

  const rawJsonString = useMemo(() => {
    const target = jsonMode === "input" ? (marketState || {}) : outputJson;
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

  return (
    <aside className="w-full flex flex-col bg-white border-l border-slate-200 h-full overflow-hidden select-none font-mono">
      <div className="h-9 px-3 bg-slate-50 border-b border-slate-200 flex items-center justify-between text-xs shrink-0">
        <div className="flex items-center gap-1">
          <button
            onClick={() => setMainTab("json")}
            className={`px-2.5 py-1 rounded text-[11px] font-bold tracking-wider flex items-center gap-1.5 transition-colors ${mainTab === "json"
              ? "bg-white text-sky-700 border-b-2 border-sky-600 shadow-2xs"
              : "text-slate-500 hover:text-slate-900"
              }`}
          >
            <FileCode size={12} />
            <span>SYSTEM JSON</span>
          </button>

          <button
            onClick={() => setMainTab("health")}
            className={`px-2.5 py-1 rounded text-[11px] font-bold tracking-wider flex items-center gap-1.5 transition-colors ${mainTab === "health"
              ? "bg-white text-sky-700 border-b-2 border-sky-600 shadow-2xs"
              : "text-slate-500 hover:text-slate-900"
              }`}
          >
            <Activity size={12} />
            <span>32 DATA HEALTH</span>
            <span className="text-[9px] px-1 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 font-bold">
              {healthyCount}/32
            </span>
          </button>
        </div>

        {mainTab === "json" && (
          <div className="flex items-center gap-1">
            <button
              onClick={handleCopy}
              className="p-1 text-slate-500 hover:text-sky-600 rounded transition-colors"
              title="Copy JSON to clipboard"
            >
              {copied ? <Check size={12} className="text-emerald-600" /> : <Copy size={12} />}
            </button>
            <button
              onClick={handleDownload}
              className="p-1 text-slate-500 hover:text-sky-600 rounded transition-colors"
              title="Download JSON file"
            >
              <Download size={12} />
            </button>
          </div>
        )}
      </div>

      {/* TAB 1: SYSTEM JSON VIEWER */}
      {mainTab === "json" && (
        <div className="flex-1 flex flex-col overflow-hidden">
          <div className="px-3 py-1.5 bg-slate-50 border-b border-slate-200 flex items-center justify-between text-[11px]">
            <div className="flex items-center gap-1 bg-slate-100 p-0.5 rounded border border-slate-200">
              <button
                onClick={() => setJsonMode("input")}
                className={`px-2 py-0.5 rounded text-[10px] font-bold ${jsonMode === "input"
                  ? "bg-sky-600 text-white"
                  : "text-slate-600 hover:text-slate-900"
                  }`}
              >
                1. INPUT STATE (FETCHED)
              </button>

              <button
                onClick={() => setJsonMode("output")}
                className={`px-2 py-0.5 rounded text-[10px] font-bold ${jsonMode === "output"
                  ? "bg-purple-600 text-white"
                  : "text-slate-600 hover:text-slate-900"
                  }`}
              >
                2. LLM DECISION (RESPONSE)
              </button>
            </div>

            <span className="text-[9px] text-slate-500">
              {(rawJsonString.length / 1024).toFixed(1)} KB
            </span>
          </div>

          <div className="px-2.5 py-1 bg-white border-b border-slate-200 flex items-center gap-1.5">
            <Search size={11} className="text-slate-400" />
            <input
              type="text"
              value={jsonSearch}
              onChange={(e) => setJsonSearch(e.target.value)}
              placeholder="Filter keys in JSON..."
              className="w-full bg-transparent text-[10px] text-slate-800 placeholder:text-slate-400 outline-none"
            />
          </div>

          <div className="flex-1 overflow-auto p-2 bg-slate-50 text-[10px] text-slate-700 font-mono select-text leading-relaxed">
            <pre className="whitespace-pre-wrap break-all">
              {rawJsonString.split("\n").map((line, idx) => {
                const isMatch = jsonSearch && line.toLowerCase().includes(jsonSearch.toLowerCase());
                return (
                  <div
                    key={idx}
                    className={`flex items-start gap-2 hover:bg-slate-100 px-1 py-0.2 rounded-xs ${isMatch ? "bg-amber-100 text-amber-950" : ""
                      }`}
                  >
                    <span className="w-7 text-right text-slate-400 select-none shrink-0 text-[9px]">
                      {idx + 1}
                    </span>
                    <span className="flex-1">
                      {line.includes('"') && !line.includes('":') ? (
                        <span className="text-emerald-700">{line}</span>
                      ) : line.includes('":') ? (
                        <>
                          <span className="text-sky-700 font-semibold">{line.split('":')[0]}&quot;</span>:
                          <span className="text-amber-700">{line.split('":')[1]}</span>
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

      {/* TAB 2: 32 DATA HEALTH TELEMETRY */}
      {mainTab === "health" && (
        <div className="flex-1 flex flex-col overflow-hidden">
          <div className="p-3 bg-slate-50 border-b border-slate-200 space-y-2">
            <div className="flex items-center justify-between">
              <span className="text-[11px] font-bold text-slate-900">DATA INGESTION INTEGRITY</span>
              <span className="text-[11px] font-bold text-emerald-700">
                {Math.round((healthyCount / 32) * 100)}% HEALTHY
              </span>
            </div>

            <div className="w-full h-1.5 bg-slate-200 rounded-full overflow-hidden flex">
              <div style={{ width: `${(healthyCount / 32) * 100}%` }} className="bg-emerald-500 transition-all duration-500" />
              <div style={{ width: `${(warningCount / 32) * 100}%` }} className="bg-amber-500 transition-all duration-500" />
              <div style={{ width: `${(failCount / 32) * 100}%` }} className="bg-rose-500 transition-all duration-500" />
            </div>

            <div className="flex items-center gap-1 pt-1 text-[10px]">
              <button
                onClick={() => setHealthFilter("ALL")}
                className={`px-2 py-0.5 rounded border font-semibold ${healthFilter === "ALL"
                  ? "bg-sky-50 text-sky-700 border-sky-300"
                  : "text-slate-600 border-transparent hover:text-slate-900 hover:bg-slate-100"
                  }`}
              >
                ALL (32)
              </button>

              <button
                onClick={() => setHealthFilter("OK")}
                className={`px-2 py-0.5 rounded border font-semibold flex items-center gap-1 ${healthFilter === "OK"
                  ? "bg-emerald-50 text-emerald-700 border-emerald-300"
                  : "text-emerald-700 border-transparent hover:bg-emerald-50"
                  }`}
              >
                <span>● OK ({healthyCount})</span>
              </button>

              <button
                onClick={() => setHealthFilter("WARNING")}
                className={`px-2 py-0.5 rounded border font-semibold flex items-center gap-1 ${healthFilter === "WARNING"
                  ? "bg-amber-50 text-amber-800 border-amber-300"
                  : "text-amber-700 border-transparent hover:bg-amber-50"
                  }`}
              >
                <span>▲ WARN ({warningCount})</span>
              </button>

              <button
                onClick={() => setHealthFilter("FAIL")}
                className={`px-2 py-0.5 rounded border font-semibold flex items-center gap-1 ${healthFilter === "FAIL"
                  ? "bg-rose-50 text-rose-700 border-rose-300"
                  : "text-rose-600 border-transparent hover:bg-rose-50"
                  }`}
              >
                <span>✕ FAIL ({failCount})</span>
              </button>
            </div>
          </div>

          <div className="flex-1 overflow-y-auto p-2 space-y-1.5 text-xs bg-slate-50/50">
            {filteredDimensions.map((dim) => {
              const statusBadge =
                dim.status === "OK"
                  ? "bg-emerald-50 text-emerald-700 border-emerald-200"
                  : dim.status === "WARNING"
                    ? "bg-amber-50 text-amber-800 border-amber-200"
                    : "bg-rose-50 text-rose-700 border-rose-200";

              return (
                <div
                  key={dim.id}
                  className="bg-white border border-slate-200 hover:border-slate-300 rounded p-2 transition-colors space-y-1 shadow-2xs"
                >
                  <div className="flex items-center justify-between text-[10px]">
                    <div className="flex items-center gap-1.5 font-bold">
                      <span className="text-sky-700 font-mono">
                        #{dim.id < 10 ? `0${dim.id}` : dim.id}
                      </span>
                      <span className="text-slate-900">{dim.name}</span>
                    </div>

                    <span className={`px-1.5 py-0.2 rounded border text-[9px] font-bold ${statusBadge}`}>
                      {dim.status === "OK" ? "● FETCHING OK" : dim.status === "WARNING" ? "▲ WARN/STATIC" : "✕ OFFLINE"}
                    </span>
                  </div>

                  <div className="flex items-center justify-between text-[11px] pt-0.5">
                    <span className="text-slate-800 font-bold truncate max-w-[200px]">
                      {dim.valueFormatted}
                    </span>
                    <span className="text-slate-500 text-[9px]">
                      {dim.latencyMs}ms • {dim.source}
                    </span>
                  </div>

                  <div className="text-[9px] text-slate-600 bg-slate-50 p-1 rounded border border-slate-200 truncate">
                    {dim.message}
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
