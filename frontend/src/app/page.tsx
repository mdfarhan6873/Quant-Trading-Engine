"use client";

import React, { useEffect, useState, useRef, useCallback, useSyncExternalStore } from "react";
import { API_CONFIG } from "@/config/api";
import { DashboardWebSocketPayload } from "@/types/market";
import { HeaderIDE } from "@/components/HeaderIDE";
import { LeftCategorizedData } from "@/components/LeftCategorizedData";
import { CenterChart } from "@/components/CenterChart";
import { CenterTradeDetails } from "@/components/CenterTradeDetails";
import { RightTelemetryAndJSON } from "@/components/RightTelemetryAndJSON";
import { FooterStatusBar } from "@/components/FooterStatusBar";
import {
  TerminalConfirmModal,
  TerminalToastBanner,
  TerminalConfirmSpec,
  TerminalToastMessage,
} from "@/components/TerminalModal";
import { useTheme } from "@/hooks/useTheme";
import { Loader2, PanelLeftClose, PanelLeftOpen, PanelRightClose, PanelRightOpen } from "lucide-react";

const subscribeNoop = () => () => { };

function defaultPanelWidths() {
  const vw = typeof window === "undefined" ? 1920 : window.innerWidth;
  return {
    left: Math.round(Math.max(272, Math.min(340, vw * 0.19))),
    right: Math.round(Math.max(320, Math.min(400, vw * 0.22))),
  };
}

export default function QuantTerminalDashboard() {
  // Guarantees SSR HTML and initial hydration frame are 100% identical even when browser extensions mutate DOM attributes
  const hasMounted = useSyncExternalStore(subscribeNoop, () => true, () => false);
  const { theme, toggleTheme } = useTheme();

  const [data, setData] = useState<DashboardWebSocketPayload | null>(null);
  const [connected, setConnected] = useState(false);
  const [paperFunds, setPaperFunds] = useState(50000);
  const [confirmModal, setConfirmModal] = useState<TerminalConfirmSpec | null>(null);
  const [modalBusy, setModalBusy] = useState(false);
  const [toast, setToast] = useState<TerminalToastMessage | null>(null);

  // Interactive IDE Resizable Layout State
  const [leftWidth, setLeftWidth] = useState(() => defaultPanelWidths().left);
  const [rightWidth, setRightWidth] = useState(() => defaultPanelWidths().right);
  const [chartHeightPct, setChartHeightPct] = useState(58);
  const [showLeftPanel, setShowLeftPanel] = useState(true);
  const [showRightPanel, setShowRightPanel] = useState(true);
  const [chartMaximized, setChartMaximized] = useState(false);
  const [chartFocusReq, setChartFocusReq] = useState<{ symbol: string; nonce: number } | null>(null);

  const mainRef = useRef<HTMLElement | null>(null);
  const centerRef = useRef<HTMLElement | null>(null);
  const dragModeRef = useRef<"left" | "right" | "vertical" | null>(null);
  const toastTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const showToast = useCallback((tone: TerminalToastMessage["tone"], title: string, message: string) => {
    if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
    setToast({ id: Date.now(), tone, title, message });
    toastTimerRef.current = setTimeout(() => setToast(null), 5500);
  }, []);

  const handleMouseMove = useCallback((e: MouseEvent) => {
    if (!dragModeRef.current) return;
    if (dragModeRef.current === "left" && mainRef.current) {
      const rect = mainRef.current.getBoundingClientRect();
      const next = Math.max(220, Math.min(560, e.clientX - rect.left));
      setLeftWidth(next);
    } else if (dragModeRef.current === "right" && mainRef.current) {
      const rect = mainRef.current.getBoundingClientRect();
      const next = Math.max(260, Math.min(620, rect.right - e.clientX));
      setRightWidth(next);
    } else if (dragModeRef.current === "vertical" && centerRef.current) {
      const rect = centerRef.current.getBoundingClientRect();
      if (rect.height > 0) {
        const pct = ((e.clientY - rect.top) / rect.height) * 100;
        setChartHeightPct(Math.max(28, Math.min(86, pct)));
      }
    }
  }, []);

  const stopDragging = useCallback(() => {
    dragModeRef.current = null;
    document.body.style.cursor = "";
  }, []);

  useEffect(() => {
    window.addEventListener("mousemove", handleMouseMove);
    window.addEventListener("mouseup", stopDragging);
    return () => {
      window.removeEventListener("mousemove", handleMouseMove);
      window.removeEventListener("mouseup", stopDragging);
    };
  }, [handleMouseMove, stopDragging]);

  useEffect(() => {
    if (!hasMounted) return;

    fetch(`${API_CONFIG.BASE_URL}/api/paper_funds`, {
      headers: { ...API_CONFIG.authHeaders() },
    })
      .then((r) => r.json())
      .then((d) => {
        if (d.funds) setPaperFunds(d.funds);
      })
      .catch(() => { });

    let ws: WebSocket;
    let timer: ReturnType<typeof setTimeout>;

    const connectWS = () => {
      ws = new WebSocket(API_CONFIG.wsUrl());

      ws.onopen = () => {
        setConnected(true);
      };

      ws.onmessage = (event) => {
        try {
          const parsed = JSON.parse(event.data);
          setData(parsed);
          if (typeof parsed.paper_funds === "number" && Number.isFinite(parsed.paper_funds)) {
            setPaperFunds(parsed.paper_funds);
          }
        } catch (err) {
          console.error("Failed to parse WebSocket JSON payload:", err);
        }
      };

      ws.onclose = () => {
        setConnected(false);
        timer = setTimeout(connectWS, 2000);
      };

      ws.onerror = () => {
        ws.close();
      };
    };

    connectWS();

    return () => {
      clearTimeout(timer);
      if (toastTimerRef.current) clearTimeout(toastTimerRef.current);
      ws?.close();
    };
  }, [hasMounted]);

  const handleUpdateFunds = async (newFunds: number) => {
    try {
      const resp = await fetch(`${API_CONFIG.BASE_URL}/api/paper_funds`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...API_CONFIG.authHeaders() },
        body: JSON.stringify({ funds: newFunds }),
      });
      if (resp.status === 401) {
        showToast("error", "Unauthorized", "API token mismatch (check NEXT_PUBLIC_API_TOKEN vs API_AUTH_TOKEN).");
        return;
      }
      const res = await resp.json();
      if (res.status === "success") {
        setPaperFunds(newFunds);
        showToast("success", "Paper Capital Updated", `Simulated wallet set to ₹${newFunds.toLocaleString("en-IN")}.`);
      } else {
        showToast("error", "Paper Capital Error", res.message || "Could not update paper funds.");
      }
    } catch {
      showToast("error", "Paper Capital Error", "Failed to reach backend to update paper funds balance.");
    }
  };

  const executeModeSwitch = async (nextMode: "PAPER" | "LIVE") => {
    try {
      const resp = await fetch(`${API_CONFIG.BASE_URL}/api/set_mode`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...API_CONFIG.authHeaders() },
        body: JSON.stringify({ mode: nextMode }),
      });
      if (resp.status === 401) {
        showToast("error", "Unauthorized", "API token mismatch (check NEXT_PUBLIC_API_TOKEN vs API_AUTH_TOKEN).");
        return;
      }
      const res = await resp.json();
      if (res.message === "MISSING_CREDENTIALS") {
        showToast("error", "Missing Groww Credentials", "Add GROWW_API_KEY + GROWW_API_SECRET or GROWW_ACCESS_TOKEN in .env.");
      } else if (res.status === "error") {
        showToast("error", "Mode Switch Failed", res.message || "Groww broker authentication failed.");
      } else {
        showToast(
          nextMode === "LIVE" ? "warning" : "info",
          `${nextMode} Mode Armed`,
          nextMode === "LIVE"
            ? "Groww Trade API v1 verified. Live audit, margin, and positions synchronized."
            : "Switched to isolated PAPER simulation mode.",
        );
      }
    } catch {
      showToast("error", "Connection Error", "Failed to toggle trading mode on backend server.");
    }
  };

  const handleToggleMode = async (currentMode?: string) => {
    const nextMode = currentMode === "LIVE" ? "PAPER" : "LIVE";
    if (nextMode !== "LIVE") {
      await executeModeSwitch("PAPER");
      return;
    }
    const sess = data?.market_state?.session_context?.market_session || data?.market_state?.market_session || "UNKNOWN";
    const isMktOpen = Boolean(data?.market_state?.is_market_open);
    const aiPolicy = data?.market_state?.ai_trading;
    const liveAi = Boolean(aiPolicy?.enabled);
    setConfirmModal({
      variant: "live",
      title: "Switch to LIVE Trading Mode",
      subtitle: "Real Broker Execution • Groww F&O Direct",
      message:
        "Switching to LIVE connects directly to your Groww F&O account and resets order history, P&L, and risk counters to real LIVE executions only.",
      highlights: [
        { label: "Execution Broker", value: "Groww Trade API v1", tone: "neutral" },
        { label: "Market Session", value: `${sess}${isMktOpen ? " (OPEN)" : " (CLOSED)"}`, tone: isMktOpen ? "positive" : "warning" },
        { label: "Order Policy", value: "MIS/NRML · Auto Broker SL", tone: "neutral" },
        {
          label: "AI Trades",
          value: liveAi ? `On · ${aiPolicy?.min_entry_confidence ?? 90}%+ entry confidence` : "Off · advisory only",
          tone: liveAi ? "warning" : "neutral",
        },
        {
          label: "Breakout (ORB)",
          value: aiPolicy?.orb_auto_execute ? "Auto-executes" : "Needs AI confirmation",
          tone: "neutral",
        },
      ],
      confirmLabel: "Enable live mode",
      cancelLabel: "Stay in paper",
      onConfirm: async () => {
        await executeModeSwitch("LIVE");
      },
    });
  };

  const handleKillSwitch = async () => {
    const openCount = Object.keys(data?.positions || {}).length;
    setConfirmModal({
      variant: "danger",
      title: "Emergency Kill Switch",
      subtitle: "Immediate Liquidation & Engine Halt",
      message:
        "This immediately cancels the engine's resting stop orders, squares off its open positions at market price, and halts autonomous entries until manually reset. Trades you placed yourself in Groww are not touched.",
      highlights: [
        { label: "Active Mode", value: data?.trading_mode || "PAPER", tone: "danger" },
        { label: "Open Positions", value: `${openCount} active`, tone: openCount > 0 ? "danger" : "neutral" },
      ],
      confirmLabel: "Execute kill switch",
      cancelLabel: "Cancel",
      onConfirm: async () => {
        try {
          const resp = await fetch(`${API_CONFIG.BASE_URL}${API_CONFIG.ENDPOINTS.KILL_SWITCH}`, {
            method: "POST",
            headers: { ...API_CONFIG.authHeaders() },
          });
          if (resp.status === 401) {
            showToast("error", "Unauthorized", "API token mismatch (check NEXT_PUBLIC_API_TOKEN vs API_AUTH_TOKEN).");
            return;
          }
          const res = await resp.json();
          showToast("warning", "Kill Switch Executed", res.message || "Engine positions closed and trading halted.");
        } catch {
          showToast("error", "Kill Switch Error", "Failed to execute emergency kill switch.");
        }
      },
    });
  };

  const handleUpdateTargets = useCallback(async (payload: {
    symbol: string;
    stop_loss?: number | null;
    take_profit?: number | null;
    trailing_offset?: number | null;
    structural_index_stop?: number | null;
    reset_auto?: boolean;
  }): Promise<boolean> => {
    try {
      const resp = await fetch(`${API_CONFIG.BASE_URL}/api/position/targets`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...API_CONFIG.authHeaders() },
        body: JSON.stringify(payload),
      });
      if (resp.status === 401) {
        showToast("error", "Unauthorized", "API token mismatch (check NEXT_PUBLIC_API_TOKEN vs API_AUTH_TOKEN).");
        return false;
      }
      const res = await resp.json().catch(() => ({}));
      if (!resp.ok || res.status === "error") {
        showToast("error", "Target Update Failed", res.detail || res.message || "Could not update position targets.");
        return false;
      }
      const parts: string[] = [];
      if (payload.reset_auto) parts.push("Auto SL/BE/TP/TSL restored");
      if (typeof payload.stop_loss === "number" && payload.stop_loss > 0) parts.push(`SL ₹${payload.stop_loss.toFixed(2)}`);
      if (typeof payload.take_profit === "number" && payload.take_profit > 0) parts.push(`TP ₹${payload.take_profit.toFixed(2)}`);
      if (typeof payload.structural_index_stop === "number" && payload.structural_index_stop > 0) {
        parts.push(`Spot Stop ${payload.structural_index_stop.toFixed(1)}`);
      }
      showToast("success", "Position Targets Updated", parts.length ? `${payload.symbol} · ${parts.join(" · ")}` : `Updated ${payload.symbol}`);
      return true;
    } catch {
      showToast("error", "Connection Error", "Failed to reach backend to update SL/TP.");
      return false;
    }
  }, [showToast]);

  const handleSquareOffPosition = async (symbol: string) => {
    const modeNow = data?.trading_mode || "PAPER";
    setConfirmModal({
      variant: "warning",
      title: "Square Off Active Position",
      subtitle: `${modeNow} Execution • Market Exit`,
      message: `Close active ${modeNow} position for ${symbol} immediately at current market price and cancel any resting stop-loss orders?`,
      highlights: [
        { label: "Instrument", value: symbol, tone: "neutral" },
        { label: "Route", value: modeNow === "LIVE" ? "Groww F&O Market Exit" : "Paper Simulator", tone: modeNow === "LIVE" ? "danger" : "neutral" },
      ],
      confirmLabel: "Close position",
      cancelLabel: "Keep open",
      onConfirm: async () => {
        try {
          const resp = await fetch(`${API_CONFIG.BASE_URL}/api/close_position`, {
            method: "POST",
            headers: { "Content-Type": "application/json", ...API_CONFIG.authHeaders() },
            body: JSON.stringify({ symbol }),
          });
          if (resp.status === 401) {
            showToast("error", "Unauthorized", "API token mismatch (check NEXT_PUBLIC_API_TOKEN vs API_AUTH_TOKEN).");
            return;
          }
          const res = await resp.json();
          if (res.status === "success") {
            showToast("success", "Position Closed", res.message || `Squared off ${symbol}.`);
          } else {
            showToast("error", "Square Off Failed", res.message || `Could not close ${symbol}.`);
          }
        } catch {
          showToast("error", "Square Off Failed", `Failed to reach backend to close ${symbol}.`);
        }
      },
    });
  };

  const handleModalConfirm = async () => {
    if (!confirmModal || modalBusy) return;
    setModalBusy(true);
    try {
      await confirmModal.onConfirm();
    } finally {
      setModalBusy(false);
      setConfirmModal(null);
    }
  };

  const startDrag = (mode: "left" | "right" | "vertical") => {
    dragModeRef.current = mode;
    document.body.style.cursor = mode === "vertical" ? "row-resize" : "col-resize";
  };

  // Initial SSR & Hydration Shell (zero mismatch risk)
  if (!hasMounted) {
    return (
      <div
        suppressHydrationWarning
        className="flex h-screen w-screen items-center justify-center gap-2 bg-canvas text-[12px] text-muted"
      >
        <Loader2 size={14} className="animate-spin text-accent" />
        Loading JINI terminal…
      </div>
    );
  }

  const ms = data?.market_state;
  const positions = data?.positions || {};
  const lastSignal = data?.last_signal;
  const lastDecision = data?.last_decision;
  const tradingMode = data?.trading_mode || "PAPER";

  if (!connected && !data) {
    return (
      <div className="flex h-screen w-screen items-center justify-center bg-canvas p-4">
        <div className="animate-pop-in w-full max-w-sm overflow-hidden rounded-xl border border-line bg-surface shadow-2xl shadow-black/30">
          <div className="flex items-center gap-3 border-b border-line px-5 py-4">
            <div className="flex size-10 shrink-0 items-center justify-center overflow-hidden rounded-full border border-line bg-white p-0.5 shadow-xs">
              <img src="/jini-logo.png" alt="JINI Logo" className="size-full rounded-full object-contain" />
            </div>
            <div className="leading-tight">
              <div className="text-[14px] font-bold text-fg">JINI Quant Terminal</div>
              <div className="text-[11.5px] text-muted">Connecting to the market engine…</div>
            </div>
          </div>
          <div className="space-y-3 px-5 py-4">
            <div className="num break-all rounded-md border border-line bg-surface-2 px-2.5 py-2 text-[11px] text-fg-2">
              {API_CONFIG.WS_URL}
            </div>
            <div className="h-1 w-full overflow-hidden rounded-full bg-surface-3">
              <div className="h-full w-2/3 animate-pulse rounded-full bg-accent" />
            </div>
            <div className="flex items-center gap-2 text-[11.5px] text-muted">
              <Loader2 size={13} className="animate-spin text-accent" />
              Waiting for the WebSocket handshake. Retrying every 2 seconds.
            </div>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="flex h-screen w-screen select-none flex-col overflow-hidden bg-canvas text-fg">
      <HeaderIDE
        connected={connected}
        marketState={ms}
        lastSignal={lastSignal}
        lastDecision={lastDecision}
        tradingMode={tradingMode}
        paperFunds={paperFunds}
        executionState={data?.execution_state}
        theme={theme}
        onToggleTheme={toggleTheme}
        onUpdateFunds={handleUpdateFunds}
        onToggleMode={handleToggleMode}
        onKillSwitch={handleKillSwitch}
      />

      <main ref={mainRef} className="relative flex min-h-0 flex-1 gap-0 overflow-hidden bg-canvas p-2">
        {/* Left Dimensions Sidebar */}
        {showLeftPanel && !chartMaximized && (
          <div
            style={{ width: `${leftWidth}px` }}
            className="hidden h-full shrink-0 overflow-hidden rounded-xl border border-line bg-surface shadow-[var(--shadow-panel)] md:flex"
          >
            <LeftCategorizedData marketState={ms} lastDecision={lastDecision} />
          </div>
        )}

        {/* Left Horizontal Splitter / Dock Rail */}
        {!chartMaximized && (
          showLeftPanel ? (
            <div className="group relative hidden w-3.5 shrink-0 flex-col items-center md:flex">
              <button
                type="button"
                onClick={() => setShowLeftPanel(false)}
                className="relative z-20 mt-2 inline-flex h-7 w-5 items-center justify-center rounded-md border border-line-strong bg-surface text-fg-2 shadow-sm transition-all hover:border-accent hover:bg-surface hover:text-accent hover:shadow active:scale-95"
                title="Collapse market panel"
                aria-label="Collapse market panel"
              >
                <PanelLeftClose size={13} />
              </button>
              <div
                onMouseDown={() => startDrag("left")}
                onDoubleClick={() => setLeftWidth(defaultPanelWidths().left)}
                className="flex w-full flex-1 cursor-col-resize items-center justify-center"
                title="Drag to resize (double-click to reset)"
              >
                <span className="h-10 w-[3px] rounded-full bg-line-strong/80 transition-all group-hover:h-16 group-hover:bg-accent" />
              </div>
            </div>
          ) : (
            <div className="mr-2 hidden h-full shrink-0 flex-col items-center justify-start rounded-xl border border-line bg-surface py-2.5 px-1 shadow-[var(--shadow-panel)] md:flex">
              <button
                type="button"
                onClick={() => setShowLeftPanel(true)}
                className="flex flex-col items-center gap-2 rounded-lg border border-line bg-surface px-1 py-2 text-fg-2 shadow-2xs transition-all hover:border-accent hover:text-accent"
                title="Expand market panel"
                aria-label="Expand market panel"
              >
                <PanelLeftOpen size={14} />
                <span className="text-[10px] font-semibold uppercase tracking-widest [writing-mode:vertical-rl] rotate-180">
                  Market
                </span>
              </button>
            </div>
          )
        )}

        {/* Center Chart & Bottom Trade Details */}
        <section ref={centerRef} className="flex h-full min-w-0 flex-1 flex-col overflow-hidden">
          <div
            style={{ height: chartMaximized ? "100%" : `${chartHeightPct}%` }}
            className="min-h-[220px] w-full shrink-0 overflow-hidden rounded-xl border border-line bg-surface shadow-[var(--shadow-panel)]"
          >
            <CenterChart
              marketState={ms}
              positions={positions}
              lastDecision={lastDecision}
              tradingMode={tradingMode}
              theme={theme}
              isMaximized={chartMaximized}
              focusSymbolReq={chartFocusReq}
              onToggleMaximize={() => setChartMaximized(!chartMaximized)}
              onUpdateTargets={handleUpdateTargets}
            />
          </div>

          {!chartMaximized && (
            <>
              {/* Vertical Drag Splitter (Chart <-> Trade Details) */}
              <div
                onMouseDown={() => startDrag("vertical")}
                onDoubleClick={() => setChartHeightPct(58)}
                className="group flex h-2.5 w-full shrink-0 cursor-row-resize items-center justify-center"
                title="Drag to resize (double-click to reset)"
              >
                <span className="h-1 w-12 rounded-full bg-line-strong/85 transition-all group-hover:w-20 group-hover:bg-accent" />
              </div>

              <div className="flex min-h-[160px] w-full flex-1 flex-col overflow-hidden rounded-xl border border-line bg-surface shadow-[var(--shadow-panel)]">
                <CenterTradeDetails
                  positions={positions}
                  lastDecision={lastDecision}
                  lastSignal={lastSignal}
                  marketState={ms}
                  executionState={data?.execution_state}
                  tradingMode={tradingMode}
                  onSquareOffPosition={handleSquareOffPosition}
                  onUpdateTargets={handleUpdateTargets}
                  onFocusChart={(sym) => setChartFocusReq({ symbol: sym, nonce: Date.now() })}
                />
              </div>
            </>
          )}
        </section>

        {/* Right Horizontal Splitter / Dock Rail */}
        {!chartMaximized && (
          showRightPanel ? (
            <div className="group relative hidden w-3.5 shrink-0 flex-col items-center md:flex">
              <button
                type="button"
                onClick={() => setShowRightPanel(false)}
                className="relative z-20 mt-2 inline-flex h-7 w-5 items-center justify-center rounded-md border border-line-strong bg-surface text-fg-2 shadow-sm transition-all hover:border-accent hover:bg-surface hover:text-accent hover:shadow active:scale-95"
                title="Collapse diagnostics panel"
                aria-label="Collapse diagnostics panel"
              >
                <PanelRightClose size={13} />
              </button>
              <div
                onMouseDown={() => startDrag("right")}
                onDoubleClick={() => setRightWidth(defaultPanelWidths().right)}
                className="flex w-full flex-1 cursor-col-resize items-center justify-center"
                title="Drag to resize (double-click to reset)"
              >
                <span className="h-10 w-[3px] rounded-full bg-line-strong/80 transition-all group-hover:h-16 group-hover:bg-accent" />
              </div>
            </div>
          ) : (
            <div className="ml-2 hidden h-full shrink-0 flex-col items-center justify-start rounded-xl border border-line bg-surface py-2.5 px-1 shadow-[var(--shadow-panel)] md:flex">
              <button
                type="button"
                onClick={() => setShowRightPanel(true)}
                className="flex flex-col items-center gap-2 rounded-lg border border-line bg-surface px-1 py-2 text-fg-2 shadow-2xs transition-all hover:border-accent hover:text-accent"
                title="Expand diagnostics panel"
                aria-label="Expand diagnostics panel"
              >
                <PanelRightOpen size={14} />
                <span className="text-[10px] font-semibold uppercase tracking-widest [writing-mode:vertical-rl]">
                  Health
                </span>
              </button>
            </div>
          )
        )}

        {/* Right Health & JSON Inspector */}
        {showRightPanel && !chartMaximized && (
          <div
            style={{ width: `${rightWidth}px` }}
            className="hidden h-full shrink-0 overflow-hidden rounded-xl border border-line bg-surface shadow-[var(--shadow-panel)] md:flex"
          >
            <RightTelemetryAndJSON marketState={ms} lastDecision={lastDecision} lastSignal={lastSignal} />
          </div>
        )}
      </main>

      <FooterStatusBar
        connected={connected}
        tradingMode={tradingMode}
        hasPositions={Object.keys(positions || {}).length > 0}
        isHalted={Boolean(data?.execution_state?.is_halted)}
        marketState={ms}
      />

      <TerminalConfirmModal
        modal={confirmModal}
        busy={modalBusy}
        onCancel={() => {
          if (!modalBusy) setConfirmModal(null);
        }}
        onConfirm={handleModalConfirm}
      />

      <TerminalToastBanner
        toast={toast}
        onDismiss={() => setToast(null)}
      />
    </div>
  );
}
