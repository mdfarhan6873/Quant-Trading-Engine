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
import { WifiOff, Terminal, PanelLeftClose, PanelLeftOpen, PanelRightClose, PanelRightOpen } from "lucide-react";

const subscribeNoop = () => () => {};

export default function QuantTerminalDashboard() {
  // Guarantees SSR HTML and initial hydration frame are 100% identical even when browser extensions mutate DOM attributes
  const hasMounted = useSyncExternalStore(subscribeNoop, () => true, () => false);

  const [data, setData] = useState<DashboardWebSocketPayload | null>(null);
  const [connected, setConnected] = useState(false);
  const [paperFunds, setPaperFunds] = useState(50000);
  const [confirmModal, setConfirmModal] = useState<TerminalConfirmSpec | null>(null);
  const [modalBusy, setModalBusy] = useState(false);
  const [toast, setToast] = useState<TerminalToastMessage | null>(null);

  // Interactive IDE Resizable Layout State
  const [leftWidth, setLeftWidth] = useState(340);
  const [rightWidth, setRightWidth] = useState(400);
  const [chartHeightPct, setChartHeightPct] = useState(58);
  const [showLeftPanel, setShowLeftPanel] = useState(true);
  const [showRightPanel, setShowRightPanel] = useState(true);
  const [chartMaximized, setChartMaximized] = useState(false);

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
      .catch(() => {});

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
      ],
      confirmLabel: "ENABLE LIVE MODE",
      cancelLabel: "STAY IN PAPER",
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
        "This immediately cancels all resting stop orders, squares off active positions at market price, and halts autonomous entries until manually reset.",
      highlights: [
        { label: "Active Mode", value: data?.trading_mode || "PAPER", tone: "danger" },
        { label: "Open Positions", value: `${openCount} active`, tone: openCount > 0 ? "danger" : "neutral" },
      ],
      confirmLabel: "EXECUTE KILL SWITCH",
      cancelLabel: "CANCEL",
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
          showToast("warning", "Kill Switch Executed", res.message || "All positions closed and engine halted.");
        } catch {
          showToast("error", "Kill Switch Error", "Failed to execute emergency kill switch.");
        }
      },
    });
  };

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
      confirmLabel: "CLOSE POSITION",
      cancelLabel: "KEEP OPEN",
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
        className="h-screen w-screen bg-slate-50 text-slate-600 font-mono flex items-center justify-center text-xs"
      >
        Loading JINI Quant Terminal IDE...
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
      <div className="h-screen w-screen bg-slate-100 text-slate-800 font-mono flex items-center justify-center p-4">
        <div className="w-96 bg-white border border-slate-200 rounded-md shadow-lg overflow-hidden">
          <div className="h-8 bg-slate-50 border-b border-slate-200 px-3 flex items-center justify-between text-xs">
            <div className="flex items-center gap-1.5 font-bold text-slate-800">
              <Terminal size={12} className="text-sky-600" />
              <span>JINI QUANT TERMINAL IDE</span>
            </div>
            <WifiOff size={12} className="text-rose-600 animate-pulse" />
          </div>

          <div className="p-4 space-y-3 text-xs">
            <p className="text-slate-600">Connecting to Python Real-Time Market Engine...</p>
            <div className="text-[10px] bg-slate-50 p-2 rounded border border-slate-200 text-sky-700 break-all font-mono">
              {API_CONFIG.WS_URL}
            </div>
            <div className="w-full h-1.5 bg-slate-200 rounded-full overflow-hidden">
              <div className="h-full bg-sky-600 animate-pulse w-3/4" />
            </div>
            <div className="flex items-center justify-between text-[10px] text-slate-500 pt-1">
              <span>Awaiting live WebSocket handshake...</span>
              <span className="text-sky-600 animate-spin">◒</span>
            </div>
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="h-screen w-screen bg-slate-100 text-slate-900 font-mono flex flex-col overflow-hidden select-none">
      <HeaderIDE
        connected={connected}
        marketState={ms}
        lastSignal={lastSignal}
        lastDecision={lastDecision}
        tradingMode={tradingMode}
        paperFunds={paperFunds}
        executionState={data?.execution_state}
        onUpdateFunds={handleUpdateFunds}
        onToggleMode={handleToggleMode}
        onKillSwitch={handleKillSwitch}
      />

      <main ref={mainRef} className="flex-1 flex overflow-hidden min-h-0 relative">
        {/* Left Dimensions Sidebar */}
        {showLeftPanel && !chartMaximized && (
          <div style={{ width: `${leftWidth}px` }} className="hidden md:flex shrink-0 h-full overflow-hidden">
            <LeftCategorizedData
              marketState={ms}
              lastDecision={lastDecision}
            />
          </div>
        )}

        {/* Left Horizontal Splitter */}
        {!chartMaximized && (
          <div className="hidden md:flex flex-col items-center justify-between bg-slate-50 border-r border-slate-200 shrink-0">
            <button
              onClick={() => setShowLeftPanel(!showLeftPanel)}
              className="p-1 text-slate-500 hover:text-sky-600 transition-colors"
              title={showLeftPanel ? "Collapse left sidebar" : "Expand left sidebar"}
            >
              {showLeftPanel ? <PanelLeftClose size={12} /> : <PanelLeftOpen size={12} />}
            </button>
            {showLeftPanel && (
              <div
                onMouseDown={() => startDrag("left")}
                onDoubleClick={() => setLeftWidth(340)}
                className="flex-1 w-1.5 cursor-col-resize hover:bg-sky-400/40 active:bg-sky-500/60 transition-colors"
                title="Drag to resize left panel horizontally (double-click to reset)"
              />
            )}
          </div>
        )}

        {/* Center Chart & Bottom Trade Details */}
        <section ref={centerRef} className="flex-1 flex flex-col min-w-0 h-full overflow-hidden">
          <div
            style={{ height: chartMaximized ? "100%" : `${chartHeightPct}%` }}
            className="min-h-[200px] w-full shrink-0 overflow-hidden"
          >
            <CenterChart
              marketState={ms}
              lastDecision={lastDecision}
              isMaximized={chartMaximized}
              onToggleMaximize={() => setChartMaximized(!chartMaximized)}
            />
          </div>

          {!chartMaximized && (
            <>
              {/* Vertical Drag Splitter (Chart <-> Trade Details) */}
              <div
                onMouseDown={() => startDrag("vertical")}
                onDoubleClick={() => setChartHeightPct(58)}
                className="h-1.5 w-full bg-slate-100 border-y border-slate-200 hover:bg-sky-400/35 active:bg-sky-500/50 cursor-row-resize flex items-center justify-center shrink-0 transition-colors"
                title="Drag up/down to resize chart vertically (double-click to reset)"
              >
                <span className="w-10 h-0.5 rounded bg-slate-300" />
              </div>

              <div className="flex-1 min-h-[140px] w-full overflow-hidden flex flex-col">
                <CenterTradeDetails
                  positions={positions}
                  lastDecision={lastDecision}
                  lastSignal={lastSignal}
                  marketState={ms}
                  tradingMode={tradingMode}
                  onSquareOffPosition={handleSquareOffPosition}
                />
              </div>
            </>
          )}
        </section>

        {/* Right Horizontal Splitter */}
        {!chartMaximized && (
          <div className="hidden md:flex flex-col items-center justify-between bg-slate-50 border-l border-slate-200 shrink-0">
            <button
              onClick={() => setShowRightPanel(!showRightPanel)}
              className="p-1 text-slate-500 hover:text-sky-600 transition-colors"
              title={showRightPanel ? "Collapse right sidebar" : "Expand right sidebar"}
            >
              {showRightPanel ? <PanelRightClose size={12} /> : <PanelRightOpen size={12} />}
            </button>
            {showRightPanel && (
              <div
                onMouseDown={() => startDrag("right")}
                onDoubleClick={() => setRightWidth(400)}
                className="flex-1 w-1.5 cursor-col-resize hover:bg-sky-400/40 active:bg-sky-500/60 transition-colors"
                title="Drag to resize right panel horizontally (double-click to reset)"
              />
            )}
          </div>
        )}

        {/* Right Health & JSON Inspector */}
        {showRightPanel && !chartMaximized && (
          <div style={{ width: `${rightWidth}px` }} className="hidden md:flex shrink-0 h-full overflow-hidden">
            <RightTelemetryAndJSON
              marketState={ms}
              lastDecision={lastDecision}
              lastSignal={lastSignal}
            />
          </div>
        )}
      </main>

      <FooterStatusBar
        connected={connected}
        tradingMode={tradingMode}
        hasPositions={Object.keys(positions || {}).length > 0}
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
