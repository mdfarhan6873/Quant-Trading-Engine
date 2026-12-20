"use client";

import { useState, useEffect, useRef } from "react";
import Link from "next/link";
import { format } from "date-fns";
import { ArrowLeft, Loader2, Activity, Moon, Sun, ScrollText, ShieldCheck, Filter, TrendingUp } from "lucide-react";
import { API_CONFIG } from "@/config/api";
import { useTheme } from "@/hooks/useTheme";
import { Badge, Card, ExpandableText, IconButton, PanelHeader, Segmented, Stat, StatusDot, Tone, cx } from "@/components/ui/primitives";
import { fmt, fmtInr, fmtInrSigned, humanize, isNum } from "@/utils/format";

interface Trade {
  timestamp: string; mode: string; action: string;
  symbol: string; price: number; current_ltp?: number | null;
  confidence: number; pnl: number; fund_balance?: number; reason: string;
}

interface RoundTrip {
  id: string;
  status: string;
  mode: string;
  symbol: string;
  net_pnl: number;
}

function HealthRow({ label, status, detail, soft = false }: { label: string; status: boolean; detail?: string; soft?: boolean }) {
  const tone: Tone = status ? "up" : soft ? "warn" : "down";
  return (
    <div className="flex items-center justify-between gap-3 py-2">
      <div className="flex min-w-0 items-center gap-2">
        <StatusDot tone={tone} />
        <div className="min-w-0">
          <div className="truncate text-[12px] font-medium text-fg">{label}</div>
          {detail && <div className="truncate text-[10.5px] text-muted">{detail}</div>}
        </div>
      </div>
      <Badge tone={tone}>{status ? "Pass" : soft ? "Fallback" : "Fail"}</Badge>
    </div>
  );
}

function logTone(line: string): string {
  if (/\b(ERROR|CRITICAL|Traceback)\b/.test(line)) return "text-down";
  if (/\bWARNING\b/.test(line)) return "text-warn";
  if (/\bINFO\b/.test(line)) return "text-fg-2";
  return "text-muted";
}

export default function AnalysisPage() {
  const [trades,     setTrades]     = useState<Trade[]>([]);
  const [roundTrips, setRoundTrips] = useState<RoundTrip[]>([]);
  const [health,     setHealth]     = useState<Record<string, unknown> | null>(null);
  const [logs,       setLogs]       = useState<string[]>([]);
  const [modeFilter, setModeFilter] = useState<string | null>(null);
  const userOverrodeFilter = useRef(false);
  const logBoxRef = useRef<HTMLDivElement>(null);
  const stickToBottom = useRef(true);
  const { theme, toggleTheme } = useTheme();

  useEffect(() => {
    let cancelled = false;
    const syncAndFetch = async () => {
      let activeFilter = modeFilter;
      try {
        const hRes = await fetch(`${API_CONFIG.BASE_URL}/api/system/health`, {
          headers: { ...API_CONFIG.authHeaders() },
        });
        if (hRes.ok) {
          const hJson = await hRes.json();
          if (!cancelled) setHealth(hJson);
          const engMode = typeof hJson?.active_mode === "string" ? hJson.active_mode.toUpperCase() : "PAPER";
          if (!userOverrodeFilter.current && activeFilter !== engMode) {
            activeFilter = engMode;
            if (!cancelled) setModeFilter(engMode);
          }
        }
      } catch {}
      const resolvedFilter = activeFilter || "LIVE";
      try {
        const res = await fetch(`${API_CONFIG.BASE_URL}/api/trades?mode=${encodeURIComponent(resolvedFilter)}`, {
          headers: { ...API_CONFIG.authHeaders() },
        });
        const json = await res.json();
        if (!cancelled) {
          setTrades(json.trades || []);
          setRoundTrips(json.round_trips || []);
        }
      } catch {}
      try {
        const lJson = await (await fetch(`${API_CONFIG.BASE_URL}/api/system/logs`, {
          headers: { ...API_CONFIG.authHeaders() },
        })).json();
        if (!cancelled) setLogs(lJson.logs || []);
      } catch {}
    };
    syncAndFetch();
    const logInt = setInterval(async () => {
      try {
        const lJson = await (await fetch(`${API_CONFIG.BASE_URL}/api/system/logs`, {
          headers: { ...API_CONFIG.authHeaders() },
        })).json();
        if (!cancelled) setLogs(lJson.logs || []);
      } catch {}
    }, 5000);
    return () => {
      cancelled = true;
      clearInterval(logInt);
    };
  }, [modeFilter]);

  useEffect(() => {
    const el = logBoxRef.current;
    if (el && stickToBottom.current) el.scrollTop = el.scrollHeight;
  }, [logs]);

  const closedTrips = roundTrips.filter(r => r.status === "CLOSED");
  const sells   = trades.filter(t => t.action === "SELL");
  const totalClosed = closedTrips.length > 0 ? closedTrips.length : sells.length;
  const pnl     = closedTrips.length > 0
    ? closedTrips.reduce((s, r) => s + (r.net_pnl || 0), 0)
    : sells.reduce((s, t) => s + (t.pnl || 0), 0);
  const wins    = closedTrips.length > 0
    ? closedTrips.filter(r => (r.net_pnl || 0) > 0).length
    : sells.filter(t => t.pnl > 0).length;
  const acc     = totalClosed > 0 ? ((wins / totalClosed) * 100).toFixed(1) : "0.0";

  const engineMode = typeof health?.active_mode === "string" ? health.active_mode.toUpperCase() : null;
  const llm = (health?.llm_status ?? null) as { healthy?: boolean; active_providers?: string[] } | null;
  const errors = Array.isArray(health?.errors) ? (health.errors as string[]) : [];

  return (
    <div className="flex min-h-screen flex-col bg-canvas text-fg">
      <header className="sticky top-0 z-20 flex h-14 shrink-0 items-center justify-between gap-3 border-b border-line bg-surface/90 px-4 backdrop-blur">
        <div className="flex min-w-0 items-center gap-3">
          <Link
            href="/"
            className="inline-flex h-8 items-center gap-1.5 rounded-md border border-line px-2.5 text-[12px] font-medium text-fg-2 transition-colors hover:bg-surface-3 hover:text-fg"
          >
            <ArrowLeft size={14} /> Dashboard
          </Link>
          <span className="h-6 w-px bg-line" />
          <div className="flex size-9 shrink-0 items-center justify-center overflow-hidden rounded-full border border-line bg-white p-0.5 shadow-xs">
            <img src="/jini-logo.png" alt="JINI Logo" className="size-full rounded-full object-contain" />
          </div>
          <div className="min-w-0 leading-none">
            <div className="truncate text-[13px] font-semibold tracking-tight text-fg">Analytics &amp; diagnostics</div>
            <div className="mt-1 truncate text-[10.5px] text-muted">Engine audit · subsystem health · log stream</div>
          </div>
        </div>
        <div className="flex items-center gap-2">
          {engineMode && (
            <Badge tone={engineMode === "LIVE" ? "down" : "accent"} dot>
              Engine {engineMode === "LIVE" ? "live" : "paper"}
            </Badge>
          )}
          {typeof health?.is_market_open === "boolean" && (
            <Badge
              tone={health.is_market_open ? "up" : "neutral"}
              dot
              title={typeof health.market_session === "string" ? humanize(health.market_session) : undefined}
            >
              {health.is_market_open ? "Market open" : "Market closed"}
            </Badge>
          )}
          <IconButton title={theme === "dark" ? "Switch to light theme" : "Switch to dark theme"} onClick={toggleTheme}>
            {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
          </IconButton>
        </div>
      </header>

      <main className="mx-auto grid w-full max-w-[1680px] flex-1 grid-cols-1 gap-3 p-3 lg:grid-cols-[320px_minmax(0,1fr)]">
        <div className="space-y-3">
          <Card className="overflow-hidden">
            <PanelHeader icon={<Filter size={13} />} title="Mode filter" />
            <div className="p-3">
              <Segmented
                className="w-full [&>button]:flex-1"
                value={modeFilter || "LIVE"}
                onChange={(m) => {
                  userOverrodeFilter.current = true;
                  setModeFilter(m);
                }}
                options={[
                  { value: "ALL", label: "All" },
                  { value: "PAPER", label: "Paper" },
                  { value: "LIVE", label: "Live" },
                ]}
              />
            </div>
          </Card>

          <Card className="overflow-hidden">
            <PanelHeader
              icon={<TrendingUp size={13} />}
              title="Performance"
              meta={<span className="num text-[10.5px] text-muted">{trades.length} tickets</span>}
            />
            <div className="grid grid-cols-2 gap-px bg-line">
              <Stat
                className="bg-surface p-3"
                label="Realized P&L"
                value={fmtInrSigned(pnl)}
                tone={pnl > 0 ? "up" : pnl < 0 ? "down" : "neutral"}
                valueClassName="text-[18px]"
              />
              <Stat className="bg-surface p-3" label="Win rate" value={`${acc}%`} valueClassName="text-[18px]" />
              <Stat className="bg-surface p-3" label="Profitable" value={`${wins} / ${totalClosed}`} sub="closed round trips" />
              <Stat className="bg-surface p-3" label="Order tickets" value={trades.length} sub={`${sells.length} exits`} />
            </div>
          </Card>

          <Card className="overflow-hidden">
            <PanelHeader icon={<ShieldCheck size={13} />} title="Subsystem health" />
            <div className="px-3 py-1">
              {health ? (
                <>
                  <div className="divide-y divide-line">
                    <HealthRow label="SQLite ledger" detail="trading_records.db" status={health.database_connected as boolean} />
                    <HealthRow label="Redis store" detail="falls back to in-memory" status={health.redis_connected as boolean} />
                    <HealthRow label="Market data feed" detail="live ticks cached" status={health.data_receiving as boolean} />
                    {typeof health.live_poller_active === "boolean" && (
                      <HealthRow label="NSE · Groww poller" status={health.live_poller_active} soft />
                    )}
                    {typeof health.upstox_token_valid === "boolean" && (
                      <HealthRow label="Upstox analytics" detail="optional enrichment" status={health.upstox_token_valid} soft />
                    )}
                    <HealthRow
                      label="Execution broker"
                      detail={typeof health.live_broker === "string" ? humanize(health.live_broker) : undefined}
                      status={health.broker_configured as boolean}
                    />
                    {llm && typeof llm.healthy === "boolean" && (
                      <HealthRow
                        label="LLM providers"
                        detail={llm.active_providers?.length ? llm.active_providers.join(" · ") : "none active"}
                        status={llm.healthy}
                        soft
                      />
                    )}
                  </div>
                  {(typeof health.daily_trades_count === "number" || typeof health.is_halted === "boolean") && (
                    <div className="mt-1 grid grid-cols-3 gap-2 border-t border-line py-2.5">
                      <Stat label="Trades today" value={isNum(health.daily_trades_count) ? health.daily_trades_count : "—"} />
                      <Stat
                        label="Day P&L"
                        value={isNum(health.daily_pnl) ? fmtInrSigned(health.daily_pnl) : "—"}
                        tone={isNum(health.daily_pnl) && health.daily_pnl !== 0 ? (health.daily_pnl > 0 ? "up" : "down") : "neutral"}
                      />
                      <Stat
                        label="Engine"
                        value={health.is_halted ? "Halted" : health.new_entries_allowed === false ? "No entries" : "Armed"}
                        tone={health.is_halted ? "down" : health.new_entries_allowed === false ? "warn" : "up"}
                      />
                    </div>
                  )}
                  {errors.length > 0 && (
                    <div className="mb-3 mt-1 space-y-1 rounded-md border border-warn/25 bg-warn/10 p-2.5">
                      <p className="text-[11px] font-semibold text-warn">Active warnings</p>
                      {errors.map((e, i) => (
                        <p key={i} className="text-[11px] leading-snug text-fg-2">{e}</p>
                      ))}
                    </div>
                  )}
                </>
              ) : (
                <div className="flex items-center gap-2 py-5 text-muted">
                  <Loader2 size={13} className="animate-spin text-accent" />
                  <span className="text-[11.5px]">Polling subsystems…</span>
                </div>
              )}
            </div>
          </Card>
        </div>

        <div className="min-w-0 space-y-3">
          <Card className="overflow-hidden">
            <PanelHeader
              icon={<ScrollText size={13} />}
              title="Order ticket ledger"
              meta={<span className="num text-[10.5px] text-muted">{trades.length} records</span>}
            />
            <div className="overflow-auto" style={{ maxHeight: 460 }}>
              <table className="w-full text-[11.5px]">
                <thead className="sticky top-0 z-10 bg-surface-2">
                  <tr className="border-b border-line">
                    {["Time", "Mode", "Action", "Instrument", "Fill", "Live LTP", "Conf.", "P&L", "Rationale"].map((h, i) => (
                      <th
                        key={h}
                        className={cx(
                          "caps whitespace-nowrap px-3 py-2 font-medium text-muted",
                          i >= 4 && i <= 7 ? "text-right" : "text-left",
                        )}
                      >
                        {h}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-line">
                  {trades.map((t, i) => (
                    <tr key={i} className="transition-colors hover:bg-surface-3/65">
                      <td className="num whitespace-nowrap px-3 py-2 text-[11px] text-muted">
                        {t.timestamp && !Number.isNaN(Date.parse(t.timestamp))
                          ? format(new Date(t.timestamp), "MMM dd, HH:mm:ss")
                          : "—"}
                      </td>
                      <td className="px-3 py-2">
                        <Badge tone={t.mode === "LIVE" ? "down" : "accent"}>{t.mode === "LIVE" ? "Live" : humanize(t.mode)}</Badge>
                      </td>
                      <td className={cx("px-3 py-2 font-semibold", t.action === "BUY" ? "text-up" : "text-down")}>
                        {t.action === "BUY" ? "Buy" : t.action === "SELL" ? "Sell" : humanize(t.action)}
                      </td>
                      <td className="num whitespace-nowrap px-3 py-2 font-medium text-fg">{t.symbol}</td>
                      <td className="num px-3 py-2 text-right text-fg">{fmtInr(t.price)}</td>
                      <td className="num px-3 py-2 text-right text-info">
                        {typeof t.current_ltp === "number" && t.current_ltp > 0 ? fmtInr(t.current_ltp) : "—"}
                      </td>
                      <td className="num px-3 py-2 text-right text-fg-2">{isNum(t.confidence) ? `${fmt(t.confidence, 0)}%` : "—"}</td>
                      <td
                        className={cx(
                          "num whitespace-nowrap px-3 py-2 text-right font-semibold",
                          t.action !== "SELL" ? "text-faint" : t.pnl > 0 ? "text-up" : t.pnl < 0 ? "text-down" : "text-fg-2",
                        )}
                      >
                        {t.action === "SELL" ? fmtInrSigned(t.pnl) : "—"}
                      </td>
                      <td className="min-w-[240px] max-w-[380px] px-3 py-2 text-muted">
                        <ExpandableText text={t.reason} lines={2} minChars={60} />
                      </td>
                    </tr>
                  ))}
                  {trades.length === 0 && (
                    <tr>
                      <td colSpan={9} className="py-12 text-center text-[12px] text-muted">
                        No order tickets match this filter.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </Card>

          <Card className="overflow-hidden">
            <PanelHeader
              icon={<Activity size={13} />}
              title="Log stream"
              meta={<span className="num text-[10.5px] text-muted">trading_engine.log · last {logs.length} lines</span>}
              actions={
                <span className="flex items-center gap-1.5 text-[11px] text-muted">
                  <span className="live-dot" /> Streaming
                </span>
              }
            />
            <div
              ref={logBoxRef}
              onScroll={(e) => {
                const el = e.currentTarget;
                stickToBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
              }}
              className="num overflow-y-auto bg-surface px-3 py-2 text-[11px] leading-relaxed"
              style={{ height: 280 }}
            >
              {logs.length === 0 ? (
                <span className="italic text-faint">Awaiting engine logs…</span>
              ) : (
                logs.map((log, i) => (
                  <div key={i} className={cx("whitespace-pre-wrap break-words py-px transition-colors hover:text-fg", logTone(log))}>
                    <span className="mr-2 select-none text-faint">›</span>
                    {log}
                  </div>
                ))
              )}
            </div>
          </Card>
        </div>
      </main>
    </div>
  );
}
