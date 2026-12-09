"use client";

import React, { useEffect, useState } from "react";
import { Radio, Database, Cpu, ShieldCheck, ShieldOff, Activity, Clock } from "lucide-react";
import { MarketStateData } from "@/types/market";
import { cx } from "@/components/ui/primitives";

interface FooterStatusBarProps {
  connected: boolean;
  tradingMode?: string;
  hasPositions?: boolean;
  isHalted?: boolean;
  marketState?: MarketStateData | null;
}

function Item({
  icon,
  tone = "muted",
  title,
  className,
  children,
}: {
  icon: React.ReactNode;
  tone?: "muted" | "up" | "warn" | "down" | "accent";
  title?: string;
  className?: string;
  children: React.ReactNode;
}) {
  const toneCls =
    tone === "up" ? "text-up" : tone === "warn" ? "text-warn" : tone === "down" ? "text-down" : tone === "accent" ? "text-accent" : "text-muted";
  return (
    <div className={cx("flex items-center gap-1.5 whitespace-nowrap", className)} title={title}>
      <span className={toneCls}>{icon}</span>
      <span>{children}</span>
    </div>
  );
}

function useIstClock() {
  const [now, setNow] = useState("");
  useEffect(() => {
    const fmt = new Intl.DateTimeFormat("en-GB", {
      timeZone: "Asia/Kolkata",
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
    const tick = () => setNow(fmt.format(new Date()));
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, []);
  return now;
}

export function FooterStatusBar({ connected, tradingMode = "PAPER", isHalted = false, marketState }: FooterStatusBarProps) {
  const clock = useIstClock();
  const ds = marketState?.data_sources;
  const redisOnline = ds?.redis_connected ?? false;
  const upstoxConnected = ds?.upstox_ws?.connected ?? false;
  const upstoxTokenValid = ds?.upstox_ws?.token_valid ?? false;
  const llmStatus = ds?.llm_status;
  const feedLabel = upstoxConnected ? "Upstox WebSocket" : upstoxTokenValid ? "Upstox REST + NSE" : "NSE + Groww + Yahoo";
  const llmLabel = llmStatus?.healthy
    ? `${(llmStatus.active_providers || []).join(" + ")} · RAG`
    : llmStatus?.action_required
      ? (llmStatus?.configured_cloud_count || 0) > 0
        ? "Key auth error (.env)"
        : "Add an LLM key (.env)"
      : llmStatus?.transient_warning
        ? "Retrying provider"
        : "Warming up";
  const isLive = tradingMode === "LIVE";

  return (
    <footer className="flex h-7 shrink-0 select-none items-center justify-between gap-4 border-t border-line bg-surface px-3 text-[11px] text-fg-2">
      <div className="flex min-w-0 items-center gap-4 overflow-hidden">
        <Item icon={<Radio size={12} />} tone={upstoxConnected ? "up" : "warn"} title="Market data feed">
          <span className="text-muted">Feed</span> {feedLabel}
        </Item>
        <Item icon={<Database size={12} />} tone={redisOnline ? "up" : "warn"} title="State cache">
          <span className="text-muted">Cache</span> {redisOnline ? "Redis" : "In-memory"}
        </Item>
        <Item
          icon={<Cpu size={12} />}
          tone={llmStatus?.healthy ? "up" : "warn"}
          title={llmStatus?.action_required || llmStatus?.transient_warning || "AI analysis providers (advisory)"}
          className="hidden md:flex"
        >
          <span className="text-muted">AI</span> {llmLabel}
        </Item>
      </div>

      <div className="flex shrink-0 items-center gap-4">
        <Item icon={<span className={cx("block size-1.5 rounded-full", isLive ? "bg-down animate-pulse" : "bg-accent")} />}>
          <span className={cx("font-medium", isLive ? "text-down" : "text-fg")}>{isLive ? "Live trading" : "Paper trading"}</span>
        </Item>
        <Item
          icon={isHalted ? <ShieldOff size={12} /> : <ShieldCheck size={12} />}
          tone={isHalted ? "down" : "up"}
          className="hidden sm:flex"
        >
          {isHalted ? "Engine halted" : "Risk guards armed"}
        </Item>
        <Item icon={<Activity size={12} />} tone={connected ? "up" : "down"}>
          {connected ? "Stream live · 1s" : "Stream offline"}
        </Item>
        <Item icon={<Clock size={12} />} className="hidden sm:flex">
          <span className="num text-fg">{clock || "--:--:--"}</span> <span className="text-muted">IST</span>
        </Item>
      </div>
    </footer>
  );
}
