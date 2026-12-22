"use client";

import React, { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { RefreshCw, Maximize2, Minimize2, RotateCcw, ChartCandlestick, ChartArea, Loader2, Target, ShieldCheck, Crosshair, X } from "lucide-react";
import {
  createChart,
  CandlestickSeries,
  AreaSeries,
  HistogramSeries,
  LineSeries,
  ColorType,
  CrosshairMode,
  LineStyle,
  IChartApi,
  ISeriesApi,
  IPriceLine,
  TickMarkType,
  UTCTimestamp,
  Time,
} from "lightweight-charts";
import { API_CONFIG } from "@/config/api";
import { MarketStateData, LLMDecisionContract, Position } from "@/types/market";
import { resolveSpotEqVwap } from "@/utils/healthEvaluator";
import type { ThemeName } from "@/hooks/useTheme";
import { Badge, ChipToggle, IconButton, Segmented, cx } from "@/components/ui/primitives";
import { fmt, fmtInr, fmtInrSigned, fmtPct, fmtSigned } from "@/utils/format";

export interface ChartTargetUpdatePayload {
  symbol: string;
  stop_loss?: number | null;
  take_profit?: number | null;
  trailing_offset?: number | null;
  structural_index_stop?: number | null;
  reset_auto?: boolean;
}

interface CenterChartProps {
  marketState?: MarketStateData | null;
  positions?: Record<string, Position> | null;
  lastDecision?: LLMDecisionContract | null;
  tradingMode?: string;
  theme?: ThemeName;
  isMaximized?: boolean;
  focusSymbolReq?: { symbol: string; nonce: number } | null;
  onToggleMaximize?: () => void;
  onUpdateTargets?: (payload: ChartTargetUpdatePayload) => Promise<boolean>;
}

const CHART_PALETTE = {
  dark: {
    bg: "#0e131a",
    text: "#7f8c9c",
    grid: "rgba(127, 140, 156, 0.07)",
    border: "#1d2633",
    crosshair: "#4e5a69",
    crosshairLabel: "#253041",
    up: "#2ebd85",
    down: "#f6465d",
    volUp: "rgba(46, 189, 133, 0.28)",
    volDown: "rgba(246, 70, 93, 0.28)",
    area: "#4f8cff",
    areaTop: "rgba(79, 140, 255, 0.28)",
    areaBottom: "rgba(79, 140, 255, 0.02)",
    vwap: "#f0b90b",
    levels: "#a78bfa",
    orb: "#38bdf8",
  },
  light: {
    bg: "#ffffff",
    text: "#475569",
    grid: "rgba(15, 23, 42, 0.045)",
    border: "#e2e8f0",
    crosshair: "#94a3b8",
    crosshairLabel: "#0f172a",
    up: "#047857",
    down: "#dc2626",
    volUp: "rgba(4, 120, 87, 0.24)",
    volDown: "rgba(220, 38, 38, 0.24)",
    area: "#1d4ed8",
    areaTop: "rgba(29, 78, 216, 0.18)",
    areaBottom: "rgba(29, 78, 216, 0.01)",
    vwap: "#b45309",
    levels: "#6d28d9",
    orb: "#0369a1",
  },
} as const;

const SYMBOL_LABEL: Record<"NIFTY50" | "BANKNIFTY" | "INDIAVIX", string> = {
  NIFTY50: "NIFTY 50",
  BANKNIFTY: "BANK NIFTY",
  INDIAVIX: "INDIA VIX",
};

type IndexTab = string;
type TimeframeKey = "1m" | "3m" | "5m" | "15m" | "30m" | "1h" | "1d" | "1wk";
type RangeKey = "1D" | "5D" | "1M" | "6M" | "1Y" | "5Y" | "MAX";
type DragTargetKind = "sl" | "tp" | "spot_stop" | "spot_opt_sl" | "spot_opt_tp";

interface DragHandleMeta {
  kind: DragTargetKind;
  label: string;
  price: number;
  line: IPriceLine;
  color: string;
}

function prettyTabLabel(sym: string): string {
  if (sym in SYMBOL_LABEL) return SYMBOL_LABEL[sym as keyof typeof SYMBOL_LABEL];
  const m = sym.match(/^OPT:([A-Z]+):(\d+)(CE|PE)$/i);
  return m ? `${m[1].toUpperCase()} ${m[2]} ${m[3].toUpperCase()}` : sym;
}

function alignIstBucket(unixSec: number, tfSec: number): number {
  const istParts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(new Date(unixSec * 1000));
  const y = istParts.find((p) => p.type === "year")?.value ?? "2026";
  const mo = istParts.find((p) => p.type === "month")?.value ?? "01";
  const d = istParts.find((p) => p.type === "day")?.value ?? "01";
  const open0915 = Math.floor(Date.parse(`${y}-${mo}-${d}T09:15:00+05:30`) / 1000);
  if (!Number.isFinite(open0915)) return Math.floor(unixSec / tfSec) * tfSec;
  const diff = Math.max(0, unixSec - open0915);
  return open0915 + Math.floor(diff / tfSec) * tfSec;
}

interface Candle {
  timestamp: number;
  time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

interface CrosshairLegend {
  timeLabel: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  changePct: number;
}

const TIMEFRAMES: TimeframeKey[] = ["1m", "3m", "5m", "15m", "30m", "1h", "1d", "1wk"];
const RANGES: RangeKey[] = ["1D", "5D", "1M", "6M", "1Y", "5Y", "MAX"];

const DEFAULT_RANGE_FOR_TF: Record<TimeframeKey, RangeKey> = {
  "1m": "1D",
  "3m": "1D",
  "5m": "5D",
  "15m": "1M",
  "30m": "1M",
  "1h": "6M",
  "1d": "1Y",
  "1wk": "5Y",
};

const DEFAULT_TF_FOR_RANGE: Record<RangeKey, TimeframeKey> = {
  "1D": "1m",
  "5D": "5m",
  "1M": "15m",
  "6M": "1h",
  "1Y": "1d",
  "5Y": "1wk",
  "MAX": "1wk",
};

const TF_SECONDS: Partial<Record<TimeframeKey, number>> = {
  "1m": 60,
  "3m": 180,
  "5m": 300,
  "15m": 900,
  "30m": 1800,
  "1h": 3600,
};

const FMT_YEAR = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", year: "numeric" });
const FMT_MONTH = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", month: "short" });
const FMT_DAY_MONTH = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", day: "2-digit", month: "short" });
const FMT_TIME = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", hour: "2-digit", minute: "2-digit", hour12: false });
const FMT_LONG_DT = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", day: "2-digit", month: "short", year: "2-digit" });
const FMT_SHORT_DT = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", hour12: false });
const FMT_IST_DATE = new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Kolkata", year: "numeric", month: "2-digit", day: "2-digit" });
const FMT_IST_HM = new Intl.DateTimeFormat("en-IN", { timeZone: "Asia/Kolkata", hour: "2-digit", minute: "2-digit", hour12: false });

function getIstDateKey(unixSec: number): string {
  return FMT_IST_DATE.format(new Date(unixSec * 1000));
}

function getIstWeekday(unixSec: number): number {
  const [y, m, d] = getIstDateKey(unixSec).split("-").map(Number);
  if (!Number.isFinite(y) || !Number.isFinite(m) || !Number.isFinite(d)) return 1;
  return new Date(Date.UTC(y, m - 1, d)).getUTCDay();
}

function isFlatSyntheticSession(bars: Candle[]): boolean {
  if (bars.length === 0 || bars.length > 24) return false;
  let minLow = Infinity;
  let maxHigh = -Infinity;
  for (const b of bars) {
    if (b.low < minLow) minLow = b.low;
    if (b.high > maxHigh) maxHigh = b.high;
    if (b.volume > 0 || Math.abs(b.high - b.low) >= 0.05) return false;
  }
  return maxHigh - minLow < 0.1;
}

function getIstMinutesOfDay(unixSec: number): number {
  const parts = FMT_IST_HM.formatToParts(new Date(unixSec * 1000));
  const h = Number(parts.find((p) => p.type === "hour")?.value ?? 0);
  const m = Number(parts.find((p) => p.type === "minute")?.value ?? 0);
  return h * 60 + m;
}

function formatIstAxisTick(time: Time, tickMarkType: TickMarkType): string {
  if (typeof time !== "number") return String(time);
  const date = new Date(time * 1000);
  if (tickMarkType === 0) return FMT_YEAR.format(date);
  if (tickMarkType === 1) return FMT_MONTH.format(date);
  if (tickMarkType === 2) return FMT_DAY_MONTH.format(date);
  return FMT_TIME.format(date);
}

function formatIstTime(unixSec: number, isLongTerm: boolean): string {
  const date = new Date(unixSec * 1000);
  return isLongTerm ? FMT_LONG_DT.format(date) : FMT_SHORT_DT.format(date);
}

function sanitizeBars(raw: Candle[]): Candle[] {
  const byTs = new Map<number, Candle>();
  for (const bar of raw) {
    if (!bar) continue;
    let ts = Number(bar.timestamp);
    if (!Number.isFinite(ts) || ts <= 0) continue;
    if (ts > 1e12) ts = Math.floor(ts / 1000);
    const o = Number(bar.open);
    const c = Number(bar.close);
    if (!Number.isFinite(o) || !Number.isFinite(c) || o <= 0 || c <= 0) continue;
    const rawH = Number(bar.high || 0);
    const rawL = Number(bar.low || 0);
    const h = Math.max(o, c, Number.isFinite(rawH) && rawH > 0 ? rawH : o);
    const l = Math.min(o, c, Number.isFinite(rawL) && rawL > 0 ? rawL : o);
    const v = Math.max(0, Math.round(Number(bar.volume || 0)));
    const prev = byTs.get(ts);
    if (!prev) {
      byTs.set(ts, { ...bar, timestamp: ts, open: o, high: h, low: l, close: c, volume: v });
    } else {
      byTs.set(ts, {
        ...prev,
        high: Math.max(prev.high, h),
        low: Math.min(prev.low, l),
        close: c,
        volume: Math.max(prev.volume, v),
      });
    }
  }
  return Array.from(byTs.values()).sort((a, b) => a.timestamp - b.timestamp);
}

export function CenterChart({
  marketState,
  positions,
  theme = "dark",
  isMaximized = false,
  focusSymbolReq,
  onToggleMaximize,
  onUpdateTargets,
}: CenterChartProps) {
  const palette = CHART_PALETTE[theme];
  const [activeTab, setActiveTab] = useState<IndexTab>("NIFTY50");
  const [chartType, setChartType] = useState<"candle" | "area">("candle");
  const [timeframe, setTimeframe] = useState<TimeframeKey>("1m");
  const [range, setRange] = useState<RangeKey>("1D");
  const [showVWAP, setShowVWAP] = useState(true);
  const [showLevels, setShowLevels] = useState(true);
  const [showOrb, setShowOrb] = useState(true);
  const [autoScaleY, setAutoScaleY] = useState(true);

  const [candles, setCandles] = useState<Candle[]>([]);
  const [hovered, setHovered] = useState<CrosshairLegend | null>(null);
  const [liveLegendBar, setLiveLegendBar] = useState<{ key: string; bar: Candle } | null>(null);
  const [loading, setLoading] = useState(false);
  const [feedSource, setFeedSource] = useState<string>("EXCHANGE");
  const [placeMode, setPlaceMode] = useState<DragTargetKind | null>(null);
  const [hoverTargetLabel, setHoverTargetLabel] = useState<string | null>(null);
  const [dragHud, setDragHud] = useState<{ kind: DragTargetKind; title: string; price: number; pnlText: string; valid: boolean } | null>(null);
  const [savingTarget, setSavingTarget] = useState(false);

  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const mainSeriesRef = useRef<ISeriesApi<"Candlestick"> | ISeriesApi<"Area"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const vwapSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const priceLinesRef = useRef<IPriceLine[]>([]);
  const dragHandlesRef = useRef<DragHandleMeta[]>([]);
  const activeDragRef = useRef<{
    kind: DragTargetKind;
    origPrice: number;
    curPrice: number;
    line: IPriceLine;
    title: string;
    valid: boolean;
  } | null>(null);
  const previewLineRef = useRef<IPriceLine | null>(null);
  const placeModeRef = useRef<DragTargetKind | null>(null);
  const shouldFitNextDataRef = useRef(true);
  const lastViewKeyRef = useRef("");
  const lastSessionDateRef = useRef("");
  const candlesCacheRef = useRef<Map<string, { candles: Candle[]; source: string; fetchedAt: number }>>(new Map());
  const abortRef = useRef<AbortController | null>(null);
  const isLongTermRef = useRef(false);
  const liveBarsByKeyRef = useRef<Map<string, { ts: number; open: number; high: number; low: number; close: number; volume: number }>>(new Map());
  const lastPlottedTsRef = useRef<number>(0);
  const serverOffsetSecRef = useRef<number>(0);

  const openPosEntries = useMemo(
    () =>
      Object.entries(positions || {}).filter(
        ([, p]) => p && Math.abs(p.net_qty ?? p.qty ?? 0) > 0,
      ),
    [positions],
  );
  const isOptionChart = activeTab.startsWith("OPT:");

  useEffect(() => {
    placeModeRef.current = placeMode;
  }, [placeMode]);

  useEffect(() => {
    if (!focusSymbolReq?.symbol) return;
    const t = setTimeout(() => {
      setActiveTab(focusSymbolReq.symbol);
      if (timeframe === "1d" || timeframe === "1wk") {
        setTimeframe("1m");
        setRange("1D");
      }
    }, 0);
    return () => clearTimeout(t);
  }, [focusSymbolReq, timeframe]);

  useEffect(() => {
    if (!isOptionChart) return;
    const stillOpen = openPosEntries.some(([s]) => s === activeTab);
    if (!stillOpen) {
      const fallback = activeTab.includes("BANK") ? "BANKNIFTY" : "NIFTY50";
      const t = setTimeout(() => {
        setActiveTab(fallback);
        setPlaceMode(null);
      }, 0);
      return () => clearTimeout(t);
    }
  }, [isOptionChart, activeTab, openPosEntries]);

  const activePosEntry = useMemo(() => {
    if (isOptionChart) {
      return openPosEntries.find(([s]) => s === activeTab) ?? null;
    }
    if (activeTab === "NIFTY50") {
      return openPosEntries.find(([s]) => !s.toUpperCase().includes("BANK")) ?? null;
    }
    if (activeTab === "BANKNIFTY") {
      return openPosEntries.find(([s]) => s.toUpperCase().includes("BANK")) ?? null;
    }
    return null;
  }, [isOptionChart, activeTab, openPosEntries]);

  const ind = marketState?.indices;
  const nifty = ind?.NIFTY50;
  const bank = ind?.BANKNIFTY;
  const vix = ind?.INDIAVIX;
  const prevOHLC = marketState?.prev_ohlc;
  const orb = nifty?.orb_trend_day;
  const orbHigh = orb?.or_high ?? 0;
  const orbLow = orb?.or_low ?? 0;

  const isLongTerm = !isOptionChart && (timeframe === "1d" || timeframe === "1wk");
  useEffect(() => {
    isLongTermRef.current = isLongTerm;
  }, [isLongTerm]);

  useEffect(() => {
    if (candles.length === 0 && typeof marketState?.timestamp === "number" && marketState.timestamp > 0) {
      serverOffsetSecRef.current = marketState.timestamp - Date.now() / 1000;
    }
  }, [candles.length, marketState?.timestamp]);

  const currentLTP = useMemo(() => {
    if (isOptionChart) {
      const p = activePosEntry?.[1];
      const chainPrefix = activeTab.includes("BANK") ? "BANKNIFTY" : "NIFTY";
      const strikeTok = activeTab.split(":").pop() || "";
      const chainLtp = marketState?.options_data?.chain?.[chainPrefix]?.[strikeTok]?.ltp;
      return p?.current_ltp || chainLtp || p?.avg_price || 0;
    }
    if (activeTab === "NIFTY50") return nifty?.ltp ?? 0;
    if (activeTab === "BANKNIFTY") return bank?.ltp ?? 0;
    return vix?.ltp ?? 0;
  }, [isOptionChart, activePosEntry, activeTab, marketState?.options_data?.chain, nifty?.ltp, bank?.ltp, vix?.ltp]);

  const currentVWAP = activeTab === "NIFTY50" ? (nifty?.vwap ?? 0) : activeTab === "BANKNIFTY" ? (bank?.vwap ?? 0) : 0;
  const futuresPremium = useMemo(() => {
    if (activeTab === "NIFTY50") {
      if (typeof nifty?.futures_premium === "number") return nifty.futures_premium;
      if ((nifty?.futures_ltp ?? 0) > 0 && (nifty?.ltp ?? 0) > 0) return (nifty?.futures_ltp ?? 0) - (nifty?.ltp ?? 0);
    } else if (activeTab === "BANKNIFTY") {
      if (typeof bank?.futures_premium === "number") return bank.futures_premium;
      if ((bank?.futures_ltp ?? 0) > 0 && (bank?.ltp ?? 0) > 0) return (bank?.futures_ltp ?? 0) - (bank?.ltp ?? 0);
    }
    return 0;
  }, [activeTab, nifty?.futures_premium, nifty?.futures_ltp, nifty?.ltp, bank?.futures_premium, bank?.futures_ltp, bank?.ltp]);
  const spotEquivalentVWAP = useMemo(() => {
    const activeIdx = activeTab === "NIFTY50" ? nifty : activeTab === "BANKNIFTY" ? bank : null;
    return resolveSpotEqVwap(activeIdx);
  }, [activeTab, nifty, bank]);

  // Scope 1D strictly to active/latest real NSE cash session [09:15..15:29 IST], ignoring weekend/holiday flat ticks
  const displayedCandles = useMemo(() => {
    if (candles.length === 0) return candles;
    const weekdayBars = isLongTerm
      ? candles
      : candles.filter((c) => {
          const wd = getIstWeekday(c.timestamp);
          return wd !== 0 && wd !== 6;
        });
    const sessionSource = weekdayBars.length > 0 ? weekdayBars : candles;
    const regularBars = isLongTerm
      ? sessionSource
      : sessionSource.filter((c) => {
          const m = getIstMinutesOfDay(c.timestamp);
          return m >= 9 * 60 + 15 && m < 15 * 60 + 30;
        });
    const base = regularBars.length > 0 ? regularBars : sessionSource;
    if (range !== "1D" || isLongTerm) return base;

    const datesInOrder: string[] = [];
    for (const bar of base) {
      const d = getIstDateKey(bar.timestamp);
      if (datesInOrder[datesInOrder.length - 1] !== d) datesInOrder.push(d);
    }
    if (datesInOrder.length <= 1) return base;

    for (let i = datesInOrder.length - 1; i >= 0; i--) {
      const candidateBars = base.filter((b) => getIstDateKey(b.timestamp) === datesInOrder[i]);
      if (candidateBars.length >= 2 && !isFlatSyntheticSession(candidateBars)) {
        return candidateBars;
      }
    }

    const latestBars = base.filter((b) => getIstDateKey(b.timestamp) === datesInOrder[datesInOrder.length - 1]);
    return latestBars;
  }, [candles, range, isLongTerm]);

  // Compute continuous intraday VWAP curve (real volume-weighted when vol>0, or session-reset TWAP proxy for 0-volume NSE spot indices)
  const vwapSeriesData = useMemo(() => {
    if (isLongTerm || isOptionChart || activeTab === "INDIAVIX" || displayedCandles.length === 0) return [];
    let activeDate = "";
    let cumTPV = 0;
    let cumVol = 0;
    let cumTP = 0;
    let count = 0;
    const points: Array<{ time: UTCTimestamp; value: number }> = [];
    for (const c of displayedCandles) {
      const d = getIstDateKey(c.timestamp);
      if (d !== activeDate) {
        activeDate = d;
        cumTPV = 0;
        cumVol = 0;
        cumTP = 0;
        count = 0;
      }
      const tp = (c.high + c.low + c.close) / 3;
      const v = c.volume > 0 ? c.volume : 0;
      cumTPV += tp * v;
      cumVol += v;
      cumTP += tp;
      count += 1;
      const val = cumVol > 0 ? cumTPV / cumVol : cumTP / count;
      points.push({ time: c.timestamp as UTCTimestamp, value: Number(val.toFixed(2)) });
    }
    return points;
  }, [displayedCandles, isLongTerm, isOptionChart, activeTab]);
  const pdh = activeTab === "NIFTY50"
    ? (prevOHLC?.NIFTY50?.pdh ?? prevOHLC?.NIFTY50?.high ?? 0)
    : activeTab === "BANKNIFTY"
      ? (prevOHLC?.BANKNIFTY?.pdh ?? prevOHLC?.BANKNIFTY?.high ?? 0)
      : 0;
  const pdl = activeTab === "NIFTY50"
    ? (prevOHLC?.NIFTY50?.pdl ?? prevOHLC?.NIFTY50?.low ?? 0)
    : activeTab === "BANKNIFTY"
      ? (prevOHLC?.BANKNIFTY?.pdl ?? prevOHLC?.BANKNIFTY?.low ?? 0)
      : 0;

  const fetchCandles = useCallback(async (sym: IndexTab, tf: TimeframeKey, rng: RangeKey, forceRefresh = false) => {
    const key = `${sym}|${tf}|${rng}`;
    const longTf = tf === "1d" || tf === "1wk";
    const cached = candlesCacheRef.current.get(key);
    if (cached && cached.candles.length > 0) {
      setCandles(cached.candles);
      setFeedSource(cached.source);
      setLoading(false);
      const staleMs = longTf ? 120000 : 12000;
      if (!forceRefresh && (Date.now() - cached.fetchedAt) < staleMs) {
        return;
      }
    } else {
      setCandles([]);
      setLoading(true);
    }

    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    try {
      const res = await fetch(`${API_CONFIG.BASE_URL}/api/candles/${encodeURIComponent(sym)}?interval=${tf}&range=${rng}`, {
        headers: { ...API_CONFIG.authHeaders() },
        signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      if (res.ok) {
        const json = await res.json();
        if (typeof json.server_ts === "number" && json.server_ts > 0) {
          serverOffsetSecRef.current = json.server_ts - Date.now() / 1000;
        }
        const cleaned = sanitizeBars(json.candles || []);
        const srcLabel = (json.source || "EXCHANGE").toUpperCase();
        if (cleaned.length > 0) {
          candlesCacheRef.current.set(key, { candles: cleaned, source: srcLabel, fetchedAt: Date.now() });
          setCandles(cleaned);
          setFeedSource(srcLabel);
        }
      }
    } catch {
      // Preserve last rendered / cached series on abort or transient reconnect
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false);
      }
    }
  }, []);

  // Reload whenever symbol, timeframe, or range changes (toggling CANDLES <-> AREA uses existing candles cleanly)
  useEffect(() => {
    const viewKey = `${activeTab}|${timeframe}|${range}`;
    if (lastViewKeyRef.current !== viewKey) {
      shouldFitNextDataRef.current = true;
      lastViewKeyRef.current = viewKey;
      lastPlottedTsRef.current = 0;
    }

    const initTimer = setTimeout(() => {
      void fetchCandles(activeTab, timeframe, range, false);
    }, 0);

    const refreshMs = isLongTerm ? 120000 : 5000;
    const pollId = setInterval(() => {
      void fetchCandles(activeTab, timeframe, range, true);
    }, refreshMs);

    return () => {
      clearTimeout(initTimer);
      clearInterval(pollId);
      abortRef.current?.abort();
    };
  }, [activeTab, timeframe, range, isLongTerm, fetchCandles]);

  // Initialize & clean up Lightweight Charts canvas cleanly
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const pal = CHART_PALETTE[theme];
    const monoFamily =
      getComputedStyle(document.documentElement).getPropertyValue("--font-jetbrains").trim() ||
      "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
    const chart = createChart(container, {
      layout: {
        background: { type: ColorType.Solid, color: pal.bg },
        textColor: pal.text,
        fontSize: 10,
        fontFamily: monoFamily,
      },
      grid: {
        vertLines: { color: pal.grid },
        horzLines: { color: pal.grid },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: pal.crosshair, style: LineStyle.Dashed, labelBackgroundColor: pal.crosshairLabel },
        horzLine: { color: pal.crosshair, style: LineStyle.Dashed, labelBackgroundColor: pal.crosshairLabel },
      },
      rightPriceScale: {
        borderColor: pal.border,
        autoScale: true,
        scaleMargins: { top: 0.14, bottom: 0.2 },
      },
      timeScale: {
        borderColor: pal.border,
        timeVisible: !isLongTermRef.current,
        secondsVisible: false,
        rightOffset: 6,
        tickMarkFormatter: (time: Time, tickMarkType: TickMarkType) => formatIstAxisTick(time, tickMarkType),
      },
      localization: {
        timeFormatter: (t: Time) => (typeof t === "number" ? formatIstTime(t, isLongTermRef.current) : String(t)),
      },
      handleScroll: {
        mouseWheel: true,
        pressedMouseMove: true,
        horzTouchDrag: true,
        vertTouchDrag: true,
      },
      handleScale: {
        mouseWheel: true,
        pinch: true,
        axisPressedMouseMove: {
          time: true,
          price: true,
        },
        axisDoubleClickReset: {
          time: true,
          price: true,
        },
      },
    });

    const mainSeries =
      chartType === "candle"
        ? chart.addSeries(CandlestickSeries, {
            upColor: pal.up,
            downColor: pal.down,
            borderUpColor: pal.up,
            borderDownColor: pal.down,
            wickUpColor: pal.up,
            wickDownColor: pal.down,
          })
        : chart.addSeries(AreaSeries, {
            lineColor: pal.area,
            lineWidth: 2,
            topColor: pal.areaTop,
            bottomColor: pal.areaBottom,
          });

    const volSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "volume",
      priceLineVisible: false,
      lastValueVisible: false,
    });
    chart.priceScale("volume").applyOptions({
      scaleMargins: { top: 0.84, bottom: 0 },
    });

    const vwapSeries = chart.addSeries(LineSeries, {
      color: pal.vwap,
      lineWidth: 2,
      lineStyle: LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: true,
      title: "VWAP",
    });

    chartRef.current = chart;
    mainSeriesRef.current = mainSeries;
    volumeSeriesRef.current = volSeries;
    vwapSeriesRef.current = vwapSeries;
    shouldFitNextDataRef.current = true;

    const resizeObserver = new ResizeObserver((entries) => {
      if (!entries.length || !chartRef.current) return;
      const { width, height } = entries[0].contentRect;
      if (width > 0 && height > 0) {
        chartRef.current.applyOptions({ width: Math.floor(width), height: Math.floor(height) });
      }
    });
    resizeObserver.observe(container);

    return () => {
      resizeObserver.disconnect();
      priceLinesRef.current = [];
      chart.remove();
      chartRef.current = null;
      mainSeriesRef.current = null;
      volumeSeriesRef.current = null;
      vwapSeriesRef.current = null;
    };
  }, [chartType, theme]);

  // Update axis formatting immediately when switching between intraday and daily/weekly without recreating canvas
  useEffect(() => {
    chartRef.current?.applyOptions({
      timeScale: { timeVisible: !isLongTerm },
      localization: {
        timeFormatter: (t: Time) => (typeof t === "number" ? formatIstTime(t, isLongTerm) : String(t)),
      },
    });
  }, [isLongTerm]);

  // Populate historical/intraday candle + volume + VWAP curve whenever displayed candles change
  useEffect(() => {
    const mainSeries = mainSeriesRef.current;
    const volSeries = volumeSeriesRef.current;
    const vwapSeries = vwapSeriesRef.current;
    const chart = chartRef.current;
    if (!mainSeries || !volSeries || !chart || displayedCandles.length === 0) return;

    const activeDate = getIstDateKey(displayedCandles[displayedCandles.length - 1].timestamp);
    if (lastSessionDateRef.current !== `${activeTab}|${timeframe}|${range}|${activeDate}`) {
      lastSessionDateRef.current = `${activeTab}|${timeframe}|${range}|${activeDate}`;
      shouldFitNextDataRef.current = true;
    }

    if (chartType === "candle") {
      (mainSeries as ISeriesApi<"Candlestick">).setData(
        displayedCandles.map((c) => ({
          time: c.timestamp as UTCTimestamp,
          open: c.open,
          high: c.high,
          low: c.low,
          close: c.close,
        }))
      );
    } else {
      (mainSeries as ISeriesApi<"Area">).setData(
        displayedCandles.map((c) => ({
          time: c.timestamp as UTCTimestamp,
          value: c.close,
        }))
      );
    }

    const hasVolData = displayedCandles.some((c) => (c.volume || 0) > 0);
    volSeries.applyOptions({ visible: hasVolData });
    volSeries.setData(
      hasVolData
        ? displayedCandles.map((c) => ({
            time: c.timestamp as UTCTimestamp,
            value: c.volume || 0,
            color: c.close >= c.open ? palette.volUp : palette.volDown,
          }))
        : []
    );

    if (vwapSeries) {
      const showCurve = showVWAP && !isLongTerm && !isOptionChart && activeTab !== "INDIAVIX" && vwapSeriesData.length > 0;
      vwapSeries.applyOptions({ visible: showCurve });
      vwapSeries.setData(showCurve ? vwapSeriesData : []);
    }

    if (shouldFitNextDataRef.current) {
      chart.timeScale().fitContent();
      shouldFitNextDataRef.current = false;
    }

    // Preserve intra-minute live highs/lows across 5s REST refreshes instead of wiping the forming bar
    const viewKey = `${activeTab}|${timeframe}|${range}`;
    const latestApi = displayedCandles[displayedCandles.length - 1];
    const cachedLive = liveBarsByKeyRef.current.get(viewKey);
    if (cachedLive && cachedLive.ts < latestApi.timestamp) {
      liveBarsByKeyRef.current.delete(viewKey);
    } else if (cachedLive && marketState?.is_market_open) {
      const mergedLive =
        cachedLive.ts === latestApi.timestamp
          ? {
              ts: latestApi.timestamp,
              open: latestApi.open,
              high: Math.max(latestApi.high, cachedLive.high),
              low: Math.min(latestApi.low, cachedLive.low),
              close: cachedLive.close,
              volume: Math.max(latestApi.volume, cachedLive.volume),
            }
          : cachedLive;
      liveBarsByKeyRef.current.set(viewKey, mergedLive);
      const t = mergedLive.ts as UTCTimestamp;
      if (chartType === "candle") {
        (mainSeries as ISeriesApi<"Candlestick">).update({
          time: t,
          open: mergedLive.open,
          high: mergedLive.high,
          low: mergedLive.low,
          close: mergedLive.close,
        });
      } else {
        (mainSeries as ISeriesApi<"Area">).update({ time: t, value: mergedLive.close });
      }
    }
    lastPlottedTsRef.current = Math.max(
      latestApi.timestamp,
      liveBarsByKeyRef.current.get(viewKey)?.ts ?? 0,
    );

    const barMap = new Map<number, Candle>();
    displayedCandles.forEach((c) => barMap.set(c.timestamp, c));

    const handleCrosshairMove = (param: { time?: Time }) => {
      if (!param.time || typeof param.time !== "number") {
        setHovered(null);
        return;
      }
      const bar = barMap.get(param.time);
      if (!bar) {
        setHovered(null);
        return;
      }
      const chgPct = bar.open > 0 ? ((bar.close - bar.open) / bar.open) * 100 : 0;
      setHovered({
        timeLabel: formatIstTime(bar.timestamp, isLongTerm),
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume || 0,
        changePct: chgPct,
      });
    };

    chart.subscribeCrosshairMove(handleCrosshairMove);
    return () => {
      chart.unsubscribeCrosshairMove(handleCrosshairMove);
    };
  }, [displayedCandles, vwapSeriesData, showVWAP, activeTab, isOptionChart, timeframe, range, chartType, isLongTerm, marketState?.is_market_open, theme, palette]);

  // Live tick overlay onto active 09:15-aligned regular session bar using server clock (never mutates closed/yesterday candles)
  useEffect(() => {
    const mainSeries = mainSeriesRef.current;
    if (!mainSeries || displayedCandles.length === 0 || currentLTP <= 0 || !marketState?.is_market_open) return;
    const latest = displayedCandles[displayedCandles.length - 1];
    const tfSec = TF_SECONDS[timeframe];
    const serverNowSec = Math.floor(Date.now() / 1000 + serverOffsetSecRef.current);
    const serverHm = getIstMinutesOfDay(serverNowSec);
    if (!isLongTerm && (serverHm < 9 * 60 + 15 || serverHm >= 15 * 60 + 30)) return;

    const activeViewKey = `${activeTab}|${timeframe}|${range}`;
    const existingLive = liveBarsByKeyRef.current.get(activeViewKey);
    let targetTs = latest.timestamp;
    let barOpen = latest.open;
    let barHigh = Math.max(latest.high, currentLTP);
    let barLow = Math.min(latest.low, currentLTP);

    if (tfSec) {
      const serverDate = getIstDateKey(serverNowSec);
      const latestDate = getIstDateKey(latest.timestamp);
      const alignedNowTs = alignIstBucket(serverNowSec, tfSec);
      if (alignedNowTs < latest.timestamp) return;

      if (serverDate !== latestDate || alignedNowTs > latest.timestamp) {
        if (serverDate === latestDate && alignedNowTs - latest.timestamp > tfSec * 4) return;
        targetTs = alignedNowTs;
        if (existingLive && existingLive.ts === targetTs) {
          barOpen = existingLive.open;
          barHigh = Math.max(existingLive.high, currentLTP);
          barLow = Math.min(existingLive.low, currentLTP);
        } else {
          barOpen = currentLTP;
          barHigh = currentLTP;
          barLow = currentLTP;
        }
      } else {
        targetTs = latest.timestamp;
        if (existingLive && existingLive.ts === targetTs) {
          barOpen = latest.open;
          barHigh = Math.max(latest.high, existingLive.high, currentLTP);
          barLow = Math.min(latest.low, existingLive.low, currentLTP);
        }
      }
    }

    if (targetTs < lastPlottedTsRef.current) return;
    lastPlottedTsRef.current = targetTs;
    const liveBarVol = targetTs > latest.timestamp
      ? (existingLive && existingLive.ts === targetTs ? existingLive.volume : 0)
      : latest.volume;
    liveBarsByKeyRef.current.set(activeViewKey, {
      ts: targetTs,
      open: barOpen,
      high: barHigh,
      low: barLow,
      close: currentLTP,
      volume: liveBarVol,
    });

    const updatedBar: Candle = {
      timestamp: targetTs,
      time: latest.time,
      open: barOpen,
      high: barHigh,
      low: barLow,
      close: currentLTP,
      volume: liveBarVol,
    };
    const legendTimer = setTimeout(() => {
      setLiveLegendBar({ key: activeViewKey, bar: updatedBar });
    }, 0);

    const t = targetTs as UTCTimestamp;
    if (chartType === "candle") {
      (mainSeries as ISeriesApi<"Candlestick">).update({
        time: t,
        open: barOpen,
        high: barHigh,
        low: barLow,
        close: currentLTP,
      });
    } else {
      (mainSeries as ISeriesApi<"Area">).update({
        time: t,
        value: currentLTP,
      });
    }
    return () => clearTimeout(legendTimer);
  }, [displayedCandles, currentLTP, chartType, timeframe, isLongTerm, activeTab, range, marketState?.is_market_open, theme]);

  const positionOverlay = useMemo(() => {
    if (!activePosEntry) return null;
    const [symbol, pos] = activePosEntry;
    const qty = pos.net_qty ?? pos.qty ?? 0;
    const avg = pos.avg_price ?? pos.entry_price ?? 0;
    if (!symbol || Math.abs(qty) === 0 || avg <= 0) return null;
    const isBank = symbol.toUpperCase().includes("BANK");
    const isPut = symbol.toUpperCase().endsWith("PE") || String(pos.orb_side || "").toUpperCase() === "PUT";
    const chainPrefix = isBank ? "BANKNIFTY" : "NIFTY";
    const strikeTok = symbol.split(":").pop() || "";
    const optChainDoc = marketState?.options_data?.chain?.[chainPrefix]?.[strikeTok];
    const optLtp = pos.current_ltp || optChainDoc?.ltp || avg;
    const rawDelta = Math.abs(optChainDoc?.delta ?? 0.55);
    const optDelta = Math.max(0.25, Math.min(0.95, rawDelta > 0 ? rawDelta : 0.55));
    const customSl = pos.custom_stop_loss ?? 0;
    const baseSl = pos.stop_loss ?? 0;
    const trailingSl = pos.trailing_sl ?? 0;
    const effSl =
      pos.manual_override && customSl > 0
        ? customSl
        : Math.max(customSl, baseSl, trailingSl);
    const effTp = pos.take_profit ?? 0;
    const effSpotStop = pos.index_stop || pos.structural_index_stop || 0;
    const spotRef = (isBank ? bank?.ltp : nifty?.ltp) ?? 0;
    const spotEntry = pos.entry_spot ?? 0;
    const beFloor = Number((avg + (isBank ? 6.5 : 6.0)).toFixed(2));
    const spotOptSl =
      !isOptionChart && effSl > 0 && spotRef > 0 && optLtp > 0
        ? Number((spotRef + (isPut ? 1 : -1) * ((optLtp - effSl) / optDelta)).toFixed(1))
        : 0;
    const spotOptTp =
      !isOptionChart && effTp > 0 && spotRef > 0 && optLtp > 0
        ? Number((spotRef + (isPut ? -1 : 1) * ((effTp - optLtp) / optDelta)).toFixed(1))
        : 0;
    const initRiskPts = pos.initial_sl_dist && pos.initial_sl_dist > 0 ? pos.initial_sl_dist : Math.max(8, avg - (effSl || avg * 0.88));
    return {
      symbol,
      qty,
      avg,
      optLtp,
      optDelta,
      isBank,
      isPut,
      effSl,
      trailingSl,
      effTp,
      effSpotStop,
      spotRef,
      spotEntry,
      beFloor,
      spotOptSl,
      spotOptTp,
      initRiskPts,
      manualOverride: Boolean(pos.manual_override),
      breakevenLocked: Boolean(pos.breakeven_locked),
      unrealizedPnl: (optLtp - avg) * qty,
    };
  }, [activePosEntry, marketState?.options_data?.chain, bank?.ltp, nifty?.ltp, isOptionChart]);

  const commitChartTarget = useCallback(
    async (kind: DragTargetKind, chartPrice: number): Promise<boolean> => {
      if (!positionOverlay || !onUpdateTargets) return false;
      const ov = positionOverlay;
      const payload: ChartTargetUpdatePayload = { symbol: ov.symbol };
      if (kind === "sl") {
        if (!(chartPrice >= 0.5 && chartPrice < ov.optLtp - 0.25)) return false;
        payload.stop_loss = Number(chartPrice.toFixed(2));
      } else if (kind === "tp") {
        if (!(chartPrice > ov.optLtp + 0.5)) return false;
        payload.take_profit = Number(chartPrice.toFixed(2));
      } else if (kind === "spot_stop") {
        if (ov.spotRef > 0 && ((ov.isPut && chartPrice <= ov.spotRef + 1.0) || (!ov.isPut && chartPrice >= ov.spotRef - 1.0))) {
          return false;
        }
        payload.structural_index_stop = Number(chartPrice.toFixed(1));
      } else if (kind === "spot_opt_sl") {
        if (ov.spotRef <= 0) return false;
        const estSl = ov.optLtp + (ov.isPut ? ov.spotRef - chartPrice : chartPrice - ov.spotRef) * ov.optDelta;
        if (!(estSl >= 0.5 && estSl < ov.optLtp - 0.25)) return false;
        payload.stop_loss = Number(estSl.toFixed(2));
      } else if (kind === "spot_opt_tp") {
        if (ov.spotRef <= 0) return false;
        const estTp = ov.optLtp + (ov.isPut ? ov.spotRef - chartPrice : chartPrice - ov.spotRef) * ov.optDelta;
        if (!(estTp > ov.optLtp + 0.5)) return false;
        payload.take_profit = Number(estTp.toFixed(2));
      }
      setSavingTarget(true);
      try {
        return await onUpdateTargets(payload);
      } finally {
        setSavingTarget(false);
      }
    },
    [positionOverlay, onUpdateTargets],
  );

  const describeTargetLevel = useCallback(
    (kind: DragTargetKind, chartPrice: number) => {
      const ov = positionOverlay;
      if (!ov) return { title: "", valid: false, pnlText: "" };
      let projOptPx = chartPrice;
      let label = "Target";
      let valid = true;
      if (kind === "sl") {
        label = "SL";
        valid = chartPrice >= 0.5 && chartPrice < ov.optLtp - 0.25;
      } else if (kind === "tp") {
        label = "TP";
        valid = chartPrice > ov.optLtp + 0.5;
      } else if (kind === "spot_stop") {
        label = "Spot Stop";
        valid = ov.spotRef <= 0 || (ov.isPut ? chartPrice > ov.spotRef + 1.0 : chartPrice < ov.spotRef - 1.0);
        projOptPx = ov.spotRef > 0 ? Math.max(0.5, ov.optLtp + (ov.isPut ? ov.spotRef - chartPrice : chartPrice - ov.spotRef) * ov.optDelta) : ov.avg;
      } else if (kind === "spot_opt_sl") {
        label = "SL";
        projOptPx = ov.optLtp + (ov.isPut ? ov.spotRef - chartPrice : chartPrice - ov.spotRef) * ov.optDelta;
        valid = projOptPx >= 0.5 && projOptPx < ov.optLtp - 0.25;
      } else if (kind === "spot_opt_tp") {
        label = "TP";
        projOptPx = ov.optLtp + (ov.isPut ? ov.spotRef - chartPrice : chartPrice - ov.spotRef) * ov.optDelta;
        valid = projOptPx > ov.optLtp + 0.5;
      }
      const estPnl = (projOptPx - ov.avg) * ov.qty;
      const rMult = ov.initRiskPts > 0 ? (projOptPx - ov.avg) / ov.initRiskPts : 0;
      const optNote = kind.startsWith("spot_") ? ` (~₹${projOptPx.toFixed(1)})` : "";
      const validNote = valid ? "" : " (invalid side of LTP)";
      return {
        title: `${label}${optNote}`,
        valid,
        pnlText: `${fmtInrSigned(estPnl, 0)} (${rMult >= 0 ? "+" : ""}${rMult.toFixed(1)}R)${validNote}`,
      };
    },
    [positionOverlay],
  );

  const interactionCtxRef = useRef({
    positionOverlay,
    onUpdateTargets,
    commitChartTarget,
    describeTargetLevel,
  });
  useEffect(() => {
    interactionCtxRef.current = {
      positionOverlay,
      onUpdateTargets,
      commitChartTarget,
      describeTargetLevel,
    };
  }, [positionOverlay, onUpdateTargets, commitChartTarget, describeTargetLevel]);

  // Draw VWAP, PDH/PDL, ORB overlays plus Position Entry / SL / TP / Spot Stop lines (with draggable handles)
  useEffect(() => {
    const mainSeries = mainSeriesRef.current;
    if (!mainSeries || activeDragRef.current) return;

    priceLinesRef.current.forEach((line) => {
      try {
        mainSeries.removePriceLine(line);
      } catch {
        // Ignore already removed lines
      }
    });
    priceLinesRef.current = [];
    dragHandlesRef.current = [];

    if (!isOptionChart) {
      if (showVWAP && !isLongTerm && activeTab !== "INDIAVIX" && spotEquivalentVWAP > 0) {
        priceLinesRef.current.push(
          mainSeries.createPriceLine({
            price: spotEquivalentVWAP,
            color: palette.vwap,
            lineWidth: 1,
            lineStyle: LineStyle.Dotted,
            axisLabelVisible: true,
            title: Math.abs(futuresPremium) > 5 ? "VWAP Eq" : "VWAP",
          }),
        );
      }
      if (showLevels && pdh > 0) {
        priceLinesRef.current.push(
          mainSeries.createPriceLine({
            price: pdh,
            color: palette.levels,
            lineWidth: 1,
            lineStyle: LineStyle.Dotted,
            axisLabelVisible: true,
            title: "PDH",
          }),
        );
      }
      if (showLevels && pdl > 0) {
        priceLinesRef.current.push(
          mainSeries.createPriceLine({
            price: pdl,
            color: palette.levels,
            lineWidth: 1,
            lineStyle: LineStyle.Dotted,
            axisLabelVisible: true,
            title: "PDL",
          }),
        );
      }
      if (showOrb && activeTab === "NIFTY50" && !isLongTerm && orbHigh > 0 && orbLow > 0) {
        for (const [price, title] of [
          [orbHigh, "OR high"],
          [orbLow, "OR low"],
        ] as const) {
          priceLinesRef.current.push(
            mainSeries.createPriceLine({
              price,
              color: palette.orb,
              lineWidth: 1,
              lineStyle: LineStyle.Dashed,
              axisLabelVisible: true,
              title,
            }),
          );
        }
      }
    }

    if (positionOverlay && !isLongTerm) {
      const ov = positionOverlay;
      const canDrag = Boolean(onUpdateTargets);
      if (isOptionChart) {
        priceLinesRef.current.push(
          mainSeries.createPriceLine({
            price: ov.avg,
            color: palette.area,
            lineWidth: 1,
            lineStyle: LineStyle.Dotted,
            axisLabelVisible: true,
            title: `Entry ₹${ov.avg.toFixed(1)}`,
          }),
        );
        if (ov.effSl > 0) {
          const slColor = ov.breakevenLocked && ov.effSl >= ov.avg ? palette.up : palette.down;
          const slTitle = canDrag
            ? `${ov.breakevenLocked && ov.effSl >= ov.avg ? "BE/SL" : "SL"} ₹${ov.effSl.toFixed(1)} ⇅`
            : `SL ₹${ov.effSl.toFixed(1)}`;
          const slLine = mainSeries.createPriceLine({
            price: ov.effSl,
            color: slColor,
            lineWidth: 2,
            lineStyle: LineStyle.Solid,
            axisLabelVisible: true,
            title: slTitle,
          });
          priceLinesRef.current.push(slLine);
          if (canDrag) dragHandlesRef.current.push({ kind: "sl", label: "SL", price: ov.effSl, line: slLine, color: slColor });
        }
        if (ov.effTp > 0) {
          const tpTitle = canDrag ? `TP ₹${ov.effTp.toFixed(1)} ⇅` : `TP ₹${ov.effTp.toFixed(1)}`;
          const tpLine = mainSeries.createPriceLine({
            price: ov.effTp,
            color: palette.up,
            lineWidth: 2,
            lineStyle: LineStyle.Dashed,
            axisLabelVisible: true,
            title: tpTitle,
          });
          priceLinesRef.current.push(tpLine);
          if (canDrag) dragHandlesRef.current.push({ kind: "tp", label: "TP", price: ov.effTp, line: tpLine, color: palette.up });
        }
      } else {
        if (ov.spotEntry > 0) {
          priceLinesRef.current.push(
            mainSeries.createPriceLine({
              price: ov.spotEntry,
              color: palette.area,
              lineWidth: 1,
              lineStyle: LineStyle.Dotted,
              axisLabelVisible: true,
              title: "Entry Spot",
            }),
          );
        }
        if (ov.effSpotStop > 0) {
          const idxLine = mainSeries.createPriceLine({
            price: ov.effSpotStop,
            color: palette.down,
            lineWidth: 2,
            lineStyle: LineStyle.Solid,
            axisLabelVisible: true,
            title: canDrag ? "Spot Stop ⇅" : "Spot Stop",
          });
          priceLinesRef.current.push(idxLine);
          if (canDrag) dragHandlesRef.current.push({ kind: "spot_stop", label: "Spot Stop", price: ov.effSpotStop, line: idxLine, color: palette.down });
        }
        if (ov.spotOptSl > 0 && Math.abs(ov.spotOptSl - ov.effSpotStop) > 3) {
          const sSlLine = mainSeries.createPriceLine({
            price: ov.spotOptSl,
            color: palette.down,
            lineWidth: 1,
            lineStyle: LineStyle.Dashed,
            axisLabelVisible: true,
            title: canDrag ? `~Opt SL ₹${ov.effSl.toFixed(0)} ⇅` : `~Opt SL ₹${ov.effSl.toFixed(0)}`,
          });
          priceLinesRef.current.push(sSlLine);
          if (canDrag) dragHandlesRef.current.push({ kind: "spot_opt_sl", label: "SL", price: ov.spotOptSl, line: sSlLine, color: palette.down });
        }
        if (ov.spotOptTp > 0) {
          const sTpLine = mainSeries.createPriceLine({
            price: ov.spotOptTp,
            color: palette.up,
            lineWidth: 1,
            lineStyle: LineStyle.Dashed,
            axisLabelVisible: true,
            title: canDrag ? `~Opt TP ₹${ov.effTp.toFixed(0)} ⇅` : `~Opt TP ₹${ov.effTp.toFixed(0)}`,
          });
          priceLinesRef.current.push(sTpLine);
          if (canDrag) dragHandlesRef.current.push({ kind: "spot_opt_tp", label: "TP", price: ov.spotOptTp, line: sTpLine, color: palette.up });
        }
      }
    }
  }, [
    showVWAP,
    showLevels,
    showOrb,
    isLongTerm,
    isOptionChart,
    activeTab,
    spotEquivalentVWAP,
    futuresPremium,
    pdh,
    pdl,
    orbHigh,
    orbLow,
    positionOverlay,
    onUpdateTargets,
    chartType,
    theme,
    palette,
  ]);

  // Capture-phase mouse drag & 1-click SL/TP placement directly on the Lightweight Charts canvas
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const removePreview = () => {
      if (previewLineRef.current && mainSeriesRef.current) {
        try {
          mainSeriesRef.current.removePriceLine(previewLineRef.current);
        } catch {
          // Ignore already removed preview
        }
        previewLineRef.current = null;
      }
    };

    const getRelY = (clientY: number) => {
      const rect = el.getBoundingClientRect();
      return Math.max(0, Math.min(rect.height, clientY - rect.top));
    };

    const findNearestHandle = (y: number): DragHandleMeta | null => {
      const series = mainSeriesRef.current;
      if (!series) return null;
      let best: DragHandleMeta | null = null;
      let bestDist = 10;
      for (const h of dragHandlesRef.current) {
        const coord = series.priceToCoordinate(h.price);
        if (coord === null || !Number.isFinite(coord)) continue;
        const d = Math.abs(coord - y);
        if (d <= bestDist) {
          bestDist = d;
          best = h;
        }
      }
      return best;
    };

    const handleMouseDownCapture = (e: MouseEvent) => {
      if (e.button !== 0) return;
      const series = mainSeriesRef.current;
      const chart = chartRef.current;
      const ctx = interactionCtxRef.current;
      if (!series || !chart || !ctx.onUpdateTargets || !ctx.positionOverlay) return;

      const y = getRelY(e.clientY);
      const pendingPlace = placeModeRef.current;
      if (pendingPlace) {
        const rawPx = series.coordinateToPrice(y);
        if (rawPx !== null && Number.isFinite(Number(rawPx))) {
          e.stopPropagation();
          e.preventDefault();
          const px = Number(rawPx);
          removePreview();
          setPlaceMode(null);
          setDragHud(null);
          void ctx.commitChartTarget(pendingPlace, px);
        }
        return;
      }

      const hit = findNearestHandle(y);
      if (!hit) return;
      e.stopPropagation();
      e.preventDefault();
      chart.applyOptions({ handleScroll: false, handleScale: false });
      const info = ctx.describeTargetLevel(hit.kind, hit.price);
      activeDragRef.current = {
        kind: hit.kind,
        origPrice: hit.price,
        curPrice: hit.price,
        line: hit.line,
        title: hit.label,
        valid: info.valid,
      };
      setDragHud({
        kind: hit.kind,
        title: info.title,
        price: hit.price,
        pnlText: info.pnlText,
        valid: info.valid,
      });
    };

    const handleWindowMouseMove = (e: MouseEvent) => {
      const series = mainSeriesRef.current;
      const ctx = interactionCtxRef.current;
      if (!series) return;

      const drag = activeDragRef.current;
      if (drag) {
        const y = getRelY(e.clientY);
        const rawPx = series.coordinateToPrice(y);
        if (rawPx === null || !Number.isFinite(Number(rawPx))) return;
        const px = Number(Number(rawPx).toFixed(drag.kind.startsWith("spot") ? 1 : 2));
        drag.curPrice = px;
        const info = ctx.describeTargetLevel(drag.kind, px);
        drag.valid = info.valid;
        try {
          drag.line.applyOptions({
            price: px,
            title: `${drag.title} ${drag.kind.startsWith("spot_") && drag.kind !== "spot_stop" ? "" : isOptionChart ? `₹${px.toFixed(1)}` : px.toFixed(1)} ⇅`.trim(),
          });
        } catch {
          // Ignore line update failure mid-teardown
        }
        setDragHud({
          kind: drag.kind,
          title: info.title,
          price: px,
          pnlText: info.pnlText,
          valid: info.valid,
        });
        return;
      }

      const rect = el.getBoundingClientRect();
      const inside = e.clientX >= rect.left && e.clientX <= rect.right && e.clientY >= rect.top && e.clientY <= rect.bottom;
      if (!inside) {
        removePreview();
        el.style.cursor = "";
        setHoverTargetLabel(null);
        return;
      }

      const y = getRelY(e.clientY);
      const pendingPlace = placeModeRef.current;
      if (pendingPlace) {
        el.style.cursor = "crosshair";
        const rawPx = series.coordinateToPrice(y);
        if (rawPx !== null && Number.isFinite(Number(rawPx))) {
          const px = Number(Number(rawPx).toFixed(pendingPlace.startsWith("spot") ? 1 : 2));
          const info = ctx.describeTargetLevel(pendingPlace, px);
          const color = pendingPlace.includes("tp") ? palette.up : palette.down;
          if (!previewLineRef.current) {
            previewLineRef.current = series.createPriceLine({
              price: px,
              color,
              lineWidth: 1,
              lineStyle: LineStyle.SparseDotted,
              axisLabelVisible: true,
              title: `Click to set ${info.title}`,
            });
          } else {
            previewLineRef.current.applyOptions({ price: px, title: `Click to set ${info.title}` });
          }
          setDragHud({
            kind: pendingPlace,
            title: `Click chart: ${info.title}`,
            price: px,
            pnlText: info.pnlText,
            valid: info.valid,
          });
        }
        return;
      }

      removePreview();
      const near = findNearestHandle(y);
      el.style.cursor = near ? "ns-resize" : "";
      setHoverTargetLabel(near ? `Drag ${near.label}` : null);
    };

    const handleWindowMouseUp = () => {
      const drag = activeDragRef.current;
      if (!drag) return;
      activeDragRef.current = null;
      chartRef.current?.applyOptions({
        handleScroll: { mouseWheel: true, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: true },
        handleScale: {
          mouseWheel: true,
          pinch: true,
          axisPressedMouseMove: { time: true, price: true },
          axisDoubleClickReset: { time: true, price: true },
        },
      });
      setDragHud(null);
      el.style.cursor = "";
      const ctx = interactionCtxRef.current;
      const moved = Math.abs(drag.curPrice - drag.origPrice) >= (drag.kind.startsWith("spot") ? 0.5 : 0.25);
      if (!drag.valid || !moved) {
        try {
          drag.line.applyOptions({ price: drag.origPrice });
        } catch {
          // Ignore
        }
        return;
      }
      void ctx.commitChartTarget(drag.kind, drag.curPrice).then((ok) => {
        if (!ok) {
          try {
            drag.line.applyOptions({ price: drag.origPrice });
          } catch {
            // Ignore
          }
        }
      });
    };

    el.addEventListener("mousedown", handleMouseDownCapture, { capture: true });
    window.addEventListener("mousemove", handleWindowMouseMove);
    window.addEventListener("mouseup", handleWindowMouseUp);
    return () => {
      removePreview();
      el.style.cursor = "";
      el.removeEventListener("mousedown", handleMouseDownCapture, { capture: true });
      window.removeEventListener("mousemove", handleWindowMouseMove);
      window.removeEventListener("mouseup", handleWindowMouseUp);
    };
  }, [chartType, theme, isOptionChart, palette.up, palette.down]);

  const handleSelectTab = (nextTab: IndexTab) => {
    setActiveTab(nextTab);
    setPlaceMode(null);
    setDragHud(null);
    if (nextTab.startsWith("OPT:") && (timeframe === "1d" || timeframe === "1wk")) {
      setTimeframe("1m");
      setRange("1D");
    }
  };

  const handleSelectTimeframe = (tf: TimeframeKey) => {
    setTimeframe(tf);
    setRange(DEFAULT_RANGE_FOR_TF[tf]);
  };

  const handleSelectRange = (rng: RangeKey) => {
    setRange(rng);
    // Automatically step timeframe to match long-term/short-term horizon smoothly
    if (!isOptionChart && (rng === "1M" || rng === "6M" || rng === "1Y" || rng === "5Y" || rng === "MAX") && (timeframe === "1m" || timeframe === "3m" || timeframe === "5m")) {
      setTimeframe(DEFAULT_TF_FOR_RANGE[rng]);
    } else if (rng === "1D" && (timeframe === "1d" || timeframe === "1wk")) {
      setTimeframe("1m");
    } else if (rng === "5D" && (timeframe === "1d" || timeframe === "1wk")) {
      setTimeframe("5m");
    }
  };

  const tabOptions = useMemo(
    () => [
      { value: "NIFTY50", label: "NIFTY 50" },
      { value: "BANKNIFTY", label: "BANK NIFTY" },
      { value: "INDIAVIX", label: "INDIA VIX" },
      ...openPosEntries.map(([sym]) => ({
        value: sym,
        label: prettyTabLabel(sym),
        title: `Live option chart & draggable SL/TP for ${sym}`,
      })),
    ],
    [openPosEntries],
  );
  const visibleTimeframes: TimeframeKey[] = isOptionChart ? ["1m", "3m", "5m", "15m", "30m", "1h"] : TIMEFRAMES;
  const visibleRanges: RangeKey[] = isOptionChart ? ["1D", "5D"] : RANGES;

  const currentViewKey = `${activeTab}|${timeframe}|${range}`;
  const latestDisplayBar = displayedCandles.length > 0 ? displayedCandles[displayedCandles.length - 1] : null;
  const activeLatestBar =
    liveLegendBar &&
    liveLegendBar.key === currentViewKey &&
    latestDisplayBar &&
    liveLegendBar.bar.timestamp >= latestDisplayBar.timestamp
      ? liveLegendBar.bar
      : latestDisplayBar;
  const displayLegend = hovered || (activeLatestBar
    ? (() => {
        const effClose = currentLTP > 0 ? currentLTP : activeLatestBar.close;
        const effHigh = Math.max(activeLatestBar.high, effClose);
        const effLow = Math.min(activeLatestBar.low, effClose);
        return {
          timeLabel: formatIstTime(activeLatestBar.timestamp, isLongTerm),
          open: activeLatestBar.open,
          high: effHigh,
          low: effLow,
          close: effClose,
          volume: activeLatestBar.volume,
          changePct: activeLatestBar.open > 0 ? ((effClose - activeLatestBar.open) / activeLatestBar.open) * 100 : 0,
        };
      })()
    : null);

  const vwapBenchmark = spotEquivalentVWAP > 0 ? spotEquivalentVWAP : currentVWAP;
  const isAboveVwap = currentLTP > 0 && vwapBenchmark > 0 && currentLTP >= vwapBenchmark;

  const symbolChange = isOptionChart && positionOverlay
    ? {
        abs: currentLTP - positionOverlay.avg,
        pct: positionOverlay.avg > 0 ? ((currentLTP - positionOverlay.avg) / positionOverlay.avg) * 100 : 0,
      }
    : activeTab === "NIFTY50"
      ? { abs: nifty?.day_change, pct: nifty?.day_change_pct }
      : activeTab === "BANKNIFTY"
        ? { abs: bank?.day_change, pct: bank?.day_change_pct }
        : { abs: vix?.delta_vix, pct: undefined };
  const changeUp = (symbolChange.abs ?? 0) >= 0;
  const changeGood = activeTab === "INDIAVIX" ? !changeUp : changeUp;
  const sourceLabel = feedSource.replace(/_/g, " ").toLowerCase();

  return (
    <div className="flex h-full select-none flex-col overflow-hidden">
      {/* Toolbar */}
      <div className="flex min-h-10 shrink-0 flex-wrap items-center justify-between gap-2 border-b border-line px-2.5 py-1.5">
        <div className="flex flex-wrap items-center gap-2">
          <Segmented
            value={activeTab}
            onChange={handleSelectTab}
            options={tabOptions}
          />
          <Segmented
            size="xs"
            value={timeframe}
            onChange={handleSelectTimeframe}
            options={visibleTimeframes.map((tf) => ({ value: tf, label: tf }))}
          />
          <Segmented
            size="xs"
            value={range}
            onChange={handleSelectRange}
            options={visibleRanges.map((rng) => ({ value: rng, label: rng }))}
          />
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {!isLongTerm && !isOptionChart && activeTab !== "INDIAVIX" && (
            <ChipToggle active={showVWAP} onClick={() => setShowVWAP(!showVWAP)} tone="warn" title="Session VWAP curve and spot-equivalent VWAP">
              VWAP
            </ChipToggle>
          )}
          {!isOptionChart && activeTab !== "INDIAVIX" && (
            <ChipToggle active={showLevels} onClick={() => setShowLevels(!showLevels)} tone="violet" title="Previous day high / low">
              PDH · PDL
            </ChipToggle>
          )}
          {activeTab === "NIFTY50" && !isLongTerm && (
            <ChipToggle active={showOrb} onClick={() => setShowOrb(!showOrb)} tone="info" title="Opening range (09:15–09:30) high and low used by the validated playbook">
              Opening range
            </ChipToggle>
          )}

          <span className="mx-0.5 h-4 w-px bg-line" />

          <Segmented
            size="xs"
            value={chartType}
            onChange={setChartType}
            options={[
              { value: "candle", label: <ChartCandlestick size={13} />, title: "Candles" },
              { value: "area", label: <ChartArea size={13} />, title: "Area" },
            ]}
          />
          <ChipToggle
            active={autoScaleY}
            tone="up"
            onClick={() => {
              const nextAuto = !autoScaleY;
              setAutoScaleY(nextAuto);
              chartRef.current?.priceScale("right").applyOptions({ autoScale: nextAuto });
            }}
            title="Auto-scale the price axis (or drag the axis to scale manually)"
          >
            Auto
          </ChipToggle>
          <IconButton
            title="Reset zoom and scale"
            onClick={() => {
              setAutoScaleY(true);
              chartRef.current?.priceScale("right").applyOptions({ autoScale: true });
              chartRef.current?.timeScale().fitContent();
            }}
          >
            <RotateCcw size={14} />
          </IconButton>
          <IconButton
            title={displayedCandles.length > 0 ? `Reload candles (${sourceLabel} · ${displayedCandles.length} bars)` : "Reload candles"}
            onClick={() => void fetchCandles(activeTab, timeframe, range, true)}
          >
            <RefreshCw size={14} className={loading ? "animate-spin text-accent" : ""} />
          </IconButton>
          {onToggleMaximize && (
            <button
              type="button"
              onClick={onToggleMaximize}
              title={isMaximized ? "Restore split layout" : "Expand chart full-screen"}
              aria-label={isMaximized ? "Restore split layout" : "Expand chart full-screen"}
              className={cx(
                "inline-flex h-7 items-center gap-1 rounded-md border px-2 text-[11px] font-medium shadow-2xs transition-colors",
                isMaximized
                  ? "border-accent/40 bg-accent/10 text-accent"
                  : "border-line bg-surface text-fg-2 hover:border-accent/50 hover:text-accent",
              )}
            >
              {isMaximized ? <Minimize2 size={13} /> : <Maximize2 size={13} />}
              <span className="hidden sm:inline">{isMaximized ? "Restore" : "Expand"}</span>
            </button>
          )}
        </div>
      </div>

      {/* Interactive Position SL / TP Bar (drag lines on chart OR 1-click place) */}
      {positionOverlay && !isLongTerm && onUpdateTargets && (
        <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-line bg-surface-2 px-2.5 py-1 text-[11px]">
          <div className="flex flex-wrap items-center gap-2">
            <Badge tone={positionOverlay.unrealizedPnl >= 0 ? "up" : "down"}>
              {prettyTabLabel(positionOverlay.symbol)} · {fmtInrSigned(positionOverlay.unrealizedPnl, 0)}
            </Badge>
            <span className="num text-muted">
              Entry <span className="text-fg">{fmtInr(positionOverlay.avg)}</span> · LTP{" "}
              <span className="text-fg">{fmtInr(positionOverlay.optLtp)}</span>
            </span>
            <span className="num text-down">
              SL {positionOverlay.effSl > 0 ? fmtInr(positionOverlay.effSl) : "ATR"}
            </span>
            <span className="num text-up">
              TP {positionOverlay.effTp > 0 ? fmtInr(positionOverlay.effTp) : "Dynamic"}
            </span>
            {positionOverlay.effSpotStop > 0 && (
              <span className="num text-warn">Spot Stop {fmt(positionOverlay.effSpotStop, 1)}</span>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-1.5">
            {!isOptionChart && (
              <button
                onClick={() => handleSelectTab(positionOverlay.symbol)}
                className="inline-flex h-6 items-center gap-1 rounded border border-accent/35 bg-accent/10 px-2 font-medium text-accent transition-colors hover:bg-accent/20"
                title="Switch to Option candle chart for direct SL/TP dragging"
              >
                <ChartCandlestick size={12} />
                Option Chart
              </button>
            )}
            <button
              onClick={() => {
                const modeTarget: DragTargetKind = isOptionChart ? "sl" : "spot_opt_sl";
                setPlaceMode(placeMode === modeTarget ? null : modeTarget);
                setDragHud(null);
              }}
              className={cx(
                "inline-flex h-6 items-center gap-1 rounded border px-2 font-medium transition-colors",
                placeMode === (isOptionChart ? "sl" : "spot_opt_sl")
                  ? "border-down bg-down text-white"
                  : "border-down/30 bg-down/10 text-down hover:bg-down/20",
              )}
              title="Click on the chart to set Stop Loss (or drag existing SL line)"
            >
              <ShieldCheck size={12} />
              Set SL
            </button>
            <button
              onClick={() => {
                const modeTarget: DragTargetKind = isOptionChart ? "tp" : "spot_opt_tp";
                setPlaceMode(placeMode === modeTarget ? null : modeTarget);
                setDragHud(null);
              }}
              className={cx(
                "inline-flex h-6 items-center gap-1 rounded border px-2 font-medium transition-colors",
                placeMode === (isOptionChart ? "tp" : "spot_opt_tp")
                  ? "border-up bg-up text-white"
                  : "border-up/30 bg-up/10 text-up hover:bg-up/20",
              )}
              title="Click on the chart to set Take Profit (or drag existing TP line)"
            >
              <Target size={12} />
              Set TP
            </button>
            {!isOptionChart && (
              <button
                onClick={() => {
                  setPlaceMode(placeMode === "spot_stop" ? null : "spot_stop");
                  setDragHud(null);
                }}
                className={cx(
                  "inline-flex h-6 items-center gap-1 rounded border px-2 font-medium transition-colors",
                  placeMode === "spot_stop"
                    ? "border-warn bg-warn text-black"
                    : "border-warn/30 bg-warn/10 text-warn hover:bg-warn/20",
                )}
                title="Click on the Spot chart to set structural Spot index stop"
              >
                <Crosshair size={12} />
                Spot Stop
              </button>
            )}
            {positionOverlay.optLtp > positionOverlay.beFloor + 0.5 && !positionOverlay.breakevenLocked && (
              <button
                disabled={savingTarget}
                onClick={() => void onUpdateTargets({ symbol: positionOverlay.symbol, stop_loss: positionOverlay.beFloor })}
                className="inline-flex h-6 items-center rounded border border-up/30 bg-up/10 px-2 font-medium text-up transition-colors hover:bg-up/20 disabled:opacity-50"
                title={`Move SL to Breakeven + fees (₹${positionOverlay.beFloor.toFixed(2)})`}
              >
                Move BE
              </button>
            )}
            {positionOverlay.manualOverride && (
              <button
                disabled={savingTarget}
                onClick={() => void onUpdateTargets({ symbol: positionOverlay.symbol, reset_auto: true })}
                className="inline-flex h-6 items-center rounded border border-line bg-surface px-2 font-medium text-fg-2 transition-colors hover:bg-surface-3 disabled:opacity-50"
                title="Restore dynamic automated SL/BE/TP/TSL"
              >
                Auto
              </button>
            )}
            {placeMode && (
              <button
                onClick={() => {
                  setPlaceMode(null);
                  setDragHud(null);
                }}
                className="inline-flex h-6 items-center gap-0.5 rounded border border-line bg-surface px-1.5 text-muted hover:text-fg"
                title="Cancel chart placement"
              >
                <X size={12} />
                Cancel
              </button>
            )}
            {!placeMode && <span className="hidden text-[10.5px] text-faint lg:inline">Drag lines on chart</span>}
          </div>
        </div>
      )}

      {/* Chart canvas with legend overlay */}
      <div className="relative min-h-[140px] w-full flex-1 overflow-hidden">
        <div ref={containerRef} className="h-full w-full" />

        <div className="pointer-events-none absolute left-3 top-2 z-10 space-y-1">
          <div className="flex items-baseline gap-2">
            <span className="text-[13px] font-semibold text-fg">{prettyTabLabel(activeTab)}</span>
            <span className="text-[11px] text-muted">
              {timeframe} · {range}
            </span>
            {!marketState?.is_market_open && !isLongTerm && activeLatestBar && (
              <span className="rounded border border-line bg-surface px-1.5 py-px text-[10px] font-medium text-muted">
                Last session · {FMT_DAY_MONTH.format(new Date(activeLatestBar.timestamp * 1000))}
              </span>
            )}
            {currentLTP > 0 && (
              <>
                <span className="num text-[15px] font-semibold text-fg">{fmt(currentLTP, 2)}</span>
                {typeof symbolChange.abs === "number" && (
                  <span className={cx("num text-[12px] font-medium", changeGood ? "text-up" : "text-down")}>
                    {fmtSigned(symbolChange.abs, 2)}
                    {typeof symbolChange.pct === "number" && ` (${fmtPct(symbolChange.pct)})`}
                  </span>
                )}
              </>
            )}
          </div>

          {displayLegend ? (
            <div className="num flex flex-wrap items-center gap-x-2.5 text-[11px] text-muted">
              <span>{displayLegend.timeLabel}</span>
              <span>
                O <span className="text-fg-2">{displayLegend.open.toFixed(2)}</span>
              </span>
              <span>
                H <span className="text-fg-2">{displayLegend.high.toFixed(2)}</span>
              </span>
              <span>
                L <span className="text-fg-2">{displayLegend.low.toFixed(2)}</span>
              </span>
              <span>
                C{" "}
                <span className={displayLegend.changePct >= 0 ? "text-up" : "text-down"}>
                  {displayLegend.close.toFixed(2)} ({fmtPct(displayLegend.changePct)})
                </span>
              </span>
              {displayLegend.volume > 0 && (
                <span>
                  Vol <span className="text-fg-2">{displayLegend.volume.toLocaleString("en-IN")}</span>
                </span>
              )}
            </div>
          ) : null}

          {!isOptionChart && activeTab !== "INDIAVIX" && currentVWAP > 0 && !isLongTerm && (
            <div className="num flex flex-wrap items-center gap-x-2 text-[11px] text-muted">
              <span className="text-warn">
                {Math.abs(futuresPremium) > 5 ? `Fut VWAP ${currentVWAP.toFixed(1)}` : `VWAP ${currentVWAP.toFixed(2)}`}
              </span>
              {Math.abs(futuresPremium) > 5 && spotEquivalentVWAP > 0 && <span>spot eq {spotEquivalentVWAP.toFixed(1)}</span>}
              <span className={isAboveVwap ? "text-up" : "text-down"}>
                {fmtSigned(currentLTP - vwapBenchmark, 1)} pts
              </span>
            </div>
          )}
        </div>

        {(dragHud || hoverTargetLabel) && (
          <div className="pointer-events-none absolute right-16 top-2 z-20 rounded-md border border-line bg-surface/95 px-2.5 py-1.5 text-[11px] shadow-lg backdrop-blur-sm">
            {dragHud ? (
              <div className="num space-y-0.5">
                <div className={cx("font-semibold", dragHud.valid ? "text-fg" : "text-down")}>
                  {dragHud.title}: {isOptionChart ? fmtInr(dragHud.price) : fmt(dragHud.price, 1)}
                </div>
                <div className={dragHud.valid ? "text-muted" : "text-down"}>{dragHud.pnlText}</div>
              </div>
            ) : (
              <div className="font-medium text-accent">⇅ {hoverTargetLabel}</div>
            )}
          </div>
        )}

        {displayedCandles.length === 0 && (
          <div className="pointer-events-none absolute inset-0 flex items-center justify-center bg-surface/70 text-[12px] text-muted">
            <span className="flex items-center gap-2">
              {loading && <Loader2 size={14} className="animate-spin text-accent" />}
              {loading
                ? `Loading ${prettyTabLabel(activeTab)} ${timeframe} candles…`
                : `Waiting for ${prettyTabLabel(activeTab)} candles…`}
            </span>
          </div>
        )}
      </div>
    </div>
  );
}
