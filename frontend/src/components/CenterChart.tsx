"use client";

import React, { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { RefreshCw, Maximize2, Minimize2, RotateCcw, ChartCandlestick, ChartArea, Loader2 } from "lucide-react";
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
import { MarketStateData, LLMDecisionContract } from "@/types/market";
import { resolveSpotEqVwap } from "@/utils/healthEvaluator";
import type { ThemeName } from "@/hooks/useTheme";
import { ChipToggle, IconButton, Segmented, cx } from "@/components/ui/primitives";
import { fmt, fmtPct, fmtSigned } from "@/utils/format";

interface CenterChartProps {
  marketState?: MarketStateData | null;
  lastDecision?: LLMDecisionContract | null;
  theme?: ThemeName;
  isMaximized?: boolean;
  onToggleMaximize?: () => void;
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
    text: "#64748b",
    grid: "rgba(100, 116, 139, 0.08)",
    border: "#e2e7ee",
    crosshair: "#94a3b8",
    crosshairLabel: "#0b1220",
    up: "#059669",
    down: "#e11d48",
    volUp: "rgba(5, 150, 105, 0.25)",
    volDown: "rgba(225, 29, 72, 0.25)",
    area: "#2563eb",
    areaTop: "rgba(37, 99, 235, 0.2)",
    areaBottom: "rgba(37, 99, 235, 0.02)",
    vwap: "#b45309",
    levels: "#7c3aed",
    orb: "#0284c7",
  },
} as const;

const SYMBOL_LABEL: Record<"NIFTY50" | "BANKNIFTY" | "INDIAVIX", string> = {
  NIFTY50: "NIFTY 50",
  BANKNIFTY: "BANK NIFTY",
  INDIAVIX: "INDIA VIX",
};

type IndexTab = "NIFTY50" | "BANKNIFTY" | "INDIAVIX";
type TimeframeKey = "1m" | "3m" | "5m" | "15m" | "30m" | "1h" | "1d" | "1wk";
type RangeKey = "1D" | "5D" | "1M" | "6M" | "1Y" | "5Y" | "MAX";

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
  const seen = new Set<number>();
  const sorted = [...raw]
    .filter((c) => c && Number.isFinite(c.timestamp) && c.open > 0 && c.close > 0)
    .sort((a, b) => a.timestamp - b.timestamp);

  const unique: Candle[] = [];
  for (const bar of sorted) {
    if (!seen.has(bar.timestamp)) {
      seen.add(bar.timestamp);
      unique.push(bar);
    }
  }
  return unique;
}

export function CenterChart({ marketState, theme = "dark", isMaximized = false, onToggleMaximize }: CenterChartProps) {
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

  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const mainSeriesRef = useRef<ISeriesApi<"Candlestick"> | ISeriesApi<"Area"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const vwapSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const priceLinesRef = useRef<IPriceLine[]>([]);
  const shouldFitNextDataRef = useRef(true);
  const lastViewKeyRef = useRef("");
  const lastSessionDateRef = useRef("");
  const candlesCacheRef = useRef<Map<string, { candles: Candle[]; source: string; fetchedAt: number }>>(new Map());
  const abortRef = useRef<AbortController | null>(null);
  const isLongTermRef = useRef(false);
  const liveBarRef = useRef<{ key: string; ts: number; open: number; high: number; low: number } | null>(null);
  const lastPlottedTsRef = useRef<number>(0);

  const ind = marketState?.indices;
  const nifty = ind?.NIFTY50;
  const bank = ind?.BANKNIFTY;
  const vix = ind?.INDIAVIX;
  const prevOHLC = marketState?.prev_ohlc;
  const orb = nifty?.orb_trend_day;
  const orbHigh = orb?.or_high ?? 0;
  const orbLow = orb?.or_low ?? 0;

  const isLongTerm = timeframe === "1d" || timeframe === "1wk";
  useEffect(() => {
    isLongTermRef.current = isLongTerm;
  }, [isLongTerm]);

  const currentLTP = useMemo(() => {
    if (activeTab === "NIFTY50") return nifty?.ltp ?? 0;
    if (activeTab === "BANKNIFTY") return bank?.ltp ?? 0;
    return vix?.ltp ?? 0;
  }, [activeTab, nifty?.ltp, bank?.ltp, vix?.ltp]);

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

  // Scope 1D strictly to active/latest regular session once >=2 intraday bars exist so yesterday's close spike/gap never distorts 1D scale
  const displayedCandles = useMemo(() => {
    if (candles.length === 0) return candles;
    const regularBars = isLongTerm
      ? candles
      : candles.filter((c) => {
          const m = getIstMinutesOfDay(c.timestamp);
          return m >= 9 * 60 + 15 && m <= 15 * 60 + 30;
        });
    const base = regularBars.length > 0 ? regularBars : candles;
    if (range !== "1D" || isLongTerm) return base;

    const datesInOrder: string[] = [];
    for (const bar of base) {
      const d = getIstDateKey(bar.timestamp);
      if (datesInOrder[datesInOrder.length - 1] !== d) datesInOrder.push(d);
    }
    if (datesInOrder.length <= 1) return base;

    const latestDate = datesInOrder[datesInOrder.length - 1];
    const latestBars = base.filter((b) => getIstDateKey(b.timestamp) === latestDate);
    if (latestBars.length >= 2) return latestBars;

    const prevDate = datesInOrder[datesInOrder.length - 2];
    const prevBars = base.filter((b) => getIstDateKey(b.timestamp) === prevDate);
    return prevBars.length > 0 ? prevBars : latestBars;
  }, [candles, range, isLongTerm]);

  // Compute continuous intraday VWAP curve (real volume-weighted when vol>0, or session-reset TWAP proxy for 0-volume NSE spot indices)
  const vwapSeriesData = useMemo(() => {
    if (isLongTerm || activeTab === "INDIAVIX" || displayedCandles.length === 0) return [];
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
  }, [displayedCandles, isLongTerm, activeTab]);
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
      const res = await fetch(`${API_CONFIG.BASE_URL}/api/candles/${sym}?interval=${tf}&range=${rng}`, {
        headers: { ...API_CONFIG.authHeaders() },
        signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      if (res.ok) {
        const json = await res.json();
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
      const showCurve = showVWAP && !isLongTerm && activeTab !== "INDIAVIX" && vwapSeriesData.length > 0;
      vwapSeries.applyOptions({ visible: showCurve });
      vwapSeries.setData(showCurve ? vwapSeriesData : []);
    }

    if (shouldFitNextDataRef.current) {
      chart.timeScale().fitContent();
      shouldFitNextDataRef.current = false;
    }
    liveBarRef.current = null;
    lastPlottedTsRef.current = displayedCandles[displayedCandles.length - 1].timestamp;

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
  }, [displayedCandles, vwapSeriesData, showVWAP, activeTab, timeframe, range, chartType, isLongTerm, theme, palette]);

  // Live tick overlay onto active candle bar strictly while market is open (preserves authentic closed 15:29 OHLC bars)
  useEffect(() => {
    const mainSeries = mainSeriesRef.current;
    if (!mainSeries || displayedCandles.length === 0 || currentLTP <= 0 || !marketState?.is_market_open) return;
    const latest = displayedCandles[displayedCandles.length - 1];
    const tfSec = TF_SECONDS[timeframe];
    let targetTs = latest.timestamp;
    let barOpen = latest.open;
    let barHigh = Math.max(latest.high, currentLTP);
    let barLow = Math.min(latest.low, currentLTP);

    if (tfSec && marketState?.is_market_open) {
      const nowSec = Math.floor(Date.now() / 1000);
      const bucketsAhead = Math.floor((nowSec - latest.timestamp) / tfSec);
      if (bucketsAhead >= 1 && bucketsAhead <= 5) {
        const nextTs = latest.timestamp + (bucketsAhead * tfSec);
        const liveKey = `${activeTab}|${timeframe}|${range}|${nextTs}`;
        if (!liveBarRef.current || liveBarRef.current.key !== liveKey) {
          liveBarRef.current = { key: liveKey, ts: nextTs, open: currentLTP, high: currentLTP, low: currentLTP };
        } else {
          liveBarRef.current.high = Math.max(liveBarRef.current.high, currentLTP);
          liveBarRef.current.low = Math.min(liveBarRef.current.low, currentLTP);
        }
        targetTs = nextTs;
        barOpen = liveBarRef.current.open;
        barHigh = liveBarRef.current.high;
        barLow = liveBarRef.current.low;
      }
    }

    if (targetTs < lastPlottedTsRef.current) return;
    lastPlottedTsRef.current = targetTs;

    const updatedBar: Candle = {
      timestamp: targetTs,
      time: latest.time,
      open: barOpen,
      high: barHigh,
      low: barLow,
      close: currentLTP,
      volume: latest.volume,
    };
    const activeViewKey = `${activeTab}|${timeframe}|${range}`;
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
  }, [displayedCandles, currentLTP, chartType, timeframe, activeTab, range, marketState?.is_market_open, theme]);

  // Draw Spot-Equivalent VWAP, PDH, and PDL dashed/dotted overlays cleanly within Spot price scale
  useEffect(() => {
    const mainSeries = mainSeriesRef.current;
    if (!mainSeries) return;

    priceLinesRef.current.forEach((line) => {
      try {
        mainSeries.removePriceLine(line);
      } catch {
        // Ignore already removed lines
      }
    });
    priceLinesRef.current = [];

    if (showVWAP && !isLongTerm && activeTab !== "INDIAVIX" && spotEquivalentVWAP > 0) {
      priceLinesRef.current.push(
        mainSeries.createPriceLine({
          price: spotEquivalentVWAP,
          color: palette.vwap,
          lineWidth: 1,
          lineStyle: LineStyle.Dotted,
          axisLabelVisible: true,
          title: Math.abs(futuresPremium) > 5 ? "VWAP Eq" : "VWAP",
        })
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
        })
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
        })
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
          })
        );
      }
    }
  }, [showVWAP, showLevels, showOrb, isLongTerm, activeTab, spotEquivalentVWAP, futuresPremium, pdh, pdl, orbHigh, orbLow, chartType, theme, palette]);

  const handleSelectTimeframe = (tf: TimeframeKey) => {
    setTimeframe(tf);
    setRange(DEFAULT_RANGE_FOR_TF[tf]);
  };

  const handleSelectRange = (rng: RangeKey) => {
    setRange(rng);
    // Automatically step timeframe to match long-term/short-term horizon smoothly
    if ((rng === "1M" || rng === "6M" || rng === "1Y" || rng === "5Y" || rng === "MAX") && (timeframe === "1m" || timeframe === "3m" || timeframe === "5m")) {
      setTimeframe(DEFAULT_TF_FOR_RANGE[rng]);
    } else if (rng === "1D" && (timeframe === "1d" || timeframe === "1wk")) {
      setTimeframe("1m");
    } else if (rng === "5D" && (timeframe === "1d" || timeframe === "1wk")) {
      setTimeframe("5m");
    }
  };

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

  const symbolChange =
    activeTab === "NIFTY50"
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
            onChange={setActiveTab}
            options={[
              { value: "NIFTY50", label: "NIFTY 50" },
              { value: "BANKNIFTY", label: "BANK NIFTY" },
              { value: "INDIAVIX", label: "INDIA VIX" },
            ]}
          />
          <Segmented
            size="xs"
            value={timeframe}
            onChange={handleSelectTimeframe}
            options={TIMEFRAMES.map((tf) => ({ value: tf, label: tf }))}
          />
          <Segmented
            size="xs"
            value={range}
            onChange={handleSelectRange}
            options={RANGES.map((rng) => ({ value: rng, label: rng }))}
          />
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {!isLongTerm && activeTab !== "INDIAVIX" && (
            <ChipToggle active={showVWAP} onClick={() => setShowVWAP(!showVWAP)} tone="warn" title="Session VWAP curve and spot-equivalent VWAP">
              VWAP
            </ChipToggle>
          )}
          {activeTab !== "INDIAVIX" && (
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
            <IconButton title={isMaximized ? "Restore layout" : "Maximize chart"} onClick={onToggleMaximize} active={isMaximized}>
              {isMaximized ? <Minimize2 size={14} /> : <Maximize2 size={14} />}
            </IconButton>
          )}
        </div>
      </div>

      {/* Chart canvas with legend overlay */}
      <div className="relative min-h-[140px] w-full flex-1 overflow-hidden">
        <div ref={containerRef} className="h-full w-full" />

        <div className="pointer-events-none absolute left-3 top-2 z-10 space-y-1">
          <div className="flex items-baseline gap-2">
            <span className="text-[13px] font-semibold text-fg">{SYMBOL_LABEL[activeTab]}</span>
            <span className="text-[11px] text-muted">
              {timeframe} · {range}
            </span>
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

          {activeTab !== "INDIAVIX" && currentVWAP > 0 && !isLongTerm && (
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

        {displayedCandles.length === 0 && (
          <div className="pointer-events-none absolute inset-0 flex items-center justify-center bg-surface/70 text-[12px] text-muted">
            <span className="flex items-center gap-2">
              {loading && <Loader2 size={14} className="animate-spin text-accent" />}
              {loading
                ? `Loading ${SYMBOL_LABEL[activeTab]} ${timeframe} candles…`
                : `Waiting for ${SYMBOL_LABEL[activeTab]} candles…`}
            </span>
          </div>
        )}
      </div>
    </div>
  );
}
