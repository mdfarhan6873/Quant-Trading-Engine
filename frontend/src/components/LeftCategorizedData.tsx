"use client";

import React, { useState } from "react";
import { ChevronRight, Search, Newspaper, Sparkles, History, ExternalLink, ChevronsUpDown } from "lucide-react";
import { MarketStateData, LLMDecisionContract } from "@/types/market";
import { findNearestATMOptions, resolveSpotEqVwap } from "@/utils/healthEvaluator";
import { Badge, ExpandableText, KV, TONE_DOT, Tone, cx, toneOf } from "@/components/ui/primitives";
import { humanize } from "@/utils/format";
import { marketPhaseTone } from "@/utils/playbook";

interface LeftCategorizedDataProps {
  marketState?: MarketStateData | null;
  lastDecision?: LLMDecisionContract | null;
}

function Section({
  title,
  range,
  tone,
  collapsed,
  onToggle,
  children,
}: {
  title: string;
  range: string;
  tone: Tone;
  collapsed: boolean;
  onToggle: () => void;
  children: React.ReactNode;
}) {
  return (
    <section className="border-b border-line last:border-b-0">
      <button
        type="button"
        onClick={onToggle}
        className="group flex w-full items-center justify-between gap-2 px-3 py-2.5 text-left transition-colors hover:bg-surface-3/65"
      >
        <span className="flex min-w-0 items-center gap-2">
          <span className="flex size-5 shrink-0 items-center justify-center rounded border border-line bg-surface text-muted shadow-2xs transition-colors group-hover:border-accent/40 group-hover:text-accent">
            <ChevronRight size={13} className={cx("transition-transform", !collapsed && "rotate-90")} />
          </span>
          <span className={cx("size-1.5 shrink-0 rounded-full", TONE_DOT[tone])} />
          <span className="truncate text-[12px] font-semibold text-fg">{title}</span>
        </span>
        <span className="num shrink-0 text-[10px] text-faint">{range}</span>
      </button>
      {!collapsed && <div className="space-y-2.5 px-3 pb-3">{children}</div>}
    </section>
  );
}

function Tile({ label, value, tone, sub }: { label: string; value: React.ReactNode; tone?: Tone; sub?: React.ReactNode }) {
  const toneCls =
    tone === "up" ? "text-up" : tone === "down" ? "text-down" : tone === "warn" ? "text-warn" : tone === "accent" ? "text-accent" : tone === "violet" ? "text-violet" : "text-fg";
  return (
    <div className="min-w-0 rounded-md border border-line bg-surface-2 px-2 py-1.5">
      <div className="truncate text-[10px] text-muted">{label}</div>
      <div className={cx("num mt-0.5 truncate text-[12px] font-semibold", toneCls)}>{value}</div>
      {sub && <div className="num truncate text-[10px] text-muted">{sub}</div>}
    </div>
  );
}

function Group({ children, className }: { children: React.ReactNode; className?: string }) {
  return <div className={cx("divide-y divide-line rounded-md border border-line px-2.5", className)}>{children}</div>;
}

function Summary({ children }: { children: React.ReactNode }) {
  return <p className="rounded-md border border-line bg-surface px-2.5 py-2 text-[11px] leading-relaxed text-fg-2">{children}</p>;
}

export function LeftCategorizedData({ marketState }: LeftCategorizedDataProps) {
  const [search, setSearch] = useState("");
  const [showAllNews, setShowAllNews] = useState(false);
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({
    A: false,
    B: false,
    C: false,
    D: false,
    E: false,
  });

  const toggleCategory = (cat: string) => {
    setCollapsed((prev) => ({ ...prev, [cat]: !prev[cat] }));
  };

  const ms = marketState;
  const ind = ms?.indices;
  const nifty = ind?.NIFTY50;
  const bank = ind?.BANKNIFTY;
  const it = ind?.NIFTYIT;
  const vix = ind?.INDIAVIX;
  const fl = ms?.orderflow;
  const opt = ms?.options_data;
  const hw = ms?.heavyweights || {};
  const macro = ms?.macro || {};
  const inst = ms?.institutional;
  const prevOHLC = ms?.prev_ohlc;
  const breakingNews = ms?.breaking_news || [];
  const indianNews = ms?.indian_news || [];
  const combinedNews = breakingNews.length > 0 ? breakingNews : indianNews;

  const multiDay = ms?.multi_day_memory;
  const anchors = multiDay?.anchors;
  const engineExp = multiDay?.engine_experience;

  const niftySpot = nifty?.ltp || 0;
  const niftyVwap = resolveSpotEqVwap(nifty);
  const vwapSpread =
    typeof nifty?.dist_to_vwap === "number"
      ? nifty.dist_to_vwap
      : niftySpot > 0 && niftyVwap > 0
        ? niftySpot - niftyVwap
        : null;

  // Find true closest ATM Call & Put strikes
  const niftyChain = opt?.chain?.NIFTY || {};
  const { ceKey: atmCEKey, peKey: atmPEKey, ce: optCE, pe: optPE } = findNearestATMOptions(niftyChain, niftySpot);
  const usePutGreeks = (fl?.NIFTY_CVD ?? 0) < 0 && Boolean(optPE?.delta !== undefined);
  const activeGreeksOpt = usePutGreeks ? optPE : optCE || optPE;
  const activeGreeksLeg = usePutGreeks ? "PE" : optCE ? "CE" : optPE ? "PE" : "";

  // Polarity-aware Order Book Imbalance: CE Bid/Ask vs PE Bid/Ask skew (>1 bullish, <1 bearish)
  const ceObi = (optCE?.tsq || 0) > 0 ? (optCE!.tbq || 0) / optCE!.tsq! : null;
  const peObi = (optPE?.tsq || 0) > 0 ? (optPE!.tbq || 0) / optPE!.tsq! : null;
  const atmObi =
    ceObi !== null && peObi !== null
      ? ceObi / Math.max(peObi, 0.05)
      : ceObi !== null
        ? ceObi
        : peObi !== null
          ? 1.0 / Math.max(peObi, 0.05)
          : null;
  const atmSpread = optCE?.bid_ask_spread ?? optPE?.bid_ask_spread ?? null;

  const fiiCash = inst?.fii_net_crores ?? inst?.fii_cash ?? null;
  const diiCash = inst?.dii_net_crores ?? inst?.dii_cash ?? null;
  const fii3d = anchors?.fii_3d_net_crores ?? fiiCash;
  const pdh = prevOHLC?.NIFTY50?.pdh ?? prevOHLC?.NIFTY50?.high ?? null;
  const pdl = prevOHLC?.NIFTY50?.pdl ?? prevOHLC?.NIFTY50?.low ?? null;

  const fmt = (n?: number | null, dec = 2) =>
    n !== undefined && n !== null && !isNaN(n)
      ? n.toLocaleString("en-IN", { minimumFractionDigits: dec, maximumFractionDigits: dec })
      : "—";
  const signed = (n?: number | null, dec = 2) =>
    n !== undefined && n !== null && !isNaN(n) ? `${n >= 0 ? "+" : "−"}${fmt(Math.abs(n), dec)}` : "—";

  const matchesSearch = (text: string) => {
    if (!search.trim()) return true;
    return text.toLowerCase().includes(search.toLowerCase());
  };

  // Dynamic Analytical Synthesis Messages (computed strictly from real values)
  const catASynthesis = (() => {
    if (!niftySpot) return "Awaiting live NIFTY 50 and futures quotes…";
    const vwapDir =
      vwapSpread !== null
        ? vwapSpread >= 0
          ? `above VWAP (+${vwapSpread.toFixed(1)} pts)`
          : `below VWAP (${vwapSpread.toFixed(1)} pts)`
        : "tracking VWAP";
    const basisTxt =
      nifty?.futures_premium !== undefined
        ? `futures basis ${nifty.futures_premium >= 0 ? "+" : ""}${nifty.futures_premium.toFixed(1)} pts`
        : "basis pending";
    return `NIFTY ₹${fmt(niftySpot, 2)} is trading ${vwapDir}; ${basisTxt}.`;
  })();

  const catBSynthesis = (() => {
    if (!optCE && !optPE) return "Awaiting option chain and Greeks…";
    const ceDoi = optCE?.delta_oi || 0;
    const peDoi = optPE?.delta_oi || 0;
    const ceAction = ceDoi < 0 ? "call short-covering" : ceDoi > 0 ? "call writing" : "flat call OI";
    const peAction = peDoi > 0 ? "put writing" : peDoi < 0 ? "put unwinding" : "flat put OI";
    const ivTxt = optCE?.iv ? `ATM IV ${optCE.iv.toFixed(1)}%` : "IV syncing";
    return `${atmCEKey || "ATM"} shows ${ceAction} (${ceDoi >= 0 ? "+" : ""}${ceDoi.toLocaleString()}) with ${peAction} (${peDoi >= 0 ? "+" : ""}${peDoi.toLocaleString()}). ${ivTxt}, PCR ${(fl?.NIFTY_PCR || 0).toFixed(2)}.`;
  })();

  const catCSynthesis = (() => {
    const cvdVal = fl?.NIFTY_CVD ?? 0;
    const obiStr = atmObi !== null ? `${atmObi.toFixed(2)}× bid/ask` : "depth syncing";
    const spreadStr = atmSpread !== null ? `ATM spread ${atmSpread.toFixed(2)} pts` : "spread pending";
    return `CVD ${cvdVal >= 0 ? "+" : ""}${cvdVal.toLocaleString()} contracts · ${obiStr} · ${spreadStr}.`;
  })();

  const catDSynthesis = (() => {
    const adTxt = fl?.AD_RATIO ? `Breadth A/D ${fl.AD_RATIO.toFixed(2)} (${fl.AD_ADVANCES ?? "?"}/${fl.AD_DECLINES ?? "?"})` : "Breadth syncing";
    const vixTxt = vix?.ltp ? `India VIX ${vix.ltp.toFixed(2)}` : "VIX syncing";
    const bPct = bank?.day_change_pct;
    const itPct = it?.day_change_pct;
    const divTxt =
      bPct !== undefined && itPct !== undefined
        ? Math.sign(bPct) !== Math.sign(itPct) && Math.abs(bPct - itPct) > 0.5
          ? "bank vs IT divergence"
          : "sectors aligned"
        : "sector tracking active";
    return `${adTxt} · ${vixTxt} · ${divTxt}.`;
  })();

  const catESynthesis = (() => {
    const gift = macro?.GIFT_NIFTY ? `GIFT Nifty ${fmt(macro.GIFT_NIFTY, 1)}` : "GIFT Nifty pending";
    const fiiStr = fiiCash !== null ? `FII cash ${fiiCash >= 0 ? "+" : ""}₹${fmt(fiiCash, 1)} Cr` : "FII cash pending";
    const crStr = macro?.CRUDE ? `Brent $${macro.CRUDE.toFixed(2)}` : "Brent pending";
    return `${gift} · ${fiiStr} · ${crStr} · DXY ${macro?.DXY ? macro.DXY.toFixed(2) : "—"}.`;
  })();

  const pcr = fl?.NIFTY_PCR || 0;
  const pcrBias = pcr >= 1.2 ? { label: "Bullish OI", tone: "up" as Tone } : pcr > 0 && pcr < 0.8 ? { label: "Bearish OI", tone: "down" as Tone } : { label: "Balanced OI", tone: "neutral" as Tone };

  const allCollapsed = Object.values(collapsed).every(Boolean);
  const toggleAllCategories = () => {
    const next = !allCollapsed;
    setCollapsed({ A: next, B: next, C: next, D: next, E: next });
  };

  return (
    <aside className="flex h-full w-full select-none flex-col overflow-hidden bg-surface">
      <div className="shrink-0 space-y-2.5 border-b border-line px-3 pb-3 pt-2.5">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-baseline gap-2">
            <span className="text-[12px] font-semibold text-fg">Market</span>
            <span className="text-[11px] text-muted">
              <span className="num text-fg-2">32</span> dimensions
            </span>
          </div>
          <button
            type="button"
            onClick={toggleAllCategories}
            className="inline-flex h-6 items-center gap-1 rounded-md border border-line bg-surface px-2 text-[10.5px] font-medium text-muted shadow-2xs transition-colors hover:border-accent/45 hover:text-accent"
            title={allCollapsed ? "Expand all sections" : "Collapse all sections"}
          >
            <ChevronsUpDown size={12} />
            {allCollapsed ? "Expand" : "Collapse"}
          </button>
        </div>
        <div className="relative">
          <Search size={13} className="absolute left-2.5 top-1/2 -translate-y-1/2 text-faint" />
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Search metric, strike, heavyweight…"
            className="h-8 w-full rounded-md border border-line bg-surface-2 pl-8 pr-2 text-[12px] text-fg outline-none transition-colors placeholder:text-faint focus:border-accent/60"
          />
        </div>
      </div>

      <div className="flex-1 overflow-y-auto overflow-x-hidden">
        {/* Multi-day context */}
        <div className="space-y-2.5 border-b border-line p-3">
          <div className="flex items-center justify-between">
            <span className="flex items-center gap-1.5 text-[12px] font-semibold text-fg">
              <History size={13} className="text-muted" />
              Multi-day context
            </span>
            <Badge>3-day rolling</Badge>
          </div>
          <div className="grid grid-cols-2 gap-1.5">
            <Tile label="3-day high" value={anchors?.nifty_3d_high ? fmt(anchors.nifty_3d_high, 1) : "—"} tone="down" sub="resistance" />
            <Tile label="3-day low" value={anchors?.nifty_3d_low ? fmt(anchors.nifty_3d_low, 1) : "—"} tone="up" sub="support" />
            <Tile label="5-day VWAP" value={anchors?.nifty_weekly_vwap ? fmt(anchors.nifty_weekly_vwap, 1) : "—"} tone="warn" />
            <Tile
              label="FII net cash"
              value={fii3d !== null && fii3d !== undefined ? `${signed(fii3d, 1)} Cr` : "—"}
              tone={(fii3d ?? 0) >= 0 ? "up" : "down"}
            />
          </div>
          <div className="text-[11px] text-muted">
            Bias <span className="font-medium text-fg-2">{humanize(multiDay?.structural_bias) || "Syncing auction context"}</span>
          </div>

          {ms?.quant_rag_context &&
            (() => {
              const rag = ms.quant_rag_context;
              const isAdv = rag.advisory_only ?? (rag.similarity_score < 72 || rag.relevance_tier === "WEAK_ADVISORY");
              return (
                <div className="space-y-1 rounded-md border border-line bg-surface-2 px-2.5 py-2">
                  <div className="flex items-center justify-between gap-2">
                    <span className="flex items-center gap-1 text-[11px] font-medium text-fg-2">
                      <Sparkles size={12} className={isAdv ? "text-muted" : "text-violet"} />
                      Pattern memory {isAdv ? "· advisory" : ""}
                    </span>
                    <Badge tone={isAdv ? "neutral" : "violet"}>
                      {rag.similarity_score}% match{rag.sample_count ? ` · n=${rag.sample_count}` : ""}
                    </Badge>
                  </div>
                  <div className="break-words text-[11.5px] font-medium text-fg">{rag.matched_archetype}</div>
                  <ExpandableText
                    text={rag.quant_directive}
                    lines={2}
                    minChars={72}
                    className="text-[11px] leading-snug text-muted"
                  >
                    {rag.key_risk_warning && (
                      <div className="rounded border border-warn/25 bg-warn/10 px-2 py-1 text-[10.5px] text-fg-2">
                        <span className="font-semibold text-warn">Risk: </span>
                        {rag.key_risk_warning}
                      </div>
                    )}
                  </ExpandableText>
                </div>
              );
            })()}

          {engineExp && (
            <div className="rounded-md border border-up/20 bg-up/5 px-2.5 py-2 text-[11px] leading-snug text-fg-2">
              <div className="mb-0.5 font-medium text-up">Lesson audit</div>
              <ExpandableText text={engineExp.key_lesson || "Maintaining patience protocol."} lines={2} minChars={75} />
            </div>
          )}
        </div>

        {(matchesSearch("spot") || matchesSearch("futures") || matchesSearch("vwap") || matchesSearch("basis")) && (
          <Section title="Spot & futures" range="1–5" tone="accent" collapsed={collapsed.A} onToggle={() => toggleCategory("A")}>
            <Group>
              <KV label="NIFTY spot" value={niftySpot > 0 ? fmt(niftySpot, 2) : "—"} hint={niftySpot > 0 ? (nifty?.source || "live").toLowerCase() : "offline"} />
              <KV label="Bank Nifty spot" value={bank?.ltp ? fmt(bank.ltp, 2) : "—"} />
              <KV label="NIFTY futures" value={nifty?.futures_ltp ? fmt(nifty.futures_ltp, 1) : "—"} hint="current expiry" />
              <KV
                label="Basis"
                value={nifty?.futures_premium !== undefined ? `${signed(nifty.futures_premium, 1)} pts` : "—"}
                hint={nifty?.volume ? `vol ${(nifty.volume / 100000).toFixed(1)}L` : undefined}
              />
              <KV
                label={nifty?.vwap && Math.abs(nifty.vwap - niftyVwap) > 5 ? "VWAP (spot eq)" : "VWAP"}
                value={niftyVwap > 0 ? fmt(niftyVwap, 1) : "—"}
              />
              <KV
                label="Distance to VWAP"
                value={vwapSpread !== null ? `${signed(vwapSpread, 1)} pts` : "—"}
                tone={vwapSpread === null ? undefined : vwapSpread >= 0 ? "up" : "down"}
              />
              <KV
                label="Volume delta"
                value={nifty?.delta_volume !== undefined ? signed(nifty.delta_volume, 0) : "—"}
                hint={nifty?.delta_price_1m !== undefined ? `1m Δ ${signed(nifty.delta_price_1m, 1)}` : undefined}
              />
              {ms?.quant_signal?.market_phase && (
                <KV
                  label="4-State phase"
                  value={humanize(ms.quant_signal.market_phase)}
                  tone={marketPhaseTone(ms.quant_signal.market_phase)}
                  hint={ms.quant_signal.playbook ? humanize(ms.quant_signal.playbook) : undefined}
                />
              )}
              {(nifty?.short_term?.candle_pattern && nifty.short_term.candle_pattern !== "NONE") ||
              (nifty?.short_term?.momentum_deceleration && nifty.short_term.momentum_deceleration !== "NONE") ? (
                <KV
                  label="5m microstructure"
                  value={
                    nifty?.short_term?.candle_pattern && nifty.short_term.candle_pattern !== "NONE"
                      ? humanize(nifty.short_term.candle_pattern)
                      : humanize(nifty?.short_term?.momentum_deceleration)
                  }
                  tone={
                    nifty?.short_term?.candle_bias === "BULLISH"
                      ? "up"
                      : nifty?.short_term?.candle_bias === "BEARISH"
                        ? "down"
                        : "warn"
                  }
                  hint={
                    nifty?.short_term?.exhaustion_ratio !== undefined
                      ? `exh ${nifty.short_term.exhaustion_ratio.toFixed(2)}`
                      : undefined
                  }
                />
              ) : null}
              {nifty?.short_term?.atr_5m_pts !== undefined && (
                <KV
                  label="ATR(5m) · ADX"
                  value={`${fmt(nifty.short_term.atr_5m_pts, 1)} pts`}
                  hint={nifty.short_term.adx14_5m !== undefined && nifty.short_term.adx14_5m !== null ? `ADX ${fmt(nifty.short_term.adx14_5m, 1)}` : undefined}
                />
              )}
            </Group>
            <Summary>{catASynthesis}</Summary>
          </Section>
        )}

        {(matchesSearch("option") || matchesSearch("greek") || matchesSearch("delta") || matchesSearch("pcr") || matchesSearch("gex")) && (
          <Section title="Options & Greeks" range="6–16" tone="violet" collapsed={collapsed.B} onToggle={() => toggleCategory("B")}>
            <div className="grid grid-cols-2 gap-1.5">
              {(
                [
                  { key: atmCEKey || "ATM call", o: optCE, positiveWhenNegative: true, labels: ["Cover", "Write"] },
                  { key: atmPEKey || "ATM put", o: optPE, positiveWhenNegative: false, labels: ["Unwind", "Write"] },
                ] as const
              ).map(({ key, o, positiveWhenNegative, labels }) => {
                const doi = o?.delta_oi;
                const good = doi === undefined ? null : positiveWhenNegative ? doi < 0 : doi > 0;
                return (
                  <div key={key} className="min-w-0 rounded-md border border-line bg-surface-2 px-2 py-1.5">
                    <div className="num truncate text-[10.5px] font-medium text-muted">{key}</div>
                    <div className="num mt-0.5 text-[13px] font-semibold text-fg">{o?.ltp !== undefined ? `₹${o.ltp.toFixed(2)}` : "—"}</div>
                    <div className="num mt-0.5 text-[10.5px] text-muted">
                      ΔOI{" "}
                      <span className={good === null ? "" : good ? "text-up" : "text-down"}>
                        {doi !== undefined ? `${doi >= 0 ? "+" : "−"}${(Math.abs(doi) / 1000).toFixed(1)}k ${doi < 0 ? labels[0] : doi > 0 ? labels[1] : "flat"}` : "—"}
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
            <div>
              <div className="mb-1 flex items-center justify-between text-[10.5px] text-muted">
                <span>Greeks{activeGreeksLeg ? ` · ${activeGreeksLeg}` : ""}</span>
                <span>{activeGreeksOpt?.delta !== undefined ? "Black-Scholes" : "pending"}</span>
              </div>
              <div className="grid grid-cols-4 gap-1.5">
                <Tile label="Delta" value={activeGreeksOpt?.delta !== undefined ? activeGreeksOpt.delta.toFixed(2) : "—"} tone="accent" />
                <Tile label="Gamma" value={activeGreeksOpt?.gamma !== undefined ? activeGreeksOpt.gamma.toFixed(4) : "—"} tone="violet" />
                <Tile label="Theta" value={activeGreeksOpt?.theta !== undefined ? activeGreeksOpt.theta.toFixed(1) : "—"} tone="down" />
                <Tile label="IV" value={activeGreeksOpt?.iv !== undefined ? `${activeGreeksOpt.iv.toFixed(1)}%` : "—"} tone="warn" />
              </div>
            </div>
            <Group>
              <KV label="Put-call ratio" value={fl?.NIFTY_PCR ? fl.NIFTY_PCR.toFixed(2) : "—"} hint={pcrBias.label.toLowerCase()} tone={pcrBias.tone} />
              <KV
                label="Net GEX"
                value={opt?.NIFTY_GEX !== undefined && opt.NIFTY_GEX !== 0 ? `${signed(opt.NIFTY_GEX / 1e9, 2)} B` : "—"}
                tone={(opt?.NIFTY_GEX || 0) >= 0 ? "accent" : "down"}
              />
              <KV label="Max pain" value={opt?.NIFTY_MAXPAIN ? fmt(opt.NIFTY_MAXPAIN, 0) : "—"} hint={`${Object.keys(niftyChain).length} contracts`} />
              {(ms?.quant_intel?.call_wall_strike || ms?.quant_intel?.put_wall_strike) && (
                <KV
                  label="OI walls (PE / CE)"
                  value={`${ms.quant_intel.put_wall_strike ? fmt(ms.quant_intel.put_wall_strike, 0) : "—"} / ${ms.quant_intel.call_wall_strike ? fmt(ms.quant_intel.call_wall_strike, 0) : "—"}`}
                />
              )}
              {(ms?.quant_intel?.atm_ce_trend || ms?.quant_intel?.atm_pe_trend) && (
                <KV
                  label="ATM buildup (CE / PE)"
                  value={`${ms.quant_intel.atm_ce_trend || "—"} / ${ms.quant_intel.atm_pe_trend || "—"}`}
                  hint={
                    ms.quant_intel.strike_vol_surge_ratio && ms.quant_intel.strike_vol_surge_ratio > 1
                      ? `vol ${ms.quant_intel.strike_vol_surge_ratio.toFixed(2)}×`
                      : undefined
                  }
                />
              )}
            </Group>
            <Summary>{catBSynthesis}</Summary>
          </Section>
        )}

        {(matchesSearch("orderflow") || matchesSearch("cvd") || matchesSearch("depth") || matchesSearch("imbalance")) && (
          <Section title="Order flow" range="17–20" tone="up" collapsed={collapsed.C} onToggle={() => toggleCategory("C")}>
            <div className="flex items-end justify-between rounded-md border border-line bg-surface-2 px-2.5 py-2">
              <div>
                <div className="text-[10.5px] text-muted">Cumulative volume delta</div>
                <div className={cx("num mt-0.5 text-[16px] font-semibold", (fl?.NIFTY_CVD || 0) >= 0 ? "text-up" : "text-down")}>
                  {fl?.NIFTY_CVD !== undefined ? `${fl.NIFTY_CVD >= 0 ? "+" : "−"}${Math.abs(fl.NIFTY_CVD).toLocaleString()}` : "—"}
                </div>
              </div>
              <div className="text-right">
                <Badge tone={fl?.NIFTY_CVD ? (fl.NIFTY_CVD > 0 ? "up" : "down") : "neutral"}>
                  {fl?.NIFTY_CVD ? (fl.NIFTY_CVD > 0 ? "Buy flow" : "Sell flow") : "Neutral"}
                </Badge>
                <div className="num mt-1 text-[10.5px] text-muted">
                  BN {fl?.BANKNIFTY_CVD !== undefined ? `${fl.BANKNIFTY_CVD >= 0 ? "+" : "−"}${Math.abs(fl.BANKNIFTY_CVD).toLocaleString()}` : "—"}
                </div>
              </div>
            </div>
            <Group>
              <KV label="Option book imbalance" value={atmObi !== null ? `${atmObi.toFixed(2)}×` : "—"} tone={(atmObi || 1) >= 1 ? "up" : "down"} hint="bid/ask" />
              <KV label="ATM bid-ask spread" value={atmSpread !== null ? `${atmSpread.toFixed(2)} pts` : "—"} />
            </Group>
            <Summary>{catCSynthesis}</Summary>
          </Section>
        )}

        {(matchesSearch("breadth") || matchesSearch("heavyweight") || matchesSearch("hdfc") || matchesSearch("reliance") || matchesSearch("vix")) && (
          <Section title="Breadth & heavyweights" range="21–26" tone="warn" collapsed={collapsed.D} onToggle={() => toggleCategory("D")}>
            <div className="rounded-md border border-line">
              <div className="flex items-center justify-between border-b border-line px-2.5 py-1.5 text-[10.5px] text-muted">
                <span>Top index drivers</span>
                <span>wt · price · book</span>
              </div>
              <div className="divide-y divide-line px-2.5">
                {(Object.keys(hw).length > 0
                  ? Object.entries(hw)
                      .sort(([, a], [, b]) => {
                        const scoreA = ((a?.weight || 0) + 1) * Math.abs(a?.day_change_pct || 0) + (a?.weight || 0) * 0.01;
                        const scoreB = ((b?.weight || 0) + 1) * Math.abs(b?.day_change_pct || 0) + (b?.weight || 0) * 0.01;
                        return scoreB - scoreA;
                      })
                      .slice(0, 4)
                  : (["HDFCBANK", "RELIANCE", "ICICIBANK", "INFY"].map((s) => [s, undefined]) as Array<[string, undefined]>)
                ).map(([sym, item]) => (
                  <div key={sym} className="flex items-center justify-between gap-2 py-1.5 text-[11.5px]">
                    <span className="min-w-0 truncate font-medium text-fg">
                      {sym}
                      {item?.weight ? <span className="num ml-1 text-[10px] font-normal text-faint">{item.weight.toFixed(1)}%</span> : null}
                    </span>
                    <span className="num flex shrink-0 items-baseline gap-1.5">
                      <span className="text-fg-2">{item?.ltp ? fmt(item.ltp, 1) : "—"}</span>
                      {item?.day_change_pct !== undefined && (
                        <span className={cx("text-[10.5px]", item.day_change_pct >= 0 ? "text-up" : "text-down")}>
                          {item.day_change_pct >= 0 ? "+" : "−"}
                          {Math.abs(item.day_change_pct).toFixed(1)}%
                        </span>
                      )}
                      <span className={cx("w-10 text-right text-[10.5px]", item && item.imbalance >= 1.2 ? "text-up" : "text-muted")}>
                        {item?.imbalance !== undefined ? `${item.imbalance.toFixed(2)}×` : "—"}
                      </span>
                    </span>
                  </div>
                ))}
              </div>
            </div>
            <Group>
              <KV
                label="Advance / decline"
                value={fl?.AD_RATIO ? fl.AD_RATIO.toFixed(2) : "—"}
                hint={fl?.AD_RATIO ? `${fl.AD_ADVANCES ?? "?"} / ${fl.AD_DECLINES ?? "?"}` : undefined}
                tone={(fl?.AD_RATIO || 0) >= 1 ? "up" : "down"}
              />
              <KV
                label="Bank vs IT"
                value={
                  bank?.day_change_pct !== undefined && it?.day_change_pct !== undefined
                    ? `${signed(bank.day_change_pct, 1)}% · ${signed(it.day_change_pct, 1)}%`
                    : "—"
                }
              />
              <KV
                label="India VIX"
                value={vix?.ltp ? vix.ltp.toFixed(2) : "—"}
                hint={vix?.ltp ? signed(vix.delta_vix || 0, 2) : undefined}
                tone={toneOf(vix?.delta_vix, true)}
              />
              <KV label="Prev day high / low" value={pdh && pdl ? `${fmt(pdh, 0)} / ${fmt(pdl, 0)}` : "—"} />
            </Group>
            <Summary>{catDSynthesis}</Summary>
          </Section>
        )}

        {(matchesSearch("macro") || matchesSearch("news") || matchesSearch("crude") || matchesSearch("dxy") || matchesSearch("fii") || matchesSearch("gift")) && (
          <Section title="Macro & news" range="27–32" tone="info" collapsed={collapsed.E} onToggle={() => toggleCategory("E")}>
            <div className="grid grid-cols-4 gap-1.5">
              <Tile label="GIFT" value={macro?.GIFT_NIFTY ? fmt(macro.GIFT_NIFTY, 0) : "—"} tone="accent" />
              <Tile label="DXY" value={macro?.DXY ? macro.DXY.toFixed(2) : "—"} />
              <Tile label="Brent" value={macro?.CRUDE ? `$${macro.CRUDE.toFixed(1)}` : "—"} />
              <Tile label="US 10Y" value={macro?.BOND_10Y ? `${macro.BOND_10Y.toFixed(2)}%` : "—"} />
            </div>
            <div className="rounded-md border border-line">
              <div className="flex items-center justify-between border-b border-line px-2.5 py-1.5 text-[10.5px] text-muted">
                <span className="flex items-center gap-1">
                  <Newspaper size={11} />
                  Headlines
                </span>
                <div className="flex items-center gap-2">
                  <span className="num">{combinedNews.length}</span>
                  {combinedNews.length > 3 && (
                    <button
                      type="button"
                      onClick={() => setShowAllNews((v) => !v)}
                      className="text-[10.5px] font-medium text-accent hover:underline"
                    >
                      {showAllNews ? "Top 3" : `Show all ${combinedNews.length}`}
                    </button>
                  )}
                </div>
              </div>
              <div className="divide-y divide-line">
                {combinedNews.length > 0 ? (
                  (showAllNews ? combinedNews : combinedNews.slice(0, 3)).map((item, idx) => {
                    const obj = typeof item === "object" && item !== null ? item : null;
                    const title = obj ? obj.title || obj.headline || "" : String(item || "");
                    const summary = obj?.summary && obj.summary !== title ? obj.summary : "";
                    const metaBits = [obj?.source, obj?.date, obj?.sentiment].filter(Boolean).join(" · ");
                    return (
                      <div key={idx} className="px-2.5 py-1.5 text-[11.5px] leading-snug text-fg-2">
                        <ExpandableText text={title} lines={2} minChars={56}>
                          {summary && <div className="text-[11px] leading-relaxed text-muted">{summary}</div>}
                          {(metaBits || obj?.link) && (
                            <div className="flex flex-wrap items-center justify-between gap-2 pt-0.5 text-[10.5px] text-faint">
                              {metaBits && <span>{metaBits}</span>}
                              {obj?.link && (
                                <a
                                  href={obj.link}
                                  target="_blank"
                                  rel="noopener noreferrer"
                                  onClick={(e) => e.stopPropagation()}
                                  className="inline-flex items-center gap-1 text-accent hover:underline"
                                >
                                  Source <ExternalLink size={10} />
                                </a>
                              )}
                            </div>
                          )}
                        </ExpandableText>
                      </div>
                    );
                  })
                ) : (
                  <div className="px-2.5 py-2 text-[11.5px] text-muted">Awaiting RSS headlines…</div>
                )}
              </div>
            </div>
            <Group>
              <KV
                label={`FII net cash${inst?.date ? ` · ${inst.date}` : ""}`}
                value={fiiCash !== null ? `${signed(fiiCash, 2)} Cr` : "—"}
                tone={(fiiCash ?? 0) >= 0 ? "up" : "down"}
              />
              <KV
                label="DII net cash"
                value={diiCash !== null && diiCash !== undefined ? `${signed(diiCash, 2)} Cr` : "—"}
                tone={(diiCash ?? 0) >= 0 ? "up" : "down"}
              />
            </Group>
            <Summary>{catESynthesis}</Summary>
          </Section>
        )}
      </div>
    </aside>
  );
}
