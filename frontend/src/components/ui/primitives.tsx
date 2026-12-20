"use client";

import React, { useState } from "react";
import { ChevronDown, ChevronUp } from "lucide-react";

export type Tone = "neutral" | "accent" | "up" | "down" | "warn" | "info" | "violet";

export const cx = (...classes: Array<string | false | null | undefined>) => classes.filter(Boolean).join(" ");

export const TONE_TEXT: Record<Tone, string> = {
  neutral: "text-fg-2",
  accent: "text-accent",
  up: "text-up",
  down: "text-down",
  warn: "text-warn",
  info: "text-info",
  violet: "text-violet",
};

export const TONE_SOFT: Record<Tone, string> = {
  neutral: "bg-surface text-fg-2 border-line-strong/80",
  accent: "bg-accent/10 text-accent border-accent/25",
  up: "bg-up/10 text-up border-up/25",
  down: "bg-down/10 text-down border-down/25",
  warn: "bg-warn/10 text-warn border-warn/25",
  info: "bg-info/10 text-info border-info/25",
  violet: "bg-violet/10 text-violet border-violet/25",
};

export const TONE_DOT: Record<Tone, string> = {
  neutral: "bg-faint",
  accent: "bg-accent",
  up: "bg-up",
  down: "bg-down",
  warn: "bg-warn",
  info: "bg-info",
  violet: "bg-violet",
};

export function toneOf(n: number | null | undefined, invert = false): Tone {
  if (typeof n !== "number" || !Number.isFinite(n) || n === 0) return "neutral";
  return (invert ? n < 0 : n > 0) ? "up" : "down";
}

export function Badge({
  tone = "neutral",
  dot = false,
  pulse = false,
  title,
  className,
  children,
}: {
  tone?: Tone;
  dot?: boolean;
  pulse?: boolean;
  title?: string;
  className?: string;
  children: React.ReactNode;
}) {
  return (
    <span
      title={title}
      className={cx(
        "inline-flex h-5 items-center gap-1 whitespace-nowrap rounded-md border px-1.5 text-[10.5px] font-medium leading-none",
        TONE_SOFT[tone],
        className,
      )}
    >
      {dot && <span className={cx("size-1.5 rounded-full bg-current", pulse && "animate-pulse")} />}
      {children}
    </span>
  );
}

export function StatusDot({ tone, pulse = false, className }: { tone: Tone; pulse?: boolean; className?: string }) {
  return <span className={cx("inline-block size-1.5 shrink-0 rounded-full", TONE_DOT[tone], pulse && "animate-pulse", className)} />;
}

export function PanelHeader({
  icon,
  title,
  meta,
  actions,
  className,
}: {
  icon?: React.ReactNode;
  title: React.ReactNode;
  meta?: React.ReactNode;
  actions?: React.ReactNode;
  className?: string;
}) {
  return (
    <div className={cx("flex h-10 shrink-0 items-center justify-between gap-2 border-b border-line bg-surface px-3", className)}>
      <div className="flex min-w-0 items-center gap-2">
        {icon && <span className="shrink-0 text-muted">{icon}</span>}
        <span className="truncate text-[12px] font-semibold text-fg">{title}</span>
        {meta}
      </div>
      {actions && <div className="flex shrink-0 items-center gap-1">{actions}</div>}
    </div>
  );
}

export function Card({ className, children, ...rest }: React.HTMLAttributes<HTMLDivElement>) {
  return (
    <div className={cx("rounded-lg border border-line bg-surface", className)} {...rest}>
      {children}
    </div>
  );
}

export function Stat({
  label,
  value,
  sub,
  tone = "neutral",
  className,
  valueClassName,
}: {
  label: React.ReactNode;
  value: React.ReactNode;
  sub?: React.ReactNode;
  tone?: Tone;
  className?: string;
  valueClassName?: string;
}) {
  return (
    <div className={cx("min-w-0", className)}>
      <div className="caps truncate text-muted">{label}</div>
      <div className={cx("num mt-1 truncate text-[13px] font-semibold", tone === "neutral" ? "text-fg" : TONE_TEXT[tone], valueClassName)}>
        {value}
      </div>
      {sub && <div className="mt-0.5 truncate text-[10.5px] text-muted">{sub}</div>}
    </div>
  );
}

export function KV({
  label,
  value,
  tone,
  hint,
  className,
}: {
  label: React.ReactNode;
  value: React.ReactNode;
  tone?: Tone;
  hint?: React.ReactNode;
  className?: string;
}) {
  return (
    <div className={cx("flex items-baseline justify-between gap-3 py-[5px]", className)}>
      <span className="max-w-[65%] shrink-0 truncate text-[11.5px] text-muted">{label}</span>
      <span className="flex min-w-0 items-baseline gap-1.5">
        {hint && <span className="num min-w-0 truncate text-[10.5px] text-faint">{hint}</span>}
        <span
          className={cx(
            "num shrink-0 whitespace-nowrap text-[12px] font-medium",
            tone && tone !== "neutral" ? TONE_TEXT[tone] : "text-fg",
          )}
        >
          {value}
        </span>
      </span>
    </div>
  );
}

export function Segmented<T extends string>({
  options,
  value,
  onChange,
  size = "sm",
  className,
}: {
  options: Array<{ value: T; label: React.ReactNode; title?: string }>;
  value: T;
  onChange: (next: T) => void;
  size?: "xs" | "sm";
  className?: string;
}) {
  return (
    <div className={cx("inline-flex items-center rounded-lg border border-line bg-surface-2 p-0.5 shadow-[0_1px_1px_rgba(15,23,42,0.02)]", className)}>
      {options.map((opt) => {
        const active = opt.value === value;
        return (
          <button
            key={opt.value}
            type="button"
            title={opt.title}
            aria-pressed={active}
            onClick={() => onChange(opt.value)}
            className={cx(
              "inline-flex items-center justify-center gap-1 whitespace-nowrap rounded-md font-medium transition-all",
              size === "xs" ? "h-5 min-w-6 px-1.5 text-[10.5px]" : "h-6 px-2.5 text-[11.5px]",
              active ? "bg-fg text-surface shadow-xs" : "text-muted hover:bg-surface-3 hover:text-fg",
            )}
          >
            {opt.label}
          </button>
        );
      })}
    </div>
  );
}

export function IconButton({
  title,
  onClick,
  active = false,
  disabled = false,
  className,
  children,
}: {
  title: string;
  onClick?: () => void;
  active?: boolean;
  disabled?: boolean;
  className?: string;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      title={title}
      aria-label={title}
      onClick={onClick}
      disabled={disabled}
      className={cx(
        "inline-flex size-7 shrink-0 items-center justify-center rounded-md border transition-colors disabled:opacity-40",
        active
          ? "border-accent/35 bg-accent/10 text-accent shadow-2xs"
          : "border-transparent text-muted hover:border-line hover:bg-surface-3 hover:text-fg",
        className,
      )}
    >
      {children}
    </button>
  );
}

export function ChipToggle({
  active,
  onClick,
  tone = "accent",
  title,
  children,
}: {
  active: boolean;
  onClick: () => void;
  tone?: Tone;
  title?: string;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      title={title}
      aria-pressed={active}
      onClick={onClick}
      className={cx(
        "inline-flex h-6 items-center gap-1 whitespace-nowrap rounded-md border px-2 text-[11px] font-medium transition-colors",
        active ? TONE_SOFT[tone] : "border-line text-muted hover:bg-surface-3 hover:text-fg",
      )}
    >
      {children}
    </button>
  );
}

export function TabButton({
  active,
  onClick,
  icon,
  count,
  countTone = "neutral",
  children,
}: {
  active: boolean;
  onClick: () => void;
  icon?: React.ReactNode;
  count?: number | string;
  countTone?: Tone;
  children: React.ReactNode;
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      className={cx(
        "relative inline-flex h-10 shrink-0 items-center gap-1.5 px-3 text-[12px] font-medium transition-colors",
        active ? "text-fg" : "text-muted hover:text-fg",
      )}
    >
      {icon && <span className={active ? "text-accent" : ""}>{icon}</span>}
      {children}
      {count !== undefined && (
        <span
          className={cx(
            "num rounded px-1 py-px text-[10px] leading-none",
            countTone === "neutral" ? "bg-surface-3 text-fg-2" : TONE_SOFT[countTone],
          )}
        >
          {count}
        </span>
      )}
      {active && <span className="absolute inset-x-2 bottom-0 h-0.5 rounded-full bg-accent" />}
    </button>
  );
}

export function Meter({ value, tone = "accent", className }: { value: number; tone?: Tone; className?: string }) {
  const pct = Math.max(0, Math.min(100, Number.isFinite(value) ? value : 0));
  return (
    <div className={cx("h-1.5 w-full overflow-hidden rounded-full bg-surface-3", className)}>
      <div className={cx("h-full rounded-full transition-[width] duration-500", TONE_DOT[tone])} style={{ width: `${pct}%` }} />
    </div>
  );
}

export function ExpandableText({
  text,
  lines = 2,
  minChars = 64,
  className,
  fallback = "—",
  children,
}: {
  text?: string | null;
  lines?: 1 | 2 | 3 | 4;
  minChars?: number;
  className?: string;
  fallback?: React.ReactNode;
  children?: React.ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const clean = String(text || "").trim();
  if (!clean && !children) return <span className={className}>{fallback}</span>;
  const canToggle = clean.length > minChars || clean.includes("\n") || Boolean(children);
  const clampCls = lines === 1 ? "line-clamp-1" : lines === 3 ? "line-clamp-3" : lines === 4 ? "line-clamp-4" : "line-clamp-2";

  if (!canToggle) {
    return <span className={cx("select-text break-words", className)}>{clean}</span>;
  }

  return (
    <div className={cx("group min-w-0", className)}>
      <div className={cx("select-text break-words", open ? "whitespace-pre-wrap leading-relaxed" : clampCls)}>{clean}</div>
      {open && children && <div className="mt-1.5 space-y-1">{children}</div>}
      <button
        type="button"
        aria-expanded={open}
        onClick={(e) => {
          e.stopPropagation();
          setOpen((v) => !v);
        }}
        className="mt-1 inline-flex items-center gap-1 rounded-md border border-line bg-surface px-2 py-0.5 text-[10.5px] font-medium text-accent shadow-2xs transition-colors hover:border-accent/45 hover:bg-accent/5"
      >
        {open ? (
          <>
            Show less <ChevronUp size={11} />
          </>
        ) : (
          <>
            Read full <ChevronDown size={11} />
          </>
        )}
      </button>
    </div>
  );
}

export function EmptyState({ icon, title, children }: { icon?: React.ReactNode; title: React.ReactNode; children?: React.ReactNode }) {
  return (
    <div className="flex flex-col items-center justify-center gap-2 rounded-lg border border-dashed border-line-strong/70 px-6 py-8 text-center">
      {icon && <div className="flex size-9 items-center justify-center rounded-full bg-surface-3 text-muted">{icon}</div>}
      <div className="text-[12.5px] font-semibold text-fg">{title}</div>
      {children && <div className="max-w-md text-[11.5px] leading-relaxed text-muted">{children}</div>}
    </div>
  );
}
