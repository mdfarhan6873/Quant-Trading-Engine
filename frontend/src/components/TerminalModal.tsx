"use client";

import React, { useEffect } from "react";
import { AlertTriangle, ShieldAlert, XCircle, CheckCircle2, Info, X, Loader2, ShieldCheck } from "lucide-react";

export interface TerminalConfirmSpec {
  variant: "live" | "danger" | "warning" | "info";
  title: string;
  subtitle?: string;
  message: string;
  highlights?: Array<{ label: string; value: string; tone?: "neutral" | "positive" | "warning" | "danger" }>;
  confirmLabel: string;
  cancelLabel?: string;
  onConfirm: () => Promise<void> | void;
}

export interface TerminalToastMessage {
  id: number;
  tone: "success" | "error" | "warning" | "info";
  title: string;
  message: string;
}

interface TerminalConfirmModalProps {
  modal: TerminalConfirmSpec | null;
  busy?: boolean;
  onCancel: () => void;
  onConfirm: () => Promise<void>;
}

export function TerminalConfirmModal({
  modal,
  busy = false,
  onCancel,
  onConfirm,
}: TerminalConfirmModalProps) {
  useEffect(() => {
    if (!modal) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !busy) {
        onCancel();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [modal, busy, onCancel]);

  if (!modal) return null;

  const isDanger = modal.variant === "danger" || modal.variant === "live";
  const isWarning = modal.variant === "warning";

  const accentHeader = isDanger
    ? "bg-rose-50/90 border-rose-200 text-rose-900"
    : isWarning
      ? "bg-amber-50/90 border-amber-200 text-amber-900"
      : "bg-sky-50/90 border-sky-200 text-sky-900";

  const accentBadge = isDanger
    ? "bg-rose-100 text-rose-700 border-rose-300"
    : isWarning
      ? "bg-amber-100 text-amber-800 border-amber-300"
      : "bg-sky-100 text-sky-700 border-sky-300";

  const confirmBtnCls = isDanger
    ? "bg-rose-600 hover:bg-rose-700 border-rose-700 text-white"
    : isWarning
      ? "bg-amber-600 hover:bg-amber-700 border-amber-700 text-white"
      : "bg-sky-600 hover:bg-sky-700 border-sky-700 text-white";

  const IconComp =
    modal.variant === "danger"
      ? ShieldAlert
      : modal.variant === "live" || modal.variant === "warning"
        ? AlertTriangle
        : Info;

  const iconCls = isDanger
    ? "text-rose-600"
    : isWarning
      ? "text-amber-600"
      : "text-sky-600";

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-900/50 backdrop-blur-[2px] p-4 font-mono select-none"
      onClick={() => {
        if (!busy) onCancel();
      }}
      role="dialog"
      aria-modal="true"
      aria-labelledby="terminal-modal-title"
    >
      <div
        className="w-full max-w-md bg-white border border-slate-200 rounded-lg shadow-2xl overflow-hidden animate-in fade-in zoom-in-95 duration-150"
        onClick={(e) => e.stopPropagation()}
      >
        {/* Top Accent Header */}
        <div className={`px-4 py-3 border-b flex items-center justify-between ${accentHeader}`}>
          <div className="flex items-center gap-2.5">
            <div className={`p-1.5 rounded-md border bg-white/80 ${accentBadge}`}>
              <IconComp size={16} className={iconCls} />
            </div>
            <div>
              <h2 id="terminal-modal-title" className="text-xs font-extrabold tracking-wide uppercase">
                {modal.title}
              </h2>
              {modal.subtitle && (
                <p className="text-[10px] opacity-80 font-semibold mt-0.5">{modal.subtitle}</p>
              )}
            </div>
          </div>

          <button
            type="button"
            disabled={busy}
            onClick={onCancel}
            className="p-1 rounded text-slate-500 hover:text-slate-900 hover:bg-white/70 transition-colors disabled:opacity-40"
            aria-label="Close confirmation dialog"
          >
            <X size={14} />
          </button>
        </div>

        {/* Body */}
        <div className="p-4 space-y-3 text-xs">
          <p className="font-sans text-[12px] text-slate-700 leading-relaxed">
            {modal.message}
          </p>

          {modal.highlights && modal.highlights.length > 0 && (
            <div className="bg-slate-50 border border-slate-200 rounded-md p-2.5 space-y-1.5">
              {modal.highlights.map((item, idx) => {
                const valCls =
                  item.tone === "positive"
                    ? "text-emerald-700"
                    : item.tone === "warning"
                      ? "text-amber-700"
                      : item.tone === "danger"
                        ? "text-rose-700"
                        : "text-slate-900";
                return (
                  <div key={idx} className="flex items-center justify-between gap-3 text-[10px] border-b border-slate-200/70 last:border-0 pb-1 last:pb-0">
                    <span className="text-slate-500 font-semibold uppercase tracking-wider">{item.label}</span>
                    <span className={`font-bold text-right ${valCls}`}>{item.value}</span>
                  </div>
                );
              })}
            </div>
          )}

          {modal.variant === "live" && (
            <div className="flex items-center gap-2 px-2.5 py-2 rounded bg-emerald-50/80 border border-emerald-200 text-[10px] text-emerald-900">
              <ShieldCheck size={14} className="text-emerald-600 shrink-0" />
              <span>
                Sniper Risk Guard active: <strong>90%+ alignment</strong>, <strong>Deep ITM only</strong>, BE Cost-Lock &amp; auto Broker SL.
              </span>
            </div>
          )}
        </div>

        {/* Footer Actions */}
        <div className="px-4 py-2.5 bg-slate-50 border-t border-slate-200 flex items-center justify-end gap-2">
          <button
            type="button"
            disabled={busy}
            onClick={onCancel}
            className="px-3 py-1.5 rounded border border-slate-300 bg-white hover:bg-slate-100 text-slate-700 font-bold text-[11px] tracking-wider transition-colors disabled:opacity-50"
          >
            {modal.cancelLabel || "CANCEL"}
          </button>
          <button
            type="button"
            disabled={busy}
            onClick={onConfirm}
            className={`px-3.5 py-1.5 rounded border font-bold text-[11px] tracking-wider flex items-center gap-1.5 shadow-xs transition-all active:scale-95 disabled:opacity-60 ${confirmBtnCls}`}
          >
            {busy && <Loader2 size={12} className="animate-spin" />}
            <span>{busy ? "PROCESSING..." : modal.confirmLabel}</span>
          </button>
        </div>
      </div>
    </div>
  );
}

interface TerminalToastBannerProps {
  toast: TerminalToastMessage | null;
  onDismiss: () => void;
}

export function TerminalToastBanner({ toast, onDismiss }: TerminalToastBannerProps) {
  if (!toast) return null;

  const toneCls =
    toast.tone === "success"
      ? "bg-emerald-50 border-emerald-300 text-emerald-950"
      : toast.tone === "error"
        ? "bg-rose-50 border-rose-300 text-rose-950"
        : toast.tone === "warning"
          ? "bg-amber-50 border-amber-300 text-amber-950"
          : "bg-sky-50 border-sky-300 text-sky-950";

  const IconComp =
    toast.tone === "success"
      ? CheckCircle2
      : toast.tone === "error"
        ? XCircle
        : toast.tone === "warning"
          ? AlertTriangle
          : Info;

  const iconCls =
    toast.tone === "success"
      ? "text-emerald-600"
      : toast.tone === "error"
        ? "text-rose-600"
        : toast.tone === "warning"
          ? "text-amber-600"
          : "text-sky-600";

  return (
    <div className="fixed top-12 right-3 z-50 max-w-sm w-full sm:w-auto font-mono">
      <div className={`border rounded-md shadow-lg px-3.5 py-2.5 flex items-start gap-2.5 ${toneCls}`}>
        <IconComp size={15} className={`${iconCls} shrink-0 mt-0.5`} />
        <div className="flex-1 min-w-0">
          <div className="text-[11px] font-extrabold uppercase tracking-wider">{toast.title}</div>
          <div className="text-[11px] font-sans opacity-90 mt-0.5 leading-snug break-words">{toast.message}</div>
        </div>
        <button
          type="button"
          onClick={onDismiss}
          className="text-slate-500 hover:text-slate-900 p-0.5 rounded transition-colors shrink-0"
          aria-label="Dismiss notification"
        >
          <X size={13} />
        </button>
      </div>
    </div>
  );
}
