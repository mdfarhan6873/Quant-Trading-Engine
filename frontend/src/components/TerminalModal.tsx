"use client";

import React, { useEffect } from "react";
import { AlertTriangle, ShieldAlert, XCircle, CheckCircle2, Info, X, Loader2, ShieldCheck } from "lucide-react";
import { cx } from "@/components/ui/primitives";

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

export function TerminalConfirmModal({ modal, busy = false, onCancel, onConfirm }: TerminalConfirmModalProps) {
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

  const iconBox = isDanger ? "bg-down/10 text-down ring-down/25" : isWarning ? "bg-warn/10 text-warn ring-warn/25" : "bg-accent/10 text-accent ring-accent/25";
  const confirmBtnCls = isDanger
    ? "bg-down text-white"
    : isWarning
      ? "bg-warn text-white dark:text-black"
      : "bg-accent text-white";

  const IconComp =
    modal.variant === "danger" ? ShieldAlert : modal.variant === "live" || modal.variant === "warning" ? AlertTriangle : Info;

  return (
    <div
      className="fixed inset-0 z-50 flex select-none items-center justify-center bg-black/55 p-4 backdrop-blur-sm"
      onClick={() => {
        if (!busy) onCancel();
      }}
      role="dialog"
      aria-modal="true"
      aria-labelledby="terminal-modal-title"
    >
      <div
        className="animate-pop-in w-full max-w-md overflow-hidden rounded-xl border border-line bg-surface shadow-2xl shadow-black/40"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-start gap-3 px-5 pb-3 pt-5">
          <div className={cx("flex size-9 shrink-0 items-center justify-center rounded-lg ring-1", iconBox)}>
            <IconComp size={18} />
          </div>
          <div className="min-w-0 flex-1">
            <h2 id="terminal-modal-title" className="text-[15px] font-semibold text-fg">
              {modal.title}
            </h2>
            {modal.subtitle && <p className="mt-0.5 text-[12px] text-muted">{modal.subtitle}</p>}
          </div>
          <button
            type="button"
            disabled={busy}
            onClick={onCancel}
            className="-mr-1 -mt-1 rounded-md p-1 text-muted transition-colors hover:bg-surface-3 hover:text-fg disabled:opacity-40"
            aria-label="Close dialog"
          >
            <X size={16} />
          </button>
        </div>

        <div className="space-y-3 px-5 pb-5">
          <p className="text-[13px] leading-relaxed text-fg-2">{modal.message}</p>

          {modal.highlights && modal.highlights.length > 0 && (
            <div className="divide-y divide-line rounded-lg border border-line bg-surface-2">
              {modal.highlights.map((item, idx) => {
                const valCls =
                  item.tone === "positive"
                    ? "text-up"
                    : item.tone === "warning"
                      ? "text-warn"
                      : item.tone === "danger"
                        ? "text-down"
                        : "text-fg";
                return (
                  <div key={idx} className="flex items-center justify-between gap-3 px-3 py-2">
                    <span className="text-[12px] text-muted">{item.label}</span>
                    <span className={cx("num text-right text-[12px] font-medium", valCls)}>{item.value}</span>
                  </div>
                );
              })}
            </div>
          )}

          {modal.variant === "live" && (
            <div className="flex items-start gap-2.5 rounded-lg border border-up/25 bg-up/10 px-3 py-2.5 text-[12px] leading-relaxed text-fg-2">
              <ShieldCheck size={15} className="mt-0.5 shrink-0 text-up" />
              <span>
                Only the validated <strong className="font-semibold text-fg">narrow opening-range breakout</strong> auto-executes: 1 lot,
                NIFTY 2 strikes ITM, index stop or 15:10 exit, broker stop-loss at −55% premium. AI signals stay advisory.
              </span>
            </div>
          )}
        </div>

        <div className="flex items-center justify-end gap-2 border-t border-line bg-surface-2 px-5 py-3">
          <button
            type="button"
            disabled={busy}
            onClick={onCancel}
            className="h-8 rounded-md border border-line-strong/70 bg-surface px-3.5 text-[12.5px] font-medium text-fg-2 transition-colors hover:bg-surface-3 hover:text-fg disabled:opacity-50"
          >
            {modal.cancelLabel || "Cancel"}
          </button>
          <button
            type="button"
            disabled={busy}
            onClick={onConfirm}
            className={cx(
              "inline-flex h-8 items-center gap-1.5 rounded-md px-3.5 text-[12.5px] font-semibold shadow-sm transition-[filter,transform] hover:brightness-110 active:scale-[0.97] disabled:opacity-60",
              confirmBtnCls,
            )}
          >
            {busy && <Loader2 size={13} className="animate-spin" />}
            <span>{busy ? "Processing…" : modal.confirmLabel}</span>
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

  const accent =
    toast.tone === "success" ? "text-up" : toast.tone === "error" ? "text-down" : toast.tone === "warning" ? "text-warn" : "text-accent";
  const bar =
    toast.tone === "success" ? "bg-up" : toast.tone === "error" ? "bg-down" : toast.tone === "warning" ? "bg-warn" : "bg-accent";

  const IconComp =
    toast.tone === "success" ? CheckCircle2 : toast.tone === "error" ? XCircle : toast.tone === "warning" ? AlertTriangle : Info;

  return (
    <div key={toast.id} className="animate-flash-in fixed right-3 top-16 z-50 w-full max-w-sm">
      <div className="relative flex items-start gap-3 overflow-hidden rounded-lg border border-line bg-surface py-3 pl-4 pr-3 shadow-xl shadow-black/25">
        <span className={cx("absolute inset-y-0 left-0 w-1", bar)} />
        <IconComp size={17} className={cx("mt-0.5 shrink-0", accent)} />
        <div className="min-w-0 flex-1">
          <div className="text-[12.5px] font-semibold text-fg">{toast.title}</div>
          <div className="mt-0.5 break-words text-[12px] leading-snug text-fg-2">{toast.message}</div>
        </div>
        <button
          type="button"
          onClick={onDismiss}
          className="shrink-0 rounded p-0.5 text-muted transition-colors hover:text-fg"
          aria-label="Dismiss notification"
        >
          <X size={14} />
        </button>
      </div>
    </div>
  );
}
