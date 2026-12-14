import type { OrbTrendDayState, Position } from "@/types/market";
import type { Tone } from "@/components/ui/primitives";

export const PLAYBOOK_NAME = "Narrow ORB trend day";

export interface OrbStatusMeta {
  label: string;
  short: string;
  tone: Tone;
  pulse?: boolean;
  detail: string;
}

export function orbStatusMeta(orb?: OrbTrendDayState | null, autoExecute = false): OrbStatusMeta {
  const side = orb?.side || "";
  const sideTone: Tone = side === "PUT" ? "down" : "up";
  switch (orb?.status) {
    case "WAITING_OPENING_RANGE":
      return {
        label: "Building opening range",
        short: "Opening range",
        tone: "info",
        pulse: true,
        detail: "Recording the 09:15–09:30 high and low.",
      };
    case "OPENING_RANGE_UNAVAILABLE":
      return {
        label: "Opening range unavailable",
        short: "No range data",
        tone: "warn",
        detail: "1-minute bars for 09:15–09:30 are missing, so there is no trade today.",
      };
    case "INSUFFICIENT_HISTORY":
      return {
        label: "Width history warming up",
        short: "Warming up",
        tone: "warn",
        detail: `Needs at least 10 prior sessions of opening-range widths (has ${orb?.history_sessions ?? 0}).`,
      };
    case "RANGE_TOO_WIDE":
      return {
        label: "Range too wide · standing aside",
        short: "Too wide",
        tone: "neutral",
        detail: "The opening range is wider than the 40th percentile of the last 20 sessions. The edge only holds on narrow days.",
      };
    case "ARMED":
      return {
        label: "Armed · awaiting breakout",
        short: "Armed",
        tone: "accent",
        pulse: true,
        detail: autoExecute
          ? "Narrow range confirmed. Enters on the first 1-minute close beyond the range before 14:44."
          : "Narrow range confirmed. A 1-minute close beyond the range before 14:44 asks the AI to confirm.",
      };
    case "NO_BREAKOUT":
      return {
        label: "No breakout today",
        short: "No breakout",
        tone: "neutral",
        detail: "The entry window closed at 14:44 without a breakout.",
      };
    case "TRIGGERED":
      return {
        label: `Breakout · ${side} entry signal`,
        short: `${side} signal`,
        tone: sideTone,
        pulse: true,
        detail: `1-minute close ${side === "PUT" ? "below" : "above"} the opening range at ${orb?.breakout_time ?? "—"}. ${
          autoExecute ? "Entry is being routed." : "The AI decides whether to trade it."
        }`,
      };
    case "TRIGGERED_EARLIER":
      return {
        label: `Triggered ${orb?.breakout_time ?? ""} · ${side}`.trim(),
        short: `${side} ${orb?.breakout_time ?? ""}`.trim(),
        tone: sideTone,
        detail: autoExecute ? "The breakout already fired this session. One trade per day." : "The breakout already fired this session.",
      };
    default:
      return {
        label: "Playbook offline",
        short: "Offline",
        tone: "neutral",
        detail: "No opening-range state from the engine yet.",
      };
  }
}

export type StepState = "done" | "active" | "failed" | "pending" | "skipped";

export function orbStepStates(orb?: OrbTrendDayState | null, hasOpenPosition = false): StepState[] {
  switch (orb?.status) {
    case "WAITING_OPENING_RANGE":
      return ["active", "pending", "pending", "pending"];
    case "OPENING_RANGE_UNAVAILABLE":
      return ["failed", "skipped", "skipped", "skipped"];
    case "INSUFFICIENT_HISTORY":
      return ["done", "failed", "skipped", "skipped"];
    case "RANGE_TOO_WIDE":
      return ["done", "failed", "skipped", "skipped"];
    case "ARMED":
      return ["done", "done", "active", "pending"];
    case "NO_BREAKOUT":
      return ["done", "done", "failed", "skipped"];
    case "TRIGGERED":
      return ["done", "done", "done", "active"];
    case "TRIGGERED_EARLIER":
      return ["done", "done", "done", hasOpenPosition ? "active" : "done"];
    default:
      return ["pending", "pending", "pending", "pending"];
  }
}

export function isValidatedPosition(p?: Position | null): boolean {
  return Boolean(p?.exit_profile);
}

export function marketPhaseTone(phase?: string | null): Tone {
  const p = String(phase || "").toUpperCase();
  if (p.includes("BULLISH") || p === "TREND_UP") return "up";
  if (p.includes("BEARISH") || p === "TREND_DOWN") return "down";
  if (p.includes("REVERSAL") || p.includes("PIN")) return "warn";
  if (p.includes("NEUTRAL") || p.includes("RANGE") || p.includes("BALANCE")) return "info";
  return "neutral";
}
