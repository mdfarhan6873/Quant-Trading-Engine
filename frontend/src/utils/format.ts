export const isNum = (n: unknown): n is number => typeof n === "number" && Number.isFinite(n);

export function fmt(n: number | null | undefined, dec = 2): string {
  return isNum(n)
    ? n.toLocaleString("en-IN", { minimumFractionDigits: dec, maximumFractionDigits: dec })
    : "—";
}

function sign(n: number): string {
  return n > 0 ? "+" : n < 0 ? "−" : "";
}

export function fmtSigned(n: number | null | undefined, dec = 2): string {
  return isNum(n) ? `${sign(n)}${fmt(Math.abs(n), dec)}` : "—";
}

export function fmtInr(n: number | null | undefined, dec = 2): string {
  return isNum(n) ? `₹${fmt(n, dec)}` : "—";
}

export function fmtInrSigned(n: number | null | undefined, dec = 2): string {
  return isNum(n) ? `${sign(n)}₹${fmt(Math.abs(n), dec)}` : "—";
}

export function fmtPct(n: number | null | undefined, dec = 2): string {
  return isNum(n) ? `${sign(n)}${Math.abs(n).toFixed(dec)}%` : "—";
}

export function fmtCompact(n: number | null | undefined): string {
  if (!isNum(n)) return "—";
  const abs = Math.abs(n);
  if (abs >= 1e7) return `${(n / 1e7).toFixed(2)} Cr`;
  if (abs >= 1e5) return `${(n / 1e5).toFixed(1)} L`;
  if (abs >= 1e3) return `${(n / 1e3).toFixed(1)} K`;
  return n.toLocaleString("en-IN");
}

export function humanize(raw?: string | null): string {
  const s = String(raw || "").replace(/_/g, " ").trim().toLowerCase();
  return s ? s.charAt(0).toUpperCase() + s.slice(1) : "";
}
