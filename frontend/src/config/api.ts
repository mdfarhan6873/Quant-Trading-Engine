const rawBaseUrl = (process.env.NEXT_PUBLIC_API_URL || "http://127.0.0.1:8000").replace(/\/+$/, "");

function deriveWsUrl(httpUrl: string): string {
  if (httpUrl.startsWith("https://")) {
    return `wss://${httpUrl.slice("https://".length)}/ws`;
  }
  if (httpUrl.startsWith("http://")) {
    return `ws://${httpUrl.slice("http://".length)}/ws`;
  }
  return `${httpUrl}/ws`;
}

const rawWsUrl = (process.env.NEXT_PUBLIC_WS_URL || deriveWsUrl(rawBaseUrl)).replace(/\/+$/, "");
const apiToken = (process.env.NEXT_PUBLIC_API_TOKEN || "").trim();

export const API_CONFIG = {
  BASE_URL: rawBaseUrl,
  WS_URL: rawWsUrl,

  wsUrl(): string {
    if (!apiToken) return rawWsUrl;
    const sep = rawWsUrl.includes("?") ? "&" : "?";
    return `${rawWsUrl}${sep}token=${encodeURIComponent(apiToken)}`;
  },

  authHeaders(): Record<string, string> {
    return apiToken ? { "X-API-Key": apiToken } : {};
  },

  ENDPOINTS: {
    KILL_SWITCH: "/api/kill_switch",
  },
};
