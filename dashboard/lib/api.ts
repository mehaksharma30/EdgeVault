export const queries = [
  [
    "TLS delivery · bytes/s",
    "sum(rate(edgevault_bytes_transferred_total[1m]))",
  ],
  [
    "API p95 · ms",
    "histogram_quantile(0.95,sum by(le)(rate(edgevault_api_seconds_bucket[2m])))*1000",
  ],
  ["Active connections", "sum(edgevault_active_connections)"],
  ["Cache hits/s", "sum(rate(edgevault_control_cache_hits_total[1m]))"],
  ["Unverified replicas", "edgevault_unverified_replicas"],
  ["Nodes with drift", "edgevault_drift"],
  ["Earliest active expiry · days", "(edgevault_expiry_seconds >= 0)/86400"],
  ["Edge failures/s", "sum(rate(edgevault_transfer_failure_total[1m]))"],
] as const;
export type Row = Record<string, string | number | boolean | null>;
export type Series = { title: string; points: number[][] };
export async function api(
  token: string,
  path: string,
  body?: object,
  filename?: string,
) {
  const headers: Record<string, string> = { Authorization: "Bearer " + token };
  if (filename) headers["X-EdgeVault-File-Key"] = filename;
  if (body && !filename) headers["Content-Type"] = "application/json";
  const r = await fetch("/api/" + path, {
    cache: "no-store",
    method: body ? "POST" : "GET",
    headers,
    body: body instanceof File ? body : body ? JSON.stringify(body) : undefined,
  });
  if (!r.ok)
    throw Error(
      (await r.json().catch(() => ({}))).detail ||
        "Request failed (" + r.status + ")",
    );
  if (path.endsWith("/content")) return r.blob();
  return r.json();
}
