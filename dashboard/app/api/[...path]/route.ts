import { queries } from "../../../lib/api";
const backend = process.env.CONTROL_PLANE_URL || "http://localhost:8000";
const prom = process.env.PROMETHEUS_URL || "http://prometheus:9090";
export async function GET(
  req: Request,
  { params }: { params: Promise<{ path: string[] }> },
) {
  const parts = (await params).path;
  const headers = new Headers();
  for (const key of ["authorization", "content-type", "x-edgevault-file-key"])
    if (req.headers.has(key)) headers.set(key, req.headers.get(key)!);
  if (!parts.every((s) => /^[a-z0-9-]+$/.test(s)))
    return Response.json({ detail: "Invalid path" }, { status: 400 });
  const path = parts.join("/");
  try {
    if (path === "telemetry") {
      const check = await fetch(backend + "/v1/settings", {
        headers,
        cache: "no-store",
        signal: AbortSignal.timeout(4000),
      });
      if (!check.ok)
        return Response.json(
          { detail: "Authentication required" },
          { status: check.status },
        );
      const end = Math.floor(Date.now() / 1000);
      const data = await Promise.all(
        queries.map(async ([title, q]) => {
          const r = await fetch(
            prom +
              "/api/v1/query_range?" +
              new URLSearchParams({
                query: q,
                start: String(end - 900),
                end: String(end),
                step: "10",
              }),
            { cache: "no-store", signal: AbortSignal.timeout(5000) },
          );
          if (!r.ok) throw Error();
          const samples = (await r.json()).data.result[0]?.values ?? [];
          return {
            title,
            points: samples
              .map(([t, v]: [number, string]) => [t, Number(v)])
              .filter((p: number[]) => Number.isFinite(p[1])),
          };
        }),
      );
      return Response.json(data, { headers: { "Cache-Control": "no-store" } });
    }
    const opts: RequestInit & { duplex: "half" } = {
      headers,
      method: req.method,
      body: req.body,
      duplex: "half",
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(90000),
    };
    const r = await fetch(backend + "/v1/" + path, opts);
    return new Response(r.body, {
      status: r.status,
      headers: {
        "Content-Type": r.headers.get("content-type") ?? "application/json",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
      },
    });
  } catch {
    return Response.json({ detail: "Upstream unavailable" }, { status: 503 });
  }
}
export const POST = GET;
