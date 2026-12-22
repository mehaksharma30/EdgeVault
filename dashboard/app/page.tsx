"use client";
import { useEffect, useState, FormEvent } from "react";
import { api, Row, Series } from "../lib/api";

const pages: Record<string, string> = {
  overview: "Fleet overview",
  nodes: "Edge nodes",
  performance: "Performance",
  certificates: "Certificates",
  rotations: "Rotation history",
  configurations: "Configurations",
  "configuration-rollouts": "Deployments",
  files: "Files",
  replicas: "Replication",
  events: "Operations",
  "audit-events": "Audit log",
  settings: "Settings",
};
const fields: Record<string, string> = {
  nodes:
    "node_key region healthy draining config_version reported_config_version certificate_version last_heartbeat",
  certificates: "subject version state not_after issuer fingerprint_sha256",
  rotations: "node_key version state acknowledged_at fingerprint error",
  configurations: "version created_at content_json checksum_sha256",
  "configuration-rollouts":
    "configuration_version strategy state created_at completed_at",
  files: "file_key version byte_size created_at checksum_sha256",
  replicas: "file_key version node_key state verified_at attempts",
  events: "action resource_type actor occurred_at",
  "audit-events": "action actor occurred_at resource_type resource_id detail",
  settings: "property value",
};
function label(key: string) {
  return key.replaceAll("_", " ");
}
function value(key: string, v: Row[string]) {
  if (v == null) return "—";
  if (key === "healthy") return v ? "Healthy" : "Offline";
  if (key === "draining") return v ? "Draining" : "Serving enabled";
  if (/(_at|heartbeat|not_after)$/.test(key))
    return new Date(String(v)).toLocaleString();
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}
function Chart({ s }: { s: Series }) {
  const last = s.points.at(-1),
    max = Math.max(0.001, ...s.points.map((p) => p[1]));
  const line = s.points
    .map(
      ([t, n]) =>
        (t - (last?.[0] || 0) + 900) / 3 + "," + (64 - (60 * n) / max),
    )
    .join(" ");
  return (
    <article>
      <small>{s.title}</small>
      <strong>
        {last
          ? last[1].toLocaleString(undefined, { maximumFractionDigits: 2 })
          : "No samples"}
      </strong>
      <svg
        viewBox="0 0 300 68"
        preserveAspectRatio="none"
        role="img"
        aria-label={s.title}
      >
        <path d="M0 64H300 M0 34H300 M0 4H300" stroke="#e7eef1" />
        <polyline
          fill="none"
          points={line}
          stroke="#008d78"
          strokeWidth="2"
          vectorEffect="non-scaling-stroke"
        />
      </svg>
    </article>
  );
}
const brand = (
  <h2 className="brand">
    <i>◇</i> EdgeVault
  </h2>
);
export default function Console() {
  const [token, setToken] = useState(""),
    [auth, setAuth] = useState(""),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  async function login(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    setBusy(true);
    const t = String(new FormData(e.currentTarget).get("token")).trim();
    try {
      const res = await api(t, "settings");
      setAuth(res.role);
      setToken(t);
      setError("");
    } catch (ex) {
      setError(String(ex));
    } finally {
      setBusy(false);
    }
  }
  if (token)
    return (
      <Workspace
        token={token}
        admin={auth === "admin"}
        logout={() => setToken("")}
      />
    );
  return (
    <div className="login">
      <form onSubmit={login}>
        {brand}
        <h1>Operations console</h1>
        <p>Use your administrator or viewer token to access this fleet.</p>
        <label>
          Access token
          <input name="token" required type="password" autoComplete="off" />
        </label>
        <button disabled={busy}>Sign in</button>
        {error && <p role="alert">{error}</p>}
      </form>
    </div>
  );
}
function Workspace({
  token,
  admin,
  logout,
}: {
  token: string;
  admin: boolean;
  logout: () => void;
}) {
  const [page, setPage] = useState("overview"),
    [records, setRecords] = useState<Record<string, Row[]>>({}),
    [series, setSeries] = useState<Series[]>([]);
  const [query, setQuery] = useState(""),
    [offset, setOffset] = useState(0),
    [revision, refresh] = useState(0),
    [stamp, setStamp] = useState("");
  const [fault, setFault] = useState(""),
    [message, setMessage] = useState(""),
    [busy, setBusy] = useState(false);
  const [detail, inspect] = useState<Row | null>(null);
  useEffect(() => {
    let stopped = false,
      timer: number;
    async function load() {
      const paths =
        page === "overview"
          ? [
              "nodes",
              "rotations",
              "replicas",
              ...(admin ? ["audit-events"] : []),
            ]
          : page === "performance"
            ? []
            : [page === "events" ? "audit-events" : page];
      if (page === "overview" || page === "performance")
        paths.push("telemetry");
      const result = await Promise.allSettled(paths.map((p) => api(token, p)));
      if (stopped) return;
      const next: Record<string, Row[]> = {};
      const errors: string[] = [];
      result.forEach((v, i) => {
        const key = paths[i];
        if (v.status === "rejected") {
          errors.push(key + " · " + v.reason);
          if (key === "telemetry") setSeries([]);
          return;
        }
        if (key === "telemetry") setSeries(v.value);
        else if (key === "settings")
          next.settings = Object.entries(v.value).map(([property, val]) => ({
            property: label(property),
            value: String(val),
          }));
        else next[key] = v.value;
      });
      next.events = (next["audit-events"] || []).filter(
        (r) => !String(r.action).includes("heartbeat"),
      );
      setRecords(next);
      setFault(errors.join(" / "));
      setStamp(new Date().toLocaleTimeString());
      timer = window.setTimeout(load, 5000);
    }
    load();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [page, revision, admin, token]);
  function navigate(p: string) {
    setPage(p);
    refresh((v) => v + 1);
    setOffset(0);
    setQuery("");
    setMessage("");
    setFault("");
    inspect(null);
    setRecords({});
    setStamp("");
    setSeries([]);
  }
  async function act(
    name: string,
    run: () => Promise<unknown>,
    confirm = true,
  ) {
    if (busy || (confirm && !window.confirm(name + "?"))) return;
    setBusy(true);
    setMessage("");
    try {
      await run();
      setMessage(name + " · request completed");
      refresh((v) => v + 1);
    } catch (err) {
      setMessage(String(err));
    } finally {
      setBusy(false);
    }
  }
  function post(name: string, path: string, body: object = {}) {
    return (
      <button
        disabled={busy}
        onClick={() => act(name, () => api(token, path, body))}
      >
        {name}
      </button>
    );
  }
  function actions(k: string, r: Row) {
    if (admin && k === "files")
      return (
        <button
          onClick={() =>
            act(
              "Download",
              async () => {
                const url = URL.createObjectURL(
                  await api(token, "files/" + r.version_id + "/content"),
                );
                const link = document.createElement("a");
                link.href = url;
                link.download = String(r.file_key).split("/").pop()!;
                link.click();
                setTimeout(() => URL.revokeObjectURL(url), 10000);
              },
              false,
            )
          }
        >
          Download
        </button>
      );
    if (!admin) return null;
    if (k === "nodes")
      return post(
        r.draining ? "Resume" : "Drain",
        "nodes/" + r.id + (r.draining ? "/resume" : "/drain"),
      );
    if (k === "replicas")
      return post("Repair", "files/" + r.version_id + "/repair", {
        target_node_key: r.node_key,
      });
    if (k === "configurations" && Number(r.version) > 0)
      return post("Start canary", "configuration-rollouts", {
        strategy: "canary",
        configuration_version: r.version,
      });
    if (
      k === "configuration-rollouts" &&
      r === records[k]?.[0] &&
      r.strategy !== "rollback" &&
      r.state !== "rolled_back"
    )
      return (
        <>
          {r.state === "active" &&
            r.strategy === "canary" &&
            post("Promote", k + "/" + r.id + "/promote")}
          {post("Roll back", k + "/" + r.id + "/rollback")}
        </>
      );
    if (k === "certificates")
      return <button onClick={() => inspect(r)}>Deploy</button>;
  }
  function table(k: string, limit = 12) {
    const small = page === "overview",
      start = small ? 0 : offset;
    const cols = (
      small && k === "nodes"
        ? "node_key healthy region reported_config_version certificate_version last_heartbeat"
        : fields[k]
    ).split(" ");
    const rows = records[k]?.filter((r) =>
      JSON.stringify(r).toLowerCase().includes(query.toLowerCase()),
    );
    return (
      <section>
        <header>
          <h2>{pages[k]}</h2>
          {small ? (
            <button onClick={() => navigate(k)}>View all →</button>
          ) : (
            <input
              aria-label="Filter records"
              placeholder="Filter records"
              value={query}
              onChange={(e) => {
                setQuery(e.target.value);
                setOffset(0);
              }}
            />
          )}
        </header>
        <div className="scroll">
          <table>
            <thead>
              <tr>
                {cols.map((c) => (
                  <th key={c}>{label(c)}</th>
                ))}
                <th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {rows?.slice(start, start + limit).map((r, i) => (
                <tr key={i}>
                  {cols.map((c) => {
                    const v = value(c, r[c]);
                    return (
                      <td key={c} title={v}>
                        <span
                          className={
                            ["healthy", "state"].includes(c)
                              ? /healthy|complete|applied|acknowledged|active|verified|deployed/i.test(
                                  v,
                                )
                                ? "good"
                                : "flag"
                              : ""
                          }
                        >
                          {v}
                        </span>
                      </td>
                    );
                  })}
                  <td>
                    <button onClick={() => inspect(r)}>Details</button>
                    {actions(k, r)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!rows?.length && (
          <p>
            {rows
              ? "No matching records"
              : stamp
                ? "Data unavailable"
                : "Loading…"}
          </p>
        )}
        {!small && rows && (
          <footer>
            {rows.length} records{" "}
            <button disabled={!start} onClick={() => setOffset(start - limit)}>
              Previous
            </button>
            <button
              disabled={start + limit >= rows.length}
              onClick={() => setOffset(start + limit)}
            >
              Next
            </button>
          </footer>
        )}
      </section>
    );
  }
  function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const form = e.currentTarget,
      d = new FormData(form),
      file = d.get("file") as File;
    act("Submit " + pages[page], async () => {
      if (page === "files") await api(token, "files", file, file.name);
      if (page === "configurations")
        await api(token, page, {
          version: Number(d.get("version")),
          content_json: JSON.stringify({
            max_file_bytes: Number(d.get("size")),
            idle_timeout_seconds: Number(d.get("timeout")),
          }),
        });
      if (page === "certificates") {
        const certificate_pem = await file.text();
        if (detail && d.has("key")) {
          const key = d.get("key") as File;
          await api(token, page + "/" + detail.id + "/deploy-bundles", {
            bundles: {
              [String(d.get("node"))]: {
                certificate_pem,
                private_key_pem: await key.text(),
              },
            },
          });
          inspect(null);
        } else
          await api(token, "certificates/import", {
            version: Number(d.get("version")),
            certificate_pem,
          });
      }
      form.reset();
    });
  }
  const nodes = records.nodes || [],
    reps = records.replicas || [];
  return (
    <div className="shell">
      <aside>
        {brand}
        <nav>
          {Object.entries(pages).map(([p, title], i) =>
            !admin && ["events", "audit-events"].includes(p) ? null : (
              <div key={p}>
                {[0, 3, 7, 9].includes(i) && (
                  <small>
                    {
                      (
                        {
                          0: "Monitor",
                          3: "Security & control",
                          7: "Storage",
                          9: "System",
                        } as Record<number, string>
                      )[i]
                    }
                  </small>
                )}
                <button
                  aria-current={page === p ? "page" : undefined}
                  onClick={() => navigate(p)}
                >
                  {title}
                </button>
              </div>
            ),
          )}
        </nav>
        <button onClick={logout}>Sign out</button>
      </aside>
      <div className="workspace">
        <header className="top">
          <span>EdgeVault　 /　 {pages[page]}</span>
          <span>{admin ? "Administrator" : "Viewer"}</span>
        </header>
        <div className="content">
          <header>
            <h1>{pages[page]}</h1>
            <div className="muted">
              {stamp && "Checked " + stamp}{" "}
              <button onClick={() => refresh((v) => v + 1)}>↻ Refresh</button>
            </div>
          </header>
          {fault && <p role="alert">{fault}</p>}
          {(busy || message) && (
            <p role="status">{busy ? "Submitting…" : message}</p>
          )}
          {page === "overview" && (
            <div className="cards">
              {[
                [
                  "Healthy nodes",
                  records.nodes
                    ? nodes.filter((n) => n.healthy).length +
                      " / " +
                      nodes.length
                    : "—",
                ],
                [
                  "Serving nodes",
                  records.nodes
                    ? nodes.filter((n) => n.healthy && !n.draining).length
                    : "—",
                ],
                [
                  "Verified replicas",
                  records.replicas
                    ? reps.filter((r) => r.state === "verified").length +
                      " / " +
                      reps.length
                    : "—",
                ],
                [
                  "Configuration drift",
                  records.nodes
                    ? nodes.filter(
                        (n) => n.config_version !== n.reported_config_version,
                      ).length
                    : "—",
                ],
              ].map(([k, v]) => (
                <article key={k}>
                  <small>{k}</small>
                  <strong>{v}</strong>
                </article>
              ))}
            </div>
          )}
          {["overview", "performance"].includes(page) && (
            <>
              <h3>
                Traffic & health <small>Last 15 minutes</small>
              </h3>
              <div className="cards">
                {series.slice(0, page === "overview" ? 4 : 8).map((s) => (
                  <Chart key={s.title} s={s} />
                ))}
              </div>
            </>
          )}
          {admin &&
            ["files", "configurations", "certificates"].includes(page) && (
              <form onSubmit={submit} key={page}>
                {page !== "files" && (
                  <label>
                    Version
                    <input type="number" name="version" min="1" required />
                  </label>
                )}
                {page === "configurations" ? (
                  <>
                    <label>
                      Max file bytes
                      <input
                        name="size"
                        type="number"
                        min="1"
                        max={2 ** 40}
                        required
                      />
                    </label>
                    <label>
                      Idle timeout (s)
                      <input
                        name="timeout"
                        min="2"
                        max="120"
                        type="number"
                        required
                      />
                    </label>
                  </>
                ) : (
                  <label>
                    {page === "files" ? "File" : "PEM certificate"}
                    <input name="file" type="file" required />
                  </label>
                )}
                <button disabled={busy}>
                  {page === "files"
                    ? "Upload"
                    : page === "certificates"
                      ? "Import certificate"
                      : "Save version"}
                </button>
              </form>
            )}
          {page === "overview" ? (
            <>
              {table("nodes", 3)}
              {table("rotations", 3)}
              {admin && table("events", 5)}
            </>
          ) : (
            page !== "performance" && table(page)
          )}
          {detail && (
            <dialog open>
              <header>
                <h2>Record details</h2>
                <button onClick={() => inspect(null)}>Close</button>
              </header>
              <pre>{JSON.stringify(detail, null, 2)}</pre>
              {admin && page === "certificates" && (
                <form onSubmit={submit}>
                  <label>
                    Node
                    <input name="node" required />
                  </label>
                  <label>
                    Certificate
                    <input name="file" type="file" required />
                  </label>
                  <label>
                    Matching key
                    <input name="key" type="file" required />
                  </label>
                  <button disabled={busy}>Deploy bundle</button>
                </form>
              )}
            </dialog>
          )}
        </div>
      </div>
    </div>
  );
}
