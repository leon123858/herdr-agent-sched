import { randomUUID } from "node:crypto";

export function lifecycle({
  base = process.env.SCHED_URL ?? "http://127.0.0.1:8787",
  name = process.env.SCHED_AGENT_NAME ?? "agent",
  instance = process.env.SCHED_AGENT_INSTANCE ?? randomUUID(),
  pane = process.env.SCHED_PANE_ID ?? process.env.HERDR_PANE_ID ?? "",
  herdrSocket = process.env.SCHED_HERDR_CALLBACKS === "1" ? process.env.HERDR_SOCKET_PATH : "",
  heartbeatMs = 15000,
  send = fetch,
  warn = console.error,
} = {}) {
  const agent = name + "@" + instance;
  const active = new Map();
  const eventURL = new URL("/admin/events", base);

  async function report(action, identity, extra = {}) {
    try {
      const res = await send(eventURL, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ action, ...identity, pane, ...(herdrSocket && pane ? { herdr_socket: herdrSocket } : {}), ...extra }),
        signal: AbortSignal.timeout(3000),
      });
      if (!res.ok) throw new Error("HTTP " + res.status);
      await res.arrayBuffer();
    } catch (error) {
      warn("agentsched lifecycle " + action + " failed: " + error.name);
    }
  }

  function begin(session, task = "", run = randomUUID()) {
    const existing = active.get(session);
    if (existing) {
      if (task && !existing.task) {
        existing.task = task;
        void report("start", existing.identity, { task });
      }
      return existing.identity;
    }
    const identity = { agent, session, run };
    const timer = setInterval(() => void report("heartbeat", identity), heartbeatMs);
    timer.unref();
    const registration = report("start", identity, { task });
    active.set(session, { identity, timer, task, registration });
    return identity;
  }

  async function finish(session, action, run) {
    const current = active.get(session);
    if (!current || (run && current.identity.run !== run)) return;
    active.delete(session);
    clearInterval(current.timer);
    await report(action === "end" && herdrSocket && pane ? "herdr-settled" : action, current.identity);
  }

  function headers(session, run) {
    const current = active.get(session)?.identity;
    if (!current || (run && current.run !== run)) throw new Error("No matching agentsched Run");
    return { "x-agent-id": agent, "x-session-id": session, "x-run-id": current.run };
  }

  function ready(session) {
    if (herdrSocket && pane) return active.get(session)?.registration;
  }

  return { base, begin, finish, headers, ready, agent };
}
