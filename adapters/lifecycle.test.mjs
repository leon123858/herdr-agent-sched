import assert from "node:assert/strict";
import { test } from "node:test";
import { lifecycle } from "./lifecycle.mjs";

test("host adapters share an identity protocol and isolate sessions and instances", async () => {
  const events = [];
  const send = async (_url, init) => {
    events.push(JSON.parse(init.body));
    return new Response("{}");
  };
  const a = lifecycle({ name: "reviewer", instance: "one", pane: "pane-a", send });
  const b = lifecycle({ name: "reviewer", instance: "two", pane: "pane-b", send });
  const first = a.begin("session-a", "review");
  const second = b.begin("session-b");
  const parallel = a.begin("session-c");
  assert.deepEqual(a.begin("session-a"), first);
  assert.deepEqual(a.headers("session-a"), {
    "x-agent-id": "reviewer@one",
    "x-session-id": "session-a",
    "x-run-id": first.run,
  });
  assert.equal(b.headers("session-b")["x-agent-id"], "reviewer@two");
  await a.finish("session-a", "end");
  const next = a.begin("session-a");
  assert.notEqual(next.run, first.run);
  await a.finish("session-a", "abort", first.run);
  assert.equal(a.headers("session-a")["x-run-id"], next.run);
  assert.equal(a.headers("session-c")["x-run-id"], parallel.run);
  await Promise.all([a.finish("session-a", "end"), a.finish("session-c", "end"), b.finish("session-b", "abort")]);
  assert.deepEqual(events.filter((event) => event.run === second.run).map(({action, pane}) => [action, pane]),
    [["start", "pane-b"], ["abort", "pane-b"]]);
});

test("Herdr heartbeat carries registration and settled reports recovery fallback", async () => {
  const events = [];
  let heartbeat;
  const firstHeartbeat = new Promise((resolve) => { heartbeat = resolve; });
  const sched = lifecycle({
    pane: "pane-a",
    herdrSocket: "session-socket",
    heartbeatMs: 5,
    send: async (_url, init) => {
      const event = JSON.parse(init.body);
      events.push(event);
      if (event.action === "heartbeat") heartbeat();
      return new Response("{}");
    },
  });
  const keepAlive = setTimeout(() => {}, 1000);
  try {
    const identity = sched.begin("session-a");
    await sched.ready("session-a");
    await firstHeartbeat;
    await sched.finish("session-a", "end");
    assert.equal(events.at(-1).action, "herdr-settled");
    assert.ok(events.every((event) => event.run === identity.run &&
      event.pane === "pane-a" && event.herdr_socket === "session-socket"));
  } finally {
    clearTimeout(keepAlive);
    await sched.finish("session-a", "abort");
  }
});
