import assert from "node:assert/strict";
import { test } from "node:test";
import piExtension from "./pi/agentsched.ts";
import openCodePlugin from "./opencode/index.mjs";

test("Pi keeps its Run through intermediate end and provider retries", async (t) => {
  const events = [];
  t.mock.method(globalThis, "fetch", async (_url, init) => {
    events.push(JSON.parse(init.body));
    return new Response("{}");
  });
  const prior = process.env.SCHED_MODEL;
  process.env.SCHED_MODEL = "demo";
  t.after(() => {
    if (prior === undefined) delete process.env.SCHED_MODEL;
    else process.env.SCHED_MODEL = prior;
  });
  const hooks = new Map();
  piExtension({
    registerProvider(name, provider) {
      assert.equal(name, "agentsched");
      assert.equal(provider.api, "openai-completions");
    },
    on(name, handler) { hooks.set(name, handler); },
  });
  const context = (session) => ({
    model: { provider: "agentsched" },
    sessionManager: { getSessionId: () => session },
  });
  const inference = (session) => {
    const event = { headers: { "x-agentsched-provider": "agentsched" } };
    hooks.get("before_provider_headers")(event, context(session));
    return event.headers;
  };
  hooks.get("before_agent_start")({ prompt: "review A" }, context("A"));
  const first = inference("A");
  const secondSession = inference("B");
  assert.equal(hooks.has("agent_end"), false);
  assert.equal(inference("A")["x-run-id"], first["x-run-id"]);
  assert.notEqual(secondSession["x-run-id"], first["x-run-id"]);
  await hooks.get("agent_settled")({ aborted: true }, context("A"));
  assert.equal(events.at(-1).action, "abort");
  assert.equal(events.at(-1).run, first["x-run-id"]);
  await hooks.get("session_shutdown")({}, context("B"));
});

test("OpenCode labels only the scheduled provider and closes execution on host events", async (t) => {
  const events = [];
  let publish;
  const hooks = new Map();
  t.mock.method(globalThis, "fetch", async (_url, init) => {
    events.push(JSON.parse(init.body));
    return new Response("{}");
  });
  const dispose = await openCodePlugin.setup({
    session: {
      async hook(name, handler, options) {
        if (name === "model.request") assert.equal(options.providerID, "agentsched");
        hooks.set(name, handler);
        return { dispose() { hooks.delete(name); } };
      },
    },
    event: {
      async *subscribe({ signal }) {
        while (!signal.aborted) {
          const event = await new Promise((resolve) => {
            publish = resolve;
            signal.addEventListener("abort", () => resolve(null), { once: true });
          });
          if (event) yield event;
        }
      },
    },
  });
  t.after(dispose);
  function request(sessionID) {
    const headers = {};
    hooks.get("model.request")({ sessionID, headers });
    return headers;
  }
  hooks.get("prompt")({ sessionID: "A", prompt: { text: "review A" } });
  const a = request("A");
  const b = request("B");
  assert.equal(request("A")["x-run-id"], a["x-run-id"]);
  publish({ type: "session.execution.succeeded", data: { sessionID: "A" } });
  await new Promise(setImmediate);
  assert.equal(events.at(-1).action, "end");
  assert.equal(events.at(-1).run, a["x-run-id"]);
  assert.equal(request("B")["x-run-id"], b["x-run-id"]);
  assert.notEqual(request("A")["x-run-id"], a["x-run-id"]);
});
