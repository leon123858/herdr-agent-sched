import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { access, mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { assertCapacity, inferenceMs, meter, model, phaseMs, positiveInt, runDurationMs, waitFor, withPlugin } from "./harness.mjs";

const promptA = "For the A request, reply with exactly the word amber. Do not call tools.";
const promptB = "For the B request, reply with exactly the word violet. Do not call tools.";
const settleHoldMs = 2000;

async function startAgents({ base, project, manifest, herdr, createPane }, proxy, condition, { hold = false, tools = false } = {}) {
  const scheduled = condition === "run_to_idle";
  const gateway = scheduled ? base : proxy.base;
  const cwd = join(project, condition);
  await mkdir(cwd);
  const settling = join(cwd, "pi-settling");
  const release = join(cwd, "pi-release");
  const provider = scheduled ? "agentsched" : "direct";

  async function startPi(role) {
    const ready = join(cwd, `${role}-ready`);
    const ended = join(cwd, `${role}-settled`);
    const extension = join(cwd, `${role}.mjs`);
    await writeFile(extension, `
    import { access, writeFile } from "node:fs/promises";
    import { setTimeout as delay } from "node:timers/promises";
    export default function (pi) {
      if (${!scheduled}) {
        pi.registerProvider("direct", {
          baseUrl: ${JSON.stringify(gateway + "/v1")},
          apiKey: "local",
          api: "openai-completions",
          models: [{
            id: ${JSON.stringify(model)}, name: ${JSON.stringify(model)}, reasoning: false,
            input: ["text"], contextWindow: 40960, maxTokens: 512,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }
          }]
        });
      }
      pi.on("session_start", () => writeFile(${JSON.stringify(ready)}, ""));
      if (${hold}) pi.on("agent_before_settle", async () => {
        await writeFile(${JSON.stringify(settling)}, "");
        const deadline = Date.now() + ${inferenceMs};
        while (Date.now() < deadline) {
          if (await access(${JSON.stringify(release)}).then(() => true, () => false)) return;
          await delay(25);
        }
        throw new Error("The test did not release Pi before settle");
      });
      pi.on("agent_settled", event => writeFile(${JSON.stringify(ended)},
        JSON.stringify({ at: Date.now(), ok: !event.aborted })));
    }
  `);
    const pane = await createPane(`${condition}-${role}`, cwd);
    const args = ["--provider", provider, "--model", model, "--no-session", "--approve",
      ...(tools ? ["--tools", "read"] : ["--no-tools"]), "--extension", extension];
    if (scheduled) args.push("--extension", join(manifest, "adapters/pi/agentsched.ts"));
    await herdr("agent", "start", `${condition}-${role}`, "--kind", "pi", "--pane", pane,
      "--timeout", String(phaseMs), "--", ...args);
    await waitFor(`${role} session startup`, () => access(ready).then(() => true, () => false));
    return { pane, ended };
  }

  const pi = await startPi("pi");
  const a = pi.pane;
  const settled = pi.ended;
  if (tools) {
    const second = await startPi("pi-peer");
    return { scheduled, a, b: second.pane, settled, bEnd: second.ended, cwd };
  }

  const openCodeEnd = join(cwd, "opencode-end");
  const observer = join(cwd, "observer");
  await mkdir(observer);
  await writeFile(join(observer, "package.json"), JSON.stringify({
    name: "agentsched-test-observer", type: "module", exports: "./index.mjs",
  }));
  await writeFile(join(observer, "index.mjs"), `
    import { writeFile } from "node:fs/promises";
    export default {
      id: "agentsched.test-completion",
      async setup(ctx) {
        const controller = new AbortController();
        async function consume() {
          for await (const event of ctx.event.subscribe({ signal: controller.signal })) {
            if (["session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"].includes(event.type)) {
              await writeFile(${JSON.stringify(openCodeEnd)},
                JSON.stringify({ at: Date.now(), ok: event.type === "session.execution.succeeded" }));
            }
          }
        }
        void consume().catch(error => {
          if (!controller.signal.aborted) console.error(error);
        });
        return () => controller.abort();
      },
    };
  `);
  await writeFile(join(cwd, "opencode.json"), JSON.stringify({
    model: `${provider}/${model}`,
    providers: {
      [provider]: {
        name: provider,
        package: "@opencode/ai/providers/openai-compatible",
        settings: { baseURL: gateway + "/v1", apiKey: "local" },
        models: { [model]: { name: model } },
      },
    },
    plugins: [observer, ...(scheduled ? [join(manifest, "adapters/opencode")] : [])],
  }));

  const b = await createPane(`${condition}-opencode`, cwd);
  await herdr("agent", "start", `${condition}-opencode`, "--kind", "opencode", "--pane", b,
    "--timeout", String(phaseMs), "--", "--standalone");

  return { scheduled, a, b, settling, release, settled, bEnd: openCodeEnd, cwd };
}

test("run_to_idle keeps a real OpenCode request behind a real Pi Run", {
  skip: process.env.RUN_HERDR_OLLAMA !== "1",
}, async t => {
  const proxy = await meter();
  try {
    await withPlugin({
      upstreamURL: proxy.base,
      concurrency: 1,
      usePi: true,
      piBin: process.env.PI_BIN ? resolve(process.env.PI_BIN) : undefined,
      signal: t.signal,
    }, async plugin => {
      const { herdr, status, event } = plugin;
      await event("policy", { target: "run_to_idle" });
      assert.equal((await status()).policy, "run_to_idle");

      for (const condition of ["run_to_idle", "direct"]) {
        const { scheduled, a, b, settling, release, settled } =
          await startAgents(plugin, proxy, condition, { hold: true });

        const offset = proxy.traces.length;
        const traceFor = prompt => proxy.traces.slice(offset)
          .find(trace => (JSON.stringify(trace.prompt) ?? "").includes(prompt));
        const completed = prompt => {
          const trace = traceFor(prompt);
          return trace?.done && trace.finishedMs !== null && trace.firstVisibleMs !== null ? trace : false;
        };
        const runFor = (snapshot, pane) => Object.values(snapshot.runs).find(run => run.pane === pane);
        const sentA = Date.now();
        await herdr("agent", "prompt", a, promptA);
        try {
          await waitFor("Pi waiting before settle", () => access(settling).then(() => true, () => false), inferenceMs);
          assert(completed(promptA), "Pi must have received visible Ollama output before its settle hook");
          const sentB = Date.now();
          await herdr("agent", "prompt", b, promptB);
          let bRun;
          if (scheduled) {
            bRun = await waitFor("B queued while A holds its Run", async () => {
              const snapshot = await status();
              const run = runFor(snapshot, b);
              assert.equal(runFor(snapshot, a)?.state, "active");
              assert.equal(snapshot.owner, runFor(snapshot, a).run);
              assert.equal(snapshot.capacity, 1);
              assertCapacity(snapshot, 1);
              return (snapshot.pending ?? []).some(request => request.run === run?.run) ? run : false;
            });
            assert.equal(bRun.state, "active");
            await delay(settleHoldMs);
            const held = await status();
            assert.equal(runFor(held, a).state, "active");
            assert.equal(held.capacity, 1);
            assert(held.pending.some(request => request.run === bRun.run));
            assert.equal(traceFor(promptB), undefined, "B must not reach Ollama while A remains active");
          } else {
            await waitFor("B reaching Ollama directly while A is still in its settle hook",
              () => traceFor(promptB), inferenceMs);
          }

          const releasedAt = Date.now();
          await writeFile(release, "");
          const bTrace = await waitFor("B visible answer", () => completed(promptB), inferenceMs);
          await waitFor("Pi settled", () => access(settled).then(() => true, () => false));
          if (scheduled) {
            const ended = await waitFor("both scheduled Runs ending", async () => {
              const snapshot = await status();
              const aRun = runFor(snapshot, a);
              const bRun = runFor(snapshot, b);
              return aRun?.state === "end" && bRun?.state === "end" ? { aRun, bRun } : false;
            }, inferenceMs);
            const dispatchAfterA = bTrace.arrivedAt - Date.parse(ended.aRun.finished_at);
            assert(dispatchAfterA >= 0, "B reached Ollama before A's Run ended");
            t.diagnostic(`run_to_idle: A ${ended.aRun.run} ended; B ${ended.bRun.run} reached Ollama ${dispatchAfterA} ms later after queuing in the free slot`);
            t.diagnostic(`run_to_idle: prompt-to-end A=${runDurationMs(ended.aRun, sentA)} ms, B=${runDurationMs(ended.bRun, sentB)} ms; held after A's stream for at least ${settleHoldMs} ms`);
          } else {
            assert(bTrace.arrivedAt <= releasedAt);
            t.diagnostic(`Direct: B reached Ollama ${bTrace.arrivedAt - sentB} ms after submission while Pi's settle hook was still held`);
          }
        } finally {
          await writeFile(release, "");
        }

        await herdr("pane", "close", a);
        await herdr("pane", "close", b);
      }
    });
  } finally {
    await proxy.close();
  }
});

test("compare real prompt-to-completion waits with run_to_idle and direct Ollama", {
  skip: process.env.RUN_HERDR_OLLAMA_COMPARE !== "1",
}, async t => {
  const proxy = await meter();
  const pairs = positiveInt("OLLAMA_LIVE_COMPARE_PAIRS", 4);
  const tools = process.env.OLLAMA_LIVE_COMPARE_WORKLOAD === "tools";
  const reportPath = resolve(process.env.OLLAMA_LIVE_COMPARE_REPORT ?? "ollama-live-compare.json");
  const measurements = [];
  const warmup = [];
  const conditions = ["direct", "run_to_idle"];
  try {
    await withPlugin({
      upstreamURL: proxy.base,
      concurrency: 1,
      usePi: true,
      piBin: process.env.PI_BIN ? resolve(process.env.PI_BIN) : undefined,
      signal: t.signal,
    }, async plugin => {
      const { herdr, status, event } = plugin;
      await event("policy", { target: "run_to_idle" });
      assert.equal((await status()).policy, "run_to_idle");
      const lanes = new Map();
      for (const condition of conditions) {
        lanes.set(condition, await startAgents(plugin, proxy, condition, { tools }));
      }

      const recordNames = new Map();
      async function runPair(condition, pair) {
        const { scheduled, a, b, settled, bEnd, cwd } = lanes.get(condition);
        const offset = proxy.traces.length;
        const words = ["amber", "violet", "maple", "pearl", "willow"];
        async function task(role, word) {
          if (!tools) return `Reply in chat with the single word ${word}.`;
          const taskFile = `work-${pair}-${role}.txt`;
          if (!recordNames.has(taskFile)) {
            recordNames.set(taskFile, `record-${randomUUID().slice(0, 8)}.txt`);
          }
          const valueFile = recordNames.get(taskFile);
          await writeFile(join(cwd, taskFile), `Read ${valueFile} to get the answer code.\n`);
          await writeFile(join(cwd, valueFile), `${word}\n`);
          return `Use the read tool to open ${taskFile}. Follow its instructions, then reply with just the answer code.`;
        }
        const aWord = words[pair % words.length];
        const bWord = words[(pair + 2) % words.length];
        const aPrompt = await task("a", aWord);
        const bPrompt = await task("b", bWord);
        const tracesFor = prompt => proxy.traces.slice(offset)
          .filter(trace => (JSON.stringify(trace.prompt) ?? "").includes(prompt));
        const traceFor = prompt => tracesFor(prompt)[0];
        const sentA = Date.now();
        await herdr("agent", "prompt", a, aPrompt);
        await waitFor("Pi request reaching Ollama", () => traceFor(aPrompt), inferenceMs);
        const overlappingAtSubmission = !traceFor(aPrompt).done;
        assert(overlappingAtSubmission, "Pi's request finished before B could be submitted");
        const sentB = Date.now();
        await herdr("agent", "prompt", b, bPrompt);

        async function completion(label, path, pane, sentAt, prompt, word) {
          const terminal = await waitFor(`${label} native completion`, async () => {
            const text = await readFile(path, "utf8").catch(error => {
              if (error.code === "ENOENT") return "";
              throw error;
            });
            const record = text ? JSON.parse(text) : null;
            return record?.at >= sentAt ? record : false;
          }, inferenceMs);
          assert(terminal.ok, `${label} did not complete successfully`);
          const run = scheduled ? await waitFor(`${label} Run end`, async () => {
            const snapshot = await status();
            assertCapacity(snapshot, 1);
            const matching = Object.values(snapshot.runs)
              .filter(item => item.pane === pane && Date.parse(item.started_at) >= sentAt);
            assert(matching.length <= 1, `${label} created more than one Run for this prompt`);
            const [current] = matching;
            if (current && current.state !== "active") assert.equal(current.state, "end");
            return current?.state === "end" ? current : false;
          }, inferenceMs) : null;
          const traces = tracesFor(prompt);
          const answer = new RegExp(`\\b${word}\\b`, "i");
          assert(traces.some(trace => trace.done && (tools
            ? !trace.toolCall && answer.test(trace.visible)
            : trace.firstVisibleMs !== null)), `${label} did not return visible answer: ${JSON.stringify(traces)}`);
          const toolRequests = traces.filter(trace => trace.toolCall).length;
          if (tools) assert(toolRequests >= 2 && traces.length >= 3,
            `${label} must complete at least two tool calls and three model requests`);
          return {
            sentAt,
            name: label,
            arrivedAt: traces[0].arrivedAt,
            upstreamRequests: traces.length,
            toolRequests,
            nativeEndAt: terminal.at,
            runId: run?.run ?? null,
            runEndAt: run ? Date.parse(run.finished_at) : null,
            nativeWaitMs: terminal.at - sentAt,
            waitMs: run ? runDurationMs(run, sentAt) : terminal.at - sentAt,
          };
        }

        const [agentA, agentB] = await Promise.all([
          completion("A", settled, a, sentA, aPrompt, aWord),
          completion("B", bEnd, b, sentB, bPrompt, bWord),
        ]);
        if (scheduled) assert(agentB.arrivedAt >= agentA.runEndAt, "B reached Ollama before A's Run ended");
        const batchMs = Math.max(agentA.sentAt + agentA.waitMs, agentB.sentAt + agentB.waitMs) - sentA;
        const row = { condition, pair, agentA, agentB, batchMs, meanWaitMs: (agentA.waitMs + agentB.waitMs) / 2 };
        t.diagnostic(`${condition} pair ${pair}: A ${agentA.waitMs} ms (${agentA.upstreamRequests} calls), B ${agentB.waitMs} ms (${agentB.upstreamRequests} calls), batch ${batchMs} ms`);
        return row;
      }

      for (const condition of conditions) warmup.push(await runPair(condition, 0));
      for (let pair = 1; pair <= pairs; pair++) {
        const order = pair % 2 === 1 ? conditions : conditions.toReversed();
        for (const condition of order) measurements.push(await runPair(condition, pair));
      }
    });
  } finally {
    await proxy.close();
    const mean = values => values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
    const summary = conditions.map(condition => {
      const rows = measurements.filter(row => row.condition === condition);
      return {
        condition,
        requests: rows.length * 2,
        meanWaitMs: mean(rows.map(row => row.meanWaitMs)),
        meanAgentAWaitMs: mean(rows.map(row => row.agentA.waitMs)),
        meanAgentBWaitMs: mean(rows.map(row => row.agentB.waitMs)),
        meanBatchMs: mean(rows.map(row => row.batchMs)),
        meanNativeWaitMs: mean(rows.flatMap(row => [row.agentA.nativeWaitMs, row.agentB.nativeWaitMs])),
      };
    });
    await writeFile(reportPath, JSON.stringify({ model, workload: tools ? "tools" : "short", pairs, warmup, measurements, summary }, null, 2) + "\n");
    for (const row of summary) t.diagnostic(JSON.stringify(row));
    t.diagnostic(`Report: ${reportPath}`);
  }
});
