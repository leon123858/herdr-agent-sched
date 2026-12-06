import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { assertCapacity, chat, inferenceMs, measured, meter, model, positiveInt, runDurationMs, upstream, waitFor, withPlugin } from "./harness.mjs";

const concurrency = positiveInt("OLLAMA_BENCH_CONCURRENCY", 1);
const maxTokens = positiveInt("OLLAMA_BENCH_MAX_TOKENS", 512);
const repeats = positiveInt("OLLAMA_BENCH_REPEATS", 4);
const reportPath = resolve(process.argv[2] ?? "ollama-benchmark.json");
const conditions = ["direct", "rr", "fifo", "run_to_idle"];
const workloads = ["overlap", "tool_wait"];
const toolWaitMs = 2000;
const prompts = {
  A: ["Reply with one short sentence about a red apple.", "Reply with one short sentence about a blue whale."],
  B: ["Reply with one short sentence about a ripe peach.", "Reply with one short sentence about a green turtle."],
};
const stop = new AbortController();
for (const name of ["SIGINT", "SIGTERM"]) process.once(name, () => stop.abort(new Error(name)));

function percentile(values, p) {
  const sorted = values.toSorted((a, b) => a - b);
  return sorted.length ? sorted[Math.ceil(p * sorted.length) - 1] : null;
}

function summarize(samples, batches) {
  const success = samples.filter(sample => !sample.failure);
  const visible = success.map(sample => sample.trace.firstVisibleMs - sample.sentMs);
  const maxQueueWait = agent => {
    const waits = samples.filter(sample => sample.agent === agent && sample.trace)
      .map(sample => sample.trace.arrivedMs - sample.sentMs);
    return waits.length ? Math.max(...waits) : null;
  };
  const completedRuns = batches.flatMap(batch => batch.runs).filter(run => run.state === "end");
  return {
    completedRuns: completedRuns.length,
    meanRunWaitMs: completedRuns.length
      ? completedRuns.reduce((sum, run) => sum + run.waitMs, 0) / completedRuns.length
      : null,
    count: samples.length,
    successes: success.length,
    successRate: success.length / samples.length,
    visibleP50Ms: percentile(visible, 0.5),
    visibleP95Ms: percentile(visible, 0.95),
    batchMs: batches.map(batch => batch.elapsedMs),
    maxDispatchWaitMs: { A: maxQueueWait("A"), B: maxQueueWait("B") },
    dispatchOrders: batches.map(batch => batch.dispatchOrder),
  };
}

const proxy = await meter();
const batches = [];
const warmup = [];
let fatal;
try {
  await withPlugin({ upstreamURL: proxy.base, concurrency, signal: stop.signal }, async plugin => {
    const status = async () => {
      const snapshot = await plugin.status();
      assertCapacity(snapshot, concurrency);
      return snapshot;
    };
    // Each simulated Run is registered and explicitly ended within its batch.
    await plugin.event("lease", { target: "0s" });

    async function withCondition(condition, run) {
      stop.signal.throwIfAborted();
      const scheduled = condition !== "direct";
      if (scheduled) {
        await plugin.event("policy", { target: condition });
        assert.equal((await status()).policy, condition);
      }
      const base = scheduled ? plugin.base : proxy.base;
      const identities = {};
      const submittedAt = {};
      const runs = [];
      async function start(agent) {
        if (!scheduled) return;
        submittedAt[agent] = Date.now();
        const identity = { agent, session: randomUUID(), run: randomUUID() };
        await plugin.event("start", identity);
        identities[agent] = identity;
        assert.equal((await status()).runs[identity.run].state, "active");
      }
      async function end(agent, succeeded) {
        if (!scheduled) return;
        const identity = identities[agent];
        const state = succeeded ? "end" : "fail";
        await plugin.event(state, identity);
        const run = (await status()).runs[identity.run];
        assert.equal(run.state, state);
        runs.push({ ...run, submittedAt: new Date(submittedAt[agent]).toISOString(), waitMs: runDurationMs(run, submittedAt[agent]) });
      }
      async function send(agent, round, id) {
        stop.signal.throwIfAborted();
        const sample = await chat(base, prompts[agent][round - 1], {
          id, identity: identities[agent], maxTokens,
        });
        return {
          agent, round, ...measured(sample, proxy.traces.find(trace => trace.id === sample.id)),
        };
      }
      return run({ start, end, send, scheduled, runs });
    }

    for (const condition of conditions) {
      const sample = await withCondition(condition, async ({ start, send, end }) => {
        await start("A");
        const result = await send("A", 1);
        await end("A", !result.failure);
        return result;
      });
      warmup.push({ condition, ...sample });
      assert.equal(sample.failure, null, `${condition} warmup failed`);
    }

    async function batch(workload, condition, pair) {
      return withCondition(condition, async ({ start, end, send, scheduled, runs }) => {
        proxy.resetPeak();
        const started = performance.now();
        const samples = [];
        async function record(agent, round, id) {
          const sample = await send(agent, round, id);
          samples.push(sample);
          return sample;
        }
        await start("A");
        const firstID = randomUUID();
        let firstSettled = false;
        const first = record("A", 1, firstID).finally(() => { firstSettled = true; });
        const toolWait = workload === "tool_wait";
        const overlap = async () => {
          // B submits once A reaches upstream. If A fails before dispatch,
          // still send B and retain A's failure in the report.
          await waitFor("A1 dispatch", () =>
            firstSettled || proxy.traces.some(trace => trace.id === firstID), inferenceMs);
        };
        const a = async () => {
          const a1 = await first;
          if (toolWait) await delay(toolWaitMs, undefined, { signal: stop.signal });
          const a2 = await record("A", 2);
          await end("A", !a1.failure && !a2.failure);
        };
        const b = async () => {
          if (toolWait) {
            await first;
            await delay(toolWaitMs / 2, undefined, { signal: stop.signal });
          } else {
            await overlap();
          }
          await start("B");
          const b1 = await record("B", 1);
          const b2 = await record("B", 2);
          await end("B", !b1.failure && !b2.failure);
        };
        const results = await Promise.allSettled([a(), b()]);
        const failures = results.filter(result => result.status === "rejected")
          .map(result => result.reason.message);
        samples.sort((a, b) => a.agent.localeCompare(b.agent) || a.round - b.round);
        const elapsedMs = Math.max(...samples.map(sample => sample.receivedEndMs), started) - started;
        const peak = proxy.peak;
        if (scheduled && peak > concurrency) failures.push(`Observed ${peak} requests with capacity ${concurrency}`);
        const result = {
          workload, condition, pair, samples, runs, elapsedMs, peak, failures,
          dispatchOrder: samples.filter(sample => sample.trace)
            .sort((a, b) => a.trace.arrivedMs - b.trace.arrivedMs)
            .map(sample => `${sample.agent}${sample.round}`),
        };
        batches.push(result);
        if (scheduled) {
          const final = await status();
          assert.equal(final.capacity, concurrency);
          assert.equal(final.pending?.length ?? 0, 0);
        }
        console.log(`${workload} #${pair} ${condition}: ${samples.filter(sample => !sample.failure).length}/4 visible, ${elapsedMs.toFixed(0)} ms, ${result.dispatchOrder.join(" → ")}`);
      });
    }

    for (const workload of workloads) {
      for (let pair = 0; pair < repeats; pair++) {
        const order = [...conditions.slice(pair % conditions.length), ...conditions.slice(0, pair % conditions.length)];
        for (const condition of order) await batch(workload, condition, pair + 1);
      }
    }
    assert(batches.every(batch => !batch.failures.length && batch.samples.length === 4 &&
      batch.samples.every(sample => !sample.failure)), "At least one benchmark batch failed");
  });
} catch (error) {
  fatal = error.message;
  console.error(error);
  process.exitCode = 1;
} finally {
  await proxy.close();
  const summary = [];
  const pairedDifferences = [];
  for (const workload of workloads) {
    const group = batches.filter(batch => batch.workload === workload);
    for (const condition of conditions) {
      const rows = group.filter(batch => batch.condition === condition);
      if (rows.length) summary.push({ workload, condition, ...summarize(rows.flatMap(row => row.samples), rows) });
    }
    for (const baseline of group.filter(batch => batch.condition === "direct")) {
      for (const scheduled of group.filter(batch => batch.condition !== "direct" && batch.pair === baseline.pair)) {
        const available = batch => !batch.failures.length && batch.samples.length === 4 && batch.samples.every(sample => !sample.failure);
        const batchMs = available(baseline) && available(scheduled) ? scheduled.elapsedMs - baseline.elapsedMs : null;
        const samples = scheduled.samples.map(sample => {
          const direct = baseline.samples.find(item => item.agent === sample.agent && item.round === sample.round);
          if (!direct || direct.failure || sample.failure) return { agent: sample.agent, round: sample.round, visibleMs: null, dispatchMs: null };
          return {
            agent: sample.agent, round: sample.round,
            visibleMs: (sample.trace.firstVisibleMs - sample.sentMs) - (direct.trace.firstVisibleMs - direct.sentMs),
            dispatchMs: (sample.trace.arrivedMs - sample.sentMs) - (direct.trace.arrivedMs - direct.sentMs),
          };
        });
        pairedDifferences.push({ workload, pair: baseline.pair, condition: scheduled.condition, batchMs, samples });
      }
    }
  }
  const report = {
    upstream, model, concurrency, maxTokens, repeats, toolWaitMs, prompts,
    clock: "monotonic milliseconds since Node.js started", pairedDifferencesDirection: "scheduled minus direct",
    fatal: fatal ?? null, warmup, batches, summary, pairedDifferences,
  };
  const round = ms => ms === null ? null : Math.round(ms);
  console.table(report.summary.map(row => ({
    workload: row.workload, condition: row.condition,
    completedRuns: row.condition === "direct" ? null : row.completedRuns,
    meanRunWaitMs: round(row.meanRunWaitMs),
    success: `${row.successes}/${row.count}`,
    visibleP50Ms: round(row.visibleP50Ms), visibleP95Ms: round(row.visibleP95Ms),
    batchMs: row.batchMs.map(round).join(", "), maxWaitAMs: round(row.maxDispatchWaitMs.A),
    maxWaitBMs: round(row.maxDispatchWaitMs.B),
  })));
  await writeFile(reportPath, JSON.stringify(report, null, 2) + "\n");
  console.log(`Report saved to ${reportPath}`);
}
