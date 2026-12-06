import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { chat, json, measured, meter, model, positiveInt, upstream } from "./harness.mjs";

const levels = [1, 2, 4, 8, 16];
const words = ["amber", "violet", "maple", "pearl", "willow", "coral", "cedar", "indigo",
  "hazel", "birch", "topaz", "silver", "plum", "olive", "jade", "cobalt"];
const requests = positiveInt("OLLAMA_SWEEP_REQUESTS", words.length);
const repeats = positiveInt("OLLAMA_SWEEP_REPEATS", 1);
const maxTokens = positiveInt("OLLAMA_SWEEP_MAX_TOKENS", 512);
assert(requests >= levels.at(-1), "OLLAMA_SWEEP_REQUESTS must be at least 16");
const reportPath = resolve(process.argv[2] ?? "ollama-parallelism.json");
const prompts = Array.from({ length: requests }, (_, index) =>
  `Reply in chat with exactly the single word ${words[index % words.length]}.`);
const proxy = await meter();
const warmup = [];
const batches = [];

function mean(values) {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
}

function percentile(values, p) {
  const sorted = values.toSorted((a, b) => a - b);
  return sorted.length ? sorted[Math.ceil(p * sorted.length) - 1] : null;
}

function firstOutput(trace) {
  return Math.min(trace.firstReasoningMs ?? Infinity, trace.firstVisibleMs ?? Infinity);
}

// Overlap between each stream's first and last non-whitespace text fragments.
// This measures the HTTP-visible output intervals, including pauses in a stream.
function peakOutputOverlap(samples) {
  const events = samples.flatMap(({ trace }) => {
    const first = firstOutput(trace);
    if (first >= trace.lastOutputMs) return [];
    return [[first, 1], [trace.lastOutputMs, -1]];
  }).sort(([timeA, deltaA], [timeB, deltaB]) => timeA - timeB || deltaA - deltaB);
  let active = 0;
  let peak = 0;
  for (const [, delta] of events) peak = Math.max(peak, active += delta);
  return peak;
}

async function call(prompt, index) {
  const id = randomUUID();
  const sample = await chat(proxy.base, prompt, { id, maxTokens, includeUsage: true });
  return { index, ...measured(sample, proxy.traces.find(trace => trace.id === id)) };
}

async function batch(concurrency, repeat) {
  proxy.resetPeak();
  const started = performance.now();
  const samples = [];
  let next = 0;
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (next < prompts.length) {
      const index = next++;
      samples[index] = await call(prompts[index], index);
    }
  }));
  const elapsedMs = performance.now() - started;
  const successful = samples.filter(sample => !sample.failure);
  const completion = successful.map(sample => sample.receivedEndMs - sample.sentMs);
  const first = successful.map(sample => firstOutput(sample.trace) - sample.sentMs);
  const visible = successful.map(sample => sample.trace.firstVisibleMs - sample.sentMs);
  const tokenCounts = successful.map(sample => sample.trace.usage?.completion_tokens);
  const haveUsage = tokenCounts.length && tokenCounts.every(Number.isFinite);
  const summary = {
    concurrency, repeat, attempts: samples.length, successes: successful.length, elapsedMs,
    requestsPerSecond: successful.length * 1000 / elapsedMs,
    completionTokensPerSecond: haveUsage ? tokenCounts.reduce((sum, n) => sum + n, 0) * 1000 / elapsedMs : null,
    meanCompletionTokens: haveUsage ? mean(tokenCounts) : null,
    meanCompletionMs: mean(completion),
    p50CompletionMs: percentile(completion, 0.5),
    p95CompletionMs: percentile(completion, 0.95),
    p95FirstOutputMs: percentile(first, 0.95),
    p95FirstVisibleMs: percentile(visible, 0.95),
    peakHttpInFlight: proxy.peak,
    peakOutputOverlap: peakOutputOverlap(successful),
  };
  batches.push({ ...summary, samples });
  console.log(`Parallel ${concurrency} #${repeat}: ${successful.length}/${samples.length} complete, ${summary.requestsPerSecond.toFixed(2)} req/s, mean ${summary.meanCompletionMs?.toFixed(0) ?? "n/a"} ms`);
}

async function metadata(path) {
  try { return await json(proxy.base + path); }
  catch (error) { return { error: error.message }; }
}

let fatal;
let version;
let loadedModels;
try {
  version = await metadata("/api/version");
  for (const [index, prompt] of prompts.slice(0, 2).entries()) {
    const sample = await call(prompt, index);
    warmup.push(sample);
    assert.equal(sample.failure, null, "Ollama warmup failed");
  }
  loadedModels = await metadata("/api/ps");
  for (let repeat = 1; repeat <= repeats; repeat++) {
    const order = repeat % 2 === 1 ? levels : levels.toReversed();
    for (const concurrency of order) await batch(concurrency, repeat);
  }
  if (batches.some(row => row.attempts !== row.successes)) process.exitCode = 1;
} catch (error) {
  fatal = error.message;
  console.error(error);
  process.exitCode = 1;
} finally {
  await proxy.close();
  const format = value => value === null ? null : Number(value.toFixed(2));
  console.table(batches.map(({ samples, ...row }) =>
    Object.fromEntries(Object.entries(row).map(([key, value]) => [key, format(value)]))));
  await writeFile(reportPath, JSON.stringify({
    upstream, model, maxTokens, repeats, levels, prompts, version, loadedModels,
    completionClock: "from client send to stream end", fatal: fatal ?? null, warmup, batches,
  }, null, 2) + "\n");
  console.log(`Report saved to ${reportPath}`);
}
