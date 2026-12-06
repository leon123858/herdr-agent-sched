import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { access, mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import test from "node:test";
import { assertCapacity, chat, inferenceMs, meter, model, phaseMs, runDurationMs, waitFor, withPlugin } from "./harness.mjs";

const abortPrompt = "Write out the integers from 1 to 200, one per line, without using tools.";
const prompts = [
  "Reply with exactly the word amber. Do not call any tools.",
  "Reply with exactly the word violet. Do not call any tools.",
];
const enabled = process.env.RUN_HERDR_OLLAMA === "1";

test("Herdr plugin with real OpenCode, Pi and Ollama", { skip: !enabled }, async t => {
  const proxy = await meter({ hold: trace => (JSON.stringify(trace.prompt) ?? "").includes(abortPrompt) });
  try {
    await withPlugin({
      upstreamURL: proxy.base,
      concurrency: 1,
      usePi: true,
      piBin: process.env.PI_BIN ? resolve(process.env.PI_BIN) : undefined,
      signal: t.signal,
    }, async ({ base, project, manifest, herdr, status, event, createPane, capturePane }) => {
      await mkdir(join(project, ".pi"));
      const piReady = join(project, ".pi", "ready");
      const piReadyExtension = join(project, ".pi", "ready.mjs");
      // Pi can draw its model footer before it starts accepting prompts.
      await writeFile(piReadyExtension, `
        import { writeFileSync } from "node:fs";
        export default function (pi) {
          pi.on("session_start", () => writeFileSync(${JSON.stringify(piReady)}, ""));
        }
      `);
      await writeFile(join(project, "opencode.json"), JSON.stringify({
        model: `agentsched/${model}`,
        providers: {
          agentsched: {
            name: "Agent Scheduler",
            package: "@opencode/ai/providers/openai-compatible",
            settings: { baseURL: base + "/v1", apiKey: "local" },
            models: { [model]: { name: model } },
          },
        },
        plugins: [join(manifest, "adapters/opencode")],
      }));
      await writeFile(join(project, ".pi/settings.json"), JSON.stringify({
        defaultProvider: "agentsched",
        defaultModel: model,
      }));

      async function runState(pane, known, state) {
        const snapshot = await status();
        assertCapacity(snapshot, 1);
        const matching = Object.values(snapshot.runs).filter(run => run.pane === pane && !known.has(run.run));
        assert(matching.length <= 1, `Multiple new Runs for ${pane}`);
        const [run] = matching;
        if (run && ["abort", "fail"].includes(run.state) && run.state !== state) {
          assert.fail(`${pane} Run ${run.run} unexpectedly reached ${run.state}`);
        }
        return run?.state === state ? run : false;
      }

      const durations = [];
      for (const kind of ["pi", "opencode"]) {
        const pane = await createPane(kind);
        const args = kind === "opencode" ? ["--standalone"] : [
          "--provider", "agentsched", "--model", model, "--no-session", "--no-tools", "--approve",
          "--extension", join(manifest, "adapters/pi/agentsched.ts"),
          "--extension", piReadyExtension,
        ];
        await herdr("agent", "start", kind, "--kind", kind, "--pane", pane, "--timeout", String(phaseMs), "--", ...args);
        if (kind === "pi") {
          await waitFor("Pi session startup", () => access(piReady).then(() => true, () => false));
        }
        const known = new Set();
        let session;
        const agentDurations = [];
        for (const prompt of prompts) {
          const offset = proxy.traces.length;
          const submittedAt = Date.now();
          await herdr("agent", "prompt", kind, prompt);
          await waitFor(`${kind} Run registration`, async () =>
            await runState(pane, known, "active") || await runState(pane, known, "end"));
          const run = await waitFor(`${kind} Run end`, () => runState(pane, known, "end"), inferenceMs);
          assert.equal(run.session, session ?? run.session);
          session = run.session;
          known.add(run.run);
          const traces = proxy.traces.slice(offset);
          assert(traces.some(trace => trace.model === model && (JSON.stringify(trace.prompt) ?? "").includes(prompt) &&
            trace.done && trace.firstVisibleMs !== null), JSON.stringify(traces));
          assert(proxy.peak <= 1, `Observed ${proxy.peak} overlapping upstream requests`);
          const duration = runDurationMs(run, submittedAt);
          agentDurations.push(duration);
          t.diagnostic(`${kind} pane ${pane} Run ${run.run} reached end ${duration} ms after prompt submission with visible Ollama output`);
        }
        durations.push(...agentDurations);
        t.diagnostic(`${kind} mean prompt-to-end wait: ${agentDurations.reduce((sum, ms) => sum + ms, 0) / agentDurations.length} ms (n=${agentDurations.length})`);
        if (kind === "pi") continue;

        await herdr("agent", "prompt", kind, abortPrompt);
        const run = await waitFor("registered OpenCode Run", () => runState(pane, known, "active"));
        const trace = await waitFor("Ollama response headers", () => proxy.traces.find(trace =>
          trace.model === model && (JSON.stringify(trace.prompt) ?? "").includes(abortPrompt) && trace.upstreamStatus === 200), inferenceMs);
        const inFlight = await status();
        assertCapacity(inFlight, 1);
        assert.equal(inFlight.capacity, 0);
        assert(inFlight.in_flight.some(request => request.run === run.run));
        await capturePane(pane);
        await herdr("pane", "close", pane);
        await waitFor("OpenCode Run abort", () => runState(pane, known, "abort"));
        await waitFor("upstream cancellation", () => trace.error === "client disconnected" && proxy.active === 0);
        const cleared = await status();
        assertCapacity(cleared, 1);
        assert.equal(cleared.capacity, 1);
        assert.equal(cleared.pending?.length ?? 0, 0);
        const recovery = { agent: "recovery", session: randomUUID(), run: randomUUID() };
        await event("start", recovery);
        const sample = await chat(base, prompts[0], { identity: recovery });
        const recovered = proxy.traces.find(trace => trace.id === sample.id);
        assert.equal(sample.error, undefined);
        assert(recovered?.done && recovered.firstVisibleMs !== null);
        await event("end", recovery);
        assert.equal((await status()).runs[recovery.run].state, "end");
        assert(proxy.peak <= 1);
        t.diagnostic(`OpenCode Run ${run.run} aborted and released its slot for the next request`);
      }
      t.diagnostic(`Mean prompt-to-end wait: ${durations.reduce((sum, ms) => sum + ms, 0) / durations.length} ms (n=${durations.length})`);
    });
  } finally {
    await proxy.close();
  }
});
