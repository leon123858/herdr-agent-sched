import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const repo = fileURLToPath(new URL("../../", import.meta.url));
const exec = promisify(execFile);
export const model = process.env.OLLAMA_MODEL ?? "qwen3:8b";
export const upstream = (process.env.OLLAMA_URL ?? "http://192.168.224.1:11434").replace(/\/+$/, "");

export function positiveInt(key, fallback) {
  const value = Number(process.env[key] ?? fallback);
  assert(Number.isSafeInteger(value) && value > 0, `${key} must be a positive integer`);
  return value;
}

export const inferenceMs = positiveInt("OLLAMA_REQUEST_TIMEOUT_MS", 120_000);
export const phaseMs = positiveInt("OLLAMA_PHASE_TIMEOUT_MS", 30_000);

export async function waitFor(label, check, timeout = phaseMs) {
  const deadline = performance.now() + timeout;
  do {
    const value = await check();
    if (value) return value;
    await delay(75);
  } while (performance.now() < deadline);
  throw new Error(`Timed out waiting for ${label}`);
}

export async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return `http://127.0.0.1:${server.address().port}`;
}

async function close(server) {
  server.closeAllConnections();
  await new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
}

// The same proxy parses Ollama SSE for direct and scheduled requests. All
// timestamps are milliseconds relative to this Node process's monotonic clock.
export async function meter({ hold = () => false } = {}) {
  const traces = [];
  let active = 0;
  let peak = 0;
  const server = createServer(async (req, res) => {
    const caller = new AbortController();
    res.on("close", () => {
      if (!res.writableFinished) caller.abort();
    });
    const signal = AbortSignal.any([caller.signal, AbortSignal.timeout(inferenceMs)]);
    let trace;
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = Buffer.concat(chunks);
      if (req.method === "POST" && req.url === "/v1/chat/completions") {
        const request = JSON.parse(body);
        trace = {
          id: req.headers["x-benchmark-id"],
          model: request.model,
          prompt: request.messages.findLast(message => message.role === "user")?.content,
          arrivedMs: performance.now(),
          arrivedAt: Date.now(),
          firstReasoningMs: null,
          firstVisibleMs: null,
          lastOutputMs: null,
          finishedMs: null,
          visible: "",
          done: false,
          toolCall: false,
        };
        traces.push(trace);
        peak = Math.max(peak, ++active);
      }
      const headers = new Headers();
      for (const key of ["authorization", "content-type", "accept"]) {
        if (req.headers[key]) headers.set(key, req.headers[key]);
      }
      const reply = await fetch(upstream + req.url, {
        method: req.method, headers, body: body.length ? body : undefined, signal, redirect: "error",
      });
      if (trace) trace.upstreamStatus = reply.status;
      res.writeHead(reply.status, { "content-type": reply.headers.get("content-type") ?? "application/octet-stream" });
      if (trace && reply.ok && hold(trace)) {
        await delay(inferenceMs, undefined, { signal });
        throw new Error("Held response timed out before pane closed");
      }
      const sse = trace && reply.ok && reply.headers.get("content-type")?.includes("text/event-stream");
      const decoder = new TextDecoder();
      let pending = "";
      function inspect(text) {
        pending += text;
        let newline;
        while ((newline = pending.indexOf("\n")) !== -1) {
          const line = pending.slice(0, newline).trim();
          pending = pending.slice(newline + 1);
          if (!line.startsWith("data:")) continue;
          const data = line.slice(5).trim();
          if (data === "[DONE]") {
            trace.done = true;
            continue;
          }
          const frame = JSON.parse(data);
          if (frame.error) throw new Error(JSON.stringify(frame.error));
          if (frame.usage) trace.usage = frame.usage;
          for (const { delta, finish_reason: finishReason } of frame.choices ?? []) {
            const reasoning = delta?.reasoning?.trim() || delta?.reasoning_content?.trim();
            const visible = delta?.content?.trim();
            if (reasoning || visible) {
              const now = performance.now();
              trace.lastOutputMs = now;
              if (reasoning) trace.firstReasoningMs ??= now;
              if (visible) trace.firstVisibleMs ??= now;
            }
            if (delta?.tool_calls?.length) trace.toolCall = true;
            if (finishReason) trace.finishReason = finishReason;
            trace.visible += delta?.content ?? "";
          }
        }
      }
      for await (const chunk of reply.body ?? []) {
        if (sse) inspect(decoder.decode(chunk, { stream: true }));
        if (!res.write(chunk)) await once(res, "drain", { signal });
      }
      if (sse) inspect(decoder.decode() + "\n");
      res.end();
    } catch (error) {
      if (trace) trace.error = caller.signal.aborted ? "client disconnected" : error.message;
      if (!res.headersSent) res.writeHead(502);
      res.end(error.message);
    } finally {
      if (trace) {
        trace.finishedMs = performance.now();
        active--;
      }
    }
  });
  return {
    base: await listen(server),
    traces,
    get active() { return active; },
    get peak() { return peak; },
    resetPeak() { peak = active; },
    close: () => close(server),
  };
}

export async function json(url, data) {
  const response = await fetch(url, {
    signal: AbortSignal.timeout(1500),
    ...(data && { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(data) }),
  });
  if (!response.ok) throw new Error(`${url}: HTTP ${response.status} ${await response.text()}`);
  return response.json();
}

export async function chat(base, prompt, { identity, id = randomUUID(), maxTokens = 512, includeUsage = false } = {}) {
  const sample = { id, prompt, sentMs: performance.now() };
  try {
    const response = await fetch(base + "/v1/chat/completions", {
      method: "POST",
      signal: AbortSignal.timeout(inferenceMs),
      headers: {
        "content-type": "application/json",
        "x-benchmark-id": id,
        ...(identity && { "x-agent-id": identity.agent, "x-session-id": identity.session, "x-run-id": identity.run }),
      },
      body: JSON.stringify({
        model, messages: [{ role: "user", content: prompt }], stream: true, max_tokens: maxTokens, temperature: 0,
        ...(includeUsage && { stream_options: { include_usage: true } }),
      }),
    });
    if (!response.ok) throw new Error(`HTTP ${response.status}: ${await response.text()}`);
    await response.body.pipeTo(new WritableStream());
  } catch (error) {
    sample.error = error.message;
  }
  sample.receivedEndMs = performance.now();
  return sample;
}

export function measured(sample, trace) {
  const failure = sample.error ?? trace?.error ?? (
    !trace ? "upstream was not reached" :
    !trace.done ? "missing SSE completion" :
    trace.firstVisibleMs === null ? "missing visible text" : null
  );
  return { ...sample, trace: trace ?? null, failure };
}

export function assertCapacity(status, concurrency) {
  assert.equal(status.capacity + (status.in_flight?.length ?? 0), concurrency);
  assert(status.capacity >= 0);
}

export async function withPlugin({ upstreamURL, concurrency, usePi, piBin, signal }, run) {
  const root = await mkdtemp(join(tmpdir(), "as-"));
  const manifest = join(root, "plugin");
  const project = join(root, "project");
  const panes = new Map();
  const captures = new Map();
  let server, stopped, base;
  let serverLog = "";
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
    !/^(HERDR_|OPENCODE_|PI_CODING_AGENT_|SCHED_)/.test(key)));
  for (const key of ["CONFIG", "CACHE", "STATE", "DATA"]) {
    env[`XDG_${key}_HOME`] = join(root, key.toLowerCase());
  }
  env.XDG_RUNTIME_DIR = join(root, "runtime");
  env.SHELL = "/bin/bash";
  env.TERM = "xterm-256color";
  env.PI_CODING_AGENT_DIR = join(root, "pi");
  env.PI_SKIP_VERSION_CHECK = "1";
  env.SCHED_HERDR_CALLBACKS = "1";
  env.SCHED_MODEL = model;
  env.SCHED_MAX_TOKENS = "512";
  env.SCHED_CONTEXT_WINDOW = "40960";
  const args = ["--session", "ollama-test"];
  const command = async (...commandArgs) =>
    (await exec("herdr", [...args, ...commandArgs], { env, signal, timeout: phaseMs + 2000, maxBuffer: 2 ** 20 })).stdout;
  const herdr = async (...commandArgs) => JSON.parse(await command(...commandArgs)).result;
  const status = () => json(base + "/admin/status");
  const event = (action, identity) => json(base + "/admin/events", { action, ...identity });
  const readPane = id => command("pane", "read", id, "--lines", "120");
  async function capturePane(id) {
    captures.set(id, await readPane(id));
  }
  async function diagnostics() {
    const entries = [...panes].map(([id, label]) => [label, () => captures.get(id) ?? readPane(id)]);
    entries.push(["plugin-log", () => herdr("plugin", "log", "list", "--plugin", "agent.schedule")],
      ["scheduler-status", status]);
    const saved = Object.fromEntries(await Promise.all(entries.map(async ([key, read]) => {
      try { return [key, await read()]; }
      catch (error) { return [key, { error: error.message }]; }
    })));
    return { ...saved, serverLog };
  }

  try {
    await Promise.all([manifest, project, env.XDG_RUNTIME_DIR].map(dir => mkdir(dir, { mode: 0o700 })));
    if (piBin) {
      const bin = join(root, "bin");
      await mkdir(bin);
      // Herdr starts the canonical command by name. A wrapper also supports
      // an executable whose basename differs from "pi".
      await writeFile(join(bin, "pi"), '#!/bin/bash\nexec ' + shellQuote(piBin) + ' "$@"\n', { mode: 0o755 });
      env.PATH = bin + ":" + env.PATH;
    }
    if (usePi) {
      await mkdir(join(env.PI_CODING_AGENT_DIR, "extensions"), { recursive: true });
      await command("integration", "install", "pi");
    }
    await Promise.all(["herdr-plugin.toml", "go.mod", "go.sum", "main.go", "scheduler.go", "herdr.go", "internal", "adapters"]
      .map(name => cp(join(repo, name), join(manifest, name), { recursive: true })));
    const serverArgs = [...args, "server"];
    const reservation = createServer();
    base = await listen(reservation);
    await close(reservation);
    env.SCHED_URL = base;
    server = spawn("herdr", serverArgs, { env, cwd: project, stdio: ["ignore", "pipe", "pipe"] });
    stopped = new Promise(resolve => {
      server.once("error", error => { serverLog += error.message; resolve(); });
      server.once("exit", resolve);
    });
    for (const stream of [server.stdout, server.stderr]) {
      stream.on("data", chunk => { serverLog = (serverLog + chunk).slice(-64_000); });
    }
    await waitFor("Herdr server", async () => {
      try { return await herdr("pane", "list"); }
      catch (error) {
        if (signal?.aborted || server.exitCode !== null || server.signalCode || !server.pid) throw error;
        return false;
      }
    });
    const { plugin } = await herdr("plugin", "link", manifest);
    assert.deepEqual(plugin.warnings ?? [], []);
    const config = (await command("plugin", "config-dir", "agent.schedule")).trim();
    await mkdir(config, { recursive: true });
    await writeFile(join(config, "setting.toml"),
      `[herdr]\nlisten = "${new URL(base).host}"\nconcurrency = ${concurrency}\n[upstream]\nbase_url = ${JSON.stringify(upstreamURL)}\n`);
    const workspace = await herdr("workspace", "create", "--cwd", project, "--label", "Ollama test");
    // Build directly from the copied working tree. The running pane and callbacks
    // still use the repository manifest entry points.
    await exec("go", ["build", "-o", "./agentsched", "."], { cwd: manifest, signal, timeout: 120_000 });
    await herdr("plugin", "pane", "open", "--plugin", "agent.schedule", "--entrypoint", "scheduler", "--no-focus");
    const layout = await herdr("pane", "list");
    for (const pane of layout.panes) panes.set(pane.pane_id, `pane-${pane.pane_id}`);
    const initial = await waitFor("scheduler pane", () => status().catch(() => false));
    assertCapacity(initial, concurrency);

    async function createPane(label, cwd = project) {
      const result = await herdr("tab", "create", "--workspace", workspace.workspace.workspace_id,
        "--cwd", cwd, "--label", label, "--no-focus");
      const id = result.root_pane.pane_id;
      panes.set(id, label);
      return id;
    }
    return await run({ base, project, manifest, herdr, status, event, createPane, capturePane });
  } catch (error) {
    const path = join(await mkdtemp(join(tmpdir(), "agentsched-diagnostics-")), "failure.json");
    await writeFile(path, JSON.stringify({ error: error.stack, ...await diagnostics() }, null, 2));
    console.error(`Herdr diagnostics saved to ${path}`);
    throw error;
  } finally {
    if (server) {
      try {
        await exec("herdr", [...args, "server", "stop"], { env, timeout: 3000 });
      } catch {
        server.kill("SIGTERM");
      }
      const timeout = AbortSignal.timeout(3000);
      await Promise.race([stopped, once(timeout, "abort")]);
      if (server.exitCode === null && server.signalCode === null) {
        server.kill("SIGKILL");
        await stopped;
      }
    }
    await rm(root, { recursive: true, force: true });
  }
}

function shellQuote(value) {
  return "'" + value.replaceAll("'", "'\\''") + "'";
}

export function runDurationMs(run, submittedAt = Date.parse(run.started_at)) {
  const elapsed = Date.parse(run.finished_at) - submittedAt;
  assert(Number.isFinite(elapsed) && elapsed >= 0, `Invalid timestamps for Run ${run.run}`);
  return elapsed;
}
