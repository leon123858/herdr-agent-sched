import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { lifecycle } from "../lifecycle.mjs";

export default function agentsched(pi: ExtensionAPI) {
  const sched = lifecycle();
  const model = process.env.SCHED_MODEL;
  if (!model) throw new Error("Set SCHED_MODEL to a Gateway model ID");
  pi.registerProvider("agentsched", {
    name: "Agent Scheduler",
    baseUrl: new URL("/v1", sched.base).href,
    apiKey: "agentsched-local",
    api: "openai-completions",
    headers: { "x-agentsched-provider": "agentsched" },
    models: [{
      id: model,
      name: model,
      reasoning: false,
      input: ["text"],
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: Number(process.env.SCHED_CONTEXT_WINDOW ?? 128000),
      maxTokens: Number(process.env.SCHED_MAX_TOKENS ?? 8192),
    }],
  });
  pi.on("before_agent_start", (event, ctx) => {
    if (ctx.model?.provider === "agentsched") {
      sched.begin(ctx.sessionManager.getSessionId(), event.prompt);
    }
  });
  pi.on("before_provider_headers", async (event, ctx) => {
    const session = ctx.sessionManager.getSessionId();
    const marker = Object.keys(event.headers).find((key) => key.toLowerCase() === "x-agentsched-provider");
    if (!marker || event.headers[marker] !== "agentsched") return;
    event.headers[marker] = null;
    sched.begin(session);
    Object.assign(event.headers, sched.headers(session));
    await sched.ready(session);
  });
  pi.on("agent_settled", async (event, ctx) => {
    await sched.finish(ctx.sessionManager.getSessionId(), event.aborted ? "abort" : "end");
  });
  pi.on("session_shutdown", async (_event, ctx) => {
    await sched.finish(ctx.sessionManager.getSessionId(), "abort");
  });
}
