import { lifecycle } from "../lifecycle.mjs";

const terminal = {
  "session.execution.succeeded": "end",
  "session.execution.failed": "fail",
  "session.execution.interrupted": "abort",
};

export default {
  id: "agentsched.lifecycle",
  async setup(ctx) {
    const sched = lifecycle();
    const controller = new AbortController();
    const sessions = new Set();
    const tasks = new Map();

    async function consume() {
      for await (const event of ctx.event.subscribe({ signal: controller.signal })) {
        if (controller.signal.aborted) break;
        const session = event.data?.sessionID;
        if (!session) continue;
        if (event.type === "session.execution.started") {
          sessions.add(session);
        } else if (terminal[event.type]) {
          sessions.delete(session);
          tasks.delete(session);
          void sched.finish(session, terminal[event.type]);
        }
      }
    }
    const prompt = await ctx.session.hook("prompt", (event) => {
      tasks.set(event.sessionID, event.prompt.text);
    });
    const request = await ctx.session.hook("model.request", async (event) => {
      sched.begin(event.sessionID, tasks.get(event.sessionID));
      Object.assign(event.headers, sched.headers(event.sessionID));
      await sched.ready(event.sessionID);
      sessions.add(event.sessionID);
    }, { providerID: "agentsched" });
    void consume().catch((error) => {
      if (!controller.signal.aborted) console.error("agentsched OpenCode event stream failed:", error.name);
    });
    return async () => {
      controller.abort();
      await Promise.all([...sessions].map((session) => sched.finish(session, "abort")));
      await prompt.dispose();
      await request.dispose();
    };
  },
};
