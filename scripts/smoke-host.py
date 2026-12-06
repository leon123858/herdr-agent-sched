#!/usr/bin/env python3
"""Run a real coding agent against an isolated fake Gateway."""

import argparse
import http.server
import json
import os
import pathlib
import subprocess
import tempfile
import threading
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
ARRIVALS = []
MODEL = "gateway-model"
API_KEY = "smoke-key"


class Gateway(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        ARRIVALS.append((self.path, payload["model"]))
        self.assert_headers()
        chunk = {"id": "smoke", "object": "chat.completion.chunk", "created": 1, "model": MODEL}
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for choice in [
            {"index": 0, "delta": {"role": "assistant", "content": "SCHED_SMOKE_OK"}, "finish_reason": None},
            {"index": 0, "delta": {}, "finish_reason": "stop"},
        ]:
            self.wfile.write(("data: " + json.dumps(dict(chunk, choices=[choice])) + "\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")

    def assert_headers(self):
        assert "X-Run-ID" not in self.headers
        assert self.headers.get("Authorization") == f"Bearer {API_KEY}"

    def log_message(self, *_):
        pass


def get_status(base):
    with urllib.request.urlopen(base + "/admin/status", timeout=1) as response:
        return json.load(response)


def herdr_prompt(env, work, base):
    command = ["herdr", "--session", "agentsched-smoke"]
    server = subprocess.Popen([*command, "server"], env=env, cwd=work)
    try:
        deadline = time.monotonic() + 15
        while True:
            proc = subprocess.run([*command, "pane", "list"], env=env, cwd=work,
                                  capture_output=True, text=True)
            if proc.returncode == 0:
                print(proc.stdout)
                break
            if time.monotonic() >= deadline or server.poll() is not None:
                raise RuntimeError(proc.stderr)
            time.sleep(0.1)
        def run(*args):
            output = subprocess.check_output([*command, *args], env=env, cwd=work, text=True)
            print(output)
            return json.loads(output)
        pane_env = []
        for key in ("PATH", "SCHED_URL", "SCHED_AGENT_NAME",
                    "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME"):
            pane_env.extend(("--env", f"{key}={env[key]}"))
        workspace = run("workspace", "create", "--cwd", str(work), "--label", "agentsched-smoke", *pane_env)
        def pane_ids(value):
            if isinstance(value, dict):
                if isinstance(value.get("pane_id"), str):
                    yield value["pane_id"]
                for entry in value.values():
                    yield from pane_ids(entry)
            if isinstance(value, list):
                for entry in value:
                    yield from pane_ids(entry)
        pane = next(pane_ids(workspace), None)
        if not pane:
            raise RuntimeError(f"workspace did not return a pane: {workspace}")
        try:
            run("agent", "start", "smoke", "--kind", "opencode", "--pane", pane, "--",
                "--standalone", str(work))
        except subprocess.CalledProcessError:
            subprocess.run([*command, "pane", "read", pane], env=env, cwd=work)
            raise
        run("agent", "prompt", "smoke", "Say SCHED_SMOKE_OK")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if any(run["state"] == "end" and run.get("pane") == pane
                   for run in get_status(base)["runs"].values()):
                return pane
            time.sleep(0.1)
        subprocess.run([*command, "pane", "read", pane], env=env, cwd=work)
        raise RuntimeError("No terminal Run reported for pane " + pane)
    finally:
        server.terminate()
        server.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--herdr", action="store_true", help="run OpenCode in an isolated herdr pane")
    mode.add_argument("--pi", metavar="BIN", help="run Pi using the specified executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="agentsched smoke 測試 ") as directory:
        work = pathlib.Path(directory)
        binary = work / ("agentsched.exe" if os.name == "nt" else "agentsched")
        subprocess.run(["go", "build", "-o", binary, "."], cwd=ROOT, check=True)
        config = json.loads((ROOT / "examples/opencode.json").read_text())
        config["plugins"] = [(ROOT / "adapters/opencode").as_uri()]
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as gateway:
            threading.Thread(target=gateway.serve_forever, daemon=True).start()
            with http.server.HTTPServer(("127.0.0.1", 0), Gateway) as reservation:
                port = reservation.server_port
            base = f"http://127.0.0.1:{port}"
            provider = config["providers"]["agentsched"]
            provider["settings"].update(baseURL=base + "/v1", apiKey=API_KEY)
            provider["models"] = {MODEL: {"name": "Gateway model"}}
            config["model"] = f"agentsched/{MODEL}"
            (work / "opencode.json").write_text(json.dumps(config))
            env = dict(os.environ, PWD=str(work), SCHED_URL=base, SCHED_AGENT_NAME="smoke", SCHED_PANE_ID="headless")
            env.pop("OPENCODE_CONFIG", None)
            env.update(SCHED_MODEL=MODEL, SCHED_API_KEY=API_KEY)
            env["PI_CODING_AGENT_DIR"] = str(work / "pi")
            for key in ("CONFIG", "CACHE", "STATE", "DATA"):
                env["XDG_" + key + "_HOME"] = str(work / key)
            if args.herdr:
                env.pop("SCHED_PANE_ID")
                for name in tuple(env):
                    if name.startswith("HERDR_"):
                        env.pop(name)
            config_path = work / "setting.toml"
            config_path.write_text(f'[upstream]\nbase_url = "http://127.0.0.1:{gateway.server_port}"\n')
            scheduler = subprocess.Popen([binary, "serve", "--config", str(config_path), "--listen", f"127.0.0.1:{port}"], env=env)
            try:
                deadline = time.monotonic() + 10
                while True:
                    try:
                        get_status(base)
                        break
                    except OSError:
                        if time.monotonic() >= deadline or scheduler.poll() is not None:
                            raise
                        time.sleep(0.05)
                if args.herdr:
                    pane = herdr_prompt(env, work, base)
                else:
                    if args.pi:
                        project = work / ".pi"
                        project.mkdir()
                        pi_settings = json.loads((ROOT / "examples/pi-settings.json").read_text())
                        pi_settings["extensions"] = [str(ROOT / "adapters/pi/agentsched.ts")]
                        pi_settings["defaultModel"] = MODEL
                        (project / "settings.json").write_text(json.dumps(pi_settings))
                        agent = [args.pi, "--approve", "--print", "--no-session"]
                    else:
                        agent = ["opencode", "run", "--standalone"]
                    proc = subprocess.run([*agent, "Say SCHED_SMOKE_OK"], env=env, cwd=work,
                                          timeout=90, check=True, text=True, stdout=subprocess.PIPE)
                    print(proc.stdout)
                    assert "SCHED_SMOKE_OK" in proc.stdout
                    pane = "headless"
                status = json.loads(subprocess.check_output([binary, "status"], env=env, text=True))
                print(json.dumps(status))
                assert ARRIVALS and all(entry == ("/v1/chat/completions", MODEL) for entry in ARRIVALS), ARRIVALS
                matching = [
                    run_id for run_id, run in status["runs"].items()
                    if run["agent"].startswith("smoke@") and run["state"] == "end"
                    and run["pane"] == pane and run["session"] and run["run"] == run_id
                ]
                assert len(matching) == 1, status
                assert not status["owner"], status
                run_id = matching[0]
                explained = json.loads(subprocess.check_output([binary, "explain", run_id], env=env, text=True))
                assert explained["run"]["run"] == run_id, explained
            finally:
                scheduler.terminate()
                scheduler.wait(timeout=10)
                gateway.shutdown()


if __name__ == "__main__":
    main()
