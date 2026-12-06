#!/usr/bin/env python3
"""Verify Herdr callbacks against an isolated scheduler and Herdr server."""
import json
import os
import pathlib
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]

with tempfile.TemporaryDirectory(prefix="agentsched-plugin-") as tmp:
    root = pathlib.Path(tmp)
    manifest = root / "plugin"
    manifest.mkdir()
    for name in ("herdr-plugin.toml", "go.mod", "go.sum", "main.go", "scheduler.go", "herdr.go"):
        shutil.copyfile(ROOT / name, manifest / name)
    shutil.copytree(ROOT / "internal", manifest / "internal")
    subprocess.run(["go", "build", "-o", "./agentsched", "."], cwd=manifest, check=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(os.environ)
    for key in ("CONFIG", "CACHE", "STATE", "DATA"):
        env["XDG_" + key + "_HOME"] = str(root / key)
    for key in list(env):
        if key.startswith("HERDR_"):
            del env[key]
    command = ["herdr", "--session", "agentsched-plugin-smoke"]
    server = subprocess.Popen(command + ["server"], env=env)
    def run(*args):
        return json.loads(subprocess.check_output(command + list(args), env=env, text=True) or "{}")
    def wait(call):
        for _ in range(600):
            try:
                result = call()
                if result:
                    return result
            except (OSError, subprocess.CalledProcessError):
                pass
            time.sleep(0.01)
        raise RuntimeError("condition timed out")
    try:
        wait(lambda: run("pane", "list"))
        linked = run("plugin", "link", str(manifest))
        assert not linked["result"]["plugin"].get("warnings"), linked
        config = pathlib.Path(subprocess.check_output(command + ["plugin", "config-dir", "agent.schedule"], env=env, text=True).strip())
        config.mkdir(parents=True, exist_ok=True)
        (config / "setting.toml").write_text(f'[herdr]\nlisten = "127.0.0.1:{port}"\nconcurrency = 3\n')
        run("workspace", "create", "--cwd", tmp, "--label", "smoke")
        panes = run("pane", "list")
        pane = panes["result"]["panes"][0]["pane_id"]
        print(run("plugin", "pane", "open", "--plugin", "agent.schedule", "--entrypoint", "scheduler"))
        base = f"http://127.0.0.1:{port}"
        def get(path, data=None):
            req = urllib.request.Request(base + path, data=json.dumps(data).encode() if data else None,
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=1) as res:
                return json.load(res)
        assert wait(lambda: get("/admin/status"))["capacity"] == 3
        socket_path = str(pathlib.Path(env["XDG_CONFIG_HOME"]) / "herdr/sessions/agentsched-plugin-smoke/herdr.sock")
        def state(status):
            print(run("pane", "report-agent", "--source", "smoke", "--agent", "smoke", "--state", status, pane))
        def start(run_id):
            get("/admin/events", {"action":"start", "agent":"smoke@one", "session":"smoke", "run":run_id,
                                  "pane":pane, "herdr_socket":socket_path})
        state("working")
        start("first")
        started = time.monotonic()
        state("idle")
        wait(lambda: get("/admin/status")["runs"]["first"]["state"] == "end")
        print(f"Herdr completion to observed END: {(time.monotonic() - started) * 1000:.1f} ms")
        state("working")
        start("second")
        run("pane", "close", pane)
        wait(lambda: get("/admin/status")["runs"]["second"]["state"] == "abort")
        print("Herdr callbacks passed")
    finally:
        print(run("plugin", "log", "list", "--plugin", "agent.schedule"), flush=True)
        server.terminate()
        server.wait(timeout=10)
