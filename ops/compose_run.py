"""Shared host-side orchestration for the live integration and benchmark tests."""

import json
import os
import re
import subprocess
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class Stack:
    def __init__(self, project):
        self.project = project
        self.command = ["docker", "compose", "-p", project]
        self.env = os.environ.copy()

    def run(self, *args, timeout=300, check=True):
        result = subprocess.run([*self.command, *args], cwd=ROOT, env=self.env, text=True,
                                encoding="utf-8", errors="replace", capture_output=True, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError(f"{' '.join(args)} failed ({result.returncode})\n{result.stdout}\n{result.stderr}")
        return result

    def start(self):
        self.run("up", "-d", "--wait", "--wait-timeout", "300", timeout=360)

    def exec(self, service, *args, **kwargs):
        return self.run("exec", "-T", service, *args, **kwargs)

    def background(self, service, *args):
        return subprocess.Popen([*self.command, "exec", "-T", service, *args], cwd=ROOT, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
                                errors="replace")

    def inspect(self, run_id=None, steps=()):
        args = ["--run-id", run_id] if run_id else []
        if steps:
            args.extend(["--steps", *steps])
        return last_json(self.exec("dashboard", "python", "-m", "txintel.inspect_data", *args, timeout=20).stdout)

    def metrics(self, service, port):
        client = f"from urllib.request import urlopen; print(urlopen('http://127.0.0.1:{port}/metrics',timeout=3).read().decode())"
        return self.exec(service, "python", "-c", client, timeout=10).stdout

    def wait_data(self, condition, *, label, run_id=None, steps=(), timeout=180):
        return wait_for(lambda: self.inspect(run_id, steps), condition, label, timeout)

    def logs(self, service, since=None):
        subcommand = ["logs", "--no-color", "--no-log-prefix"]
        if since is not None:
            subcommand.extend(["--since", since])
        return self.run(*subcommand, service).stdout


def last_json(output):
    return json.loads(next(line for line in reversed(output.splitlines()) if line.strip().startswith("{")))


def metric(text, name, labels=""):
    escaped = re.escape(f"{name}{labels}")
    match = re.search(rf"^{escaped}\s+([0-9eE.+-]+)$", text, flags=re.MULTILINE)
    return float(match[1]) if match else None


def wait_for(probe, condition, label, timeout=180, interval=2):
    deadline = time.monotonic() + timeout
    value = None
    while time.monotonic() < deadline:
        try:
            value = probe()
            if condition(value):
                return value
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            value = str(exc)
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {label}: {value}")


def consistent(snapshot):
    return (snapshot["bronze_rows"] == snapshot["silver_rows"] and
            all(snapshot[key] for key in ("unique_bronze_positions", "unique_silver_positions",
                                           "unique_accepted_event_ids", "unique_accepted_slots",
                                           "gold_matches_batch", "quality_matches_silver",
                                           "paying_customers_match_batch")) and
            not snapshot["fixture_errors"])
