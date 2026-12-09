"""Stage 5.4.A configuration for isolated live integration smoke tests.

Credentials are read from the repository .env at runtime and are never written
to any result artifact, log, or rendered configuration in this package.
"""
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
REPO = BASE.parent
STAGE53B = REPO / "contract_stage53b"
KIT = REPO / "contract_benchmark_kit"

ENV = {}
for _line in (REPO / ".env").read_text(encoding="utf-8").splitlines():
    _line = _line.strip()
    if _line and not _line.startswith("#") and "=" in _line:
        _k, _v = _line.split("=", 1)
        ENV[_k.strip()] = _v.strip()


def host_port(name):
    return int(ENV[name])


def run_id():
    return "s54a" + datetime.now(timezone.utc).strftime("%m%d%H%M%S")


def sql_ident(s):
    """Safe isolated SQL identifier (no dashes/dots)."""
    return "".join(c if c.isalnum() else "_" for c in s)


def docker_exec(container, *args, env=None, input_text=None, timeout=180):
    """Run a command inside a container. Env vars containing credentials are
    passed transiently via docker exec -e and are never logged by this module.
    """
    cmd = ["docker", "exec"]
    if input_text is not None:
        cmd.append("-i")  # attach stdin for console producer and piped input
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [container, *args]
    cp = subprocess.run(cmd, input=input_text, text=True, capture_output=True, timeout=timeout)
    return {"returncode": cp.returncode, "stdout": cp.stdout, "stderr": cp.stderr,
            "command_redacted": " ".join(["docker", "exec", container, *args])}


def monotonic_s(t0_ns):
    return round((time.perf_counter_ns() - t0_ns) / 1e9, 6)


def now_utc():
    return datetime.now(timezone.utc).isoformat()
