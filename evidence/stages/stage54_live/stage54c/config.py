"""Stage 5.4.C configuration. Credentials are loaded at runtime and never persisted."""
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
REPO = ROOT.parent
STAGE53B = REPO / "contract_stage53b"
PREV = ROOT / "contract_validation"

ENV = {}
for _line in (REPO / ".env").read_text(encoding="utf-8").splitlines():
    _line = _line.strip()
    if _line and not _line.startswith("#") and "=" in _line:
        _k, _v = _line.split("=", 1)
        ENV[_k.strip()] = _v.strip()


def run_id():
    return "s54c" + datetime.now(timezone.utc).strftime("%m%d%H%M%S")


def ident(s):
    return "".join(c if c.isalnum() else "_" for c in s).lower()


def docker_exec(container, *args, env=None, input_text=None, timeout=180):
    cmd = ["docker", "exec"]
    if input_text is not None:
        cmd.append("-i")
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [container, *args]
    cp = subprocess.run(cmd, input=input_text, text=True, capture_output=True, timeout=timeout)
    return {"returncode": cp.returncode, "stdout": cp.stdout, "stderr": cp.stderr}


def elapsed_ns(t0):
    return round((time.perf_counter_ns() - t0) / 1e9, 6)


def utc_now():
    return datetime.now(timezone.utc).isoformat()
