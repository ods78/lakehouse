"""Shared utilities for the isolated Stage 5.3.B research harness.

Standard library only unless psutil is available (optional, for RSS sampling).
All timing uses monotonic clocks. No network calls. No production service access.
"""
import hashlib
import json
import os
import resource
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    import psutil
except Exception:  # pragma: no cover - optional
    psutil = None


IMPL_VERSION = "stage53b-impl-v1.0.0"


def perf_ns():
    """Monotonic elapsed nanoseconds (time.perf_counter_ns)."""
    return time.perf_counter_ns()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def new_run_id(prefix):
    return f"{prefix}-{utc_now().replace(':', '').replace('+', 'p')}-{uuid.uuid4().hex[:8]}"


def read_jsonl(path):
    out = []
    p = Path(path)
    if not p.exists():
        return out
    for line in p.read_text(encoding="utf-8").splitlines():
        if line.strip():
            out.append(json.loads(line))
    return out


def write_jsonl(path, records):
    """Append-style atomic write: write temp, flush+fsync, rename.

    Used for every tier so that each representation is a real durable file, not
    an in-memory simulation of a result.
    """
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)


def write_json(path, obj):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, sort_keys=True, ensure_ascii=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class ResourceMeter:
    """Process-level CPU and memory sampling. No network or clock-sync claims."""

    def __init__(self):
        self._rusage0 = None
        self._proc = psutil.Process(os.getpid()) if psutil else None
        self._rss0 = None
        self._rss_peak = None
        self._t0 = None
        self._t1 = None

    def start(self):
        self._rusage0 = resource.getrusage(resource.RUSAGE_SELF)
        if self._proc is not None:
            try:
                self._rss0 = self._proc.memory_info().rss
            except Exception:
                self._rss0 = None
            self._rss_peak = self._rss0
        self._t0 = perf_ns()

    def _sample(self):
        if self._proc is None:
            return
        try:
            rss = self._proc.memory_info().rss
            if self._rss_peak is None or rss > self._rss_peak:
                self._rss_peak = rss
        except Exception:
            pass

    def checkpoint(self):
        self._sample()

    def stop(self):
        self._sample()
        self._t1 = perf_ns()
        r1 = resource.getrusage(resource.RUSAGE_SELF)
        cpu = None
        if self._rusage0 is not None:
            cpu = (r1.ru_utime - self._rusage0.ru_utime) + (r1.ru_stime - self._rusage0.ru_stime)
        rss_peak = self._rss_peak
        if rss_peak is None:
            # ru_maxrss is KiB on Linux; reported as bytes when psutil absent
            rss_peak = r1.ru_maxrss * 1024 if r1.ru_maxrss else None
        elapsed = (self._t1 - self._t0) / 1e9 if self._t0 is not None else None
        cpu_pct = (cpu / elapsed * 100.0) if (cpu is not None and elapsed) else None
        return {
            "elapsed_s_monotonic": round(elapsed, 6) if elapsed is not None else None,
            "cpu_s_process": round(cpu, 6) if cpu is not None else None,
            "cpu_percent_of_one_core": round(cpu_pct, 3) if cpu_pct is not None else None,
            "rss_peak_bytes": int(rss_peak) if rss_peak is not None else None,
            "rss_delta_bytes": int(rss_peak - self._rss0) if (rss_peak is not None and self._rss0 is not None) else None,
        }


def dir_size_bytes(path):
    p = Path(path)
    if not p.exists():
        return 0
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())
