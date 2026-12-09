"""Stage 5.5 configuration. Credentials are read from the repository .env and
never written into artifacts."""
import subprocess
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
REPO = BASE.parent
STAGE53B = REPO / "contract_stage53b"
STAGE54C = REPO / "stage54_live" / "stage54c"
STAGE54D = REPO / "stage54_live" / "stage54d"

ENV = {}
for _line in (REPO / ".env").read_text(encoding="utf-8").splitlines():
    _line = _line.strip()
    if _line and not _line.startswith("#") and "=" in _line:
        _k, _v = _line.split("=", 1)
        ENV[_k.strip()] = _v.strip()

REST = f"http://127.0.0.1:{int(ENV['ICEBERG_REST_HOST_PORT'])}/v1"
RGW = f"http://127.0.0.1:{int(ENV['CEPH_RGW_HOST_PORT'])}"
BUCKET = ENV.get("S3_BUCKET_ICEBERG", "lake-iceberg")

# ---- canonical dataset design -------------------------------------------------
SEED = 55
DATASET_SIZES = [100_000, 2_000_000]
N_CUSTOMER = 10_000
N_PRODUCT = 2_000
# Recent-data window: 2024-07-01 .. 2024-12-31 inclusive.
RECENT_START = "2024-07-01"
DATE_BASE = "2021-01-01"
DATE_SPAN_DAYS = 1461  # 2021-01-01 .. 2024-12-31

REGIONS = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLEEAST"]
NATIONS = ["ALGERIA", "ARGENTINA", "BRAZIL", "CANADA", "EGYPT", "ETHIOPIA",
           "FRANCE", "GERMANY", "INDIA", "INDONESIA", "IRAN", "IRAQ",
           "JAPAN", "JORDAN", "KENYA", "MEXICO", "MOROCCO", "MOZAMBIQUE",
           "PERU", "CHINA", "RUSSIA", "SAUDI ARABIA", "VIETNAM",
           "UNITED KINGDOM", "UNITED STATES"]
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]
CATEGORIES = ["electr", "mech", "pharm", "furni", "apparel"]
BRANDS = [f"Brand#{i:02d}" for i in range(1, 26)]
CHANNELS = ["WEB", "STORE", "MOBILE", "PARTNER"]

# ---- workload mixture ---------------------------------------------------------
QUERY_CLASSES = ["W1", "W2", "W3", "W4", "W5"]
MIXTURE = {"W1": 0.25, "W2": 0.15, "W3": 0.25, "W4": 0.15, "W5": 0.20}
MIXTURE_SEED = 5505
THINK_TIME_S = 0.05          # documented client-side per-request think time
WARMUP_SECONDS = 5
RUN_SECONDS = 60
CONCURRENCY = [1, 10, 50]
REPETITIONS = 5
MICRO_WARMUP = 1
MICRO_MEASURED = 30

# ---- resource-control declaration --------------------------------------------
CLIENT_CPU_AFFINITY = 4       # driver subprocess pinned to 4 logical CPUs
CLIENT_MEMORY_LIMIT_GB = 4
ENFORCED_ENGINE_LIMITS = False  # production engine limits are not modified
ENVIRONMENT_MODE = "shared-environment observational pilot"


def run_id():
    return "s55" + datetime.now(timezone.utc).strftime("%m%d%H%M%S")


def ident(value):
    return "".join(c if c.isalnum() else "_" for c in value).lower()


def docker_exec(container, *args, env=None, input_text=None, timeout=300):
    cmd = ["docker", "exec"]
    if input_text is not None:
        cmd.append("-i")
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [container, *args]
    cp = subprocess.run(cmd, input=input_text, text=True, capture_output=True, timeout=timeout)
    return {"returncode": cp.returncode, "stdout": cp.stdout, "stderr": cp.stderr}


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")
