#!/usr/bin/env python3
"""Package sanitized Stage 5.3.A evidence with a pre-export secret scan."""
import datetime
import hashlib
import json
import pathlib
import re
import sys
import zipfile

def _repo_root(p):
    for parent in p.parents:
        if (parent / "docker-compose.yml").exists():
            return parent
    return p.parents[4]


ROOT = _repo_root(pathlib.Path(__file__).resolve())
STAGE = ROOT / "evidence" / "stages" / "contract_stage53"
OUT = ROOT / "evidence" / "archives" / "contract_scientific_validation.zip"
SCAN = STAGE / "results/package_scan.json"

FORBIDDEN = re.compile(
    r"(BEGIN [A-Z ]*PRIVATE KEY|\b(AKIA|ASIA)[0-9A-Z]{16}\b|"
    r"\b(password|secret|token|access_key)\s*=\s*\S+|"
    r"\b(10\.\d+\.\d+\.\d+|172\.(1[6-9]|2\d|3[01])\.\d+\.\d+|192\.168\.\d+\.\d+)\b)",
    re.IGNORECASE,
)


def local_secret_values():
    envfile = ROOT / ".env"
    values = []
    if envfile.exists():
        for line in envfile.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                if any(t in k for t in ("PASSWORD", "SECRET", "KEY", "TOKEN")) and len(v.strip()) >= 8:
                    values.append(v.strip())
    return values


def main():
    files = []
    for p in STAGE.rglob("*"):
        if p.is_file() and "__pycache__" not in p.parts:
            files.append(p.relative_to(STAGE))
    # SHA256SUMS is generated here and then included in the archive.
    sums = STAGE / "SHA256SUMS"
    lines = []
    for rel in sorted(files):
        # Self-referential scan result is written after the sums; exclude it.
        if rel.name in ("SHA256SUMS", "package_scan.json"):
            continue
        digest = hashlib.sha256((STAGE / rel).read_bytes()).hexdigest()
        lines.append("%s  %s\n" % (digest, rel.as_posix()))
    sums.write_text("".join(lines))
    files = [p.relative_to(STAGE) for p in STAGE.rglob("*")
             if p.is_file() and "__pycache__" not in p.parts]

    secrets = local_secret_values()
    findings = []
    for rel in files:
        text = (STAGE / rel).read_text(errors="replace")
        m = FORBIDDEN.search(text)
        if m:
            findings.append({"file": rel.as_posix(), "issue": "forbidden pattern"})
        for value in secrets:
            if value in text:
                findings.append({"file": rel.as_posix(), "issue": "local secret value present"})
                break
    if findings:
        SCAN.write_text(json.dumps({"status": "blocked", "findings": findings}, indent=2) + "\n")
        print("Package blocked by scan:", json.dumps(findings, indent=2), file=sys.stderr)
        return 1

    with zipfile.ZipFile(OUT, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for rel in sorted(files):
            z.write(STAGE / rel, arcname=("contract_stage53/" + rel.as_posix()))
        z.writestr("contract_stage53/ARCHIVE_MANIFEST.json", json.dumps({
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "purpose": "sanitized Stage 5.3.A experiment evidence",
            "files": [{"file": r.as_posix(),
                       "sha256": hashlib.sha256((STAGE / r).read_bytes()).hexdigest()}
                      for r in sorted(files)],
            "excluded": [".env", "credential values", "private keys", "rendered configs",
                         "original benchmark results", "unrestricted logs"],
        }, indent=2) + "\n")

    SCAN.write_text(json.dumps({
        "status": "clean", "scanned_files": len(files),
        "secret_values_checked": len(secrets), "findings": [],
        "archive": str(OUT),
        "archive_sha256": hashlib.sha256(OUT.read_bytes()).hexdigest(),
    }, indent=2) + "\n")
    print("wrote %s (%d files, sha256 %s)" % (
        OUT, len(files), hashlib.sha256(OUT.read_bytes()).hexdigest()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
