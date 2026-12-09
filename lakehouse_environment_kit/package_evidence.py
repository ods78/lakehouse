#!/usr/bin/env python3
"""Build a sanitized research evidence archive with a pre-export secret scan.

Only an explicit allowlist is packaged. Secret values from the local .env are read
for scanning only and are never written into the archive.
"""
import datetime
import hashlib
import json
import pathlib
import re
import sys
import zipfile

KIT = pathlib.Path(__file__).resolve().parent
OUT = KIT.parent / "lakehouse_environment_evidence.zip"
SCAN = KIT / "package_scan.json"

ALLOW = [
    "collect.py",
    "validate.py",
    "build_current_manifest.py",
    "environment.schema.json",
    "environment.current.json",
    "manifest_registry.json",
    "preserved_hashes.json",
    "rendered_config_inspection.json",
    "CHANGELOG.md",
    "VALIDATION_REPORT.md",
    "FINALIZATION_REPORT.md",
    "package_evidence.py",
    "make_validation_report.py",
    "tests/test_kit.py",
    "tests/test_results.json",
    "evidence/current-env-01/host.json",
    "evidence/current-env-01/SHA256SUMS",
    "evidence/current-env-01/dataset-manifest.json",
    "evidence/current-env-01/query-bundle-manifest.json",
    "evidence/current-env-01/container-inventory.json",
    "evidence/current-env-01/reported-original-parameters.json",
    "evidence/current-env-01/http-app-roundtrip.json",
    "enviroment.json",
    "environment.partial.json",
]

FORBIDDEN = re.compile(
    r"(BEGIN [A-Z ]*PRIVATE KEY|\b(AKIA|ASIA)[0-9A-Z]{16}\b|"
    r"\b(password|secret|token|access_key)\s*=\s*\S+|"
    r"\b(10\.\d+\.\d+\.\d+|172\.(1[6-9]|2\d|3[01])\.\d+\.\d+|192\.168\.\d+\.\d+)\b)",
    re.IGNORECASE,
)


def local_secret_values():
    envfile = KIT.parent / ".env"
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
    secrets = local_secret_values()
    findings = []
    entries = []
    for rel in ALLOW:
        path = KIT / rel
        if not path.is_file():
            findings.append({"file": rel, "issue": "missing allowlisted file"})
            continue
        data = path.read_bytes()
        text = data.decode("utf-8", "replace")
        m = FORBIDDEN.search(text)
        if m:
            findings.append({"file": rel, "issue": "forbidden pattern", "match": m.group(0)[:40]})
        for value in secrets:
            if value in text:
                findings.append({"file": rel, "issue": "local secret value present (redacted)"})
                break
        entries.append((rel, hashlib.sha256(data).hexdigest(), len(data)))

    if findings:
        SCAN.write_text(json.dumps({"status": "blocked", "findings": findings}, indent=2) + "\n")
        print("Package blocked by secret scan:", json.dumps(findings, indent=2), file=sys.stderr)
        return 1

    Out = OUT
    with zipfile.ZipFile(Out, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for rel, digest, size in entries:
            z.write(KIT / rel, arcname=rel)
        z.writestr("ARCHIVE_MANIFEST.json", json.dumps({
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "purpose": "sanitized scientific evidence package",
            "files": [{"file": r, "sha256": d, "bytes": s} for r, d, s in entries],
            "excluded": [
                "rendered compose configurations (contain credentials)",
                ".env and all environment-variable values",
                "container network settings, private keys, internal IP addresses",
                "unrestricted benchmark logs and original benchmark results",
            ],
        }, indent=2) + "\n")

    SCAN.write_text(json.dumps({
        "status": "clean",
        "scanned_files": len(entries),
        "secret_values_checked": len(secrets),
        "findings": [],
        "archive": str(Out),
        "archive_sha256": hashlib.sha256(Out.read_bytes()).hexdigest(),
    }, indent=2) + "\n")
    print("wrote %s (%d files, sha256 %s)" % (Out, len(entries), hashlib.sha256(Out.read_bytes()).hexdigest()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
