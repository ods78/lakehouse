# Changelog — LakeHouse Research Environment Kit

## 2026-12-01 — v2: sanitized, reproducible scientific evidence package

### Preserved without modification
- `enviroment.json` (original filename retained; SHA-256 `26a58bb102bda38358802831993e49f235e81d5d65a5f91f23cbbe2cd4cbfc87`)
- `environment.partial.json` (SHA-256 `bbed9a69e9937a705dc8ab58fc56139563272f476b40ba1e9479b04d9b617e5f`)
- `collect.py` (SHA-256 `a226f00b03bbe805cdead7ae22cbce5f329787b4513514b6bc751e9db6dfa1c1`)
- Baseline hashes recorded in `preserved_hashes.json` before any change.

### Added
- `build_current_manifest.py` — copied from `/tmp/opencode/build_current_manifest.py` and refactored:
  - no absolute paths; inputs and outputs are explicit CLI arguments
  - reads sanitized `container-inventory.json` instead of temporary Docker dumps
  - inventory-only, schema v2 output; no network or Docker access
  - `--capture-date` for deterministic reconstruction
- `evidence/current-env-01/container-inventory.json` — sanitized projection of 33 live services; no environment variables, container IDs, mounts, image digests or network settings.
- `evidence/current-env-01/reported-original-parameters.json` — transcribed reported parameters with source hash and `reported_unverified` status.
- `evidence/current-env-01/http-app-roundtrip.json` — preserved 5.33 ms HTTP application round-trip value, raw samples and provenance, with internal endpoint redacted.
- `manifest_registry.json` — classification of inventory, historical benchmark and prospective experiment manifests.
- `preserved_hashes.json` — byte-for-byte baseline for historical manifests.
- `rendered_config_inspection.json` — local inspection record; rendered configs are not exported.
- `environment.schema.json` — JSON Schema (draft 2020-12) v2: required fields, typed/unit-aware values, evidence-status enums, and class-specific requirements.
- `tests/test_kit.py` + `tests/test_results.json` — 14 automated tests.
- `package_evidence.py` — allowlist packaging with secret scan; writes `lakehouse_environment_evidence.zip` and `package_scan.json`.
- `VALIDATION_REPORT.md` — generated validation, test and classification report.

### Changed
- `environment.current.json` — regenerated as schema v2 inventory manifest:
  - separated host capacity, configured container limits, effective constraints and experimental resource budget
  - experimental budget is explicitly `not_specified`; host capacity is not assigned as a benchmark budget
  - `measured_rtt_ms` renamed to `http_app_round_trip_ms` with explicit provenance; value 5.33 ms preserved
  - internal addresses, host ports and endpoint identifiers removed
  - all services marked `original_benchmark_participation: not_established`
  - `historical_environment_verified: false`
  - packaged artifact hashes limited to sanitized evidence; rendered configs excluded
- `validate.py` — replaced with three-level validator (structural / integrity / readiness), `--json` output, registry-based classification and legacy-preservation checks.

### Not changed
- No running container was stopped, restarted, recreated or reconfigured.
- No Docker resource limit, host clock setting or system package was changed.
- No destructive SQL was executed; original benchmark results were not overwritten.
- No research artifact was uploaded to an external service.
