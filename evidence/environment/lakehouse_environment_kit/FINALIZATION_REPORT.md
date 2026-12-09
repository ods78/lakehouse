# LakeHouse Research Environment Kit — Finalization Report

**Date:** 2026-12-01
**Scope:** Conversion of the existing environment collection tools into a version-controlled, reproducible, sanitized scientific evidence package.
**Related report:** `VALIDATION_REPORT.md` (three-level validation detail); `CHANGELOG.md` (change inventory).

---

## 1. Executive summary

The kit was finalized as a reproducible evidence package. Historical manifests were preserved byte-for-byte, the current manifest was rebuilt from sanitized evidence with separated resource concepts, three-level validation and a JSON Schema were added, 14 automated tests were executed and all passed, and a sanitized archive was built after a clean secret scan.

**No running container was stopped, restarted, recreated or reconfigured.** No Docker limit, host clock setting or system package was changed. No destructive SQL was executed, no benchmark results were overwritten, and no artifact was uploaded externally.

| Outcome | Result |
|---|---|
| Historical manifests unchanged | YES (SHA-256 verified) |
| Current manifest reconstructible from preserved evidence | YES (automated test) |
| Automated tests | **14 / 14 PASS** (executed) |
| Current manifest validation | **PASS** — structural passed, integrity passed, readiness `not_applicable` |
| Historical manifest classification | `historical_benchmark`, verified flag `false` |
| Export secret scan | **clean** — 0 findings |
| Sanitized archive | `lakehouse_environment_evidence.zip` |

---

## 2. Actual execution results

### 2.1 Automated tests (`tests/test_kit.py`)

Executed with `python3 tests/test_kit.py`; results written to `tests/test_results.json`.

| Test | Result |
|---|---|
| `test_01_preserved_manifests_byte_for_byte` | PASS |
| `test_02_structural_completeness_passes` | PASS |
| `test_03_missing_required_field_fails_structure` | PASS |
| `test_04_invalid_type_fails_structure` | PASS |
| `test_05_incorrect_hash_fails_integrity` | PASS |
| `test_06_inventory_unknowns_are_accepted` | PASS |
| `test_07_unknown_measurement_fails_experiment_readiness` | PASS |
| `test_08_host_capacity_not_enforced_budget` | PASS |
| `test_09_historical_manifest_classification` | PASS |
| `test_10_http_round_trip_provenance_preserved` | PASS |
| `test_11_current_manifest_reconstructible` | PASS |
| `test_12_no_benchmark_participation_claim` | PASS |
| `test_13_no_secrets_in_manifest_or_evidence` | PASS |
| `test_14_rendered_configs_excluded_from_manifest` | PASS |

**Total: 14 passed, 0 failed.**

### 2.2 Validation of the three manifests

| Manifest | Class | Structural | Integrity | Readiness | Overall |
|---|---|---|---|---|---|
| `environment.current.json` | `inventory` | passed | passed | `not_applicable` | **PASS** |
| `environment.partial.json` | `historical_benchmark` | `not_applicable_legacy` | passed (byte-preservation) | `historical_reference_only` | **PASS** |
| `enviroment.json` | `inventory` (blank template) | `not_applicable_legacy` | passed (byte-preservation) | `not_applicable` | **PASS** |

Integrity checks on `environment.current.json` that passed: packaged SHA-256 verification (7 artifacts), capture-reference resolution, service host-alias resolution, `historical_environment_verified = false`, explicit HTTP round-trip terminology with provenance, budget-not-inherited-from-host-capacity, no original-benchmark participation claims, and no credential/internal-address patterns.

### 2.3 Preservation baseline

| File | SHA-256 (before and after) | Unchanged |
|---|---|---|
| `environment.partial.json` | `bbed9a69e9937a705dc8ab58fc56139563272f476b40ba1e9479b04d9b617e5f` | YES |
| `enviroment.json` | `26a58bb102bda38358802831993e49f235e81d5d65a5f91f23cbbe2cd4cbfc87` | YES |
| `collect.py` | `a226f00b03bbe805cdead7ae22cbce5f329787b4513514b6bc751e9db6dfa1c1` | YES |

Baseline recorded in `preserved_hashes.json` before modifications.

### 2.4 Export package

| Item | Result |
|---|---|
| Files scanned before export | 23 allowlisted files |
| Local secret values checked (read locally, never exported) | 15 |
| Secret-pattern findings | 0 |
| Archive entries | 24 (23 allowlisted + `ARCHIVE_MANIFEST.json`) |
| Archive location | `/home/darabi/Dockers/LakeHouse/lakehouse_environment_evidence.zip` |
| Current archive SHA-256 | recorded in `package_scan.json` |

Rendered configurations were inspected locally only: `storage/clickhouse/config.d/storage.xml` (6 secret-keyword matches), `serving/trino/etc/catalog/lakehouse.properties` (1), `ops/opa/policies/trino.rego` (0). None were exported.

---

## 3. Modified and created files

### 3.1 New files (under `lakehouse_environment_kit/`)

- `build_current_manifest.py` — refactored from `/tmp/opencode/build_current_manifest.py`; explicit inputs/outputs, no absolute paths, no Docker/network access.
- `environment.schema.json` — JSON Schema draft 2020-12: required fields, types, measurement units, evidence-status enums, class-specific requirements.
- `manifest_registry.json` — classification of inventory / historical benchmark / prospective experiment manifests.
- `preserved_hashes.json` — byte-for-byte baseline for historical files.
- `rendered_config_inspection.json` — local inspection record; rendered files excluded from export.
- `package_evidence.py` — allowlist archive builder with secret scan.
- `package_scan.json` — scan outcome.
- `make_validation_report.py` — renders `VALIDATION_REPORT.md`.
- `tests/test_kit.py`, `tests/test_results.json` — 14 executed tests and their results.
- `CHANGELOG.md`, `VALIDATION_REPORT.md`, `FINALIZATION_REPORT.md`.
- `evidence/current-env-01/container-inventory.json` — sanitized projection of 33 live services.
- `evidence/current-env-01/reported-original-parameters.json` — reported parameters with source hash and `reported_unverified` status.
- `evidence/current-env-01/http-app-roundtrip.json` — preserved 5.33 ms HTTP round-trip value, samples and provenance, endpoint redacted.

### 3.2 Rewritten / regenerated

- `validate.py` — three independent levels: structural completeness, artifact integrity, experiment readiness.
- `environment.current.json` — schema v2 inventory manifest, sanitized.
- `README.md` — added v2 package usage section.

### 3.3 Deliverable outside the kit

- `lakehouse_environment_evidence.zip` at repository root. The pre-existing `lakehouse_environment_kit.zip` was not touched.

---

## 4. Design decisions implemented

1. **Classification separated.** `manifest_registry.json` assigns each preserved manifest a class; validation results for each class are reported independently of structural completeness.
2. **Resource concepts separated.** `hosts[].host_capacity`, `services[].configured_*_limit_*`, `hosts[].effective_constraints` and `experimental_resource_budget` are distinct. The budget is `not_specified`; host capacity is never assigned as an enforced benchmark budget (test 8 verifies rejection of that mutation).
3. **Terminology fixed without losing data.** `measured_rtt_ms` was replaced by `http_app_round_trip_ms = 5.33`, with the original three samples, method and unit; the internal endpoint identifier was redacted.
4. **Unknowns remain explicit.** `bandwidth_bps = not_measured`, `cache_policy = not_verified`, clock sync `not_verified_no_ntp_active`. Inventory manifests accept these; a prospective experiment manifest would fail level-3 readiness on them.
5. **Historical integrity preserved.** `historical_environment_verified` remains `false`; no historical manifest was rewritten; no live service is claimed to have participated in the original benchmarks.
6. **Export minimized.** Only an allowlist is packaged. Credentials, `.env` values, private keys, internal IP addresses, rendered configuration, dataset CSVs and original benchmark results are excluded.

---

## 5. Assumptions and unresolved items

- The task refers to `environment.json`, but the repository template is actually named **`enviroment.json`** (original spelling). It was preserved verbatim rather than renamed.
- Historical evidence for network bandwidth, cache policy and clock synchronization was not available. Those values remain explicit unknowns; no experiment readiness is claimed.
- The original RTT provenance contained an internal endpoint identifier; it was redacted to satisfy the no-internal-addresses rule while preserving the numeric value and samples.
- `environment.partial.json` remains incomplete and is classified as a historical reference, not as proof of a historical benchmark environment.
- No prospective controlled-experiment manifest was produced, so experiment readiness is `not_applicable` / `historical_reference_only` for all packaged manifests.
- The scan result and archive SHA-256 are recorded in `package_scan.json`; if the archive is rebuilt, that hash changes and should be re-read rather than copied from this report.

---

## 6. Reproduction commands

```bash
cd ~/Dockers/LakeHouse/lakehouse_environment_kit
python3 build_current_manifest.py --capture-date <iso8601>
python3 validate.py environment.current.json --json
python3 tests/test_kit.py
python3 make_validation_report.py
python3 package_evidence.py
```

---

## 7. Conclusion

All acceptance criteria that were testable with the available evidence were met: historical manifests are byte-for-byte unchanged, the current manifest was reconstructed from preserved evidence in an automated test, all 14 executed tests pass, referenced packaged artifacts verify by SHA-256, experiment readiness is reported separately from structural completeness, current deployment evidence is not presented as historical proof, and the export archive passed a credential/address scan with zero findings.
