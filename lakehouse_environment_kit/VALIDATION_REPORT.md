# LakeHouse Research Environment Kit — Validation Report

> Generated: 2026-12-01T13:40:11+00:00 · Schema: `environment.schema.json` (draft 2020-12) · Validator: `validate.py`

## 1. Scope and safety

This package documents the **current live deployment** and preserves the historical benchmark manifests byte-for-byte. No claim is made that all live services participated in the original benchmarks. No running container, Docker resource limit or host clock setting was modified; no destructive SQL was run; no artifact was uploaded externally.

## 2. Manifest classification and three-level validation

| Manifest | Class | Structural completeness | Artifact integrity | Experiment readiness | Overall |
|---|---|---|---|---|---|
| environment.current.json | inventory | passed | passed | not_applicable | PASS |
| environment.partial.json | historical_benchmark | not_applicable_legacy | passed | historical_reference_only | PASS |
| enviroment.json | inventory | not_applicable_legacy | passed | not_applicable | PASS |

Structural completeness uses JSON Schema only. Artifact integrity verifies packaged SHA-256 hashes, cross-references, evidence status, budget usurpation and redaction. Experiment readiness is reported separately and is `not_applicable` for inventory manifests and `historical_reference_only` for the historical manifest — never as a substitute for structural completeness.

### Integrity checks on the current manifest

| Check | Status | Detail |
|---|---|---|
| artifact evidence/current-env-01/SHA256SUMS | passed | sha256 match |
| artifact evidence/current-env-01/container-inventory.json | passed | sha256 match |
| artifact evidence/current-env-01/dataset-manifest.json | passed | sha256 match |
| artifact evidence/current-env-01/host.json | passed | sha256 match |
| artifact evidence/current-env-01/http-app-roundtrip.json | passed | sha256 match |
| artifact evidence/current-env-01/query-bundle-manifest.json | passed | sha256 match |
| artifact evidence/current-env-01/reported-original-parameters.json | passed | sha256 match |
| capture ref evidence/current-env-01/host.json | passed | resolves to packaged artifact |
| capture ref evidence/current-env-01/container-inventory.json | passed | resolves to packaged artifact |
| service[0] host_alias host-01 | passed | host alias resolves |
| service[1] host_alias host-01 | passed | host alias resolves |
| service[2] host_alias host-01 | passed | host alias resolves |
| service[3] host_alias host-01 | passed | host alias resolves |
| service[4] host_alias host-01 | passed | host alias resolves |
| service[5] host_alias host-01 | passed | host alias resolves |
| service[6] host_alias host-01 | passed | host alias resolves |
| service[7] host_alias host-01 | passed | host alias resolves |
| service[8] host_alias host-01 | passed | host alias resolves |
| service[9] host_alias host-01 | passed | host alias resolves |
| service[10] host_alias host-01 | passed | host alias resolves |
| service[11] host_alias host-01 | passed | host alias resolves |
| service[12] host_alias host-01 | passed | host alias resolves |
| service[13] host_alias host-01 | passed | host alias resolves |
| service[14] host_alias host-01 | passed | host alias resolves |
| service[15] host_alias host-01 | passed | host alias resolves |
| service[16] host_alias host-01 | passed | host alias resolves |
| service[17] host_alias host-01 | passed | host alias resolves |
| service[18] host_alias host-01 | passed | host alias resolves |
| service[19] host_alias host-01 | passed | host alias resolves |
| service[20] host_alias host-01 | passed | host alias resolves |
| service[21] host_alias host-01 | passed | host alias resolves |
| service[22] host_alias host-01 | passed | host alias resolves |
| service[23] host_alias host-01 | passed | host alias resolves |
| service[24] host_alias host-01 | passed | host alias resolves |
| service[25] host_alias host-01 | passed | host alias resolves |
| service[26] host_alias host-01 | passed | host alias resolves |
| service[27] host_alias host-01 | passed | host alias resolves |
| service[28] host_alias host-01 | passed | host alias resolves |
| service[29] host_alias host-01 | passed | host alias resolves |
| service[30] host_alias host-01 | passed | host alias resolves |
| service[31] host_alias host-01 | passed | host alias resolves |
| service[32] host_alias host-01 | passed | host alias resolves |
| historical_environment_verified | passed | false (no historical evidence supplied) |
| HTTP round-trip terminology | passed | explicit HTTP application round-trip field |
| round-trip provenance | passed | unit/method/samples present |
| budget not inherited from host capacity | passed | no numeric host capacity copied into budget |
| budget unenforced for inventory | passed | status=not_specified |
| no benchmark participation claims | passed | all services not_established |
| no credential/internal-address patterns | passed | clean |

### Readiness outcomes

| Manifest | Status | Reasons |
|---|---|---|
| environment.current.json | not_applicable | Inventory manifests describe current deployments; they do not define an experimental protocol. |
| environment.partial.json | historical_reference_only | Historical manifests are references, not authorization to run a controlled experiment. |
| enviroment.json | not_applicable | Inventory manifests describe current deployments; they do not define an experimental protocol. |


## 3. Preserved originals

| File | Baseline SHA-256 | Current SHA-256 | Unchanged |
|---|---|---|---|
| environment.partial.json | bbed9a69e9937a705dc8ab58fc56139563272f476b40ba1e9479b04d9b617e5f | bbed9a69e9937a705dc8ab58fc56139563272f476b40ba1e9479b04d9b617e5f | YES |
| enviroment.json | 26a58bb102bda38358802831993e49f235e81d5d65a5f91f23cbbe2cd4cbfc87 | 26a58bb102bda38358802831993e49f235e81d5d65a5f91f23cbbe2cd4cbfc87 | YES |


## 4. Automated tests

| Metric | Value |
|---|---|
| Total | 14 |
| Passed | 14 |
| Failed | 0 |
| Generated | 2026-12-01T13:40:11.497683+00:00 |

| Test | Status | Detail |
|---|---|---|
| test_01_preserved_manifests_byte_for_byte | PASS | - |
| test_02_structural_completeness_passes | PASS | - |
| test_03_missing_required_field_fails_structure | PASS | - |
| test_04_invalid_type_fails_structure | PASS | - |
| test_05_incorrect_hash_fails_integrity | PASS | - |
| test_06_inventory_unknowns_are_accepted | PASS | - |
| test_07_unknown_measurement_fails_experiment_readiness | PASS | - |
| test_08_host_capacity_not_enforced_budget | PASS | - |
| test_09_historical_manifest_classification | PASS | - |
| test_10_http_round_trip_provenance_preserved | PASS | - |
| test_11_current_manifest_reconstructible | PASS | - |
| test_12_no_benchmark_participation_claim | PASS | - |
| test_13_no_secrets_in_manifest_or_evidence | PASS | - |
| test_14_rendered_configs_excluded_from_manifest | PASS | - |


## 5. Local rendered-config inspection (not exported)

| Rendered file | Secret-keyword matches | Exported |
|---|---|---|
| storage/clickhouse/config.d/storage.xml | 6 | NO |
| serving/trino/etc/catalog/lakehouse.properties | 1 | NO |
| ops/opa/policies/trino.rego | 0 | NO |

Rendered configs excluded from archive; only their SHA-256 hashes were recorded previously and are not referenced as packaged artifacts.

## 6. Export package scan

| Metric | Value |
|---|---|
| Scan status | clean |
| Files scanned | 23 |
| Local secret values checked (never exported) | 15 |
| Findings | 0 |


## 7. Assumptions and unresolved limitations

- The original benchmark evidence for network bandwidth, cache policy and clock synchronization was not available; explicit unknown values are retained in the inventory and would have to be resolved before any controlled experiment manifest could be marked ready.
- The current HTTP application round-trip value (5.33 ms) is preserved from the earlier measurement, with the internal endpoint identifier redacted; it is not an ICMP measurement.
- `enviroment.json` is the original template filename and is preserved verbatim rather than renamed to `environment.json`.
- A historical manifest cannot become `historical_environment_verified: true` without sufficient historical evidence; none was supplied.
- Container configured limits and effective cgroup constraints are observations, not enforced experimental budgets.
