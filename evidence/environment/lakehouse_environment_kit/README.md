# Lakehouse benchmark environment evidence kit (Stage 5.2)

## Run on each actual benchmark host
Requires Python 3.8+ on Linux. No packages, root elevation, installation, or service changes needed. Use an existing authorized account. The optional Docker mode requires existing Docker access (which is highly privileged); do not grant it merely for this collector. Do not run during timed benchmarks.

```sh
python3 collect.py --out evidence/host-01
# Alternative, only for an authorized Docker operator:
python3 collect.py --runtime docker --out evidence/host-01-docker
python3 validate.py environment.json
```

Use a new output directory for each capture. Assign pseudonymous host and container aliases locally. The collector does not collect hostnames, IP addresses, environment variables, container names, raw configuration files, image URLs, logs or credentials. Hardware details and CPU sets can still be sensitive: review before sharing. SHA256SUMS detects changes to the captured file, not authenticity. The collector measures the current execution context; containerized execution can mask host capacity. Docker context may point to a remote daemon; verify locally that it corresponds to the intended host. Zero Docker CPU/memory limits mean no explicit limit at that setting, not zero capacity. Parent cgroups may impose additional limits. Kubernetes, Swarm service topology, physical core count, network capacity and actual effective service versions require manual confirmation.

## Fill the manifest
Copy environment.json for each distinct historical or prospective environment and baseline. Keep nulls for unknowns. Never substitute today's values for historical settings without evidence. Populate hosts with aliases and reviewed host.json data. For each service use keys alias, component, version, host_alias, cpu_limit_cores, memory_limit_bytes, replica_count, configuration_sha256. Record explicit strings such as `unlimited` or `not_applicable` only when verified. Add image digest, storage policy, connector versions, CPU reservations, actual resource observations, and topology as appropriate. Record evidence hashes and provenance. The validator checks presence only, not type correctness or scientific adequacy.

## Version discovery (manual, authorized service access)
Use existing administrative clients and record only the returned version; do not put credentials in command lines. ClickHouse: `SELECT version();`; Trino: `SELECT version();`; StarRocks: `SELECT current_version();` where supported; SQL Server: `SELECT SERVERPROPERTY('ProductVersion');`; PostgreSQL: `SHOW server_version;`. For other components use installed package or image metadata and effective deployment records. Verify commands against your installed version; no service queries are executed by this kit. Iceberg format version is not its library version. For Kubernetes record namespace-scoped workload requests/limits, replica counts, node aliases and actual image digests from an authorized inventory; do not export entire objects, Secrets or ConfigMaps. For Swarm record service-level resource reservations/limits and replica placement, not merely running containers.

## Evidence to collect locally (manual review before sharing)
- D01/D05–D08: original benchmark JSON, exact SQL, generator and seeds, raw timings, k6 script and metric names.
- D02–D04/D09: topology, physical/virtual capacity, effective versions and resource allocations; cache and initialization policies.
- D10/D11: normalized result verification and shared Iceberg snapshot identifiers.
- D14/D16–D18: schema and contract rules, quarantine policy, reconciliation and TTL definitions.
- D19–D24: CDC timing and offsets, storage measurement commands, restart protocol and observation window.
- D29/D30: measured resource utilization and license inventory.

Never automatically upload raw configuration. Prefer manually constructed allowlisted excerpts (numeric settings, version identifiers, pseudonymous service relationships). Review SQL and schemas for business-sensitive names and values. Keep unmodified originals in restricted local storage; hash them locally and document sanitized derivatives separately. Do not claim redaction is exhaustive. Do not include production credentials, endpoints, customer data or secrets in the shared evidence bundle.

## Comparison controls
B1 Iceberg/Ceph/Trino; B2 ClickHouse native storage; B3 both. Account for all services needed to maintain equivalent analytical coverage, correctness and freshness. Match aggregate resource budgets for the controlled comparison, document shared resources separately, record background ingestion and cache conditions. Separate current resource measurements from historical evidence. No benchmark or fault injection is executed by this kit.

## v2 sanitized evidence package (2026-12-01)

The kit now contains a reproducible scientific evidence package:

```sh
python3 build_current_manifest.py --capture-date <iso8601>   # rebuild from evidence/current-env-01
python3 validate.py environment.current.json --json          # structural + integrity + readiness
python3 tests/test_kit.py                                    # 14 automated tests
python3 make_validation_report.py                            # VALIDATION_REPORT.md
python3 package_evidence.py                                  # ../lakehouse_environment_evidence.zip
```

- `environment.partial.json` and `enviroment.json` (original template name) are preserved byte-for-byte; baseline hashes are in `preserved_hashes.json`.
- `manifest_registry.json` classifies manifests as `inventory`, `historical_benchmark` or `prospective_experiment`. Structural completeness, artifact integrity and experiment readiness are reported separately by `validate.py`.
- Host capacity, configured container limits, effective constraints and experimental resource budgets are distinct fields. Host capacity is never assigned as an enforced benchmark budget.
- `network.http_app_round_trip_ms` replaces ambiguous RTT wording; the original 5.33 ms value and its samples/provenance are preserved, with the internal endpoint redacted.
- No running container was modified by this tooling, and rendered configurations containing credentials are inspected locally but excluded from the export archive.
