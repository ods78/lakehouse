# Stage 5.3.A — Limitations and Blockers

## Blocked

1. **Supplied fixture absent.** `contract_benchmark_kit` was not found under `/home/darabi` or `/tmp`; `inputs.jsonl`, `oracle.jsonl` and `score.py` are missing. C0/C1/C2, all five pilot repetitions per configuration, all seven quarantine/replay scenarios and all per-interface scoring are therefore blocked.
2. **No input manifest hash.** Without `inputs.jsonl` no input SHA-256 can be produced.
3. **No score.py.** The required scorer was unavailable; no per-interface metrics were computed.

## Not implemented in the deployed architecture

- Apicurio (no container, image or configuration).
- CDC schema enforcement through Schema Registry (no subjects; JsonConverter bypass).
- Quarantine / DLQ routing and selective quarantine.
- Persistent direct Kafka-to-ClickHouse contract boundary.
- dbt tests; StarRocks Iceberg external catalog.
- Formal replay procedure and corrected-event replay path.

## Measurement limitations

- Only the read-only inspection was timed; no experiment overhead was measured.
- No invalid-record publication observation was made; null is not a negative result.
- Analytical interfaces validated by the Stage 5.2 functional suite validate the current deployment only, not the original historical benchmarks.
- The experiment manifest inherits current host/service facts; it does not create a new resource budget or claim experimental readiness.
- No container was restarted or modified, no destructive SQL was run, and no credential or business record was exported.

