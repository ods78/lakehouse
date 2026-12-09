# Reproducibility

Run id `s55t1`. All commands are executed from `stage55_controlled_benchmark/` unless stated otherwise.

## Prerequisites

- The repository `.env` must define the service ports and credentials. The file is read at runtime and never copied into any artifact.
- Live services: Trino, ClickHouse, Spark master, Iceberg REST, Ceph RGW, Kafka.
- Python packages: `clickhouse_connect`, `trino`, `s3fs`, `requests`.

## Full pipeline

```bash
python3 run_stage55.py            # resumes any completed step for the same run id
```

Steps, each checkpointed on disk:

1. `part0.py` - mandatory RET-06 reconstruction and additive schema evolution.
2. `engines.load_iceberg`, `engines.load_clickhouse`, `engines.sync_b3_recent` - isolated namespaces and databases only.
3. `correctness.py` - value-level oracle comparison for all configurations and sizes.
4. `microbench.py` - warm-up plus 30 measured executions per cell.
5. `pilot.py` - 90 short runs; existing per-run files are reused on resume.
6. `build_reports.py` - normalized results, manifests, reports, checksums and package.

## Determinism

- Dataset generator seed: 55; fact rows depend only on the row index, so the 100k file is a byte-identical prefix of the 2M file.
- Query mixture: {"W1": 0.25, "W2": 0.15, "W3": 0.25, "W4": 0.15, "W5": 0.2} with seed 5505.
- Matrix order: shuffled once with `random.Random(55055)`; the resulting order is stored in `controlled_architecture_results.json`.
- Every pilot worker seeds its own RNG with `seed + vu_index * 1000003`.

## Data and isolation

- Only synthetic data is generated locally; no production table is read or written.
- All resources are named `s55_<runid>_*`; cleanup drops only those names.
- No host cache is cleared, no TTL is changed, no service limit is modified.
- Generated CSVs (~103 MB) are not shipped in the package. Regenerate them with `python3 dataset.py --force`; their SHA-256 hashes are in `results/dataset_manifest.json`.
- `cleanup_stage55.py --rid <id>` is a guarded, dry-run-by-default deletion of only `s55_<id>_*` resources. Evidence is intentionally retained in this package build.

## Verification

```bash
sha256sum -c SHA256SUMS
```

`SHA256SUMS` covers every packaged file except itself and the package archive.

