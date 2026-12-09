# Stage 5.3.B — Reproducibility

Implementation version: `stage53b-impl-v1.0.0`. Python standard library; optional `psutil` for RSS sampling.

## Environment

No network or service access is used. All state lives under `contract_stage53b/workspace/<run_id>`.
Environment prerequisites and readiness are split between `manifests/environment.correctness.json`
and `manifests/environment.performance.json`.

## Order of execution

```bash
cd ~/Dockers/LakeHouse/contract_stage53b
python3 oracle_build.py                 # independent expected outcomes, before any run
python3 runner.py --phase smoke         # must succeed before larger runs
python3 runner.py --phase diagnostic --reps 5
python3 runner.py --phase proportion --reps 5 --proportion-count 5000
python3 runner.py --phase scenarios
python3 write_docs.py
python3 build_reports.py                # artifacts, SHA256SUMS and sanitized zip
python3 -m unittest -v test_experiment  # local harness checks
```

## Determinism

- Supplied fixture seed 42, 1,000 records; hashes verified in `fixture_manifest.json`.
- Proportion datasets use seeds 9000 + proportion*10000 + repetition; 5,000 records each.
- Five independent pilot repetitions per configuration; fresh workspace directory per run.
- Timings use `time.perf_counter_ns`; CPU/RSS are process-level samples.

## Independence controls

- `contract.py` and `impl_a1.py` never import `oracle_build.py` or read oracle files.
- Scoring uses the supplied `contract_benchmark_kit/score.py` without modification.
- Every run records configuration, implementation version, oracle hash and observation hashes.

## Package verification

`SHA256SUMS` lists every packaged file. `results/package_scan.json` records the pre-export
sanitization scan. The sanitized archive is `contract_stage53b_results.zip` in the repository root.
