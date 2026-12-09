# Stage 5.4.C — Reproducibility

Implementation `stage54c-live-v1.0.0`. Contract engine and specification are included
under `contract_deps/` and hashed in `prototype_dependency_manifest.json`.
The independent oracle is `oracle/stage54c_oracle.json`.

Run:

```bash
python3 run_experiment.py
python3 build_reports.py
python3 -m unittest -v tests/test_stage54c.py
```

Every resource name is run-specific and cleanup is allowlisted to `s54c_`/`s54c-`.
No credential value is stored in this package.
