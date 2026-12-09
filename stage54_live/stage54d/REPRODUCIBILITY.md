# Stage 5.4.D — Reproducibility

Implementation `stage54d-live-v1.0.0`. Independent oracle: `oracle/stage54d_oracle.json`.
The Stage 5.4.C publication baseline and REC-06 finding are preserved, not modified.

```bash
python3 run_experiment.py
python3 build_reports.py
python3 -m unittest -v tests/test_stage54d.py
```

All resources are run-specific and cleanup is allowlisted to `s54d_`/`s54d-`. No credential
value or unrestricted rendered configuration is included in this package.
