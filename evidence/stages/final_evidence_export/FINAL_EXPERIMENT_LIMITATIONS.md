# Final Experiment Limitations

This document accompanies `final_evidence_supplement.zip`. It records the limits that
apply to the exported evidence. It does not modify, rerun or reinterpret the experiments.

## 1. Export scope

- The principal experimental phase is complete. This package contains **no new
  experiments, benchmarks or load runs**. Version and image identifiers were read
  read-only from Docker; dataset hashes were verified against already-generated files.
- No production service was restarted, reconfigured, or had its resource limits, access
  policies, host clock, or TTL changed.
- All experimental data was synthetic. No business or customer data is included.

## 2. Stage 5.5 environment and inference limits

- Stage 5.5 is a **shared-environment observational pilot**. Engine-level CPU/memory
  quotas were not changed and could not be enforced. The only controls were client-side:
  4-CPU affinity, 4 GiB address space, 50 ms think time, and at most 50 virtual users.
- Equal resource allocation across B1/B2/B3 is **not** claimed. Host capacity, enforced
  limits, effective availability and actual consumption are distinguished in the
  Stage 5.5 manifests and resource results.
- The pilot has n = 5 independent 60 s runs per cell. Median CV across cells was 5.88%,
  with 8 cells above 10%. **No statistical significance is claimed** between
  configurations, and no confidence intervals are manufactured.
- Requests within one run are autocorrelated and are not environmental replications.
- Container resource samples have roughly one-to-two second granularity. CPU-seconds are
  integrated over observed sample timestamps and are estimates. Peak memory is the sum of
  per-container maxima and is an upper bound because containers do not peak together.
- B3 freshness was measured immediately after a one-shot synchronous Iceberg→ClickHouse
  publication. It is **not** a continuously running CDC freshness measurement.
- No host cache was cleared. Warm-up traffic is excluded from reported metrics. In-flight
  requests were allowed to finish after the 60 s window, so some `actual_elapsed_s`
  values exceed 60 s.

## 3. Re-executed Stage 5.5 runs and unavailable originals

Thirty-seven pilot cells were re-executed during the original run:

- 29 cells produced no usable raw file: the 50-virtual-user attempts failed with
  `RuntimeError: can't start new thread` / `MemoryError` under the declared 4 GiB client
  address-space control. The mitigation kept the same 4 GiB limit but capped glibc arenas
  at 2 and reduced thread stacks to 1 MiB.
- 7 cells predated the corrected resource sampler and lacked integrated CPU and per-run
  delta counters.
- 1 cell did not use the planned 60 s duration.

**Original observations were not retained.** The pre-replacement files were deleted by
the replacement tooling. Thirty first attempts left failure records in
`evidence/failed_attempts/pilot.log`; the remaining seven stale-sampler observations were
overwritten and are unavailable. `evidence/missing_original_observations.json` records
every affected cell as unavailable, and `evidence/rerun_identifier_map.json` maps each
logical run key to its retained replacement file and SHA-256. No replacement file is
presented as an original observation.

## 4. Stage 5.3.B limits

Stage 5.3.B used an offline emulation of the tiered pipeline. Its environment manifest
states that latency is not representative of the deployed infrastructure and that
process-level CPU/RSS only was observed, with no container-level isolation. The exported
`stage53b/workspace` tree contains the original per-run intermediate files; it is shipped
verbatim except for Python bytecode cache removal.

## 5. Stage 5.4.A–D limits and historical anomalies

- Stage 5.4 results are correctness pilots, not controlled performance benchmarks.
  Resource allocation was not equalized and no statistical performance claim is made.
- The historical `stage54a_integration.zip` had three known checksum mismatches in its
  internal manifest. This is a pre-existing property of that archive, recorded here and
  not repaired.
- Stage 5.4.D IT-02 StarRocks remains **unsupported**: the FE JVM was missing the AWS
  region provider. That negative result is preserved, not removed.
- The Stage 5.4 packages shipped here are sanitized extracted derivatives, not the exact
  original zip bytes. Original archive SHA-256 values are in
  `evidence/source_archive_checksums.json`.

## 6. Sanitization and exclusions

- Loopback host literals, wildcard bind addresses and private IPv4 literals were
  replaced with `[redacted-endpoint]` / `[redacted-ip]` in packaged text copies.
  `evidence/sanitization_map.json` lists every changed file and substitution count.
  This changes the bytes of those copies relative to the repository originals; the
  original archive checksums preserve provenance.
- `.env`, passwords, secret keys, tokens, credentials and confidential configuration
  values are excluded. A value-based scan against the repository `.env` found zero
  matches in the packaged evidence.
- Python `__pycache__` directories and `.pyc` files are excluded.
- Generated CSV datasets are excluded from the package. The generator, seed, exact
  SHA-256 hashes and the export-time on-disk verification are recorded in
  `evidence/dataset_verification.json`. The files were not regenerated for this package.
- Container image identifiers include registry digests where available. The locally built
  `lakehouse/spark:3.5.1` image has no registry digest, so its content-addressable local
  image ID is recorded as the immutable identifier. The Ceph image tag `latest-reef` is
  mutable; the resolved digest captured at export time is recorded.

## 7. Interpretation boundary

The evidence supports the correctness statements and the descriptive performance
observations recorded in the Stage 5.3.B, 5.4 and 5.5 reports. It does **not** support
claims of equal resource allocation, production-representative latency, statistical
significance from five repetitions, continuous-change freshness, or economic savings
inferred from storage size alone.
