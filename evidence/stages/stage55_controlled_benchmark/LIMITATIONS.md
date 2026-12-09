# Limitations

## Environment

- This is a **shared-environment observational pilot**. Production engine resource limits were deliberately not modified, so configurations did not receive equal CPU or memory allocations.
- Host capacity is reported (logical CPUs, RAM) separately from observed consumption. Observed container CPU percentages can exceed 100% because they are relative to one CPU.
- Other workloads on the host can influence absolute latency. Host load averages and available memory are recorded at the start and end of every run, but they are not used to post-stratify the results.
- `docker stats --no-stream` sampling has its own overhead and roughly one-second granularity; CPU-seconds are integrated over observed sample timestamps and remain estimates.
- The 50-virtual-user cells first failed because glibc per-thread malloc arenas plus thread stacks exceeded the declared 4 GiB client address-space control. Arenas were capped at 2 and thread stacks reduced to 1 MiB while keeping the same 4 GiB limit; the failed attempts are retained in `results/pilot.log` and the replacement runs are listed in `results/rerun_notes.json`.

## Statistical

- Five repetitions per cell are enough to quantify spread but not enough for distribution-free confidence intervals or significance tests. None are claimed.
- Requests within a run are not independent environmental replications; the unit of analysis is the 60-second run.
- Median, mean, sample standard deviation, IQR and raw values are reported; no model-based smoothing is applied.

## Architectural

- B3 uses the same full Iceberg table as B1 as its authoritative history. Recent rows therefore exist in both Iceberg and the ClickHouse replica; that duplication is measured, not eliminated.
- The B3 recent replica is populated once per dataset by a measured Trino-to-ClickHouse publication. It is not a continuously running CDC pipeline, so freshness under continuous change is not measured here.
- B3 mixed queries are merged client-side; the merge is additive over disjoint predicates, but it is not a distributed transaction and no cross-engine snapshot isolation is claimed.
- The boundary predicate is complementary (`>=` recent, `<` historical), which prevents double counting and omission at the boundary by construction; this is verified against the oracle, not by row counts alone.

## Data

- The dataset is synthetic and TPC-DS-like, not TPC-DS benchmark data. Absolute numbers do not transfer to production datasets.
- The recent fraction differs slightly between sizes (12.85% vs 12.58%) because the 100k dataset is a prefix rather than a re-sample. This is recorded, not hidden.

## Unexecuted / unsupported

- No larger dataset size and no concurrency level beyond 50 was run, by design.
- StarRocks from Stage 5.4.D remains unsupported in this environment and is not part of Stage 5.5.

