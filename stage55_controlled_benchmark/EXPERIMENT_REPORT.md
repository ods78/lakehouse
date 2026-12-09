# Stage 5.5 controlled architectural benchmark pilot

- Run id: `s55t1`
- Generated: 2026-12-07T17:16:37+00:00
- Environment mode: **shared-environment observational pilot**
- Recent boundary: `lo_orderdate >= 2024-07-01` (boundary rows are recent)
- Dataset sizes: 100,000 and 2,000,000 fact rows
- Matrix: 3 configurations x 2 sizes x concurrency 1/10/50 x 5 repetitions x 60 s mixed workload

## Part 0 - mandatory correctness corrections

### 0a RET-06 reconstruction with proven deletion

- Result: **PASS**
- Persistent rows committed: 5
- Serving rows before deletion: 5
- Mutation completed: True
- Serving rows independently observed after mutation: 0
- Persistent records re-read from Trino: 5
- Rebuilt serving rows: 5
- Mutation request: 0.0287 s
- Mutation completion wait: 0.0199 s
- Persistent retrieval: 0.1558 s
- Reconstruction: 0.0762 s
- Total scenario: 30.554 s

| Gate | Passed |
|---|---|
| five_published | True |
| serving_before_five | True |
| publication_reconciled | True |
| mutation_completed | True |
| zero_serving_objects_independently_observed | True |
| persistent_five_via_trino | True |
| rebuilt_five | True |
| identity_match | True |
| value_match_persistent | True |
| value_match_rebuilt | True |
| provenance_match | True |
| multiplicity_match | True |


### 0b Additive in-place schema evolution

- Result: **PASS**
- Schema before: `struct<id:int,grp:string,amount:decimal(12,2),qty:int,note:string>`
- Schema after ALTER: `struct<id:int,grp:string,amount:decimal(12,2),qty:int,note:string,extra_note:string>`
- Rows before / after ALTER / after append: 5 / 5 / 8
- Old rows have NULL for the added column: True
- New rows carry the added attribute: True
- Spark and Trino outputs identical: True
- Metadata versions: [1, 2, 3]
- Schema ids: [0, 1, 1]
- Retained snapshots: 2

| Gate | Passed |
|---|---|
| initial_five_rows | True |
| alter_preserved_rows | True |
| alter_added_attribute | True |
| old_rows_have_null_extra | True |
| new_rows_have_extra_values | True |
| appended_three_rows | True |
| spark_has_all_eight | True |
| trino_matches_spark | True |
| at_least_two_snapshots | True |
| schema_id_advanced | True |


## Configurations

| Config | Authoritative copy | Recent path | Historical path | Mixed path |
|---|---|---|---|---|
| B1 | Iceberg complete | Trino recent scan | Trino cold scan | single Trino query |
| B2 | ClickHouse complete | CH recent filter | CH cold filter | single CH query |
| B3 | Iceberg complete history | ClickHouse fact_recent | Trino cold scan | CH hot + Trino cold additive merge |

The B3 hybrid configuration was executed end to end; it was not blocked and no silent fallback to the B2 single-engine path occurred. Recent, historical and mixed periods were all served by the documented routes.

All work ran in isolated `s55_<run id>_*` namespaces and databases with synthetic data only. This satisfies the isolated-environment requirement; the host itself remains shared, which is why the resource claim is observational.

## Correctness gate (before any concurrency)

| Size | Config | Per-class oracle comparison | All match |
|---|---|---|---|
| 100000 | B1 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |
| 100000 | B2 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |
| 100000 | B3 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |
| 2000000 | B1 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |
| 2000000 | B2 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |
| 2000000 | B3 | W1=pass, W2=pass, W3=pass, W4=pass, W5=pass | True |

Overall gate: **PASS**

## Dataset

| Size | Rows | Recent rows | Recent fraction | Boundary rows | SHA-256 |
|---|---|---|---|---|---|
| 100000 | 100000 | 12854 | 12.8540% | 83 | 3440098acea8d4e8... |
| 2000000 | 2000000 | 251648 | 12.5824% | 1375 | 22a4989433f550e9... |

Prefix consistency (100k is the first 100k of 2M): **True**

## Per-query microbenchmarks

Warm-up executions per cell: 1; measured executions per cell: 30.

| Size | Config | Class | Success | Correct | Median client s | Median engine s |
|---|---|---|---|---|---|---|
| 100000 | B1 | W1 | 30/30 | 30 | 0.087471 | 0.0795 |
| 100000 | B1 | W2 | 30/30 | 30 | 0.084776 | 0.076 |
| 100000 | B1 | W3 | 30/30 | 30 | 0.192447 | 0.183 |
| 100000 | B1 | W4 | 30/30 | 30 | 0.22012 | 0.2095 |
| 100000 | B1 | W5 | 30/30 | 30 | 0.186096 | 0.1775 |
| 100000 | B2 | W1 | 30/30 | 30 | 0.019737 | 0.016598 |
| 100000 | B2 | W2 | 30/30 | 30 | 0.017412 | 0.014357 |
| 100000 | B2 | W3 | 30/30 | 30 | 0.023376 | 0.019844 |
| 100000 | B2 | W4 | 30/30 | 30 | 0.035038 | 0.030535 |
| 100000 | B2 | W5 | 30/30 | 30 | 0.02608 | 0.022401 |
| 100000 | B3 | W1 | 30/30 | 30 | 0.011212 | 0.008451 |
| 100000 | B3 | W2 | 30/30 | 30 | 0.092322 | 0.0835 |
| 100000 | B3 | W3 | 30/30 | 30 | 0.018798 | 0.015931 |
| 100000 | B3 | W4 | 30/30 | 30 | 0.213727 | 0.206 |
| 100000 | B3 | W5 | 30/30 | 30 | 0.194482 | 0.180714 |
| 2000000 | B1 | W1 | 30/30 | 30 | 0.099565 | 0.092 |
| 2000000 | B1 | W2 | 30/30 | 30 | 0.127046 | 0.118 |
| 2000000 | B1 | W3 | 30/30 | 30 | 0.222352 | 0.2125 |
| 2000000 | B1 | W4 | 30/30 | 30 | 0.343727 | 0.335 |
| 2000000 | B1 | W5 | 30/30 | 30 | 0.291153 | 0.281 |
| 2000000 | B2 | W1 | 30/30 | 30 | 0.02158 | 0.019261 |
| 2000000 | B2 | W2 | 30/30 | 30 | 0.017794 | 0.015589 |
| 2000000 | B2 | W3 | 30/30 | 30 | 0.024575 | 0.021833 |
| 2000000 | B2 | W4 | 30/30 | 30 | 0.044272 | 0.040884 |
| 2000000 | B2 | W5 | 30/30 | 30 | 0.030773 | 0.0282 |
| 2000000 | B3 | W1 | 30/30 | 30 | 0.025012 | 0.021568 |
| 2000000 | B3 | W2 | 30/30 | 30 | 0.126266 | 0.1165 |
| 2000000 | B3 | W3 | 30/30 | 30 | 0.049071 | 0.045124 |
| 2000000 | B3 | W4 | 30/30 | 30 | 0.335534 | 0.3265 |
| 2000000 | B3 | W5 | 30/30 | 30 | 0.289494 | 0.26719 |

## Mixed-workload pilot (60 s runs)

| Size | Config | VUs | Reps | Correct rate | Success rate | Latency median s | P95 s | P99 s | Throughput rps (median) | Throughput IQR | CV % |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 100000 | B1 | 1 | 5 | 1.0 | 1.0 | 0.184679 | 0.232149 | 0.263149 | 4.73 | 0.081 | 3.169 |
| 100000 | B1 | 10 | 5 | 1.0 | 1.0 | 0.264617 | 0.604553 | 0.772362 | 25.434 | 5.179 | 12.34 |
| 100000 | B1 | 50 | 5 | 1.0 | 1.0 | 2.302948 | 3.393774 | 3.827127 | 20.333 | 2.509 | 12.477 |
| 2000000 | B1 | 1 | 5 | 1.0 | 1.0 | 0.220539 | 0.345531 | 0.368066 | 3.867 | 0.043 | 3.679 |
| 2000000 | B1 | 10 | 5 | 1.0 | 1.0 | 1.390725 | 2.626473 | 3.025098 | 6.603 | 7.989 | 50.434 |
| 2000000 | B1 | 50 | 5 | 1.0 | 1.0 | 5.312841 | 8.948219 | 9.838375 | 7.974 | 4.854 | 44.726 |
| 100000 | B2 | 1 | 5 | 1.0 | 1.0 | 0.02972 | 0.044576 | 0.050162 | 12.293 | 0.1 | 1.18 |
| 100000 | B2 | 10 | 5 | 1.0 | 1.0 | 0.026311 | 0.039865 | 0.04622 | 126.867 | 1.262 | 1.608 |
| 100000 | B2 | 50 | 5 | 1.0 | 1.0 | 0.038679 | 0.165626 | 0.246426 | 416.005 | 23.602 | 5.45 |
| 2000000 | B2 | 1 | 5 | 1.0 | 1.0 | 0.035343 | 0.056545 | 0.062398 | 11.3 | 0.064 | 1.78 |
| 2000000 | B2 | 10 | 5 | 1.0 | 1.0 | 0.073062 | 0.299524 | 0.412914 | 50.992 | 4.226 | 5.229 |
| 2000000 | B2 | 50 | 5 | 1.0 | 1.0 | 0.751687 | 1.663014 | 2.213976 | 53.774 | 2.115 | 5.307 |
| 100000 | B3 | 1 | 5 | 1.0 | 1.0 | 0.031881 | 0.23203 | 0.254265 | 6.515 | 0.352 | 4.184 |
| 100000 | B3 | 10 | 5 | 1.0 | 1.0 | 0.074813 | 0.399724 | 0.572457 | 43.488 | 14.502 | 17.263 |
| 100000 | B3 | 50 | 5 | 1.0 | 1.0 | 0.366508 | 3.359602 | 3.869189 | 35.828 | 12.013 | 18.217 |
| 2000000 | B3 | 1 | 5 | 1.0 | 1.0 | 0.105881 | 0.330775 | 0.365475 | 5.133 | 0.4 | 6.311 |
| 2000000 | B3 | 10 | 5 | 1.0 | 1.0 | 0.185178 | 1.872996 | 2.177071 | 13.615 | 11.918 | 51.638 |
| 2000000 | B3 | 50 | 5 | 1.0 | 1.0 | 3.193472 | 9.330462 | 10.169847 | 13.285 | 5.796 | 40.449 |

Request mix and correct counts by class (successful/correct out of attempts):

| Size | Config | VUs | W1 | W2 | W3 | W4 | W5 |
|---|---|---|---|---|---|---|---|
| 100000 | B1 | 1 | 347/347 | 211/211 | 329/329 | 221/221 | 294/294 |
| 100000 | B1 | 10 | 1993/1993 | 1144/1144 | 1922/1922 | 1127/1127 | 1540/1540 |
| 100000 | B1 | 50 | 1496/1496 | 936/936 | 1579/1579 | 944/944 | 1222/1222 |
| 100000 | B2 | 1 | 887/887 | 540/540 | 905/905 | 584/584 | 771/771 |
| 100000 | B2 | 10 | 9577/9577 | 5642/5642 | 9588/9588 | 5752/5752 | 7766/7766 |
| 100000 | B2 | 50 | 31236/31236 | 18940/18940 | 31532/31532 | 18965/18965 | 24992/24992 |
| 100000 | B3 | 1 | 510/510 | 275/275 | 455/455 | 295/295 | 411/411 |
| 100000 | B3 | 10 | 3668/3668 | 2172/2172 | 3652/3652 | 2102/2102 | 2906/2906 |
| 100000 | B3 | 50 | 2864/2864 | 1791/1791 | 2983/2983 | 1793/1793 | 2286/2286 |
| 2000000 | B1 | 1 | 286/286 | 182/182 | 277/277 | 171/171 | 236/236 |
| 2000000 | B1 | 10 | 703/703 | 391/391 | 634/634 | 405/405 | 584/584 |
| 2000000 | B1 | 50 | 526/526 | 330/330 | 562/562 | 326/326 | 423/423 |
| 2000000 | B2 | 1 | 847/847 | 509/509 | 802/802 | 526/526 | 687/687 |
| 2000000 | B2 | 10 | 3909/3909 | 2340/2340 | 3971/3971 | 2335/2335 | 3231/3231 |
| 2000000 | B2 | 50 | 3891/3891 | 2377/2377 | 4015/4015 | 2417/2417 | 3188/3188 |
| 2000000 | B3 | 1 | 375/375 | 227/227 | 381/381 | 220/220 | 304/304 |
| 2000000 | B3 | 10 | 1068/1068 | 630/630 | 1065/1065 | 629/629 | 877/877 |
| 2000000 | B3 | 50 | 901/901 | 535/535 | 930/930 | 571/571 | 776/776 |

### Concurrency scaling

Relative to the single-user cell of the same configuration and size:

| Config_size | c1 rps | c1 x | c1 lat x | c10 rps | c10 x | c10 lat x | c50 rps | c50 x | c50 lat x |
|---|---|---|---|---|---|---|---|---|---|
| B1_100000 | 4.73 | 1.0 | 1.0 | 25.434 | 5.3772 | 1.4328 | 20.333 | 4.2987 | 12.47 |
| B2_100000 | 12.293 | 1.0 | 1.0 | 126.867 | 10.3203 | 0.8853 | 416.005 | 33.8408 | 1.3014 |
| B3_100000 | 6.515 | 1.0 | 1.0 | 43.488 | 6.6751 | 2.3466 | 35.828 | 5.4993 | 11.4961 |
| B1_2000000 | 3.867 | 1.0 | 1.0 | 6.603 | 1.7075 | 6.306 | 7.974 | 2.0621 | 24.0903 |
| B2_2000000 | 11.3 | 1.0 | 1.0 | 50.992 | 4.5126 | 2.0672 | 53.774 | 4.7588 | 21.2683 |
| B3_2000000 | 5.133 | 1.0 | 1.0 | 13.615 | 2.6524 | 1.7489 | 13.285 | 2.5882 | 30.161 |

## Storage accounting

| Size | B1 Iceberg native | B2 ClickHouse | B3 ClickHouse recent+dims | B3 total with shared history | Synced recent rows | Sync s |
|---|---|---|---|---|---|---|
| 100000 | 3.3 MiB | 2.6 MiB | 0.4 MiB | 3.7 MiB | 12854 | 0.289 |
| 2000000 | 19.4 MiB | 49.7 MiB | 5.9 MiB | 25.3 MiB | 251648 | 4.779 |

Storage boundaries include native data files, Iceberg metadata and manifests, ClickHouse primary-key index bytes, retained snapshots, and the B3 materialized recent copy. Storage size is not interpreted as an economic saving.

## Resource utilization

Host capacity: 32 logical CPUs, 125.788 GiB RAM. Enforced engine limits: **none**. This is observed consumption on a shared host.

| Size | Config | VUs | Engine CPU-seconds (sum of medians) | Peak engine memory (sum) | Net in per run (median) | Block write per run (median) | Client user CPU s (median) |
|---|---|---|---|---|---|---|---|
| 100000 | B1 | 10 | 870.014 | 7.595 GiB | 269.9 MiB | 28.6 MiB | 21.36 |
| 100000 | B1 | 1 | 222.128 | 7.643 GiB | 48.6 MiB | 9.5 MiB | 5.778 |
| 100000 | B1 | 50 | 875.8 | 8.012 GiB | 130.7 MiB | 38.1 MiB | 21.581 |
| 100000 | B2 | 10 | 300.083 | 2.636 GiB | 12.4 MiB | 953.7 MiB | 23.954 |
| 100000 | B2 | 1 | 51.249 | 2.464 GiB | 1.0 MiB | 0 | 3.741 |
| 100000 | B2 | 50 | 716.409 | 3.095 GiB | 39.1 MiB | 953.7 MiB | 49.144 |
| 100000 | B3 | 10 | 879.363 | 10.123 GiB | 288.0 MiB | 31.5 MiB | 26.003 |
| 100000 | B3 | 1 | 271.522 | 9.678 GiB | 35.3 MiB | 9.5 MiB | 5.183 |
| 100000 | B3 | 50 | 902.387 | 10.105 GiB | 149.7 MiB | 28.6 MiB | 24.272 |
| 2000000 | B1 | 10 | 715.822 | 7.592 GiB | 60.1 MiB | 9.5 MiB | 5.715 |
| 2000000 | B1 | 1 | 381.771 | 7.483 GiB | 35.3 MiB | 5.7 MiB | 4.594 |
| 2000000 | B1 | 50 | 699.779 | 8.006 GiB | 39.1 MiB | 19.1 MiB | 12.203 |
| 2000000 | B2 | 10 | 1141.964 | 3.631 GiB | 4.8 MiB | 0 | 11.571 |
| 2000000 | B2 | 1 | 268.151 | 2.569 GiB | 1.0 MiB | 0 | 2.921 |
| 2000000 | B2 | 50 | 1712.359 | 8.294 GiB | 4.8 MiB | 0 | 12.566 |
| 2000000 | B3 | 10 | 780.79 | 10.567 GiB | 71.5 MiB | 9.5 MiB | 8.095 |
| 2000000 | B3 | 1 | 386.403 | 9.641 GiB | 24.8 MiB | 2.9 MiB | 3.921 |
| 2000000 | B3 | 50 | 885.331 | 10.233 GiB | 29.6 MiB | 19.1 MiB | 13.498 |

Network and block counters are deltas between the first and last observation within a run.  CPU-seconds integrate sampled container CPU over observed sample timestamps.  Peak memory is the sum of per-container maxima and is therefore an upper bound because containers do not all peak at the same instant.  These are observations on a shared host, not allocations.

## Metric coverage

| Required metric | Recorded in |
|---|---|
| successful / failed / correct request counts | `controlled_architecture_results.json` runs[].requests/success/failed/correct; `statistical_summary.json` cells |
| median / P95 / P99 client latency | `controlled_architecture_results.json` runs[].client_visible; `statistical_summary.json` |
| successful and correct throughput | runs[].success_throughput_rps and correct_throughput_rps |
| elapsed and per-class breakdown | runs[].actual_elapsed_s and runs[].per_class |
| client-visible versus engine-reported time | `query_microbenchmark_results.json` client_visible / engine_reported |
| CPU-seconds | `resource_utilization_results.json` cells[].engine_cpu_seconds_total |
| memory | resource cells[].engine_peak_mem_bytes_total and per-container maxima |
| network and block IO | per-container delta counters in resource cells |
| persistent and temporary storage | `storage_accounting_results.json` sizes[].b1/b2/b3 and temporary_storage |
| sync and publication overhead | storage sizes[].b3_sync retrieval_s/insert_s/sync_s |
| freshness at publication | storage sizes[].b3_sync.freshness |
| storage boundaries (native, index, metadata, snapshots, copies) | storage_accounting_results.json boundaries and per-table entries |
| raw observations | results/raw/pilot/*.json and *.requests.jsonl.gz; results/raw/microbench/*.jsonl |

## Findings (Part 10 investigations)

- 100000 rows: B3 ClickHouse recent representation is 0.15x of the B2 complete ClickHouse copy.
- 100000 rows: B1 Iceberg native 3.3 MiB, B2 ClickHouse 2.6 MiB, B3 ClickHouse recent+dims 0.4 MiB; B3 shares the authoritative history (1.12x of B1 bytes including duplication).
- 100000 rows: B3 publication read 12854 recent rows from Iceberg via Trino in 0.222 s and inserted them into ClickHouse in 0.038 s (total 0.289 s).
- 2000000 rows: B3 ClickHouse recent representation is 0.12x of the B2 complete ClickHouse copy.
- 2000000 rows: B1 Iceberg native 19.4 MiB, B2 ClickHouse 49.7 MiB, B3 ClickHouse recent+dims 5.9 MiB; B3 shares the authoritative history (1.31x of B1 bytes including duplication).
- 2000000 rows: B3 publication read 251648 recent rows from Iceberg via Trino in 3.467 s and inserted them into ClickHouse in 1.279 s (total 4.779 s).
- 100000 rows: recent aggregation W1 median 0.0112 s on B3 versus 0.0875 s on B1 (0.13x of B1).
- 100000 rows: recent dimension join W3 median 0.0188 s on B3 versus 0.1924 s on B1 (0.10x of B1).
- 100000 rows: W1 median 0.0112 s on B3 versus 0.0197 s on B2 (0.57x of B2).
- 2000000 rows: recent aggregation W1 median 0.0250 s on B3 versus 0.0996 s on B1 (0.25x of B1).
- 2000000 rows: recent dimension join W3 median 0.0491 s on B3 versus 0.2224 s on B1 (0.22x of B1).
- 2000000 rows: W1 median 0.0250 s on B3 versus 0.0216 s on B2 (1.16x of B2).
- B3 historical correctness (W2/W4 against the independent oracle): **True**.
- B3 mixed-period equivalence with the single-engine result (W5): **True**.
- 100000 rows, 1 VUs: correct throughput median B1 4.73 rps, B2 12.293 rps, B3 6.515 rps.
- 100000 rows, 10 VUs: correct throughput median B1 25.434 rps, B2 126.867 rps, B3 43.488 rps.
- 100000 rows, 50 VUs: correct throughput median B1 20.333 rps, B2 416.005 rps, B3 35.828 rps.
- 2000000 rows, 1 VUs: correct throughput median B1 3.867 rps, B2 11.3 rps, B3 5.133 rps.
- 2000000 rows, 10 VUs: correct throughput median B1 6.603 rps, B2 50.992 rps, B3 13.615 rps.
- 2000000 rows, 50 VUs: correct throughput median B1 7.974 rps, B2 53.774 rps, B3 13.285 rps.
- Pilot dispersion: median CV 5.88% across 18 cells, 8 cells above 10%; more repetitions justified: **True**. No significance is claimed from 5 pilot repetitions.
- B3 pays a duplicated recent copy and a measured publication step; B1 pays no sync but scans Iceberg for recent queries; B2 has no sync and no duplication but keeps the whole dataset in one engine.
- The shared-environment mode means absolute latency and CPU figures are observed values, not equal-allocation comparisons; the relative ordering in this pilot is consistent but not statistically established.

Negative and inconclusive observations are preserved in the result JSON files and are not removed from this report.

## Execution deviations

- Warm-up traffic (5 s before each measured window) is not part of any reported metric.
- In-flight requests were allowed to finish after the 60 s window; actual elapsed time therefore slightly exceeds 60 s for some runs.
- No host cache was cleared and no TTL or retention setting was changed.
- Microbenchmarks were executed once for this run id before the pilot and reused; pilot runs are independent 60 s runs.
- Part 0 was executed as a separate mandatory step before the benchmark pilot.
- 37 pilot cells were re-executed because their first raw file was stale or incomplete; only the re-executed 60 s observations are retained.
- Reasons: the resource sampler was corrected to integrate CPU over actual sample timestamps and to report network/block counters as per-run deltas; runs produced before that correction were replaced with identical seeded workloads.

Observed run count 90, actual elapsed range 60.0-79.651174 s, runs with failed requests: 0.

