# Contract benchmark starter kit

This is a deterministic fixture generator and offline observation scorer, not a live benchmark driver. It does not connect to any service. Python 3 standard library only.

## Run

    python3 -m unittest -v
    python3 prepare.py --out fixtures-new --seed 42 --count 1000

The included fixtures are already generated. Inputs contain synthetic event identities, customer IDs, and integer amounts. The oracle is separate: never send its labels to the system under test. The customer reference domain is 1–100 inclusive; amounts must be nonnegative integers. Missing amount and string amount are structural violations; negative amounts and unknown customers are semantic violations. The 20% valid / 80% invalid mixture is deliberately diagnostic, not representative of production.

## Live integration (required on your server)

Inspect actual Apicurio, Kafka, ClickHouse, Spark, dbt and Great Expectations paths before implementing adapters. Use isolated synthetic topics/tables, distinct namespaces for each configuration and repetition, and no production changes. For C0/C1/C2 record decoding rejection separately from explicit validation decisions; use identical input bytes, reference state, resources and observation window. For Q0/Q1 use mixed batches and explicitly distinguish record-level rules from dataset-level constraints. Do not selectively publish data from a failed dataset-level integrity check. If a capability is absent, mark not implemented rather than simulate a successful observation.

For each interface, independently observe actual query visibility and actual rejection/validation logs. Write JSONL with one record per case ID:

    {"case_id":"c000000","detected_invalid":false,"published_validated":true}

Here booleans are illustrative only, not results. A timeout or unobserved result is unknown, not false; the scorer rejects unknowns and missing IDs. Record actual observation timestamps, query responses, quarantine identities, and error categories separately. Monitor during ingestion as well as after completion to detect temporary exposure. `published_validated` means observed at least once through the tested validated interface within the declared observation window. Scoring must be separate by interface and run. Do not infer detection from non-publication. Keep an evidence manifest linking raw files, configuration, workload, scripts, hashes and observation window.

    python3 score.py --oracle fixtures/oracle.jsonl --observed observed.jsonl --configuration C2 --run-id run-01 --interface clickhouse --out scored.json

The scorer defines positive as truly invalid under the full synthetic contract, including semantic rules even for C0 and C1. It reports fractions in [0,1] and null for undefined ratios. The detector must have a documented interpretation across configurations. Q0 batch rejection can suppress valid publication without classifying valid rows as individually invalid.

## Additional cases to implement in live adapters

Separate scenario fixtures are needed for compatible/incompatible schema evolution, duplicates, dataset-level integrity failures, corrected replay and retention. The supplied generator does not cover these. Test at least five independently initialized pilot repetitions per comparable configuration, justified subsequently using observed variability. Record elapsed time and resources separately; scorer does not measure overhead. For quarantine report eligible invalid identities, actual quarantined identities, unexpected quarantined identities, valid publication and final corrected replay values and multiplicities. Use a distinct corrected-event fixture and retain initial and final states.

Return actual scripts, raw observations, per-interface scores, contract_validation_results.json, quarantine_replay_results.json, publication_boundary_results.json, environment manifests, SHA256SUMS and limitations. Do not include secrets or operational records. Tests in test_kit.py use synthetic scoring examples only, not live architecture evidence.
