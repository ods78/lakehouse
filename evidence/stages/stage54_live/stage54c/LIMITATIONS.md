# Stage 5.4.C — Limitations

1. Single execution per scenario; no statistical inference.
2. Trino reads required the `lakehouse-dq` identity; analyst access is not claimed.
3. Zero observed invalid exposure is bounded by reader polling intervals, not proof of absence.
4. Ceph verification proves object readability of catalog-referenced artifacts, not byte-level
   reconstruction of Iceberg metadata by an independent Iceberg library.
5. ClickHouse EXCHANGE is atomic for table names only; the overall multi-tier publication is
   eventually consistent and explicitly not claimed as distributed atomicity.
6. Failure injection is adapter-controlled inside isolated research resources.
7. Large-scale performance, B1–B3 and StarRocks work are unexecuted by design.
8. Historical Stage 5.3.A/5.3.B/5.4.A/5.4.B artifacts were not modified.
9. No production TTL policy or authorization policy was changed.
10. The Iceberg validated table can expose a committed generation (including the obsolete
    g0 writer attempt) through Trino even when serving visibility is blocked. The gate was
    verified at the ClickHouse serving boundary, not at the Iceberg analytical boundary.
