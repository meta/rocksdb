Batched `MultiGet()` no longer counts `PerfContext::bloom_sst_hit_count` when the perf level is `PerfLevel::kDisable`, matching the other perf counters.
