In the C API, `rocksdb_cache_create_lru_opts()` and `rocksdb_cache_create_hyper_clock_opts()` now return NULL for invalid options instead of a handle with no cache behind it.
