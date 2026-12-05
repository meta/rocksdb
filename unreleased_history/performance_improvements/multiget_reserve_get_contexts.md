Batched `MultiGet()` makes fewer heap allocations for per-key lookup state when at least 18 keys in an internal batch remain to be looked up in SST files.
