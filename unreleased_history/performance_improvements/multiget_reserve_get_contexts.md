Batched `MultiGet()` processes up to 32 keys at a time per column family. It makes fewer heap allocations when at least 18 keys in a batch still need SST lookups after the memtable search.
