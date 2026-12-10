Fixed `Iterator::Prepare()` (MultiScan) ignoring `MultiScanArgs::max_prefetch_size` and skipping the scan's prefetch in SST files below L0 where the iterator was positioned before `Prepare()`.
