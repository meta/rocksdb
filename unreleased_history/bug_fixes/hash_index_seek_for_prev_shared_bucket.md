Fix `SeekForPrev()` with `BlockBasedTableOptions::kHashSearch` returning no key for a prefix that exists in the file, when the prefix shares a hash bucket with the prefix of a later block.
