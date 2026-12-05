Fixed a debug-build assertion failure ("Clean cut violated") in compaction picking with `compaction_pri = kRoundRobin`. Release builds picked the same compactions and were not affected.
