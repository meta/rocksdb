Fixed a bug where a trivial move, FIFO deletion compaction or FIFO trivial copy whose MANIFEST write failed could report an older, unrelated MANIFEST write error instead of its own.
