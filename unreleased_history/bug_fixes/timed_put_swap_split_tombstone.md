Fixed a bug where a value written with `TimedPut()` could be lost in compaction if an earlier `DeleteRange()` covered its key.
