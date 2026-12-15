Fixed a bug where, with `min_tombstones_for_range_conversion`, an iterator or `MultiGet()` that started before an ingestion with `atomic_replace_range` could miss keys of the replaced files.
