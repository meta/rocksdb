Added mutable `ColumnFamilyOptions::last_level_target_file_size` (default 0, disabled) to anchor leveled-compaction per-level SST target file sizes top-down from `num_levels - 1`.
