Fixed a bug where `WAL_size_limit_MB` could delete too much archived WAL history when files differed in size, even when their total size was below the limit.
