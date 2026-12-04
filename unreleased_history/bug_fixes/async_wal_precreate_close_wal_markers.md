Fixed a bug where `optimize_manifest_for_recovery` did not avoid MANIFEST writes on a clean reopen when `async_wal_precreate` was also enabled.
