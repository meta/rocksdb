Fixed a crash of an atomic flush with `enable_blob_direct_write` when it fails to seal a blob file and another flush has already taken the memtables of one of its column families.
