Fixed a crash (an assertion failure in debug builds) on a read-only open of a DB whose MANIFEST tracks WALs, with `track_and_verify_wals_in_manifest=false`.
