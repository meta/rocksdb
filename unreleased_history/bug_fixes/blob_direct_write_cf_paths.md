Fixed blob direct write with a non-default `cf_paths` or `db_paths`: blob files were written to the DB directory, so reads of those values failed with an IO error.
