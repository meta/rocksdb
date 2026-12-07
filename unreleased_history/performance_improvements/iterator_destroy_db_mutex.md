Iterator destruction no longer takes the DB mutex to release a column family reference, fixing DB mutex contention introduced in 11.5.0.
