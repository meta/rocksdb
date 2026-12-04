Fixed a rare bug where, after a column family was dropped while an atomic flush was in progress, a later reopen could give the ID of a dropped column family to a new column family.
