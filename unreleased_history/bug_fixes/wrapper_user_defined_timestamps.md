TransactionDB now consistently rejects direct timestamped writes and range deletions. DBWithTTL now rejects user-defined timestamp comparators when opening a database or creating column families.
