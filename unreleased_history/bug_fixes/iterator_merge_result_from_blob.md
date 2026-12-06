Fixed iterators that could return a value in freed memory after a merge onto a base value in a blob file, when the merge operator returns the existing value as its result (for example `MaxOperator`).
