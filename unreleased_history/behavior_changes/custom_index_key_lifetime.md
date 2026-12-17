A custom `IndexFactoryIterator` must keep each returned key valid across `Prepare()` until the next positioning call or iterator destruction. RocksDB now builds the internal key on demand.
