Fixed a crash in `WalIterator::Next()` when there are no WAL records to read, and a case where `Next()` skipped the first batch it found.
