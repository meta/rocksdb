Added `ExternalTableIteratorBase::PinValue()` so external tables can keep value bytes valid across iterator movement. Backward DB iteration copies immutable values when pinning is unavailable.
