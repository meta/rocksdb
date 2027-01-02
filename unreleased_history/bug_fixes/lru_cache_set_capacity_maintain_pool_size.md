Fixed `LRUCacheShard::SetCapacity()` to call `MaintainPoolSize()` after evicting entries so shrinking capacity immediately enforces `high_pri_pool_capacity_` and `low_pri_pool_capacity_`.
