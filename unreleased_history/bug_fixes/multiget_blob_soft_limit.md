Fixed a bug where `MultiGet` and `MultiGetEntity` could repeatedly return `Aborted` for a single blob file value larger than `ReadOptions::value_size_soft_limit`.
