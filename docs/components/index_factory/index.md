# IndexFactory / User-Defined Index (UDI)

**EXPERIMENTAL.** The public SPI, the options, and the on-disk marker described
here may change without a compatibility guarantee.

`IndexFactory` is the pluggable index SPI for block-based tables. It lets an
application supply its own index structure for SST files alongside, or instead
of, the built-in index selected by `BlockBasedTableOptions::index_type`.

| Area | Path |
|------|------|
| Public SPI | [`include/rocksdb/index_factory.h`](../../../include/rocksdb/index_factory.h) |
| Backward-compat shim | [`include/rocksdb/user_defined_index.h`](../../../include/rocksdb/user_defined_index.h) |
| Mode / read selection options | [`include/rocksdb/table.h`](../../../include/rocksdb/table.h), [`include/rocksdb/options.h`](../../../include/rocksdb/options.h) |
| Built-in index adapter | `table/block_based/builtin_index_factory.{h,cc}` |
| Reader wrapper | `table/block_based/user_defined_index_wrapper.h` |
| Reference implementation | `utilities/trie_index/` (registered as `trie_index`) |

## SPI shape

Three cooperating interfaces, mirroring `FilterPolicy`'s factory/builder/reader
split:

- `IndexFactory` -- a `Customizable`; creates builders and readers. Register an
  implementation in an `ObjectLibrary` to make it reachable by name from an
  OPTIONS file.
- `IndexFactoryBuilder` -- receives block boundaries during SST construction
  (`OnKeyAdded`, `AddIndexEntry`), then serializes itself in `Finish()`.
- `IndexFactoryReader` -- parses the serialized block and vends
  `IndexFactoryIterator`s that map a seek target to a data-block handle.

The legacy `UserDefinedIndex*` names remain as aliases, and the legacy
`NewBuilder()` / `NewReader(Slice&)` overloads still compile.

## Modes

`BlockBasedTableOptions::index_mode` is the single control over which index
tiers an SST is written with and which one reads use by default.

| Mode | Standard index written | Custom index written | Default read target | Missing/unusable custom block |
|------|------------------------|----------------------|---------------------|-------------------------------|
| `kStandardOnly` | full | no (factory ignored entirely) | standard | n/a |
| `kStandardDefault` | full | yes | standard | log, fall back to standard |
| `kStandardRequired` | full | yes | standard | hard error at open |
| `kCustomDefault` | full | yes | custom | hard error at open |
| `kCustomOnly` | stub only | yes | custom | hard error at open |

The last column applies to SSTs that carry a full standard index. An SST
written in `kCustomOnly` has only the stub, so it needs a usable custom block in
every mode: opening it fails even in `kStandardDefault` when the block is
missing or the factory cannot read it, and `kStandardOnly` cannot open it.

`ReadOptions::read_index` overrides the target for a single read:

- `kDefault` -- follow the effective mode. In primary/custom-only mode, the
  table factory takes precedence over the legacy
  `ReadOptions::table_index_factory` pointer. In secondary mode that pointer
  selects the custom reader and must match the table factory's name.
- `kBuiltin` -- force the standard index. Fails loudly on a `kCustomOnly` file,
  which has no real standard index to read.
- `kPreferCustom` -- use the custom index when the SST has one, else the
  standard index. Best-effort by design so a migration keeps serving reads.
  If a legacy factory pointer is also supplied, its name must match.
  `kBuiltin` ignores that pointer.

The deprecated `fail_if_no_udi_on_open` and `use_udi_as_primary_index` bools map
onto `kStandardRequired` and `kCustomDefault`. An explicitly set `index_mode`
always wins over them, on every configuration path -- whole-map
`ConfigureOptions()`, single-key `ConfigureOption()` / `SetOptions()`, and the C
API -- so setting `index_mode=kStandardOnly` is a reliable rollback switch even
when a stale bool is left behind.

Old OPTIONS files serialized `kStandardDefault` even when legacy flags selected
another mode. Unmarked input containing that default and legacy flags retains
the old interpretation. New OPTIONS files serialize `index_mode_explicit=true`
so even an explicit default overrides stale flags. Include this marker in a
mixed map or string when the default is intended to be authoritative;
single-key `ConfigureOption()` remains an explicit selection. New files also
serialize equivalent legacy booleans for `kStandardDefault`, `kStandardRequired`,
and `kCustomDefault`, so older binaries preserve routing when loading newer
OPTIONS files with `ignore_unknown_options=true`. The other modes have no
legacy equivalent; custom-only files remain protected by the footer feature bit.

Legacy aliases retain their boolean state across configuration calls. Clearing
an alias recomputes the mode from the remaining enabled aliases unless a mode
was selected explicitly. Explicit modes clear ignored legacy inputs so a copied
options struct preserves the selected behavior when used to construct a new
factory. Legacy-derived options retain `index_mode=kStandardDefault`; use
`GetEffectiveIndexMode()` to inspect the resolved policy. Copying those options
and clearing a legacy bool also clears its policy. For a C++
`BlockBasedTableOptions` struct, the default
`kStandardDefault` value cannot distinguish an explicit choice from an unset
field; configure `index_mode` on the factory to make that choice explicit.

## On-disk representation

- The serialized custom index is a meta block keyed
  `kIndexFactoryMetaPrefix + factory->Name()`, i.e.
  `"rocksdb.user_defined_index.<name>"`. This string is pinned by a test and
  must not change.
- A `kCustomOnly` file sets the footer feature bit
  `kFooterFeatureRequireUserDefinedIndex` and the `standard_index_is_stub` table
  property. The footer bit lives in bytes that every `format_version >= 6`
  reader already required to be zero, so a binary that predates this feature
  rejects such a file with `NotSupported` instead of misreading the stub as an
  empty table. `kCustomOnly` therefore requires `format_version >= 6`, enforced
  in the table builder, in `ValidateOptions()`, and in the footer writer.
- A zero-size custom index block means "no custom index for this SST" and is
  tolerated in every mode except on a stub file. Builders returning OK with
  empty output still produce this representation when a full standard index is
  written. `kCustomOnly` rejects empty output because it has no standard
  fallback.

## Open-time behavior

`BlockBasedTable::Open` fails closed when the configuration cannot serve the
file. It checks after reading the footer, metaindex, and properties blocks, and
before reading any index or data block:

- `kCustomDefault` / `kCustomOnly` with no factory -> `InvalidArgument`.
- A stub file opened with no factory, or with `index_mode=kStandardOnly` ->
  `InvalidArgument`.

If a custom block fails to load with `Corruption`, `NotSupported`, or
`InvalidArgument`, the reader can fall back in `kStandardDefault` when the
SST has a full standard index. It logs an ERROR and uses that index.

Otherwise the open fails with the status from the block read or the
factory. For those three errors, the reader adds whether
`kStandardDefault` can use a standard index. A stub file has none. If
`NewReader()` returns `NotSupported` for a stub file, the message also
points to a release that reads the format.

Other errors, such as an `IOError` or a block cache limit, propagate to the
caller. The table cache can retry the open after a transient failure.

## Factory limitations

Custom factories cannot be combined with user-defined timestamps unless
`kStandardOnly` ignores the factory.

`BlockBasedTableFactory::ValidateOptions()` calls the factory's
`ValidateOptions()` in every mode except `kStandardOnly`. `DB::Open()` and
`CreateColumnFamily()` run that validation; `SetOptions()` and `SstFileWriter`
do not, and the table builder does not repeat it. A factory that cannot build
with some option should therefore also fail `NewBuilder()`. The built-in trie
returns `InvalidArgument` for comparators other than `BytewiseComparator`
in `ValidateOptions()`, `NewBuilder()`, and `NewReader()`. This also covers
`SstFileReader::Open()`, which skips option validation.

## Cache and memory accounting

- Custom index blocks use `BlockType::kUserDefinedIndex` and are accounted as
  index blocks everywhere: block-cache hit/miss/insert tickers
  (`BLOCK_CACHE_INDEX_*`), `PerfContext::index_block_read_{byte,count}`, cache
  priority, and `prepopulate_block_cache` warm-up.
- The raw block is charged exactly once. When the table reader owns it
  (`cache_index_and_filter_blocks=false`, the default),
  `BlockBasedTable::ApproximateMemoryUsage()` adds it. When it lives in the
  block cache, the cache charges it and the table reader does not.
  `IndexFactoryReader::ApproximateMemoryUsage()` reports only the reader's own
  allocations, excluding the serialized block. A reader whose estimate includes
  the block can override `MemoryUsageIncludesIndexBlock()` to return true; the
  wrapper then subtracts the block size from that estimate. `TrieIndexReader`
  reads the block in place, so it reports only its own object.
- A table reader holds its custom index block for its whole life. With
  `cache_index_and_filter_blocks=true` the block stays pinned in the block
  cache until the table reader closes, whatever the pinning options say,
  while a standard index block can be evicted unless it is pinned. With
  `max_open_files=-1`, that is every SST's custom index block.

## Parallel compression

`CompressionOptions::parallel_threads > 1` works with a custom index. Each
builder votes via `SupportsParallelAddEntry()`; if any builder declines, or
claims support but cannot hand back a prepared entry, the SST falls back to
single-threaded compression with a `ROCKS_LOG_WARN` naming the builder.

Builders that opt in get a two-phase protocol: `PrepareAddEntry()` runs on the
emit thread and only touches its own prepared-entry slot plus the builder's size
estimate; `FinishAddEntry()` runs on the background writer thread, one block at
a time in emit order, and owns the builder's buffered state. The table builder's
ring-buffer CAS provides the ordering and the happens-before edge, and
`Finish()` runs only after every worker thread has been joined.

## Migration and rollback

Recommended path: `kStandardDefault` -> `kStandardRequired` -> `kCustomDefault`
-> `kCustomOnly`, compacting between steps so existing SSTs pick up the new
layout.

Rolling back from `kCustomDefault` or below needs no compaction: those files
always carry a full standard index. Index routing is fixed when a table reader
opens, though. Lowering `index_mode` through `SetOptions()` reaches only SSTs
opened afterwards; SSTs already open keep their routing until they are
reopened, e.g. by reopening the DB.

`kCustomOnly` files have no usable standard index. Before you remove the
factory or upgrade to a release that cannot read the format, rewrite these
files with the original release. Keep the factory and use `kCustomDefault`
to write both indexes.

If an SST has a full standard index and an old trie block, open it in
`kStandardDefault` with the new factory. The reader uses the standard index
and increments `SST_USER_DEFINED_INDEX_LOAD_FAIL_COUNT` on each table open.

With leveled compaction, a default `CompactRange()` skips the bottommost
level when there is no compaction filter. It can also move a file to
another level without rewriting it. For either rewrite above, compact the
full key range of each affected column family in the indicated mode.

```cpp
CompactRangeOptions options;
options.bottommost_level_compaction = BottommostLevelCompaction::kForce;
Status s = db->CompactRange(options, column_family, nullptr, nullptr);
```

Stop if the compaction fails. After the upgrade, reopen in
`kStandardRequired` with `max_open_files = -1` before you switch reads to the
trie. The open fails if any SST still has an unreadable trie block.

### Gotchas

- **Tooling.** `sst_dump`, and `ldb` commands that read an SST without the
  DB's OPTIONS file (`ldb dump --path`, or any command with
  `--try_load_options=false`), build their table reader without
  `user_defined_index_factory` and cannot open a `kCustomOnly` file -- `raw`,
  `scan`, `check`, and `--show_properties` all fail identically. `ldb` commands
  run with `--db` load the latest OPTIONS file by default, so they can open
  these files when the factory is registered (the built-in trie is).
  `kCustomDefault` files are unaffected because their standard index is fully
  populated.
- **OPTIONS round-trip.** `user_defined_index_factory` is registered as a
  `Customizable` shared pointer, so `LoadLatestOptions()` and a deep
  `TableFactory::GetOptionString()` / `ConfigureFromString()` pair do restore it
  by name, provided the implementation is in the object registry. A *shallow*
  column-family options round-trip
  (`GetStringFromColumnFamilyOptions()` with default `ConfigOptions`) does not
  serialize nested table-factory sub-options at all, so anything rebuilding
  options that way gets a default `BlockBasedTableFactory` with neither
  `index_mode` nor the factory. db_stress's backup/restore path is one such
  caller, which is why the crash test disables `backup_one_in` in the custom
  modes.
- **Checksum verification on `kCustomOnly`.** `VerifyChecksum()` walks data
  blocks through the effective index, which on a stub file is always the custom
  one. Completeness of the sweep therefore depends on the custom index
  enumerating every data-block handle. This is inherent to a mode with no
  standard index.
- **No Java API.** `index_mode`, `read_index`, and
  `user_defined_index_factory` are not exposed through the JNI bindings.

### Rejected combinations

`ValidateOptions()` (and, for callers such as `SstFileWriter` that never reach
it, the table builder) rejects:

- a custom factory together with user-defined timestamps, except in
  `kStandardOnly`;
- `kCustomDefault` / `kCustomOnly` with `kTwoLevelIndexSearch` or
  `partition_filters`;
- `kCustomOnly` with `format_version < 6`;
- `kCustomDefault` / `kCustomOnly` with no factory.

`ValidateOptions()` alone also rejects anything the factory's own
`ValidateOptions()` rejects, except in `kStandardOnly`.

## Observability

- `SST_USER_DEFINED_INDEX_LOAD_FAIL_COUNT` counts SSTs that could not use their
  custom index, whether the reader fell back or the open failed. It is expected
  to be noisy while a factory is being rolled out; the ERROR log lines
  distinguish the cases.
- `PerfContext::index_block_read_byte` / `index_block_read_count` and the
  `BLOCK_CACHE_INDEX_*` tickers include custom index blocks.
- `TableProperties::udi_is_primary_index` is an informational marker for
  diagnostics and `sst_dump --show_properties`.
- `TableProperties::standard_index_is_stub`, together with the footer bit,
  forces the custom reader: open fails without the factory or in
  `kStandardOnly`, `kDefault` reads use the custom index, and `kBuiltin` reads
  fail. `sst_dump` cannot open such files.

## Testing

| Suite | Coverage |
|-------|----------|
| `table_test` (`UserDefinedIndexTest`, `UserDefinedIndexStressTest`) | mode routing, fail-closed open matrix, on-disk format pinning, memory accounting |
| `builtin_index_factory_test` | the built-in index wrapped behind the SPI |
| `trie_index_test`, `trie_index_db_test` | the reference trie implementation, all index modes, serial vs parallel byte-identity |
| `block_fetcher_test` | custom index blocks counted as index blocks |
| `db_stress` / `db_crashtest.py` | `--use_trie_index`, `--index_mode`, `--read_index` randomized per run |
| `db_bench` | `--use_trie_index`, `--index_mode`, `--read_index` |
