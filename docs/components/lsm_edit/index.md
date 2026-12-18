# Editing the SST layout with `ApplyLsmEdit()`

Use the experimental LSM edit API when you already know which SSTs should be
live and at which levels, for example when replacing a file-aligned key range
with SSTs built offline. `IngestExternalFile()` is the better fit if RocksDB
should choose the placement and you do not need to remove existing files.

## Replace a file-aligned range

Suppose an L5 SST has its key bounds inside `[m,n)` and contains `m1=old`.
No other SST overlaps the range. A `replacement.sst` built with
`SstFileWriter` contains `m1=new` and `m2=added`:

```cpp
LsmEdit edit;
edit.column_family = db->DefaultColumnFamily();
edit.range = RangeOpt("m", "n");
edit.deletion_mode = LsmEditDeletionMode::kFilesInRange;
edit.add_files = {{"replacement.sst", 5}};
return db->ApplyLsmEdit(LsmEditOptions{}, {edit});
```

After success, the L5 replacement is visible as one change: `Get("m1")`
returns `new` and `Get("m2")` returns `added`. An old key not in a
replacement is no longer visible. `kFilesInRange` considers every level and
requires both range endpoints. The default is `kExplicitFiles`: an empty
`delete_files` list means add only. To remove files, supply a bounded range
in `kFilesInRange` mode or explicitly name the files.

If an L6 file's recorded bounds are `[a,z]`, it straddles `[m,n)` and
preparation returns `InvalidArgument`, even if that file holds only `a` and
`z`. The check uses recorded file bounds, not a scan of entries. The API does
not split or merge files or generate a covering range tombstone. Provide
files that are already aligned, or use a different operation.

Preparation records the overlapping SSTs, including for delete-only edits.
If an in-range write is flushed into a new SST before commit, commit returns
`TryAgain` and leaves that write intact. A compaction that moves or replaces
an overlapping file also requires a retry. Files outside the range do not
invalidate the plan. Review any new in-range data before preparing again.

An explicit add into a hole works without deleting the old file. For example,
if an L6 SST's bounds are `[a,z]` but it holds no keys in `[m,n)`, an L5 SST
inside `[m,n)` can be added with the default mode and no deletions. The L6
SST stays live. Sequence validation still uses its whole-file bounds.

If you name files to remove, the edit removes files, not their user keys.
For example, if L2 supplies `k=new` and L5 has `k=old`, removing only the
L2 file exposes `old`. If L2 instead contains a deletion for `k`, removing
it can make `k` visible again. Make sure the full resulting layout gives
the intended key values.

## Which sequence numbers fit?

New files must not overlap other added or retained files at their level,
including L0. Across levels, compare whole file sequence ranges for files
whose key bounds overlap. The added file must be strictly newer than every
overlapping deeper file and strictly older than every overlapping file nearer
L0. For example:

```text
L1  [m, p]  @30          retained, newer
L2  [m, p]  needs 11-29  caller's input
L5  [m, p]  @10          retained, older
```

`@` denotes the sequence number. A DB-generated SST keeps its sequences and
must already fit the gap. A `SstFileWriter` V2 file whose records and file-wide
sequence metadata are all zero can receive one sequence in the MANIFEST that
applies to every record in the file. That number need not be fresh or globally
unique. In a bounded gap, commit picks the lowest sequence that fits. It can
also use zero when a deeper input must leave room for a shallower input. If
there is no overlapping shallower file or input, commit prefers a fresh
sequence when available. An overlapping shallower file with minimum sequence
zero leaves no gap beneath it; bottommost compaction can zero sequences.
Overlapping inputs at the same level or outside the requested range are
rejected. If an installed sequence exceeds the DB's last sequence, RocksDB
advances it so later writes remain newer.

With dynamic level sizing, installing a file above the current base level
can move the base level closer to L0. That can change where future L0
compactions land. Exact placement is a property of the install, not a
promise that later compaction will keep the files there.

RocksDB rejects an add under any overlapping retained SST that has range
tombstones, even when read-path range tombstone conversion is now off. A
prior scan can have created a tombstone across a then-empty key gap. Adding
an older record to that gap would cause the tombstone to hide it. The API
checks for a range-deletion block, not whether each tombstone covers a new
key, and makes no distinction between converted tombstones and `DeleteRange`
records. The `min_tombstones_for_range_conversion` option must also be zero.

Inputs may contain only point puts and ordinary deletes. Do not edit keys that
use `SingleDelete`: removing or adding a record can break its pairing with a
put. See [`lsm_edit.h`](../../../include/rocksdb/lsm_edit.h) for the caller's
contract and [`db.h`](../../../include/rocksdb/db.h) for supported DB options.

## Snapshots and concurrent readers

A RocksDB snapshot remembers a sequence number, not a private set of SSTs.
An edit can remove an SST that the snapshot needs, or add a file with a
sequence at or below the snapshot's sequence. For example, an existing
snapshot at `@30` can need a file holding `k=old @10`. Simply stamping the
replacement above `@30` would hide the new value from that snapshot but would
not bring the removed file back. An add-only edit that installs a file at
`@20` can also change what that snapshot reads.

`LsmEditOptions::snapshot_consistency` defaults to `false`, so an existing
read snapshot does not block the edit. **Reads using the same snapshot can
return different results before and after the edit.** For example, a snapshot
at `@30` can read `NotFound` for `m2`, then read a value installed at `@11`
through the same snapshot after commit.

Set `snapshot_consistency = true` if you need existing snapshots to remain
repeatable. Commit then returns `TryAgain` if any read snapshot is held,
even for an add-only or disjoint edit. Transaction write-conflict snapshots
block the edit in either mode. Transactions without such a snapshot may not
detect an edit through conflict checking, and the edit does not take
transaction key locks. Quiesce overlapping transactions. `PrepareLsmEdit()`
can stage files while a snapshot is held, but does not install them.

A new snapshot racing commit is handled the same way in both modes: if its
creation finishes before the edit checks for snapshots, it counts as an
existing snapshot. Otherwise it waits until the new layout is published.
The option does not change ordinary `IngestExternalFile()` or its defaults.

After a successful commit, newly created snapshots see the installed layout
and keep normal snapshot semantics across later ordinary writes. A later LSM
edit with `snapshot_consistency = false` can still change what they read. A
non-tailing iterator that already pinned the old read view is different: it
can finish on its old files and does not pick up writes to the new view.
When an explicit-snapshot `NewIterators()` call asks for multiple iterators
on the same column family, they share one pinned view. Separate calls on
the same snapshot can see different layouts after an edit.

An edit writes no WAL record. It may also leave `GetLatestSequenceNumber()`
unchanged, for example when it deletes files or installs an SST in an old
sequence gap. WAL tailing (`GetUpdatesSince()`) and sequence-only change
tracking do not publish these layout edits.

## Prepare, commit, and retry

For a maintenance window:

1. Stop application writes and quiesce overlapping transactions. Stop new
   snapshot creation and release held read snapshots if using strict snapshot
   consistency. Release any transaction write-conflict snapshots in either
   mode.
2. Call `Flush()` and wait for it to finish. Do this before pausing, since
   the flush needs a background thread.
3. Call `PauseBackgroundWork()` and wait for success. It drains scheduled
   work and prevents new background work while paused. Inspect the live
   layout, then prepare and commit the edit. Coordinate with callers of
   manual compaction, ingestion, and other layout-changing operations.
4. Match every successful pause with `ContinueBackgroundWork()`, even on
   failure, before resuming writes.

The pause reduces retries but is not required for correctness. The edit
does not flush for you or reserve files against compaction.

- `PrepareLsmEdit()` stages and validates incoming files without making them
  visible. It computes overlaps between inputs outside the DB mutex. The
  default is to copy files. If requesting hard links, keep the source bytes
  immutable for the lifetime of the linked file. Neither mode removes the
  source pathname.
- `CommitFileIngestionHandle()` revalidates the current live layout and checks
  unflushed data and conflicting background work. It also checks snapshots
  according to `snapshot_consistency`. An active write stall returns
  `TryAgain`. Commit holds the DB mutex through publication, including any
  table opens, MANIFEST write and sync, and any MANIFEST rotation. This
  prevents a compaction pick or a new snapshot from seeing an in-progress
  install. `GetSnapshot()`, mutex-taking administrative calls, and a `Get()`
  or new iterator that needs a fresh view may wait for that I/O. File-number
  reservation during preparation can invalidate cached views.
- For `kExplicitFiles`, preparation rejects a retained SST overlapping an
  input at the target level. Commit returns `TryAgain` if the CF's Version
  changed after preparation, even for an unrelated flush. This prevents a
  completed compaction from silently changing which overlapping value wins.
  For `kFilesInRange`, commit instead compares the file numbers and levels of
  just the SSTs overlapping the range.
- A failed commit consumes the handle. For `TryAgain`, address the reason,
  get fresh live file numbers if needed, and prepare a new handle. Abort or
  destroy an unused handle before calling `Close()`.

## Supported configurations

The whole DB must have one live column family. This keeps publication and
explicit-snapshot read views within one column family. Configured listeners
are not supported: synchronous callbacks during mutex-held I/O could reenter
the DB. Supporting additional column families or listeners requires separate
work; neither is part of this API's current contract.

The API installs a writable MANIFEST edit, uses leveled ordering, and checks
block-based SST metadata. It does not manage separate blob-file ownership,
user-defined timestamp ordering, or ingest-behind's bottom-level semantics.
It serializes one ordered write queue and does not coordinate transactional
snapshot checkers, pipelined or unordered writes, or two write queues.
Read-path range tombstone conversion must be disabled because the edit can
import historical keys.

If a commit reports a MANIFEST I/O error, the outcome can be uncertain: the
MANIFEST record may already be durable. RocksDB preserves files that recovery
might need. Check the live layout after recovery before retrying that edit.
