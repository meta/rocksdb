# Trie MemTableRep

`TrieRep` is a `MemTableRep` backed by an adaptive radix trie over an
order-preserving byte encoding of internal keys. For keyspaces whose keys share
long prefixes, its nodes store each shared prefix once and it serves lookups in
O(key length) instead of the skip list's O(key length * log N). With
`store_keys_once`, entries also drop the shared prefix, which can cut memtable
memory; without it, entries hold full keys and node overhead can make the trie
use more memory than a skip list.

It is opt-in and reached by name, so it adds no new header or class to
`include/`. The default
memtable and every other rep are unchanged.

## Selection and options

- Select with the options string `memtable_factory=trie` (or
  `TrieRepFactory`). In-tree code can also call `NewTrieRepFactory()` from
  `memtable/trie_rep.h`, which is not an installed header.
- `TrieRepOptions` carries one experimental option, `store_keys_once` (off by
  default; see below). It is a registered option, so it can be set by name,
  for example `memtable_factory={id=trie;store_keys_once=true}`, and it is
  saved in the OPTIONS file.
- The trie requires the bytewise or reverse bytewise user comparator, without
  timestamps or with 8-byte timestamps (`BytewiseComparatorWithU64Ts`,
  `ReverseBytewiseComparatorWithU64Ts`), and single-writer inserts
  (`allow_concurrent_memtable_write=false`). Any other comparator is rejected
  with NotSupported.

## Key encoding (order-preserving, prefix-free)

Every internal key is mapped to a single trie path by `EncodeTriePath`, so that
a plain left-to-right byte trie iterates entries in exactly MemTable order (user
key ascending, then newest sequence first). Two mappings compose:

- The sequence number sorts descending, so it is appended as the first 7 bytes
  of big-endian `~footer` (the footer is the 8-byte packed sequence number and
  type), turning "same user key, descending sequence" into ascending bytes. The
  type byte is left out of the path and kept in the entry: MemTable's comparator
  (`CompareKeySeq`) ignores the type, and a second entry with the same user key
  and sequence number is a duplicate that `InsertKey()` must reject (with
  `seq_per_batch`, that rejection is what starts a new sequence number for a
  batch that writes one key twice).
- A user key that is a prefix of another must sort first, but raw sequence bytes
  would otherwise compare against the longer key's user bytes. So user bytes are
  escaped (`0x00 -> 0x00 0x01`) and terminated by `0x00 0x00`. The terminator
  sorts before any continuation byte while escaping preserves raw bytewise user
  order.
- With the reverse bytewise comparator, every user-key path byte (escapes and
  terminator included, not the sequence number) is XORed with `0xff`. That
  flips the order of byte values, so higher bytes sort first, and the
  `0xff 0xff` terminator sorts a key after the keys it is a prefix of, as the
  comparator requires (`ab` before `a`). Keys are rebuilt by flipping the bytes
  back.
- With 8-byte user-defined timestamps, the timestamp sorts newest first after
  the rest of the user key, so it follows the terminator as big-endian
  `~timestamp` (8 bytes), before the sequence number; the key mask does not
  apply to it. A point read matches versions by the user key without the
  timestamp and lets MemTable pick the version for the read timestamp.

The resulting paths are **prefix-free**: no key's path is a prefix of another's,
so no path ends at an inner node and every entry hangs off a child slot.

## Node memory layout

Each inner node is a single arena allocation. The fixed part is an 8-byte
`TrieNode` header:

```
struct TrieNode {
  uint8_t type;             // TrieNodeType: sparse / indexed / dense
  Atomic<uint8_t> num_children;  // sparse: published count; indexed: writer-only
  uint8_t capacity;         // sparse/indexed fan-out (dense: unused)
  uint8_t flags;            // kOrderedFlag (sparse only)
  uint32_t prefix_len;
};  // exactly 8 bytes
```

Laid out in memory as:

```
[ TrieNode header: 8B ][ path-compression prefix: prefix_len ][ type-specific arrays ]
```

The header stores no pointers to its own arrays; accessors recompute array
offsets from `prefix_len`, `capacity`, and `type`, and the child-slot arrays
start at an 8-byte aligned offset. A child slot (`ChildSlot = Atomic<TrieNode*>`)
holds either an inner `TrieNode*` or a tagged entry pointer (see Lazy leaves).

Each child is reached by a single **label** byte: the next byte of the key's
path at that node's depth. Every node maps label -> child slot; what differs by
type is only how that mapping is stored. See "Worked layout examples" below for
the exact arena bytes of each type.

## Node types and adaptive fan-out

`type` selects one of three trailing layouts, chosen by fan-out to trade space
against lookup cost:

| Type | Trailing layout | Lookup of byte `b` | Capacity |
|------|-----------------|--------------------|----------|
| Sparse | `labels[capacity]`, (16-way only) order word, `child slots[capacity]` | scan `labels[0..num_children)` | 4 / 16 / 32 |
| Indexed | `index[256]` then `child slots[48]`; `index[label] = 1 + slot`, 0 = absent | `index[b]` indirection, O(1) | 48 |
| Dense | `child slots[256]` | `slots[b]` directly, O(1) | 256 |

A node that fills up is replaced by the next wider type and the parent's child
slot is repointed: **sparse 4 -> sparse 16 -> sparse 32 -> indexed -> dense**.
The 16-way sparse node additionally keeps a 4-bit-per-child "order word" (child
positions sorted by label), so an ordered walk takes its children in label
order from the order word (each step scans ranks from the smallest) instead of
comparing every label; smaller and wider sparse nodes scan their labels.

## Worked layout examples (arena bytes)

These show the exact arena bytes for one node of each type.
`sizeof(TrieNode) == 8`, each child slot is an 8-byte pointer, and the
child-slot array always starts at an 8-byte aligned offset. `prefix_len` is a
native-endian `uint32` at offset 4 (little-endian on x86-64 and ARM, as
shown).

### Sparse (capacity 4, 2 children)

`labels[i]` and `slots[i]` are parallel arrays: `labels[i]` is the label byte
that routes to `slots[i]`. Children are kept in insertion order, and
`num_children` says how many are live. This is the node `prefix="ca"` with a
child under `r` and one under `t`:

```
offset  bytes                field
0       01                   type = kSparse
1       02                   num_children = 2
2       04                   capacity = 4
3       00                   flags = 0 (unordered)
4-7     02 00 00 00          prefix_len = 2
8-9     63 61                prefix = "ca"
10-13   72 74 ?? ??          labels[4] = 'r','t', unused, unused
14-15   ?? ??                padding to 8-byte alignment (never written)
16-23   <ptr to 'r' child>   slots[0]   (label 'r')
24-31   <ptr to 't' child>   slots[1]   (label 't')
32-39   00..00               slots[2]   (empty)
40-47   00..00               slots[3]   (empty)
```

Lookup of byte `t`: scan `labels[0..num_children)`, find `labels[1] == 't'`,
follow `slots[1]`.

### Ordered sparse (capacity 16)

The 16-way sparse node inserts an 8-byte **order word** between the labels and
the slots. It lists child positions sorted by label, 4 bits each (smallest label
in the lowest nibble, `0xF` as filler), so a range walk visits children in label
order without sorting. Example with children appended as `m`(slot 0), `a`(slot
1), `z`(slot 2) -- insertion-order labels `[m, a, z]`, which sorted by label is
a, m, z at positions 1, 0, 2:

```
offset   field
0-7      header: type=kSparse num_children=3 capacity=16 flags=kOrderedFlag prefix_len=0
8-23     labels[16] = m a z ? ...          (insertion order)
24-31    order word = 0xFFFFFFFFFFFFF201   (rank0->pos1=a, rank1->pos0=m, rank2->pos2=z)
32-159   slots[16]: slots[0]=m-child, slots[1]=a-child, slots[2]=z-child, rest null
```

Forward walk reads the order word low nibble to high: pos 1 (a), pos 0 (m),
pos 2 (z).

### Indexed (capacity 48)

An indexed node replaces the label scan with a 256-byte table: `index[b]` is
`1 + slot` for label `b`, or `0` if absent; the 48 slots are filled in insertion
order. Example with `prefix=""` and children at `a`(0x61), `q`(0x71), `z`(0x7a):

```
offset     field
0-7        header: type=kIndexed num_children=3 capacity=48 flags=0 prefix_len=0
8-263      index[256]: index[0x61]=1, index[0x71]=2, index[0x7a]=3, all others 0
264-647    slots[48]: slots[0]=a-child, slots[1]=q-child, slots[2]=z-child, rest null
```

Lookup of byte `q`(0x71): `index[0x71] == 2`, follow `slots[2 - 1] = slots[1]`
(O(1), no scan).

### Dense (capacity 256)

A dense node drops labels and the index entirely: the slot index *is* the label.
Example with `prefix=""` and children at `0x00` and `d`(0x64):

```
offset   field
0-7      header: type=kDense num_children=unused capacity=unused flags=0 prefix_len=0
8-2055   slots[256]: slots[0x00]=child, slots[0x64]=child, all other 254 slots null
```

Lookup of byte `d`(0x64): follow `slots[0x64]` directly.

## Lazy leaves (tagged entry refs)

Until two keys share a path, its child slot points **straight at the entry**
(MemTable's encoded entry, or an owned record with `store_keys_once`) rather
than at an inner node. The two are told apart by tagging the low bit of the
pointer (`EntryRef` sets it, `RefEntry` clears it, `IsEntryRef` tests it);
encoded entries come from an aligned allocation and owned records (see
`store_keys_once`) start at an even address, so the low bit is always free. This
avoids allocating an inner node per unique suffix. The slot splits into a real
node only when a second key arrives on that path.

## store_keys_once (custom key storage)

With `store_keys_once` on, the rep uses the MemTableRep custom key storage
interface. An entry (an "owned record") stores only the key bytes
*below* its position in the trie when it is inserted -- a varint path-start
depth, a varint suffix length (with a flag bit) and that suffix, the raw
timestamp with user-defined timestamps, the footer, a
1-byte key check in a memtable with `paranoid_memory_checks`, and the encoded
value (value length, value, checksum) -- because the trie path above the entry
already spells out the rest. A later insert that splits the entry's slot copies
some of those bytes into a new node's prefix. This saves memory in proportion
to shared prefix length.

Because full keys no longer exist contiguously in memory, iterators rebuild a
key on each move into one buffer, so `MemTableRep::Iterator::IsKeyPinned()` is
false and DBIter copies each key. `ReadOptions::pin_data` promises that every
key an iterator returns stays valid until the iterator is destroyed, so with
it MemTable creates the rep iterator with
`MemTableRepIteratorOptions::pin_keys`, and the trie copies each rebuilt key
into the DB iterator's arena (which lives as long as the DB iterator) and
reports keys as pinned. That arena then grows with the bytes of the keys the
iterator visits, as pinned SST blocks do; without `pin_data` there is no extra
copy and no growth. `store_keys_once` thus trades iteration CPU (and, with
`pin_data`, iterator memory) for memtable memory, which is why it is an option.

With `inplace_update_support`, MemTable rewrites a value that fits in the old
one's space inside the record's encoded value, as for any rep. Records never
move, and the key (with its sequence number, which an in-place update keeps)
does not change, so the trie and the record's key check are unaffected, and a
same-or-smaller overwrite adds no record or node.

`paranoid_memory_checks` works differently from the default mode. Keys are
rebuilt from the node prefixes and labels that also order the walk, so key
order cannot be checked: a corrupted byte yields a key that is still in order.
Instead, a rebuilt key must match the record's 1-byte key check (the low byte
of the CRC32C of the internal key), which seeks, scan steps, `SeekToFirst`,
`SeekToLast`, point reads and flushes check; MemTable's entry checksum, when
`memtable_protection_bytes_per_key` > 0, also covers every entry a read or
flush returns. A point read or seek also checks
the record at the lazy leaf where the target's path ends when it does not
otherwise visit it (a corrupted byte can make that record sort before the
target, or after it as another key), rebuilding its key from the target, whose
bytes above the record's `path_start` are the record's path. That check reads
only the record's key check, not its value or entry checksum, because an
in-place update may be rewriting the value under a per-key lock that the read
does not hold. So a read or flush
that meets a wrong rebuilt key reports Corruption instead of returning or
writing it (a 1-byte check misses about 1 in 256 corruptions). A corrupted label can still hide a
key from point reads: the memtable lookup misses it without a Corruption
error, so the read returns the next older version from older memtables or SST
files (or NotFound). Scans rebuild the key from the corrupted label, so its
key check reports Corruption.

**Integrity with the default options.** With neither
`memtable_protection_bytes_per_key > 0` nor `paranoid_memory_checks` (the
defaults), nothing verifies rebuilt keys. One corrupted node byte (for example
a memory bit flip) changes the keys of every entry below that node, and they
stay in order, so neither the flush's key order check nor its entry count
check notices: reads of the original keys silently miss the memtable, and a
flush permanently writes the changed keys. With a skip list or the default
trie mode, the same corruption changes one entry. Use `store_keys_once` with
`memtable_protection_bytes_per_key > 0` or `paranoid_memory_checks` to turn
this into a Corruption error. Neither is required, so that users who accept
the risk do not pay for the checks.

The key
check costs one byte and one CRC32C per insert, only in memtables with
`paranoid_memory_checks`: the rep learns the setting when it is created
(`MemTableRepOptions`).

`memtable_verify_per_key_checksum_on_seek` (with
`memtable_protection_bytes_per_key` > 0) works as in the default mode: a seek
checksums the record it lands on and the one lazy-leaf record it compared and
moved past, and a point read checksums each version it visits. The seek
followed the target's own path to that lazy leaf, so the record's key is the
target's bytes up to the record's `path_start`, then its suffix.

## Traversal and iteration

Iteration and seek must visit a node's children in label order, but the three
node types store children differently (dense: slots by byte; indexed: a byte
table; sparse: labels in insertion order). Two helpers hide that behind one
interface and return an `Edge` -- a transient `{int label; TrieNode* child}`
pair, never stored in a node:

```
Edge NextEdge(const TrieNode* n, int after);   // smallest child with label > after
Edge PrevEdge(const TrieNode* n, int before);  // largest  child with label < before
```

`label` is an `int` (not `uint8_t`) so it can carry the sentinels that bracket
the real 0..255 range: `NextEdge(n, kNoLabel)` (kNoLabel is -1) returns the
smallest child, and `PrevEdge(n, kDenseCapacity)` (256) returns the largest.
Both return `kNoEdge` (`{-1, nullptr}`) when there is no child in that direction.

An iterator keeps a stack of frames, each `{TrieNode* ref, int label}`: the node
and the label that led to it from its parent. To seek to the smallest entry
under a subtree it descends with `NextEdge(top, kNoLabel)` at each level
(`LeftmostFromTop`); `PrevEdge(top, kDenseCapacity)` and `RightmostFromTop`
mirror it for the largest. To step to the next entry it takes the top frame's
`label`, returns to the parent, and calls `NextEdge(parent, label)` to find the
next sibling -- so the label doubles as the resume cursor, and the walk advances
one key at a time in MemTable order. `Prev` and `SeekForPrev` mirror this with
`PrevEdge`; `Seek` descends with `FindChild` and falls back to `NextEdge` and a
backtrack to the nearest branch.

## Concurrency model

Inserts are single-writer (a writer-only mutex); reads and iterators are
lock-free and never block the writer. The core invariants: in a reachable
node, a label below the published child count and a non-zero index byte never
change, and **a non-null child slot is overwritten only by a release store of
a fully built node that leads to the same entries plus the new one**. An append
writes only unused positions (including an indexed node's zero index byte),
then publishes them, replacing an ordered node's order word whole. A write is
always one of:

- store the first entry into the empty root slot (release);
- fill an empty slot of a dense node (release);
- append to a sparse node, publishing the child count **last** (release), so a
  reader bounded by the count never sees a half-written child;
- append to an indexed node, publishing the index byte (release) after the slot
  it points to (the writer-only count is then updated, relaxed);
- split a slot's entry: build a node holding the old entry and the new one,
  and release-store it into that slot (`SplitEntryAndPublish`);
- split a node at its prefix: build a parent holding the shared part of the
  prefix, with the old node (copied with the rest of its prefix) and the new
  entry as children, and release-store it into the slot (`SplitAndPublish`);
- build a replacement (grown) copy of a full node with the new child and
  release-store it into the parent's child slot (`AddChildAndPublish`).

Readers use acquire loads, so observing a published pointer implies observing
the fully initialized node behind it. Replaced nodes stay alive in the arena, so
a reader or iterator parked on an old node finishes safely. Entry keys are
immutable once inserted.

Tailing iterators (`ReadOptions::tailing`) need more: they must never step
past an entry and then return one inserted after it, or the skipped entry is
lost for good. A walk that overlaps inserts can do exactly that. It may miss
an entry added to a node it already read, either in place or in a replacement
copy of that node (the last three writes above), and then reach a later
insert through a node it reads afterwards. So after publishing each insert,
the writer bumps `insert_version_` (release store), and also
`structure_version_` when the insert replaced a node. A tailing iterator
treats each walk, a seek or a `Next()` step, as a seqlock read: it
acquire-loads `insert_version_` before the walk, loads it again after an
acquire fence, and redoes the walk if an insert happened in between (a seek
from the root for the same target, a `Next()` step from its current entry,
which is never removed). A walk that missed an insert but
saw a later one sees the earlier insert's bump on the second load. Between
`Next()` calls, only a replaced node leaves the iterator's saved node path
stale, since inserts into free positions go into nodes on that path, so
`Next()` rebuilds the path at the current entry when `structure_version_`
changed. On x86 the fence is only a compiler barrier. Other iterators skip
these checks: entries inserted after they are positioned are newer than
their snapshot, and `Iterator::Refresh()` invalidates the iterator, so the
next seek starts from the root.

## Optimizations

- **Inline path buffer.** Lookups format the trie path into an inline 128-byte
  buffer (`PathBuffer`) and spill to the heap only for long keys, so a typical
  lookup allocates nothing.
- **Entry path cursor.** Comparisons against an entry stream its path one byte
  at a time (`EntryPathCursor`) instead of materializing the whole trie path.
- **Prefetch.** An ordered walk through an ordered (16-way) node prefetches the
  next sibling's target in the walk direction.
- **Fill before publish.** A new node is fully written before the release store
  that publishes it: the store of a split's new node or a grown copy into an
  existing child slot, or of a new dense slot. Sparse and indexed child slots
  of a node being appended to and the indexed child count use relaxed stores;
  sparse counts, order words, index bytes and dense slots use release stores,
  because appends to a reachable node publish through them.

## Limitations

- Bytewise or reverse bytewise comparator only, without timestamps or with
  8-byte timestamps; any other comparator is rejected with NotSupported. The
  trie orders entries by path bytes, so it can support only comparators whose
  order an invertible byte encoding of the key preserves. Unsupported settings
  are never served by a different rep: `DB::Open`, `CreateColumnFamily`,
  `SetOptions()`, the read-only, secondary and follower opens, and
  `RepairDB()` reject them.
- Single-writer only: `allow_concurrent_memtable_write` is a DB option, so one
  trie column family makes memtable inserts single-writer for the whole DB.
- Tailing iterators (`ReadOptions::tailing`) redo walks that overlap inserts
  (see "Concurrency model"), so they cost more per `Next()` while inserts run,
  and every insert pays one or two extra stores for the counters.
- `ApproximateNumEntries` returns 0, like the vector and hash reps, so memtable
  estimates in `GetApproximateSizes()` and `GetApproximateMemTableStats()` do
  not include a trie memtable's point entries (its range tombstones, kept in a
  skip list, are still counted). RocksDB itself does not use these
  estimates (flush, compaction, reads and writes are unaffected); they serve
  applications, for example query planners estimating rows in a key range, or
  shard size accounting. The error is at most the entries in the column
  family's active and immutable memtables, small next to the SST data of a
  large range, but a range whose data is still mostly in the memtable
  (recently written keys, a new column family) is estimated near 0. An exact
  count would need per-node subtree entry counts, which every insert would
  update along its path; that cost is left out until a user needs these
  estimates. Applications that rely on them should use the skip list.
- MemPurge (`experimental_mempurge_threshold > 0`) is not supported; it is
  rejected with NotSupported wherever the comparators above are. MemPurge
  decides from a uniform sample of memtable entries. A trie keeps no
  per-subtree entry counts, so a uniform sample means walking every entry
  (under the DB mutex), and cheap random descents over-sample small subtrees,
  which skews the garbage estimate (a key with many versions is
  under-sampled).
- `store_keys_once` iterators pin keys only with `ReadOptions::pin_data`, by
  copying each key they visit (see above).
- `paranoid_memory_checks` and `memtable_verify_per_key_checksum_on_seek`
  check less than on a skip list, which validates every key it visits; see
  above for `store_keys_once`. In the default mode, with
  `memtable_verify_per_key_checksum_on_seek` (and
  `memtable_protection_bytes_per_key` > 0), a seek checksums the entry it
  lands on and the one lazy-leaf entry it compared and moved past. With
  `paranoid_memory_checks`, a seek checks that the entry it lands on matches
  the prefixes and labels on its path, and scans check key order. A corrupted
  node byte that still leads to a consistent entry (for example a wrong child
  pointer or a skipped branch) is not detected, so a seek can skip entries
  without a Corruption error.

## Testing

- `memtable/trie_rep_test.cc`, rep level: ordering, seeks, versions and
  duplicate rejection against a `std::map` model; node growth (default-mode
  tests reach every node kind, indexed and dense through a 256-way root;
  `store_keys_once` tests exercise sparse nodes); data-integrity validation,
  including the lazy-leaf entry a seek moves past and corrupted
  `store_keys_once` keys; pinned keys; concurrent readers with writers (4
  serialized writers in default mode, one writer with `store_keys_once`); and
  tailing iterators that see inserts made after they are positioned (each
  kind of node replacement, and a concurrent writer).
- DB level: model tests over both modes, both comparator directions,
  `paranoid_memory_checks`, `memtable_protection_bytes_per_key` and
  `memtable_verify_per_key_checksum_on_seek`, with and without 8-byte
  timestamps; the newest timestamp; in-place updates; `pin_data`; tailing
  iterators across flushes; duplicate keys within one `seq_per_batch` batch;
  the rejection of other comparators, concurrent writes and MemPurge (at
  open, in `SetOptions()`, for a new column family, and across a switch from
  a skip list); the registered `store_keys_once` option and its OPTIONS-file
  round trip; and WAL replay into a trie on reopen.
