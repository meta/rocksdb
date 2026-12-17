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
- The trie requires the default bytewise user comparator without user
  timestamps, and single-writer inserts
  (`allow_concurrent_memtable_write=false`). If the comparator is anything else
  or timestamps are enabled, `CreateMemTableRep` logs a warning and returns a
  `SkipListRep` instead of risking misordering.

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
positions sorted by label) so ordered range walks over it need no per-step scan;
smaller and wider sparse nodes scan their labels.

## Worked layout examples (arena bytes)

These show the exact arena bytes for one node of each type.
`sizeof(TrieNode) == 8`, each child slot is an 8-byte pointer, and the
child-slot array always starts at an 8-byte aligned offset. `prefix_len` is a
little-endian `uint32` at offset 4.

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
(MemTable's encoded entry, or an owned record with `store_keys_once`) rather than at an inner node. The two are told apart by tagging the low
bit of the pointer (`EntryRef` sets it, `RefEntry` clears it, `IsEntryRef` tests
it); encoded entries come from an aligned allocation and owned records (see
`store_keys_once`) start at an even address, so the low bit is always free. This
avoids allocating an inner node per unique suffix. The slot splits into a real
node only when a second key arrives on that path.

## store_keys_once (key ownership)

With `store_keys_once` on, the rep owns its keys via the MemTableRep
key-ownership interface. An entry (an "owned record") stores only the key bytes
*below* its position in the trie when it is inserted -- a varint path-start
depth, a varint suffix length and that suffix, then the footer and the value
part (value length, value, checksum) -- because the trie path above the entry
already spells out the rest. A later insert that splits the entry's slot copies
some of those bytes into a new node's prefix. This saves memory in proportion to shared prefix length.

Because full keys no longer exist contiguously in memory, iterators rebuild a
key on each move, so `MemTableRep::Iterator::IsKeyPinned()` is false, and DB
iterators do not pin memtable keys even with `ReadOptions::pin_data` (the
property "rocksdb.iterator.is-key-pinned" is "0" for them). `store_keys_once`
is a behavior change, not just a memory tradeoff: memtables with
`inplace_update_support`, `paranoid_memory_checks` or
`memtable_verify_per_key_checksum_on_seek` fall back to a skip list.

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

## Limitations and fallbacks

- Bytewise comparator only, no user timestamps -> SkipListRep fallback (with a
  warning).
- Single-writer only: `allow_concurrent_memtable_write` is a DB option, so one
  trie column family makes memtable inserts single-writer for the whole DB.
- Tailing iterators (`ReadOptions::tailing`) are not supported: a trie
  iterator resumes from the node path it saved, so it could miss later
  inserts. `DB::NewIterator` returns NotSupported.
- `ApproximateNumEntries` returns 0, like the vector and hash reps, so memtable
  estimates in `GetApproximateSizes()` and `GetApproximateMemTableStats()` do
  not include a trie memtable's entries.
- MemPurge (`experimental_mempurge_threshold > 0`) is not supported:
  `DB::Open`, `CreateColumnFamily` and `SetOptions()` return NotSupported.
  MemPurge decides from a uniform sample of memtable entries. A trie keeps no
  per-subtree entry counts, so a uniform sample means walking every entry
  (under the DB mutex), and cheap random descents over-sample small subtrees,
  which skews the garbage estimate (a key with many versions is
  under-sampled).
- `store_keys_once` keys are not pinnable and fall back for the features listed
  above.
- `paranoid_memory_checks` and `memtable_verify_per_key_checksum_on_seek`
  (default mode only) check less than on a skip list, which validates every
  key it visits. With `memtable_verify_per_key_checksum_on_seek` (and
  `memtable_protection_bytes_per_key` > 0), a seek checksums the entry it
  lands on and the one lazy-leaf entry it compared and moved past. With
  `paranoid_memory_checks`, a seek checks that the entry it lands on matches
  the prefixes and labels on its path, and scans check key order. A corrupted
  node byte that still leads to a consistent entry (for example a wrong child
  pointer or a skipped branch) is not detected, so a seek can skip entries
  without a Corruption error.

## Testing

- `memtable/trie_rep_test.cc`: unit coverage of ordering, seeks, versions,
  node growth (default-mode tests reach every node kind, indexed and dense
  through a 256-way root; `store_keys_once` tests exercise sparse nodes),
  `store_keys_once` ownership with unpinned iterator keys (rep and DB level), concurrent readers with writers (4 serialized writers in default mode, one
  writer with `store_keys_once`),
  duplicate rejection, data-integrity validation, the comparator and
  user-timestamp fallbacks, rejected tailing iterators, the registered
  `store_keys_once` option and its OPTIONS-file round trip, WAL replay into a
  trie on reopen, and the MemPurge rejection (at open, in `SetOptions()`, for
  a new column family, and across a switch from a skip list).
