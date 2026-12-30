Packed B+tree
=============

Packed B+tree is Jungle's own append-only B+tree. It is being developed as an alternative to ForestDB as the index of table files.


### Contents
* [Goals](#goals)
* [Status](#status)
* [Node](#node)
  * [Encoded format](#encoded-format)
  * [Flags](#flags)
  * [Limits](#limits)
  * [In-memory model](#in-memory-model)
  * [APIs](#apis)
  * [Encode](#encode)
  * [Decode](#decode)
  * [Key ordering](#key-ordering)
* [Tree](#tree)
  * [Structure](#structure)
  * [File operations](#file-operations)
  * [Options](#options)
  * [In-memory nodes](#in-memory-nodes)
  * [Tree APIs](#tree-apis)
  * [Split](#split)
  * [Commit](#commit)
  * [Iterator](#iterator)
* [Store](#store)
  * [File layout](#file-layout)
  * [Marker](#marker)
  * [Store options](#store-options)
  * [Store APIs](#store-apis)
  * [Sequence numbers](#sequence-numbers)
  * [Sequence number tree](#sequence-number-tree)
  * [Store commit](#store-commit)
  * [Open](#open)
  * [Store iterator](#store-iterator)
* [Builder](#builder)
  * [Builder options](#builder-options)
  * [Builder APIs](#builder-apis)
  * [Packing nodes](#packing-nodes)
  * [Builder commit](#builder-commit)
* [Serialization helpers](#serialization-helpers)
* [Source files](#source-files)

-----
### [Goals](#contents)

* **Selectable per workload, not a replacement.** ForestDB stays. Users choose either ForestDB or Packed B+tree for table files depending on the workload.
* **Small values.** The main targets are workloads whose values are small, so keys are bigger than values, or whose values are completely empty. Per-record overhead should be minimal in such cases, and the node format is designed for that:
  * Key and meta lengths are fixed 2 bytes, and the value length is a variable-length integer (UVar), which takes just 1 byte for an empty value. The sequence number is also UVar, taking only as many bytes as it needs.
  * Records are packed back-to-back in a node, located through a compact key offset array.
  * The longest common prefix of all keys in a node is stored once, and each tuple stores only the rest of its key.
* **Append-only.** Like ForestDB, Packed B+tree is an append-only (copy-on-write) B+tree. A modified node is never overwritten in place; it is encoded into a new binary and appended.


-----
### [Status](#contents)

The work is being done in steps.

| Step | Status |
|---|---|
| Node (`PackedBtreeNode`): encoded format, encode/decode, point operations | Done |
| Tree (`PackedBtree`): traversal, point operations, dirty nodes, and commit | Done |
| Node split | Done |
| Store (`PackedBtreeStore`): file layout, commit marker, and open | Done |
| Iterator (`PackedBtree::Iterator`, `PackedBtreeStore::Iterator`): key order, on a snapshot of the last commit | Done |
| Sequence number tree (`SEQ_TREE`): updated at commit | Done |
| Iterator by sequence number | Done |
| Builder (`PackedBtreeBuilder`): bottom-up build from sorted records | Done |
| Integration with table files | Not started |


-----
### [Node](#contents)

A node is a sorted list of key-meta-value tuples, implemented by `PackedBtreeNode`. Each tuple also has a sequence number.

#### [Encoded format](#contents)

All integers are encoded in big endian.

| Field | Size | Description |
|---|---|---|
| Magic number | 4 bytes | ASCII `PACK` (`0x50 0x41 0x43 0x4b`). |
| CRC32 | 4 bytes | `crc32_8()` of the entire node, excluding the magic number and CRC32 itself (i.e., from offset 8 to the end of the node). |
| Format version | 1 byte | Currently `0`. |
| Height | 1 byte | Height of the node in the tree. `1` is the bottom-most, and also the default. `0` is invalid. |
| Flags | 4 bytes | See [Flags](#flags). |
| Node length | 4 bytes | Size of the entire node in bytes, including the header. |
| Number of keys (`N`) | 2 bytes | |
| Common prefix length (`P`) | UVar | Length of the longest common prefix of all keys in the node. |
| Common prefix | `P` bytes | Omitted if `P` is 0. |
| Key offsets | 2 bytes × `N`, or 4 bytes × `N` if `LARGE_NODE` | Offset of each tuple from the beginning of the node, in key order. |
| Tuples | | `N` key-meta-value tuples, sorted by key. |

The header (magic number through number of keys) is fixed 20 bytes (`HEADER_SIZE`). The common prefix comes right after the header, so that the header stays fixed-size.

Since the node length is in the header, a node is self-describing: a binary given to `decode()` can be bigger than the node (e.g., a speculative read of a fixed size, or nodes stored back-to-back), and only the node length is used.

Each tuple (key length and key exclude the common prefix):

| Field | Size |
|---|---|
| Key length | 2 bytes |
| Meta length | 2 bytes |
| Value length | UVar |
| Sequence number | UVar |
| Key | key length |
| Meta | meta length |
| Value | value length |

UVar is a 1-byte length `L` followed by `L` bytes of the value in big endian, without leading zero bytes.

```
0x0    -> 0x00
0x1    -> 0x01 0x01
0x123  -> 0x02 0x01 0x23
```

Example: a node with three keys, `ka` (sequence number 1, meta `m`, value `v`), `kb` (sequence number 0, empty meta and value), and `kc` (sequence number `0x12345`, empty meta, `0x123`-byte value). The common prefix is `k`.

```
50 41 43 4b                    magic "PACK"
xx xx xx xx                    CRC32
00                             version
01                             height
00 00 00 00                    flags
00 00 01 5e                    node length: 350
00 03                          number of keys
01 01  6b                      common prefix: len 1, "k"
00 1d  00 28  00 2f            key offsets: 29, 40, 47
00 01  00 01  01 01  01 01  61 6d 76
                               "ka": key len 1, meta len 1, value len 1, seq num 1,
                                     "a" "m" "v"
00 01  00 00  00  00  62       "kb": key len 1, meta len 0, value len 0, seq num 0,
                                     "b"
00 01  00 00  02 01 23  03 01 23 45  63 ...
                               "kc": key len 1, meta len 0, value len 0x123,
                                     seq num 0x12345, "c" + value
```

Since keys are sorted, the common prefix is computed from the first and last keys only. If a node has a single key, the entire key becomes the common prefix and its tuple has an empty key. An empty node has an empty common prefix (`00`).

Since tuples are located through the key offset array, the format itself does not require tuples to be stored in key order, or contiguously. The encoder writes them contiguously in key order.

#### [Flags](#contents)

Flags are a 4-byte big-endian integer.

| Bit | Name | Description |
|---|---|---|
| `0x00000001` | `LARGE_NODE` | Key offsets are 4 bytes instead of 2 bytes. |

Undefined bits are written as zero, and ignored by the decoder.

The encoder sets `LARGE_NODE` only if the node does not fit in `MAX_SMALL_NODE_SIZE` (64 KB) with 2-byte key offsets. Once the node becomes small enough again, it goes back to 2-byte key offsets at the next encode.

#### [Limits](#contents)

| Constant | Value | Reason |
|---|---|---|
| `MAX_SMALL_NODE_SIZE` | 65,536 bytes | Addressable by 2-byte key offsets. |
| `MAX_NODE_SIZE` | `UINT32_MAX` bytes | Addressable by 4-byte key offsets (`LARGE_NODE`). |
| `MAX_NUM_KEYS` | 65,535 | 2-byte number of keys. |
| `MAX_KEY_SIZE` | 65,535 bytes | 2-byte key length. |
| `MAX_META_SIZE` | 65,535 bytes | 2-byte meta length. |

Value size is bounded only by the node size. Sequence number can be any 64-bit unsigned integer.

How full a node should be before it is split is a decision for the tree layer, not the node.

#### [In-memory model](#contents)

`PackedBtreeNode` keeps the following:

* **Binary**: the last encoded or decoded binary, as-is. It is never modified in place.
* **Height**: set by `setHeight()` or `decode()`, and written by `encode()`.
* **Dirty map**: keys modified after the last encode or decode, in a `std::map` sorted by key. Each entry holds its sequence number, meta, and value, or is a tombstone. Keys in the dirty map are full keys, since the common prefix of the next binary is not known until `encode()`.

Modifications (insert, update, remove) only touch the dirty map. A lookup for the writer checks the dirty map first, and then binary-searches the binary through its key offset array. For the binary, a key not starting with its common prefix is not found without a search; otherwise the rest of the key is compared with the keys in tuples. `encode()` merges both into a new binary, which replaces the current binary, and clears the dirty map.

Since the tree is append-only, the binary is the last committed version of the node, and the dirty map has uncommitted modifications that only the writer should see (MVCC). Hence lookups are separated into two kinds:

* **For readers** (`get()`, `getFloor()`, `getFirst()`): the binary only. The dirty map, including tombstones, is ignored.
* **For the writer** (`getLatest()`, `getFloorLatest()`, `getFirstLatest()`): the dirty map on top of the binary. `getFloorLatest()` and `getFirstLatest()` find a candidate from each of the binary and the dirty map, skipping tombstones, and take the bigger (or smaller) one. If both have the same key, the one in the dirty map wins.

Tombstones are needed only for keys that exist in the binary. Removing a key that exists only in the dirty map simply erases it from the dirty map.

`split()` merges the binary and dirty map, inserts the latter half into the right node, and then removes them from this node. Hence keys moved from the binary become tombstones, and this node keeps its binary until the next `encode()`.

##### [Size estimation](#contents)

To decide a split at every modification, the node estimates its encoded size without merging the binary and dirty map. It keeps the following statistics of the dirty map, updated by each modification and reset by `encode()` and `decode()`:

* the number of entries replacing (updating or removing) a key in the binary, and the sum of the sizes of the replaced tuples in the binary,
* the number of entries that are not tombstones, and the sum of their tuple sizes with full keys, and
* the estimated common prefix: the common prefix of the binary, shrunk by every inserted key (for an empty binary, the first inserted key).

Then the estimated size is the header, the estimated common prefix, the key offsets, the tuples in the binary that are not replaced (each of whose keys gets longer if the common prefix shrinks), and the tuples in the dirty map (whose keys exclude the estimated common prefix). If it exceeds `MAX_SMALL_NODE_SIZE`, 4-byte key offsets are counted.

The estimated common prefix never gets longer before the next encode, while the actual common prefix can get longer by removing the first or last key. Hence the estimation is exact if the common prefix does not get longer, and an overestimation otherwise. The only exception is a node with a single key, where the longer common prefix length may take one more byte.

`PackedBtreeNode` is not thread-safe.

#### [APIs](#contents)

All APIs return `PackedBtreeStatus` ([packed_btree_status.h](../src/packed_btree_status.h)).

| API | Description |
|---|---|
| `encode(encoded_out)` | Merge the binary and dirty map into a new binary. `encoded_out` refers to the new binary owned by the node, valid until the next `encode()` or `decode()`. Returns `NODE_SIZE_EXCEEDED` without changing anything if the result exceeds `MAX_NODE_SIZE` or `MAX_NUM_KEYS`. |
| `decode(encoded)` | Verify the given binary (see [Decode](#decode)) and keep a copy of the node as-is. The binary can be bigger than the node; bytes after the node length are ignored. The dirty map is cleared. Nothing is changed if verification fails. |
| `insert(key, seq_num, meta, value)` | Insert a new key. Returns `KEY_ALREADY_EXISTS` if the key exists. |
| `update(key, seq_num, meta*, value*)` | Update an existing key. The sequence number is always replaced. For meta and value, `nullptr` keeps the current one; both being `nullptr` updates the sequence number only. Returns `KEY_NOT_FOUND` if the key does not exist. |
| `remove(key)` | Remove an existing key. Returns `KEY_NOT_FOUND` if the key does not exist. |
| `get(key, seq_num_out*, meta_out*, value_out*)` | Find a key in the binary only, for readers. Returned meta and value refer to the memory owned by the node (zero-copy), valid until the next non-const call. Any output can be `nullptr`. |
| `getFloor(key, key_out*, seq_num_out*, meta_out*, value_out*)` | Find the largest key equal to or smaller than the given key, in the binary only, for readers. `key_out` is a copy, since a key in the binary is split into the common prefix and the rest. Other outputs are the same as `get()`. Returns `KEY_NOT_FOUND` if there is no such key. |
| `getFirst(key_out*, seq_num_out*, meta_out*, value_out*)` | Find the smallest key in the binary only, for readers. Outputs are the same as `getFloor()`. Returns `KEY_NOT_FOUND` if there is no key. |
| `getLatest()`, `getFloorLatest()`, `getFirstLatest()` | Same as above, but including the dirty map, for the writer. |
| `getNumBinaryKeys()` | Number of keys in the binary only, for readers. |
| `lowerBound(key)`, `upperBound(key)` | Index of the first key in the binary that is equal to or bigger than (`lowerBound()`), or bigger than (`upperBound()`) the given key, for readers. `getNumBinaryKeys()` if there is no such key. |
| `getAt(idx, key_out*, seq_num_out*, meta_out*, value_out*)` | Read the key at the given index of the binary, for readers. Outputs are the same as `getFloor()`. Returns `INVALID_PARAMETERS` if the index is out of range. |
| `getBinary()` | The last encoded or decoded binary, owned by the node. Empty if never encoded or decoded. |
| `getNodeLength(encoded, length_out)` | Static. Read the node length from the header of the given binary, without verifying the rest. The binary needs only `HEADER_SIZE` bytes, so that the caller can know how much to read for the entire node. Returns `INVALID_MAGIC`, or `CORRUPTED_NODE` if the binary or node length is smaller than `HEADER_SIZE`. |
| `getNumKeys()` | Number of keys, including the dirty map. Exact. |
| `getEstimatedSize()` | Estimated size of the node when it is encoded, without encoding it. See [Size estimation](#size-estimation). |
| `split(right_out, middle_key_out)` | Move the key at index `getNumKeys() / 2` (the middle key) and all keys bigger than that to `right_out`, which gets the same height. Returns `INVALID_PARAMETERS` if the node has less than 2 keys, or `right_out` is not empty. |
| `getHeight()` | Height of the node. `1` (`DEFAULT_HEIGHT`) for a new node, or the height of the last decoded binary. |
| `setHeight(height)` | Set the height, written at the next `encode()`. Returns `INVALID_PARAMETERS` if it is 0. |

Status codes:

| Status | Meaning |
|---|---|
| `OK` | Succeeded. |
| `INVALID_PARAMETERS` | Key or meta is too long, height is 0, or `split()` on a node of less than 2 keys or to a non-empty node. |
| `KEY_NOT_FOUND` | The key does not exist. |
| `KEY_ALREADY_EXISTS` | `insert()` on an existing key. |
| `INVALID_MAGIC` | The magic number is not `PACK`. |
| `CHECKSUM_ERROR` | CRC32 mismatch. |
| `UNSUPPORTED_VERSION` | Unknown format version. |
| `CORRUPTED_NODE` | Too small for the header, invalid node length, height is 0, or the common prefix or key offset array does not fit in the node. |
| `NODE_SIZE_EXCEEDED` | The encoded node would exceed `MAX_NODE_SIZE` or `MAX_NUM_KEYS`. |
| `FILE_IO_ERROR` | (Store) A Jungle `FileOps` call failed. |
| `NOT_OPENED` | (Store) The store is not opened. |
| `ALREADY_OPENED` | (Store) `open()` on an opened store. |
| `MARKER_NOT_FOUND` | (Store) The file is not empty, but has no marker. |
| `CORRUPTED_MARKER` | (Store) The marker has a valid CRC, but no tree or more than `MAX_NUM_TREES`. |
| `INVALID_SEQNUM` | (Store) The given sequence number is not bigger than the last one, or no more sequence numbers can be assigned. |
| `OUT_OF_RANGE` | (Iterator) No more key to move to, or no key in the range. |
| `NOT_INITIALIZED` | (Iterator) The iterator is not initialized. |
| `NO_SEQ_TREE` | (Store) The store does not have the sequence number tree, for lookups by sequence number. |
| `ALREADY_COMMITTED` | (Builder) `set()` after `commit()` has been called. |

#### [Encode](#contents)

1. Merge the binary and dirty map in key order. If a key exists in both, the one in the dirty map wins, and tombstones drop the key.
2. Check `MAX_NUM_KEYS`, and compute the new common prefix from the first and last keys of the merged list. Keys from the binary are handled as the old common prefix + the key in the tuple, so the new common prefix can be shorter or longer than the old one.
3. Compute the total size of the tuples, whose keys exclude the new common prefix.
4. Decide the key offset size: 2 bytes if the node fits in `MAX_SMALL_NODE_SIZE`, otherwise 4 bytes with `LARGE_NODE`. Check `MAX_NODE_SIZE`.
5. Allocate the exact size, and write the header, common prefix, key offsets, and tuples sequentially.
6. Compute CRC32 and fill it into the header.
7. Replace the binary with the new one, and clear the dirty map.

The merged list refers to the memory of the old binary and dirty map, so they are replaced only after the new binary is fully built. If any check fails, the node is not changed.

#### [Decode](#contents)

To keep decoding cheap, `decode()` checks only:

* the binary is at least `HEADER_SIZE`,
* the magic number,
* the node length is at least `HEADER_SIZE`, and not bigger than the binary,
* CRC32, within the node length,
* the format version,
* the height is not 0, and
* whether the common prefix and key offset array fit in the node, so that reading the common prefix and any key offset is always safe.

Individual key offsets, tuple bounds, and key order are *not* verified at decode time, since that would cost a full scan of the node. With a matching CRC32, a malformed node can only come from a buggy encoder. Each tuple is still bounds-checked when it is actually read (by binary search in `get()`, or by `encode()`), so a malformed node never causes out-of-bounds memory access. Such a malformed tuple triggers an assertion in debug builds.

#### [Key ordering](#contents)

Keys are compared in lexicographical order of bytes (`SizedBuf::cmp`, i.e., `memcmp` and then length). The dirty map uses `std::string` ordering, which is the same. Custom key comparators are not supported yet.

Empty key is a valid key, and is the smallest key.


-----
### [Tree](#contents)

`PackedBtree` is a tree of `PackedBtreeNode`s.

#### [Structure](#contents)

* **Terminal node** (height 1) has records: key, sequence number, meta, and value.
* **Non-terminal node** (height > 1) has its children. Each tuple is:

  | Field | Content |
  |---|---|
  | Key | Separator key: equal to or smaller than all keys of the child. It is the smallest key of the child when the child is added, and lowered by inserting a smaller key. Removing keys does not change it. |
  | Sequence number | `0` |
  | Meta | Empty |
  | Value | Offset of the child in the file, in big endian without leading zero bytes (same as the UVar body). Offset `0` is an empty value. At most 8 bytes. |

  The value length of the tuple already tells the length, so the offset does not need its own length byte.

A key goes to the child whose separator key is the largest one equal to or smaller than the key (`getFloor()`, or `getFloorLatest()` for the writer). If the key is smaller than all separator keys, it goes to the first child (`getFirst()`, or `getFirstLatest()` for the writer). The latter happens only for a key smaller than all keys in the tree, since every separator key is equal to or smaller than all keys of its child.

When `insert()` puts such a key into the first child, it replaces the separator key of the first child with the new key, at every level of the path where the key is smaller than the separator key. The entry is removed and re-inserted with the new key and the same offset, and the dirty child is re-keyed accordingly.

The height of a child should be exactly the height of its parent - 1; otherwise `CORRUPTED_NODE` is returned. This also guarantees that a traversal always ends, even with a corrupted offset. A non-terminal node without any children, or a child offset longer than 8 bytes, is also `CORRUPTED_NODE`.

The tree keeps a header in memory, which has the offset of the root node of the last commit (`INVALID_OFFSET` if never committed). Persisting it is up to the caller.


#### [File operations](#contents)

The tree reads and appends nodes through an abstract class, `PackedBtreeFileOps`:

| API | Description |
|---|---|
| `read(offset, node_out)` | Read the node at the given offset, and decode it into `node_out`. |
| `append(encoded, offset_out)` | Append the given encoded node, and return the offset where it starts. |

`append()` takes the encoded binary rather than the node, so that encoding (and its failure such as `NODE_SIZE_EXCEEDED`) stays in the tree, and the file operations do only I/O. Since a node is self-describing with its node length, `read()` can read a speculative size and pass it to `decode()` as-is.

#### [Options](#contents)

`PackedBtree` takes `PackedBtreeOptions`:

| Option | Default | Description |
|---|---|---|
| `fileOps` | `nullptr` | `PackedBtreeFileOps` to read and append nodes. Not owned, should outlive the tree. |
| `maxTerminalNodeSize` | 4096 | A terminal node is split if its estimated size exceeds this. |
| `maxNonTerminalNodeSize` | 4096 | A non-terminal node is split if its estimated size exceeds this. |

#### [In-memory nodes](#contents)

The tree keeps two roots in memory:

* **Root of the writer**: modified by insert, update, and remove, and may have uncommitted changes. It is replaced when the root is split.
* **Committed root**: the root of the last commit, for readers. It is never modified, but replaced at each commit (decoded from the binary of the new root) and at `open()`. It does not exist if never committed.

Readers (`get()`) start from the committed root, and read its children from the file by the offsets in the committed nodes, with the lookups for readers. They never use the nodes of the writer in memory, whose binaries may not be the committed ones: e.g., after a failed commit, some of them may have been encoded and appended, but not committed yet. Hence readers always see the last commit only. A node read for a reader is freed when the lookup returns.

For the writer:

* When an insert, update, or remove succeeds, the terminal node and all nodes on the path from the root are kept in memory as *dirty* nodes. Each in-memory node has a map of its dirty children, keyed by their separator keys. A traversal checks this map first, so a dirty node is never read from the file again until the next commit.
* If the operation fails (e.g., `KEY_NOT_FOUND`), the nodes read for it are not kept.

#### [Tree APIs](#contents)

| API | Description |
|---|---|
| `PackedBtree(options)` | Create an empty tree, which has an empty root node (height 1) in memory. It is appended at the first `commit()`. |
| `open(root_offset)` | Read the root node at the given offset, and discard all uncommitted changes. If reading fails, nothing is changed. |
| `getHeader()` | The header, which has the root offset of the last commit. |
| `getHeight()` | The height of the root node. |
| `insert()`, `update()`, `remove()` | Same as the node APIs, on the terminal node of the key. `insert()` and `update()` then split nodes if needed (see [Split](#split)). `remove()` optionally returns the sequence number of the removed key (`prev_seq_num_out`). |
| `upsert(key, seq_num, meta, value, modified_out*, prev_seq_num_out*)` | Insert the key if it does not exist, or update it (both meta and value) otherwise, with a single traversal. Then split nodes if needed. Same as `insert()` or `update()` otherwise, including lowering separator keys for a new key. If the key has been modified, `modified_out` is set to true even if it fails after that (e.g., by split), and `prev_seq_num_out` is set to the sequence number of the key before that (`0` if it did not exist). |
| `get(key, seq_num_out*, meta_out*, value_out*)` | For readers. Find the key in the last commit, without uncommitted changes. Returns `KEY_NOT_FOUND` if never committed. Meta and value are copied into newly allocated `SizedBuf`s, since the node is freed on return. The caller should free them (`SizedBuf::free()` or `SizedBuf::Holder`). |
| `commit(new_records_out*, after_seq_num)` | See [Commit](#commit). |

Errors from `PackedBtreeFileOps` are returned as they are. `PackedBtree` is not thread-safe.

#### [Split](#contents)

After a successful insert, update, or upsert, starting from the terminal node and going up to the root, each node on the path is split if:

* its estimated size (`getEstimatedSize()`) exceeds the max node size of its kind, and
* it has at least 2 keys.

Otherwise, the loop stops there. Update is included since a bigger meta or value can also make the node exceed the max size. Remove only makes the node smaller.

To split a node:

1. `split()` the node into a new right node. The middle key is the first key of the right node.
2. Dirty children of the node whose separator keys are equal to or bigger than the middle key move to the right node, along with their entries.
3. If the node is the root, a new root of height + 1 is created on top of them, with two entries: the first key of the old root, and the middle key. The loop ends here, so the tree grows by at most 1 level per operation. If the root is already of height 255, it is not split.
4. Otherwise, an entry of the middle key is added to the parent, and the right node becomes a dirty child of the parent. Then the parent is checked in the next iteration, so splits can cascade up to the root.

All nodes involved are already in memory as dirty nodes, and a new node exists only in memory until the next commit. Entries for new nodes get a placeholder offset of 8 bytes (`INVALID_OFFSET`), which is replaced with the actual offset at commit. It is the longest possible offset, so that the size of a non-terminal node is not underestimated.

Since the separator key of a node is equal to or smaller than its first key, and the middle key is bigger than the first key, the middle key is always bigger than the separator key of the node, and smaller than the next separator key in the parent. Hence the new entry goes right after the entry of the split node.

Each node is split only once per operation, so a half can still exceed the max size if records are big (e.g., two records, each of which is bigger than the max size). A non-terminal node can also slightly exceed the max size at commit, as the offsets of its existing children can get longer.

Nodes are never merged or rebalanced. Since the tree is append-only, compaction, which rewrites the tree, has that effect.

#### [Commit](#contents)

`commit()` does nothing if nothing has been modified since the last commit or open. Otherwise, starting from the root:

1. Commit each dirty child recursively, and update the child's entry in this node with the new offset (sequence number `0`, meta kept).
2. Encode this node and append it.
3. After the root is appended, set its offset in the header, replace the committed root with the new root so that readers see it, and free all in-memory nodes except for the root of the writer.

Since it is copy-on-write, unmodified subtrees are shared with the previous root, and the previous root still sees the old data.

If any step fails, the header is not changed and all in-memory nodes are kept, so that no change is lost and `commit()` can be retried. Nodes appended before the failure are left unreferenced, and children already appended are appended again at the retry.

If `new_records_out` is given, `commit()` also returns the location (`RecordLocation`: sequence number, offset of the terminal node, and index in the node) of each record whose sequence number is bigger than `after_seq_num`, among the terminal nodes appended. They are collected after each terminal node is appended, and returned only if the commit succeeds. Since the retry appends all dirty nodes again, it collects them again at their new locations.

#### [Iterator](#contents)

`PackedBtree::Iterator` iterates the keys of a tree in key order. It has the same API and behavior as `TableFile::Iterator` by key, except for the parameters: it takes a `PackedBtree` instead of a `DB` and `TableFile`, and returns key, sequence number, meta, and value instead of a `Record`.

A tree only knows its keys, so the tree iterator has only `init()` and `seek()` by key. Iteration by sequence number (`initSN()` and `seekSN()`) belongs to [`PackedBtreeStore::Iterator`](#store-iterator), which uses the [sequence number tree](#sequence-number-tree), whose keys are sequence numbers.

It is a snapshot of the last commit at `init()`:

* At `init()`, it takes the committed root of the tree, which is shared (`std::shared_ptr`) rather than copied. A later commit or `open()` replaces the committed root of the tree, but the iterator keeps the old one.
* Other nodes are read from the file through `PackedBtreeFileOps`, by the offsets in the committed nodes. Since the tree is append-only, they are never overwritten.
* Uncommitted changes, i.e., the dirty nodes of the writer in memory, are never seen.
* If the tree has never been committed, the iterator has no key.

The iterator keeps the path from the root to the terminal node of the cursor, with the index in each node, so that `next()` and `prev()` read a node only when the cursor moves to another terminal node. It uses the index-based lookups for readers of `PackedBtreeNode` (`getNumBinaryKeys()`, `lowerBound()`, `upperBound()`, and `getAt()`). Since nodes are never merged, a terminal node can be empty after its keys are removed; such nodes are skipped.

The tree should outlive the iterator. `PackedBtree::Iterator` is not thread-safe. For a store, use [`PackedBtreeStore::Iterator`](#store-iterator), which wraps it.

| API | Description |
|---|---|
| `init(tree, start_key, end_key)` | Iterate the keys in [`start_key`, `end_key`] (both inclusive) of the last commit, and place the cursor at the first key. Empty `start_key` or `end_key` means no bound. If reading a node fails, the error is returned and the iterator is not initialized. |
| `get(key_out*, seq_num_out*, meta_out*, value_out*)` | The key at the cursor. Key, meta, and value are newly allocated, same as `PackedBtree::get()`. Any output can be `nullptr`. Returns `KEY_NOT_FOUND` if there is no key in the range. |
| `getMeta(key_out*, seq_num_out*, meta_out*, value_size_out*)` | Same as `get()`, but returns the value size instead of the value. Unlike `TableFile::Iterator`, there is no offset output, since a record does not have its own offset. |
| `next()`, `prev()` | Move the cursor to the next or previous key. Returns `OUT_OF_RANGE` if there is no more key in the range, and the cursor stays where it was. |
| `seek(key, opt)` | `GREATER` (default): the smallest key equal to or bigger than `key`, or the last key if there is no such key. `SMALLER`: the largest key equal to or smaller than `key`, or the first key if there is no such key. Empty `key` is the same as `gotoBegin()`. Returns `OUT_OF_RANGE` if there is no key in the range. |
| `gotoBegin()`, `gotoEnd()` | Move the cursor to the first or last key. `OK` even if there is no key in the range. |
| `close()` | Release the snapshot. Also called by the destructor. |

All APIs except `init()` and `close()` return `NOT_INITIALIZED` if the iterator is not initialized. If reading a node fails during a move, the error (from `PackedBtreeFileOps`, or `CORRUPTED_NODE`) is returned, and the cursor stays where it was, so that the move can be retried.

Differences from `TableFile::Iterator`, all of which are corner cases of the ForestDB iterator:

* `seek()` with a key outside the range is clamped to the range. E.g., with keys `b`, `d`, `f`, `h` and range [`c`, `z`], `seek("a", GREATER)` goes to `d`, while the ForestDB iterator goes to `h`, the other end. The same goes for `SMALLER` with a key bigger than the end key.
* `get()` with no key in the range returns `KEY_NOT_FOUND`, while `TableFile::Iterator` returns `ERROR` from ForestDB.
* `next()` and `prev()` with no key in the range return `OUT_OF_RANGE`, while `TableFile::Iterator` hits an assertion in debug builds.


-----
### [Store](#contents)

`PackedBtreeStore` is a file of Packed B+trees.

* A store has up to two trees in a single file (`MAX_NUM_TREES`): the key tree (`KEY_TREE`), and optionally the [sequence number tree](#sequence-number-tree) (`SEQ_TREE`).
* It assigns sequence numbers. See [Sequence numbers](#sequence-numbers).
* It accesses the file through Jungle's `FileOps` ([fileops_base.h](../src/fileops_base.h)), and gives the trees its own `PackedBtreeFileOps` that wraps it.
* At each commit, after all dirty nodes are appended, it appends a *marker* that has the last sequence number and the root offsets of all trees. When the file is opened, the trees are opened from the last marker.

`PackedBtreeStore` is not thread-safe.

#### [File layout](#contents)

```
| nodes ... | pad | marker | nodes ... | pad | marker | ... | (incomplete commit) |
                  ^ aligned to 512             ^ aligned to 512
```

* Nodes of all trees are appended back-to-back, without alignment.
* At commit, the marker (`MARKER_SIZE`, 512 bytes) is appended at the next offset aligned to 512 bytes. The gap between the last node and the marker is filled with zero.
* Since the tree is append-only, older nodes and markers are never overwritten, and each marker is a consistent version of all trees.

The store does not use `FileOps::append()`. Instead, it keeps the offset where the next write goes (`endOffset`, the file size at open), and writes there by `pwrite()`. If a write fails after writing a part of the data, the next write (e.g., the retry of the commit) overwrites it, so that the offsets given to the trees are always where the data is.

Nodes are read by `pread()`. Since the node length is not known until the header is read, the store first reads the bigger one of `maxTerminalNodeSize` and `maxNonTerminalNodeSize`, which has the entire node in most cases, and then reads the rest only if the node is bigger than that (`PackedBtreeNode::getNodeLength()`). A node is never read beyond `endOffset`.

#### [Marker](#contents)

All integers are encoded in big endian.

| Field | Size | Description |
|---|---|---|
| Magic number | 4 bytes | ASCII `MARK` (`0x4d 0x41 0x52 0x4b`). |
| CRC32 | 4 bytes | `crc32_8()` of the rest of the marker (from offset 8 to 511), including the reserved bytes. |
| Format version | 1 byte | Currently `0` (`MARKER_FORMAT_VERSION`). |
| Last sequence number | 8 bytes | The last sequence number assigned by `set()`. `0` if never assigned. |
| Number of trees (`T`) | 1 byte | `2` with the sequence number tree, or `1` without it. |
| Root offsets | 8 bytes × `T` | Offset of the root node of each tree, in the order of `TreeId` (`KEY_TREE` first). |
| Reserved | The rest | Written as zero, and ignored by the decoder. |

Fixed-size fields come before the root offsets, so that their positions do not depend on the number of trees. The reserved bytes (478 bytes with two trees, 486 bytes with one) are for attributes to be added later. A new attribute that older versions can ignore goes there without changing the format version; otherwise, the format version is increased.

A marker is verified as follows:

* Magic number and CRC32. If either does not match, it is not a marker.
* Format version. An unknown version is `UNSUPPORTED_VERSION`.
* Number of trees. It should be from `1` to `MAX_NUM_TREES`; otherwise `CORRUPTED_MARKER`.

#### [Store options](#contents)

`PackedBtreeStore` takes `PackedBtreeStoreOptions`:

| Option | Default | Description |
|---|---|---|
| `fileOps` | `nullptr` | Jungle `FileOps` to access the file. Not owned, should outlive the store. |
| `treeOptions` | `PackedBtreeOptions()` | Options of each tree. Its `fileOps` is ignored, as the store gives its own. |
| `useSeqTree` | `true` | Maintain the [sequence number tree](#sequence-number-tree). Applied only to a new file. An existing file follows the number of trees in its last marker: the sequence number tree is turned on if the marker has two trees, and off if it has only the key tree, regardless of this option. |

#### [Store APIs](#contents)

| API | Description |
|---|---|
| `PackedBtreeStore(options)` | Create a store, not opened yet. |
| `open(path)` | Open the file, creating it if it does not exist. See [Open](#open). Returns `ALREADY_OPENED` if already opened. If it fails, the store is not opened. |
| `close()` | Close the file. Uncommitted changes are discarded. Also called by the destructor. |
| `set(key, meta, value, seq_num_out*)` | `PackedBtree::upsert()` on the key tree, with the next sequence number (the last one + 1), returned through `seq_num_out` if given. Returns `INVALID_SEQNUM` if the last one is `UINT64_MAX`. The sequence number tree is not modified. |
| `set(key, seq_num, meta, value)` | Same, but with the given sequence number. Returns `INVALID_SEQNUM` if it is equal to or smaller than the last one. |
| `del(key)` | `PackedBtree::remove()` on the key tree. Returns `KEY_NOT_FOUND` if the key does not exist. The sequence number tree is not modified. |
| `get(key, seq_num_out*, meta_out*, value_out*)` | `PackedBtree::get()` on the key tree: finds the key in the last commit, and meta and value are newly allocated. |
| `getSN(seq_num, key_out*, meta_out*, value_out*)` | Find the record of the given sequence number in the last commit of the sequence number tree. See [Sequence number tree](#sequence-number-tree). Key, meta, and value are newly allocated. Returns `NO_SEQ_TREE` if the store does not have the sequence number tree, or `KEY_NOT_FOUND` if the sequence number does not exist. |
| `commit()` | See [Store commit](#store-commit). |
| `getLastMarkerOffset()` | Offset of the last marker, written by `commit()` or found by `open()`. `INVALID_OFFSET` if there is no marker yet. |
| `getLastSeqNum()` | The last sequence number assigned by `set()`, including uncommitted ones. `0` if never assigned. |
| `hasSeqTree()` | True if the opened file has the sequence number tree. |

All APIs except `open()` return `NOT_OPENED` if the store is not opened. Errors from `FileOps` are returned as `FILE_IO_ERROR`.

#### [Sequence numbers](#contents)

The store keeps a counter, the last sequence number assigned by `set()`:

* Without a sequence number, `set()` assigns the last one + 1. The first one is `1`.
* With a sequence number, it should be bigger than the last one, and then it becomes the last one. Gaps are allowed. Otherwise, `INVALID_SEQNUM` is returned. Hence `0` is never valid.
* The counter is updated only if `set()` modifies the key tree. It can happen even if `set()` fails after the modification (e.g., by split), as the record has the sequence number.
* `del()` does not take a sequence number.

The counter is saved in the marker at each commit, and restored from the last marker at `open()` (`0` for a new file). Hence sequence numbers assigned after the last commit are lost along with the uncommitted changes, and are assigned again.

#### [Sequence number tree](#contents)

The sequence number tree has the location of the record of each sequence number in the key tree. It is optional (`useSeqTree`); without it, the store has the key tree only, and the steps for it at commit are skipped. Each tuple of the tree is:

| Field | Content |
|---|---|
| Key | Sequence number in UVar. Since the length byte comes first, keys are in the order of sequence numbers. |
| Sequence number | `0` |
| Meta | Empty |
| Value | Offset of the terminal node of the key tree in UVar, followed by the index of the record in the node in UVar. |

Only the key tree is modified by `set()` and `del()`, and the sequence number tree is updated at commit. Since the file is append-only, a record stays where it was until it is overwritten or removed, even if its terminal node is rewritten or split by other keys. Hence only the following are updated:

* **New records**: the records whose sequence numbers are bigger than the last sequence number at the last commit of the key tree (`keyCommittedSeqNum`). Their locations are returned by the commit of the key tree.
* **Overwritten or removed records**: `set()` and `del()` get the previous sequence number of the key from the key tree. If it is equal to or smaller than `keyCommittedSeqNum`, the record has been committed to the key tree, so its sequence number is removed. Otherwise, it has never been in the sequence number tree.

The changes are kept in memory (`pendingSeqChanges`, by sequence number: the value to set, or removal) until the sequence number tree is committed. Applying them more than once has the same result, so that they are applied again if the commit fails at any step. Removing a sequence number that does not exist is ignored: e.g., a record committed to the key tree and then overwritten before the sequence number tree is committed.

Old nodes referred to only by the sequence number tree are reclaimed by compaction, which rewrites both trees.

Lookups by sequence number (`getSN()` and the [store iterator](#store-iterator) by `initSN()`) find the sequence number in the sequence number tree, read the terminal node of the key tree at the offset, and take the record at the index. `CORRUPTED_NODE` is returned if the value cannot be decoded, the node is not a terminal node, or the record at the index does not exist or has a different sequence number.

They see the last commit of the sequence number tree, which can be older than that of the key tree if a commit fails after step 1 of [Store commit](#store-commit): e.g., a record overwritten by the failed commit is still found by its old sequence number, with its old meta and value, and the new one is not found yet. The old record can still be read, as it stays where it was in the append-only file.

#### [Store commit](#contents)

1. Commit the key tree (see [Commit](#commit)), and add the locations of the new records to the pending changes.
2. If the store has the sequence number tree, apply the pending changes to it, and commit it. Then clear the pending changes.
3. If the last sequence number and the root offsets of all trees are the same as the last marker, stop here: nothing has been modified.
4. `fsync()`, so that the nodes are durable before the marker pointing to them.
5. Write the zero padding and the marker at once.
6. `fsync()`, so that the commit is durable.

If any step fails, the commit can be retried:

* The trees keep their uncommitted changes if their commits fail. Otherwise, they have already been committed, and the retry writes only the marker, since it is different from the last marker.
* The pending changes are kept until the sequence number tree is committed, so that the retry applies them again, even if the key tree has already been committed.
* If writing the marker fails, nothing after the last marker is used by `open()` (unless the marker itself has been written entirely, and only the `fsync()` after it failed).

Note that `get()` sees a tree as soon as the tree is committed in step 1, even if a later step fails.

#### [Open](#contents)

1. Open the file. If it is empty, start with empty trees, including the sequence number tree only if `useSeqTree` is set; each tree has an empty root node, appended at the first commit.
2. Otherwise, find the last marker: from the last offset aligned to 512 bytes where an entire marker fits, check each aligned offset backward, until a marker is found. The file is read in chunks of 64 KB for the scan.
3. Open each tree from its root offset in the marker, and restore the last sequence number. The number of trees in the marker decides whether the store has the sequence number tree, regardless of `useSeqTree`.

Anything after the last marker, e.g., an incomplete commit, is ignored and left as it is. New data is appended after it, so that the last marker stays as it is until the next commit.

* If no marker is found in a non-empty file, `MARKER_NOT_FOUND` is returned. E.g., a crash before the first commit completes.
* If the last marker is a marker with an unknown format version or an invalid number of trees, an error is returned, rather than falling back to an older marker, which would silently roll back the data.

#### [Store iterator](#contents)

`PackedBtreeStore::Iterator` is the iterator of the store, which corresponds to `TableFile::Iterator`. It has the APIs of [`PackedBtree::Iterator`](#iterator), with `init()` taking a `PackedBtreeStore`, plus `initSN()` and `seekSN()` for iteration by sequence number:

| API | Description |
|---|---|
| `init(store, start_key, end_key)` | `PackedBtree::Iterator::init()` on the key tree. Returns `NOT_OPENED` if the store is not opened. |
| `initSN(store, min_seq, max_seq)` | `PackedBtree::Iterator::init()` on the sequence number tree, with the sequence numbers in [`min_seq`, `max_seq`] (both inclusive) as the range. Returns `NOT_OPENED` if the store is not opened, or `NO_SEQ_TREE` if it does not have the sequence number tree. |
| `seekSN(seqnum, opt)` | `PackedBtree::Iterator::seek()` on the sequence number tree. Returns `INVALID_PARAMETERS` if initialized by `init()`. |
| `seek(key, opt)` | Returns `INVALID_PARAMETERS` if initialized by `initSN()`. Otherwise, same as `PackedBtree::Iterator`. |
| `get()`, `getMeta()` | By `initSN()`, the record of the sequence number at the cursor, found as in [Sequence number tree](#sequence-number-tree). The terminal node of the key tree is kept, so that it is read only when the record is in another node than the previous one. |
| Others | Same as `PackedBtree::Iterator`. Errors from `FileOps` are returned as `FILE_IO_ERROR`. |

It is a snapshot of the last commit of the tree at `init()` or `initSN()`. Same as `get()` and `getSN()`, it sees each tree as soon as the tree is committed in [Store commit](#store-commit), even if a later step fails.

The store should stay opened while the iterator is used: the iterator should be closed before the store is closed.


-----
### [Builder](#contents)

`PackedBtreeBuilder` builds a [store](#store) file from records sorted by key, bottom-up. Unlike `PackedBtreeStore::set()`, which traverses the tree and splits nodes, it packs records into nodes in the given order, and never reads a node back. The result is the same [file layout](#file-layout): nodes of the trees, the zero padding, and a single marker at the end, so that `PackedBtreeStore` opens it as it is.

The API is the same as Jungle's `Builder` ([jungle_builder.h](../include/libjungle/jungle_builder.h)): `init()`, `set()`, `commit()`, and `close()`.

`PackedBtreeBuilder` is not thread-safe.

#### [Builder options](#contents)

`PackedBtreeBuilder::init()` takes `PackedBtreeBuilderOptions`:

| Option | Default | Description |
|---|---|---|
| `fileOps` | `nullptr` | Jungle `FileOps` to access the file. Not owned, should outlive the builder. |
| `treeOptions` | `PackedBtreeOptions()` | Max node sizes of the trees. Its `fileOps` is ignored. The file should be opened by `PackedBtreeStore` with the same ones, so that a node is read at once. |
| `useSeqTree` | `true` | Build the [sequence number tree](#sequence-number-tree). The file has two trees in its marker with it, or only the key tree otherwise. |

#### [Builder APIs](#contents)

| API | Description |
|---|---|
| `init(path, options)` | Create the file. An existing file is truncated, since its old markers after the new one would be taken as the last marker. Returns `INVALID_PARAMETERS` if `fileOps` is not given, or `ALREADY_OPENED` if already initialized. If it fails, the builder is not initialized. |
| `set(key, seq_num, meta, value)` | Add a record. See below. If it fails, nothing is added, and it can be retried. |
| `commit()` | See [Builder commit](#builder-commit). |
| `close()` | Close the file. If not committed, the records are discarded and the file has no marker: `PackedBtreeStore::open()` returns `MARKER_NOT_FOUND`, or starts a new store if nothing has been appended yet. Also called by the destructor. |

All APIs except `init()` return `NOT_OPENED` if the builder is not initialized. Errors from `FileOps` are returned as `FILE_IO_ERROR`.

Rules of `set()`:

* **Keys** should be given in increasing order, without duplicates. Otherwise, `INVALID_PARAMETERS` is returned. Empty key is valid as the first key. Key and meta are limited by the node ([Limits](#limits)).
* **Sequence numbers** should be given explicitly.
  * With the sequence number tree, they should be unique, but can be in any order. `0` is `INVALID_SEQNUM`, same as the store. Duplicates are found when they are sorted at commit, and `commit()` returns `INVALID_SEQNUM`.
  * Without it, they are just written to the records, and can be anything, including duplicates and `0`.
  * The biggest one becomes the last sequence number of the store, so that the store assigns bigger ones after that.
* Once `commit()` is called, `set()` returns `ALREADY_COMMITTED`, even if the commit fails.

#### [Packing nodes](#contents)

The builder keeps a single node of each level being built in memory. Each record (or child entry) is inserted into the node, and if the [estimated size](#size-estimation) of the node exceeds the max node size of its kind, the entry is taken out, the node is encoded and appended, and a new node starts with the entry. Hence each node is as full as possible without exceeding the max node size, except:

* A node always takes at least one entry, so that a record bigger than the max node size gets a node of its own.
* A non-terminal node always takes at least two entries, so that each level has fewer nodes than the one below it, and the levels end up with a single root.
* A node has at most `MAX_NUM_KEYS` entries.

Since keys are inserted in order into an empty node, the estimated size is exact.

For each terminal node of the key tree appended, the builder keeps its first key and offset. With the sequence number tree, it also keeps the location of each record (`RecordLocation`: sequence number, offset of the terminal node, and index in the node) in memory until commit. The offsets of the records in the node being built are set when the node is appended.

Non-terminal nodes have the same entries as [Structure](#structure): the first key of each child as the separator key, and its offset. Since nodes are packed in key order, the separator key of each child is exactly its first key.

#### [Builder commit](#contents)

1. Append the last terminal node of the key tree. If the tree is empty, an empty node is appended as the root.
2. Build the non-terminal nodes of the key tree: pack the entries of the nodes of each level into the nodes of the level above, from height 2, until a level has a single node, which is the root.
3. With the sequence number tree, sort the record locations by sequence number, and build the tree in the same way: its terminal nodes with the [same entries as the store](#sequence-number-tree), and then the non-terminal nodes up to the root.
4. `fsync()`, and write the zero padding and the marker at once, with the biggest sequence number and the root offsets.
5. `fsync()`.

If any step fails, `commit()` can be retried, and continues from the failed step:

* A step that has succeeded (each tree, and writing the marker) is not done again.
* Nodes appended by a failed tree are not referenced by anything, so the next write goes back to where the tree started, and overwrites them. Same as the store, a failed write is also overwritten by the next write.

Hence a retried build results in the same file as the one without failure. Duplicate sequence numbers (`INVALID_SEQNUM`) fail every retry.


-----
### [Serialization helpers](#contents)

Encoding and decoding use the existing `RwSerializer` ([internal_helper.h](../src/internal_helper.h)), which got the following APIs for Packed B+tree:

| API | Description |
|---|---|
| `putU24()` / `getU24()` | 3-byte big-endian integer. Not used by the node format at the moment. |
| `putUVar()` / `getUVar()` | UVar, for common prefix length, value length, and sequence number. `getUVar()` returns `INVALID_RECORD` if the length byte is greater than 8. |
| `estUVarSize()` | Encoded size of the given UVar. |

On failure, `getU24()` and `getUVar()` do not move the position.

Keys, metas, and values are not copied out by `RwSerializer::get()`. Instead, the node refers to them directly in its binary, so that `get()` is zero-copy.


-----
### [Source files](#contents)

| File | Description |
|---|---|
| [src/packed_btree_node.h](../src/packed_btree_node.h), [src/packed_btree_node.cc](../src/packed_btree_node.cc) | `PackedBtreeNode`. |
| [src/packed_btree.h](../src/packed_btree.h), [src/packed_btree.cc](../src/packed_btree.cc) | `PackedBtree` and `PackedBtreeFileOps`. |
| [src/packed_btree_iterator.cc](../src/packed_btree_iterator.cc) | `PackedBtree::Iterator` and `PackedBtreeStore::Iterator`. |
| [src/packed_btree_store.h](../src/packed_btree_store.h), [src/packed_btree_store.cc](../src/packed_btree_store.cc) | `PackedBtreeStore`. |
| [src/packed_btree_builder.h](../src/packed_btree_builder.h), [src/packed_btree_builder.cc](../src/packed_btree_builder.cc) | `PackedBtreeBuilder`. |
| [src/packed_btree_status.h](../src/packed_btree_status.h) | `PackedBtreeStatus`. |
| [tests/unit/packed_btree_node_test.cc](../tests/unit/packed_btree_node_test.cc) | Unit tests: byte-level format, basic and random operations against a model, lookups for readers and the writer, floor and first lookups, size estimation (exact without common prefix, and never underestimated), split, common prefix changes, corruption detection, decoding from a bigger buffer, height, node length, small/large node transition, and limits. |
| [tests/unit/packed_btree_test.cc](../tests/unit/packed_btree_test.cc) | Unit tests with an in-memory `PackedBtreeFileOps`: empty tree, single node, a hand-built tree of height 3 (routing, dirty nodes kept in memory, commit cascade, old root snapshot), random operations against a model, readers seeing the last commit only (including after a failed commit), read and append failures at each step, corrupted non-terminal nodes, and split: ascending/descending/random inserts, cascading splits up to the root, split by update, records bigger than the max size, random operations with commit failures, and upsert (insert or update, lowering separator keys). After each commit, the tree is walked through the file to verify heights, that all keys of each child are within its separator key and the next one, node sizes, and all records. |
| [tests/unit/packed_btree_iterator_test.cc](../tests/unit/packed_btree_iterator_test.cc) | Unit tests of `PackedBtree::Iterator` with an in-memory `PackedBtreeFileOps`: uninitialized and empty iterators, all combinations of ranges and seek keys on a single node (including the same results as `TableFile::Iterator`), forward and backward scans, seeks, and random moves against a model on a multi-level tree, empty terminal nodes (including an entire subtree), snapshot isolation from later modifications, commits, and reopen, read failures at each move with the cursor kept, and corrupted nodes. |
| [tests/unit/packed_btree_mem_file_ops.h](../tests/unit/packed_btree_mem_file_ops.h) | In-memory Jungle `FileOps` with fault injection (failed reads, partial writes, and failed `fsync()`), shared by the store and builder tests. |
| [tests/unit/packed_btree_store_test.cc](../tests/unit/packed_btree_store_test.cc) | Unit tests with an in-memory Jungle `FileOps` with fault injection (failed reads, partial writes, and failed `fsync()`): empty store, byte-level marker format, set/del/get, sequence number assignment (automatic and explicit, saved in the marker, lost if uncommitted), a multi-level tree across reopens, nodes bigger than the first read, backward scan over incomplete commits and corrupted markers, markers with an unknown version or a different number of trees, read failures at open and get, write and `fsync()` failures at each step of commit followed by a retry or a crash, random operations with commit failures and crashes, the sequence number tree walked through the file (pointing to the latest record of each key, unchanged records kept at their old locations, and write and read failures at each step of commit followed by modifications and a retry, and the option for new and existing files), the store iterator by key and by sequence number (ranges, seeks, snapshot across commits and reopen, and read failures at init, each move, and each get with the cursor kept), `getSN()` and the iteration by sequence number against a model (including read failures, and entries of the sequence number tree pointing to a wrong record, a non-terminal node, or an out-of-range index, or with a broken value), and a real file with `FileOpsPosix`. |
| [tests/unit/packed_btree_builder_test.cc](../tests/unit/packed_btree_builder_test.cc) | Unit tests with the in-memory Jungle `FileOps`: API states, empty builds, builds of various sizes with and without the sequence number tree (each level walked through the file to verify heights, separator keys, max node sizes, and that each node is packed, and the sequence number tree pointing to each record, then the lookups and iterations of `PackedBtreeStore`), modifications by the store after the build, key order and sequence number rules (including duplicates found at commit), records and keys bigger than the max node size, `MAX_NUM_KEYS`, truncating an existing file, close without commit, write and `fsync()` failures at each step followed by a retry (resulting in the same file) or a crash, and a real file with `FileOpsPosix`. |
