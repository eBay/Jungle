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
* [Serialization helpers](#serialization-helpers)
* [Source files](#source-files)

-----
### [Goals](#contents)

* **Selectable per workload, not a replacement.** ForestDB stays. Users choose either ForestDB or Packed B+tree for table files depending on the workload.
* **Small values.** The main targets are workloads whose values are small, so keys are bigger than values, or whose values are completely empty. Per-record overhead should be minimal in such cases, and the node format is designed for that:
  * Key and meta lengths are fixed 2 bytes, and the value length is a variable-length integer (UVar), which takes just 1 byte for an empty value.
  * Records are packed back-to-back in a node, located through a compact key offset array.
* **Append-only.** Like ForestDB, Packed B+tree is an append-only (copy-on-write) B+tree. A modified node is never overwritten in place; it is encoded into a new binary and appended.


-----
### [Status](#contents)

The work is being done in steps.

| Step | Status |
|---|---|
| Node (`PackedBtreeNode`): encoded format, encode/decode, point operations | Done |
| Tree structure, file layout, and integration with table files | Not started |


-----
### [Node](#contents)

A node is a sorted list of key-meta-value tuples, implemented by `PackedBtreeNode`.

#### [Encoded format](#contents)

All integers are encoded in big endian.

| Field | Size | Description |
|---|---|---|
| Magic number | 4 bytes | ASCII `PACK` (`0x50 0x41 0x43 0x4b`). |
| CRC32 | 4 bytes | `crc32_8()` of the entire node, excluding the magic number and CRC32 itself (i.e., from offset 8 to the end). |
| Format version | 1 byte | Currently `0`. |
| Flags | 3 bytes | See [Flags](#flags). |
| Number of keys (`N`) | 2 bytes | |
| Key offsets | 2 bytes × `N`, or 4 bytes × `N` if `LARGE_NODE` | Offset of each tuple from the beginning of the node, in key order. |
| Tuples | | `N` key-meta-value tuples, sorted by key. |

The header (magic number through number of keys) is 14 bytes (`HEADER_SIZE`).

Each tuple:

| Field | Size |
|---|---|
| Key length | 2 bytes |
| Meta length | 2 bytes |
| Value length | UVar |
| Key | key length |
| Meta | meta length |
| Value | value length |

UVar is the same format as `putUVar()` of nukvcore's `storage_engine_buffer.h`: a 1-byte length `L` followed by `L` bytes of the value in big endian, without leading zero bytes.

```
0x0    -> 0x00
0x1    -> 0x01 0x01
0x123  -> 0x02 0x01 0x23
```

Example: a node with three keys, `a` (meta `m`, value `v`), `b` (empty meta and value), and `c` (empty meta, `0x123`-byte value).

```
50 41 43 4b                    magic "PACK"
xx xx xx xx                    CRC32
00                             version
00 00 00                       flags
00 03                          number of keys
00 14  00 1d  00 23            key offsets: 20, 29, 35
00 01  00 01  01 01  61 6d 76  "a": key len 1, meta len 1, value len 1, "a" "m" "v"
00 01  00 00  00     62        "b": key len 1, meta len 0, value len 0, "b"
00 01  00 00  02 01 23  63 ... "c": key len 1, meta len 0, value len 0x123, "c" + value
```

Since tuples are located through the key offset array, the format itself does not require tuples to be stored in key order, or contiguously. The encoder writes them contiguously in key order.

#### [Flags](#contents)

Flags are a 3-byte big-endian integer.

| Bit | Name | Description |
|---|---|---|
| `0x000001` | `LARGE_NODE` | Key offsets are 4 bytes instead of 2 bytes. |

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

Value size is bounded only by the node size.

How full a node should be before it is split is a decision for the tree layer, not the node.

#### [In-memory model](#contents)

`PackedBtreeNode` keeps two things:

* **Binary**: the last encoded or decoded binary, as-is. It is never modified in place.
* **Dirty map**: keys modified after the last encode or decode, in a `std::map` sorted by key. Each entry holds its meta and value, or is a tombstone.

Modifications (insert, update, remove) only touch the dirty map. A lookup checks the dirty map first, and then binary-searches the binary through its key offset array. `encode()` merges both into a new binary, which replaces the current binary, and clears the dirty map.

Tombstones are needed only for keys that exist in the binary. Removing a key that exists only in the dirty map simply erases it from the dirty map.

`PackedBtreeNode` is not thread-safe.

#### [APIs](#contents)

All APIs return `PackedBtreeStatus` ([packed_btree_status.h](../src/packed_btree_status.h)).

| API | Description |
|---|---|
| `encode(encoded_out)` | Merge the binary and dirty map into a new binary. `encoded_out` refers to the new binary owned by the node, valid until the next `encode()` or `decode()`. Returns `NODE_SIZE_EXCEEDED` without changing anything if the result exceeds `MAX_NODE_SIZE` or `MAX_NUM_KEYS`. |
| `decode(encoded)` | Verify the given binary (see [Decode](#decode)) and keep a copy of it as-is. The dirty map is cleared. Nothing is changed if verification fails. |
| `insert(key, meta, value)` | Insert a new key. Returns `KEY_ALREADY_EXISTS` if the key exists. |
| `update(key, meta*, value*)` | Update meta and/or value of an existing key. `nullptr` keeps the current one; both being `nullptr` is `INVALID_PARAMETERS`. Returns `KEY_NOT_FOUND` if the key does not exist. |
| `remove(key)` | Remove an existing key. Returns `KEY_NOT_FOUND` if the key does not exist. |
| `get(key, meta_out*, value_out*)` | Find a key. Returned meta and value refer to the memory owned by the node (zero-copy), valid until the next non-const call. Either output can be `nullptr`. |

Status codes:

| Status | Meaning |
|---|---|
| `OK` | Succeeded. |
| `INVALID_PARAMETERS` | Key or meta is too long, or `update()` is given nothing to update. |
| `KEY_NOT_FOUND` | The key does not exist. |
| `KEY_ALREADY_EXISTS` | `insert()` on an existing key. |
| `INVALID_MAGIC` | The magic number is not `PACK`. |
| `CHECKSUM_ERROR` | CRC32 mismatch. |
| `UNSUPPORTED_VERSION` | Unknown format version. |
| `CORRUPTED_NODE` | Too small for the header, or the key offset array does not fit in the node. |
| `NODE_SIZE_EXCEEDED` | The encoded node would exceed `MAX_NODE_SIZE` or `MAX_NUM_KEYS`. |

#### [Encode](#contents)

1. Merge the binary and dirty map in key order. If a key exists in both, the one in the dirty map wins, and tombstones drop the key.
2. Compute the total size of the tuples, and check `MAX_NUM_KEYS`.
3. Decide the key offset size: 2 bytes if the node fits in `MAX_SMALL_NODE_SIZE`, otherwise 4 bytes with `LARGE_NODE`. Check `MAX_NODE_SIZE`.
4. Allocate the exact size, and write the header, key offsets, and tuples sequentially.
5. Compute CRC32 and fill it into the header.
6. Replace the binary with the new one, and clear the dirty map.

The merged list refers to the memory of the old binary and dirty map, so they are replaced only after the new binary is fully built. If any check fails, the node is not changed.

#### [Decode](#contents)

To keep decoding cheap, `decode()` checks only:

* the node is at least `HEADER_SIZE`,
* the magic number,
* CRC32,
* the format version, and
* whether the key offset array fits in the node, so that reading any key offset is always safe.

Individual key offsets, tuple bounds, and key order are *not* verified at decode time, since that would cost a full scan of the node. With a matching CRC32, a malformed node can only come from a buggy encoder. Each tuple is still bounds-checked when it is actually read (by binary search in `get()`, or by `encode()`), so a malformed node never causes out-of-bounds memory access. Such a malformed tuple triggers an assertion in debug builds.

#### [Key ordering](#contents)

Keys are compared in lexicographical order of bytes (`SizedBuf::cmp`, i.e., `memcmp` and then length). The dirty map uses `std::string` ordering, which is the same. Custom key comparators are not supported yet.

Empty key is a valid key, and is the smallest key.


-----
### [Serialization helpers](#contents)

Encoding and decoding use the existing `RwSerializer` ([internal_helper.h](../src/internal_helper.h)), which got the following APIs for Packed B+tree:

| API | Description |
|---|---|
| `putU24()` / `getU24()` | 3-byte big-endian integer, for flags. |
| `putUVar()` / `getUVar()` | UVar, for value length. `getUVar()` returns `INVALID_RECORD` if the length byte is greater than 8. |
| `estUVarSize()` | Encoded size of the given UVar. |

On failure, `getU24()` and `getUVar()` do not move the position.

Keys, metas, and values are not copied out by `RwSerializer::get()`. Instead, the node refers to them directly in its binary, so that `get()` is zero-copy.


-----
### [Source files](#contents)

| File | Description |
|---|---|
| [src/packed_btree_node.h](../src/packed_btree_node.h), [src/packed_btree_node.cc](../src/packed_btree_node.cc) | `PackedBtreeNode`. |
| [src/packed_btree_status.h](../src/packed_btree_status.h) | `PackedBtreeStatus`. |
| [tests/unit/packed_btree_node_test.cc](../tests/unit/packed_btree_node_test.cc) | Unit tests: byte-level format, basic and random operations against a model, corruption detection, small/large node transition, and limits. |
