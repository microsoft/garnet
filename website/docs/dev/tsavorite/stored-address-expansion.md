---
id: stored-address-expansion
sidebar_label: Stored-Address Expansion
title: Stored-Address Expansion
---

# Stored-Address Expansion

A logical address in Tsavorite's log is a 64-bit byte position that only increases. Three fields store an address in fewer bits: a hash-index
entry, a record's previous address (`RecordInfo.StoredPreviousAddress`), and a revivification free-list entry. Each keeps the low 47 bits of
the address, plus a read-cache flag. Once a log passes 2^47 bytes (128 TiB), two addresses a multiple of 2^47 apart store the same bits, so
the stored bits alone no longer identify an address.

**Stored-address expansion** lets the log run past 2^47 without changing what these fields store. In-memory addresses stay 64-bit. Each
stored address is **expanded** back to its full 64-bit address where it is read, from a **base address** that the reader already holds
and that fixes which 2^47-byte span the address lies in. Below 2^47, every stored value equals its address, so the stored format is the
same as before, and stores written by earlier versions are read unchanged.

The user-facing side of this, the limits that keep every stored address within reach of its base address and how Garnet reports them, is
described in [Log Address Space](../../getting-started/log-address-space.md).

## Terms

- **Lap**: 2^47 bytes (`LogAddress.kAddressLap`), the range of a stored address. Two addresses that differ by a multiple of a lap store the
  same bits. An address's lap number is its top 17 bits.
- **Stored address**: the 48-bit value that a field holds (`kStoredAddressBits`, `kStoredAddressMask`): the low 47 bits of the address
  (`kStoredAbsAddressBits`, `kStoredAbsAddressMask`) and, at bit 47, the read-cache flag (`kStoredReadCacheBitMask`). In `LogAddress`, a name
  with "Stored" describes this stored form, and a name without it the full 64-bit address (`kReadCacheBitMask`, `kAbsoluteAddressBitMask`);
  `kInvalidAddress`, `kTempInvalidAddress` and `kAddressLap` are the same in both.
- **Base address**: an address that the reader holds, from which it expands a stored address. Each kind of field has its own base address,
  chosen so that the true address lies in a known window of at most a lap around it.
- **Index floor** (`TsavoriteBase.IndexFloor`): an address at or below every main-log address in the hash index, in the revivification free
  lists, and in read-cache records' previous addresses.
- **Index cleanup**: a state machine that clears the index entries and free-list entries below BeginAddress, then raises the index floor to
  BeginAddress.
- **Dead address**: an address below BeginAddress. Its record may be gone, and its stored bits may lie more than a lap below a newer record.

## The stored form

`LogAddress.ToStoredAddress` produces a stored address: the address modulo 2^47, with the read-cache flag moved from bit 62, where an
in-memory read-cache address carries it (`kReadCacheBitMask`), to bit 47. This is the same 47-bit form that Tsavorite always stored. Nothing
is added to records, index entries or checkpoints.

The sentinels `kInvalidAddress` (0) and `kTempInvalidAddress` (1) are stored unchanged. No record address stores as either one, because
every lap starts at a page boundary and every page starts with a `PageHeader`, so the lowest record address in any lap stores as 64 or more.
Every expansion tests for the sentinels first and returns them unchanged.

## Expansion

Each rule picks the one address in its window whose low 47 bits match the stored address:

| Field | Base address | Window that holds the true address | Expansion of stored address `s` |
|---|---|---|---|
| A record's previous address, in the record's own log | The record's own address `C` | `C - 2^47` to `C - 1` | `C - ((C - s) & Mask47)` |
| A main-log address in a hash-index entry, a free-list entry, or a read-cache record's previous address | The index floor `F` | `F` to `F + 2^47 - 1` | `F + ((s - F) & Mask47)` |
| A read-cache address in a hash-index entry | The read cache's HeadAddress `H` | `H - 2^46` to `H + 2^46 - 1` | `H` plus `s - H` read as a signed 47-bit number |

`Mask47` is `kStoredAbsAddressMask`, so `& Mask47` is "modulo 2^47". Each expansion is a subtraction, a mask and an addition or subtraction;
none needs to know which lap an address is in.

**Examples of the first rule**, in TiB, where 2^47 bytes is 128 TiB:

- A record at 140 whose previous record is at 130 stores 2. The distance is `(140 - 2) mod 128 = 10`, and `140 - 10 = 130`.
- A record at 140 whose previous record is at 100 stores 100: the two straddle 2^47. The distance is `(140 - 100) mod 128 = 40`, and
  `140 - 40 = 100`.
- A record at 31 whose previous record is at 12 stores 12. The distance is 19, and `31 - 19 = 12`, the value that a store below 2^47
  always read.

### The methods

Every read of a stored field goes through one of these methods; every write goes through `ToStoredAddress`. Each method's caller knows
which log the record is in, and each method asserts what it assumes: the log, the read-cache flag, and whether the caller has handled the
sentinels.

| Method | Rule | Used for |
|---|---|---|
| `LogAddress.ExpandMainLogPreviousAddress`, `RecordInfo.ExpandMainLogPreviousAddress` (public) | First | A main-log record's previous address, which is always in the main log: the hash-chain walk (`TraceBackForKeyMatch`), scans and iterators, recovery, `ModifiedBitOperation`, and the disk-read completions that follow a chain. |
| `LogAddress.ExpandReadCachePreviousAddress` | First | A read-cache record's previous address that is in the read cache. The result keeps the in-memory read-cache flag of the record's address. |
| `LogAddress.ExpandFromFloor`, `TsavoriteBase.ExpandMainLogAddressFromFloor` | Second | A main-log address in an index entry or a free-list entry, or a read-cache record's main-log previous address. |
| `LogAddress.ExpandNear`, `TsavoriteBase.ExpandReadCacheIndexAddress` | Third | A read-cache address in an index entry. |
| `TsavoriteBase.ExpandIndexEntry`, `ExpandIndexWord`, `ExpandReadCacheRecordPreviousAddress`, `ExpandRecordPreviousAddress` | All | Readers that may meet either kind of address. Each tests the read-cache flag once and calls one of the methods above. A read-cache record's previous address is tested by its stored flag, because the chain's last read-cache record refers to the main log. |

The fields' accessors were renamed so that the compiler lists every reader: `RecordInfo.PreviousAddress` became `StoredPreviousAddress`, and a
hash-bucket entry's address is `HashBucketEntry.StoredAddress`. A reader must either expand the stored field or use it as stored, for
example to compare-and-swap an unchanged word.

## What keeps each window exact

Each rule is exact only while its field's true address lies in the rule's window. These invariants keep it there.

### A record's previous address

A previous address refers to an older record, so it is below the record that holds it. It is also less than a lap below, because:

- **The live span stays below a lap.** No allocation reaches the **allocation limit**, the index floor plus 2^47, and the index floor is at
  or below BeginAddress. So every live address is less than a lap below the tail.
- **No dead address is copied into a new record or entry.** When an update elides its source record, the new record takes over the source's
  previous address. If that address is below BeginAddress, the new record ends its chain with `kInvalidAddress` instead (`InternalUpsert`,
  `InternalRMW`, `InternalDelete`), because the stored bits of a dead address expand relative to the record that holds them, and from a new
  record far above they could expand to a live address a lap higher.

A record that an earlier version wrote below 2^47 can hold a dead previous address of any age. It still expands correctly: both the record
and its previous address are below 2^47, so they are less than a lap apart.

In Debug builds, linking a new record into its chain asserts that its expanded previous address is the chain's previous head (`Helpers.cs`).

### Index entries, free-list entries and read-cache records' main-log addresses

These are expanded from the index floor, so each must be at or above the floor and less than a lap above it:

- **At or above the floor:** an index cleanup clears every index entry and free-list entry below BeginAddress before it raises the floor to
  BeginAddress. It also empties the read cache, and keeps it closed to insertions until the floor has risen, because a read-cache record's
  main-log previous address is expanded from the floor (`IndexCleanupSMTask`).
- **Less than a lap above:** every main-log address is below the allocation limit, which is the floor plus 2^47.
- **A reader's floor is never stale in a way that matters.** A reader reads the floor before the stored word (`ExpandIndexEntry`), so every
  address that the word can hold lies in that floor's window. The address limits are set from the **safe index floor**, which follows the
  index floor one epoch later, so the log cannot reach an address that a thread still expanding with an older floor would misread.

The index cleanup runs in five steps, without changing the store's version:

1. PREPARE_INDEX_CLEANUP, before it is published: take BeginAddress as the target, empty the read cache, and keep it empty.
2. PREPARE_INDEX_CLEANUP, after every thread has refreshed its epoch: clear the index entries and free-list entries below the target.
3. IN_PROGRESS_INDEX_CLEANUP, before it is published: raise the index floor to the target.
4. IN_PROGRESS_INDEX_CLEANUP, after every thread has refreshed its epoch: raise the safe index floor, and with it the address limits.
5. REST: allow read-cache insertions again.

Tsavorite starts a cleanup in the background when BeginAddress enters a later 16 TiB period than the index floor, and when an append is
refused at a limit and a cleanup would raise the limits. `TsavoriteKV.RunIndexCleanupAsync` runs one on demand.

### Read-cache addresses in the index

The read cache is in memory only, and its memory size must be below 2^46 (checked at startup), so every read-cache address that an index
entry holds lies within half a lap of the read cache's HeadAddress.

### Recovery

Recovery sets the index floor to the recovered BeginAddress. Index recovery clears the recovered entries below that BeginAddress, expanding
each from a floor one lap below the checkpoint's final tail (`IndexRecovery.DeleteTentativeEntries`), and replay installs no address below
it.

## Address limits

The limits keep the tail within a lap of the safe index floor, and leave a reserve for the operations that let a full store recover:

| Limit | Default | Refused at the limit |
|---|---|---|
| `AllocationLimitAddress` | Safe index floor + 2^47, rounded down to a page | Every allocation, compaction copies included. |
| `DeleteLimitAddress` | Allocation limit - 4 TiB | Tombstone appends. |
| `WriteLimitAddress` | Allocation limit - 8 TiB | Appends by user operations: inserts and copy-updates. Reads, in-place updates and revivification continue, and a read skips copying its record to the tail. |

A refused append throws `TsavoriteAddressSpaceFullException`. Compacting or truncating the log moves BeginAddress, and the next index
cleanup raises the floor and every limit with it. `IsCompactionNeeded` becomes true once the live span reaches
`KVSettings.CompactTriggerSpan` (32 TiB by default); Tsavorite never compacts on its own.

For a log on a storage device, the allocation limit is also at most the device's limit, `2^(31 + SegmentSizeBits)` bytes, below which
segment ids fit in an `int` (2 EiB with 1 GiB segments). When that is lower, the reserve shrinks in proportion.

## Checkpoints

A hybrid-log checkpoint whose log has reached 2^47 is written as version 8 (`HybridLogRecoveryInfo.PastLapCheckpointVersion`); any other is
written as version 7, as before. The format is the same: the higher number only makes earlier versions, which accept only version 7, refuse a
checkpoint whose addresses they would misread. Index checkpoints keep their version, because recovery pairs an index checkpoint only with a
hybrid-log checkpoint whose final tail is at least as high.

An earlier version skips a checkpoint that it cannot read and recovers an older one, or none; see the downgrade warning in
[Log Address Space](../../getting-started/log-address-space.md#checkpoint-compatibility).

## Page numbers and segment ids

Running past 2^47 also needs two counters that are wider than an `int`:

- **The tail's page number.** `TailPageOffset.Page` is an `int`, which wraps after 2^31 pages: 8 TiB with 4 KiB pages. The allocator keeps
  the tail's full page number in a 64-bit field, `tailPage`, beside it.
- **Device segment ids.** The device interface uses `int` segment ids, so a log on a storage device ends at its 2^31st segment: the allocation
  limit above.

## Cost

Expansion adds a mask and a subtraction where a stored field is read. On the hottest path, the hash-chain walk in `TraceBackForKeyMatch`, the
address work for each record visited is 11 x64 instructions with 2 conditional branches: the sentinel test and the comparison with the
walk's minimum address. The walk keeps its address in a local and tests it at the bottom of the loop, and main-log records skip the read-cache
test. On the YCSB benchmark, throughput is within run-to-run variation of a store without expansion.

Every allocation atomically adds to `TailPageOffset`, so it is held on a cache line of its own (`CacheLinePaddedPageOffset`); fields beside it
would otherwise move between cores with every allocation.

## Tests

- `LogAddressExpansionTests` (test.hlog): the stored form and each rule, at and around lap boundaries.
- `StoredAddressExpansionTests` (test.hlog): stores that cross 2^47 for every operation, with and without the read cache and
  revivification; the limits; index cleanups; and compaction. `StoredAddressExpansionAliasTests` holds the cases in which a stored value's
  bits coincide with another address's.
- `StoredAddressExpansionRecoveryTests` (test.recovery): checkpoints and recovery across 2^47, checkpoint versions, and stores recovered
  above the limits.

These test hooks place a store's log near or past 2^47 without writing 128 TiB:

- `TsavoriteKV.StartLogAtAddress` starts an empty store's log, and optionally its read cache, at a given page.
- `TsavoriteKV.AdvanceLogTail` moves the tail of a store whose records are all flushed and evicted up to a given page.
- `KVSettings.AddressLimitSpan`, `CompactionReserve` and `IndexCleanupPeriod` shrink the limits, so that tests reach them in a few pages.

## Alternatives that were not chosen

- **Comparing stored addresses directly, by their signed difference modulo 2^47.** This avoids the expansion, but every comparison that can
  see a stored address must then be modular, and is exact only for two addresses less than half a lap apart. That leaves about half the
  live span that expansion allows, and many comparison sites, each of which must be right.
- **Wrapping the log back to the start of its address space after 2^47.** Every address then becomes a 47-bit value, so every comparison
  of two addresses that can lie in different laps, including each comparison with BeginAddress or HeadAddress, needs a lap number supplied
  some other way, and device segments must be reused. Expansion keeps the lap number in every in-memory address instead.
