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
- **Stored address**: the 48-bit value that a field holds (`kStoredAddressBits`, `kStoredAddressBitMask`): the low 47 bits of the address
  (`kStoredAbsAddressBits`, `kStoredAbsAddressBitMask`) and, at bit 47, the read-cache flag (`kStoredReadCacheBitMask`). In `LogAddress`, a name
  with "Stored" describes this stored form, and a name without it the full 64-bit address (`kReadCacheBitMask`, `kAbsoluteAddressBitMask`);
  `kInvalidAddress`, `kTempInvalidAddress` and `kAddressLap` are the same in both.
- **Base address**: an address that the reader holds, from which it expands a stored address. Each kind of field has its own base address,
  chosen so that the true address lies in a known window of at most a lap around it.
- **Index floor** (`TsavoriteBase.IndexFloor`): an address at or below every main-log address in the hash index, in the revivification free
  lists, and in read-cache records' previous addresses.
- **Index cleanup**: a state machine that clears the index entries below BeginAddress, empties the revivification free lists and the read
  cache, and then raises the index floor to BeginAddress.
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

`Mask47` is `kStoredAbsAddressBitMask`, so `& Mask47` is "modulo 2^47". Each expansion is a subtraction, a mask and an addition or subtraction;
none needs to know which lap an address is in.

**Examples of the first rule**, in TiB, where 2^47 bytes is 128 TiB:

- A record at 140 whose previous record is at 130 stores 2. The distance is `(140 - 2) mod 128 = 10`, and `140 - 10 = 130`.
- A record at 140 whose previous record is at 100 stores 100: the two straddle 2^47. The distance is `(140 - 100) mod 128 = 40`, and
  `140 - 40 = 100`.
- A record at 31 whose previous record is at 12 stores 12. The distance is 19, and `31 - 19 = 12`, the value that a store below 2^47
  always read.

**Examples of the second and third rules**, in TiB:

- An index entry that stores 2, with the index floor at 120: the distance up from the floor is `(2 - 120) mod 128 = 10`, and
  `120 + 10 = 130`.
- An index entry that stores 125, with the index floor at 120: the distance is 5, and the address is 125, in the floor's own lap.
- A read-cache address in an index entry that stores 1, with the read cache's HeadAddress at 127.9: `(1 - 127.9) mod 128 = 1.1`, which is
  below half a lap and so positive, and the address is `127.9 + 1.1 = 129`.
- A read-cache address that stores 127.8, with HeadAddress at 128.1: `(127.8 - 128.1) mod 128 = 127.7`, which is above half a lap and so
  reads as `127.7 - 128 = -0.3`, and the address is `128.1 - 0.3 = 127.8`: a record just below HeadAddress, which eviction is unlinking.

### Every case of the first rule

Every reader of a previous address holds the address of the record that holds it: a chain walk reached the record through that address, a
pending read requested that address from the device, and a scan or recovery is positioned at it. The record and the address that it refers
to are less than a lap apart (see [What keeps each window exact](#what-keeps-each-window-exact)), so they are in the same lap or in
consecutive laps:

- **Both in lap 0,** as in every record that an earlier version wrote (the record at 31): the expansion returns the stored value.
- **Both in a later lap** (the record at 140 that refers to 130).
- **On either side of a lap boundary** (the record at 140 that refers to 100). This is the only case in which the stored value is larger
  than the record's own low 47 bits; the expansion needs no special case, because it uses only the distance.
- **The largest distance,** just under a lap: a record at 140 that refers to 12.001 stores 12.001, the distance is 127.999, and the expansion
  returns 12.001. A distance of a whole lap would expand to the record itself, and it cannot occur: the distance is fixed when the record is
  written, and it is then less than a lap.
- **A dead previous address,** below BeginAddress, expands the same way, because the expansion does not depend on BeginAddress. With
  BeginAddress at 120, the record at 140 that refers to 100 still expands to 100, and the reader's comparison with BeginAddress ends the chain.
- **A sentinel** is returned unchanged before any expansion.
- **A read-cache record** uses the first rule only for a previous address in the read cache, within the read cache's own addresses. Its
  previous address in the main log uses the second rule.

### Why each field has its own base address

Each base address is the one of the three that keeps its field's window exact:

- **A record's previous address is not expanded from the index floor.** An index cleanup clears index entries and free-list entries, which
  are in memory, but it cannot rewrite the previous addresses held in records, which are in the log on disk as well as in memory. A record
  may therefore hold a dead previous address far below the index floor. Expanded from the floor, that address would become one a lap
  higher, inside the live log, where another key's record may be; expanded back from the record that holds it, it becomes its true, dead
  address, and the chain walk stops at BeginAddress. Expansion from the record's own address also never changes, because it reads only that
  address and the stored bits, so records written under different index floors need no fix-up.
- **Revivification keeps the first rule exact.** A record taken from a free list is linked to the head of its new chain. Before it takes a
  record, Tsavorite raises the minimum address that it may take to that chain head (`BlockAllocate`), so the reused record is above the
  address that it refers to. When the operation elides the chain's only record, the new previous address is that record's, which is dead,
  and is stored as `kInvalidAddress` (see [A record's previous address](#a-records-previous-address)). The free lists' own entries are
  expanded from the index floor, and an index cleanup empties the free lists before it raises the floor.
- **Index entries and free-list entries need a base address outside themselves.** They are not inside a record, so they have no log address
  of their own. BeginAddress would not be a safe base: entries below it remain until a cleanup removes them, and such an entry would expand
  a lap high. The tail bounds every such address too, but it changes with every allocation, so a thread could read an entry newer than its
  copy of the tail and expand it a lap low. The index floor changes only at an index cleanup, under the epoch protocol described below.
- **A read-cache record's previous address in the main log is expanded from the index floor,** because the read-cache record's own address
  is in the read cache's separate address space, which says nothing about where a main-log address lies.
- **A read-cache address in an index entry is expanded around the read cache's HeadAddress.** The read cache's addresses are unrelated to the
  index floor. An index entry refers only to a read-cache record that is in memory, or that eviction is unlinking, so the address lies within
  the read cache's memory size of its HeadAddress, possibly slightly below it. A window that started at HeadAddress would miss such a record,
  so the window extends half a lap on each side, which the startup limit on the read cache's size, below 2^46, covers.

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

- **At or above the floor:** an index cleanup clears every index entry below BeginAddress, and empties the free lists, before it raises the
  floor to BeginAddress. It also empties the read cache, and keeps it closed to insertions until the floor has risen, because a read-cache
  record's main-log previous address is expanded from the floor (`IndexCleanupSMTask`).
- **Less than a lap above:** every main-log address is below the allocation limit, which is the floor plus 2^47.
- **A reader's floor is never stale in a way that matters.** A reader reads the floor before the stored word (`ExpandIndexEntry`), so every
  address that the word can hold lies in that floor's window. The address limits are set from the **safe index floor**, which follows the
  index floor one epoch later, so the log cannot reach an address that a thread still expanding with an older floor would misread.

The index cleanup runs in five steps, without changing the store's version:

1. PREPARE_INDEX_CLEANUP, before it is published: take BeginAddress as the target, empty the read cache, and keep it empty.
2. PREPARE_INDEX_CLEANUP, after every thread has refreshed its epoch: clear the index entries below the target, and empty the free lists. The
   scan reads each hash bucket's entries and changes only an entry, by compare-and-swap; it does not follow any record chain.
3. IN_PROGRESS_INDEX_CLEANUP, before it is published: raise the index floor to the target.
4. IN_PROGRESS_INDEX_CLEANUP, after every thread has refreshed its epoch: raise the safe index floor, and with it the address limits.
5. REST: allow read-cache insertions again.

**Why the floor needs a cleanup.** BeginAddress ends a chain walk at a dead previous address, because the first rule expands a dead previous
address to its true address, below BeginAddress. BeginAddress cannot do the same for an index entry. The entry is expanded from the index
floor: if the floor rose above the entry's address, the entry would expand to an address a lap higher, which is at or above BeginAddress,
passes every comparison of addresses, and may hold a record of another key. So the floor rises only after a scan has cleared every index
entry below the new floor, with the free lists and the read cache emptied.

**Why the read cache is emptied.** The oldest read-cache record of a chain refers to the chain's newest main-log record, by a main-log
address expanded from the floor. The read cache is latch-free: a new read-cache record is linked by a compare-and-swap on the hash entry,
and a main-log insertion detaches a chain's read-cache records by the same compare-and-swap (`CASRecordIntoChain`). Eviction unlinks a
read-cache record by a compare-and-swap on the previous address of the record above it (`ReadCacheEvict`, `TryUpdatePreviousAddress`).
None of these takes a bucket lock, so a cleanup that rewrote those main-log addresses in place would race with all of them. Emptying the
read cache, and suspending insertions until the floor has risen (`SuspendReadCacheInsertionsAndEvict`, which index growth also uses),
removes every such address instead. The cost is a read cache that refills after each cleanup.

**Index growth does no cleanup.** Growing the index (`IndexResizeSMTask`) is a separate state machine. It copies each entry's stored word
unchanged into the new index (`SplitChunk`), and a chain start that it adds for the other half of a split bucket is never below BeginAddress
(`TryGetOtherChainStart`), so every entry stays at or above the floor. The floor cannot change during a grow, because the driver runs one
state machine at a time. Growth also empties the read cache, for a reason of its own: a split can link one read-cache record from two hash
entries, and eviction finds a read-cache record only through the hash entry of the record's own key.

Tsavorite starts a cleanup in the background when BeginAddress is 16 TiB (`indexCleanupTriggerSpan`) or more above the index floor, which
keeps the floor less than 16 TiB below BeginAddress, and when an append is refused at a limit and a cleanup would raise the limits. `TsavoriteKV.RunIndexCleanupAsync` runs one on demand. A cleanup runs through the store's state machine driver, which runs one
state machine at a time: a cleanup waits for a running checkpoint or index resize to end, and Garnet's checkpoints and `CONFIG SET index`
likewise wait for a running cleanup rather than fail (see [State Machine Driver](state-machine.md#launching-a-state-machine)).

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
segment ids fit in an `int` (2 EiB with 1 GiB segments). When that is lower, the reserve shrinks in proportion; see
[Compaction near the limits](#compaction-near-the-limits).

## Compaction near the limits

Compaction copies each live record of the range that it compacts to the tail, then moves BeginAddress past the range. **Lookup compaction**
decides whether a record is live by looking up its key in the hash index; **Scan compaction** builds a temporary store from the range and
then scans the rest of the log for newer records of its keys. Near the limits, the copies must still fit below the allocation limit, so
`TsavoriteKV.Compact` works in **chunks**. A chunk is one pass over the next part of the range: a scan from BeginAddress to the chunk's end,
a copy to the tail of each live record that the scan returns, and a move of BeginAddress past the records scanned. BeginAddress moves to the
end of the last record that starts below the chunk's end, whether the scan returned that record or skipped it as closed (sealed or
invalid), so it always lands on a record boundary. The next chunk starts at the new BeginAddress. `GetCompactionChunkEnd` chooses each
chunk's end.

**The room for copies.** Appends by user operations stop at the write limit, and tombstones at the delete limit, so the space from the
delete limit, or from the tail if that is higher, to the allocation limit is left for compaction copies. An append is refused only once the
tail's page starts at or above its limit, so a tombstone can still move the tail onto the page that starts at the delete limit, and appends
that passed the limit check before the tail moved can add a few records more. The **guaranteed room** leaves two pages for them:

```text
guaranteed room = AllocationLimitAddress - max(TailAddress, DeleteLimitAddress) - 2 pages
```

Away from the limits, the tail is below the delete limit, so the guaranteed room is half the reserve less two pages: just under 4 TiB.

**Why a chunk spans at most half the room.** A copy is the same size as its source record, but a record never spans pages. A copy that does
not fit in the rest of the tail's page starts the next page, and that rest of the page stays empty. The empty space is smaller than the copy
that follows it, or the copy would have fit, so each copy, with any empty space before it, takes less than twice its own size. The copies of
a chunk therefore take less than twice the bytes of the records that the chunk compacts. If those records all lie within the chunk's span,
which the next paragraph ensures, a chunk that spans at most half the room keeps its copies within the room. In practice the copies take
little more than their own size; twice is the bound that holds for every record size.

**Why a chunk ends on a page boundary.** A chunk's scan returns, whole, every record that starts below the chunk's end, including a record
that starts below it and ends above it, and the chunk then moves BeginAddress past that record. A chunk that ended within a page could
therefore compact up to a record more than its span, and its copies could exceed the room by up to two pages. The allocator never places a
record across a page boundary: a record that does not fit in the rest of the tail's page goes to the next page. So when a chunk ends on a
page boundary, every record that it compacts lies below its end. The last chunk ends at the address that the caller asked for, which may be
within a page. A record that starts below that address and ends above it still ends within that page, so at or below the page boundary that
bounds the chunk.

**The chunk's end** is the highest page boundary that is at most half the room above BeginAddress, but at least the end of the page after
BeginAddress's page, so that every chunk advances BeginAddress. A chunk with no live records needs no room, so compaction progresses even
when there is no room for copies. If the room is less than four pages and BeginAddress is above the index floor, an index cleanup first
raises the index floor to BeginAddress, and every limit with it. Successive chunks, with index cleanups between them, can therefore
compact far more than the reserve.

A copy can still reach the allocation limit when a chunk's copies need more than its room: with Scan compaction's larger room, described
below, or when the room is below a chunk's two-page minimum, because an index cleanup could not raise the limits enough. That happens when
BeginAddress is within a page of the index floor, so a cleanup has nothing to raise, or when the limits rose by less than the copies took.
The copy then throws `TsavoriteAddressSpaceFullException`, and the compaction ends with BeginAddress at the chunk's start. No record is lost:
the copies already made are the live versions, and a later compaction passes over their originals. Until then, the tail is near the
allocation limit, so appends by user operations and tombstones are refused. If the tail has reached the allocation limit and BeginAddress is
at the index floor, the store is stuck: a later compaction's next copy is refused at once, deletes are refused, and only a truncation that
drops records frees it.

With the default limits, a store reaches that state only if its compaction copies take far more space than the records that they replace.
The room starts at half the reserve less two pages, just under 4 TiB. Each chunk's copies use some of the room, and the cleanup that
follows returns the span by which the chunk moved BeginAddress, so the room shrinks only by the space that the copies take beyond the
records they replace. Compaction does not copy dead records, so the copies are smaller than the chunk unless nearly every record in it is
live; even then, they exceed it only by the space that they leave empty at page ends beyond what their sources left, less than one record
per page. Losing 4 TiB that way needs records that are a large fraction of a page.

Compaction (`ClientSession.Compact` or `LogAccessor.Compact`) throws `TsavoriteException` if it is called from an epoch-protected thread:
each copy acquires the epoch, which is not reentrant, and an index cleanup between chunks needs every thread's epoch to advance.

**Lookup and Scan compaction size their chunks differently:**

- **Lookup compaction uses only the guaranteed room**, so its copies always fit below the allocation limit, however fast user operations
  append. Away from the limits, a Lookup chunk spans about 2 TiB. Each chunk costs a session, a scan iterator and a move of BeginAddress,
  which is negligible next to scanning 2 TiB.
- **Scan compaction also uses the space below the write limit less the reserve**, `WriteLimitAddress - CompactionReserve - TailAddress`,
  when that is larger. Each Scan chunk rescans the log above it, so each chunk costs about a scan of the rest of the log; the larger room
  makes a compaction of the whole live span one chunk away from the limits. Its copies can then reach the allocation limit, but only if
  appends by user operations during the chunk take more than twice the reserve (16 TiB by default).

**The reserve** (`KVSettings.CompactionReserve`, 8 TiB by default) must be a multiple of 2 pages, at least 4 pages, and at most an eighth of
the span that the log may allocate. For a log on a storage device whose limit is lower, the reserve used is an eighth of the span from the
start of the index floor's page to that limit, rounded down to a multiple of 2 pages. The delete limit is therefore exactly halfway between
the write limit and the allocation limit, on a page boundary, so tombstones and compaction copies each get half of the reserve.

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

Segment ids also grow with BeginAddress, without bound once a log runs past 2^47, so a truncation removes only the segment files that
exist below its end. A device's start segment is 0 when it is created or reset, as after a restart on Linux or a disk-based replica attach,
and a truncation that tried to remove each segment id from there up would cost about a million file deletions at 1 PiB with 1 GiB
segments. The local file devices list their segment files (`StorageDeviceBase.GetLowestSegmentToRemove`); other devices remove every
segment in the range.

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
  revivification; the limits; index cleanups; and compaction, including where compaction chunks end. `StoredAddressExpansionAliasTests`
  holds the cases in which a stored value's bits coincide with another address's.
- `StoredAddressExpansionRecoveryTests` (test.recovery): checkpoints and recovery across 2^47, checkpoint versions, and stores recovered
  above the limits.
- **Existing tests in high-address mode.** In this mode, every new store starts its log, and its read cache, four pages below 2^48, unless
  its device cannot reach a lap above that start. Each address then differs from its stored form by 2^47, and stored addresses wrap to 0
  after four pages of writes, so a test written for a log that starts at address 64 exercises expansion throughout. Seventeen existing
  fixtures run again in this mode, as `<fixture>AtHighAddress` (`HighAddressFixtures.cs` in each test project). They were chosen to cover
  basic and pending operations, locking, Lookup and Scan compaction, iteration, revivification free lists, hash chains that collide on disk,
  copies to the tail, read-cache chains, reads at addresses that callers hold, the unsafe context, checkpoints and recovery, the object
  store, and read-cache eviction. `StoredAddressExpansionTests.HighAddressModeStartsLogsBelowTwoLaps` checks that the mode takes effect.

These test hooks place a store's log near or past 2^47 without writing 128 TiB:

- `TsavoriteKV.StartLogAtAddress` starts an empty store's log, and optionally its read cache, at a given page.
- `TsavoriteKV.AdvanceLogTail` moves the tail of a store whose records are all flushed and evicted up to a given page.
- `KVSettings.AddressLimitSpan`, `CompactionReserve` and `IndexCleanupTriggerSpan` shrink the limits, so that tests reach them in a few pages.
- `TsavoriteBase.TestLogStartAddress`, which tests set through `HighAddressMode`, starts every new store's log four pages below an address:
  high-address mode. A fixture enters the mode in its `OneTimeSetUp` and restores the previous setting in its `OneTimeTearDown`.

## Why addresses do not roll over to zero

Another design would roll the log's addresses over: when the log reached 2^47 bytes, its addresses would start again at zero, so that every
address, in memory as well as in a stored field, would fit in 47 bits. Investigations of that design found its cost prohibitive:

- **Every comparison of two addresses would change meaning.** Tsavorite compares addresses throughout, on the assumption that a larger
  address is newer: against BeginAddress, HeadAddress, ReadOnlyAddress and TailAddress, against a hash-chain walk's minimum address, and in
  revivification, scans, compaction, checkpoints and recovery. After a roll-over, a record written at 5 TiB would be newer than one at
  100 TiB. Plain comparisons would then give wrong answers: a live key would read as absent, a chain walk would stop early or follow a
  previous address into the old lap, and a checkpoint would never complete.
- **Comparing by the difference modulo 2^47 is not enough.** Each comparison could instead take the signed difference of its two addresses
  modulo 2^47. That is exact only for two addresses less than half of 2^47 apart, so the store could hold less than half the live span that
  expansion allows. Each comparison's range would also have to be checked by hand, because a comparison of two values of an address type
  still compiles after it silently becomes modular.
- **The comparisons are too many to change safely.** A count with Roslyn of Tsavorite's key-value code found 803 declarations that hold
  addresses, 214 of them public and so visible to Garnet, with 2,648 uses: among them 348 ordering comparisons, 31 differences of addresses
  or pages, 51 uses of `Math.Min`, `Math.Max`, monotonic updates or compare-and-swap, and 45 loops bounded by an address or a page. Device
  segment ids would also be reused, and each of Garnet's own uses of addresses would need the same review.

Stored-address expansion keeps every in-memory address a 64-bit number that only increases, so every one of those comparisons stays as it
is. Only the reads and writes of the three kinds of stored fields change: about 100 reads and 25 writes.

## How long the address space lasts

- **The main log ends at its device's 2^31st segment,** not at a page count. The tail's 32-bit page counter, `TailPageOffset.Page`, wraps,
  and the allocator keeps the tail's full page number in 64 bits (`tailPage`). A log on a storage device ends at its 2^31st segment
  (`AllocatorBase.deviceAddressLimit`): 2^61 bytes (2 EiB) with Garnet's default 1 GiB segments, and never more than 2^62 bytes (4 EiB),
  because an in-memory read-cache address carries its flag at bit 62. At 100 TiB of log a day, 2 EiB lasts about 57 years, and 4 EiB about
  115 years. Were the 32-bit page counter a limit, as it was before this design, the log would end after 2^31 pages: 2^58 bytes (256 PiB)
  with the largest page size, 128 MiB (`LogSettings.kMaxPageSizeBits`), which lasts about 7 years at 100 TiB a day.
- **A store near its limit can start its addresses over** by replicating to a new, empty replica and failing over to it. The replica must
  use diskless sync (`--repl-diskless-sync`), which writes the primary's live records into the replica's own log, from its own low
  addresses. A disk-based sync copies the primary's log files at the primary's addresses, so it would not start them over.
- **Garnet's AOF** is a TsavoriteLog, whose allocator shares this code, so its addresses have the same limits; its default segment size is
  also 1 GiB. A replica takes the primary's AOF addresses, so a failover does not start the AOF's addresses over.
