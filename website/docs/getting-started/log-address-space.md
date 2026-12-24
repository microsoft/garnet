---
id: log-address-space
sidebar_label: Log Address Space
title: Log Address Space
---

The main store keeps its data in a log. Each record in the log has a **log address**, the byte position at which the record was written.
Addresses only grow: an insert, and an update that cannot change a record in place, write a new record at the tail of the log, and the
space before **BeginAddress**, the lowest live address, is never written again. The log can grow past 2^47 bytes (128 TiB) of addresses,
but only if compaction keeps moving BeginAddress forward. This page explains the limits that apply, how Garnet reports them, and what to do
when writes are refused.

## Why the limits exist

Three kinds of fields store a log address in only 47 bits:

* each **hash index** entry, which refers to the newest record of a **hash chain** (the list of records whose keys share part of their hash);
* each record's **link** to the previous record of its hash chain; and
* the lists of deleted records whose space **revivification** may reuse.

The read cache, an optional in-memory cache of records read from disk, also stores its addresses in hash index entries and in its records'
links.

Two addresses that differ by a multiple of 2^47 bytes (128 TiB, a **lap**) have the same low 47 bits, so the stored bits alone do not say
which lap an address is in. When the store reads a stored address, it **expands** it: within a span of one lap that is known to hold the
true address, it takes the one address whose low 47 bits are the stored bits. A **base address**, which the store already holds when it
reads the field, fixes that span. Each kind of field has its own base address:

| Stored address | Base address | Span that holds the true address | Why this base address |
|---|---|---|---|
| A record's link to the previous record of its chain | The address of the record that holds the link | The lap of addresses just below that record | A link always refers to an older record, at a lower address, and less than a lap lower. |
| A main-log address in a hash index entry or a revivification list, or in the link from a read-cache record to the main log | The **index floor** | The lap of addresses that starts at the index floor | These fields are not inside a main-log record, so they have no main-log address of their own to count back from. The index floor is at or below every address that they hold. |
| A read-cache address in a hash index entry | The read cache's lowest in-memory address (its HeadAddress) | Half a lap on each side of that address | The read cache's addresses are separate from the main log's. The read cache is held in memory, and its size is limited to less than half a lap, so all of its addresses are near its HeadAddress. |

For example, in TiB, where a lap is 128 TiB: a record's link stores the address that it refers to modulo 128, and expanding the link
subtracts the distance back from the record that holds it.

* A record at 140 that links to a record at 130 stores 2. The distance back is (140 - 2) modulo 128 = 10, and 140 - 10 = 130.
* A record at 140 that links to a record at 100 stores 100, although the low bits of 140 are 12. The distance back is (140 - 100) modulo
  128 = 40, and 140 - 40 = 100.
* A record at 31 that links to a record at 12 stores 12. The distance back is 19, and 31 - 19 = 12. Below 2^47, every stored address is
  the address itself, as in earlier versions.

**Why a record's link is not expanded from the index floor.** An [index cleanup](#index-cleanup) can remove old entries from the hash index
and from revivification's lists, because both are in memory. It cannot rewrite the links held in records, which are in the log on disk as
well as in memory. So a record can hold a link to a record that compaction removed long ago: an address below BeginAddress, possibly far
below the index floor. Expanded from the index floor, that link would become an address a lap higher, which may hold a live record of
another key. Expanded back from the record that holds it, the link becomes its true address, below BeginAddress, where a search of the
chain stops. A record that revivification reuses gets a new link, to the newest record of the chain that it joins, and the store reuses a
record only if its address is above that newest record; so the new link also points back by less than a lap. (When the reused record
replaces the only record of its chain, its new link ends the chain instead.)

So the store keeps every main-log address that these fields hold within one lap above the index floor:

* **Index floor**: the lowest address that the hash index and revivification's lists may refer to. An **index cleanup** raises it to
  BeginAddress; [Index cleanup](#index-cleanup) explains why a cleanup is needed and when Garnet runs one.
* **Live span**: TailAddress minus BeginAddress, the span of addresses that hold the store's data.

Moving BeginAddress forward is therefore what lets the log continue: compaction copies the live records from the oldest part of the log
to the tail and then moves BeginAddress past them, and the next index cleanup raises the index floor, and with it every limit below.
[Stored-Address Expansion](../dev/tsavorite/stored-address-expansion.md) gives the exact rules, and why each one is exact.

## The limits

| Point | Default | What happens |
|---|---|---|
| The live span reaches 32 TiB | | `Log.CompactionNeeded` in `INFO STORE` becomes 1. Nothing else changes; compact the log. |
| The tail reaches the **write limit** | index floor + 120 TiB | A write that must append a record is refused (see below). Reads, in-place updates and deletes continue. |
| The tail reaches the **delete limit** | index floor + 124 TiB | A delete that must append a tombstone is refused too. Compaction can still copy records. |
| The tail reaches the **allocation limit** | index floor + 128 TiB | Nothing more can be written, compaction included. Compaction stops short of this limit. |

The 8 TiB between the write limit and the allocation limit is reserved for deletes and compaction, so that a store whose writes are refused
can still delete keys and compact. Every limit is rounded down to a page.

A log on a storage device also ends after 2^31 segment files: 2 EiB with the default 1 GiB segment size (`--segment`). That limit does
not rise; if it is lower than the limits above, it replaces them.

### When a write is refused

Once the tail reaches the write limit, an insert, or an update that cannot change its record in place, fails. The client receives an error
that starts with `ERR The log address space is full`, and the server closes the connection. Garnet logs a warning with the same text.
Meanwhile:

* Reads succeed. A read that would copy its record to the tail of the log skips the copy.
* Updates that change a record in place succeed.
* Deletes succeed until the tail reaches the delete limit.

The live span at the write limit is 120 TiB less the distance from the index floor to BeginAddress, which index cleanups keep below
about 16 TiB.

## Monitoring

`INFO STORE` reports these values for each database, as byte addresses or byte counts:

| Field | Meaning |
|---|---|
| `Log.BeginAddress`, `Log.TailAddress` | The lowest live address, and the address at which the next record is written. |
| `Log.LiveSpan` | `Log.TailAddress` - `Log.BeginAddress`. |
| `Log.IndexFloor` | The lowest address that the index may refer to. |
| `Log.WriteLimitAddress` | Writes that must append a record are refused once the tail reaches this address. |
| `Log.DeleteLimitAddress` | Deletes that must append a tombstone are refused once the tail reaches this address. |
| `Log.AllocationLimitAddress` | Nothing is written at or past this address. |
| `Log.WriteHeadroom` | `Log.WriteLimitAddress` - `Log.TailAddress`, or 0 once writes are refused. |
| `Log.CompactionNeeded` | 1 once `Log.LiveSpan` reaches 32 TiB, otherwise 0. |

## Keeping the log within its limits

Garnet does not compact on its own initiative. Configure compaction (see [Compaction](compaction.md)) so that it keeps the live span well
below the write limit:

* Set `--compaction-type` to `Lookup`, especially for a store meant to run past 2^47. Near the limits, Lookup compaction works in steps
  small enough that its copies always fit, even while writes continue. `Scan` compaction copies the records of the range it compacts into
  a temporary store in memory, and stops with an error, rather than lose records, when they need more than about 16 GiB. `Shift` moves
  BeginAddress without copying live records, so it discards data.
* Set `--compaction-max-segments`. Garnet compacts when the span from BeginAddress to the read-only part of the log exceeds that many
  segments, and compacts until it is one segment shorter. For example, with 1 GiB segments, 16384 segments keeps the live span near
  16 TiB, so `Log.CompactionNeeded` becomes 1 only if compaction falls behind.
* Compaction runs at each checkpoint, or every `--compaction-freq` seconds if that is set.

Compaction frees only the space held by records that a later write or a delete has replaced. If nearly all the data is live, compaction
cannot move BeginAddress far: delete keys that are no longer needed, and then compact.

### Open files on Linux

On Linux, Garnet's default storage device keeps one file open for every segment of the log from the last truncation point to the tail:
with the default 1 GiB segments, 1,024 files per TiB of live span. A store at the write limit can hold about 120 TiB, which is about
123,000 segment files. If the process runs out of open files, a page write fails. Until the server is restarted, the log can then neither
be written nor evicted past that write: once the store's memory is full, writes fail with an error that starts with `ERR Writing log
range`, and the server closes the connection; FLUSHALL and FLUSHDB fail the same way at once. Reads continue. A server in cluster mode
instead ends its process as soon as the write fails, so that a coordinator can act on its exit, for example by promoting a replica. For a
store with a large live span, either:

* raise the process's hard open-file limit (`nofile`; for example `LimitNOFILE=` in a systemd unit, or `--ulimit nofile=` for Docker)
  above the live span divided by the segment size, with room for connections and other files. .NET raises the soft limit to the hard
  limit at startup, except in its Alpine Linux build, where the soft limit must be raised too; or
* use larger segments (`--segment`), which divide the number of files.

Systemd's default hard limit, 524,288, covers every live span that the limits allow with 1 GiB segments; a limit of 65,536 is reached at a
live span of 64 TiB.

### When writes are refused

1. Check `INFO STORE`: `Log.WriteHeadroom` is 0.
2. If much of the data is no longer needed, delete it. Deletes continue until the delete limit.
3. Compact the log. Without `--compaction-freq`, take a checkpoint (`SAVE`); with it, wait for the next periodic compaction. To compact
   more of the log, first lower the number of segments that compaction keeps with `CONFIG SET compaction-max-segments`.
4. Writes resume once an index cleanup has raised the limits; `Log.WriteHeadroom` is then above 0.

### Index cleanup

An index cleanup raises the index floor to BeginAddress, and so raises every limit.

**Why it is needed.** Moving BeginAddress forward makes the records below it dead, but hash index entries that refer to those records
remain until something removes them. BeginAddress cannot catch such an entry on its own. An entry's stored address is expanded from the
index floor: while the entry's address is at or above the index floor, the entry expands to its true address, which is below BeginAddress,
and a lookup treats the entry as absent. But if the index floor rose above the entry's address, the entry would expand to an address a lap
higher, in the current lap: an address at or above BeginAddress, which may hold a record of another key. So the index floor may rise only
once no entry below its new value remains. An index cleanup:

1. empties the read cache, and keeps new records out of the read cache until step 4;
2. scans the whole hash index, and removes every entry that refers below BeginAddress. The scan changes only hash index entries: it does not
   follow the chains of records that the entries refer to;
3. empties revivification's lists of reusable records, whose addresses are also expanded from the index floor; and
4. raises the index floor to the BeginAddress that step 2 used, which raises the limits.

**Why it empties the read cache.** The read cache's records link to one another, and the oldest read-cache record of a chain links to the
newest main-log record of that chain. That last link is a main-log address that is expanded from the index floor, so it must not be below
the new index floor either. Changing those links in place would race with the read cache's own updates, which add and remove read-cache
records without locking the hash index. Emptying the read cache, and keeping new records out until the index floor has risen, removes every
such link at once. Resizing the hash index empties the read cache in the same way. The read cache then refills as keys are read.

**When Garnet runs one.** In the background:

* when BeginAddress is 16 TiB or more above the index floor. A cleanup raises the index floor to BeginAddress, so the index floor stays less
  than 16 TiB below BeginAddress, apart from any distance that BeginAddress advances while a cleanup runs; and
* when a write is refused and a cleanup would raise the allocation limit, that is, when BeginAddress is at least a page above the index floor.

Compaction also runs an index cleanup between its steps when it needs room for its copies.

**Resizing the hash index** (with `CONFIG SET index`, or when Garnet grows the index on its own) is a separate operation, and does not clean
up. It copies each index entry unchanged into the larger index, so every entry stays at or above the index floor. A resize and a cleanup
never run at the same time: one that is requested while the other runs waits for it, or is tried again later.

An index cleanup scans the whole hash index. A checkpoint (`SAVE`, `BGSAVE`, a scheduled checkpoint, or one for a replica's sync) or a
`CONFIG SET index` that starts meanwhile waits for the cleanup to finish, and then runs.

## Checkpoint compatibility

A checkpoint of a log below 2^47 is written with checkpoint version 7, which earlier Garnet versions can recover. A checkpoint of a log
whose tail has passed 2^47 is written with checkpoint version 8, which earlier versions cannot read, so they never misread its addresses.

:::warning Downgrade compatibility

Once a store's log has passed 2^47, do not run an earlier Garnet version on it. An earlier version skips every checkpoint that it cannot
read, and starts from the newest checkpoint that it can read, or with an empty store if there is none:

* Without cluster mode, Garnet keeps only the latest checkpoint, so an earlier version starts with an empty store. Version 2.2.0 and later
  log an error that no checkpoint could be read, and refuse to start only if `--fail-on-recovery-error` is set; earlier versions log at
  most a warning.
* In cluster mode, Garnet keeps older checkpoints while replicas may read them, so an earlier version may recover a checkpoint from before
  the log passed 2^47, and serve that older data.

Back up the checkpoint directory before any downgrade, and set `--fail-on-recovery-error` wherever an earlier version could be started on
the store by mistake.

:::