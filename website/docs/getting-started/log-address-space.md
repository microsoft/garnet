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

The hash index, and the link from each record to the previous record of its hash chain, store only the low 47 bits of an address. Those
bits identify an address exactly as long as every address that the index can refer to lies within 2^47 bytes. So the store keeps every
address that the index refers to between the **index floor** and the index floor plus 2^47:

* **Index floor**: the lowest address that the index may refer to. Garnet raises it to BeginAddress with an **index cleanup**, which
  removes the index entries for records below BeginAddress. An index cleanup scans the whole hash index and empties the read cache, so
  Garnet runs one only when BeginAddress has advanced far enough to matter (see [Index cleanup](#index-cleanup)).
* **Live span**: TailAddress minus BeginAddress, the span of addresses that hold the store's data.

Moving BeginAddress forward is therefore what lets the log continue: compaction copies the live records from the oldest part of the log
to the tail and then moves BeginAddress past them, and the next index cleanup raises the index floor, and with it every limit below.
[Stored-Address Expansion](../dev/tsavorite/stored-address-expansion.md) describes how the store reads those 47-bit addresses back.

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
  small enough that its copies always fit, even while writes continue. `Scan` compaction does not yet keep each copied record's ETag,
  expiration or type, and can lose records when one compaction's range holds more than about 16 GiB of live data. `Shift` moves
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
123,000 segment files. If the process runs out of open files, a page write fails, and the store stalls: writes stop once its memory is
full, and the server must be restarted. For a store with a large live span, either:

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

Garnet runs an index cleanup in the background:

* when BeginAddress enters a later 16 TiB period than the index floor, so the index floor stays within 16 TiB of BeginAddress; and
* when a write is refused and a cleanup would raise the allocation limit, that is, when BeginAddress is at least a page above the index floor.

Compaction also runs an index cleanup between its steps when it needs room for its copies.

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