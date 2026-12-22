---
id: compaction
sidebar_label: Compaction
title: Log Compaction
---

When Garnet is configured to run with storage using `EnableStorageTier` or `--storage-tier`, data that does not fit in memory will spill to disk storage.
Data on disk is split into segments, with one physical file per segment. The size of each main-log segment is configured using `SegmentSize` or `--segment`,
and the size of each object-log segment is configured using `ObjectLogSegmentSize` or `--object-log-segment`.

File segments continue to get created and added over time, so we need a way to delete older segments. This is where compaction comes in.

## Triggering Compaction

You can configure `CompactionFrequencySecs` or `--compaction-freq`, which creates a task that wakes up every so often to try compaction. If the number
of segments on disk exceeds `CompactionMaxSegments` or `--compaction-max-segments`, compaction runs using the specified strategy so that we end up with
at most `CompactionMaxSegments` active segments. The oldest segments are our chosen candidates for compaction.


## Compaction Strategy

The candidate segments for compaction are processed using some strategy, specified using the 
`CompactionType` or `--compaction-type` switch. Available options are:
* None: No compaction is performed.
* Shift: The inactive segments are simply marked as ready for deletion.
* Scan: The entire log is scanned to check which records in the candidate segments to be compacted are "live", and these live records are copied to the tail of the log (in memory). When range indexes are enabled, Garnet runs Lookup compaction in place of Scan, and logs a warning the first time it does: Scan compaction copies each record from a temporary copy, from which a range index cannot be transferred.
* Lookup: For every record in the candidate segments to be compacted, we perform a random lookup to check if it is live. As before, the live records are copied to the tail of the log (in memory).

Scan compaction copies the records of the range it compacts into a temporary store in memory. If they need more than that store's memory (about 16 GiB), the compaction stops with an error rather than lose records; use Lookup compaction for such a log. When compaction runs at a checkpoint (without `--compaction-freq`), that checkpoint fails too.

## Segment Deletion

After the compaction strategy is applied on the candidate segments, they are inactive and eligible for deletion. However, the inactive segments are not 
immediately deleted from disk by default, since doing so can cause data loss in case the server crashes before taking the next checkpoint (and the AOF is disabled).
Instead, the next checkpoint will automatically cause the deletion of the inactive segments.

In case you are not taking checkpoints and want to force the physical deletion of inactive segments immediately after the compaction strategy is applied, you can specify
the override `CompactionForceDelete` or `--compaction-force-delete` switch. Note that this option can cause data loss when we recover to the previous 
checkpoint, in case the AOF is disabled.

## Compaction and the Log Address Space

Compaction is also what lets the log keep growing. The main log can hold at most 2^47 bytes (128 TiB) between its oldest live records and its tail, and
writes are refused as the log approaches that span, until compaction moves the start of the log forward. See [Log Address Space](log-address-space.md).
