// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Record lifecycle triggers for Garnet's unified store. Implements <see cref="IRecordTriggers"/>
    /// to handle per-record cleanup on delete, eviction, flush, copy-to-tail, log truncation,
    /// and disk read for BfTree stubs (RangeIndex), and <see cref="ICompactionFunctions"/> to tell
    /// compaction which records to drop.
    /// </summary>
    public readonly struct GarnetRecordTriggers : IRecordTriggers, ICompactionFunctions
    {
        /// <summary>
        /// Cache size tracker for heap size accounting.
        /// Created before the store and initialized after via <c>CacheSizeTracker.Initialize</c>.
        /// May be <c>null</c> if memory tracking is disabled.
        /// </summary>
        internal readonly CacheSizeTracker cacheSizeTracker;

        /// <summary>
        /// Reference to the RangeIndexManager for BfTree lifecycle management.
        /// May be <c>null</c> if RangeIndex is not enabled.
        /// </summary>
        internal readonly RangeIndexManager rangeIndexManager;

        /// <summary>
        /// Reference to the VectorManager for Vector Set lifecycle management.
        /// May be <c>null</c> if Vector Sets are not enabled.
        /// </summary>
        internal readonly VectorManager vectorManager;

        /// <summary>
        /// Whether a failed write of the main log ends the process (<see cref="OnFlushFailed"/>), as it does in cluster mode. Otherwise the
        /// server keeps running: reads continue, and the operations that need the log written or evicted past the failed write fail.
        /// </summary>
        internal readonly bool endProcessOnFlushFailure;

        /// <summary>
        /// Whether <see cref="IsDeleted"/> reports a record whose expiration has passed, other than a Vector Set, as live, so that compaction copies
        /// it rather than drops it. Set only on the copy returned by <see cref="ForReplicaCompaction"/>.
        /// </summary>
        readonly bool keepExpiredRecords;

        /// <summary>
        /// Creates a GarnetRecordTriggers with a cache size tracker and optional RangeIndexManager.
        /// </summary>
        /// <param name="cacheSizeTracker">Cache size tracker for heap size accounting, or <c>null</c> if memory tracking is disabled.</param>
        /// <param name="rangeIndexManager">The RangeIndexManager, or <c>null</c> if RangeIndex is not enabled.</param>
        /// <param name="vectorManager">The VectorManager, or <c>null</c> if Vector Sets are not enabled.</param>
        /// <param name="endProcessOnFlushFailure">Whether a failed write of the main log ends the process; set in cluster mode, so that the
        /// cluster's coordinator can act on the node's exit, for example by promoting a replica.</param>
        public GarnetRecordTriggers(CacheSizeTracker cacheSizeTracker, RangeIndexManager rangeIndexManager, VectorManager vectorManager,
            bool endProcessOnFlushFailure = false)
        {
            this.cacheSizeTracker = cacheSizeTracker;
            this.rangeIndexManager = rangeIndexManager;
            this.vectorManager = vectorManager;
            this.endProcessOnFlushFailure = endProcessOnFlushFailure;
        }

        GarnetRecordTriggers(in GarnetRecordTriggers source, bool keepExpiredRecords)
            : this(source.cacheSizeTracker, source.rangeIndexManager, source.vectorManager, source.endProcessOnFlushFailure)
            => this.keepExpiredRecords = keepExpiredRecords;

        /// <summary>
        /// A copy of these triggers with which to compact a replica's store: its <see cref="IsDeleted"/> keeps records whose expiration has passed,
        /// other than Vector Sets. A replica expires a key only as its primary's log directs: when it replays an update that its primary made before
        /// the key expired, it applies the update to the key even if its own clock has passed the expiration. A key that the replica's compaction
        /// had dropped would be missing for that update.
        /// </summary>
        internal readonly GarnetRecordTriggers ForReplicaCompaction() => new(this, keepExpiredRecords: true);

        // Trigger gates: when EnableRangeIndexPreview=false (the default), GarnetServer
        // passes null in place of a manager, so these gates return false → Tsavorite skips
        // ALL trigger invocations entirely → zero per-operation cost on non-RangeIndex
        // workloads. Without this, every flush/evict/disk-read/CTT/truncate would invoke
        // our callback only to do an early-return on the RecordType check.

        /// <inheritdoc/>
        public bool CallOnFlush => rangeIndexManager != null;

        /// <inheritdoc/>
        public bool CallOnEvict => rangeIndexManager != null || vectorManager != null;

        /// <inheritdoc/>
        public bool CallOnDiskRead => rangeIndexManager != null || vectorManager != null;

        /// <inheritdoc/>
        public bool CallPostCopyToTail => rangeIndexManager != null;

        /// <inheritdoc/>
        public bool CallOnTruncate => rangeIndexManager != null;

        /// <inheritdoc/>
        public void OnDispose(ref LogRecord logRecord, DisposeReason reason)
        {
            if (!logRecord.DataHeader.ValueIsObject)
            {
                // Free BfTree and delete data files on key deletion.
                if (reason is DisposeReason.Deleted or DisposeReason.Expired && logRecord.DataHeader.RecordType == RangeIndexManager.RangeIndexRecordType)
                {
                    rangeIndexManager?.DisposeTreeUnderLock(logRecord.Key, logRecord.ValueSpan, deleteFiles: true);
                }

                // Request Vector Set cleanup when the index key is deleted.
                if (reason is DisposeReason.Deleted or DisposeReason.Expired && logRecord.DataHeader.RecordType == VectorManager.RecordType)
                {
                    vectorManager?.RequestDeletion(logRecord.KeyBytes, logRecord.ValueSpan);
                }
            }
        }

        /// <inheritdoc/>
        // Explicit no-op (rather than relying on the IRecordTriggers default) so that the call
        // through the TRecordTriggers generic constraint in StoreFunctions resolves here instead of
        // boxing this struct to dispatch the default interface method on disk-record disposal.
        public readonly void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason) { }

        /// <inheritdoc/>
        public readonly void OnFlush(ref LogRecord logRecord, long logicalAddress)
        {
            if (rangeIndexManager is null
                || logRecord.DataHeader.ValueIsObject
                || logRecord.DataHeader.RecordType != RangeIndexManager.RangeIndexRecordType)
                return;

            rangeIndexManager.SnapshotTreeForFlush(logRecord.Key, logRecord.ValueSpan, logicalAddress);
        }

        /// <inheritdoc/>
        public readonly void OnEvict(ref LogRecord logRecord, EvictionSource source)
        {
            if (!logRecord.DataHeader.ValueIsObject)
            {
                // Free BfTree on page eviction under exclusive lock.
                if (logRecord.DataHeader.RecordType == RangeIndexManager.RangeIndexRecordType)
                {
                    rangeIndexManager?.DisposeTreeUnderLock(logRecord.Key, logRecord.ValueSpan, deleteFiles: false);
                }

                // Drop DiskANN side of index
                if (logRecord.DataHeader.RecordType == VectorManager.RecordType)
                {
                    vectorManager?.RequestDropInMemoryIndex(logRecord.KeyBytes, logRecord.ValueSpan);
                }
            }
        }

        /// <inheritdoc/>
        public readonly void OnDiskRead(ref LogRecord logRecord)
        {
            if (!logRecord.DataHeader.ValueIsObject)
            {
                // Invalidate stale TreeHandle bytes on records loaded from disk.
                // RIPROMOTE PostCopyUpdater handles file pre-staging when this stub is later promoted.
                if (logRecord.DataHeader.RecordType == RangeIndexManager.RangeIndexRecordType)
                {
                    RangeIndexManager.InvalidateStub(logRecord.ValueSpan);
                }

                // Clear DiskANN index pointer so we'll recreate it on first touch
                if (logRecord.DataHeader.RecordType == VectorManager.RecordType)
                {
                    VectorManager.ClearIndexPointer(logRecord.ValueSpan);
                }
            }
        }

        /// <inheritdoc/>
        public readonly void OnRecovery(Guid checkpointToken)
        {
            rangeIndexManager?.SetRecoveredCheckpointToken(checkpointToken);
        }

        /// <inheritdoc/>
        public readonly void OnRecoverySnapshotRead(ref LogRecord logRecord)
        {
            if (!logRecord.DataHeader.ValueIsObject)
            {
                // Above-FUA-at-checkpoint stubs: pre-stage data.bftree from the checkpoint snapshot
                // file DURING recovery (snapshot files may be deleted post-recovery). Below-FUA
                // stubs are handled lazily by RIPROMOTE PostCopyUpdater on first access.
                if (rangeIndexManager is not null && logRecord.DataHeader.RecordType == RangeIndexManager.RangeIndexRecordType)
                {
                    RangeIndexManager.MarkRecoveredFromCheckpoint(logRecord.ValueSpan);
                    rangeIndexManager.RebuildFromSnapshotIfPending(logRecord.Key);
                }


                if (vectorManager is not null && !logRecord.Info.Tombstone)
                {
                    vectorManager.SanitizeAndTrackIngestedRecordIfApplicable(ref logRecord);
                }
            }
        }

        /// <inheritdoc/>
        public readonly void OnCheckpoint(CheckpointTrigger trigger, Guid checkpointToken)
        {
            if (rangeIndexManager == null && vectorManager == null)
                return;

            switch (trigger)
            {
                case CheckpointTrigger.VersionShift:
                    rangeIndexManager?.SetCheckpointBarrier(checkpointToken);
                    break;
                case CheckpointTrigger.FlushBegin:
                    rangeIndexManager?.SnapshotAllTreesForCheckpoint(checkpointToken);
                    rangeIndexManager?.ClearCheckpointBarrier();
                    ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Checkpoint_Pause_At_Flush_Begin);
                    break;
                case CheckpointTrigger.CheckpointCompleted:
                    vectorManager?.CheckpointCompleted();
                    break;
                case CheckpointTrigger.CheckpointFailed:
                    // Release the barrier set at VersionShift, which FlushBegin would have cleared - range index
                    // operations spin-wait on it, so an aborted checkpoint would block them indefinitely. Idempotent,
                    // so it is safe when the abort happened after FlushBegin or before the barrier was ever set.
                    //
                    // Deliberately does not call vectorManager.CheckpointCompleted(): that reclaims deletions, which
                    // is only safe once a checkpoint has made them recoverable. A failed checkpoint has not, so they
                    // must stay queued for the next successful one.
                    rangeIndexManager?.ClearCheckpointBarrier();
                    break;
            }
        }

        /// <inheritdoc/>
        public readonly void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress,
                                                              ref LogRecord dstLogRecord, long dstLogicalAddress)
            where TSourceLogRecord : ISourceLogRecord, allows ref struct
        {
            // Only act on RangeIndex records.
            // Check the SOURCE's RecordType, not the destination's: Tsavorite's
            // CopyReadsToTail / compaction CTT path allocates dst at tail and copies the
            // value bytes, but does NOT carry the RecordDataHeader.RecordType through. After
            // CTT, dst.RecordType == 0 by default. We must inspect src to recognize this is
            // a RangeIndex record, and explicitly propagate the RecordType to dst below
            // before the next Read-with-RangeIndex-cmd can pass the type-mismatch guard in
            // ReadMethods.CheckRecordTypeMismatch.
            if (rangeIndexManager is null
                || dstLogRecord.DataHeader.ValueIsObject
                || srcLogRecord.RecordType != RangeIndexManager.RangeIndexRecordType)
                return;

            // Propagate RecordType from src onto dst (CTT does not do this for us).
            // RecordDataHeader is a wrapper struct over the header pointer, so the setter
            // writes through to the underlying memory even on this struct value.
            var dstHeader = dstLogRecord.DataHeader;
            dstHeader.RecordType = RangeIndexManager.RangeIndexRecordType;

            var srcSpan = srcLogRecord.ValueSpan;
            var dstSpan = dstLogRecord.ValueSpan;
            ref readonly var srcStub = ref RangeIndexManager.ReadIndex(srcSpan);
            var srcHandle = srcStub.TreeHandle;

            if (srcHandle != nint.Zero)
            {
                // Live transfer: src had an active tree; dst inherited TreeHandle via byte-copy.
                // liveIndexes entry already exists for this key. Clear src.TreeHandle so a later
                // OnEvict on src does not free the tree the dst now owns.
                // NOTE: srcLogRecord.ValueSpan is the source's value span; the source record is
                //       still in the chain (TryCopyToTail does not unlink/seal the source). Mutating
                //       it in place is safe because the source is logically superseded by dst.
                RangeIndexManager.ClearTreeHandle(srcSpan);
            }
            else
            {
                // Disk source (post-eviction or post-OnDiskRead-invalidate): pre-stage data.bftree
                // from <srcAddr:x16>.flush.bftree, and register a pending entry so the next
                // checkpoint captures dst's content.
                if (srcLogicalAddress != Tsavorite.core.LogAddress.kInvalidAddress)
                    rangeIndexManager.PreStageAndRegisterPending(dstLogRecord.Key, srcLogicalAddress);
            }

            // Mark src as transferred-out so a later OnEvict/OnFlush on the stale source does not
            // remove the liveIndexes entry now owned by dst (live case) or by the pending
            // registration (cold case), and does not snapshot a stale view.
            RangeIndexManager.SetTransferredFlag(srcSpan);

            // Dst is a freshly copied record at the tail. Clear IsFlushed so subsequent reads
            // don't loop through PromoteToTail again.
            RangeIndexManager.ClearFlushedFlag(dstSpan);
        }

        /// <inheritdoc/>
        public readonly void OnTruncate(long newBeginAddress)
        {
            rangeIndexManager?.OnTruncateImpl(newBeginAddress);
        }

        /// <inheritdoc/>
        public readonly void OnFlushFailed(TsavoriteFlushFailedException exception)
        {
            // A cluster node ends its process, which a cluster coordinator can act on, for example by promoting a replica; a node that stayed
            // up would keep its slots but could not write. A standalone server keeps serving reads, and fails the operations that need the log
            // written or evicted past the failed write.
            if (endProcessOnFlushFailure)
                Environment.FailFast($"Ending the process, because it runs in cluster mode and a write of its main log failed: {exception.Message}", exception);
        }

        /// <inheritdoc/>
        /// <remarks>
        /// <para>A record whose expiration has passed is logically absent, so compaction drops it as it drops a deleted record, with two exceptions.</para>
        /// <para>A range index is copied. Compaction drops a record without <see cref="OnDispose"/>, which is what releases a range index's tree
        /// and deletes its files; a copy leaves them for a later deletion or in-memory expiration to release.</para>
        /// <para>A replica copies every other record but a Vector Set (see <see cref="ForReplicaCompaction"/>). The checkpoint that follows a
        /// compaction removes an expired Vector Set's elements by the node's own clock, replica or not; a copy of its index record would queue
        /// its context for cleanup again at each later compaction, after the context may have been issued to another Vector Set, whose elements
        /// that cleanup would then remove.</para>
        /// </remarks>
        public readonly bool IsDeleted<TSourceLogRecord>(in TSourceLogRecord logRecord)
            where TSourceLogRecord : ISourceLogRecord
        {
            var recordType = logRecord.RecordType;

            // Compaction may drop this record, so have the Vector Set's liveness checked when the next checkpoint completes
            if (vectorManager is not null && recordType == VectorManager.RecordType)
            {
                vectorManager.VectorSetPotentiallyDeleted(logRecord.KeyBytes, logRecord.ValueSpan);
            }

            return recordType switch
            {
                RangeIndexManager.RangeIndexRecordType => false,
                VectorManager.RecordType => LogRecordUtils.CheckExpiry(in logRecord),
                _ => !keepExpiredRecords && LogRecordUtils.CheckExpiry(in logRecord),
            };
        }
    }
}