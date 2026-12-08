// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using static Tsavorite.core.LogAddress;

namespace Tsavorite.core
{
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        private enum LatchDestination
        {
            CreateNewRecord,
            NormalProcessing,
            Retry
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static LogRecord WriteNewRecordInfo<TKey>(TKey key, AllocatorBase<TStoreFunctions, TAllocator> log, long logicalAddress, long physicalAddress,
            in RecordSizeInfo sizeInfo, bool inNewVersion, long previousAddress)
            where TKey : IKey, allows ref struct
        {
            var logRecord = log._wrapper.CreateLogRecord(logicalAddress, physicalAddress);
            logRecord.InitializeHeadersForNewRecord(inNewVersion, previousAddress);
            log._wrapper.InitializeRecord(key, logicalAddress, in sizeInfo, ref logRecord);
            Debug.Assert(logRecord.AllocatedSize == sizeInfo.AllocatedInlineRecordSize, $"Framed record length {logRecord.AllocatedSize} does not match the allocated size {sizeInfo.AllocatedInlineRecordSize}");
            return logRecord;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void OnDispose(ref LogRecord logRecord, DisposeReason disposeReason) => hlog.OnDispose(ref logRecord, disposeReason);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason disposeReason) => hlog.OnDisposeDiskRecord(ref logRecord, disposeReason);

        /// <summary>
        /// This is a wrapper for checking the record's version instead of just peeking at the latest record at the tail of the bucket.
        /// By calling with the address of the traced record, we can prevent a different key sharing the same bucket from deceiving 
        /// the operation to think that the version of the key has reached v+1 and thus to incorrectly update in place.
        /// </summary>
        /// <param name="logicalAddress">The logical address of the traced record for the key</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsRecordVersionNew(long logicalAddress)
        {
            HashBucketEntry entry = new() { word = logicalAddress };
            return IsEntryVersionNew(ref entry);
        }

        /// <summary>
        /// Check the version of the passed-in entry. 
        /// The semantics of this function are to check the tail of a bucket (indicated by entry), so we name it this way.
        /// </summary>
        /// <param name="entry">the last entry of a bucket</param>
        /// <returns></returns>
        [MethodImpl(MethodImplOptions.NoInlining)]  // Called only if in PREPARE, so don't inline for the usual case
        private bool IsEntryVersionNew(ref HashBucketEntry entry)
        {
            // A version shift can only happen in an address after the checkpoint starts, as v_new threads RCU entries to the tail.
            if (entry.Address < _hybridLogCheckpoint.info.startLogicalAddress)
                return false;

            // Read cache entries are not in new version
            if (UseReadCache && entry.IsReadCache)
                return false;

            // If the record is in memory, check if it has the new version bit set
            if (entry.Address < hlogBase.HeadAddress)
                return false;
            return LogRecord.GetInfo(hlogBase.GetPhysicalAddress(entry.Address)).IsInNewVersion;
        }

        // Can only elide the record if it is the tail of the tag chain (i.e. is the record in the hash bucket entry) and its
        // PreviousAddress does not point to a valid record. Otherwise an earlier record for this key could be reachable again.
        // Also, it cannot be elided if it is frozen due to checkpointing.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call CanElide() for readcache records");
            // Elision releases the record's key as well as its value
            return stackCtx.hei.Address == stackCtx.recSrc.LogicalAddress && srcRecordInfo.PreviousAddress < hlogBase.BeginAddress
                        && !IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcRecordInfo, releasesKey: true);
        }

        /// <summary>
        /// Re-check, once the new record is allocated, a decision to elide the source record.
        /// </summary>
        /// <remarks>
        /// Allocating at the tail may refresh the epoch while it waits to turn the page. ReadOnlyAddress may then have moved past the source,
        /// letting another thread start flushing its page, or a checkpoint may have frozen it, after <see cref="CanElide"/> was checked; eliding
        /// the source would release heap fields that the flush or checkpoint has yet to write. A record allocated at the tail lies above the
        /// source, so the new record can be linked behind the source instead. A free or retried record may lie below the source, which only
        /// elision allows, but taking it does not refresh the epoch.
        /// </remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool CanStillElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo, long newLogicalAddress)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            => newLogicalAddress <= stackCtx.hei.Address || CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcRecordInfo);

        // If the record is in a checkpoint range, it must not be modified. If it is in the fuzzy region, it can only be modified
        // if it is a new record. A heap field that a flush may still be reading must not be released either (see IsFlushPending);
        // releasesKey says whether the caller releases the record's key as well as its value.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo, bool releasesKey)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call IsFrozen() for readcache records");
            return (sessionFunctions.Ctx.IsInV1
                        && (stackCtx.recSrc.LogicalAddress <= _hybridLogCheckpoint.info.startLogicalAddress     // In checkpoint range
                            || !srcRecordInfo.IsInNewVersion))                                                  // In fuzzy region and an old version
                   || IsFlushPending(ref stackCtx, releasesKey);
        }

        /// <summary>
        /// Whether a read-only flush may still be reading a heap field that the caller would release from the main-log source record of
        /// <paramref name="stackCtx"/>: its value, and also its key if <paramref name="releasesKey"/>.
        /// </summary>
        /// <remarks>
        /// The flush copies a range of records and then looks up each copied record's objects in the live <see cref="ObjectIdMap"/>, so such a
        /// record must keep its heap fields until the flush has done so. Releasing them in between makes the flush write no object for a record
        /// whose copy says it has one, which corrupts the page's objects when it is read back. Only the fields the caller releases matter: a
        /// deletion (<see cref="DisposeReason.Deleted"/>) releases only the value, so a record with an inline value is disposed (and its triggers
        /// run) as usual even if its key is held out of line, while elision also releases the key. A record at or above
        /// ReadOnlyAddress is not being flushed: a flush that covers it starts only once this operation releases or refreshes the epoch, and so
        /// copies the record after any change made here.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsFlushPending(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, bool releasesKey)
        {
            var dataHeader = new LogRecord(stackCtx.recSrc.PhysicalAddress).DataHeader;
            return (releasesKey ? dataHeader.RecordHasObjects : !dataHeader.ValueIsInline) && hlogBase.IsFlushReadingHeapFields(stackCtx.recSrc.LogicalAddress);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long GetMinRevivifiableAddress()
            => RevivificationManager.GetMinRevivifiableAddress(hlogBase.GetTailAddress(), hlogBase.ReadOnlyAddress);

        /// <summary>
        /// The lowest address at which a free record may be added to the free record pool or taken from it. Reusing a free record links
        /// it into a tag chain without a record at the tail, so it must be at or above <see cref="lastIndexCheckpointStartAddress"/>:
        /// recovery does not re-index records below that address.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long GetMinFreeRecordAddress()
        {
            var minAddress = GetMinRevivifiableAddress();
            var indexCheckpointStartAddress = lastIndexCheckpointStartAddress;
            return indexCheckpointStartAddress > minAddress ? indexCheckpointStartAddress : minAddress;
        }

        /// <summary>
        /// Dispose the resources of an in-memory source record that a newly-CAS'd record has just superseded, unless an
        /// ongoing checkpoint or flush has frozen it.
        /// </summary>
        /// <remarks>
        /// Disposal clears the record's heap fields, which returns the value's <see cref="ObjectIdMap"/> slot to that page's
        /// free list for reuse by another record. Snapshot and read-only flushes read object ids from their page copy but resolve
        /// them against the live map, so disposing a frozen record lets the flush serialize a freed - or recycled, and therefore
        /// unrelated - object in its place, or none at all. A frozen record must keep its value until the checkpoint or flush has
        /// captured it; the value is then accounted for and released when the page is evicted.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void OnDisposeSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, logRecord.Info, releasesKey: false))
                return;
            OnDispose(ref logRecord, DisposeReason.Deleted);
        }

        /// <summary>
        /// Tombstone and dispose an in-memory source record that an RMW leaves in place as logically absent: an expired record it is
        /// about to replace, or an elidable record it deletes outright. Does nothing to a record an ongoing checkpoint has frozen.
        /// </summary>
        /// <remarks>
        /// Disposal clears the record's expiration along with its value, yet the record stays the latest for its key until a new
        /// record is CAS'd in, and the RMW may end without one: NeedInitialUpdate or InitialUpdater may decline, or allocation or the
        /// CAS may fail and the RMW retry. The tombstone keeps the record logically absent on every such path, which is right only
        /// because the record is already absent. A live record that the RMW replaces with a tombstone record is disposed by
        /// <see cref="OnDisposeSupersededSource"/> once that record is CAS'd in, so a retry still finds it live. A frozen record
        /// keeps its value and expiration, so it remains expired.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void OnDisposeExpiredSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, logRecord.Info, releasesKey: false))
                return;

            // Tombstone first so the record is never live with its value cleared
            logRecord.InfoRef.SetTombstone();
            OnDispose(ref logRecord, DisposeReason.Deleted);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // The record has been CAS'd out of the hashtable or elided from the chain, so add it to the free list.
            Debug.Assert(logRecord.Info.IsClosed, "Expected a Closed record in TryTransferToFreeList");

            // If its address is not revivifiable, leave it undisposed for the caller.
            if (logicalAddress < GetMinFreeRecordAddress())
                return false;

            return DisposeAndTryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, logicalAddress, ref logRecord);
        }

        /// <summary>
        /// Dispose a record that is out of its tag chain for reuse and try to add it to the free list. The record is disposed whether or not
        /// the free list takes it.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool DisposeAndTryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Application-level dispose (storeFunctions.OnDispose) was already called at the delete site.
            // Call hlog.OnDispose with RevivificationFreeList to clear the key for freelist reuse
            // (Deleted reason passes clearKey=false, but freelist reuse needs the key space cleared).
            OnDispose(ref logRecord, DisposeReason.RevivificationFreeList);

            return RevivificationManager.TryAdd(logicalAddress, ref logRecord, ref sessionFunctions.Ctx.RevivificationStats);
        }

        /// <summary>
        /// Release a source record that a new record has elided from its tag chain and that has been Sealed and Invalidated.
        /// </summary>
        /// <remarks>
        /// Eviction skips Invalid records, so this releases all the heap the record still holds, exactly once: for reuse if it may go to the
        /// free list, else as <see cref="DisposeReason.Elided"/>.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void FreeElidedRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (RevivificationManager.UseFreeRecordPool && logicalAddress >= GetMinFreeRecordAddress())
                _ = DisposeAndTryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, logicalAddress, ref logRecord);
            else
                OnDispose(ref logRecord, DisposeReason.Elided);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]      // Do not try to inline this, to keep TryAllocateRecord lean
        bool TryTakeFreeRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, in RecordSizeInfo sizeInfo, long minRevivAddress,
                    out long logicalAddress, out long physicalAddress)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Caller checks for UseFreeRecordPool
            if (RevivificationManager.TryTake(sizeInfo.ActualInlineRecordSize, minRevivAddress, out logicalAddress, ref sessionFunctions.Ctx.RevivificationStats))
            {
                var logRecord = hlog.CreateLogRecord(logicalAddress);
                Debug.Assert(logRecord.Info.IsSealed, "TryTakeFreeRecord: recordInfo should still have the revivification Seal");

                // Preserve the Sealed bit due to checkpoint/recovery; see RecordInfo.WriteInfo.
                physicalAddress = logRecord.physicalAddress;
                return true;
            }

            // No free record available.
            logicalAddress = physicalAddress = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SetRecordInvalid(long logicalAddress)
        {
            // This is called on exception recovery for a newly-inserted record.
            var localLog = IsReadCache(logicalAddress) ? readcacheBase : hlogBase;
            LogRecord.GetInfoRef(localLog.GetPhysicalAddress(logicalAddress)).SetInvalid();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CASRecordIntoChain(long newLogicalAddress, ref LogRecord newLogRecord, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            // Latch-free read cache: the only structural CAS is on the hash-table entry. The new record's PreviousAddress is
            // already the first main-log address (recSrc.LatestLogicalAddress), so CAS'ing it into the hash entry atomically
            // commits the record and *detaches* (drops) any read-cache prefix from the reachable chain. We never splice into
            // the read-cache/main-log boundary (no interior-record CAS). Dropped read-cache records are orphaned and reclaimed
            // by ReadCacheEvict when their page is closed. This keeps the head monotonic (it only advances to the new record,
            // never back to a superseded read-cache address), which is what makes the operation correct without a bucket latch.
            var result = stackCtx.hei.TryCAS(newLogicalAddress);
            if (result)
                newLogRecord.InfoRef.UnsealAndValidate();
            return result;
        }

        // Called after BlockAllocate or anything else that could shift HeadAddress, to return false for RETRY as needed.
        // The caller still rechecks that the BlockAllocated address is above the position it will insert at.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool VerifyInMemoryAddresses(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            // If we have an in-memory source that fell below HeadAddress, return false and the caller will RETRY_LATER.
            // (We no longer need to guard the read-cache prefix boundary here: with the latch-free design nothing
            // consumes the boundary after FindInReadCache - the update detaches and the promotion head-inserts via the
            // hash-entry CAS, which itself fails if the prefix was concurrently evicted and the head changed.)
            // Read-cache source addresses carry a flag bit; HeadAddress is an absolute allocator address.
            return !(stackCtx.recSrc.HasInMemorySrc && AbsoluteAddress(stackCtx.recSrc.LogicalAddress) < stackCtx.recSrc.AllocatorBase.HeadAddress);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindOrCreateTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);
            if (!TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            internalStatus = OperationStatus.NOTFOUND;
            if (!FindTag(ref stackCtx.hei) || !TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindTagAndTryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Ephemeral must lock the bucket before traceback, to prevent revivification from yanking the record out from underneath us.
            // Manual locking already automatically locks the bucket. hei already has the key's hashcode.
            internalStatus = OperationStatus.NOTFOUND;
            if (!FindTag(ref stackCtx.hei) || !TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the record in hei.entry may have been elided, so make sure we don't have a stale address in hei.entry.
            stackCtx.hei.SetToCurrent();
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }


        // Note: We do not currently consider this reuse for mid-chain records (records past the HashBucket), because TracebackForKeyMatch would need
        //  to return the next-higher record whose .PreviousAddress points to this one, *and* we'd need to make sure that record was not revivified out.
        //  Also, we do not consider this in-chain reuse for records with different keys, because we don't get here if the keys don't match.
        [MethodImpl(MethodImplOptions.NoInlining)]  // Do not inline, to keep caller lean
        private void HandleRecordElision<TInput, TOutput, TContext, TSessionFunctionsWrapper>(
            TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord srcLogRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // The record was already disposed at the delete site (OnDispose with DisposeReason.Deleted), which released its value and optionals.
            // Its key, which may be overflow, is released here if the record leaves the chain for good; eviction skips Invalid records.

            if (!RevivificationManager.IsEnabled)
            {
                // We are not doing revivification, so we just want to remove the record from the tag chain so we don't potentially do an IO later for key 
                // traceback. If we succeed, we need to SealAndInvalidate. It's fine if we don't succeed here; this is just tidying up the HashBucket. 
                if (stackCtx.hei.TryElide())
                {
                    srcLogRecord.InfoRef.SealAndInvalidate();
                    OnDispose(ref srcLogRecord, DisposeReason.Elided);
                }
                return;
            }

            if (RevivificationManager.UseFreeRecordPool)
            {
                // For non-FreeRecordPool revivification, we leave the record in as a normal tombstone so we can revivify it in the chain for the same key.
                // For FreeRecord Pool we must first Seal here, even if we're using the LockTable, because the Sealed state must survive this Delete() call.
                // We invalidate it also for checkpoint/recovery consistency (this removes Sealed bit so Scan would enumerate records that are not in any
                // tag chain--they would be in the freelist if the freelist survived Recovery), but we restore the Valid bit if it is returned to the chain,
                // which due to epoch protection is guaranteed to be done before the record can be written to disk and violate the "No Invalid records in
                // tag chain" invariant.
                srcLogRecord.InfoRef.SealAndInvalidate();

                // TODO: Reviv stats are added to SessionFunction's stats and not revivification manager - check why
                Debug.Assert(stackCtx.recSrc.LogicalAddress < hlogBase.ReadOnlyAddress || srcLogRecord.Info.Tombstone, $"Unexpected loss of Tombstone; Record should have been XLocked or SealInvalidated. RecordInfo: {srcLogRecord.Info.ToString()}");

                // Try to CAS the record out of the hashtable.
                if (!stackCtx.hei.TryElide())
                {
                    // Leave this in the chain as a normal Tombstone; we aren't going to add a new record so we can't leave this one sealed.
                    srcLogRecord.InfoRef.UnsealAndValidate();
                    return;
                }

                // A record that may be reused is disposed before it is offered to the free list, whether or not the free list takes it. That clears
                // an overflow key, so such a record no longer holds its key and must not go back into its chain.
                var disposed = stackCtx.recSrc.LogicalAddress >= GetMinFreeRecordAddress();
                var keyIsOverflow = srcLogRecord.DataHeader.KeyIsOverflow;
                if (disposed && DisposeAndTryAddToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, stackCtx.recSrc.LogicalAddress, ref srcLogRecord))
                    return;

                if (RevivificationManager.restoreDeletedRecordsIfBinIsFull && !(disposed && keyIsOverflow))
                {
                    // The record was not added to the freelist, but was elided. See if we can put it back in as a normal Tombstone. Since we just
                    // elided it and the elision criteria is that it is the only above-BeginAddress record in the chain, and elision sets the
                    // HashBucketEntry.word to 0, it means we do not expect any records for this key's tag to exist after the elision. Therefore,
                    // we can re-insert the record iff the HashBucketEntry's address is <= kTempInvalidAddress.
                    stackCtx.hei = new(stackCtx.hei.hash);
                    FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);

                    if (stackCtx.hei.entry.Address <= kTempInvalidAddress && stackCtx.hei.TryCAS(stackCtx.recSrc.LogicalAddress))
                    {
                        srcLogRecord.InfoRef.UnsealAndValidate();
                        return;
                    }
                }

                // The record stays out of the chain, so release what it still holds.
                if (!disposed)
                    OnDispose(ref srcLogRecord, DisposeReason.Elided);
            }
        }
    }
}