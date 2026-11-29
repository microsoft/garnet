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
        // It must also be at or above ReadOnlyAddress. Eliding a record invalidates or tombstones it in memory only: a flushed record would
        // keep an image that reads as live with no newer record of its key in front of it, so recovery, compaction, and lookup scans would
        // bring it back. A record that this operation finds at or above ReadOnlyAddress has not been flushed, and cannot be until the
        // operation refreshes its epoch: a read-only shift publishes ReadOnlyAddress before the epoch bump whose action starts the flush.
        // So the invalidation reaches the record's image, as an in-place update does, provided nothing refreshes the epoch before it;
        // callbacks must not. An operation that allocates or runs callbacks between this check and the elision checks again just before
        // it elides (CancelElisionIfSourceIsReadOnly).
        // Also, it cannot be elided if it is frozen due to checkpointing.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call CanElide() for readcache records");
            return stackCtx.hei.Address == stackCtx.recSrc.LogicalAddress && srcRecordInfo.PreviousAddress < hlogBase.BeginAddress
                        && stackCtx.recSrc.LogicalAddress >= hlogBase.ReadOnlyAddress
                        && !IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcRecordInfo);
        }

        // If the record is in a checkpoint range, it must not be modified. If it is in the fuzzy region, it can only be modified
        // if it is a new record.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, RecordInfo srcRecordInfo)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            Debug.Assert(!stackCtx.recSrc.HasReadCacheSrc, "Should not call IsFrozen() for readcache records");
            return sessionFunctions.Ctx.IsInV1
                        && (stackCtx.recSrc.LogicalAddress <= _hybridLogCheckpoint.info.startLogicalAddress     // In checkpoint range
                            || !srcRecordInfo.IsInNewVersion);                                                  // In fuzzy region and an old version
        }

        /// <summary>
        /// Called just before the CAS of a new record that was to bypass its source (<see cref="AllocateOptions.elideSourceRecord"/>), so it
        /// carries the source's PreviousAddress. If ReadOnlyAddress has passed the source since <see cref="CanElide"/> accepted it, cancels the
        /// bypass and links the new record to the source instead: the source stays in its chain, and the caller's code after the CAS takes its
        /// non-bypass path.
        /// </summary>
        /// <remarks>
        /// A source still at or above ReadOnlyAddress here cannot be flushed before the caller invalidates it after the CAS, by the argument
        /// at <see cref="CanElide"/>. One below it may already have been flushed while valid, if this operation's epoch was refreshed since
        /// CanElide. Nothing should refresh it in between: TryAllocateRecord retries an operation whose allocation refreshed the epoch, and
        /// callbacks must not refresh it. This check keeps the bypass safe if either ever does. Keeping a source that could still have been
        /// elided is only conservative: another thread may have shifted ReadOnlyAddress without this operation refreshing, and the flush
        /// that shift starts then waits for this thread.
        /// </remarks>
        /// <returns>False if the new record cannot follow the source because it is not above it, which a record reused from the free list or
        /// from an earlier attempt can be: a planned bypass lets TryAllocateRecord reuse an address below the source. The caller then discards
        /// the new record as it does after a failed CAS, and the retry does not plan the bypass.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool CancelElisionIfSourceIsReadOnly(ref AllocateOptions allocOptions, ref RecordInfo newRecordInfo, long newLogicalAddress,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            => !allocOptions.elideSourceRecord || stackCtx.recSrc.LogicalAddress >= hlogBase.ReadOnlyAddress
                || RestoreCanceledElisionLink(ref allocOptions, ref newRecordInfo, newLogicalAddress, ref stackCtx);

        /// <summary>
        /// Cold path of <see cref="CancelElisionIfSourceIsReadOnly(ref AllocateOptions, ref RecordInfo, long, ref OperationStackContext{TStoreFunctions, TAllocator})"/>:
        /// ReadOnlyAddress has passed the source. Cancels the bypass and restores the new record's PreviousAddress to the source, as
        /// WriteNewRecordInfo set it, unless the new record is not above the source.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static bool RestoreCanceledElisionLink(ref AllocateOptions allocOptions, ref RecordInfo newRecordInfo, long newLogicalAddress,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            allocOptions.elideSourceRecord = false;
            if (newLogicalAddress <= stackCtx.recSrc.LatestLogicalAddress)
                return false;
            newRecordInfo.PreviousAddress = stackCtx.recSrc.LatestLogicalAddress;
            return true;
        }

        /// <summary>
        /// Called just before an RMW deletes its source in place with no new record to replace it: after <see cref="RMWAction.ExpireAndStop"/>,
        /// or after <see cref="RMWAction.ExpireAndResume"/> when NeedInitialUpdate declines. If ReadOnlyAddress has passed the source since
        /// <see cref="CanElide"/> accepted it, cancels the elision. The caller then writes a tombstone record in front of the source, as it does
        /// for a source that was read-only from the start.
        /// </summary>
        /// <remarks>
        /// NeedCopyUpdate runs between CanElide and this check, and for ExpireAndResume so do the source's delete trigger and
        /// NeedInitialUpdate. None of them may refresh the epoch; this check keeps the deletion safe if one does. The source's flush may then
        /// have written it while it was live, and a tombstone set in place in memory would never reach that image. A tombstone record in front
        /// of the source does: recovery, compaction, and lookup scans find it as the key's newer record.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CancelElisionIfSourceIsReadOnly(ref AllocateOptions allocOptions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            if (allocOptions.elideSourceRecord && stackCtx.recSrc.LogicalAddress < hlogBase.ReadOnlyAddress)
                allocOptions.elideSourceRecord = false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long GetMinRevivifiableAddress()
            => RevivificationManager.GetMinRevivifiableAddress(hlogBase.GetTailAddress(), hlogBase.ReadOnlyAddress);

        /// <summary>
        /// Dispose the resources of an in-memory source record that a newly-CAS'd record has just superseded, unless an
        /// ongoing checkpoint has frozen it.
        /// </summary>
        /// <remarks>
        /// Disposal clears the record's heap fields, which returns the value's <see cref="ObjectIdMap"/> slot to that page's
        /// free list for reuse by another record. The snapshot flush reads object ids from its page copy but resolves them
        /// against the live map, so disposing a frozen record lets the flush serialize a freed - or recycled, and therefore
        /// unrelated - object in its place. A frozen record must keep its value until the checkpoint has captured it; the
        /// value is then accounted for and released when the page is evicted.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void OnDisposeSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, logRecord.Info))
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
            if (IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, logRecord.Info))
                return;

            // Tombstone first so the record is never live with its value cleared
            logRecord.InfoRef.SetTombstone();
            OnDispose(ref logRecord, DisposeReason.Deleted);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private (bool elided, bool added) TryElideAndTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Try to CAS out of the hashtable and if successful, add it to the free list.
            Debug.Assert(logRecord.Info.IsSealed, "Expected a Sealed record in TryElideAndTransferToFreeList");

            if (!stackCtx.hei.TryElide())
                return (false, false);

            return (true, TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, stackCtx.recSrc.LogicalAddress, ref logRecord));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, long logicalAddress, ref LogRecord logRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // The record has been CAS'd out of the hashtable or elided from the chain, so add it to the free list.
            Debug.Assert(logRecord.Info.IsClosed, "Expected a Closed record in TryTransferToFreeList");

            // If its address is not revivifiable, just leave it orphaned and invalid.
            if (logicalAddress < GetMinRevivifiableAddress())
                return false;

            // Application-level dispose (storeFunctions.OnDispose) was already called at the delete site.
            // Call hlog.OnDispose with RevivificationFreeList to clear the key for freelist reuse
            // (Deleted reason passes clearKey=false, but freelist reuse needs the key space cleared).
            OnDispose(ref logRecord, DisposeReason.RevivificationFreeList);

            return RevivificationManager.TryAdd(logicalAddress, ref logRecord, ref sessionFunctions.Ctx.RevivificationStats);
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
            AfterTagLookupTestHook(stackCtx.hei.hash);
            if (!TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the slot may have changed: the record in hei.entry may have been
            // elided, and the slot then taken for another tag. Re-read it, and repeat the lookup unless it still holds this key's tag.
            if (!stackCtx.hei.TrySetToCurrent())
                return UnlockXToRepeatTagLookup<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus);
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
            if (!FindTag(ref stackCtx.hei))
                return false;
            AfterTagLookupTestHook(stackCtx.hei.hash);
            if (!TryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the slot may have changed: the record in hei.entry may have been
            // elided, and the slot then taken for another tag. Re-read it, and repeat the lookup unless it still holds this key's tag.
            if (!stackCtx.hei.TrySetToCurrent())
                return UnlockXToRepeatTagLookup<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus);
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
            if (!FindTag(ref stackCtx.hei))
                return false;
            AfterTagLookupTestHook(stackCtx.hei.hash);
            if (!TryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus))
                return false;

            // Between the time we found the tag and the time we locked the bucket the slot may have changed: the record in hei.entry may have been
            // elided, and the slot then taken for another tag. Re-read it, and repeat the lookup unless it still holds this key's tag; a read that
            // copies its record to the tail or the read cache inserts into this slot.
            if (!stackCtx.hei.TrySetToCurrent())
                return UnlockSToRepeatTagLookup<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out internalStatus);
            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            return true;
        }

        /// <summary>
        /// Cold path of the lock helpers above: the slot found before the exclusive latch no longer holds the key's tag. Releases an ephemeral
        /// latch (a transactional session keeps its lock) and returns false with RETRY_NOW, so the operation repeats its lookup.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static bool UnlockXToRepeatTagLookup<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            EphemeralXUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
            internalStatus = OperationStatus.RETRY_NOW;
            return false;
        }

        /// <summary>
        /// Cold path of <c>FindTagAndTryEphemeralSLock</c>: the slot found before the shared latch no longer holds the key's tag. Releases
        /// an ephemeral latch (a transactional session keeps its lock) and returns false with RETRY_NOW, so the operation repeats its lookup.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static bool UnlockSToRepeatTagLookup<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out OperationStatus internalStatus)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
            internalStatus = OperationStatus.RETRY_NOW;
            return false;
        }

        /// <summary>Test only, compiled out of Release builds: invokes <c>testAfterTagLookup</c> between a lock helper's tag lookup and its latch.</summary>
        [Conditional("DEBUG")]
        private void AfterTagLookupTestHook(long keyHash)
        {
#if DEBUG
            testAfterTagLookup?.Invoke(keyHash);
#endif
        }

#if DEBUG
        /// <summary>Test only, DEBUG builds only: if set, the lock helpers above invoke it with the key's hash after finding or creating its tag and
        /// before latching its bucket, so a test can change the slot in that window.</summary>
        internal System.Action<long> testAfterTagLookup;
#endif


        // Note: We do not currently consider this reuse for mid-chain records (records past the HashBucket), because TracebackForKeyMatch would need
        //  to return the next-higher record whose .PreviousAddress points to this one, *and* we'd need to make sure that record was not revivified out.
        //  Also, we do not consider this in-chain reuse for records with different keys, because we don't get here if the keys don't match.
        [MethodImpl(MethodImplOptions.NoInlining)]  // Do not inline, to keep caller lean
        private void HandleRecordElision<TInput, TOutput, TContext, TSessionFunctionsWrapper>(
            TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref LogRecord srcLogRecord)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Record was already disposed at the delete site (OnDispose with DisposeReason.Deleted).
            // Heap fields and optionals are already cleared. This method only handles chain management.

            if (!RevivificationManager.IsEnabled)
            {
                // We are not doing revivification, so we just want to remove the record from the tag chain so we don't potentially do an IO later for key 
                // traceback. If we succeed, we need to SealAndInvalidate. It's fine if we don't succeed here; this is just tidying up the HashBucket. 
                if (stackCtx.hei.TryElide())
                    srcLogRecord.InfoRef.SealAndInvalidate();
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
                var (isElided, isAdded) = TryElideAndTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord);

                if (!isElided)
                {
                    // Leave this in the chain as a normal Tombstone; we aren't going to add a new record so we can't leave this one sealed.
                    srcLogRecord.InfoRef.UnsealAndValidate();
                }
                else if (!isAdded && RevivificationManager.restoreDeletedRecordsIfBinIsFull)
                {
                    // The record was not added to the freelist, but was elided. See if we can put it back in as a normal Tombstone. Since we just
                    // elided it and the elision criteria is that it is the only above-BeginAddress record in the chain, and elision sets the
                    // HashBucketEntry.word to 0, it means we do not expect any records for this key's tag to exist after the elision. Therefore,
                    // we can re-insert the record iff the HashBucketEntry's address is <= kTempInvalidAddress.
                    // TODO: If the key was Overflow, it was cleared if isElided
                    stackCtx.hei = new(stackCtx.hei.hash);
                    FindOrCreateTag(ref stackCtx.hei, hlogBase.BeginAddress);

                    if (stackCtx.hei.entry.Address <= kTempInvalidAddress && stackCtx.hei.TryCAS(stackCtx.recSrc.LogicalAddress))
                        srcLogRecord.InfoRef.UnsealAndValidate();
                }
            }
        }
    }
}