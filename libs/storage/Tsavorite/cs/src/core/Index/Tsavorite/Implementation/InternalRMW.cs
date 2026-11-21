// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    using static LogAddress;

    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Read-Modify-Write Operation. Updates value of 'key' using 'input' and current value.
        /// Pending operations are processed either using InternalRetryPendingRMW or 
        /// InternalContinuePendingRMW.
        /// </summary>
        /// <param name="key">key of the record.</param>
        /// <param name="keyHash">the hash of <parameref name="key"/></param>
        /// <param name="input">input used to update the value.</param>
        /// <param name="output">Location to store output computed from input and value.</param>
        /// <param name="userContext">user context corresponding to operation used during completion callback.</param>
        /// <param name="operationState">pending context created when the operation goes pending.</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The value has been successfully updated (or inserted).</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>The record corresponding to 'key' is on disk. Issue async IO to retrieve record and retry later.</term>
        ///     </item>
        ///     <item>
        ///     <term>RETRY_LATER</term>
        ///     <term>Cannot  be processed immediately due to system state. Add to pending list and retry later.</term>
        ///     </item>
        ///     <item>
        ///     <term>CPR_SHIFT_DETECTED</term>
        ///     <term>A shift in version has been detected. Synchronize immediately to avoid violating CPR consistency.</term>
        ///     </item>
        /// </list>
        /// </returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal OperationStatus InternalRMW<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, long keyHash, ref TInput input, ref TOutput output, ref TContext userContext,
                                    ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(keyHash);

            // operationState.keyHash and operationState.logicalAddress are NOT written here on the in-memory hot path:
            //   - keyHash is only consumed pending-side (ContinuePendingRMW) — set lazily in CreatePendingRMWContext if we go pending.
            //   - logicalAddress defaults to 0 (== kInvalidAddress) for a fresh operationState; the in-memory IPU/CU paths
            //     below overwrite it on success, and HandleRetryStatus resets it on retry, so the in-memory path needs no write here.

            if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                SplitBuckets(stackCtx.hei.hash);

            if (!FindOrCreateTagAndTryEphemeralXLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                return status;

            LogRecord srcLogRecord = default;

            RMWInfo rmwInfo = new()
            {
                Version = sessionFunctions.Ctx.version,
                SessionID = sessionFunctions.Ctx.sessionID,
                KeyHash = stackCtx.hei.hash
            };

            // We must use try/finally to ensure unlocking even in the presence of exceptions. The inner try/finally ensures
            // the ephemeral X-lock on the hash bucket is released even if a Post*Operation callback (e.g. AOF append) throws.
            try
            {
                // Search the entire in-memory region.
                if (!TryFindRecordForUpdate(key, ref stackCtx, hlogBase.HeadAddress, out status))
                    return status;

                // If there is a readcache record, use it as the CopyUpdater source.
                if (stackCtx.recSrc.HasReadCacheSrc)
                {
                    srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                    goto CreateNewRecord;
                }

                // Check for CPR consistency after checking if source is readcache.
                if (sessionFunctions.Ctx.phase != Phase.REST)
                {
                    var latchDestination = CheckCPRConsistencyRMW(sessionFunctions.Ctx.phase, ref stackCtx, ref status);
                    switch (latchDestination)
                    {
                        case LatchDestination.Retry:
                            goto Done;
                        case LatchDestination.CreateNewRecord:
                            if (stackCtx.recSrc.HasMainLogSrc)
                                srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                            goto CreateNewRecord;

                        default:
                            Debug.Assert(latchDestination == LatchDestination.NormalProcessing, "Unknown latchDestination value; expected NormalProcessing");
                            break;
                    }
                }

                if (stackCtx.recSrc.LogicalAddress >= hlogBase.ReadOnlyAddress)
                {
                    srcLogRecord = stackCtx.recSrc.CreateLogRecord();

                    // Mutable Region: Update the record in-place. We perform mutable updates only if we are in normal processing phase of checkpointing
                    rmwInfo.Address = stackCtx.recSrc.LogicalAddress;

                    if (srcLogRecord.Info.Tombstone)
                    {
                        // If we're doing revivification and this is in the revivifiable range, try to revivify--otherwise we'll create a new record.
                        if (RevivificationManager.IsEnabled && stackCtx.recSrc.LogicalAddress >= GetMinRevivifiableAddress())
                        {
                            if (!sessionFunctions.NeedInitialUpdate(key, ref input, ref output, ref rmwInfo))
                            {
                                status = OperationStatus.NOTFOUND;
                                goto Done;
                            }

                            if (TryRevivifyInChain(ref srcLogRecord, ref input, ref output, ref operationState, sessionFunctions, ref stackCtx, ref rmwInfo, out status)
                                    || status != OperationStatus.SUCCESS)
                                goto Done;
                        }
                        goto CreateNewRecord;
                    }

                    // Track value heap delta across in-place update. HeapMemorySize is zero for inline values but IPU may change the value from inline to object or vice-versa.
                    var sizeTracker = hlogBase.logSizeTracker;
                    var ipuPreHeap = sizeTracker is not null ? srcLogRecord.GetValueHeapMemorySize() : 0L;
                    var ipuResult = sessionFunctions.InPlaceUpdater(ref srcLogRecord, ref input, ref output, ref rmwInfo, out status);
                    var ipuDelta = sizeTracker is not null ? srcLogRecord.GetValueHeapMemorySize() - ipuPreHeap : 0L;
                    if (ipuResult)
                    {
                        if (ipuDelta != 0)
                            sizeTracker.IncrementSize(ipuDelta);


                        // status has been set by InPlaceUpdater
                        operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;
                        goto Done;
                    }

                    if (rmwInfo.Action == RMWAction.ExpireAndStop)
                    {
                        // ExpireAndStop: the object was mutated in-place (e.g. last element removed)
                        // before IPU returned false. Track the delta before OnDispose subtracts the
                        // remaining empty-collection overhead.
                        if (ipuDelta != 0)
                            sizeTracker.IncrementSize(ipuDelta);

                        operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;

                        // Dispose resources and decrement value heap BEFORE setting Tombstone so GetValueHeapMemorySize returns the correct pre-tombstone value.
                        OnDispose(ref srcLogRecord, DisposeReason.Deleted);

                        srcLogRecord.InfoRef.SetTombstone();
                        srcLogRecord.InfoRef.SetModified();
                        rmwInfo.TombstonePublished = true;

                        // Try to transfer the record from the tag chain to the free record pool iff previous address points to invalid address.
                        // Otherwise an earlier record for this key could be reachable again.
                        if (CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcLogRecord.Info))
                            HandleRecordElision<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord);

                        goto Done;
                    }
                    else if (rmwInfo.Action == RMWAction.ExpireAndResume)
                    {
                        // ExpireAndResume: for IPU, ReinitializeExpiredRecord already called OnDispose(Deleted).
                        // If it failed and we fall through to CreateNewRecord, the record is already disposed, but the heap
                        // fields were cleared without a tracker decrement, so apply the delta here.
                        if (ipuDelta != 0)
                            sizeTracker.IncrementSize(ipuDelta);
                    }
                    else if (rmwInfo.Action == RMWAction.WrongType)
                    {
                        // status has been set by InPlaceUpdater, and no modification should have been made to the record.
                        operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;
                        status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.WrongType);
                        goto Done;
                    }

                    if (OperationStatusUtils.BasicOpCode(status) != OperationStatus.SUCCESS)
                        goto Done;

                    // InPlaceUpdater failed (e.g. insufficient space, another thread set Tombstone, etc). Use this record as the CopyUpdater source.
                    goto CreateNewRecord;
                }
                if (stackCtx.recSrc.LogicalAddress >= hlogBase.SafeReadOnlyAddress && !stackCtx.recSrc.GetInfo().Tombstone)
                {
                    // Fuzzy Region: Must retry after epoch refresh, due to lost-update anomaly
                    status = OperationStatus.RETRY_LATER;
                    goto Done;
                }
                if (stackCtx.recSrc.HasMainLogSrc)
                {
                    // Safe Read-Only Region: CopyUpdate to create a record in the mutable region.
                    srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                    goto CreateNewRecord;
                }
                if (stackCtx.recSrc.LogicalAddress >= hlogBase.BeginAddress)
                {
                    if (hlogBase.IsNullDevice)
                        goto CreateNewRecord;

                    // Disk Region: Need to issue async io requests. Locking will be checked on pending completion.
                    status = OperationStatus.RECORD_ON_DISK;
                    CreatePendingRMWContext(key, ref input, ref output, userContext, ref operationState, sessionFunctions, ref stackCtx);
                    goto Done;
                }

                // No record exists - drop through to create new record.
                Debug.Assert(!sessionFunctions.IsTransactionalLocking || LockTable.IsLockedExclusive(ref stackCtx.hei), "A Transactional-session RMW() of an on-disk or non-existent key requires a LockTable lock");

            CreateNewRecord:
                {
                    // Here, the input* data for 'doingCU' is the same as recSrc.
                    status = CreateNewRecordRMW(key, in srcLogRecord, ref input, ref output, ref operationState, sessionFunctions, ref stackCtx,
                                                doingCU: stackCtx.recSrc.HasInMemorySrc && !srcLogRecord.Info.Tombstone, ref rmwInfo);

                    // OperationStatus.SUCCESS is OK here even if !OperationStatusUtils.IsAppend(status); it means NeedCopyUpdate or NeedInitialUpdate returned false
                    goto Done;
                }
            }
            finally
            {
                stackCtx.HandleNewRecordOnException(this);
                try
                {
                    sessionFunctions.PostRMWOperation(key, ref input, ref rmwInfo, epoch);
                }
                finally
                {
                    EphemeralXUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
                }
            }

        Done:
            return status;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void CreatePendingRMWContext<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, ref TInput input, ref TOutput output, TContext userContext,
                ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // If a re-pend has already moved a populated pendingState onto operationState.pendingOp, reuse it; otherwise rent a
            // fresh op and populate its pendingState. HandleOperationStatus will pick up operationState.pendingOp on RECORD_ON_DISK
            // to finalize the IO issue.
            var op = operationState.pendingOp ?? sessionFunctions.Ctx.RentPendingIoContext();
            ref var pendingState = ref op.pendingState;
            pendingState.type = OperationType.RMW;
            pendingState.keyHash = stackCtx.hei.hash;
            pendingState.CopyInputsForReadOrRMW(key, ref input, ref output, userContext, sessionFunctions, hlogBase.bufferPool);

            operationState.pendingOp = op;
            operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;

            operationState.initialEntryAddress = stackCtx.hei.Address;
            operationState.initialLatestLogicalAddress = stackCtx.recSrc.LatestLogicalAddress;
        }

        private bool TryRevivifyInChain<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input, ref TOutput output, ref OperationState<TInput, TOutput, TContext> operationState,
                        TSessionFunctionsWrapper sessionFunctions, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref RMWInfo rmwInfo, out OperationStatus status)
                    where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, logRecord.Info))
                goto NeedNewRecord;

            // This record is safe to revivify even if its PreviousAddress points to a valid record, because it is revivified for the same key.
            var ok = false;
            try
            {
                var sizeInfo = hlog.GetRMWInitialRecordSize(logRecord, ref input, sessionFunctions);
                ref RevivificationStats stats = ref sessionFunctions.Ctx.RevivificationStats;
                if (logRecord.TrySetContentLengths(in sizeInfo))
                {
                    logRecord.InfoRef.ClearTombstone();
                    logRecord.ClearOptionals();

                    if (sessionFunctions.InitialUpdater(ref logRecord, in sizeInfo, ref input, ref output, ref rmwInfo))
                    {
                        sessionFunctions.PostInitialUpdater(ref logRecord, in sizeInfo, ref input, ref output, ref rmwInfo);

                        // Track revived record's value heap — was subtracted at OnDispose(Deleted).
                        var valueHeap = logRecord.GetValueHeapMemorySize();
                        if (valueHeap != 0)
                            hlogBase.logSizeTracker?.IncrementSize(valueHeap);

                        // Success
                        operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;

                        // We "IPU'd" because we reused a tombstone, but since the record we have reused did not logically exist, we must also bubble up that the original key was not found (logically).
                        // OperationStatus.NOTFOUND bubbles up success but also indicates that the record was not found in the database.
                        status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.InPlaceUpdatedRecord);
                        stats.inChainSuccesses++;
                        ok = true;
                        return true;
                    }
                }
                // Did not revivify; restore the tombstone in 'finally' and leave the deleted record there.
                stats.inChainFailures++;
            }
            finally
            {
                if (!ok)
                    logRecord.InfoRef.SetTombstone();
            }

        NeedNewRecord:
            // Successful non-revivification; move to CreateNewRecord.
            status = OperationStatus.SUCCESS;
            return false;
        }

        private LatchDestination CheckCPRConsistencyRMW(Phase phase, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref OperationStatus status)
        {
            // The idea of CPR is that if a thread in version V tries to perform an operation and notices a record in V+1, it needs to back off and run CPR_SHIFT_DETECTED.
            // Similarly, a V+1 thread cannot update a V record; it needs to do a read-copy-update (or upsert at tail) instead of an in-place update.
            // For background info: Prior to HashBucket-based locking, we had to lock the bucket in the following way:
            //  1. V threads take shared lock on bucket
            //  2. V+1 threads take exclusive lock on bucket, refreshing until they can
            //  3. If V thread cannot take shared lock, that means the system is in V+1 so we can immediately refresh and go to V+1 (do CPR_SHIFT_DETECTED)
            //  4. If V thread manages to get shared lock, but encounters a V+1 record, it knows the system is in V+1 so it will do CPR_SHIFT_DETECTED
            // Now we no longer need to do the bucket latching, since we already have a latch on the bucket.

            switch (phase)
            {
                case Phase.PREPARE: // Thread is in V
                    if (!IsEntryVersionNew(ref stackCtx.hei.entry))
                        break; // Normal Processing; thread is in V, record is in V

                    status = OperationStatus.CPR_SHIFT_DETECTED;
                    return LatchDestination.Retry;  // Pivot Thread for retry (do not operate on v+1 record when thread is in V)

                case Phase.IN_PROGRESS: // Thread is in v+1
                case Phase.WAIT_INDEX_CHECKPOINT:
                case Phase.WAIT_FLUSH:
                    if (IsRecordVersionNew(stackCtx.recSrc.LogicalAddress))
                        break;      // Normal Processing; V+1 thread encountered a record in V+1

                    if (stackCtx.recSrc.HasMainLogSrc)
                        return LatchDestination.CreateNewRecord;    // Record is in memory so force creation of a (V+1) record
                    break;  // Normal Processing; the record is below HeadAddress so the operation will go pending

                default:  // Thread is in V
                    break;
            }
            return LatchDestination.NormalProcessing;
        }

        /// <summary>
        /// Create a new record for RMW
        /// </summary>
        /// <param name="key">Key, if inserting a new record.</param>
        /// <param name="srcLogRecord">The source record. If <paramref name="stackCtx"/>.<see cref="RecordSource{TStoreFunctions, TAllocator}.HasInMemorySrc"/>
        /// it is in-memory (either too small or is in readonly region, or is in readcache); otherwise it is from disk IO</param>
        /// <param name="input">Input to the ISessionFunctions operation</param>
        /// <param name="output">The result of ISessionFunctions operation</param>
        /// <param name="operationState">Information about the operation context</param>
        /// <param name="sessionFunctions">The current session</param>
        /// <param name="stackCtx">Contains the <see cref="HashEntryInfo"/> and <see cref="RecordSource{TStoreFunctions, TAllocator}"/> structures for this operation,
        ///     and allows passing back the newLogicalAddress for invalidation in the case of exceptions. If called from pending IO,
        ///     this is populated from the data read from disk.</param>
        /// <param name="doingCU">Whether we are doing a CopyUpdate, either from in-memory or pending IO.</param>
        /// <param name="rmwInfo">RMWInfo</param>
        /// <returns></returns>
        private OperationStatus CreateNewRecordRMW<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper, TSourceLogRecord>(TKey key, in TSourceLogRecord srcLogRecord, ref TInput input, ref TOutput output,
                                                                                          ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions,
                                                                                          ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, bool doingCU, ref RMWInfo rmwInfo)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
            where TSourceLogRecord : ISourceLogRecord
        {
            var forExpiration = false;
            var addTombstone = false;

        RetryNow:

            rmwInfo.Address = doingCU && !stackCtx.recSrc.HasReadCacheSrc ? stackCtx.recSrc.LogicalAddress : kInvalidAddress;
            rmwInfo.SourceAddress = rmwInfo.Address;
            rmwInfo.KeyHash = stackCtx.hei.hash;

            AllocateOptions allocOptions = new()
            {
                recycle = true,
                elideSourceRecord = stackCtx.recSrc.HasMainLogSrc && CanElide<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcLogRecord.Info)
            };

            // Perform Need*
            if (doingCU)
            {
                if (!sessionFunctions.NeedCopyUpdate(in srcLogRecord, ref input, ref output, ref rmwInfo))
                {
                    if (rmwInfo.Action == RMWAction.CancelOperation)
                        return OperationStatus.CANCELED;
                    else if (rmwInfo.Action == RMWAction.ExpireAndResume)
                    {
                        // The old value is logically deleted (expired). It is released as deleted once the new record is in the chain.
                        doingCU = false;
                        forExpiration = true;
                    }
                    else if (rmwInfo.Action == RMWAction.ExpireAndStop)
                    {
                        // Nothing replaces an elidable expired source: it is disposed as deleted and elided in place. CanElide was decided before
                        // NeedCopyUpdate, and a freeze can begin since, so check again: a source frozen now gets a tombstone record, as a
                        // non-elidable one does, and its release waits as a frozen source's does.
                        if (allocOptions.elideSourceRecord && !IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcLogRecord.Info))
                        {
                            DeleteAndElideExpiredSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef());
                            rmwInfo.TombstonePublished = true;
                            // no new record created and hash entry is empty now
                            return OperationStatusUtils.AdvancedOpCode(OperationStatus.SUCCESS, StatusCode.Expired);
                        }
                        // Non-elidable: create a tombstone record. The expired source is released as deleted once the tombstone is in the chain.
                        allocOptions.elideSourceRecord = false;
                        addTombstone = true;
                    }
                    else if (rmwInfo.Action == RMWAction.WrongType)
                        return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.WrongType);
                    else
                        return OperationStatus.SUCCESS;
                }
            }

            if (!doingCU)
            {
                if (!sessionFunctions.NeedInitialUpdate(key, ref input, ref output, ref rmwInfo))
                {
                    if (rmwInfo.Action == RMWAction.CancelOperation)
                        return OperationStatus.CANCELED;
                    if (!forExpiration)
                        return OperationStatus.NOTFOUND;

                    // Nothing replaces the expired source, which has not been released, so delete it as for ExpireAndStop. CanElide was decided
                    // before the Need* callbacks, and a freeze can begin since, so check again.
                    if (allocOptions.elideSourceRecord && !IsFrozen<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, srcLogRecord.Info))
                    {
                        DeleteAndElideExpiredSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef());
                        rmwInfo.TombstonePublished = true;
                        return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.Expired);
                    }

                    // Otherwise a tombstone record replaces the expired source, which is released as deleted once the tombstone is in the chain.
                    allocOptions.elideSourceRecord = false;
                    addTombstone = true;
                }
            }

            // Allocate and initialize the new record
            RecordSizeInfo sizeInfo;
            if (!addTombstone)
            {
                sizeInfo = doingCU
                    ? hlog.GetRMWCopyRecordSize(in srcLogRecord, ref input, sessionFunctions)
                    : hlog.GetRMWInitialRecordSize(key, ref input, sessionFunctions);
            }
            else
            {
                Debug.Assert(!allocOptions.elideSourceRecord, "Elidable records going down the deletion via RMW path from NCU should have already been handled." +
                    "This block only handles NCU requested deletion, or expiration without an initial update, for unelidable src records.");
                sizeInfo = hlog.GetDeleteRecordSize(key);
            }

            if (!TryAllocateRecord(sessionFunctions, ref operationState, ref stackCtx, ref sizeInfo, allocOptions, out var newLogicalAddress, out var newPhysicalAddress, out var status))
                return status;

            var newLogRecord = WriteNewRecordInfo(key, hlogBase, newLogicalAddress, newPhysicalAddress, in sizeInfo, sessionFunctions.Ctx.InNewVersion, previousAddress: stackCtx.recSrc.LatestLogicalAddress);
            if (allocOptions.elideSourceRecord)
                newLogRecord.InfoRef.PreviousAddress = srcLogRecord.Info.PreviousAddress;
            stackCtx.SetNewRecord(newLogicalAddress);

            rmwInfo.Address = newLogicalAddress;

            if (!doingCU && !addTombstone)
            {
                if (sessionFunctions.InitialUpdater(ref newLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo))
                {
                    status = forExpiration
                        ? OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.CreatedRecord | StatusCode.Expired)
                        : OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.CreatedRecord);
                }
                else
                {
                    if (rmwInfo.Action == RMWAction.CancelOperation)
                        return OperationStatus.CANCELED;
                    if (!forExpiration)
                        return OperationStatus.NOTFOUND;

                    // Nothing replaces the expired source, so the new record becomes its tombstone, as in ReinitializeExpiredRecord. The source is
                    // released as deleted once the tombstone is in the chain.
                    newLogRecord.InfoRef.SetModified();
                    newLogRecord.InfoRef.SetTombstone();
                    addTombstone = true;
                    status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.CreatedRecord | StatusCode.Expired);
                }
            }
            else if (!addTombstone)
            {
                if (sessionFunctions.CopyUpdater(in srcLogRecord, ref newLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo))
                {
                    status = OperationStatusUtils.AdvancedOpCode(OperationStatus.SUCCESS, StatusCode.CopyUpdatedRecord);

                    // Do not elide (restore newRecordInfo.PreviousAddress to its original WriteNewRecordInfo state) if requested to preserve the source record.
                    if (rmwInfo.PreserveCopyUpdaterSourceRecord)
                    {
                        allocOptions.elideSourceRecord = false;
                        newLogRecord.InfoRef.PreviousAddress = stackCtx.recSrc.LatestLogicalAddress;
                    }

                    // The source's value is released only after the CAS succeeds (in the post-CAS block), so a failed CAS that retries leaves it intact.
                    goto DoCAS;
                }
                if (rmwInfo.Action == RMWAction.CancelOperation)
                {
                    // Save allocation for revivification (not retry, because this is canceling of the current operation), or abandon it if that fails.
                    if (RevivificationManager.UseFreeRecordPool && RevivificationManager.TryAdd(newLogicalAddress, ref newLogRecord, ref sessionFunctions.Ctx.RevivificationStats))
                        stackCtx.ClearNewRecord();
                    else
                        stackCtx.SetNewRecordInvalid(ref newLogRecord.InfoRef);
                    return OperationStatus.CANCELED;
                }
                if (rmwInfo.Action == RMWAction.ExpireAndStop)
                {
                    Debug.Assert(!addTombstone, "Should not have gone down RCU if NCU had already requested tombstoning." +
                        "This block should only handle expiration/tombstoning via RCU.");
                    // The expired source is released as deleted once the tombstone is in the chain.
                    addTombstone = true;
                    newLogRecord.InfoRef.SetTombstone();
                    newLogRecord.InfoRef.SetModified();
                    status = OperationStatusUtils.AdvancedOpCode(OperationStatus.SUCCESS, StatusCode.CreatedRecord | StatusCode.Expired);
                    goto DoCAS;
                }
                else if (rmwInfo.Action == RMWAction.ExpireAndResume)
                {
                    // The expired source is released as deleted once the new record is in the chain.
                    doingCU = false;
                    forExpiration = true;

                    if (!ReinitializeExpiredRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref newLogRecord, ref input, ref output, ref rmwInfo, newLogicalAddress, sessionFunctions, isIpu: false, out status))
                    {
                        // An IPU was not (or could not) be done. Cancel if requested, else invalidate the allocated record and retry.
                        if (status == OperationStatus.CANCELED)
                            return status;

                        // Save allocation for revivification (not retry, because this may have been false because the record was too small), or abandon it if that fails.
                        stackCtx.SetNewRecordInvalid(ref newLogRecord.InfoRef);
                        if (!RevivificationManager.UseFreeRecordPool || !TryTransferToFreeList<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, newLogicalAddress, ref newLogRecord))
                            OnDispose(ref newLogRecord, DisposeReason.InsertAbandoned);
                        goto RetryNow;
                    }
                    addTombstone = newLogRecord.Info.Tombstone;
                    goto DoCAS;
                }
                else if (rmwInfo.Action == RMWAction.WrongType)
                {
                    status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.CreatedRecord | StatusCode.Expired);
                    return OperationStatus.WRONG_TYPE;
                }
                else
                    return OperationStatus.SUCCESS | (forExpiration ? OperationStatus.EXPIRED : OperationStatus.SUCCESS);
            }
            else
            {
                Debug.Assert(addTombstone, "This block should only be handling tombstoning requests by NCU, or expiration without an initial update, where the previous record was not elidable.");
                newLogRecord.InfoRef.SetModified();
                newLogRecord.InfoRef.SetTombstone();

                // An expired record that nothing replaces was logically absent, so the key is reported as not found
                status = OperationStatusUtils.AdvancedOpCode(forExpiration ? OperationStatus.NOTFOUND : OperationStatus.SUCCESS, StatusCode.CreatedRecord | StatusCode.Expired);
            }

        DoCAS:
            // The record being cas'd below is going to be the tombstone record in the case of RCU requested tombstone, and NCU tombstoning.
            // For all other cases this is the new computed record after an RMW.
            // Insert the new record by CAS'ing it into the hash entry (this also detaches/drops any read-cache prefix).
            var success = CASRecordIntoChain(newLogicalAddress, ref newLogRecord, ref stackCtx);
            if (success)
            {
                rmwInfo.TombstonePublished = addTombstone;

                // Whether the release of a deleted source marked its disposal to run later, which keeps the source from being elided.
                var sourceDisposalDeferred = false;

                // If IU, status will be NOTFOUND; return that.
                if (!doingCU)
                {
                    // If IU, status will be NOTFOUND. ReinitializeExpiredRecord has many paths but is straightforward so no need to assert here.
                    Debug.Assert(forExpiration || OperationStatus.NOTFOUND == OperationStatusUtils.BasicOpCode(status), $"Expected NOTFOUND but was {status}");
                    if (!addTombstone)
                        sessionFunctions.PostInitialUpdater(ref newLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);

                    // The new record is committed: an exception from here on, such as from the application code that charging its value or
                    // releasing the source runs, must not invalidate it, which would leave the key in neither its old nor its new state.
                    stackCtx.ClearNewRecord();
                    ChargeNewRecordKey(ref newLogRecord);

                    if (!addTombstone)
                    {
                        // Track new record's value heap — after Post* so the value is fully populated.
                        ChargeNewRecordValue(ref newLogRecord);
                    }
                    else
                    {
                        // An InitialUpdater that declined after an expiration may have given the tombstone a value, which was never counted, so drop
                        // it without a release.
                        newLogRecord.ClearValueIfHeap();
                    }

                    // The new record replaces an expired source, which is released as deleted.
                    if (forExpiration && stackCtx.recSrc.HasMainLogSrc)
                        sourceDisposalDeferred = ReleaseSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef(), deleted: true);
                }
                else
                {
                    // Else it was a CopyUpdater so call PCU if tombstoning has not been requested by NCU or CU
                    if (!addTombstone)
                    {
                        // The new record already holds the key's value, so the source's value is released once PostCopyUpdater, which may still
                        // change the object or overflow array the two records share, has run; see ReleaseSupersededSource. The exception is a
                        // source whose (v) image a FoldOver or streaming checkpoint still needs: an object keeps its value, whose (v) bytes
                        // CacheSerializedObjectData caches, and an overflow value keeps its array. A Snapshot checkpoint captures that image into
                        // its own object log instead, and the source is released. A pending-IO source is a DiskLogRecord, which no checkpoint
                        // reads and which is disposed up the pending chain.
                        var isMemoryLogRecord = srcLogRecord.IsMemoryLogRecord;
                        var releaseSourceValue = false;

                        // A Snapshot checkpoint's capture of the source's value. One that holds the value's claim keeps it through
                        // PostCopyUpdater, and changes nothing in the source until PostCopyUpdater returns; see CopyUpdateCapture.
                        CopyUpdateCapture capture = default;
                        if (srcLogRecord.DataHeader.ValueIsObject)
                        {
                            // A read-cache source is a copy of a durable main-log record, so no checkpoint needs its image.
                            var needsSourceImage = isMemoryLogRecord && stackCtx.recSrc.HasMainLogSrc
                                && CheckpointNeedsSourceImage(stackCtx.recSrc.LogicalAddress, srcLogRecord.Info);

                            // A Snapshot checkpoint captures the (v) value it needs into its object log.
                            if (needsSourceImage && newLogRecord.Info.IsInNewVersion && srcLogRecord.ValueObject is HeapObjectBase sourceObject
                                && hlogBase.ActiveSnapshotObjectLog is { } snapshotCaptures)
                            {
                                BeginCopyUpdateSourceCapture(snapshotCaptures, sourceObject, ref srcLogRecord.AsMemoryLogRecordRef(),
                                    stackCtx.recSrc.LogicalAddress, ref newLogRecord, out capture);
                                needsSourceImage = false;
                            }

                            // A capture that holds the object's claim supersedes the object when it completes. Otherwise the object is superseded
                            // now, after its (v) bytes are cached if a checkpoint other than a Snapshot still needs them.
                            if (!capture.Claimed && srcLogRecord.ValueObject.CacheSerializedObjectData(ref newLogRecord, isMemoryLogRecord, needsSourceImage))
                                hlogBase.NoteSerializedObjectCache(stackCtx.recSrc.LogicalAddress);

                            // After a Snapshot checkpoint's capture attempt the source no longer needs its image: the capture holds it, or the
                            // checkpoint recovers the value from elsewhere; see BeginCopyUpdateSourceCapture.
                            releaseSourceValue = isMemoryLogRecord && (!newLogRecord.Info.IsInNewVersion || !needsSourceImage);
                        }
                        else if (srcLogRecord.DataHeader.ValueIsOverflow && isMemoryLogRecord)
                        {
                            var needsSourceImage = stackCtx.recSrc.HasMainLogSrc && newLogRecord.Info.IsInNewVersion
                                && CheckpointNeedsSourceImage(stackCtx.recSrc.LogicalAddress, srcLogRecord.Info);

                            // A Snapshot checkpoint captures the (v) value when the new record shares the source's array, which PostCopyUpdater
                            // goes on to change, and its completion detaches the source from the array. As for an object, a source it does not
                            // capture otherwise needs no image, except one whose array is its own: that array still holds the (v) value the
                            // checkpoint's flushes write.
                            if (needsSourceImage && hlogBase.ActiveSnapshotObjectLog is { } snapshotCaptures)
                            {
                                BeginCopyUpdateOverflowSourceCapture(snapshotCaptures, ref srcLogRecord.AsMemoryLogRecordRef(), stackCtx.recSrc.LogicalAddress,
                                    ref newLogRecord, out capture, out var sourceKeepsArray);
                                releaseSourceValue = !capture.Claimed && !sourceKeepsArray;
                            }
                            else
                                releaseSourceValue = !needsSourceImage;
                        }

                        bool pcuSuccess;
                        try
                        {
                            pcuSuccess = sessionFunctions.PostCopyUpdater(in srcLogRecord, ref newLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
                        }
                        catch (Exception ex)
                        {
                            // The operation invalidates the new record on the way out, which makes the source the key's latest record again unless the
                            // new record bypassed it. Undo the capture, which has changed nothing in the source, and fail the checkpoint, whose flushes
                            // would otherwise write what PostCopyUpdater left in the value the two records share as the source's (v) image.
                            if (capture.Claimed)
                                hlogBase.AbortCopyUpdateCapture(ref capture, ex);
                            throw;
                        }

                        // Whatever PostCopyUpdater returned, the new record supersedes the source and is committed: an exception from here on,
                        // such as from the application code that charging its value or releasing the source runs, must not invalidate it, which
                        // would leave the key in neither its old nor its new state.
                        stackCtx.ClearNewRecord();
                        ChargeNewRecordKey(ref newLogRecord);

                        // Stamp and mark a captured source, detach an overflow source from the array, and release the capture's claim.
                        if (capture.Claimed)
                            hlogBase.CompleteCopyUpdateCapture(ref srcLogRecord.AsMemoryLogRecordRef(), ref capture);
                        var capturingSnapshot = capture.Captured ? capture.Captures : null;

                        if (pcuSuccess)
                        {
                            // Track new record's value heap — after PCU so the value is fully populated.
                            ChargeNewRecordValue(ref newLogRecord);

                            if (releaseSourceValue)
                                _ = ReleaseSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef(), deleted: false, capturingSnapshot);
                        }
                        else if (rmwInfo.Action == RMWAction.ExpireAndStop)
                        {
                            // PostCopyUpdater expired the key, so the new record becomes a tombstone. Its value was never counted, so drop it without
                            // a release, and release the source as deleted.
                            newLogRecord.InfoRef.SetTombstone();
                            newLogRecord.ClearValueIfHeap();
                            rmwInfo.TombstonePublished = true;
                            status = OperationStatusUtils.AdvancedOpCode(OperationStatus.SUCCESS, StatusCode.CopyUpdatedRecord | StatusCode.Expired);
                            if (isMemoryLogRecord)
                                sourceDisposalDeferred = ReleaseSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef(), deleted: true, capturingSnapshot);
                        }
                        else if (rmwInfo.Action == RMWAction.WrongType)
                        {
                            // The new record is in the chain, so the source is superseded as on success, but its value is not released. The new
                            // record keeps the value CopyUpdater gave it, which is counted as on success: eviction credits it.
                            ChargeNewRecordValue(ref newLogRecord);
                            status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.CopyUpdatedRecord | StatusCode.Expired);
                        }
                    }
                    else
                    {
                        // NeedCopyUpdate or CopyUpdater expired the source, and the new record is a tombstone, committed now. A CopyUpdater may have
                        // given the tombstone a value, which was never counted, so drop it without a release, and release the expired source as
                        // deleted.
                        stackCtx.ClearNewRecord();
                        ChargeNewRecordKey(ref newLogRecord);
                        newLogRecord.ClearValueIfHeap();
                        if (stackCtx.recSrc.HasMainLogSrc)
                            sourceDisposalDeferred = ReleaseSupersededSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef(), deleted: true);
                    }
                }

                // Whether or not the new record was copy-updated, it took the source's PreviousAddress when the source was chosen for elision,
                // so the CAS bypassed the source.
                if (allocOptions.elideSourceRecord)
                    _ = DetachBypassedSource<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, ref srcLogRecord.AsMemoryLogRecordRef(), sourceDisposalDeferred);
                else
                {
                    // If it is in mutable or fuzzy region, we must Seal
                    if (stackCtx.recSrc.HasMainLogSrc && stackCtx.recSrc.LogicalAddress > hlogBase.SafeReadOnlyAddress)
                        srcLogRecord.InfoRef.Seal();              // The record was not elided, so do not Invalidate
                }

                operationState.logicalAddress = newLogicalAddress;
                return status;
            }

            // CAS failed
            stackCtx.SetNewRecordInvalid(ref newLogRecord.InfoRef);
            OnDispose(ref newLogRecord, doingCU ? DisposeReason.CopyUpdaterCASFailed : DisposeReason.InitialUpdaterCASFailed);

            SaveAllocationForRetry(ref operationState, newLogicalAddress, newPhysicalAddress);
            return OperationStatus.RETRY_NOW;   // CAS failure does not require epoch refresh
        }

        internal bool ReinitializeExpiredRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input, ref TOutput output, ref RMWInfo rmwInfo,
                                                                                       long logicalAddress, TSessionFunctionsWrapper sessionFunctions, bool isIpu, out OperationStatus status)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // This is called for InPlaceUpdater or CopyUpdater only; CopyUpdater however does not copy an expired record, so we return CreatedRecord.
            var advancedStatusCode = isIpu ? StatusCode.InPlaceUpdatedRecord : StatusCode.CreatedRecord;
            advancedStatusCode |= StatusCode.Expired;

            // Clear the record's value and optionals before reinitializing.
            // For IPU, this is the expired record itself: it gets the dispose trigger, but not the heap-tracker decrement, because the
            // outer pre/post delta tracking in InternalRMW captures the net heap change across the entire IPU.
            // For CU, this is the newly allocated record, which is not yet in the hash chain: the expired source is released once the new record
            // is in the chain, and this record's value has been neither set nor counted in the heap tracker, so there is nothing to dispose or uncount.
            if (isIpu)
                storeFunctions.OnDispose(ref logRecord, DisposeReason.Deleted);
            logRecord.ClearHeapFields(clearKey: false);
            logRecord.ClearOptionals();

            if (!sessionFunctions.NeedInitialUpdate(logRecord, ref input, ref output, ref rmwInfo))
            {
                if (rmwInfo.Action == RMWAction.CancelOperation)
                {
                    status = OperationStatus.CANCELED;
                    return false;
                }

                // Expiration with no insertion.
                logRecord.InfoRef.SetTombstone();
                rmwInfo.TombstonePublished = isIpu;
                status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, advancedStatusCode);
                return true;
            }

            // Try to reinitialize in place
            var sizeInfo = hlog.GetRMWInitialRecordSize(logRecord, ref input, sessionFunctions);

            if (logRecord.TryReinitializeValueLength(in sizeInfo))
            {
                if (sessionFunctions.InitialUpdater(ref logRecord, in sizeInfo, ref input, ref output, ref rmwInfo))
                {
                    // If IPU path, we need to complete PostInitialUpdater as well.
                    // No explicit heap tracking here — the outer pre/post delta in InternalRMW
                    // captures the net change (old value → new value).
                    if (isIpu)
                        sessionFunctions.PostInitialUpdater(ref logRecord, in sizeInfo, ref input, ref output, ref rmwInfo);

                    status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, advancedStatusCode);
                    return true;
                }
                else
                {
                    if (rmwInfo.Action == RMWAction.CancelOperation)
                    {
                        status = OperationStatus.CANCELED;
                        return false;
                    }
                    else
                    {
                        // Expiration with no insertion.
                        logRecord.InfoRef.SetTombstone();
                        rmwInfo.TombstonePublished = isIpu;
                        status = OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, advancedStatusCode);
                        return true;
                    }
                }
            }

            // Reinitialization in place was not possible. InternalRMW will do the following based on who called this:
            //  IPU: move to the NIU->allocate->IU path. Set tombstone so CreateNewRecordRMW uses InitialUpdater (doingCU=false).
            //  CU: caller invalidates allocation, retries operation as NIU->allocate->IU
            if (isIpu)
            {
                logRecord.InfoRef.SetTombstone();
                rmwInfo.TombstonePublished = true;
            }
            status = OperationStatus.SUCCESS;
            return false;
        }
    }
}