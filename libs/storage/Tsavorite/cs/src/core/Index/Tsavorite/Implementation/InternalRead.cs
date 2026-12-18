// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    using static LogAddress;

    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Read operation. Computes the 'output' from 'input' and current value corresponding to 'key'.
        /// When the read operation goes pending, once the record is retrieved from disk, ContinuePendingRead completes the operation.
        /// </summary>
        /// <param name="key">Key of the record.</param>
        /// <param name="keyHash">Hashcode of <paramref name="key"/></param>
        /// <param name="input">Input required to compute output from value.</param>
        /// <param name="output">Location to store output computed from input and value.</param>
        /// <param name="userContext">User context for the operation, in case it goes pending.</param>
        /// <param name="operationState">Pending context used internally to store the context of the operation.</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The output has been computed using current value of 'key' and 'input'; and stored in 'output'.</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>The record corresponding to 'key' is on disk and the operation.</term>
        ///     </item>
        ///     <item>
        ///     <term>CPR_SHIFT_DETECTED</term>
        ///     <term>A shift in version has been detected. Synchronize immediately to avoid violating CPR consistency.</term>
        ///     </item>
        ///     <item>
        ///     <term>RETRY_LATER</term>
        ///     <term>Refresh the epoch and retry.</term>
        ///     </item>
        ///     <item>
        ///     <term>RETRY_NOW</term>
        ///     <term>Retry without epoch refresh.</term>
        ///     </item>
        /// </list>
        /// </returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal OperationStatus InternalRead<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, long keyHash, ref TInput input, ref TOutput output,
                                    TContext userContext, ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions, bool isFromPending = false)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(keyHash);

            // operationState.keyHash and operationState.logicalAddress are NOT written here on the in-memory hot path:
            //   - keyHash now lives on the pending pendingState (op.pendingState.keyHash) — set lazily in CreatePendingReadContext if we go pending.
            //   - logicalAddress defaults to 0 (== kInvalidAddress) for a fresh operationState; the in-memory match paths
            //     below overwrite it on success, and HandleRetryStatus resets it on retry, so the in-memory path needs no write here.

            if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                SplitBuckets(stackCtx.hei.hash);

            if (!FindTagAndTryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                return status;
            ReadInfo readInfo = new()
            {
                Version = sessionFunctions.Ctx.version,
                Address = stackCtx.recSrc.LogicalAddress,
                IsFromPending = isFromPending,
            };

            try
            {
                LogRecord srcLogRecord;
                if (stackCtx.hei.IsReadCache)
                {
                    if (FindInReadCache(key, ref stackCtx, minAddress: kInvalidAddress, alwaysFindLatestLA: false))
                    {
                        // Note: When session is in PREPARE phase, a read-cache record cannot be new-version. This is because a new-version record
                        // insertion would have invalidated the read-cache entry, and before the new-version record can go to disk become eligible
                        // to enter the read-cache, the PREPARE phase for that session will be over due to an epoch refresh.
                        readInfo.Address = kInvalidAddress;     // ReadCache addresses are not valid for indexing etc. so pass kInvalidAddress.

                        srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                        if (sessionFunctions.Reader(in srcLogRecord, ref input, ref output, ref readInfo))
                        {
                            if (isFromPending)
                                SetCompletionRecord(in srcLogRecord, ref operationState);
                            return operationState.readCopyOptions.CopyFrom != ReadCopyFrom.AllImmutable
                                ? OperationStatus.SUCCESS
                                : ReadCacheCopyToTail(in srcLogRecord, sessionFunctions, ref operationState, ref stackCtx);
                        }
                        return CheckFalseActionStatus(ref readInfo);
                    }

                    // FindInReadCache updated recSrc so update the readInfo accordingly.
                    readInfo.Address = stackCtx.recSrc.LogicalAddress;
                }

                // recSrc.LogicalAddress is set and is not in the readcache. Try to traceback in main log for key match.
                if (TraceBackForKeyMatch(key, ref stackCtx.recSrc, hlogBase.HeadAddress) && stackCtx.recSrc.GetInfo().IsClosed)
                    return OperationStatus.RETRY_LATER;
                status = OperationStatus.SUCCESS;

                // V threads cannot access V+1 records. Use the latest logical address rather than the traced address (logicalAddress) per comments in AcquireCPRLatchRMW.
                if (sessionFunctions.Ctx.phase == Phase.PREPARE && IsEntryVersionNew(ref stackCtx.hei.entry))
                    return OperationStatus.CPR_SHIFT_DETECTED; // Pivot thread; retry

                operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;
                if (stackCtx.recSrc.LogicalAddress >= hlogBase.SafeReadOnlyAddress)
                {
                    // Mutable region (even fuzzy region is included here)
                    srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                    if (srcLogRecord.Info.IsClosedOrTombstoned(ref status))
                        return status;

                    if (sessionFunctions.Reader(in srcLogRecord, ref input, ref output, ref readInfo))
                    {
                        if (isFromPending)
                            SetCompletionRecord(in srcLogRecord, ref operationState);
                        return OperationStatus.SUCCESS;
                    }
                    return CheckFalseActionStatus(ref readInfo);
                }

                if (stackCtx.recSrc.LogicalAddress >= hlogBase.HeadAddress)
                {
                    // Immutable region
                    srcLogRecord = stackCtx.recSrc.CreateLogRecord();
                    if (srcLogRecord.Info.IsClosedOrTombstoned(ref status))
                        return status;

                    if (sessionFunctions.Reader(in srcLogRecord, ref input, ref output, ref readInfo))
                    {
                        if (isFromPending)
                            SetCompletionRecord(in srcLogRecord, ref operationState);
                        return operationState.readCopyOptions.CopyFrom != ReadCopyFrom.AllImmutable
                            ? OperationStatus.SUCCESS
                            : CopyFromImmutable(ref srcLogRecord, ref input, ref output, userContext, ref operationState, sessionFunctions, ref stackCtx, ref status);
                    }
                    return CheckFalseActionStatus(ref readInfo);
                }

                if (stackCtx.recSrc.LogicalAddress >= hlogBase.BeginAddress)
                {
                    // On-Disk Region
                    Debug.Assert(!sessionFunctions.IsTransactionalLocking || LockTable.IsLocked(ref stackCtx.hei), "A Transactional-session Read() of an on-disk key requires a LockTable lock");

                    // Note: we do not lock here; we wait until reading from disk, then lock in the ContinuePendingRead chain.
                    if (hlogBase.IsNullDevice)
                        return OperationStatus.NOTFOUND;
                    CreatePendingReadContext(key, keyHash, ref input, ref output, userContext, ref operationState, sessionFunctions,
                        stackCtx.recSrc.LogicalAddress, stackCtx.hei.Address, stackCtx.recSrc.LatestLogicalAddress);
                    return OperationStatus.RECORD_ON_DISK;
                }

                // Compaction copies live records to the tail before it shifts BeginAddress. If that happened after we read the hash entry, the key may be in a newer record.
                if (HasNewerMainLogRecord(keyHash, stackCtx.recSrc.LogicalAddress, stackCtx.recSrc.LatestLogicalAddress))
                    return OperationStatus.RETRY_NOW;

                // No record found
                Debug.Assert(!sessionFunctions.IsTransactionalLocking || LockTable.IsLocked(ref stackCtx.hei), "A Transactional-session Read() of a non-existent key requires a LockTable lock");
                return OperationStatus.NOTFOUND;
            }
            finally
            {
                stackCtx.HandleNewRecordOnException(this);
                EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
            }
        }

        /// <summary>
        /// If a reissued pending read found the key in memory and has no disk record for it, copy the in-memory record for the ReadCompletionCallback.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private void SetCompletionRecord<TInput, TOutput, TContext>(in LogRecord srcLogRecord, ref OperationState<TInput, TOutput, TContext> operationState)
        {
            ref var diskLogRecord = ref operationState.pendingOp.pendingState.diskLogRecord;
            if (!diskLogRecord.IsSet)
                diskLogRecord = DiskLogRecord.CopyForCompletion(in srcLogRecord, hlogBase.bufferPool, hlogBase.transientObjectIdMap);
        }

        /// <summary>
        /// Whether the hash chain for <paramref name="keyHash"/> has a main-log record above <paramref name="latestLogicalAddress"/>, the highest main-log address
        /// the caller saw in that chain. Call this only after the caller has seen that <paramref name="lowestLogicalAddress"/>, where its search of the chain ended,
        /// is below BeginAddress.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HasNewerMainLogRecord(long keyHash, long lowestLogicalAddress, long latestLogicalAddress)
        {
            // If the search reached the start of the chain, it has seen every record that was there, so none can have been moved away from it.
            return lowestLogicalAddress > kTempInvalidAddress && HasNewerMainLogRecordSlow(keyHash, latestLogicalAddress);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool HasNewerMainLogRecordSlow(long keyHash, long latestLogicalAddress)
        {
            // The caller's read of BeginAddress must precede our read of the hash entry; compaction updates them in the opposite order.
            Volatile.ReadBarrier();

            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(keyHash);
            if (!FindTag(ref stackCtx.hei))
                return false;
            stackCtx.SetRecordSourceToHashEntry(hlogBase);

            // A new main-log record is spliced in below any readcache records, so the hash entry itself may be unchanged.
            if (stackCtx.hei.IsReadCache)
                SkipReadCache(ref stackCtx, out _);
            return stackCtx.recSrc.LatestLogicalAddress > latestLogicalAddress;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private OperationStatus CopyFromImmutable<TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord srcLogRecord, ref TInput input, ref TOutput output, TContext userContext,
                ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions,
                ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref OperationStatus status)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (operationState.readCopyOptions.CopyTo == ReadCopyTo.MainLog)
            {
                // Plumb source logical address so PostCopyToTail can name per-flush snapshot files.
                operationState.originalAddress = stackCtx.recSrc.LogicalAddress;
                status = ConditionalCopyToTail(sessionFunctions, ref operationState, stackCtx.hei.hash, in srcLogRecord, ref stackCtx, wantIO: false);
                return status;
            }
            if (operationState.readCopyOptions.CopyTo == ReadCopyTo.ReadCache && TryCopyToReadCache(in srcLogRecord, sessionFunctions, ref operationState, ref stackCtx))
            {
                // Copy to read cache is "best effort"; we don't return an error if it fails.
                return OperationStatus.SUCCESS | OperationStatus.COPIED_RECORD_TO_READ_CACHE;
            }
            return OperationStatus.SUCCESS;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static OperationStatus CheckFalseActionStatus(ref ReadInfo readInfo)
        {
            if (readInfo.Action == ReadAction.CancelOperation)
                return OperationStatus.CANCELED;
            if (readInfo.Action == ReadAction.Expire)
                return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.Expired);
            if (readInfo.Action == ReadAction.WrongType)
                return OperationStatusUtils.AdvancedOpCode(OperationStatus.NOTFOUND, StatusCode.WrongType);
            return OperationStatus.NOTFOUND;
        }

        /// <summary>
        /// Read operation without a key. Computes the 'output' from 'input' and current value at 'address'.
        /// When the read operation goes pending, once the record is retrieved from disk, ContinuePendingRead completes the operation.
        /// </summary>
        /// <param name="readAtAddress">The logical address to read from</param>
        /// <param name="key">Key of the record.</param>
        /// <param name="input">Input required to compute output from value.</param>
        /// <param name="output">Location to store output computed from input and value.</param>
        /// <param name="readOptions">Contains options controlling the Read operation</param>
        /// <param name="userContext">User context for the operation, in case it goes pending.</param>
        /// <param name="operationState">Pending context used internally to store the context of the operation.</param>
        /// <param name="sessionFunctions">Callback functions.</param>
        /// <returns>
        /// <list type="table">
        ///     <listheader>
        ///     <term>Value</term>
        ///     <term>Description</term>
        ///     </listheader>
        ///     <item>
        ///     <term>SUCCESS</term>
        ///     <term>The output has been computed using current value of 'key' and 'input'; and stored in 'output'.</term>
        ///     </item>
        ///     <item>
        ///     <term>RECORD_ON_DISK</term>
        ///     <term>The record corresponding to 'key' is on disk and the operation.</term>
        ///     </item>
        ///     <item>
        ///     <term>CPR_SHIFT_DETECTED</term>
        ///     <term>A shift in version has been detected. Synchronize immediately to avoid violating CPR consistency.</term>
        ///     </item>
        ///     <item>
        ///     <term>RETRY_LATER</term>
        ///     <term>Refresh the epoch and retry.</term>
        ///     </item>
        ///     <item>
        ///     <term>RETRY_NOW</term>
        ///     <term>Retry without epoch refresh.</term>
        ///     </item>
        /// </list>
        /// </returns>
        internal OperationStatus InternalReadAtAddress<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(long readAtAddress, TKey key, ref TInput input, ref TOutput output,
                                    ref ReadOptions readOptions, TContext userContext, ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions)
            where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            if (readAtAddress < hlogBase.BeginAddress)
                return OperationStatus.NOTFOUND;

            operationState.SetIsReadAtAddress();

            // We do things in a different order here than in InternalRead, in part to handle NoKey (especially with Revivification).
            if (readAtAddress < hlogBase.HeadAddress)
            {
                // Do not trace back in the pending callback if it is a key mismatch.
                operationState.SetIsNoKey();

                // keyHash=0 is intentional: ContinuePendingRead derives the hash from operationState.DiskLogRecord
                // for IsReadAtAddress/IsNoKey, and the in-memory re-issue path (which reads operationState.keyHash)
                // is gated on !IsReadAtAddress so it cannot fire here. initialEntryAddress / initialLatestLogicalAddress
                // are also gated behind !IsReadAtAddress in ContinuePendingRead (TryFindRecordInMemory is skipped),
                // so they are passed as kInvalidAddress.
                CreatePendingReadContext(key, keyHash: 0L, ref input, ref output, userContext, ref operationState, sessionFunctions,
                    readAtAddress, initialEntryAddress: kInvalidAddress, initialLatestLogicalAddress: kInvalidAddress);
                return OperationStatus.RECORD_ON_DISK;
            }

            // We're in-memory, so it is safe to get the address now.
            var srcLogRecord = hlog.CreateLogRecord(readAtAddress);

            // Get the key hash; we don't write it to operationState (a hot-path struct on the caller's stack) — keyHash
            // is a pending-only field that lives on the rented op's pendingState, and this in-memory branch never goes pending.
            long localKeyHash;
            if (readOptions.KeyHash.HasValue)
                localKeyHash = readOptions.KeyHash.Value;
            else if (!operationState.IsNoKey)
                localKeyHash = storeFunctions.GetKeyHashCode64(key);
            else
            {
                // We have NoKey and an in-memory address so we must get the record to get the key to get the hashcode check for index growth,
                // possibly lock the bucket, etc.
                localKeyHash = storeFunctions.GetKeyHashCode64(srcLogRecord);
            }

            OperationStackContext<TStoreFunctions, TAllocator> stackCtx = new(localKeyHash);
            if (sessionFunctions.Ctx.phase == Phase.IN_PROGRESS_GROW)
                SplitBuckets(stackCtx.hei.hash);

            if (!FindTagAndTryEphemeralSLock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx, out var status))
                return status;

            stackCtx.SetRecordSourceToHashEntry(hlogBase);
            stackCtx.recSrc.LogicalAddress = readAtAddress;
            _ = stackCtx.recSrc.SetPhysicalAddress();

            // Note: We read directly from the address either in memory or pending, so do not do any ReadCache operations.

            try
            {
                // We're not doing RETRY_LATER if there is a Closed record; we only return valid records here.
                // Closed records may be reclaimed by revivification, so we do not return them if we are using the revivification free list.
                if (srcLogRecord.Info.IsClosed && RevivificationManager.UseFreeRecordPool)
                    return OperationStatus.NOTFOUND;
                // We do not check for Tombstone here; we return the record to the caller.

                stackCtx.recSrc.SetHasMainLogSrc();
                operationState.logicalAddress = stackCtx.recSrc.LogicalAddress;

                ReadInfo readInfo = new()
                {
                    Version = sessionFunctions.Ctx.version,
                    Address = stackCtx.recSrc.LogicalAddress,
                    IsFromPending = false,
                };

                // Ignore the return value from the ISessionFunctions calls; we're doing nothing else based on it.
                status = OperationStatus.SUCCESS;
                _ = sessionFunctions.Reader(in srcLogRecord, ref input, ref output, ref readInfo);
            }
            finally
            {
                stackCtx.HandleNewRecordOnException(this);
                EphemeralSUnlock<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, ref stackCtx);
            }
            return status;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void CreatePendingReadContext<TKey, TInput, TOutput, TContext, TSessionFunctionsWrapper>(TKey key, long keyHash, ref TInput input, ref TOutput output, TContext userContext,
                ref OperationState<TInput, TOutput, TContext> operationState, TSessionFunctionsWrapper sessionFunctions,
                long logicalAddress, long initialEntryAddress, long initialLatestLogicalAddress)
             where TKey : IKey, allows ref struct
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // If a re-pend has already moved a populated pendingState onto operationState.pendingOp, reuse it; otherwise rent a
            // fresh op and populate its pendingState. HandleOperationStatus will pick up operationState.pendingOp on RECORD_ON_DISK
            // to finalize the IO issue.
            var op = operationState.pendingOp ?? sessionFunctions.Ctx.RentPendingIoContext();
            ref var pendingState = ref op.pendingState;
            pendingState.type = OperationType.READ;
            pendingState.keyHash = keyHash;
            pendingState.CopyInputsForReadOrRMW(key, ref input, ref output, userContext, sessionFunctions, hlogBase.bufferPool);

            operationState.pendingOp = op;
            operationState.logicalAddress = logicalAddress;
            operationState.initialEntryAddress = initialEntryAddress;
            operationState.initialLatestLogicalAddress = initialLatestLogicalAddress;
        }
    }
}