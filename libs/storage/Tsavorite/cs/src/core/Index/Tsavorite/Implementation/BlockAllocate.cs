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
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryBlockAllocate<TInput, TOutput, TContext>(
                AllocatorBase<TStoreFunctions, TAllocator> allocator,
                int recordSize,
                out long logicalAddress,
                ref OperationState<TInput, TOutput, TContext> operationState,
                out OperationStatus internalStatus,
                out bool refreshedEpoch)
        {
            operationState.flushEvent = allocator.flushEvent;
            if (allocator.TryAllocateRetryNow(recordSize, out logicalAddress, out refreshedEpoch))
            {
                operationState.flushEvent = default;
                internalStatus = OperationStatus.SUCCESS;
                return true;
            }

            // logicalAddress less than 0 (RETRY_NOW) should already have been handled. We expect flushEvent to be signaled.
            Debug.Assert(logicalAddress == 0, "Expected RETRY_LATER");
            internalStatus = OperationStatus.ALLOCATE_FAILED;
            return false;
        }

        /// <summary>Options for TryAllocateRecord.</summary>
        internal struct AllocateOptions
        {
            /// <summary>If true, use the non-revivification recycling of records that failed to CAS and are carried in OperationState through RETRY.</summary>
            internal bool recycle;

            /// <summary>If true, the source record is elidable so we can try to elide from the tag chain (and transfer it to the FreeList if we're doing Revivification).</summary>
            internal bool elideSourceRecord;
        };

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryAllocateRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, ref OperationState<TInput, TOutput, TContext> operationState,
                                                       ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, ref RecordSizeInfo sizeInfo, AllocateOptions options,
                                                       out long newLogicalAddress, out long newPhysicalAddress, out OperationStatus status)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            status = OperationStatus.SUCCESS;

            // MinRevivAddress is also needed for operationState-based record reuse.
            var minRevivAddress = GetMinRevivifiableAddress();

            // If are eliding the first record in the tag chain, then there can be no others; we are removing the only record in the chain. Otherwise, the new record must be above hei.Address.
            if ((minRevivAddress <= stackCtx.hei.Address) && (!options.elideSourceRecord || stackCtx.hei.Address != stackCtx.recSrc.LogicalAddress))
                minRevivAddress = stackCtx.hei.Address;

            // A (v+1) record must never land below the checkpoint's fuzzy-region start: the snapshot includes every record
            // below that address regardless of its version bit, so reusing a lower address would leak (v+1) data into the
            // checkpoint image. This applies to both reuse paths below, including an allocation that was saved before the
            // version shift and is only now being retried as (v+1).
            if (sessionFunctions.Ctx.IsInV1)
            {
                var fuzzyStartAddress = _hybridLogCheckpoint.info.startLogicalAddress;
                if (fuzzyStartAddress > minRevivAddress)
                    minRevivAddress = fuzzyStartAddress;
            }

            if (options.recycle && operationState.retryNewLogicalAddress != kInvalidAddress
                    && GetAllocationForRetry(sessionFunctions, ref operationState, minRevivAddress, in sizeInfo, out newLogicalAddress, out newPhysicalAddress))
            {
                new LogRecord(newPhysicalAddress).PrepareForRevivification(ref sizeInfo);
                return true;
            }
            if (RevivificationManager.UseFreeRecordPool)
            {
                if (TryTakeFreeRecord<TInput, TOutput, TContext, TSessionFunctionsWrapper>(sessionFunctions, in sizeInfo, minRevivAddress, out newLogicalAddress, out newPhysicalAddress))
                {
                    new LogRecord(newPhysicalAddress).PrepareForRevivification(ref sizeInfo);
                    return true;
                }
            }

            // Spin to make sure newLogicalAddress is > recSrc.LatestLogicalAddress (the .PreviousAddress and CAS comparison value).
            while (true)
            {
                if (!TryBlockAllocate(hlogBase, sizeInfo.AllocatedInlineRecordSize, out newLogicalAddress, ref operationState, out status, out var refreshedEpoch))
                    break;

                newPhysicalAddress = hlogBase.GetPhysicalAddress(newLogicalAddress);

                // Without an epoch refresh the in-memory source cannot have been evicted, but another thread may have moved HeadAddress past it,
                // so we still check for address safety.
                if (!refreshedEpoch && VerifyInMemoryAddresses(ref stackCtx))
                {
                    if (newLogicalAddress > stackCtx.recSrc.LatestLogicalAddress)
                        return true;

                    // This allocation is below the necessary address so put it on the free list or abandon it, then repeat the loop.
                    if (TryFreeListAbandonedAllocation(newLogicalAddress, newPhysicalAddress, in sizeInfo, ref sessionFunctions.Ctx.RevivificationStats))
                        continue;
                    _ = Thread.Yield();
                    continue;
                }

                // The allocation refreshed the epoch, or the in-memory source dropped below HeadAddress during BlockAllocate. Save the
                // record for retry if we can and return RETRY_LATER; the retry reuses the record. A refresh lets a checkpoint transition, or an
                // index resize, that waits for this thread pass while this attempt still acts in the phase and version, and on the hash table, it
                // read at its start: for example, a (v) record could land beyond the tail a checkpoint of v has sampled and be logged as (v), so
                // neither recovery from that checkpoint nor replay of the AOF after it would contain the write. RETRY_LATER's InternalRefresh
                // re-reads the phase and version, and the retry repeats the lookup.
                if (options.recycle)
                {
                    var logRecord = new LogRecord(newPhysicalAddress);
                    logRecord.InitializeForReuse(in sizeInfo);
                    SaveAllocationForRetry(ref operationState, newLogicalAddress, newPhysicalAddress);
                }
                else
                    LogRecord.GetInfoRef(newPhysicalAddress).SetInvalid();      // Skip on log scan
                status = OperationStatus.RETRY_LATER;
                break;
            }

            newPhysicalAddress = 0;
            return false;
        }

        /// <summary>
        /// Offer an allocation that cannot be inserted to the free-record pool, or leave it for log walks to skip.
        /// </summary>
        /// <returns>Whether the pool took the allocation.</returns>
        /// <remarks>Called only on a cold path: <c>TryAllocateRecord</c> calls it only when its tail allocation is not above the key's
        /// latest record, which was found before the allocation reserved its address. Every other insert returns before the call, so
        /// <see cref="MethodImplOptions.NoInlining"/> costs inserts nothing; it keeps this rarely run code out of <c>TryAllocateRecord</c>,
        /// which every insert runs.</remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal bool TryFreeListAbandonedAllocation(long logicalAddress, long physicalAddress, in RecordSizeInfo sizeInfo, ref RevivificationStats revivStats)
        {
            // Without the pool nothing writes a header here; the allocation's zeroed words walk as null records.
            if (!RevivificationManager.UseFreeRecordPool)
                return false;

            // Set up a simple LogRecord with specified key size and value size taking the entire non-key space (we don't have optionals now)
            // so revivification can read the record size.
            var logRecord = hlog.CreateLogRecord(logicalAddress, physicalAddress);
            logRecord.InitializeForReuse(in sizeInfo);

            // Call RevivificationManager.TryAdd() directly, as here we've done InitializeForReuse of a new record so don't want OnDispose.
            if (RevivificationManager.TryAdd(logicalAddress, ref logRecord, ref revivStats))
                return true;

            // InitializeForReuse wrote a valid header with an empty key, and the pool refuses an address below its minimum before
            // sealing it. Invalidate the header in place; otherwise scans, compaction, and recovery treat it as a live record.
            LogRecord.GetInfoRef(physicalAddress).SetInvalid();
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryAllocateRecordReadCache<TInput, TOutput, TContext>(ref OperationState<TInput, TOutput, TContext> operationState, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx,
                                                       in RecordSizeInfo recordSizeInfo, out long newLogicalAddress, out long newPhysicalAddress, out OperationStatus status)
        {
            // Spin to make sure the start of the tag chain is not readcache, or that newLogicalAddress is > the first address in the tag chain.
            while (true)
            {
                // A read-cache record belongs to no checkpoint, and one lost to an index resize costs only a later disk read, so a refresh
                // here needs no retry.
                if (!TryBlockAllocate(readcacheBase, recordSizeInfo.AllocatedInlineRecordSize, out newLogicalAddress, ref operationState, out status, out _))
                    break;
                newPhysicalAddress = readcacheBase.GetPhysicalAddress(newLogicalAddress);

                if (VerifyInMemoryAddresses(ref stackCtx))
                {
                    if (!stackCtx.hei.IsReadCache || newLogicalAddress > AbsoluteAddress(stackCtx.hei.Address))
                        return true;

                    // This allocation is below the necessary address so abandon it and repeat the loop.
                    TsavoriteKV<TStoreFunctions, TAllocator>.ReadCacheAbandonRecord(newPhysicalAddress);
                    _ = Thread.Yield();
                    continue;
                }

                // The in-memory source dropped below HeadAddress during BlockAllocate. Abandon the record (TODO: reuse readcache records) and return RETRY_LATER.
                TsavoriteKV<TStoreFunctions, TAllocator>.ReadCacheAbandonRecord(newPhysicalAddress);
                status = OperationStatus.RETRY_LATER;
                break;
            }

            newPhysicalAddress = 0;
            return false;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]  // Do not inline, to keep CreateNewRecord* lean
        void SaveAllocationForRetry<TInput, TOutput, TContext>(ref OperationState<TInput, TOutput, TContext> operationState, long logicalAddress, long physicalAddress)
        {
            ref var recordInfo = ref LogRecord.GetInfoRef(physicalAddress);

            // TryAllocateRecord may stash this before WriteRecordInfo is called, leaving .PreviousAddress set to kInvalidAddress.
            // This is zero, and setting Invalid will result in recordInfo.IsNull being true, which will cause log-scan problems.
            // We don't need whatever .PreviousAddress was there, so set it to kTempInvalidAddress (which is nonzero).
            recordInfo.PreviousAddress = kTempInvalidAddress;
            recordInfo.SetInvalid();    // Skip on log scan

            operationState.retryNewLogicalAddress = logicalAddress < hlogBase.HeadAddress ? kInvalidAddress : logicalAddress;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]  // Do not inline, to keep TryAllocateRecord lean
        bool GetAllocationForRetry<TInput, TOutput, TContext, TSessionFunctionsWrapper>(TSessionFunctionsWrapper sessionFunctions, ref OperationState<TInput, TOutput, TContext> operationState, long minAddress,
                in RecordSizeInfo sizeInfo, out long newLogicalAddress, out long newPhysicalAddress)
            where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
        {
            // Use an earlier allocation from a failed operation, if possible.
            newLogicalAddress = operationState.retryNewLogicalAddress;
            operationState.retryNewLogicalAddress = 0;

            if (newLogicalAddress <= minAddress || newLogicalAddress < hlogBase.HeadAddress)
            {
                // The record is too small or dropped below headAddress.
                goto Fail;
            }

            newPhysicalAddress = hlogBase.GetPhysicalAddress(newLogicalAddress);
            var newLogRecord = new LogRecord(newPhysicalAddress);

            if (newLogRecord.AllocatedSize < sizeInfo.AllocatedInlineRecordSize)
                goto Fail;
            return true;

        Fail:
            // Only dispose if the record is still in memory. If the page was evicted (address < HeadAddress),
            // the record's heap fields were already cleared by OnDispose before SaveAllocationForRetry, and
            // the page memory may have been recycled — accessing it would crash or corrupt live records.
            if (newLogicalAddress >= hlogBase.HeadAddress)
            {
                var logRecord = hlog.CreateLogRecord(newLogicalAddress);
                OnDispose(ref logRecord, DisposeReason.CASAndRetryFailed);
            }
            newPhysicalAddress = 0;
            return false;
        }
    }
}