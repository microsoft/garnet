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
        /// Allocate <paramref name="recordSize"/> bytes at the tail of <paramref name="allocator"/>'s log, unless the allocation must wait for a
        /// flush to free memory.
        /// </summary>
        /// <param name="allocator">The log to allocate in.</param>
        /// <param name="recordSize">The number of bytes to allocate.</param>
        /// <param name="logicalAddress">The allocated address, or 0 if the allocation must wait for a flush.</param>
        /// <param name="operationState">The operation's state, which keeps the flush event to wait on.</param>
        /// <param name="internalStatus">SUCCESS if allocated; ALLOCATE_FAILED if the allocation must wait for a flush; SUCCESS, with no
        /// allocation, for a read's copy that is skipped.</param>
        /// <param name="isReadCopy">Whether the allocation is for a read's copy of its record to the tail. If FlushedUntilAddress has stopped at a
        /// failed flush, so that the wait would never end, such a copy is skipped, since the read already has its record; any other allocation
        /// throws <see cref="TsavoriteFlushFailedException"/>.</param>
        /// <returns>Whether the allocation succeeded.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryBlockAllocate<TInput, TOutput, TContext>(
                AllocatorBase<TStoreFunctions, TAllocator> allocator,
                int recordSize,
                out long logicalAddress,
                ref OperationState<TInput, TOutput, TContext> operationState,
                out OperationStatus internalStatus,
                bool isReadCopy = false)
        {
            operationState.flushEvent = allocator.flushEvent;
            if (allocator.TryAllocateRetryNow(recordSize, out logicalAddress))
            {
                operationState.flushEvent = default;
                internalStatus = OperationStatus.SUCCESS;
                return true;
            }

            // logicalAddress less than 0 (RETRY_NOW) should already have been handled. We expect flushEvent to be signaled.
            Debug.Assert(logicalAddress == 0, "Expected RETRY_LATER");

            // The allocation waits for a flush to free memory, which never happens once FlushedUntilAddress has stopped at a failed flush
            if (isReadCopy && allocator.IsFlushStoppedAtFailure())
            {
                operationState.flushEvent = default;
                internalStatus = OperationStatus.SUCCESS;
                return false;
            }
            allocator.ThrowIfFlushStoppedAtFailure();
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

            /// <summary>If true, the record is a tombstone, which may be appended up to the delete limit rather than the write limit.</summary>
            internal bool isTombstone;

            /// <summary>If true, the record is a copy to the tail. A read's copy is skipped, rather than failing, at the write limit, and when the
            /// log cannot free memory for it because FlushedUntilAddress has stopped at a failed flush.</summary>
            internal bool isCopyToTail;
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

            // The new record must be above hei.Address. A tag chain's records are in decreasing address order, and when the source record is elided
            // (it is the chain's only record, so it is hei.Address) an update must still not move its key to a lower address: a scan that has already
            // passed that address would miss the key, while the source record it has yet to reach is elided.
            if (minRevivAddress <= stackCtx.hei.Address)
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

            // An append that would move the tail is refused at the write limit, or at the delete limit for a tombstone, before it allocates, so that
            // it cannot use the space reserved for compaction copies; those continue to the allocation limit.
            if (hlogBase.GetTailPageStartAddress() >= (options.isTombstone ? deleteLimitAddress : writeLimitAddress) && !sessionFunctions.Ctx.isCompactionSession)
            {
                newLogicalAddress = 0;
                newPhysicalAddress = 0;
                return RefuseAppend(options.isCopyToTail, options.isTombstone, out status);
            }

            // Spin to make sure newLogicalAddress is > recSrc.LatestLogicalAddress (the .PreviousAddress and CAS comparison value).
            while (true)
            {
                if (!TryBlockAllocate(hlogBase, sizeInfo.AllocatedInlineRecordSize, out newLogicalAddress, ref operationState, out status,
                        isReadCopy: options.isCopyToTail && !sessionFunctions.Ctx.isCompactionSession))
                    break;

                newPhysicalAddress = hlogBase.GetPhysicalAddress(newLogicalAddress);

                // If allocation had to flush and did it inline, then the epoch was refreshed and we need to check for address safety.
                if (VerifyInMemoryAddresses(ref stackCtx))
                {
                    if (newLogicalAddress > stackCtx.recSrc.LatestLogicalAddress)
                        return true;

                    // This allocation is below the necessary address so put it on the free list or abandon it, then repeat the loop.
                    if (RevivificationManager.UseFreeRecordPool)
                    {
                        // Set up a simple LogRecord with specified key size and value size taking the entire non-key space (we don't have optionals now)
                        // so revivification can read the record size.
                        var logRecord = hlog.CreateLogRecord(newLogicalAddress, newPhysicalAddress);
                        logRecord.InitializeForReuse(in sizeInfo);

                        // Call RevivificationManager.TryAdd() directly, as here we've done InitializeForReuse of a new record so don't want OnDispose.
                        if (RevivificationManager.TryAdd(newLogicalAddress, ref logRecord, ref sessionFunctions.Ctx.RevivificationStats))
                            continue;
                    }
                    LogRecord.GetInfo(newPhysicalAddress).SetInvalid();  // Skip on log scan
                    _ = Thread.Yield();
                    continue;
                }

                // The in-memory source dropped below HeadAddress during BlockAllocate. Save the record for retry if we can and return RETRY_LATER.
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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool TryAllocateRecordReadCache<TInput, TOutput, TContext>(ref OperationState<TInput, TOutput, TContext> operationState, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx,
                                                       in RecordSizeInfo recordSizeInfo, out long newLogicalAddress, out long newPhysicalAddress, out OperationStatus status)
        {
            // Spin to make sure the start of the tag chain is not readcache, or that newLogicalAddress is > the first address in the tag chain.
            while (true)
            {
                if (!TryBlockAllocate(readcacheBase, recordSizeInfo.AllocatedInlineRecordSize, out newLogicalAddress, ref operationState, out status))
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
            recordInfo.SetPreviousAddress(kTempInvalidAddress);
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