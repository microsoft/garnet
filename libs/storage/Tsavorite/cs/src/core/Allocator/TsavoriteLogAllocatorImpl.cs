// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;

namespace Tsavorite.core
{
    // This is unused; just allows things to build. TsavoriteLog does not do key comparisons or value operations; it is just a memory allocator.
    using TsavoriteLogStoreFunctions = StoreFunctions<SpanByteComparer, DefaultRecordTriggers>;

    /// <summary>Simple log allocator used by TsavoriteLog</summary>
    public sealed unsafe class TsavoriteLogAllocatorImpl : AllocatorBase<TsavoriteLogStoreFunctions, TsavoriteLogAllocator>
    {
        private readonly OverflowPool<PageUnit<Empty>> freePagePool;

        /// <summary>Constructor</summary>
#pragma warning disable IDE0290 // Use primary constructor
        public TsavoriteLogAllocatorImpl(AllocatorSettings settings)
            : base(settings, new TsavoriteLogStoreFunctions(), @this => new TsavoriteLogAllocator(@this), settings.logger)
        {
            freePagePool = new OverflowPool<PageUnit<Empty>>(4, static p => { });
        }

        /// <inheritdoc />
        protected override void FreeAllAllocatedPages()
        {
            for (var index = 0; index < BufferSize; index++)
            {
                if (IsAllocated(index))
                    FreePage(index);
            }
        }

        /// <summary>
        /// Allocate memory page, pinned in memory
        /// </summary>
        /// <remarks>
        /// The page is left all zeros. TsavoriteLog pages have no <see cref="PageHeader"/> (pageHeaderSize is 0): above page 0,
        /// entries start at the page's first byte, and the scan reads the zeros after a page's last entry as padding to its end.
        /// </remarks>
        /// <param name="index"></param>
        internal void AllocatePage(int index)
        {
            IncrementAllocatedPageCount();

            if (freePagePool.TryGet(out var item))
            {
                pageArrays[index] = item.array;
                pagePointers[index] = item.pointer;
            }
            else
            {
                // No free pages are available so allocate new
                AllocatePinnedPageArray(index);
            }
        }

        void ReturnPage(int index)
        {
            Debug.Assert(index < BufferSize);
            if (pagePointers[index] != default)
            {
                if (useNativeLogPages)
                {
                    // Native pages are not pooled: free the direct-VM block now (evicted/flush-complete).
                    FreeNativeLogPage(index);
                }
                else
                {
                    _ = freePagePool.TryAdd(new()
                    {
                        array = pageArrays[index],
                        pointer = pagePointers[index],
                        value = Empty.Default
                    });
                }
                pageArrays[index] = default;
                pagePointers[index] = default;
                _ = Interlocked.Decrement(ref AllocatedPageCount);
            }
        }

        internal void FreePage(int page)
        {
            ClearPage(page, 0);

            // If the logSizeTracker is not active, then all pages are used once allocated so there's nothing to add to the overflow pool.
            if (logSizeTracker is not null)
                ReturnPage(page % BufferSize);
        }

        /// <summary>
        /// Dispose memory allocator
        /// </summary>
        public override void Dispose()
        {
            base.Dispose();
            freePagePool.Dispose();
        }

        internal int OverflowPageCount => freePagePool.Count;

        /// <summary>The device the log is stored on</summary>
        internal IDevice Device => device;

        /// <inheritdoc/>
        protected override void WriteAsync<TContext>(int flushPage, DeviceIOCompletionCallback callback, PageAsyncFlushResult<TContext> asyncResult)
        {
            WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize],
                    (ulong)GetFileOffsetOfPage(flushPage),
                    (uint)AlignedPageSizeBytes,
                    callback,
                    asyncResult, device);
        }

        /// <inheritdoc/>
        protected override void WriteAsyncToDeviceForSnapshot<TContext>(int startPage, int flushPage, int pageSize, DeviceIOCompletionCallback callback,
            PageAsyncFlushResult<TContext> asyncResult, IDevice device, long fuzzyStartLogicalAddress)
        {
            VerifyCompatibleSectorSize(device);
            var alignedPageSize = (pageSize + (sectorSize - 1)) & ~(sectorSize - 1);

            if (useNativeLogPages)
            {
                // See SpanByteAllocatorImpl.WriteAsyncToDeviceForSnapshot: under the direct-VM backend, skip a page
                // the eviction boundary has already fully passed (its slot pointer is cleared) rather than write from
                // a stale/zero pointer; epoch protection pins a live page for the pointer read, and parking keeps an
                // in-flight write's block mapped.
                var epochTaken = epoch.ResumeIfNotProtected();
                try
                {
                    if (HeadAddress >= GetLogicalAddressOfStartOfPage(flushPage + 1))
                    {
                        asyncResult.flushRequestState = FlushRequestState.WriteNotIssued;
                        return;
                    }
                    WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize],
                                (ulong)GetFileOffsetOfPage(flushPage - startPage),
                                (uint)alignedPageSize, callback, asyncResult, device);
                    // Main device write submitted: its completion callback owns releasing this page's snapshot-IO
                    // unit and buffers. (If WriteInlinePageAsync threw, the flag stays false and the issuer releases.)
                    asyncResult.snapshotDeviceWriteIssued = true;
                }
                finally
                {
                    if (epochTaken)
                        epoch.Suspend();
                }
                return;
            }

            WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize],
                        (ulong)GetFileOffsetOfPage(flushPage - startPage),
                        (uint)alignedPageSize, callback, asyncResult,
                        device);
            asyncResult.snapshotDeviceWriteIssued = true;
        }

        protected override void ReadAsync<TContext>(ulong alignedSourceAddress, IntPtr destinationPtr, uint aligned_read_length,
                DeviceIOCompletionCallback callback, PageAsyncReadResult<TContext> asyncResult, IDevice device)
            => device.ReadAsync(alignedSourceAddress, destinationPtr, aligned_read_length, callback, asyncResult);

        private protected override bool VerifyRecordFromDiskCallback(ref AsyncIOContext ctx, out long prevAddressToRead, out int prevLengthToRead)
            => throw new TsavoriteException("TsavoriteLogAllocator does not support VerifyRecordFromDiskCallback");

        /// <summary>
        /// Iterator interface for pull-scanning Tsavorite log
        /// </summary>
        public override ITsavoriteScanIterator Scan(TsavoriteKV<TsavoriteLogStoreFunctions, TsavoriteLogAllocator> store,
                long beginAddress, long endAddress, DiskScanBufferingMode diskScanBufferingMode, bool includeSealedRecords)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        /// <summary>
        /// Implementation for push-scanning Tsavorite log, called from LogAccessor
        /// </summary>
        internal override bool Scan<TScanFunctions>(TsavoriteKV<TsavoriteLogStoreFunctions, TsavoriteLogAllocator> store,
                long beginAddress, long endAddress, ref TScanFunctions scanFunctions, DiskScanBufferingMode diskScanBufferingMode)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        /// <summary>
        /// Implementation for push-scanning Tsavorite log with a cursor, called from LogAccessor
        /// </summary>
        internal override bool ScanCursor<TScanFunctions>(TsavoriteKV<TsavoriteLogStoreFunctions, TsavoriteLogAllocator> store,
                ScanCursorState scanCursorState, ref long cursor, long count, TScanFunctions scanFunctions, long endAddress, bool validateCursor, long maxAddress,
                bool resetCursor = true, bool includeTombstones = false, bool skipInvalidRecords = false)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        internal override bool UnsafeNullLockingScanLookup<TScanFunctions>(TsavoriteKV<TsavoriteLogStoreFunctions, TsavoriteLogAllocator> store, ScanCursorState scanCursorState, ref long cursor, long count, TScanFunctions scanFunctions, long endAddress, bool validateCursor, long maxAddress, bool resetCursor = true, bool includeTombstones = false)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        /// <summary>
        /// Implementation for push-iterating key versions, called from LogAccessor
        /// </summary>
        internal override bool IterateKeyVersions<TKey, TScanFunctions>(TsavoriteKV<TsavoriteLogStoreFunctions, TsavoriteLogAllocator> store, TKey key,
                long beginAddress, ref TScanFunctions scanFunctions)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        /// <inheritdoc />
        internal override void MemoryPageScan(long beginAddress, long endAddress, IObserver<ITsavoriteScanIterator> observer)
            => throw new TsavoriteException("TsavoriteLogAllocator Scan methods should not be used");

        /// <summary>
        /// Read pages from specified device
        /// </summary>
        /// <remarks>Callers through this type get this overload rather than the base implementation, which bounds an object allocator's record walk
        /// and takes its scan frame; a TsavoriteLog page has no records to walk.</remarks>
        internal void AsyncReadPageFromDeviceToFrame<TContext>(
                                        long readPage,
                                        long untilAddress,
                                        DeviceIOCompletionCallback callback,
                                        TContext context,
                                        BlittableFrame frame,
                                        ref CountdownEvent completed,
                                        long devicePageOffset = 0,
                                        IDevice device = null,
                                        IDevice objectLogDevice = null,
                                        CancellationTokenSource cts = null)
        {
            var usedDevice = device ?? this.device;

            PrepareFrameLoadCompletionEvent(ref completed);

            int pageIndex = (int)(readPage % frame.frameSize);
            if (!frame.IsAllocated(pageIndex))
                frame.Allocate(pageIndex);
            else
                frame.Clear(pageIndex);

            var asyncResult = new PageAsyncReadResult<TContext>()
            {
                page = readPage,
                context = context,
                handle = completed,
                cts = cts
            };

            // The read length covers whole entries; an entry that starts below untilAddress may end above it, and the scan returns it.
            var readLength = GetFrameReadLength(readPage, untilAddress, out _);

            var offsetInFile = (ulong)GetFileOffsetOfPage(device != null ? readPage - devicePageOffset : readPage);

            usedDevice.ReadAsync(offsetInFile, (IntPtr)frame.pointers[pageIndex], readLength, callback, asyncResult);
        }
    }
}