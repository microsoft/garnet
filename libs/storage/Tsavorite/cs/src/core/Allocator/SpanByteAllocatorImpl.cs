// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
    // Allocator for ReadOnlySpan<byte> Key and Span<byte> Value.
    internal sealed unsafe class SpanByteAllocatorImpl<TStoreFunctions> : AllocatorBase<TStoreFunctions, SpanByteAllocator<TStoreFunctions>>
        where TStoreFunctions : IStoreFunctions
    {
        private OverflowPool<PageUnit<Empty>> freePagePool;

        public SpanByteAllocatorImpl(AllocatorSettings settings, TStoreFunctions storeFunctions, Func<object, SpanByteAllocator<TStoreFunctions>> wrapperCreator)
            : base(settings, storeFunctions, wrapperCreator, settings.logger)
        {
            freePagePool = new OverflowPool<PageUnit<Empty>>(4, static p => { });
            pageHeaderSize = PageHeader.Size;

            // Superseding a record elides it, or clears its optional fields, in the live page, so a flush must not write a durable record from there.
            KeepPartialSectorImages();
        }

        internal int OverflowPageCount => freePagePool.Count;

        /// <inheritdoc />
        protected override void FreeAllAllocatedPages()
        {
            for (int index = 0; index < BufferSize; index++)
            {
                if (IsAllocated(index))
                    FreePage(index);
            }
        }

        /// <summary>Allocate memory page, pinned in memory, and in sector aligned form, if possible</summary>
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
            PageHeader.Initialize(pagePointers[index]);
        }

        void ReturnPage(int index)
        {
            Debug.Assert(index < BufferSize);
            if (pagePointers[index] != default)
            {
                if (useNativeLogPages)
                {
                    // Recycle the direct-VM block via nativeFreePagePool for reuse (evicted/flush-complete, so no
                    // device IO references it). FreePage zeroed the inline bytes via ClearPage before this call, so
                    // a later AllocatePinnedPageArray that reuses the block sees a clean page.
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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal LogRecord CreateLogRecord(long logicalAddress) => CreateLogRecord(logicalAddress, GetPhysicalAddress(logicalAddress));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal LogRecord CreateLogRecord(long logicalAddress, long physicalAddress) => new(physicalAddress);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetRMWCopyRecordSize<TSourceLogRecord, TInput, TVariableLengthInput>(in TSourceLogRecord srcLogRecord, ref TInput input, TVariableLengthInput varlenInput)
            where TSourceLogRecord : ISourceLogRecord
            where TVariableLengthInput : IVariableLengthInput<TInput>
        {
            // Used by RMW to determine the length of copy destination (client uses Input to fill in whether ETag and Expiration are inluded); Filler information is not needed.
            var sizeInfo = new RecordSizeInfo() { FieldInfo = varlenInput.GetRMWModifiedFieldInfo(in srcLogRecord, ref input) };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetRMWInitialRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>
        {
            // Used by RMW to determine the length of initial destination (client uses Input to fill in whether ETag and Expiration are inluded); Filler information is not needed.
            var sizeInfo = new RecordSizeInfo() { FieldInfo = varlenInput.GetRMWInitialFieldInfo(key, ref input) };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetUpsertRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, ReadOnlySpan<byte> value, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>
        {
            // Used by Upsert to determine the length of insert destination (client uses Input to fill in whether ETag and Expiration are inluded); Filler information is not needed.
            var sizeInfo = new RecordSizeInfo() { FieldInfo = varlenInput.GetUpsertFieldInfo(key, value, ref input) };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TKey key, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TSourceLogRecord : ISourceLogRecord
            where TVariableLengthInput : IVariableLengthInput<TInput>
        {
            // Used by Upsert to determine the length of insert destination (client uses Input to fill in whether ETag and Expiration are inluded); Filler information is not needed.
            var sizeInfo = new RecordSizeInfo() { FieldInfo = varlenInput.GetUpsertFieldInfo(key, in inputLogRecord, ref input) };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetUpsertRecordSize<TKey, TInput, TVariableLengthInput>(TKey key, IHeapObject value, ref TInput input, TVariableLengthInput varlenInput)
            where TKey : IKey, allows ref struct
            where TVariableLengthInput : IVariableLengthInput<TInput>
        {
            // Used by Upsert to determine the length of insert destination (client uses Input to fill in whether ETag and Expiration are inluded); Filler information is not needed.
            var sizeInfo = new RecordSizeInfo() { FieldInfo = varlenInput.GetUpsertFieldInfo(key, value, ref input) };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordSizeInfo GetDeleteRecordSize<TKey>(TKey key)
            where TKey : IKey, allows ref struct
        {
            // Used by Delete to determine the length of a new tombstone record. Does not require an ISessionFunctions method.
            var sizeInfo = new RecordSizeInfo()
            {
                FieldInfo = new()
                {
                    KeySize = key.KeyBytes.Length,
                    ValueSize = 0,  // No payload for the default value
                    ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key),
                    HasETag = false,
                    HasExpiration = false
                }
            };
            PopulateRecordSizeInfo(ref sizeInfo);
            return sizeInfo;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void PopulateRecordSizeInfo(ref RecordSizeInfo sizeInfo)
        {
            Debug.Assert(sizeInfo.word == 0, "RecordSizeInfo should not be reused");

            // For SpanByteAllocator, we are always inline.
            // Key
            sizeInfo.SetKeyIsInline();
            var keySize = sizeInfo.FieldInfo.KeySize;
            if (keySize < 0)
                throw new TsavoriteException($"Key length cannot be negative (got {keySize})");
            if (keySize > 1 << LogSettings.kMaxStringSizeBits)
                throw new TsavoriteException($"Max inline key size is {1 << LogSettings.kMaxStringSizeBits}");

            // Value
            sizeInfo.MaxInlineValueSize = int.MaxValue; // Not currently doing out-of-line for SpanByteAllocator
            sizeInfo.SetValueIsInline();
            var valueSize = sizeInfo.FieldInfo.ValueSize;

            // Record
            sizeInfo.CalculateSizes(keySize, valueSize);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void OnDispose(ref LogRecord logRecord, DisposeReason disposeReason)
        {
            if (logRecord.IsSet)
            {
                storeFunctions.OnDispose(ref logRecord, disposeReason);

                logRecord.ClearOptionals();
            }
        }

        /// <summary>
        /// A terminal release: run the delete trigger and change nothing else. This allocator's records have no out-of-line fields, and the
        /// optionals stay, because nothing reads a superseded or elided record's expiration or ETag; so the release changes none of the record's
        /// bytes, which a scan may be copying without a lock.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ReleaseInPlace(ref LogRecord logRecord, DisposeReason disposeReason)
        {
            if (logRecord.IsSet)
                storeFunctions.OnDispose(ref logRecord, disposeReason);
        }

        internal void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason disposeReason) { /* This allocator has no IHeapObject */ }

        /// <summary>
        /// Dispose memory allocator
        /// </summary>
        public override void Dispose()
        {
            var localFreePagePool = Interlocked.Exchange(ref freePagePool, null);
            if (localFreePagePool != null)
            {
                localFreePagePool.Dispose();
                base.Dispose();
            }
        }

        protected override void WriteAsync<TContext>(int flushPage, DeviceIOCompletionCallback callback, PageAsyncFlushResult<TContext> asyncResult)
        {
            // A ReadOnly flush of part of a page may start mid-sector, after records that are already durable.
            if (asyncResult.partial && asyncResult.flushRequestState == FlushRequestState.ReadOnly)
                WriteInlinePartialPageForReadOnlyAsync(flushPage, (ulong)GetFileOffsetOfPage(flushPage), callback, asyncResult, device);
            else
                WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize], (ulong)GetFileOffsetOfPage(flushPage),
                        (uint)AlignedPageSizeBytes, callback, asyncResult, device);
        }

        protected override void WriteAsyncToDeviceForSnapshot<TContext>(int startPage, int flushPage, int pageSize, DeviceIOCompletionCallback callback,
            PageAsyncFlushResult<TContext> asyncResult, IDevice device, long fuzzyStartLogicalAddress)
        {
            VerifyCompatibleSectorSize(device);
            if (useNativeLogPages)
            {
                // Direct-VM backend: an evicted page's slot pointer is cleared (its block may be parked for free), so
                // do not issue a snapshot write from a stale/zero pointer. Under epoch protection (which pins the page
                // against eviction while held), skip a page the eviction boundary has already fully passed — recovery
                // reads such pages from the main log (its recovery start is never below HeadAddress). If the page is
                // still live, the pointer read here is valid; should the page be evicted after we release the epoch
                // while the async write is in flight, FreeNativeLogPage parks (does not unmap) its block.
                var epochTaken = epoch.ResumeIfNotProtected();
                try
                {
                    if (HeadAddress >= GetLogicalAddressOfStartOfPage(flushPage + 1))
                    {
                        asyncResult.flushRequestState = FlushRequestState.WriteNotIssued;
                        return;
                    }
                    WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize], (ulong)GetFileOffsetOfPage(flushPage - startPage),
                                (uint)AlignedPageSizeBytes, callback, asyncResult, device);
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
            WriteInlinePageAsync((IntPtr)pagePointers[flushPage % BufferSize], (ulong)GetFileOffsetOfPage(flushPage - startPage),
                        (uint)AlignedPageSizeBytes, callback, asyncResult, device);
            asyncResult.snapshotDeviceWriteIssued = true;
        }

        protected override void ReadAsync<TContext>(ulong alignedSourceAddress, IntPtr destinationPtr, uint aligned_read_length,
            DeviceIOCompletionCallback callback, PageAsyncReadResult<TContext> asyncResult, IDevice device)
            => device.ReadAsync(alignedSourceAddress, destinationPtr, aligned_read_length, callback, asyncResult);

        /// <summary>
        /// Iterator interface for pull-scanning Tsavorite log
        /// </summary>
        public override ITsavoriteScanIterator Scan(TsavoriteKV<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> store,
                long beginAddress, long endAddress, DiskScanBufferingMode diskScanBufferingMode, bool includeClosedRecords)
            => new SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>>(store, this, beginAddress, endAddress, epoch, diskScanBufferingMode, includeClosedRecords: includeClosedRecords, logger: logger);

        /// <summary>
        /// Implementation for push-scanning Tsavorite log, called from LogAccessor
        /// </summary>
        internal override bool Scan<TScanFunctions>(TsavoriteKV<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> store,
                long beginAddress, long endAddress, ref TScanFunctions scanFunctions, DiskScanBufferingMode diskScanBufferingMode)
        {
            using SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> iter = new(store, this, beginAddress, endAddress, epoch, diskScanBufferingMode,
                logger: logger, includeValues: scanFunctions.IncludeValues);
            return PushScanImpl(beginAddress, endAddress, ref scanFunctions, iter);
        }

        /// <summary>
        /// Implementation for push-scanning Tsavorite log with a cursor, called from LogAccessor
        /// </summary>
        internal override bool ScanCursor<TScanFunctions>(TsavoriteKV<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> store,
                ScanCursorState scanCursorState, ref long cursor, long count, TScanFunctions scanFunctions, long endAddress, bool validateCursor, long maxAddress, bool resetCursor = true,
                bool includeTombstones = false, bool skipInvalidRecords = false)
        {
            using SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> iter = new(store, this, cursor, endAddress, epoch, GetScanCursorBufferingMode(count),
                includeClosedRecords: maxAddress < long.MaxValue, unsafeSkipLocking: false, logger: logger, includeValues: scanFunctions.IncludeValues,
                invalidRecordFilter: skipInvalidRecords ? InvalidRecordScanFilter.SkipAll : InvalidRecordScanFilter.SkipUnsealed);
            return ScanLookup<PinnedSpanByte, SpanByteAndMemory, TScanFunctions, SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>>>(store, scanCursorState,
                ref cursor, count, scanFunctions, iter, validateCursor, maxAddress, resetCursor: resetCursor, includeTombstones: includeTombstones);
        }

        /// <summary>
        /// Version of <see cref="ScanCursor"/> that does no locking.
        /// </summary>
        internal override bool UnsafeNullLockingScanLookup<TScanFunctions>(TsavoriteKV<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> store, ScanCursorState scanCursorState, ref long cursor, long count, TScanFunctions scanFunctions, long endAddress, bool validateCursor, long maxAddress, bool resetCursor = true, bool includeTombstones = false)
        {
            using SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> iter = new(store, this, cursor, endAddress, epoch, GetScanCursorBufferingMode(count),
                includeClosedRecords: maxAddress < long.MaxValue, unsafeSkipLocking: true, includeValues: false, invalidRecordFilter: InvalidRecordScanFilter.SkipUnsealed, logger: logger);
            return UnsafeNullLockingScanLookup<PinnedSpanByte, SpanByteAndMemory, TScanFunctions, SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>>>(store, scanCursorState,
                ref cursor, count, scanFunctions, iter, validateCursor, maxAddress, resetCursor: resetCursor, includeTombstones: includeTombstones);
        }

        /// <summary>
        /// Implementation for push-iterating key versions, called from LogAccessor
        /// </summary>
        internal override bool IterateKeyVersions<TKey, TScanFunctions>(TsavoriteKV<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> store,
                TKey key, long beginAddress, ref TScanFunctions scanFunctions)
        {
            using SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>> iter = new(store, this, beginAddress, epoch, logger: logger);
            return IterateHashChain(store, key, beginAddress, ref scanFunctions, iter);
        }

        /// <inheritdoc />
        internal override void MemoryPageScan(long beginAddress, long endAddress, IObserver<ITsavoriteScanIterator> observer)
        {
            using var iter = new SpanByteScanIterator<TStoreFunctions, SpanByteAllocator<TStoreFunctions>>(store: null, this, beginAddress, endAddress, epoch, DiskScanBufferingMode.NoBuffering, InMemoryScanBufferingMode.NoBuffering,
                    includeClosedRecords: false, assumeInMemory: true, logger: logger);
            observer?.OnNext(iter);
        }
    }
}