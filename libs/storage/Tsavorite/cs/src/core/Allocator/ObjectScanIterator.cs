// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    /// <summary>
    /// Scan iterator for hybrid log
    /// </summary>
    internal sealed unsafe class ObjectScanIterator<TStoreFunctions, TAllocator> : ScanIteratorBase<TAllocator>, ITsavoriteScanIterator, IPushScanIterator
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        private readonly TsavoriteKV<TStoreFunctions, TAllocator> store;
        private readonly AllocatorBase<TStoreFunctions, TAllocator> hlogBase;
        private readonly BlittableFrame frame;
        private readonly ObjectScanFrame[] objectFrames;
        private ObjectIdMap scanObjectIdMap;

        private SectorAlignedMemory recordBuffer;
        private readonly bool assumeInMemory;
        private readonly bool includeValues = true;

        /// <summary>Invalid records to skip before copying their fields; see <see cref="InvalidRecordScanFilter"/>.</summary>
        private readonly InvalidRecordScanFilter invalidRecordFilter;

        private readonly bool unsafeSkipLocking;

        private DiskLogRecord diskLogRecord;
        private bool currentRecordFromDisk;

        /// <summary>
        /// Constructor
        /// </summary>
        /// <param name="store"></param>
        /// <param name="hlogBase">The fully derived log implementation</param>
        /// <param name="beginAddress"></param>
        /// <param name="endAddress"></param>
        /// <param name="diskScanBufferingMode"></param>
        /// <param name="memScanBufferingMode"></param>
        /// <param name="includeClosedRecords"></param>
        /// <param name="epoch">Epoch to use for protection; may be null if <paramref name="assumeInMemory"/> is true.</param>
        /// <param name="assumeInMemory">Provided address range is known by caller to be in memory, even if less than HeadAddress</param>
        /// <param name="unsafeSkipLocking">Do not acquire locks, this is unsafe unless outside synchronization is employed</param>
        /// <param name="logger"></param>
        /// <param name="includeValues">Whether in-memory snapshots must retain values.</param>
        /// <param name="invalidRecordFilter">Invalid records to skip before copying their fields.</param>
        internal ObjectScanIterator(TsavoriteKV<TStoreFunctions, TAllocator> store, AllocatorBase<TStoreFunctions, TAllocator> hlogBase,
                long beginAddress, long endAddress, LightEpoch epoch, DiskScanBufferingMode diskScanBufferingMode,
                InMemoryScanBufferingMode memScanBufferingMode = InMemoryScanBufferingMode.NoBuffering,
                bool includeClosedRecords = false, bool assumeInMemory = false, bool unsafeSkipLocking = false, ILogger logger = null, bool includeValues = true,
                InvalidRecordScanFilter invalidRecordFilter = InvalidRecordScanFilter.None)
            : base(beginAddress == 0 ? hlogBase.GetFirstValidLogicalAddressOnPage(0) : beginAddress, endAddress, diskScanBufferingMode, memScanBufferingMode,
                  includeClosedRecords, epoch, hlogBase.LogPageSizeBits, hlogBase._wrapper, logger: logger)
        {
            this.store = store;
            this.unsafeSkipLocking = unsafeSkipLocking;
            this.hlogBase = hlogBase;
            this.assumeInMemory = assumeInMemory;
            this.includeValues = includeValues;
            this.invalidRecordFilter = invalidRecordFilter;
            if (frameSize > 0)
            {
                frame = new BlittableFrame(frameSize, hlogBase.PageSize, hlogBase.GetDeviceSectorSize());
                objectFrames = new ObjectScanFrame[frameSize];
            }
        }

        /// <summary>
        /// Constructor for use with tail-to-head push iteration of the passed key's record versions
        /// </summary>
        internal ObjectScanIterator(TsavoriteKV<TStoreFunctions, TAllocator> store, AllocatorBase<TStoreFunctions, TAllocator> hlogBase,
                long beginAddress, LightEpoch epoch, ILogger logger = null)
            : base(beginAddress == 0 ? hlogBase.GetFirstValidLogicalAddressOnPage(0) : beginAddress, hlogBase.GetTailAddress(),
                DiskScanBufferingMode.SinglePageBuffering, InMemoryScanBufferingMode.NoBuffering, false, epoch, hlogBase.LogPageSizeBits, hlogBase._wrapper, logger: logger)
        {
            this.store = store;
            this.hlogBase = hlogBase;
            assumeInMemory = false;
            if (frameSize > 0)
            {
                frame = new BlittableFrame(frameSize, hlogBase.PageSize, hlogBase.GetDeviceSectorSize());
                objectFrames = new ObjectScanFrame[frameSize];
            }
        }

        #region TODO Unify with SpanByteScanIterator
        /// <inheritdoc/>
        public bool SnapCursorToLogicalAddress(ref long cursor)
        {
            Debug.Assert(currentAddress == -1, "SnapCursorToLogicalAddress must be called before GetNext()");
            Debug.Assert(nextAddress == cursor, "SnapCursorToLogicalAddress should have nextAddress == cursor");

            if (!InitializeGetNextAndAcquireEpoch(out var stopAddress))
                return false;
            try
            {
                if (!LoadPageIfNeeded(out var headAddress, out var currentPage, stopAddress))
                    return false;
                beginAddress = nextAddress = SnapToLogicalAddressBoundary(ref cursor, headAddress, currentPage);
            }
            finally
            {
                epoch?.Suspend();
            }
            return true;
        }

        private bool InitializeGetNextAndAcquireEpoch(out long stopAddress)
        {
            DisposeCurrentRecord();
            currentAddress = nextAddress;

            // Acquire the epoch BEFORE sampling Initializing / TailAddress / HeadAddress /
            // pagePointers, so that any allocator state we read is consistent with the epoch
            // we hold.
            epoch?.Resume();

            // If a concurrent Reset is rebuilding the allocator, terminate the iteration
            // cleanly — Reset is a wholesale wipe, the records we were iterating are gone,
            // and the address range we were stepping through no longer maps to live data.
            // Also avoids dereferencing the non-monotonic mid-Initialize state (HeadAddress
            // already rewound to FirstValidAddress while TailPageOffset still holds the
            // pre-Reset tail and pagePointers[i] are mostly 0).
            if (hlogBase.Initializing)
            {
                epoch?.Suspend();
                stopAddress = 0;
                return false;
            }

            stopAddress = endAddress < hlogBase.GetTailAddress() ? endAddress : hlogBase.GetTailAddress();
            if (currentAddress >= stopAddress)
            {
                epoch?.Suspend();
                return false;
            }

            // Success; caller will suspend the epoch as needed.
            return true;
        }

        private bool LoadPageIfNeeded(out long headAddress, out int currentPage, long stopAddress)
        {
            headAddress = hlogBase.HeadAddress;

            if (currentAddress < hlogBase.BeginAddress && !assumeInMemory)
                currentAddress = hlogBase.BeginAddress;

            // If currentAddress < headAddress and we're not buffering and not guaranteeing the records are in memory, fail.
            if (frameSize == 0 && currentAddress < headAddress && !assumeInMemory)
            {
                // Caller will suspend the epoch.
                throw new TsavoriteException("Iterator address is less than log HeadAddress in memory-scan mode");
            }

            currentPage = hlogBase.GetPage(currentAddress);
            if (currentAddress < headAddress && !assumeInMemory)
            {
                // Iterator operations are serialized. Publish the shared map before scheduling loads on other threads.
                scanObjectIdMap ??= new();
                _ = BufferAndLoad(currentAddress, currentPage, currentPage % frameSize, headAddress, stopAddress);
            }

            // Success; keep the epoch held for GetNext (SnapCursorToLogicalAddress will Suspend()).
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long SnapToLogicalAddressBoundary(ref long logicalAddress, long headAddress, int currentPage)
        {
            var offset = hlogBase.GetOffsetOnPage(logicalAddress);

            // Subtracting offset means this physicalAddress is at the start of the page. Adjust for PageHeader.
            long totalSizes = PageHeader.Size;
            if (currentPage == 0)
            {
                if (logicalAddress < hlogBase.BeginAddress)
                    return logicalAddress = hlogBase.BeginAddress;
                totalSizes = (int)hlogBase.BeginAddress;
            }
            var physicalAddress = GetPhysicalAddress(logicalAddress, headAddress, currentPage, offset) - offset + totalSizes;

            while (totalSizes <= offset)
            {
                var allocatedSize = new LogRecord(physicalAddress).AllocatedSize;
                if (totalSizes + allocatedSize > offset)
                    break;
                totalSizes += allocatedSize;
                physicalAddress += allocatedSize;
            }

            return logicalAddress += totalSizes - offset;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        long GetPhysicalAddress(long currentAddress, long headAddress, int currentPage, long offset)
            => currentAddress >= headAddress || assumeInMemory
                ? hlogBase.GetPhysicalAddress(currentAddress)
                : frame.GetPhysicalAddress(currentPage, offset);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        long GetPhysicalAddressAndAllocatedSize(long currentAddress, long headAddress, int currentPage, long offset, out long allocatedSize)
        {
            var physicalAddress = GetPhysicalAddress(currentAddress, headAddress, currentPage, offset);

            // We are just getting inline sizes so no need for ObjectIdMap
            var logRecord = new LogRecord(physicalAddress);
            allocatedSize = logRecord.AllocatedSize;
            return logRecord.physicalAddress;
        }
        #endregion TODO Unify with SpanByteScanIterator

        /// <summary>
        /// Get next record in iterator
        /// </summary>
        /// <returns>True if record found, false if end of scan</returns>
        public bool GetNext()
        {
            while (true)
            {
                if (!InitializeGetNextAndAcquireEpoch(out var stopAddress))
                    return false;

                try
                {
                    if (!LoadPageIfNeeded(out var headAddress, out var currentPage, stopAddress))
                        return false;

                    var offset = hlogBase.GetOffsetOnPage(currentAddress);
                    var physicalAddress = GetPhysicalAddressAndAllocatedSize(currentAddress, headAddress, currentPage, offset, out var allocatedSize);
                    var recordInfo = LogRecord.GetInfo(physicalAddress);

                    // If record does not fit on page, skip to the next page. Offset should always be at least PageHeader.Size; if it's zero, it means
                    // our record size aligned perfectly with end of page, so we must move to the next page (skipping its PageHeader).
                    if (offset == 0 || offset + allocatedSize > hlogBase.PageSize)
                    {
                        var nextPage = hlogBase.GetPage(currentAddress);
                        nextAddress = hlogBase.GetFirstValidLogicalAddressOnPage(offset == 0 ? nextPage : nextPage + 1);
                        continue;
                    }

                    nextAddress = currentAddress + allocatedSize;

                    var skipOnScan = !includeClosedRecords && recordInfo.SkipOnScan;
                    if (skipOnScan || recordInfo.IsNull || invalidRecordFilter.Skips(recordInfo))
                        continue;

                    if (currentAddress >= headAddress || assumeInMemory)
                    {
                        // Snapshot under epoch protection so callbacks do not retain references to log pages.
                        OperationStackContext<TStoreFunctions, TAllocator> stackCtx = default;
                        try
                        {
                            // Lock the key's bucket to ensure no value tearing while copying to temp storage, but only where a record can be updated in place.
                            // - On a page entirely below SafeReadOnlyAddress nothing updates a record in place. A superseded record's release changes only its
                            //   value's slot, and an elision closes the record first, so no lock is taken, and the copy is checked instead (see ClosedWhileCopied).
                            // - On any other page a record is locked, so that an in-place update of a mutable record does not tear the copy. A record below
                            //   SafeReadOnlyAddress there is locked too, because the test is per page, although nothing frees its slots: a release below
                            //   ReadOnlyAddress changes only the value's slot, so none of its slots is reallocated to the page's mutable records before this
                            //   copy's slots are resolved.
                            // - A Sealed and Invalid record is locked: it may be a new record whose operation has not yet CAS'd it, or one an elision is disposing.
                            // - An Invalid record that is not Sealed came from recovery, which clears the Sealed bit of every image it reads. Nothing writes it,
                            //   and its key may be empty, so it is not locked.
                            var immutable = hlogBase.GetLogicalAddressOfStartOfPage(hlogBase.GetPage(currentAddress) + 1) <= hlogBase.SafeReadOnlyAddress;
                            if (store is not null && !immutable && (recordInfo.Valid || recordInfo.IsSealed))
                            {
                                if (!unsafeSkipLocking)
                                {
                                    var logRecord = hlogBase._wrapper.CreateLogRecord(currentAddress, physicalAddress);
                                    store.LockForScan(ref stackCtx, logRecord);
                                }

                                // LockForScan may spin via epoch.ProtectAndDrain(), which advances this thread's localCurrentEpoch and may synchronously fire a
                                // previously-queued OnPagesClosed action (from a concurrent ShiftHeadAddress). If HeadAddress now exceeds currentAddress, the page
                                // our physicalAddress points to has been freed and may have been reused; retry this address through the disk-buffering path.
                                if (currentAddress < hlogBase.HeadAddress)
                                {
                                    nextAddress = currentAddress;
                                    continue;
                                }
                            }

                            // Recheck under the scan lock: the record may have been elided since the check above.
                            if (invalidRecordFilter.Skips(LogRecord.GetInfo(physicalAddress)))
                                continue;

                            // Copy the record, or for a key-only scan just its key and metadata. Then check the copy, and remap its objectIds to the
                            // transient map.
                            long copyAddress;
                            if (!includeValues)
                            {
                                var source = hlogBase._wrapper.CreateLogRecord(currentAddress, physicalAddress);
                                copyAddress = DiskLogRecord.CopyKeyForScan(in source, hlogBase.bufferPool, ref recordBuffer);
                            }
                            else
                            {
                                if (recordBuffer == null)
                                    recordBuffer = hlogBase.bufferPool.Get((int)allocatedSize);
                                else if (recordBuffer.AlignedTotalCapacity < (int)allocatedSize)
                                {
                                    recordBuffer.Return();
                                    recordBuffer = hlogBase.bufferPool.Get((int)allocatedSize);
                                }

                                // These objects are still alive in the log, so do not dispose the value object if any.
                                // Don't pass the recordBuffer to diskLogRecord; we reuse that here.
                                copyAddress = (long)recordBuffer.GetValidPointer();
                                Buffer.MemoryCopy((byte*)physicalAddress, (byte*)copyAddress, allocatedSize, allocatedSize);
                            }

                            if (immutable)
                            {
                                if (ClosedWhileCopied(physicalAddress, copyAddress))
                                {
                                    nextAddress = currentAddress;
                                    continue;
                                }

                                // The record was closed after it was sampled, so skip it as if it had been closed then.
                                if (!includeClosedRecords && LogRecord.GetInfo(copyAddress).SkipOnScan)
                                    continue;
                            }

                            // A disposal released the record's overflow key while it was copied, so the record cannot be reported.
                            if (!hlogBase._wrapper.TryCreateRemappedLogRecordOverPinnedTransientMemory(currentAddress, copyAddress, out var memoryLogRecord))
                                continue;
                            diskLogRecord = new DiskLogRecord(in memoryLogRecord);
                            currentRecordFromDisk = false;
                        }
                        finally
                        {
                            if (stackCtx.recSrc.HasLock)
                                store.UnlockForScan(ref stackCtx);
                        }
                    }
                    else
                    {
                        // The frame is loaded to the end of the page's valid data, so a record read from it must lie entirely below
                        // FlushedUntilAddress; otherwise its tail is the cleared frame rather than log data.
                        Debug.Assert(currentAddress + allocatedSize <= hlogBase.FlushedUntilAddress,
                            $"Record at {currentAddress} of size {allocatedSize} extends past FlushedUntilAddress {hlogBase.FlushedUntilAddress}");

                        // An invalid record's object and overflow fields still hold ids into the ObjectIdMap of the page that was flushed, which no
                        // longer exists: the flush wrote none of its objects, and loading this frame deserialized objects only for valid records. Such
                        // a record has no key or value to return, and disposing its ids would clear slots of this scan's own map, which can hold other
                        // records' objects. So no scan returns it, whatever its invalid-record filter.
                        if (recordInfo.Invalid && !new LogRecord(physicalAddress).DataHeader.RecordIsInline)
                            continue;

                        // We advance a record at a time in the IO frame so set the diskLogRecord to the current frame offset and advance nextAddress.
                        // The frame owns every deserialized record, including ones skipped by this iterator.
                        var logRecord = new LogRecord(physicalAddress, objectFrames[currentPage % frameSize].objectIdMap);
                        diskLogRecord = new(logRecord);
                        currentRecordFromDisk = true;
                        // Fire OnDiskRead so app can invalidate stale TreeHandles, etc., on records loaded from disk.
                        if (hlogBase.storeFunctions.CallOnDiskRead)
                            hlogBase.storeFunctions.OnDiskRead(ref diskLogRecord.logRecord);
                    }
                }
                finally
                {
                    // Success
                    epoch?.Suspend();
                }

                return true;
            }
        }

        /// <summary>
        /// Get previous record and keep the epoch held while we call the user's scan functions
        /// </summary>
        /// <returns>True if record found, false if end of scan</returns>
        bool IPushScanIterator.BeginGetPrevInMemory<TKey>(TKey key, out LogRecord logRecord, out bool continueOnDisk)
        {
            while (true)
            {
                // "nextAddress" is reused as "previous address" for this operation.
                currentAddress = nextAddress;
                var headAddress = hlogBase.HeadAddress;
                if (currentAddress < headAddress)
                {
                    logRecord = default;
                    continueOnDisk = currentAddress >= hlogBase.BeginAddress;
                    return false;
                }

                epoch?.Resume();

                logRecord = hlogBase._wrapper.CreateLogRecord(currentAddress);
                nextAddress = logRecord.Info.PreviousAddress;

                // Do not SkipOnScan here; we Seal previous versions.
                if (logRecord.Info.IsNull || !hlogBase.storeFunctions.KeysEqual(logRecord, key))
                {
                    epoch?.Suspend();
                    continue;
                }

                // Success; defer epoch?.Suspend(); to EndGet
                continueOnDisk = false;
                return true;
            }
        }

        void IPushScanIterator.EndGetPrevInMemory() => epoch?.Suspend();

        #region ISourceLogRecord
        /// <inheritdoc/>
        public ref RecordInfo InfoRef => ref diskLogRecord.InfoRef;
        /// <inheritdoc/>
        public RecordInfo Info => diskLogRecord.Info;
        /// <inheritdoc/>
        public RecordDataHeader DataHeader => diskLogRecord.DataHeader;

        /// <inheritdoc/>
        public byte RecordType => diskLogRecord.RecordType;

        /// <inheritdoc/>
        public ReadOnlySpan<byte> Namespace => diskLogRecord.Namespace;

        /// <inheritdoc/>
        public ObjectIdMap ObjectIdMap => diskLogRecord.ObjectIdMap;

        /// <inheritdoc/>
        public bool IsSet => diskLogRecord.IsSet;

        /// <inheritdoc/>
        public ReadOnlySpan<byte> Key => diskLogRecord.Key;

        /// <inheritdoc/>
        public bool IsPinnedKey => diskLogRecord.IsPinnedKey;

        /// <inheritdoc/>
        public byte* PinnedKeyPointer => diskLogRecord.PinnedKeyPointer;

        /// <inheritdoc/>
        public OverflowByteArray KeyOverflow
        {
            get => diskLogRecord.KeyOverflow;
            set => diskLogRecord.KeyOverflow = value;
        }

        #region IKey
        public bool IsPinned => false;

        public ReadOnlySpan<byte> KeyBytes
            => Key;

        public bool HasNamespace => diskLogRecord.HasNamespace;

        public ReadOnlySpan<byte> NamespaceBytes => diskLogRecord.NamespaceBytes;
        #endregion

        /// <inheritdoc/>
        public Span<byte> ValueSpan => diskLogRecord.ValueSpan;

        /// <inheritdoc/>
        public IHeapObject ValueObject => diskLogRecord.ValueObject;

        /// <inheritdoc/>
        public bool IsPinnedValue => diskLogRecord.IsPinnedValue;

        /// <inheritdoc/>
        public byte* PinnedValuePointer => diskLogRecord.PinnedValuePointer;

        /// <inheritdoc/>
        public OverflowByteArray ValueOverflow
        {
            get => diskLogRecord.ValueOverflow;
            set => diskLogRecord.ValueOverflow = value;
        }

        /// <inheritdoc/>
        public SpanByteAndMemory ValueSpanByteAndMemory => diskLogRecord.ValueSpanByteAndMemory;

        /// <inheritdoc/>
        public long ETag => diskLogRecord.ETag;

        /// <inheritdoc/>
        public long Expiration => diskLogRecord.Expiration;

        /// <inheritdoc/>
        public void ClearValueIfHeap() { }  // Not relevant for "iterator as logrecord"

        /// <inheritdoc/>
        public bool IsMemoryLogRecord => false;

        /// <inheritdoc/>
        public unsafe ref LogRecord AsMemoryLogRecordRef() => throw new InvalidOperationException("Cannot cast a DiskLogRecord to a memory LogRecord.");

        /// <inheritdoc/>
        public bool IsDiskLogRecord => true;

        /// <inheritdoc/>
        public unsafe ref DiskLogRecord AsDiskLogRecordRef() => ref Unsafe.AsRef(in diskLogRecord);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public RecordFieldInfo GetRecordFieldInfo() => diskLogRecord.GetRecordFieldInfo();

        /// <inheritdoc/>
        public int AllocatedSize => diskLogRecord.AllocatedSize;

        /// <inheritdoc/>
        public int ActualSize => diskLogRecord.ActualSize;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long CalculateHeapMemorySize() => diskLogRecord.CalculateHeapMemorySize();
        #endregion // ISourceLogRecord

        /// <summary>
        /// Dispose iterator
        /// </summary>
        public override void Dispose()
        {
            base.Dispose();
            ExceptionDispatchInfo disposalError = null;
            try
            {
                try
                {
                    DisposeCurrentRecord();
                }
                catch (Exception ex)
                {
                    disposalError = ExceptionDispatchInfo.Capture(ex);
                }
                if (objectFrames is not null)
                {
                    foreach (var objectFrame in objectFrames)
                    {
                        try
                        {
                            objectFrame?.Clear(hlogBase.storeFunctions);
                        }
                        catch (Exception ex)
                        {
                            disposalError ??= ExceptionDispatchInfo.Capture(ex);
                        }
                    }
                }
            }
            finally
            {
                // All reads and frame cleanup have finished; no frame can still allocate or reference slots.
                scanObjectIdMap?.Clear();
                recordBuffer?.Return();
                recordBuffer = null;
                frame?.Dispose();
            }
            disposalError?.Throw();
        }

        private void DisposeCurrentRecord()
        {
            if (!diskLogRecord.IsSet)
                return;
            try
            {
                // Buffered resident records own only remapped slots, not the heap objects they reference.
                if (currentRecordFromDisk)
                    hlogBase._wrapper.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
            }
            finally
            {
                diskLogRecord.Dispose();
                diskLogRecord = default;
            }
        }

        internal override void AsyncReadPageFromDeviceToFrame<TContext>(long readPage, long untilAddress, TContext context, ref CountdownEvent completed,
                long devicePageOffset = 0, IDevice device = null, IDevice objectLogDevice = null, CancellationTokenSource cts = null)
        {
            var objectFrame = objectFrames[readPage % frameSize] ??= new(scanObjectIdMap);
            // ScanIteratorBase has drained the prior load before claiming this frame for another page.
            objectFrame.Clear(hlogBase.storeFunctions);
            hlogBase.AsyncReadPageFromDeviceToFrame(readPage, untilAddress, AsyncReadPageFromDeviceToFrameCallback, context, frame,
                ref completed, devicePageOffset, device, objectLogDevice, cts, objectFrame);
        }
    }
}