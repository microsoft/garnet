// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;

namespace Tsavorite.core
{
#pragma warning disable IDE0065 // Misplaced using directive
    using static LogAddress;
    using static Utility;

    [StructLayout(LayoutKind.Explicit, Size = sizeof(long))]
    internal struct FreeRecord
    {
#pragma warning disable IDE1006 // Naming Styles
        internal const int kSizeBits = 64 - kStoredAddressBits;        // 16 currently
        const int kSizeShiftInWord = kStoredAddressBits;

        const long kSizeMask = RevivificationBin.MaxInlineRecordSize - 1;
        const long kSizeMaskInWord = kSizeMask << kSizeShiftInWord;
#pragma warning restore IDE1006 // Naming Styles

        // This is the empty word we replace the current word with on Reads.
        private const long EmptyWord = 0;

        // 'word' contains the reclaimable logicalAddress and the size of the recordPtr at that address.
        [FieldOffset(0)]
        private long word;

        internal const int StructSize = sizeof(long);

        /// <summary>LogicalAddress of the recordPtr, expanded from its stored bits with the index floor read before the record (see
        /// <see cref="LogAddress.ExpandFromFloor"/>); a free record is always a main-log record in the mutable region.</summary>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly long GetAddress(long indexFloor) => ExpandFromFloor(indexFloor, word & kStoredAddressBitMask);

        /// <summary>Inline size of the recordPtr. May contain overflow allocations.</summary>
        public readonly int Size => (int)((word & kSizeMaskInWord) >> kSizeShiftInWord);

        /// <inheritdoc/>
        public override readonly string ToString() => $"address {StoredAddressString(word & kStoredAddressBitMask)}, size {Size}";

        internal readonly bool IsSet => word != EmptyWord;

        /// <summary>Put a freed record into this slot, if the slot is empty or holds an obsolete record: one below <paramref name="minAddress"/>.</summary>
        /// <param name="address">The logical address of the freed record, a main-log record in the mutable region.</param>
        /// <param name="recordSize">The freed record's allocated inline size.</param>
        /// <param name="minAddress">The lowest revivifiable address; a record in the slot below it is obsolete, and is replaced.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <returns>True if the record was put into the slot; false if the slot holds a usable record, or another thread changed the slot first.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool Set(long address, long recordSize, long minAddress, long indexFloor)
        {
            // If the recordPtr is empty or the address is below minAddress, set the new address into it.
            var oldRecord = this;
            if (oldRecord.IsSet && oldRecord.GetAddress(indexFloor) >= minAddress)
                return false;

            var newWord = (recordSize << kSizeShiftInWord) | ToStoredAddress(address);
            return Interlocked.CompareExchange(ref word, newWord, oldRecord.word) == oldRecord.word;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        void SetEmptyAtomic(long oldWord)
        {
            // Ignore the result; this is just to clear an obsolete value, so if another thread already updated it, that's by design.
            _ = Interlocked.CompareExchange(ref word, EmptyWord, oldWord);
        }

        /// <summary>Empty this record if it is set; a concurrent Take or Set of the same word wins.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Clear()
        {
            var oldWord = word;
            if (oldWord != EmptyWord)
                SetEmptyAtomic(oldWord);
        }

        /// <summary>
        /// For a best-fit search: report the size of this slot's record, and whether it could be taken for <paramref name="recordSize"/>, without
        /// taking it. A record below <paramref name="minAddress"/> cannot be taken; its slot is emptied only if the record is also below the
        /// revivifiable region, since another request may still take it.
        /// </summary>
        /// <param name="recordSize">The allocated inline record size needed.</param>
        /// <param name="store">The store whose log holds the record; an oversize record's size is read from the record there.</param>
        /// <param name="oversize">Whether this slot is in the oversize bin, whose record sizes do not fit in a slot.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="thisRecordSize">The record's size if it is at least <paramref name="recordSize"/>; otherwise 0.</param>
        /// <returns>True if the record's size is exactly <paramref name="recordSize"/>.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryPeek<TStoreFunctions, TAllocator>(long recordSize, TsavoriteKV<TStoreFunctions, TAllocator> store, bool oversize, long minAddress, long indexFloor, out int thisRecordSize)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            var oldRecord = this;
            thisRecordSize = 0;
            if (!oldRecord.IsSet)
                return false;
            var address = oldRecord.GetAddress(indexFloor);
            if (address < minAddress)
            {
                // Free the slot only if the record is below the revivifiable range, which only rises, so no request can take it. A record that is
                // just below this request's minAddress, such as the requesting key's hash-chain head, can still serve other requests.
                if (address < store.GetMinRevivifiableAddress())
                    SetEmptyAtomic(oldRecord.word);
                return false;
            }

            var thisSize = oversize ? GetRecordSize(store, address) : oldRecord.Size;
            if (thisSize < recordSize)
                return false;

            thisRecordSize = thisSize;
            return thisSize == recordSize;
        }

        internal struct TakeResult
        {
            internal bool isEmpty = true;
            internal bool addressOk = false;
            internal bool recordSizeOk = false;

            public TakeResult() { }

            internal readonly void MergeTo(ref RevivificationStats revivStats)
            {
                // An empty bin means to ignore some flags we initialize to true.
                if (isEmpty)
                    ++revivStats.takeEmptyBins;
                else
                {
                    if (!addressOk)
                        ++revivStats.takeAddressFailures;
                    if (!recordSizeOk)
                        ++revivStats.takeRecordSizeFailures;
                }
            }
        }

        /// <summary>Take this slot's record if it is at or above <paramref name="minAddress"/> and at least <paramref name="actualInlineRecordSize"/> bytes.</summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="takeResult">Records why a take failed, for the revivification statistics.</param>
        /// <returns>True if the record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryTake(int actualInlineRecordSize, long minAddress, long indexFloor, out long address, ref TakeResult takeResult)
        {
            address = 0;

            var oldRecord = this;
            while (true)
            {
                if (!oldRecord.IsSet)
                    return false;
                takeResult.isEmpty = false;
                var oldAddress = oldRecord.GetAddress(indexFloor);
                if (oldAddress < minAddress)
                    return false;

                takeResult.addressOk = true;
                if (oldRecord.Size < actualInlineRecordSize)
                    return false;
                takeResult.recordSizeOk = true;

                // If we're here, the recordPtr was set and size and address were adequate.
                if (Interlocked.CompareExchange(ref word, EmptyWord, oldRecord.word) == oldRecord.word)
                {
                    address = oldAddress;
                    return true;
                }

                // Failed to CAS. Loop again to see if someone else put in a different, but still good, recordPtr.
                oldRecord = this;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int GetRecordSize<TStoreFunctions, TAllocator>(TsavoriteKV<TStoreFunctions, TAllocator> store, long logicalAddress)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            // This is called for oversize, so we need hlog to get the length out of the recordPtr (it won't fit in FreeRecord.kSizeBits)
            return LogRecord.GetAllocatedSize(store.hlogBase.GetPhysicalAddress(logicalAddress));
        }

        /// <summary>
        /// Take this slot's record, in the oversize bin, if it is at or above <paramref name="minAddress"/> and at least
        /// <paramref name="actualInlineRecordSize"/> bytes; its size is read from the record.
        /// </summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="store">The store whose log holds the record, from which the record's size is read.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="takeResult">Records why a take failed, for the revivification statistics.</param>
        /// <returns>True if the record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryTakeOversize<TStoreFunctions, TAllocator>(int actualInlineRecordSize, long minAddress, long indexFloor, TsavoriteKV<TStoreFunctions, TAllocator> store, out long address, ref TakeResult takeResult)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            address = 0;

            // The difference in this oversize version is that we delay checking size until after the CAS, because we have
            // go go the slow route of getting the physical address.
            var oldRecord = this;
            while (true)
            {
                if (!oldRecord.IsSet)
                    return false;
                takeResult.isEmpty = false;
                var oldAddress = oldRecord.GetAddress(indexFloor);
                if (oldAddress < minAddress)
                    return false;
                takeResult.addressOk = true;

                // Because this is oversize, we need hlog to get the length out of the recordPtr's value (it won't fit in FreeRecord.kSizeBits)
                long thisSize = GetRecordSize(store, oldAddress);
                if (thisSize < actualInlineRecordSize)
                    return false;
                takeResult.recordSizeOk = true;

                // If we're here, the recordPtr was set and size and address were adequate.
                if (Interlocked.CompareExchange(ref word, EmptyWord, oldRecord.word) == oldRecord.word)
                {
                    address = oldAddress;
                    return true;
                }

                // Failed to CAS. Loop again to see if someone else put in a different, but still good, recordPtr.
                oldRecord = this;
            }
        }
    }

    internal unsafe class FreeRecordBin
    {
        internal const int MinRecordsPerBin = 8;    // Make sure we have enough to be useful
        internal const int MinSegmentSize = MinRecordsPerBin;

        private readonly FreeRecord[] recordsArray;
        internal readonly int maxRecordSize, recordCount;
        protected readonly int minRecordSize, segmentSize, segmentCount, segmentRecordSizeIncrement;

        internal readonly FreeRecord* records;

        protected readonly int bestFitScanLimit;

        internal bool isEmpty = true;

        public int MaxRecordSize => maxRecordSize;

        /// <inheritdoc/>
        public override string ToString()
        {
            var scanStr = bestFitScanLimit switch
            {
                RevivificationBin.BestFitScanAll => "ScanAll",
                RevivificationBin.UseFirstFit => "FirstFit",
                _ => bestFitScanLimit.ToString()
            };
            return $"isEmpty {isEmpty}, recSizes {minRecordSize}..{maxRecordSize}, recSizeInc {segmentRecordSizeIncrement}, #recs {recordCount}; segments: segSize {segmentSize}, #segs {segmentCount}; scanLimit {scanStr}";
        }

        internal FreeRecordBin(ref RevivificationBin binDef, int prevBinRecordSize)
        {
            // If the recordPtr size range is too much for the number of records in the bin, we must allow multiple recordPtr sizes per segment.
            // prevBinRecordSize is already verified to be a multiple of Constants.kRecordAlignment.
            var bindefRecordSize = RoundUp(binDef.RecordSize, Constants.kRecordAlignment);
            if (bindefRecordSize == prevBinRecordSize + Constants.kRecordAlignment)
            {
                bestFitScanLimit = RevivificationBin.UseFirstFit;

                segmentSize = RoundUp(binDef.NumberOfRecords, MinSegmentSize);
                segmentCount = 1;
                segmentRecordSizeIncrement = 1;  // For the division and multiplication in GetSegmentStart
                minRecordSize = maxRecordSize = bindefRecordSize;
            }
            else
            {
                bestFitScanLimit = binDef.BestFitScanLimit;

                // minRecordSize is already verified to be a multiple of Constants.kRecordAlignment.
                var sizeRange = bindefRecordSize - prevBinRecordSize;

                segmentCount = sizeRange / Constants.kRecordAlignment;
                segmentSize = (int)Math.Ceiling(binDef.NumberOfRecords / (double)segmentCount);

                if (segmentSize >= MinSegmentSize)
                    segmentSize = RoundUp(segmentSize, MinSegmentSize);
                else
                {
                    segmentSize = MinSegmentSize;
                    segmentCount = (int)Math.Ceiling(binDef.NumberOfRecords / (double)segmentSize);
                }

                segmentRecordSizeIncrement = RoundUp(sizeRange / segmentCount, Constants.kRecordAlignment);
                maxRecordSize = prevBinRecordSize + (segmentRecordSizeIncrement * segmentCount);
                minRecordSize = prevBinRecordSize + segmentRecordSizeIncrement;
            }
            recordCount = segmentSize * segmentCount;

            // Overallocate the GCHandle by one cache line so we have room to offset the returned pointer to make it cache-aligned.
            recordsArray = GC.AllocateArray<FreeRecord>(recordCount + (Constants.kCacheLineBytes / FreeRecord.StructSize), pinned: true);
            var p = (long)Unsafe.AsPointer(ref recordsArray[0]);

            // Force the pointer to align to cache boundary.
            records = (FreeRecord*)RoundUp(p, Constants.kCacheLineBytes);
            if (bestFitScanLimit > recordCount)
                bestFitScanLimit = recordCount;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal int GetSegmentStart(int recordSize)
        {
            // recordSize and segmentSizeIncrement are rounded up to Constants.kRecordAlignment. sizeOffset will be negative if we are searching the next-highest bin.
            var sizeOffset = recordSize - minRecordSize;
            if (sizeOffset < 0)
                sizeOffset = 0;
            var segmentIndex = sizeOffset / segmentRecordSizeIncrement;
            Debug.Assert(segmentIndex >= 0 && segmentIndex < segmentCount, $"Internal error: Segment index ({segmentIndex}) must be >= 0 && < segmentCount ({segmentCount})");
            return segmentSize * segmentIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private FreeRecord* GetRecord(int recordIndex) => records + (recordIndex >= recordCount ? recordIndex - recordCount : recordIndex);

        /// <summary>Add a freed record to the first slot, starting at the segment for its size, that is empty or holds an obsolete record.</summary>
        /// <param name="logicalAddress">The logical address of the freed record, a main-log record in the mutable region.</param>
        /// <param name="recordSize">The freed record's allocated inline size.</param>
        /// <param name="store">The store whose log holds the record.</param>
        /// <param name="minAddress">The lowest revivifiable address; a slot whose record is below it is obsolete, and may be reused.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="revivStats">The session's revivification statistics.</param>
        /// <returns>True if the record was added.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryAdd<TStoreFunctions, TAllocator>(long logicalAddress, int recordSize, TsavoriteKV<TStoreFunctions, TAllocator> store, long minAddress, long indexFloor, ref RevivificationStats revivStats)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            var segmentStart = GetSegmentStart(recordSize);

            for (var ii = 0; ii < recordCount; ii++)
            {
                var recordPtr = GetRecord(segmentStart + ii);
                if (recordPtr->Set(logicalAddress, recordSize, minAddress, indexFloor))
                {
                    ++revivStats.successfulAdds;
                    isEmpty = false;
                    return true;
                }
            }
            ++revivStats.failedAdds;
            return false;
        }

        /// <summary>Take a free record of at least <paramref name="actualInlineRecordSize"/> bytes from this bin, whose record sizes fit in a slot.</summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="store">The store whose log holds the records; an oversize record's size is read from the record there.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="revivStats">The session's revivification statistics.</param>
        /// <returns>True if a record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryTake<TStoreFunctions, TAllocator>(int actualInlineRecordSize, long minAddress, long indexFloor, TsavoriteKV<TStoreFunctions, TAllocator> store, out long address, ref RevivificationStats revivStats)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
            => TryTake(actualInlineRecordSize, minAddress, indexFloor, store, oversize: false, out address, ref revivStats);

        /// <summary>Take a free record of at least <paramref name="actualInlineRecordSize"/> bytes from this bin, by its first-fit or best-fit search.</summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="store">The store whose log holds the records; an oversize record's size is read from the record there.</param>
        /// <param name="oversize">Whether this is the oversize bin, whose record sizes do not fit in a slot.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="revivStats">The session's revivification statistics.</param>
        /// <returns>True if a record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryTake<TStoreFunctions, TAllocator>(int actualInlineRecordSize, long minAddress, long indexFloor, TsavoriteKV<TStoreFunctions, TAllocator> store, bool oversize, out long address, ref RevivificationStats revivStats)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            if (isEmpty)
            {
                address = 0;
                return false;
            }
            var result = (bestFitScanLimit == RevivificationBin.UseFirstFit)
                        ? TryTakeFirstFit(actualInlineRecordSize, minAddress, indexFloor, store, oversize, out address, ref revivStats)
                        : TryTakeBestFit(actualInlineRecordSize, minAddress, indexFloor, store, oversize, out address, ref revivStats);
            if (result)
                ++revivStats.successfulTakes;
            else
                ++revivStats.failedTakes;
            return result;
        }

        /// <summary>Take the first free record, starting at the segment for <paramref name="actualInlineRecordSize"/>, that is large enough.</summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="store">The store whose log holds the records; an oversize record's size is read from the record there.</param>
        /// <param name="oversize">Whether this is the oversize bin, whose record sizes do not fit in a slot.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="revivStats">The session's revivification statistics.</param>
        /// <returns>True if a record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryTakeFirstFit<TStoreFunctions, TAllocator>(int actualInlineRecordSize, long minAddress, long indexFloor, TsavoriteKV<TStoreFunctions, TAllocator> store, bool oversize, out long address, ref RevivificationStats revivStats)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            var segmentStart = GetSegmentStart(actualInlineRecordSize);

            var retryCount = recordCount;
            FreeRecord.TakeResult takeResult = new();
            while (true)
            {
                for (var ii = 0; ii < recordCount; ii++)
                {
                    var recordPtr = GetRecord(segmentStart + ii);
                    if (oversize ? recordPtr->TryTakeOversize(actualInlineRecordSize, minAddress, indexFloor, store, out address, ref takeResult) : recordPtr->TryTake(actualInlineRecordSize, minAddress, indexFloor, out address, ref takeResult))
                    {
                        takeResult.MergeTo(ref revivStats);
                        return true;
                    }
                }
                if (takeResult.isEmpty || (retryCount >>= 1) < RevivificationBin.MinRecordsPerBin)
                    break;
            }

            takeResult.MergeTo(ref revivStats);
            address = 0;
            return false;
        }

        /// <summary>Take the smallest free record that is large enough, among those that the bin's best-fit scan limit lets it examine.</summary>
        /// <param name="actualInlineRecordSize">The allocated inline record size needed.</param>
        /// <param name="minAddress">The lowest address that the taken record may have: the start of the revivifiable region, raised to the head of
        /// the hash chain that the record will join.</param>
        /// <param name="indexFloor">The index floor, read before the free records, from which their stored addresses are expanded.</param>
        /// <param name="store">The store whose log holds the records; an oversize record's size is read from the record there.</param>
        /// <param name="oversize">Whether this is the oversize bin, whose record sizes do not fit in a slot.</param>
        /// <param name="address">The logical address of the taken record; 0 if none was taken.</param>
        /// <param name="revivStats">The session's revivification statistics.</param>
        /// <returns>True if a record was taken.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryTakeBestFit<TStoreFunctions, TAllocator>(int actualInlineRecordSize, long minAddress, long indexFloor, TsavoriteKV<TStoreFunctions, TAllocator> store, bool oversize, out long address, ref RevivificationStats revivStats)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            // Retry as long as we find a candidate, but reduce the best fit scan limit each retry.
            var localBestFitScanLimit = bestFitScanLimit;
            var segmentStart = GetSegmentStart(actualInlineRecordSize);

            FreeRecord.TakeResult takeResult = new();
            while (true)
            {
                var bestFitSize = int.MaxValue;         // Comparison is "if recordPtr.Size < bestFitSize", hence initialized to int.MaxValue
                var bestFitIndex = -1;                  // Will be compared to >= 0 on exit from the best-fit scan loop
                var firstFitIndex = int.MaxValue;       // Subtracted from loop control var and tested for >= bestFitScanLimit; int.MaxValue produces a negative result

                FreeRecord* record;
                for (var ii = 0; ii < recordCount; ii++)
                {
                    // For best-fit we must peek first without taking.
                    record = GetRecord(segmentStart + ii);
                    if (record->TryPeek(actualInlineRecordSize, store, oversize, minAddress, indexFloor, out var thisRecordSize))
                    {
                        bestFitIndex = ii;      // Found exact match
                        break;
                    }

                    if (thisRecordSize > 0 && thisRecordSize < bestFitSize)
                    {
                        bestFitIndex = ii;      // We have a better fit.
                        bestFitSize = thisRecordSize;
                        if (firstFitIndex == int.MaxValue)
                            firstFitIndex = ii;
                    }
                    if (ii - firstFitIndex >= localBestFitScanLimit)
                        break;
                }

                if (bestFitIndex < 0)
                {
                    takeResult.MergeTo(ref revivStats);
                    address = 0;    // No candidate found
                    return false;
                }

                record = GetRecord(segmentStart + bestFitIndex);
                if (oversize ? record->TryTakeOversize(actualInlineRecordSize, minAddress, indexFloor, store, out address, ref takeResult) : record->TryTake(actualInlineRecordSize, minAddress, indexFloor, out address, ref takeResult))
                {
                    takeResult.MergeTo(ref revivStats);
                    return true;
                }

                // We found a candidate but CAS failed. Reduce the best fit scan length and continue.
                localBestFitScanLimit /= 2;
                if (localBestFitScanLimit <= 1)
                    return TryTakeFirstFit(actualInlineRecordSize, minAddress, indexFloor, store, oversize, out address, ref revivStats);
            }
        }

        /// <summary>Empty every record in this bin. The CheckEmptyWorker later marks the bin empty.</summary>
        internal void Clear()
        {
            for (var ii = 0; ii < recordCount; ii++)
                records[ii].Clear();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void ScanForEmpty<TStoreFunctions, TAllocator>(FreeRecordPool<TStoreFunctions, TAllocator> recordPool, CancellationToken cancellationToken)
            where TStoreFunctions : IStoreFunctions
            where TAllocator : IAllocator<TStoreFunctions>
        {
            // Add() always sets isEmpty to false and we do not clear isEmpty on Take() because that could lead to more lost "isEmpty = false".
            // So this routine is called only if the bin is marked not-empty.
            for (var ii = 0; ii < recordCount; ii++)
            {
                if (cancellationToken.IsCancellationRequested)
                    break;
                var record = *(records + ii);
                if (record.IsSet)
                {
                    // Still not empty; only the CheckEmptyWorker thread should set this.isEmpty, so the value should not have changed.
                    // Don't set it spuriously, to avoid unnecessary cache-coherency overhead.
                    Debug.Assert(!isEmpty, "Should never have a bin marked Empty when there are records added");
                    return;
                }
            }
            isEmpty = true;
        }
    }

    internal unsafe class FreeRecordPool<TStoreFunctions, TAllocator> : IDisposable
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        internal readonly TsavoriteKV<TStoreFunctions, TAllocator> store;
        internal readonly FreeRecordBin[] bins;

        internal int numberOfBinsToSearch;

        internal readonly int[] sizeIndexArray;
        private readonly int* sizeIndex;
        private readonly int numBins;

        internal readonly CheckEmptyWorker<TStoreFunctions, TAllocator> checkEmptyWorker;

        /// <inheritdoc/>
        public override string ToString()
            => $"numBins {numBins}, searchNextBin {numberOfBinsToSearch}, checkEmptyWorker: {checkEmptyWorker}";

        internal FreeRecordPool(TsavoriteKV<TStoreFunctions, TAllocator> store, RevivificationSettings settings)
        {
            this.store = store;

            checkEmptyWorker = new(this);

            // First create the "size index": a cache-aligned vector of int bin sizes. This way searching for the bin
            // for a recordPtr size will stay in a single cache line (unless there are more than 16 bins).
            var sizeIndexCount = RoundUp(settings.FreeRecordBins.Length * sizeof(int), Constants.kCacheLineBytes) / sizeof(int);

            // Overallocate the GCHandle by one cache line so we have room to offset the returned pointer to make it cache-aligned.
            sizeIndexArray = GC.AllocateArray<int>(sizeIndexCount + (Constants.kCacheLineBytes / sizeof(int)), pinned: true);
            var p = (long)Unsafe.AsPointer(ref sizeIndexArray[0]);

            // Force the pointer to align to cache boundary.
            var p2 = RoundUp(p, Constants.kCacheLineBytes);
            sizeIndex = (int*)p2;

            // Create the bins. The minimum recordPtr size increment is Constants.kRecordAlignment, so set prevBinRecordSize to
            // MinRecordSize - Constants.kRecordAlignment and the first bin will set its minimum recordsize to MinRecordSize or more.
            List<FreeRecordBin> binList = [];
            var prevBinRecordSize = RevivificationBin.MinRecordSize - Constants.kRecordAlignment;
            for (var ii = 0; ii < settings.FreeRecordBins.Length; ii++)
            {
                if (prevBinRecordSize >= settings.FreeRecordBins[ii].RecordSize)
                    continue;
                FreeRecordBin bin = new(ref settings.FreeRecordBins[ii], prevBinRecordSize);
                sizeIndex[binList.Count] = bin.maxRecordSize;
                binList.Add(bin);
                prevBinRecordSize = bin.maxRecordSize;
            }
            bins = [.. binList];
            numBins = bins.Length;
            numberOfBinsToSearch = settings.NumberOfBinsToSearch;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool GetBinIndex(int size, out int binIndex)
        {
            // Sequential search in the sizeIndex for the requested size.
            for (var ii = 0; ii < numBins; ii++)
            {
                if (sizeIndex[ii] >= size)
                {
                    binIndex = ii;
                    return true;
                }
            }
            binIndex = -1;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryAddToBin(long logicalAddress, ref LogRecord logRecord, ref RevivificationStats revivStats)
        {
            var minAddress = store.GetMinRevivifiableAddress();
            var recordSize = logRecord.AllocatedSize;
            if (logicalAddress < minAddress || (!GetBinIndex(recordSize, out var binIndex)))
                return false;
            // Read the floor before any free record, so that it expands every free record read below.
            var indexFloor = Volatile.Read(ref store.indexFloor);
            if (!bins[binIndex].TryAdd(logicalAddress, recordSize, store, minAddress, indexFloor, ref revivStats))
                return false;

            // We've added a recordPtr, so now start the worker thread that periodically checks to see if Take() has emptied the bins.
            checkEmptyWorker.Start();
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryAdd(long logicalAddress, ref LogRecord logRecord, ref RevivificationStats revivStats)
        {
            var minAddress = store.GetMinRevivifiableAddress();
            if (logicalAddress < minAddress)
            {
                ++revivStats.failedAdds;
                return false;
            }
            _ = logRecord.InfoRef.TrySeal(invalidate: true);
            return TryAddToBin(logicalAddress, ref logRecord, ref revivStats);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryTake(int actualInlineRecordSize, long minAddress, out long address, ref RevivificationStats revivStats)
        {
            address = 0;
            var result = false;

            var allocatedInlineRecordSize = RoundUp(actualInlineRecordSize, Constants.kRecordAlignment);
            if (GetBinIndex(allocatedInlineRecordSize, out var index))
            {
                // Read the floor before any free record, so that it expands every free record read below.
                var indexFloor = Volatile.Read(ref store.indexFloor);

                // Try to Take from the initial bin and if unsuccessful, try the next-highest bin if requested.
                result = bins[index].TryTake(allocatedInlineRecordSize, minAddress, indexFloor, store, oversize: sizeIndex[index] > RevivificationBin.MaxInlineRecordSize, out address, ref revivStats);
                for (var ii = 0; !result && ii < numberOfBinsToSearch && index < numBins - 1; ii++)
                    result = bins[++index].TryTake(allocatedInlineRecordSize, minAddress, indexFloor, store, oversize: sizeIndex[index] > RevivificationBin.MaxInlineRecordSize, out address, ref revivStats);
            }
            return result;
        }

        /// <summary>Empty every free record. Records added concurrently are not affected.</summary>
        internal void Clear()
        {
            foreach (var bin in bins)
                bin.Clear();
        }

        internal void ScanForEmpty(CancellationToken cancellationToken)
        {
            foreach (var bin in bins)
            {
                if (cancellationToken.IsCancellationRequested)
                    break;
                if (!bin.isEmpty)
                    bin.ScanForEmpty(this, cancellationToken);
            }
        }

        public void Dispose()
        {
            checkEmptyWorker.Dispose();
        }
    }
}