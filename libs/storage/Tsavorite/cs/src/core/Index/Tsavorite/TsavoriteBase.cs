// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    using static LogAddress;

    internal unsafe struct InternalHashTable
    {
        public long size;
        public long size_mask;
        public int size_bits;
        public HashBucket[] tableRaw;
        public HashBucket* tableAligned;
    }

    public unsafe partial class TsavoriteBase
    {
        // Initial size of the table
        internal long minTableSize = 16;

        // Alignment, in bytes, of the hash-table versions and overflow-bucket pages: at least the sector size of every
        // device they are checkpointed to or recovered from, since that IO goes directly to and from them.
        internal int sectorSize = IDevice.MinDeviceSectorSize;

        // Allocator for the hash buckets
        internal MallocFixedPageSize<HashBucket> overflowBucketsAllocator;
        internal MallocFixedPageSize<HashBucket> overflowBucketsAllocatorResize;

        // Overflow-bucket ceiling as a percentage of a generation's main bucket count. Held as a percentage so that
        // each generation installed by a resize or by recovery scales with its own table size.
        internal readonly int overflowThreshold;

        // Logger for the overflow-bucket allocator generations created after construction.
        private readonly ILogger overflowBucketsLogger;

        // An array of size two, that contains the old and new versions of the hash-table
        internal InternalHashTable[] state = new InternalHashTable[2];

        // Direct-VM ownership of the two hash-index table versions when the HashIndex native surface is enabled;
        // null for the managed backend, which is therefore what useNativeHashIndex tests. Blocks are kept here
        // rather than in <see cref="state"/> (which is set to default on grow-completion) so the pointer to free
        // survives. See DirectVmBlockOwner for the retire/park/drain protocol; RetireNativeIndexTable and
        // Begin/EndNativeIndexCheckpointIo below are this store's uses of it.
        readonly DirectVmBlockOwner nativeIndex = NativeAllocatorInitializer.Enabled ? new DirectVmBlockOwner(blockCount: 2) : null;

        /// <summary>Diagnostic counter of superseded direct-VM hash-index tables freed deterministically (on grow,
        /// or when an index-checkpoint write drains); used by tests to assert the prompt-free path is exercised.</summary>
        internal static long NativeIndexTableFreeCount;

        /// <summary>Diagnostic counter of superseded direct-VM hash-index tables parked because an index-checkpoint
        /// write was in flight at grow time; used by tests to assert the deferral path is exercised.</summary>
        internal static long NativeIndexTableDeferredCount;

        // Whether the main hash-index table uses the direct-VM backend, captured once at construction by whether
        // nativeIndex was created. Used instead of re-reading the process-global NativeAllocatorInitializer.Enabled
        // in InitializeMainIndex (called at construction and on grow). Production sets that global once at startup
        // (GarnetServer.Initialize) and never changes it, but test fixtures do flip it between runs in a single
        // process, so capturing keeps this index on the backend that was in effect when the store was built.
        bool useNativeHashIndex => nativeIndex is not null;

        // Array used to denote if a specific chunk is merged or not
        internal long[] splitStatus;

        // Used as an atomic counter to check if resizing is complete
        internal long numPendingChunksToBeSplit;

        internal readonly LightEpoch epoch;
        readonly bool isEpochOwned;

        internal ResizeInfo resizeInfo;

        /// <summary>
        /// The index floor: a logical address at or below every main-log address in the hash index, the revivification free lists, and
        /// read-cache records' previous addresses. Each of those stored addresses is expanded into the <see cref="LogAddress.kAddressLap"/>
        /// addresses starting here (<see cref="LogAddress.ExpandFromFloor"/>). Only a completed index cleanup raises it; it is never
        /// persisted, and recovery sets it to the recovered BeginAddress.
        /// </summary>
        internal long indexFloor;

        /// <summary>
        /// <see cref="indexFloor"/> as of one epoch earlier: every thread expands with a floor at or above this value. Allocation limits are
        /// derived from it, so the log cannot reach an address that a thread still expanding with an older floor would misread.
        /// </summary>
        internal long safeIndexFloor;

        /// <summary>
        /// The read cache's allocator, whose HeadAddress is the base address for expanding read-cache addresses in index entries
        /// (<see cref="LogAddress.ExpandNear"/>); null when there is no read cache.
        /// </summary>
        internal AllocatorBase readCacheAllocatorForExpansion;

        /// <summary>The current index floor; see <see cref="indexFloor"/>.</summary>
        public long IndexFloor => Volatile.Read(ref indexFloor);

        /// <summary>
        /// Test hook: if nonzero, every new store starts its log, and its read cache, four pages below this address, so that a test written for a log
        /// that starts at address 64 runs with addresses whose stored form wraps during the test. Only tests set it.
        /// </summary>
        internal static long TestLogStartAddress;

        /// <summary>Read an index entry word and expand the logical address it holds.</summary>
        /// <param name="entryWord">The entry in a hash bucket.</param>
        /// <param name="word">The word that was read.</param>
        /// <remarks>The floor is read before the word, so every main-log address the word can hold lies in that floor's expansion window.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandIndexEntry(ref long entryWord, out long word)
        {
            var floor = Volatile.Read(ref indexFloor);
            word = Volatile.Read(ref entryWord);
            return ExpandIndexWord(word, floor);
        }

        /// <summary>Read an index entry word and expand the logical address it holds.</summary>
        /// <param name="entryWord">The entry in a hash bucket.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandIndexEntry(ref long entryWord) => ExpandIndexEntry(ref entryWord, out _);

        /// <summary>Expand the logical address held in an index entry word, using a floor read before the word.</summary>
        /// <param name="word">The index entry word: its tag and tentative bits, and its stored address.</param>
        /// <param name="floor">The index floor, read before <paramref name="word"/>; main-log addresses are expanded from it.</param>
        /// <returns>The logical address, with the in-memory read-cache flag for a read-cache address; a sentinel is returned unchanged.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandIndexWord(long word, long floor)
        {
            var storedAddress = word & kStoredAddressBitMask;
            if (IsStoredReadCache(storedAddress))
                return ExpandReadCacheIndexAddress(storedAddress);
            return storedAddress <= kTempInvalidAddress ? storedAddress : ExpandFromFloor(floor, storedAddress);
        }

        /// <summary>Expand a stored main-log address that no main-log record holds: one from an index entry, a free-list entry, or a
        /// read-cache record's previous address. A sentinel is returned unchanged.</summary>
        /// <param name="storedAddress">The stored main-log address: the stored address field, without the read-cache flag.</param>
        /// <param name="floor">The index floor that the address is expanded from.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandMainLogAddressFromFloor(long storedAddress, long floor)
        {
            Debug.Assert((storedAddress & ~kStoredAddressBitMask) == 0, "Expected a stored address field");
            Debug.Assert(!IsStoredReadCache(storedAddress), "Expected a stored main-log address");
            return storedAddress <= kTempInvalidAddress ? storedAddress : ExpandFromFloor(floor, storedAddress);
        }

        /// <summary>Expand a stored read-cache address held in an index entry, returning the in-memory read-cache address.</summary>
        /// <remarks>Not inlined: the index lookups are inlined into every operation, and meet a read-cache entry only in a store with a read cache.</remarks>
        /// <param name="storedAddress">The stored address field of the index entry, with the stored read-cache flag set.</param>
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal long ExpandReadCacheIndexAddress(long storedAddress)
        {
            var readCache = readCacheAllocatorForExpansion;
            var baseAddress = readCache is null ? kInvalidAddress : readCache.HeadAddress;
            return ToReadCacheAddress(ExpandNear(baseAddress, storedAddress));
        }

        /// <summary>Expand a read-cache record's previous address, given the in-memory read-cache address of that record. The previous
        /// address is a read-cache address, or the main-log address that ends the chain's read-cache records.</summary>
        /// <remarks>A read-cache previous address is below the record (<see cref="LogAddress.ExpandReadCachePreviousAddress"/>). A main-log previous
        /// address is expanded from the index floor; an index cleanup raises the floor only while the read cache is empty and closed to insertions.
        /// The stored read-cache flag tells the two apart.</remarks>
        /// <param name="readCacheRecordAddress">The in-memory read-cache address of the record whose previous address this is.</param>
        /// <param name="storedPreviousAddress">The record's stored previous address (<see cref="RecordInfo.StoredPreviousAddress"/>).</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandReadCacheRecordPreviousAddress(long readCacheRecordAddress, long storedPreviousAddress)
        {
            Debug.Assert(IsReadCache(readCacheRecordAddress), "Expected a read-cache record");
            return IsStoredReadCache(storedPreviousAddress)
                ? LogAddress.ExpandReadCachePreviousAddress(readCacheRecordAddress, storedPreviousAddress)
                : ExpandMainLogAddressFromFloor(storedPreviousAddress, Volatile.Read(ref indexFloor));
        }

        /// <summary>Expand the previous address of the record at <paramref name="recordAddress"/>, which may be in the main log or the read cache.</summary>
        /// <param name="recordAddress">The logical address of the record, with the in-memory read-cache flag if it is in the read cache.</param>
        /// <param name="storedPreviousAddress">The record's stored previous address (<see cref="RecordInfo.StoredPreviousAddress"/>).</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal long ExpandRecordPreviousAddress(long recordAddress, long storedPreviousAddress)
            => IsReadCache(recordAddress)
                ? ExpandReadCacheRecordPreviousAddress(recordAddress, storedPreviousAddress)
                : ExpandMainLogPreviousAddress(recordAddress, storedPreviousAddress);

        /// <summary>
        /// Clear, by compare-and-swap, every index entry that holds a main-log address below <paramref name="targetFloor"/>. Tentative entries, the
        /// entries of tags being inserted (which hold <see cref="LogAddress.kTempInvalidAddress"/>) and read-cache entries are left alone.
        /// </summary>
        /// <remarks>Called by an index cleanup, while the index floor cannot change. Every entry written meanwhile holds an address at or above the
        /// target, which the current floor also expands.</remarks>
        /// <param name="targetFloor">The address to which the cleanup will raise the index floor.</param>
        /// <param name="cancellationToken">Checked every 65,536 buckets; a cancelled scan throws <see cref="OperationCanceledException"/>.</param>
        internal unsafe void ClearIndexEntriesBelow(long targetFloor, CancellationToken cancellationToken)
        {
            var floor = Volatile.Read(ref indexFloor);
            var version = resizeInfo.version;
            var tableSize = state[version].size;
            var table = state[version].tableAligned;
            for (long bucketIndex = 0; bucketIndex < tableSize; bucketIndex++)
            {
                if ((bucketIndex & 0xFFFF) == 0)
                    cancellationToken.ThrowIfCancellationRequested();

                var bucket = table + bucketIndex;
                while (true)
                {
                    for (var slot = 0; slot < Constants.kOverflowBucketIndex; slot++)
                    {
                        ref var entryWord = ref bucket->bucket_entries[slot];
                        HashBucketEntry entry = new() { word = Volatile.Read(ref entryWord) };
                        if (entry.word == Constants.kInvalidEntry || entry.Tentative || entry.IsReadCache || entry.StoredAddress == kTempInvalidAddress)
                            continue;
                        if (ExpandIndexWord(entry.word, floor) < targetFloor)
                            _ = Interlocked.CompareExchange(ref entryWord, Constants.kInvalidEntry, entry.word);
                    }

                    var overflowAddress = bucket->bucket_entries[Constants.kOverflowBucketIndex] & kStoredAddressBitMask;
                    if (overflowAddress == 0)
                        break;
                    bucket = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(overflowAddress);
                }
            }
        }

        /// <summary>
        /// LoggerFactory
        /// </summary>
        protected ILoggerFactory loggerFactory;

        /// <summary>
        /// Logger
        /// </summary>
        protected ILogger logger;

        /// <summary>
        /// Constructor, sizing the overflow-bucket allocator from the defaults.
        /// </summary>
        /// <param name="epoch">Epoch instance to use, or null to own a new one</param>
        /// <param name="logger">Logger</param>
        public TsavoriteBase(LightEpoch epoch = null, ILogger logger = null)
            : this(epoch, 0, 0, logger)
        {
        }

        /// <summary>
        /// Constructor, sizing the overflow-bucket allocator for a given index generation.
        /// </summary>
        /// <param name="epoch">Epoch instance to use, or null to own a new one</param>
        /// <param name="indexSizeBuckets">Main bucket count of the initial index generation, used to size its
        /// overflow-bucket allocator. Zero or negative selects <see cref="TsavoriteBase.minTableSize"/>.</param>
        /// <param name="overflowThreshold">Ceiling on overflow buckets as a percentage of a generation's main bucket
        /// count. Zero or negative selects <see cref="KVSettings.DefaultIndexOverflowThreshold"/>.</param>
        /// <param name="logger">Logger</param>
        public TsavoriteBase(LightEpoch epoch, long indexSizeBuckets, int overflowThreshold, ILogger logger)
        {
            if (epoch == null)
            {
                this.epoch = new LightEpoch();
                isEpochOwned = true;
            }
            else
                this.epoch = epoch;

            this.overflowThreshold = overflowThreshold > 0 ? overflowThreshold : KVSettings.DefaultIndexOverflowThreshold;
            overflowBucketsLogger = logger;
            overflowBucketsAllocator = NewOverflowBucketsAllocator(indexSizeBuckets > 0 ? indexSizeBuckets : minTableSize);
        }

        /// <summary>
        /// Create an overflow-bucket allocator generation sized for a given index generation. Used at construction, on
        /// index resize, and on recovery, so that every generation's ceiling scales with its own main bucket count.
        /// </summary>
        /// <param name="tableSizeBuckets">Main bucket count of the generation the allocator serves.</param>
        /// <param name="minimumBuckets">Lower bound on the generation's capacity in buckets, regardless of the
        /// threshold, for callers that must be able to hold a known quantity.</param>
        internal MallocFixedPageSize<HashBucket> NewOverflowBucketsAllocator(long tableSizeBuckets, long minimumBuckets = 0)
        {
            var maxMemorySize = KVSettings.GetIndexOverflowMaxMemorySize(tableSizeBuckets, overflowThreshold);
            if (minimumBuckets > 0)
            {
                // The new allocator's constructor consumes its initial allocation before the caller sees it, so that
                // must be covered too.
                var required = MallocFixedPageSize<HashBucket>.GetMemorySizeForRecords(minimumBuckets + KVSettings.OverflowBucketInitialAllocation);
                if (required > MallocFixedPageSize<HashBucket>.MaxMemorySizeLimit)
                    throw new TsavoriteException(
                        $"An overflow-bucket generation of {required} bytes is required, which exceeds the {MallocFixedPageSize<HashBucket>.MaxMemorySizeLimit}"
                        + " bytes the overflow page table can address. Reduce the index size so that a generation's overflow buckets remain addressable.");
                if (required > maxMemorySize)
                    maxMemorySize = required;
            }
            return new(maxMemorySize, sectorSize, overflowBucketsLogger);
        }

        /// <summary>
        /// Worst-case overflow buckets the split into a doubled table can need, which is twice the current generation's.
        /// </summary>
        /// <remarks>An entry whose record is not in memory is inserted into both halves of the new table, because which
        /// half it belongs to cannot be determined without reading the record. Old bucket <c>i</c> maps to exactly new
        /// buckets <c>i</c> and <c>i + size</c>, so each half's main bucket absorbs the seven entries of the old main
        /// bucket and only the old overflow chain needs new overflow buckets: at most one per old overflow bucket per
        /// half. Exhausting the allocator mid-split throws with a chunk already claimed, leaving the waiters in
        /// <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.SplitAllBuckets"/> spinning on a chunk that can never
        /// complete, so this capacity is both guaranteed and reserved before the grow begins.</remarks>
        internal long GetSplitOverflowBucketRequirement()
            => 2 * overflowBucketsAllocator.GetMaxValidAddress();

        internal void Free()
        {
            if (isEpochOwned)
                epoch.Dispose();
            overflowBucketsAllocator.Dispose();
            overflowBucketsAllocatorResize?.Dispose();

            // Hand the LIVE direct-VM index tables, and any superseded tables still parked awaiting an outstanding
            // index-checkpoint write, to the finalization-owned registry rather than munmap'ing here: an index
            // checkpoint's async device write may still reference a table (the device holds a raw pointer and is
            // disposed by the owner AFTER this store). Null (no-op) for the managed backend.
            nativeIndex?.HandOffInstalledBlocks();
            nativeIndex?.HandOffDeferredBlocks();
        }

        /// <summary>
        /// Initialize
        /// </summary>
        /// <param name="size"></param>
        /// <param name="sector_size"></param>
        public void Initialize(long size, int sector_size)
        {
            if (!Utility.IsPowerOfTwo(size))
            {
                throw new ArgumentException("Size {0} is not a power of 2");
            }
            if (!Utility.Is32Bit(size))
            {
                throw new ArgumentException("Size {0} is not 32-bit");
            }
            if (sector_size < IDevice.MinDeviceSectorSize || !Utility.IsPowerOfTwo(sector_size))
            {
                throw new ArgumentException($"Sector size {sector_size} is not a power of 2 of at least {IDevice.MinDeviceSectorSize}");
            }

            // The overflow buckets are checkpointed and recovered with the table, so their pages need the same alignment.
            // The allocator built by the constructor has handed out nothing yet, so replace it with one of the same capacity.
            sectorSize = sector_size;
            if (overflowBucketsAllocator.SectorSize < sector_size)
            {
                var previous = overflowBucketsAllocator;
                overflowBucketsAllocator = new(previous.MaxMemorySize, sector_size, overflowBucketsLogger);
                previous.Dispose();
            }

            minTableSize = size;
            resizeInfo = default;
            resizeInfo.status = ResizeOperationStatus.DONE;
            resizeInfo.version = 0;
            Initialize(resizeInfo.version, size, sector_size);
        }

        /// <summary>
        /// Initialize
        /// </summary>
        /// <param name="version"></param>
        /// <param name="size"></param>
        /// <param name="sector_size"></param>
        internal void Initialize(int version, long size, int sector_size)
        {
            long size_bytes = size * sizeof(HashBucket);
            long aligned_size_bytes = sector_size +
                ((size_bytes + (sector_size - 1)) & ~(sector_size - 1));

            logger?.LogTrace("KV Initialize size:{size}, sizeBytes:{sizeBytes} sectorSize:{sectorSize} alignedSizeBytes:{alignedSizeBytes}", size, size_bytes, sector_size, aligned_size_bytes);

            if (useNativeHashIndex)
            {
                // Direct-VM (mmap/VirtualAlloc): demand-zero, first-touch-placed pages. A prior block may still
                // occupy this version slot (grow reuses the two versions alternately), and that superseded table is
                // dead once we overwrite the slot. Allocate the replacement FIRST: a throwing allocation (e.g. OOM
                // mapping a large index) then leaves the existing table and its state pointer intact rather than
                // dangling into a freed/parked block. Only after the new block is live do we retire the old one —
                // deterministically here when no index-checkpoint write is outstanding; otherwise a canceled index
                // checkpoint may have left an async device write referencing it (StateMachineDriver releases the
                // state machine on cancellation without draining the index-write TCS), so park it and free it when
                // the write drains (RetireNativeIndexTable). The size is rounded up to the sector size because a table
                // smaller than a sector is checkpointed and recovered as one whole sector.
                var block = DirectVirtualMemory.Allocate(aligned_size_bytes - sector_size, sector_size);
                var oldBlock = nativeIndex.Blocks[version];
                nativeIndex.Blocks[version] = block;
                state[version].tableRaw = null;
                state[version].tableAligned = (HashBucket*)block.AlignedPtr;
                if (!oldBlock.IsEmpty)
                    RetireNativeIndexTable(oldBlock);
            }
            else
            {
                // Over-allocate and align the table to the cacheline
                state[version].tableRaw = GC.AllocateArray<HashBucket>((int)(aligned_size_bytes / Constants.kCacheLineBytes), true);
                var sectorAlignedPointer = ((long)Unsafe.AsPointer(ref state[version].tableRaw[0]) + (sector_size - 1)) & ~(sector_size - 1);
                state[version].tableAligned = (HashBucket*)sectorAlignedPointer;
            }

            // Successful (re-)allocation so update the state sizes.
            state[version].size = size;
            state[version].size_mask = size - 1;
            state[version].size_bits = Utility.GetLogBase2((int)size);
        }

        /// <summary>Count one unit of in-flight index-checkpoint device IO (a producer sentinel for the duration of
        /// issuance, or one issued chunk write). While non-zero, a superseded native table retired on a grow is
        /// parked rather than munmap'd, because a (possibly canceled) index-checkpoint write may still reference it.
        /// No-op for the managed backend.</summary>
        internal void BeginNativeIndexCheckpointIo()
        {
            nativeIndex?.BeginIo();
        }

        /// <summary>Release one unit of in-flight index-checkpoint device IO (the issuance sentinel, or one chunk
        /// write's completion callback — including the error path). When the last unit is released, free any tables
        /// that were superseded by a grow while the write was outstanding. No-op for the managed backend.</summary>
        internal void EndNativeIndexCheckpointIo()
        {
            if (nativeIndex is null || !nativeIndex.EndIo())
                return;
            var toFree = nativeIndex.TryDrainDeferred();
            if (toFree is not null)
                foreach (var block in toFree)
                {
                    _ = Interlocked.Increment(ref NativeIndexTableFreeCount);
                    DirectVirtualMemory.Free(block);
                }
        }

        /// <summary>Reclaim a direct-VM hash-index table superseded by a grow. Munmap it immediately when no
        /// index-checkpoint write is outstanding (the common case); otherwise park it (guarded by the direct-VM
        /// owner's gate) so a possibly-canceled index-checkpoint write still referencing it is never unmapped
        /// early — it is freed when the last write completes (<see cref="EndNativeIndexCheckpointIo"/>) or, if still
        /// parked at teardown, handed to the finalization-owned registry in <see cref="Free"/>. Cold path (grow).</summary>
        void RetireNativeIndexTable(in DirectVmBlock block)
        {
            if (block.IsEmpty)
                return;
            if (nativeIndex.TryDeferFree(block))
            {
                _ = Interlocked.Increment(ref NativeIndexTableDeferredCount);
                return;
            }
            _ = Interlocked.Increment(ref NativeIndexTableFreeCount);
            DirectVirtualMemory.Free(block);
        }

        /// <summary>
        /// A helper function that is used to find the slot corresponding to a
        /// key in the specified version of the hash table
        /// </summary>
        /// <returns>True if such a slot exists and populates <paramref name="hei"/>. Otherwise returns false, leaving the first
        /// bucket and bucket index initialized for locking, but clearing the bucket pointer and entry and invalidating the slot.
        /// Callers must not access the current entry or attempt insertion after a false return. If this returns false for an existing
        /// record then that record may have been elided.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool FindTag(ref HashEntryInfo hei)
        {
            var target_entry_word = default(long);
            var entry_slot_bucket = default(HashBucket*);
            var version = resizeInfo.version;
            var masked_entry_word = hei.hash & state[version].size_mask;
            hei.firstBucket = hei.bucket = state[version].tableAligned + masked_entry_word;
            hei.slot = Constants.kInvalidEntrySlot;
            hei.ClearEntry();
            hei.bucketIndex = masked_entry_word;

            // Read the floor before any entry, so that it expands every entry read below.
            var floor = Volatile.Read(ref indexFloor);

            do
            {
                // Search through the bucket looking for our key. Last entry is reserved for the overflow pointer.
                for (int index = 0; index < Constants.kOverflowBucketIndex; index++)
                {
                    target_entry_word = *(((long*)hei.bucket) + index);
                    if (0 == target_entry_word)
                        continue;

                    hei.entry.word = target_entry_word;
                    if (hei.tag == hei.entry.Tag && !hei.entry.Tentative)
                    {
                        hei.slot = index;
                        hei.address = ExpandIndexWord(target_entry_word, floor);
                        return true;
                    }
                }

                // Go to next bucket in the chain (if it is a nonzero overflow allocation)
                target_entry_word = *(((long*)hei.bucket) + Constants.kOverflowBucketIndex) & kStoredAddressBitMask;
                if (target_entry_word == 0)
                {
                    // We lock the firstBucket, so it can't be cleared.
                    hei.bucket = default;
                    hei.ClearEntry();
                    return false;
                }
                hei.bucket = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(target_entry_word);
            } while (true);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void FindOrCreateTag(ref HashEntryInfo hei, long BeginAddress)
        {
            var version = resizeInfo.version;
            var masked_entry_word = hei.hash & state[version].size_mask;
            hei.bucketIndex = masked_entry_word;
            hei.firstBucket = hei.bucket = state[version].tableAligned + masked_entry_word;
            hei.slot = Constants.kInvalidEntrySlot;

            if (!FindTagOrFreeInternal(ref hei, BeginAddress))
                CreateTag(ref hei, BeginAddress, version, masked_entry_word);
        }

        /// <summary>
        /// Install the tag of <paramref name="hei"/> in the free slot that <see cref="FindTagOrFreeInternal"/> returned, searching again if another
        /// session takes that slot or installs the same tag first.
        /// </summary>
        /// <remarks>Not inlined: only an operation on a key that has no entry in the index runs it, and <see cref="FindOrCreateTag"/> is inlined
        /// into every update.</remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private void CreateTag(ref HashEntryInfo hei, long BeginAddress, int version, long masked_entry_word)
        {
            while (true)
            {
                // Install tentative tag in free slot
                hei.entry = default;
                hei.entry.Tag = hei.tag;
                hei.entry.SetAddress(kTempInvalidAddress);
                hei.entry.Tentative = true;
                hei.address = kTempInvalidAddress;

                // Insert the tag into this slot. Failure means another session inserted a key into that slot, so search again for another free slot.
                if (0 == Interlocked.CompareExchange(ref hei.bucket->bucket_entries[hei.slot], hei.entry.word, 0))
                {
                    // Make sure this tag isn't in a different slot already; if it is, make this slot 'available' and search again.
                    var orig_bucket = state[version].tableAligned + masked_entry_word;  // TODO local var not used; use or change to byval param
                    var orig_slot = Constants.kInvalidEntrySlot;                        // TODO local var not used; use or change to byval param

                    if (FindOtherSlotForThisTagMaybeTentativeInternal(hei.tag, ref orig_bucket, ref orig_slot, hei.bucket, hei.slot))
                    {
                        // We own the slot per CAS above, so it is OK to non-CAS the 0 back in
                        hei.bucket->bucket_entries[hei.slot] = 0;
                        // TODO: Why not return orig_bucket and orig_slot if it's not Tentative?
                    }
                    else
                    {
                        hei.entry.Tentative = false;
                        *((long*)hei.bucket + hei.slot) = hei.entry.word;
                        return;
                    }
                }

                hei.firstBucket = hei.bucket = state[version].tableAligned + masked_entry_word;
                hei.slot = Constants.kInvalidEntrySlot;
                if (FindTagOrFreeInternal(ref hei, BeginAddress))
                    return;
            }
        }

        /// <summary>
        /// Find existing entry (non-tentative) entry.
        /// </summary>
        /// <returns>If found, return the slot it is in, else return a pointer to some empty slot (which we may have allocated)</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindTagOrFreeInternal(ref HashEntryInfo hei, long BeginAddress = 0)
        {
            var target_entry_word = default(long);
            var entry_slot_bucket = default(HashBucket*);

            // Read the floor before any entry, so that it expands every entry read below.
            var floor = Volatile.Read(ref indexFloor);

            do
            {
                // Search through the bucket looking for our key. Last entry is reserved for the overflow pointer.
                for (int index = 0; index < Constants.kOverflowBucketIndex; index++)
                {
                    target_entry_word = *(((long*)hei.bucket) + index);
                    if (0 == target_entry_word)
                    {
                        if (hei.slot == Constants.kInvalidEntrySlot)
                        {
                            // Record the free slot and continue to search for the key
                            hei.slot = index;
                            entry_slot_bucket = hei.bucket;
                        }
                        continue;
                    }

                    // A read-cache entry is not reclaimed here, and its address is expanded only if its tag matches.
                    HashBucketEntry entry = new() { word = target_entry_word };
                    if (entry.IsReadCache)
                    {
                        if (hei.tag == entry.Tag && !entry.Tentative)
                        {
                            hei.slot = index;
                            hei.entry = entry;
                            hei.address = ExpandReadCacheIndexAddress(entry.StoredAddress);
                            return true;
                        }
                        continue;
                    }

                    // If the entry points to a main-log address that has been truncated, it's free; try to reclaim it by setting its word to 0.
                    var entryAddress = ExpandMainLogAddressFromFloor(entry.StoredAddress, floor);
                    if (entryAddress < BeginAddress && entryAddress != kTempInvalidAddress)
                    {
                        if (target_entry_word == Interlocked.CompareExchange(ref hei.bucket->bucket_entries[index], kInvalidAddress, target_entry_word))
                        {
                            if (hei.slot == Constants.kInvalidEntrySlot)
                            {
                                // Record the free slot and continue to search for the key
                                hei.slot = index;
                                entry_slot_bucket = hei.bucket;
                            }
                            continue;
                        }
                    }
                    if (hei.tag == entry.Tag && !entry.Tentative)
                    {
                        hei.slot = index;
                        hei.entry = entry;
                        hei.address = entryAddress;
                        return true;
                    }
                }

                // Go to next bucket in the chain (if it is a nonzero overflow allocation). Don't mask off the non-address bits here; they're needed for CAS.
                target_entry_word = *(((long*)hei.bucket) + Constants.kOverflowBucketIndex);
                while ((target_entry_word & kStoredAddressBitMask) == 0)
                {
                    // There is no next bucket. If slot is Constants.kInvalidEntrySlot then we did not find an empty slot, so must allocate a new bucket.
                    if (hei.slot == Constants.kInvalidEntrySlot)
                    {
                        // The tag was not found; if the new bucket is installed, return its first slot, else continue with the winner's bucket.
                        if (TryAddOverflowBucket(ref hei, ref target_entry_word))
                            return false;
                        continue;
                    }

                    // Tag was not found and an empty slot was found, so return the empty slot
                    hei.bucket = entry_slot_bucket;
                    hei.ClearEntry();
                    return false;       // tag was not found
                }

                // The next bucket was there or was allocated. Move to it.
                hei.bucket = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(target_entry_word & kStoredAddressBitMask);
            } while (true);
        }

        /// <summary>
        /// Allocate an overflow bucket and install it as the next bucket of <paramref name="hei"/>'s bucket, whose overflow word is
        /// <paramref name="overflowWord"/>, with no next bucket.
        /// </summary>
        /// <returns>True if the new bucket was installed: <paramref name="hei"/> then holds its first slot and an empty entry. False if another
        /// session installed a bucket first: the allocation is freed, and <paramref name="overflowWord"/> holds the winner's word.</returns>
        /// <remarks>Not inlined: a bucket chain rarely fills, and the index lookups are inlined into every update.</remarks>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryAddOverflowBucket(ref HashEntryInfo hei, ref long overflowWord)
        {
            var logicalBucketAddress = overflowBucketsAllocator.Allocate();
            var physicalBucketAddress = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(logicalBucketAddress);
            var compare_word = overflowWord;
            var new_word = logicalBucketAddress | (compare_word & ~kStoredAddressBitMask);

            var result_word = Interlocked.CompareExchange(ref hei.bucket->bucket_entries[Constants.kOverflowBucketIndex], new_word, compare_word);
            if (compare_word != result_word)
            {
                // Install of new bucket failed; free the allocation, and the caller continues the search using the winner's entry
                overflowBucketsAllocator.Free(logicalBucketAddress);
                overflowWord = result_word;
                return false;
            }

            // Install of new overflow bucket succeeded; the tag was not found, so the caller returns the first slot of the new bucket
            hei.bucket = physicalBucketAddress;
            hei.slot = 0;
            hei.ClearEntry();
            return true;
        }


        /// <summary>
        /// Look for an existing entry (tentative or otherwise) for this hash/tag, other than the specified "except for this" bucket/slot.
        /// </summary>
        /// <returns>True if found, else false. Does not return a free slot.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool FindOtherSlotForThisTagMaybeTentativeInternal(ushort tag, ref HashBucket* bucket, ref int slot, HashBucket* except_bucket, int except_entry_slot)
        {
            var target_entry_word = default(long);
            var entry_slot_bucket = default(HashBucket*);

            do
            {
                // Search through the bucket looking for our key. Last entry is reserved for the overflow pointer.
                for (int index = 0; index < Constants.kOverflowBucketIndex; index++)
                {
                    target_entry_word = *(((long*)bucket) + index);
                    if (0 == target_entry_word)
                        continue;

                    HashBucketEntry entry = default;
                    entry.word = target_entry_word;
                    if (tag == entry.Tag)
                    {
                        if ((except_entry_slot == index) && (except_bucket == bucket))
                            continue;
                        slot = index;
                        return true;
                    }
                }

                // Go to next bucket in the chain (if it is a nonzero overflow allocation).
                target_entry_word = *(((long*)bucket) + Constants.kOverflowBucketIndex) & kStoredAddressBitMask;
                if (target_entry_word == 0)
                    return false;
                bucket = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(target_entry_word);
            } while (true);
        }

        /// <summary>
        /// Helper function used to update the slot atomically with the
        /// new offset value using the CAS operation
        /// </summary>
        /// <param name="bucket"></param>
        /// <param name="entrySlot"></param>
        /// <param name="expected"></param>
        /// <param name="desired"></param>
        /// <param name="found"></param>
        /// <returns>If atomic update was successful</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool UpdateSlot(HashBucket* bucket, int entrySlot, long expected, long desired, out long found)
        {
            found = Interlocked.CompareExchange(ref bucket->bucket_entries[entrySlot], desired, expected);
            return found == expected;
        }
    }
}