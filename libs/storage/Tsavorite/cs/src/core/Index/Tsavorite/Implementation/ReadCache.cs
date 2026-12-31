// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace Tsavorite.core
{
#pragma warning disable IDE0065 // Misplaced using directive
    using static LogAddress;

    // Partial file for readcache functions
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>Set while an index grow keeps the read cache empty; see <see cref="SuspendReadCacheInsertionsAndEvict"/>.</summary>
        private volatile bool readCacheInsertionsSuspended;

        [MethodImpl(MethodImplOptions.NoInlining)]
        internal bool FindInReadCache<TKey>(TKey key, ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, long minAddress = kInvalidAddress, bool alwaysFindLatestLA = true)
            where TKey : IKey, allows ref struct
        {
            Debug.Assert(UseReadCache, "Should not call FindInReadCache if !UseReadCache");

            // minAddress, if present, comes from the pre-pendingIO entry.Address; there may have been no readcache entries then.
            minAddress = IsReadCache(minAddress) ? AbsoluteAddress(minAddress) : readcacheBase.HeadAddress;

        RestartChain:

            // 'recSrc' has already been initialized to the address in 'hei'.
            if (!stackCtx.hei.IsReadCache)
                return false;

            // This is also part of the initialization process for stackCtx.recSrc for each API/InternalXxx call.
            stackCtx.recSrc.LogicalAddress = kInvalidAddress;
            stackCtx.recSrc.PhysicalAddress = 0;

            while (true)
            {
                if (ReadCacheNeedToWaitForEviction(ref stackCtx))
                    goto RestartChain;

                // LatestLogicalAddress is the "leading" pointer and will end up as the highest logical address in the main log for this tag chain.
                // curReadCache* is the read-cache record we are currently examining; we look ahead from it to the next record.
                var curReadCacheLogicalAddress = stackCtx.recSrc.LatestLogicalAddress;
                var curReadCachePhysicalAddress = readcacheBase.GetPhysicalAddress(curReadCacheLogicalAddress);

                // Use a non-ref local, because we don't need to update.
                var recordInfo = LogRecord.GetInfo(curReadCachePhysicalAddress);

                // When traversing the readcache, we skip Invalid (Closed) records. We don't have Sealed records in the readcache because they cause
                // the operation to be retried, so we'd never get past them. Return true if we find a Valid read cache entry matching the key.
                if (!recordInfo.Invalid && stackCtx.recSrc.LatestLogicalAddress >= minAddress && !stackCtx.recSrc.HasReadCacheSrc)
                {
                    // TODO: Can we avoid always creating the log record here?
                    var logRecord = readcache.CreateLogRecord(curReadCacheLogicalAddress);
                    if (storeFunctions.KeysEqual(key, logRecord))
                    {
                        // Keep these at the current readcache location; they'll be the caller's source record.
                        stackCtx.recSrc.LogicalAddress = curReadCacheLogicalAddress;
                        stackCtx.recSrc.PhysicalAddress = curReadCachePhysicalAddress;
                        stackCtx.recSrc.SetAllocator(readcacheBase);
                        stackCtx.recSrc.SetHasReadCacheSrc();

                        // Read() does not need to continue past the found record; updaters continue the walk to find
                        // latestLogicalAddress (the main-log address below the read-cache prefix that the detach CAS targets).
                        if (!alwaysFindLatestLA)
                            return true;
                    }
                }

                // The current readcache record passed ReadCacheNeedToWaitForEviction above (it is >= readcache.HeadAddress),
                // so eviction cannot have unlinked/stamped it here: eviction runs as a deferred, epoch-gated drain-list action
                // (OnPagesClosedWorker) and HeadAddress is published before it is queued, so a walker either waits at the
                // boundary above or holds an epoch that gates the unlink. Its PreviousAddress is therefore always a live
                // address (a lower readcache record or the main-log boundary). SkipReadCache relies on this same invariant
                // without a check.
                var previousAddress = ExpandReadCacheRecordPreviousAddress(curReadCacheLogicalAddress, recordInfo.StoredPreviousAddress);
                Debug.Assert(previousAddress > kTempInvalidAddress,
                    "readcache record's PreviousAddress was kInvalid/kTempInvalid; eviction must not be observable here under epoch");

                // Update the leading LatestLogicalAddress to the record's previous address, and if that is a main log record, break out.
                stackCtx.recSrc.LatestLogicalAddress = previousAddress;
                if (!IsReadCache(stackCtx.recSrc.LatestLogicalAddress))
                    goto InMainLog;
            }

        InMainLog:
            if (stackCtx.recSrc.HasReadCacheSrc)
                return true;

            // We did not find the record in the readcache, so set these to the start of the main log entries, and the caller will call TracebackForKeyMatch
            Debug.Assert(ReferenceEquals(stackCtx.recSrc.AllocatorBase, hlogBase), "Expected recSrc.AllocatorBase == hlogBase");
            Debug.Assert(stackCtx.recSrc.LatestLogicalAddress > kTempInvalidAddress, "Must have a main-log address after readcache");
            stackCtx.recSrc.LogicalAddress = stackCtx.recSrc.LatestLogicalAddress;
            stackCtx.recSrc.PhysicalAddress = 0; // do *not* call hlog.GetPhysicalAddress(); LogicalAddress may be below hlog.HeadAddress. Let the caller decide when to do this.
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        bool ReadCacheNeedToWaitForEviction(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx)
        {
            Debug.Assert(stackCtx.hei.IsReadCache, "Can only call ReadCacheNeedToWaitForEviction when hei.IsReadCache is true");
            Debug.Assert(IsReadCache(stackCtx.recSrc.LatestLogicalAddress), "Can only call ReadCacheNeedToWaitForEviction when stackCtx.recSrc.LatestLogicalAddress is readcache");
            var logicalAddress = AbsoluteAddress(stackCtx.recSrc.LatestLogicalAddress);
            if (logicalAddress < readcacheBase.HeadAddress)
            {
                SpinWaitUntilRecordIsClosed(logicalAddress, readcacheBase);

                // Restore to hlog; we may have set readcache into Log and continued the loop, had to restart, and the matching readcache record was evicted.
                stackCtx.UpdateRecordSourceToCurrentHashEntry(this, hlogBase);
                return true;
            }
            return false;
        }

        // Skip over all readcache records in this key's chain, advancing stackCtx.recSrc to the first non-readcache record we encounter.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void SkipReadCache(ref OperationStackContext<TStoreFunctions, TAllocator> stackCtx, out bool didRefresh)
        {
            Debug.Assert(UseReadCache, "Should not call SkipReadCache if !UseReadCache");
            didRefresh = false;

        RestartChain:
            // 'recSrc' has already been initialized to the address in 'hei'.
            if (!stackCtx.hei.IsReadCache)
                return;

            // This is FindInReadCache without the key comparison or untilAddress.
            stackCtx.recSrc.LogicalAddress = kInvalidAddress;
            stackCtx.recSrc.PhysicalAddress = 0;

            while (true)
            {
                if (ReadCacheNeedToWaitForEviction(ref stackCtx))
                {
                    didRefresh = true;
                    goto RestartChain;
                }

                // curReadCachePhysicalAddress is the read-cache record we are currently examining; we look ahead from it to the next record.
                // GetPhysicalAddress strips the read-cache bit internally (via GetPageOfAddress -> AbsoluteAddress), so pass the raw address.
                var curReadCachePhysicalAddress = readcacheBase.GetPhysicalAddress(stackCtx.recSrc.LatestLogicalAddress);

                var recordInfo = LogRecord.GetInfo(curReadCachePhysicalAddress);
                var previousAddress = ExpandReadCacheRecordPreviousAddress(stackCtx.recSrc.LatestLogicalAddress, recordInfo.StoredPreviousAddress);
                if (!IsReadCache(previousAddress))
                {
                    stackCtx.recSrc.LatestLogicalAddress = previousAddress;
                    stackCtx.recSrc.LogicalAddress = stackCtx.recSrc.LatestLogicalAddress;
                    stackCtx.recSrc.PhysicalAddress = 0;
                    return;
                }
                stackCtx.recSrc.LatestLogicalAddress = previousAddress;
            }
        }

        /// <summary>
        /// Rewrite each read-cache entry in a copy of a hash bucket, which an index checkpoint is about to write, with the first main-log
        /// address of its chain; read-cache records are not checkpointed.
        /// </summary>
        /// <param name="bucket">The copy to rewrite.</param>
        /// <param name="sourceBucket">The live bucket the copy was taken from.</param>
        /// <remarks>
        /// <para>The caller holds the epoch, but the epoch protects a record only if the record was at or above the read cache's HeadAddress at
        /// some time after the caller last acquired or refreshed the epoch. The close of a record that was already below HeadAddress may have been
        /// queued before that acquire or refresh, and that close can then unlink the record, stamp the record's PreviousAddress with
        /// kTempInvalidAddress, and free the record's page at any moment. The copy can hold the address of such a record, and so can the
        /// PreviousAddress of a record that precedes such a record in the chain. So every read-cache address is checked against HeadAddress
        /// before its record is read. When an address is below HeadAddress, wait for that record's close, after which eviction has unlinked the
        /// record from every live chain, and restart the entry from the live bucket. The restarted entry reflects a later state of the table than
        /// the rest of the copy, which a fuzzy index checkpoint allows.</para>
        /// <para>Eviction unlinks the records of a range before ClosedUntilAddress passes the range, so after the wait no live chain reaches a
        /// record below the ClosedUntilAddress value read before re-reading the live entry. A restarted chain that does reach such a record means
        /// eviction has left a dangling read-cache address in the index; fail the checkpoint rather than write an address that cannot be resolved.</para>
        /// </remarks>
        internal void SkipReadCacheBucket(HashBucket* bucket, HashBucket* sourceBucket)
        {
            for (var index = 0; index < Constants.kOverflowBucketIndex; index++)
            {
                var entry = (HashBucketEntry*)&bucket->bucket_entries[index];

                // No live chain reaches a read-cache record below closedUntilAddress, which stays zero for the copied entry because the copy
                // may predate any close.
                var closedUntilAddress = kInvalidAddress;
                while (entry->IsReadCache)
                {
                    if (TrySkipReadCacheChain(ExpandReadCacheIndexAddress(entry->StoredAddress), closedUntilAddress, out var address))
                    {
                        entry->SetAddress(address);
                        break;
                    }

                    SpinWaitUntilRecordIsClosed(address, readcacheBase);
                    closedUntilAddress = Volatile.Read(ref readcacheBase.ClosedUntilAddress);
                    entry->word = Volatile.Read(ref sourceBucket->bucket_entries[index]);
                }
            }
        }

        /// <summary>
        /// Follow a read-cache chain from <paramref name="logicalAddress"/> to its first main-log address, returned in <paramref name="address"/>.
        /// </summary>
        /// <param name="logicalAddress">The read-cache address at the head of the chain.</param>
        /// <param name="closedUntilAddress">No read-cache address on the chain may be below this address.</param>
        /// <param name="address">The first main-log address, or the absolute address of a read-cache record below HeadAddress.</param>
        /// <returns>False if the chain reaches a read-cache record below HeadAddress, whose record must not be read.</returns>
        private bool TrySkipReadCacheChain(long logicalAddress, long closedUntilAddress, out long address)
        {
            for (address = logicalAddress; IsReadCache(address);
                 address = ExpandReadCacheRecordPreviousAddress(address, LogRecord.GetInfo(readcacheBase.GetPhysicalAddress(address)).StoredPreviousAddress))
            {
                var absoluteAddress = AbsoluteAddress(address);
                if (absoluteAddress < closedUntilAddress)
                {
                    throw new TsavoriteException($"Read-cache address {absoluteAddress} is linked from the hash index below read-cache ClosedUntilAddress"
                        + $" {closedUntilAddress}: eviction did not unlink it, so the index checkpoint cannot resolve its main-log address");
                }
                if (absoluteAddress < readcacheBase.HeadAddress)
                {
                    address = absoluteAddress;
                    return false;
                }
            }
            return true;
        }

        /// <summary>
        /// Stop promotions into the read cache and evict it, so that the hash index holds no read-cache address until
        /// <see cref="ResumeReadCacheInsertions"/>.
        /// </summary>
        /// <remarks>
        /// An index grow calls this method before splitting buckets, from a thread that is not epoch-protected. A split can link a read-cache
        /// record from two hash entries, or from an entry that the record's key no longer hashes to. Eviction finds a record only through the
        /// hash entry of the record's own key, so eviction would free the record's page while another entry still links the record. With no
        /// read-cache addresses in the index, the split cannot create such links.
        /// </remarks>
        internal void SuspendReadCacheInsertionsAndEvict()
        {
            Debug.Assert(!epoch.ThisInstanceProtected(), "Waiting for an epoch drain requires an unprotected thread");
            readCacheInsertionsSuspended = true;

            // A promotion checks the flag immediately before its hash-entry CAS, with no epoch refresh in between, so once every thread has
            // refreshed past this bump, no promotion that missed the flag can still link a record.
            using (var drained = new ManualResetEventSlim())
            {
                epoch.Resume();
                try
                {
                    epoch.BumpCurrentEpoch(drained.Set);
                }
                finally
                {
                    epoch.Suspend();
                }
                drained.Wait();
            }

            // Evict a page at a time: each close runs as a single epoch-drain action, which holds back all later drain actions until that close ends.
            var tailAddress = readcacheBase.GetTailAddress();
            for (var address = readcacheBase.GetLogicalAddressOfStartOfPage(readcacheBase.GetPage(readcacheBase.HeadAddress) + 1); address < tailAddress; address += readcacheBase.PageSize)
                readcacheBase.ShiftAddressesWithWait(address, address, waitForEviction: true);
            readcacheBase.ShiftAddressesWithWait(tailAddress, tailAddress, waitForEviction: true);
        }

        /// <summary>
        /// Allow promotions into the read cache again after <see cref="SuspendReadCacheInsertionsAndEvict"/>.
        /// </summary>
        internal void ResumeReadCacheInsertions() => readCacheInsertionsSuspended = false;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static void ReadCacheAbandonRecord(long physicalAddress)
        {
            // TODO: We currently don't save readcache allocations for retry, but we could
            ref var ri = ref LogRecord.GetInfoRef(physicalAddress);
            ri.SetInvalid();
            ri.SetPreviousAddress(kTempInvalidAddress);     // Necessary for ReadCacheEvict, but cannot be kInvalidAddress or we have recordInfo.IsNull
        }

        internal void ReadCacheEvict(long rcLogicalAddress, long rcToLogicalAddress)
        {
            // Iterate readcache entries in the range rcFrom/ToLogicalAddress, and remove them from the hash chain.
            // First make sure we're not trying to process a logical address that's in a page header.
            var offsetOnPage = readcacheBase.GetOffsetOnPage(rcLogicalAddress);
            if (offsetOnPage < PageHeader.Size)
                rcLogicalAddress += PageHeader.Size - offsetOnPage;

            while (rcLogicalAddress < rcToLogicalAddress)
            {
                var logRecord = new LogRecord(readcacheBase.GetPhysicalAddress(rcLogicalAddress));
                var rcAllocatedSize = logRecord.AllocatedSize;
                var rcRecordInfo = logRecord.Info;

                // Check PreviousAddress for null to handle the info.IsNull() "partial record at end of page" case as well as readcache CAS failures
                // (such failed records are not in the hash chain, so we must not process them here). We do process other Invalid records here.
                if (IsStoredSentinel(rcRecordInfo.StoredPreviousAddress))
                    goto NextRecord;

                // If there are any readcache entries for this key, the hash chain will always be of the form:
                //                   |----- readcache records -----|    |------ main log records ------|
                //      hashtable -> rcN -> ... -> rc3 -> rc2 -> rc1 -> mN -> ... -> m3 -> m2 -> m1 -> 0

                // This diagram shows that this readcache record's PreviousAddress (in 'entry') is always a lower-readcache or non-readcache logicalAddress,
                // and therefore this record and the entire sub-chain "to the right" should be evicted. The sequence of events is:
                //  1. Get the key from the readcache for this to-be-evicted record.
                //  2. Call FindTag on that key in the main store to get the start of the hash chain.
                //  3. Walk the hash chain's readcache entries, removing records in the "to be removed" range.
                //     Do not remove Invalid records outside this range; that leads to race conditions.
                Debug.Assert(!rcRecordInfo.IsPreviousAddressReadCache
                        || AbsoluteAddress(ExpandReadCacheRecordPreviousAddress(ToReadCacheAddress(rcLogicalAddress), rcRecordInfo.StoredPreviousAddress)) < rcLogicalAddress,
                    "Invalid record ordering in readcache");

                // Find the hash index entry for the key in the store's hash table.
                HashEntryInfo hei = new(storeFunctions.GetKeyHashCode64(logRecord));
                if (!FindTag(ref hei))
                    goto NextRecord;

                ReadCacheEvictChain(rcToLogicalAddress, ref hei);

            NextRecord:
                if (readcacheBase.GetOffsetOnPage(rcLogicalAddress) + rcAllocatedSize >= readcacheBase.PageSize - RecordInfo.Size)
                {
                    rcLogicalAddress = readcacheBase.GetFirstValidLogicalAddressOnPage(1 + readcacheBase.GetPage(rcLogicalAddress));
                    continue;
                }
                rcLogicalAddress += rcAllocatedSize;
            }
        }

        private void ReadCacheEvictChain(long rcToLogicalAddress, ref HashEntryInfo hei)
        {
            // Traverse the chain of readcache entries for this key, looking "ahead" to .PreviousAddress to see if it is less than readcache.HeadAddress.
            // nextPhysicalAddress remains Constants.kInvalidAddress if hei.Address is < HeadAddress; othrwise, it is the lowest-address readcache record
            // remaining following this eviction, and its .PreviousAddress is updated to each lower record in turn until we hit a non-readcache record.
            // 'address' is the expanded logical address of the record being examined, and nextLogicalAddress is the address of nextPhysicalAddress's record.
            var nextPhysicalAddress = kInvalidAddress;
            var nextLogicalAddress = kInvalidAddress;
            var address = hei.Address;
            while (IsReadCache(address))
            {
                var logRecord = new LogRecord(readcacheBase.GetPhysicalAddress(address));
                ref var recordInfo = ref logRecord.InfoRef;
                var storedPreviousAddress = recordInfo.StoredPreviousAddress;

                // A read-cache record's previous address is a lower read-cache record, expanded below this record's address, or, for the last
                // read-cache record of the chain, a main-log record, expanded from the index floor; ExpandReadCacheRecordPreviousAddress chooses
                // by the stored read-cache flag. This applies to nextri below too, which is also a read-cache record.
                var previousAddress = ExpandReadCacheRecordPreviousAddress(address, storedPreviousAddress);

#if DEBUG
                // Due to collisions, we can compare the hash code *mask* (i.e. the hash bucket index), not the key
                var mask = state[resizeInfo.version].size_mask;
                var rc_mask = hei.hash & mask;
                var pa_mask = storeFunctions.GetKeyHashCode64(logRecord) & mask;
                Debug.Assert(rc_mask == pa_mask, "The keyHash mask of the hash-chain ReadCache entry does not match the one obtained from the initial readcache address");
#endif

                // If the record's address is above the eviction range, leave it there and track nextPhysicalAddress.
                if (AbsoluteAddress(address) >= rcToLogicalAddress)
                {
                    Debug.Assert(!IsReadCache(previousAddress) || address > previousAddress, "Invalid ordering in readcache chain");

                    nextPhysicalAddress = logRecord.physicalAddress;
                    nextLogicalAddress = address;
                    address = previousAddress;
                    continue;
                }

                // The record is being evicted. If we have a higher readcache record that is not being evicted, unlink 'address' by setting
                // (nextPhysicalAddress).PreviousAddress to (address).PreviousAddress. The stored bits are copied unchanged: a read-cache address
                // expands the same below either record, and a main-log address expands from the index floor.
                if (nextPhysicalAddress != kInvalidAddress)
                {
                    ref var nextri = ref LogRecord.GetInfoRef(nextPhysicalAddress);
                    if (nextri.TryUpdatePreviousAddress(ToStoredAddress(address), storedPreviousAddress))
                    {
                        recordInfo.SetPreviousAddress(kTempInvalidAddress);     // The record is no longer in the chain
                        address = ExpandReadCacheRecordPreviousAddress(nextLogicalAddress, nextri.StoredPreviousAddress);
                    }
                    else
                        Debug.Assert(ToStoredAddress(address) == nextri.StoredPreviousAddress, "We should be about to retry nextri.PreviousAddress");
                    continue;
                }

                // We are evicting the record whose address is in the hash bucket; unlink 'la' by setting the hash bucket to point to (la).PreviousAddress.
                if (hei.TryCAS(previousAddress))
                    recordInfo.SetPreviousAddress(kTempInvalidAddress);     // The record is no longer in the chain
                else
                    hei.SetToCurrent(this);
                address = hei.Address;
            }
        }
    }
}