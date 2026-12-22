// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    /// <summary>
    /// Compaction methods
    /// </summary>
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Compact the log until specified address, moving active records to the tail of the log. BeginAddress is shifted, but the physical log
        /// is not deleted from disk. Caller is responsible for truncating the physical log on disk by taking a checkpoint or calling Log.Truncate
        /// </summary>
        /// <remarks>
        /// <para><paramref name="untilAddress"/> need not be a record boundary; compaction snaps it to the end of the last record that starts below it,
        /// whether that record is live or closed (sealed or invalid), which is the returned address.</para>
        /// <para>Compaction copies may use the space below <see cref="AllocationLimitAddress"/> that appends by user operations may not. To keep its
        /// copies within that space, compaction may run in chunks, shifting BeginAddress after each; see <see cref="GetCompactionChunkEnd"/>.</para>
        /// <para>Compaction must not be called from an epoch-protected thread: each copy to the tail acquires the epoch, which is not reentrant, and
        /// an index cleanup between chunks needs every thread's epoch to advance.</para>
        /// </remarks>
        /// <exception cref="TsavoriteException">The calling thread holds the store's epoch.</exception>
        /// <param name="cf">User provided compaction functions (see <see cref="ICompactionFunctions"/>).</param>
        /// <param name="untilAddress">Compact log until this address</param>
        /// <param name="compactionType">Compaction type (whether we lookup records or scan log for liveness checking)</param>
        /// <returns>Address until which compaction was done</returns>
        internal long Compact<TInput, TOutput, TContext, TCompactionFunctions>(TCompactionFunctions cf, long untilAddress, CompactionType compactionType)
            where TCompactionFunctions : ICompactionFunctions
        {
            if (compactionType is not CompactionType.Scan and not CompactionType.Lookup)
                throw new TsavoriteException("Invalid compaction type");
            if (epoch.ThisInstanceProtected())
                throw new TsavoriteException("Cannot compact from an epoch-protected thread");

            while (true)
            {
                var beginAddress = hlogBase.BeginAddress;
                var chunkUntilAddress = GetCompactionChunkEnd(untilAddress, compactionType);
                var compactedUntilAddress = compactionType == CompactionType.Scan
                    ? CompactScan<TInput, TOutput, TContext, TCompactionFunctions>(cf, chunkUntilAddress)
                    : CompactLookup<TInput, TOutput, TContext, TCompactionFunctions>(cf, chunkUntilAddress);

                // A chunk ends where its scan stopped, which is above BeginAddress unless the scan stopped early, as it does when a Reset
                // starts; then stop rather than scan the same chunk again.
                if (chunkUntilAddress >= untilAddress || compactedUntilAddress >= untilAddress || compactedUntilAddress <= beginAddress)
                    return compactedUntilAddress;
            }
        }

        /// <summary>
        /// The end of the next compaction chunk, which starts at BeginAddress: a page boundary, or <paramref name="untilAddress"/> if that is no higher.
        /// </summary>
        /// <remarks>
        /// <para>The copies of a chunk must fit in the room that <see cref="GetCompactionCopyRoom"/> returns. They take less than twice the bytes of the
        /// records that the chunk compacts: copies are appended one after another, and a copy that does not fit in the rest of the tail's page starts
        /// the next page, leaving that rest of the page empty, and the empty space is smaller than the copy. So a chunk spans at most half the room.</para>
        /// <para>A chunk ends on a page boundary. Its scan returns, whole, each record that starts below the chunk's end, even one that ends above it;
        /// but no record crosses a page boundary, so every record that the chunk compacts lies below its end. The last chunk ends at
        /// <paramref name="untilAddress"/>, which may be within a page; a record that starts below that address and ends above it still ends within
        /// that page, so at or below the page boundary that bounds the chunk.</para>
        /// <para>When the room is less than four pages and BeginAddress is above the index floor, an index cleanup first raises the limits. A chunk
        /// extends at least to the end of the page after BeginAddress's page, so every chunk advances BeginAddress.</para>
        /// </remarks>
        /// <param name="untilAddress">The address to which the whole compaction runs.</param>
        /// <param name="compactionType">The compaction's type, which sets the room for the chunk's copies (see <see cref="GetCompactionCopyRoom"/>).</param>
        /// <returns>The address to which the next chunk compacts: <paramref name="untilAddress"/> if it is at or below BeginAddress.</returns>
        internal long GetCompactionChunkEnd(long untilAddress, CompactionType compactionType)
        {
            var beginAddress = hlogBase.BeginAddress;
            if (untilAddress <= beginAddress)
                return untilAddress;

            var pageSize = hlogBase.GetPageSize();
            var room = GetCompactionCopyRoom(compactionType);
            if (room < 4 * pageSize && beginAddress > IndexFloor)
            {
                _ = RunIndexCleanupAsync().GetAwaiter().GetResult();
                beginAddress = hlogBase.BeginAddress;
                if (untilAddress <= beginAddress)
                    return untilAddress;
                room = GetCompactionCopyRoom(compactionType);
            }

            var chunkEnd = Math.Max(RoundDownToPage(beginAddress + room / 2), RoundDownToPage(beginAddress) + 2 * pageSize);
            return Math.Min(untilAddress, chunkEnd);
        }

        /// <summary>
        /// The room for the copies of the next compaction chunk.
        /// </summary>
        /// <remarks>
        /// <para>The guaranteed room is the space below the allocation limit that appends by user operations cannot take. Those appends stop at the
        /// write limit, and tombstones at the delete limit, so the room starts at the delete limit, or at the tail if that is higher. An append is
        /// refused only once the tail's page starts at or above its limit, so a tombstone can still move the tail onto the page that starts at the
        /// delete limit, and appends that passed the limit check before the tail moved can add a few records more; the room leaves two pages for
        /// them. A Lookup compaction uses only the guaranteed room, so its copies always fit below the allocation limit.</para>
        /// <para>A Scan compaction rescans the log above each chunk, so it also uses the space below the write limit less the compaction reserve, if
        /// that is larger. Its copies can then reach the allocation limit, which fails the compaction, but only if appends by user operations during
        /// the chunk take more than twice the reserve.</para>
        /// </remarks>
        /// <param name="compactionType">The compaction's type: Lookup compaction uses only the guaranteed room, and Scan compaction may use more.</param>
        private long GetCompactionCopyRoom(CompactionType compactionType)
        {
            var tailAddress = hlogBase.GetTailAddress();
            var guaranteedRoom = AllocationLimitAddress - Math.Max(tailAddress, DeleteLimitAddress) - 2 * hlogBase.GetPageSize();
            return compactionType == CompactionType.Scan
                ? Math.Max(guaranteedRoom, WriteLimitAddress - compactionReserve - tailAddress)
                : guaranteedRoom;
        }

        /// <summary>
        /// Verify that a copy to the tail succeeded. Compaction drops the source records by shifting BeginAddress past them, so a copy that
        /// failed would be permanent data loss; fail the compaction instead and leave BeginAddress where it is.
        /// </summary>
        private static void VerifyCompactionCopyStatus(Status status)
        {
            if (status.IsFaulted || status.IsCanceled)
                ThrowCompactionCopyFailed(status);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void ThrowCompactionCopyFailed(Status status)
            => throw new TsavoriteException($"Compaction could not copy a record to the tail: {status}");

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void ThrowPendingCompactionCopyFailed(long count)
            => throw new TsavoriteException($"Compaction had {count} pending copy(s) to the tail end without completing successfully");

        /// <summary>
        /// The in-memory log size of Scan compaction's temporary store, if nonzero; otherwise the default of <see cref="KVSettings.LogMemorySize"/>.
        /// Tests make it small so that the temporary store evicts.
        /// </summary>
        internal long scanCompactionTempLogMemorySize;

        /// <summary>
        /// The page size of Scan compaction's temporary store, used with <see cref="scanCompactionTempLogMemorySize"/> when that is nonzero.
        /// </summary>
        internal long scanCompactionTempPageSize;

        /// <summary>
        /// Fail a Scan compaction chunk whose temporary store has started to evict. The temporary store keeps its copies only in memory, over a
        /// <see cref="NullDevice"/>, so an evicted copy is lost: the copy loop would not see it, and shifting BeginAddress past its original would
        /// lose the record. The chunks before this one have already shifted BeginAddress; this one leaves it where it is.
        /// </summary>
        /// <param name="tempKv">The temporary store.</param>
        /// <param name="tempKvStartAddress">The temporary store's HeadAddress when it was created; it advances only when the store evicts.</param>
        private void VerifyCompactionTempStoreKeptItsCopies<TTempStoreFunctions, TTempAllocator>(TsavoriteKV<TTempStoreFunctions, TTempAllocator> tempKv,
                long tempKvStartAddress)
            where TTempStoreFunctions : IStoreFunctions
            where TTempAllocator : IAllocator<TTempStoreFunctions>
        {
            if (tempKv.hlogBase.HeadAddress > tempKvStartAddress)
                ThrowCompactionTempStoreEvicted(tempKv.hlogBase.GetTailAddress() - tempKvStartAddress);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void ThrowCompactionTempStoreEvicted(long copiedBytes)
            => throw new TsavoriteException($"Scan compaction stopped, leaving BeginAddress at {hlogBase.BeginAddress}: its temporary store evicted copies of "
                + $"live records after {copiedBytes} bytes, which it keeps only in memory. Compact a smaller range, or use Lookup compaction.");

        /// <summary>
        /// Throw for a store whose allocator has no counterpart over <see cref="NoTriggerStoreFunctions{TStoreFunctions}"/>, which a temporary store
        /// of copies, for Scan compaction or <see cref="Iterate{TInput, TOutput, TContext, TFunctions}(TFunctions, long)"/>, needs.
        /// </summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void ThrowUnsupportedTemporaryStoreAllocator()
            => throw new TsavoriteException($"A temporary store of copies supports an {nameof(ObjectAllocator<TStoreFunctions>)} or a "
                + $"{nameof(SpanByteAllocator<TStoreFunctions>)}, not {typeof(TAllocator)}");

        /// <summary>Drain the pending copies to the tail, verifying that each one succeeded.</summary>
        /// <remarks>
        /// Two checks are needed because a pending op that ends faulted leaves no trace in the outputs: the drain transfers to
        /// <see cref="CompletedOutputIterator{TInput, TOutput, TContext}"/> only when the terminal status is successful, so
        /// iterating the outputs alone would silently treat such a copy as done and let <c>ShiftBeginAddress</c> drop its source.
        /// The context's faulted-completion counter covers exactly that case.
        /// </remarks>
        private static void CompletePendingCompactionCopies<TInput, TOutput, TContext>(
                ClientSession<ITsavoriteScanIterator, TInput, TOutput, TContext, NoOpSessionFunctions<TInput, TOutput, TContext>, TStoreFunctions, TAllocator> session)
        {
            var faultedBeforeDrain = session.ctx.faultedPendingCount;

            _ = session.BasicContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
            using (completedOutputs)
            {
                while (completedOutputs.Next())
                    VerifyCompactionCopyStatus(completedOutputs.Current.Status);
            }

            var faulted = session.ctx.faultedPendingCount - faultedBeforeDrain;
            if (faulted != 0)
                ThrowPendingCompactionCopyFailed(faulted);
        }

        private long CompactLookup<TInput, TOutput, TContext, TCompactionFunctions>(TCompactionFunctions cf, long untilAddress)
            where TCompactionFunctions : ICompactionFunctions
        {
            if (untilAddress > hlogBase.SafeReadOnlyAddress)
                throw new TsavoriteException("Can compact only until Log.SafeReadOnlyAddress");

            using var storeSession = NewSession<ITsavoriteScanIterator, TInput, TOutput, TContext, NoOpSessionFunctions<TInput, TOutput, TContext>>(new());
            storeSession.ctx.isCompactionSession = true;
            var storebContext = storeSession.BasicContext;

            using (var iter1 = Log.Scan(Log.BeginAddress, untilAddress))
            {
                long numPending = 0;
                while (iter1.GetNext())
                {
                    var key = iter1.Key;

                    if (!iter1.Info.Tombstone && !cf.IsDeleted(in iter1))
                    {
                        var iter1AsLogSource = iter1 as ISourceLogRecord;   // Can't use 'ref' on a 'using' variable
                        var status = storebContext.CompactionCopyToTail(in iter1AsLogSource, iter1.CurrentAddress, iter1.NextAddress);
                        if (status.IsPending)
                        {
                            if (++numPending > 256)
                            {
                                CompletePendingCompactionCopies(storeSession);
                                numPending = 0;
                            }
                        }
                        else
                            VerifyCompactionCopyStatus(status);
                    }
                }
                if (numPending > 0)
                    CompletePendingCompactionCopies(storeSession);

                // End at a record boundary: the end of the last record that starts below untilAddress, whether the scan returned it or
                // skipped it as closed (sealed or invalid). That record may end above the address the caller asked for.
                untilAddress = iter1.NextAddress;
            }

            // Only reached when every record in the range was copied: a failed copy throws, leaving BeginAddress unchanged so no
            // original is dropped. The tail copies are then the live versions and the originals below them are stale, which is
            // exactly the state an ordinary update leaves the log in. A Log.Scan walks the log physically and so returns both
            // versions (Iterate() is the distinct-key API); consumers that need liveness filter on it, including a later
            // compaction, whose minAddress check finds the newer tail version and skips the stale original. Retrying is
            // therefore idempotent, and the partial work costs log space until a later compaction reclaims it.
            Log.ShiftBeginAddress(untilAddress, false);
            return untilAddress;
        }

        /// <summary>
        /// Scan compaction of the next chunk, up to <paramref name="untilAddress"/>. It first copies the live records of the chunk into a temporary
        /// store in memory, which holds copies of this store's records and so runs none of this store's record triggers on them; see
        /// <see cref="NoTriggerStoreFunctions{TStoreFunctions}"/>.
        /// </summary>
        /// <param name="cf">User provided compaction functions (see <see cref="ICompactionFunctions"/>).</param>
        /// <param name="untilAddress">Compact the log until this address.</param>
        /// <returns>The address until which compaction was done.</returns>
        private long CompactScan<TInput, TOutput, TContext, TCompactionFunctions>(TCompactionFunctions cf, long untilAddress)
            where TCompactionFunctions : ICompactionFunctions
        {
            // The temporary store's functions are a different type, so it needs an allocator over them of the same kind as this store's. For a
            // struct TAllocator, the JIT resolves these type tests when it compiles this method.
            var tempStoreFunctions = new NoTriggerStoreFunctions<TStoreFunctions>(storeFunctions);
            if (typeof(TAllocator) == typeof(ObjectAllocator<TStoreFunctions>))
                return CompactScanWithTemporaryStore<TInput, TOutput, TContext, TCompactionFunctions, NoTriggerStoreFunctions<TStoreFunctions>, ObjectAllocator<NoTriggerStoreFunctions<TStoreFunctions>>>(
                    cf, untilAddress, tempStoreFunctions, static (settings, functions) => new(settings, functions));
            if (typeof(TAllocator) == typeof(SpanByteAllocator<TStoreFunctions>))
                return CompactScanWithTemporaryStore<TInput, TOutput, TContext, TCompactionFunctions, NoTriggerStoreFunctions<TStoreFunctions>, SpanByteAllocator<NoTriggerStoreFunctions<TStoreFunctions>>>(
                    cf, untilAddress, tempStoreFunctions, static (settings, functions) => new(settings, functions));
            ThrowUnsupportedTemporaryStoreAllocator();
            return default;
        }

        /// <summary>
        /// Scan compaction of the next chunk, up to <paramref name="untilAddress"/>, with a temporary store of the given types; see
        /// <see cref="CompactScan{TInput, TOutput, TContext, TCompactionFunctions}"/>.
        /// </summary>
        /// <param name="cf">User provided compaction functions (see <see cref="ICompactionFunctions"/>).</param>
        /// <param name="untilAddress">Compact the log until this address.</param>
        /// <param name="tempStoreFunctions">The temporary store's functions, which call no record trigger.</param>
        /// <param name="tempAllocatorFactory">Creates the temporary store's allocator.</param>
        /// <returns>The address until which compaction was done.</returns>
        private long CompactScanWithTemporaryStore<TInput, TOutput, TContext, TCompactionFunctions, TTempStoreFunctions, TTempAllocator>(TCompactionFunctions cf,
                long untilAddress, TTempStoreFunctions tempStoreFunctions, Func<AllocatorSettings, TTempStoreFunctions, TTempAllocator> tempAllocatorFactory)
            where TCompactionFunctions : ICompactionFunctions
            where TTempStoreFunctions : IStoreFunctions
            where TTempAllocator : IAllocator<TTempStoreFunctions>
        {
            if (untilAddress > hlogBase.SafeReadOnlyAddress)
                throw new TsavoriteException("Can compact only until Log.SafeReadOnlyAddress");

            var originalUntilAddress = untilAddress;

            using var storeSession = NewSession<ITsavoriteScanIterator, TInput, TOutput, TContext, NoOpSessionFunctions<TInput, TOutput, TContext>>(new());
            storeSession.ctx.isCompactionSession = true;
            var storebContext = storeSession.BasicContext;

            var tempKVSettings = new KVSettings(baseDir: null, loggerFactory: loggerFactory)
            {
                IndexSize = KVSettings.SetIndexSizeFromCacheLines(IndexSize),
                LogDevice = new NullDevice(),
                ObjectLogDevice = new NullDevice()
            };
            if (scanCompactionTempLogMemorySize > 0)
            {
                tempKVSettings.LogMemorySize = scanCompactionTempLogMemorySize;
                tempKVSettings.PageSize = scanCompactionTempPageSize;
            }

            using (var tempKv = new TsavoriteKV<TTempStoreFunctions, TTempAllocator>(tempKVSettings, tempStoreFunctions, tempAllocatorFactory))
            using (var tempKvSession = tempKv.NewSession<ITsavoriteScanIterator, TInput, TOutput, TContext, NoOpSessionFunctions<TInput, TOutput, TContext>>(new()))
            {
                var tempKvStartAddress = tempKv.hlogBase.HeadAddress;
                var tempbContext = tempKvSession.BasicContext;
                using (var iter1 = Log.Scan(hlogBase.BeginAddress, untilAddress))
                {
                    while (iter1.GetNext())
                    {
                        if (iter1.Info.Tombstone || cf.IsDeleted(in iter1))
                            _ = tempbContext.Delete(iter1);
                        else
                        {
                            var iterLogRecord = iter1 as ISourceLogRecord;      // Can't use 'ref' on a 'using' variable
                            _ = tempbContext.Upsert(in iterLogRecord);
                        }
                    }
                    // Ensure address is at record boundary. The scan returns the last record that starts below untilAddress whole, even
                    // if it ends above it, so this can advance untilAddress past what the caller asked for.
                    untilAddress = originalUntilAddress = iter1.NextAddress;
                }

                // Scan until SafeReadOnlyAddress
                var scanUntil = hlogBase.SafeReadOnlyAddress;
                if (untilAddress < scanUntil)
                    ScanImmutableTailToRemoveFromTempKv(ref untilAddress, scanUntil, tempbContext);
                VerifyCompactionTempStoreKeptItsCopies(tempKv, tempKvStartAddress);

                var numPending = 0;
                using var iter3 = tempKv.Log.Scan(tempKv.Log.BeginAddress, tempKv.Log.TailAddress);
                while (iter3.GetNext())
                {
                    if (iter3.Info.Tombstone)
                        continue;

                    // Try to ensure we have checked all immutable records
                    scanUntil = hlogBase.SafeReadOnlyAddress;
                    if (untilAddress < scanUntil)
                        ScanImmutableTailToRemoveFromTempKv(ref untilAddress, scanUntil, tempbContext);

                    // If record is not the latest in tempKv's memory for this key, ignore it (will not be returned if deleted)
                    if (!tempbContext.ContainsKeyInMemory(iter3, out var tempKeyAddress).Found || iter3.CurrentAddress != tempKeyAddress)
                        continue;

                    // As long as there's no record of the same key whose address is >= untilAddress (scan boundary), we are safe to copy the old record
                    // to the tail. We don't know the actualAddress of the key in the main kv, but we it will not be below untilAddress.
                    // The copy's address is in tempKv, not this store, so pass none: it would otherwise be taken for an address in this store, both by the
                    // search for a newer record and by PostCopyToTail.
                    var iter3AsLogSource = iter3 as ISourceLogRecord;   // Can't use 'ref' on a 'using' variable
                    var status = storebContext.CompactionCopyToTail(in iter3AsLogSource, LogAddress.kInvalidAddress, untilAddress - 1);
                    if (status.IsPending)
                    {
                        if (++numPending > 256)
                        {
                            CompletePendingCompactionCopies(storeSession);
                            numPending = 0;
                        }
                    }
                    else
                        VerifyCompactionCopyStatus(status);
                }
                if (numPending > 0)
                    CompletePendingCompactionCopies(storeSession);

                // The copy loop's scans of the immutable tail add deletions to the temporary store, which can make it evict copies the loop has not reached.
                VerifyCompactionTempStoreKeptItsCopies(tempKv, tempKvStartAddress);
            }

            // Only reached when every record in the range was copied: a failed copy throws, leaving BeginAddress unchanged so no
            // original is dropped. The tail copies are then the live versions and the originals below them are stale, which is
            // exactly the state an ordinary update leaves the log in. A Log.Scan walks the log physically and so returns both
            // versions (Iterate() is the distinct-key API); consumers that need liveness filter on it, including a later
            // compaction, whose minAddress check finds the newer tail version and skips the stale original. Retrying is
            // therefore idempotent, and the partial work costs log space until a later compaction reclaims it.
            Log.ShiftBeginAddress(originalUntilAddress, false);
            return originalUntilAddress;
        }

        /// <summary>
        /// Delete from the temporary store the keys of the records in [<paramref name="untilAddress"/>, <paramref name="scanUntil"/>) of this
        /// store's log: a newer record of such a key lies outside the compacted range, so the copy of its older record must not be copied back.
        /// </summary>
        /// <param name="untilAddress">The address from which to scan; on return, the end of the last record scanned.</param>
        /// <param name="scanUntil">The address to which to scan.</param>
        /// <param name="tempbContext">The temporary store's context.</param>
        private void ScanImmutableTailToRemoveFromTempKv<TInput, TOutput, TContext, TFunctions, TTempStoreFunctions, TTempAllocator>(ref long untilAddress, long scanUntil,
                BasicContext<ITsavoriteScanIterator, TInput, TOutput, TContext, TFunctions, TTempStoreFunctions, TTempAllocator, BasicSessionLocker<TTempStoreFunctions, TTempAllocator>> tempbContext)
            where TFunctions : ISessionFunctions<TInput, TOutput, TContext>
            where TTempStoreFunctions : IStoreFunctions
            where TTempAllocator : IAllocator<TTempStoreFunctions>
        {
            using var iter = Log.Scan(untilAddress, scanUntil);
            while (iter.GetNext())
            {
                _ = tempbContext.Delete(iter, default);
                untilAddress = iter.NextAddress;
            }
        }
    }
}