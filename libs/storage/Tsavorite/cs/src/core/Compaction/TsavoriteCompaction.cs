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
        /// which is the returned address.</para>
        /// <para>Compaction copies may use the space below <see cref="AllocationLimitAddress"/> that appends by user operations may not. To keep its
        /// copies within that space, compaction may run in chunks, shifting BeginAddress after each; see <see cref="GetCompactionChunkEnd"/>.</para>
        /// </remarks>
        /// <param name="cf">User provided compaction functions (see <see cref="ICompactionFunctions"/>).</param>
        /// <param name="untilAddress">Compact log until this address</param>
        /// <param name="compactionType">Compaction type (whether we lookup records or scan log for liveness checking)</param>
        /// <returns>Address until which compaction was done</returns>
        internal long Compact<TInput, TOutput, TContext, TCompactionFunctions>(TCompactionFunctions cf, long untilAddress, CompactionType compactionType)
            where TCompactionFunctions : ICompactionFunctions
        {
            if (compactionType is not CompactionType.Scan and not CompactionType.Lookup)
                throw new TsavoriteException("Invalid compaction type");

            while (true)
            {
                var chunkUntilAddress = GetCompactionChunkEnd(untilAddress, compactionType);
                var compactedUntilAddress = compactionType == CompactionType.Scan
                    ? CompactScan<TInput, TOutput, TContext, TCompactionFunctions>(cf, chunkUntilAddress)
                    : CompactLookup<TInput, TOutput, TContext, TCompactionFunctions>(cf, chunkUntilAddress);
                if (chunkUntilAddress >= untilAddress || compactedUntilAddress >= untilAddress)
                    return compactedUntilAddress;
            }
        }

        /// <summary>
        /// The end of the next compaction chunk, which starts at BeginAddress.
        /// </summary>
        /// <remarks>
        /// <para>Appends by user operations stop at the write limit and tombstones at the delete limit, so the space from the delete limit, or from the
        /// tail if it is higher, to the allocation limit is left for compaction copies. A copy may take more space than its source record, because a
        /// record never spans pages, so a chunk is at most half of that space. When that space is low and BeginAddress is above the index floor, an index
        /// cleanup first raises the limits. A chunk is at least two pages, so compaction always progresses where a chunk holds no live record.</para>
        /// <para>A Lookup compaction always runs in such chunks, each of which costs little more than its scan. A Scan compaction rescans the log above
        /// each chunk, so it runs in one pass while all of its copies fit below the write limit less the reserve.</para>
        /// </remarks>
        private long GetCompactionChunkEnd(long untilAddress, CompactionType compactionType)
        {
            var beginAddress = hlogBase.BeginAddress;
            var remaining = untilAddress - beginAddress;
            if (remaining <= 0)
                return untilAddress;

            if (compactionType == CompactionType.Scan && hlogBase.GetTailAddress() + 2 * remaining <= WriteLimitAddress - compactionReserve)
                return untilAddress;

            var minimumChunk = 2 * hlogBase.GetPageSize();
            var room = GetCompactionCopyRoom();
            if (room < 2 * minimumChunk && beginAddress > IndexFloor && !epoch.ThisInstanceProtected())
            {
                _ = RunIndexCleanupAsync().GetAwaiter().GetResult();
                beginAddress = hlogBase.BeginAddress;
                remaining = untilAddress - beginAddress;
                room = GetCompactionCopyRoom();
            }

            var chunk = Math.Max(room / 2, minimumChunk);
            return remaining <= chunk ? untilAddress : beginAddress + chunk;
        }

        /// <summary>The space below the allocation limit that neither appends by user operations nor tombstones can take from compaction copies.</summary>
        private long GetCompactionCopyRoom()
            => AllocationLimitAddress - Math.Max(hlogBase.GetTailAddress(), DeleteLimitAddress);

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

                    // Ensure address is at record boundary. The scan returns the last record that starts below untilAddress whole, even
                    // if it ends above it, so this can advance untilAddress past what the caller asked for.
                    untilAddress = iter1.NextAddress;
                }
                if (numPending > 0)
                    CompletePendingCompactionCopies(storeSession);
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

        private long CompactScan<TInput, TOutput, TContext, TCompactionFunctions>(TCompactionFunctions cf, long untilAddress)
            where TCompactionFunctions : ICompactionFunctions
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

            using (var tempKv = new TsavoriteKV<TStoreFunctions, TAllocator>(tempKVSettings, storeFunctions, allocatorFactory))
            using (var tempKvSession = tempKv.NewSession<ITsavoriteScanIterator, TInput, TOutput, TContext, NoOpSessionFunctions<TInput, TOutput, TContext>>(new()))
            {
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
                    var iter3AsLogSource = iter3 as ISourceLogRecord;   // Can't use 'ref' on a 'using' variable
                    var status = storebContext.CompactionCopyToTail(in iter3AsLogSource, iter3.CurrentAddress, untilAddress - 1);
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

        private void ScanImmutableTailToRemoveFromTempKv<TInput, TOutput, TContext, TFunctions>(ref long untilAddress, long scanUntil,
                BasicContext<ITsavoriteScanIterator, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator, BasicSessionLocker<TStoreFunctions, TAllocator>> tempbContext)
            where TFunctions : ISessionFunctions<TInput, TOutput, TContext>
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