// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using Garnet.common;
using Garnet.server.BfTreeInterop;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Locking methods for RangeIndex operations.
    ///
    /// <para>Locking protocol:</para>
    /// <list type="bullet">
    /// <item><b>Shared locks</b> are acquired for data operations (RI.SET, RI.GET, RI.DEL field)
    /// via <see cref="ReadRangeIndex"/>. Multiple sessions can operate on the same BfTree
    /// concurrently — the native BfTree is internally thread-safe for point operations.</item>
    /// <item><b>Exclusive locks</b> are acquired for lifecycle operations: DEL, expiration and eviction
    /// (<see cref="DisposeTreeUnderLock"/>), lazy restore (<see cref="RestoreTree"/>), pre-staging
    /// (<see cref="PreStageAndRegisterPending"/>) and the migration snapshot (<see cref="SnapshotForMigration"/>).
    /// These prevent concurrent data operations from accessing a BfTree that is being
    /// freed, snapshotted, or restored.</item>
    /// <item><b>No RangeIndex lock is held across a store call.</b> Delete, expiration and eviction triggers, and a
    /// cold RIPROMOTE, take a key's exclusive lock while they hold the key's bucket latch or the store epoch. A store
    /// call can wait for that latch, wait for a page close whose eviction trigger takes the lock, or run that trigger
    /// itself on the calling thread, so holding the lock across one can hang the whole store: the blocked thread keeps
    /// the store epoch, so no flush or page close can finish. Code that needs a stub and the lock reads the stub first,
    /// then takes the lock and checks <see cref="treeRemovals"/> to confirm that the stub is still current.</item>
    /// </list>
    ///
    /// <para>Locks are striped by key hash via <see cref="ReadOptimizedLock"/> for scalability.</para>
    /// </summary>
    public sealed partial class RangeIndexManager
    {
        /// <summary>
        /// RAII holder for a shared lock on a RangeIndex key.
        /// Disposing releases the shared lock.
        /// </summary>
        internal readonly ref struct ReadRangeIndexLock : IDisposable
        {
            private readonly ref readonly ReadOptimizedLock lockRef;
            private readonly ReadOptimizedLock.LockToken lockToken;

            internal ReadRangeIndexLock(ref readonly ReadOptimizedLock lockRef, ReadOptimizedLock.LockToken lockToken)
            {
                this.lockToken = lockToken;
                this.lockRef = ref lockRef;
            }

            /// <inheritdoc/>
            public void Dispose()
            {
                if (Unsafe.IsNullRef(in lockRef))
                    return;

                lockRef.ReleaseLock(lockToken);
            }
        }

        /// <summary>
        /// RAII holder for an exclusive lock on a RangeIndex key.
        /// Disposing releases the exclusive lock.
        /// </summary>
        internal readonly ref struct ExclusiveRangeIndexLock : IDisposable
        {
            private readonly ref readonly ReadOptimizedLock lockRef;
            private readonly ReadOptimizedLock.LockToken lockToken;

            internal ExclusiveRangeIndexLock(ref readonly ReadOptimizedLock lockRef, ReadOptimizedLock.LockToken lockToken)
            {
                this.lockToken = lockToken;
                this.lockRef = ref lockRef;
            }

            /// <inheritdoc/>
            public void Dispose()
            {
                if (Unsafe.IsNullRef(in lockRef))
                    return;

                lockRef.ReleaseLock(lockToken);
            }
        }

        private readonly ReadOptimizedLock rangeIndexLocks;

        /// <summary>
        /// Read the RangeIndex stub, then take the key's shared lock and return holding it.
        /// Used by RI.SET, RI.GET, RI.DEL (field-level operations).
        /// Returns an RAII lock holder; caller operates on the BfTree while the lock is held.
        /// </summary>
        /// <remarks>
        /// <para>The store Read runs with no RangeIndex lock held, and the shared lock is taken after it returns: a RangeIndex lock must not be
        /// held across a store call (see the class remarks). In the window between the two, the key can be deleted or its record evicted, which
        /// removes its tree from <see cref="liveIndexes"/> and queues the tree's disposal, so the key's <see cref="treeRemovals"/> slot is
        /// sampled before the Read and checked under the lock. If it changed, the stub is read again; otherwise the tree the stub references is
        /// still live, and the shared lock keeps it from being removed until the caller releases it.</para>
        /// This method handles several edge cases transparently:
        /// <list type="bullet">
        /// <item><b>Checkpoint in progress</b>: If the tree is being snapshotted, waits for snapshot
        /// completion, and retries.</item>
        /// <item><b>Flushed stub</b>: If the stub has been flushed to the read-only region
        /// (IsFlushed set), promotes the stub to the tail via RMW and retries.</item>
        /// <item><b>Null TreeHandle</b>: If the tree was evicted to disk (TreeHandle == 0),
        /// triggers lazy restore from the flush/checkpoint snapshot file and retries.</item>
        /// </list>
        /// </remarks>
        /// <param name="session">The storage session for store reads.</param>
        /// <param name="key">The pinned Garnet key.</param>
        /// <param name="input">The StringInput for the read operation (used for WRONGTYPE checks).</param>
        /// <param name="indexSpan">Caller-provided span to receive the stub bytes (must be ≥ <see cref="IndexSizeBytes"/>).</param>
        /// <param name="status">On return, the read status (OK, NOTFOUND, or WRONGTYPE).</param>
        /// <returns>An RAII lock holder. Dispose to release the shared lock.</returns>
        internal ReadRangeIndexLock ReadRangeIndex(
            StorageSession session,
            PinnedSpanByte key,
            ref StringInput input,
            scoped Span<byte> indexSpan,
            out GarnetStatus status)
        {
            Debug.Assert(indexSpan.Length >= IndexSizeBytes, "Insufficient space for index");

            var keyHash = session.stringBasicContext.GetKeyHash((FixedSpanByteKey)key);
            ref var keyTreeRemovals = ref TreeRemovalsRef(keyHash);

        Retry:
            BeforeStubReadTestHook();   // Test only; compiled out of Release builds.
            var treeRemovalsBeforeRead = Volatile.Read(ref keyTreeRemovals);

            var output = StringOutput.FromPinnedSpan(indexSpan);
            var readRes = session.Read_RangeIndex(key.ReadOnlySpan, ref input, ref output, ref session.stringBasicContext);
            if (readRes != GarnetStatus.OK)
            {
                status = readRes;
                return default;
            }

            var outputSpan = output.SpanByteAndMemory.IsSpanByte
                ? output.SpanByteAndMemory.SpanByte.ReadOnlySpan
                : output.SpanByteAndMemory.MemorySpan;

            if (outputSpan.Length != IndexSizeBytes)
                throw new GarnetException($"Unexpected stub size {outputSpan.Length} for RangeIndex read, expected {IndexSizeBytes}");

            ref readonly var stub = ref ReadIndex(outputSpan);

            // Per-tree checkpoint barrier: one volatile read on hot path (no checkpoint = skipped).
            if (checkpointInProgress && WaitForTreeCheckpoint(key.ReadOnlySpan))
                goto Retry;

            if (stub.IsFlushed)
            {
                PromoteToTail(session, key);
                goto Retry;
            }

            if (stub.TreeHandle == nint.Zero)
            {
                // Restore under exclusive lock to prevent concurrent restores.
                // Pre-staging of data.bftree always happened earlier (PostCopyToTail-cold,
                // RIPROMOTE PostCopyUpdater-cold, or OnRecoverySnapshotRead) so RestoreTree
                // just opens data.bftree directly.
                if (!RestoreTree(session, key, keyHash, (StorageBackendType)stub.StorageBackend, treeRemovalsBeforeRead))
                {
                    status = GarnetStatus.NOTFOUND;
                    return default;
                }
                goto Retry;
            }

            BeforeSharedLockTestHook();     // Test only; compiled out of Release builds.
            rangeIndexLocks.AcquireSharedLock(keyHash, out var sharedLockToken);
            if (Volatile.Read(ref keyTreeRemovals) != treeRemovalsBeforeRead)
            {
                // A tree in this key's slot was removed after the Read, perhaps this key's own by a DEL or an eviction: read the stub again.
                rangeIndexLocks.ReleaseLock(sharedLockToken);
                goto Retry;
            }

            status = GarnetStatus.OK;
            return new(in rangeIndexLocks, sharedLockToken);
        }

        /// <summary>Test only, compiled out of Release builds: invokes <c>testBeforeStubRead</c>.</summary>
        [Conditional("DEBUG")]
        private void BeforeStubReadTestHook()
        {
#if DEBUG
            testBeforeStubRead?.Invoke();
#endif
        }

        /// <summary>Test only, compiled out of Release builds: invokes <c>testBeforeSharedLock</c>.</summary>
        [Conditional("DEBUG")]
        private void BeforeSharedLockTestHook()
        {
#if DEBUG
            testBeforeSharedLock?.Invoke();
#endif
        }

#if DEBUG
        /// <summary>Test only, DEBUG builds only: if set, <see cref="ReadRangeIndex"/> invokes it at the start of each attempt, before it reads
        /// the stub, holding no RangeIndex lock.</summary>
        internal Action testBeforeStubRead;

        /// <summary>Test only, DEBUG builds only: if set, <see cref="ReadRangeIndex"/> invokes it after it has read a stub that references a
        /// live tree, before it takes the key's shared lock.</summary>
        internal Action testBeforeSharedLock;
#endif

        /// <summary>
        /// Acquire an exclusive lock for the given key hash.
        /// Used by <c>TryDeleteRangeIndex</c> to prevent concurrent data operations
        /// while a BfTree is being freed.
        /// </summary>
        /// <param name="keyHash">The key hash for lock striping.</param>
        /// <returns>An RAII lock holder. Dispose to release the exclusive lock.</returns>
        internal ExclusiveRangeIndexLock AcquireExclusiveForDelete(long keyHash)
        {
            rangeIndexLocks.AcquireExclusiveLock(keyHash, out var exclusiveLockToken);
            return new(in rangeIndexLocks, exclusiveLockToken);
        }

        /// <summary>
        /// Issue an RMW with RIPROMOTE to copy the stub from read-only to the mutable region.
        /// CopyUpdater copies the stub bytes and clears the flushed flag.
        /// Multiple threads may race here — only one wins the CAS; others see the new record.
        /// </summary>
        private static void PromoteToTail(StorageSession session, PinnedSpanByte key)
        {
            session.PromoteRangeIndexToTail(key);
        }

        /// <summary>
        /// Cold path: checks if this key's tree (activated or pending) is currently being snapshotted
        /// for a checkpoint. If so, spin-waits for the snapshot to complete,
        /// and signals the caller to retry the entire read operation.
        ///
        /// <para>Lookup is by <see cref="KeyId"/> (XxHash128 → Guid) so it works uniformly for activated
        /// (TreeHandle != 0) and pending (TreeHandle == 0) entries. Hot-path Guid derivation is gated
        /// by the <see cref="checkpointInProgress"/> short-circuit so steady-state cost is one volatile
        /// bool read.</para>
        /// </summary>
        /// <param name="key">The raw key bytes.</param>
        /// <returns><c>true</c> if caller should retry the read; <c>false</c> if no wait was needed.</returns>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool WaitForTreeCheckpoint(ReadOnlySpan<byte> key)
        {
            var keyId = KeyId(key);
            if (!liveIndexes.TryGetValue(keyId, out var treeEntry)
                || Volatile.Read(ref treeEntry.SnapshotPending) == 0)
                return false;

            while (Volatile.Read(ref treeEntry.SnapshotPending) != 0)
                Thread.Yield();
            return true;
        }

        /// <summary>
        /// Restore a BfTree from its pre-staged CPR snapshot (<c>data.bftree</c>) and publish
        /// the resulting native pointer into the stub via a RIRESTORE RMW.
        /// </summary>
        /// <remarks>
        /// <para><b>Split design</b> (essential for deadlock safety): the caller read the stub, which had TreeHandle == 0, holding no
        /// RangeIndex lock, and the per-key X-lock is held ONLY for the recovery + register step, then RELEASED before issuing the RMW.
        /// No RangeIndex lock may be held across a store call (see the class remarks): the call could run an eviction or flush trigger on this
        /// thread, which takes this key's lock and would self-deadlock with the X-lock we hold, or wait for a bucket latch held by a DEL that
        /// waits for this lock.</para>
        ///
        /// <para>Under the X-lock, an unchanged <see cref="treeRemovals"/> slot confirms what the caller's Read showed: no DEL, expiration or
        /// eviction has removed an entry of the key since, so the key still exists, and its only possible live tree is one another restorer
        /// has registered, which is then reused and published again. If the slot changed, the caller reads the stub again instead, so that a
        /// tree is never restored and registered for a key that was deleted after the caller's Read.</para>
        ///
        /// <para>Race between releasing X and issuing RIRESTORE RMW: a concurrent DEL could
        /// fire, taking the X-lock, removing our entry from <see cref="liveIndexes"/>, and
        /// queuing the bfTree for deferred disposal via <c>storeEpoch.BumpCurrentEpochWithoutRefresh</c>. The
        /// DEL holds the key's bucket latch from before that removal until its tombstone is in place, so the RMW either:
        /// <list type="bullet">
        /// <item>Ran before the DEL — our nativePtr is in the stub bytes; a reader that read
        /// it before the DEL's removal sees that removal through its <see cref="treeRemovals"/> check and
        /// reads the stub again, finding the tombstone.</item>
        /// <item>Runs after it, and returns NOTFOUND on the tombstoned key (RIRESTORE.NeedInitialUpdate=false).
        /// Caller treats this as "key was deleted concurrently" → no re-restore loop.</item>
        /// </list></para>
        ///
        /// <para>Pre-staging of <c>data.bftree</c> always happened earlier:
        /// <list type="bullet">
        /// <item><c>PostCopyToTail</c>-cold (compaction/CopyReadsToTail with disk source).</item>
        /// <item>RIPROMOTE <c>PostCopyUpdater</c>-cold (post-eviction or post-recovery first promote).</item>
        /// <item><c>OnRecoverySnapshotRead</c> (above-FUA-at-checkpoint stubs DURING recovery, since
        /// the checkpoint snapshot file may be deleted post-recovery).</item>
        /// </list></para>
        /// </remarks>
        /// <param name="session">The storage session for the RIRESTORE RMW.</param>
        /// <param name="key">The pinned Garnet key.</param>
        /// <param name="keyHash">The key's hash, for the lock and the <see cref="treeRemovals"/> slot.</param>
        /// <param name="storageBackend">The storage backend recorded in the stub the caller read.</param>
        /// <param name="treeRemovalsBeforeRead">The key's <see cref="treeRemovals"/> slot, sampled before the caller read the stub.</param>
        /// <returns><c>false</c> if the tree cannot be restored; otherwise <c>true</c>, and the caller reads the stub again.</returns>
        private bool RestoreTree(
            StorageSession session,
            PinnedSpanByte key,
            long keyHash,
            StorageBackendType storageBackend,
            long treeRemovalsBeforeRead)
        {
            nint nativePtr;
            rangeIndexLocks.AcquireExclusiveLock(keyHash, out var exclusiveLockToken);
            try
            {
                if (Volatile.Read(ref TreeRemovalsRef(keyHash)) != treeRemovalsBeforeRead)
                    return true;

                var keySpan = key.ReadOnlySpan;
                var keyId = KeyId(keySpan);

                // Race-resolved path: another restorer may already have a live tree for this key, whether or not it has
                // published it to the stub yet. Reuse it instead of opening another.
                if (liveIndexes.TryGetValue(keyId, out var existing) && existing?.Tree != null)
                {
                    nativePtr = existing.Tree.NativePtr;
                }
                else
                {
                    var hashPrefix = HashKeyToPrefix(keySpan);
                    var workingPath = LogDataPath(hashPrefix);

                    if (!File.Exists(workingPath))
                    {
                        // Should not happen in normal flow — pre-staging guarantees data.bftree
                        // exists for any stub above FUA whose TreeHandle is 0. Assert in Debug;
                        // LogWarning + return false in Release so the affected key surfaces
                        // NOTFOUND rather than crashing the process.
                        Debug.Assert(false, $"RestoreTree: data.bftree missing for {hashPrefix} — pre-stage invariant violated");
                        logger?.LogWarning("RestoreTree: data.bftree missing for {Hash} — pre-stage invariant violated", hashPrefix);
                        return false;
                    }

                    var bfTree = BfTreeService.RecoverFromCprSnapshot(
                        workingPath,
                        enableSnapshots: true,
                        storageBackend);

                    RegisterIndex(bfTree, keyHash, keySpan);

                    // Re-look-up to use the WINNER's pointer (handles concurrent restorer race).
                    if (!liveIndexes.TryGetValue(keyId, out var winner) || winner?.Tree == null)
                    {
                        // We disposed our duplicate via RegisterIndex's loser-disposal path AND
                        // someone removed the winner before we observed it — extremely rare race
                        // (concurrent DEL between RegisterIndex and TryGetValue). Bail out; the
                        // next reader will retry.
                        return false;
                    }
                    nativePtr = winner.Tree.NativePtr;
                }
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Failed to restore BfTree from data.bftree");
                return false;
            }
            finally
            {
                rangeIndexLocks.ReleaseLock(exclusiveLockToken);
            }

            // RIRESTORE RMW WITHOUT the X-lock: no RangeIndex lock may be held across a store call (see the class remarks).
            // RIRESTORE.NeedInitialUpdate=false → if the key was concurrently DEL'd (tombstone),
            // the RMW returns NOTFOUND and the caller does not loop.
            try
            {
                session.RestoreRangeIndexStub(key, nativePtr);
                return true;
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "RestoreRangeIndexStub RMW failed");
                return false;
            }
        }
    }
}