// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Entry for a key to lock and unlock in transactions
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = 9)]
    struct TxnKeyEntry : ITransactionalKey
    {
        [FieldOffset(0)]
        internal long keyHash;

        [FieldOffset(8)]
        internal LockType lockType;

        #region ITransactionalKey
        /// <inheritdoc/>
        public readonly long KeyHash => keyHash;

        /// <inheritdoc/>
        public readonly LockType LockType => lockType;
        #endregion ITransactionalKey

        /// <inheritdoc />
        public override readonly string ToString()
        {
            // The debugger often can't call the Globalization NegativeSign property so ToString() would just display the class name
            var keyHashSign = keyHash < 0 ? "-" : string.Empty;
            var absKeyHash = keyHash >= 0 ? keyHash : -keyHash;
            return $"{keyHashSign}{absKeyHash}:{(lockType == LockType.None ? "-" : (lockType == LockType.Shared ? "s" : "x"))}";
        }
    }

    internal sealed class TxnKeyEntries
    {
        // Basic keys
        int keyCount;
        TxnKeyEntry[] keys;

        bool unifiedStoreKeyLocked;

        readonly TxnKeyComparison comparison;

        public int phase;

        internal TxnKeyEntries(int initialCount,
                TransactionalContext<FixedSpanByteKey, UnifiedInput, UnifiedOutput, long, UnifiedSessionFunctions, StoreFunctions, StoreAllocator> unifiedTransactionalContext)
        {
            // Not pinned: every use is through AsSpan, indexing or Array.Copy, and no caller takes a
            // stable address into this array. The growth path below has always allocated unpinned, so
            // pinning here only applied until the first resize while adding pinned-heap pressure.
            keys = new TxnKeyEntry[initialCount];
            // We sort a single array for speed, and the sessions use the same sorting logic,
            comparison = new(unifiedTransactionalContext);
        }

        public bool IsReadOnly
        {
            get
            {
                var readOnly = true;
                for (var i = 0; i < keyCount; i++)
                {
                    if (keys[i].lockType == LockType.Exclusive)
                    {
                        readOnly = false;
                        break;
                    }
                }
                return readOnly;
            }
        }

        /// <summary>Number of keys registered for locking in this transaction.</summary>
        internal int Count => keyCount;

        /// <summary>
        /// Hash of the key at <paramref name="index"/>. This is the Garnet key hash (equal to <c>GarnetLog.HASH</c> of the
        /// key bytes), so it can be used directly for AOF sublog routing.
        /// </summary>
        internal long GetKeyHash(int index) => keys[index].keyHash;

        public void AddKey(PinnedSpanByte keyArgSlice, LockType type)
        {
            var keyHash = comparison.UnifiedTransactionalContext.GetKeyHash((FixedSpanByteKey)keyArgSlice);

            // Grow the buffer if needed
            if (keyCount >= keys.Length)
            {
                var oldKeys = keys;
                keys = new TxnKeyEntry[keys.Length * 2];
                Array.Copy(oldKeys, keys, oldKeys.Length);
            }

            // Populate the new key slot.
            keys[keyCount].keyHash = keyHash;
            keys[keyCount].lockType = type;
            ++keyCount;
        }

        #region Lock-as-you-go support (dynamic procedures)

        /// <summary>Lock type of the entry at <paramref name="index"/>.</summary>
        internal LockType GetLockType(int index) => keys[index].lockType;

        /// <summary>Hash of <paramref name="key"/>, as used for locking.</summary>
        internal long GetKeyHash(PinnedSpanByte key) => comparison.UnifiedTransactionalContext.GetKeyHash((FixedSpanByteKey)key);

        /// <summary>
        /// Lock-table bucket that <paramref name="keyHash"/> maps to. Stable only while a transaction version is held.
        /// </summary>
        internal long GetBucketIndex(long keyHash) => comparison.UnifiedTransactionalContext.GetBucketIndex(keyHash);

        /// <summary>
        /// Add a key to the batch by its hash (used when the key bytes are no longer available, e.g. keys learned by an
        /// earlier attempt of a dynamic procedure, or a replayed lock set).
        /// </summary>
        internal void AddKeyHash(long keyHash, LockType type)
        {
            EnsureCapacity(keyCount + 1);
            keys[keyCount].keyHash = keyHash;
            keys[keyCount].lockType = type;
            ++keyCount;
        }

        /// <summary>
        /// Make room for <paramref name="capacity"/> entries. Called before a lock-as-you-go acquisition so that
        /// recording a latch that was just taken cannot fail.
        /// </summary>
        internal void EnsureCapacity(int capacity)
        {
            if (capacity <= keys.Length)
                return;
            var newLength = keys.Length;
            while (newLength < capacity)
                newLength *= 2;
            var oldKeys = keys;
            keys = new TxnKeyEntry[newLength];
            Array.Copy(oldKeys, keys, keyCount);
        }

        /// <summary>
        /// Try to latch a single bucket that this transaction does not hold yet, waiting at most <paramref name="timeout"/>,
        /// and on success append it as an already-locked entry so that <see cref="UnlockAllKeys"/> releases it.
        /// </summary>
        /// <remarks>
        /// The caller guarantees (through its ledger) that no entry of this transaction maps to the same bucket, so the
        /// appended entry forms a bucket run of its own and the run-based unlock releases it exactly once.
        /// </remarks>
        /// <returns>The index of the appended entry, or -1 if the latch was not acquired within the timeout.</returns>
        internal int TryLockAndAddKey(long keyHash, LockType type, TimeSpan timeout)
        {
            EnsureCapacity(keyCount + 1);

            // Stage the entry in the slot it will occupy; it is not counted until the latch is held.
            keys[keyCount].keyHash = keyHash;
            keys[keyCount].lockType = type;
            if (!comparison.UnifiedTransactionalContext.TryLock<TxnKeyEntry>(keys.AsSpan().Slice(keyCount, 1), timeout))
                return -1;

            unifiedStoreKeyLocked = true;
            return keyCount++;
        }

        /// <summary>
        /// Try to promote the shared latch recorded by the entry at <paramref name="index"/> to exclusive, waiting at most
        /// <paramref name="timeout"/>. On success the entry's lock type becomes exclusive, so the unlock releases it as such.
        /// </summary>
        internal bool TryPromoteKey(int index, TimeSpan timeout)
        {
            Debug.Assert(keys[index].lockType == LockType.Shared);
            if (!comparison.UnifiedTransactionalContext.TryPromoteLock(keys[index], timeout))
                return false;
            keys[index].lockType = LockType.Exclusive;
            return true;
        }

        #endregion

        internal void LockAllKeys()
        {
            phase = 1;

            // Note: We've moved Sort inside the transaction because we must have a stable Tsavorite hash table (not in GROW phase)
            // during sorting as well as during locking itself. This should not be a significant impact on performance.

            // This does not call Tsavorite's SortKeyHashes because we need to consider isObject as well.
            MemoryExtensions.Sort(keys.AsSpan().Slice(0, keyCount), comparison.comparisonDelegate);

            // Issue unified store locks
            if (keyCount > 0)
            {
                comparison.UnifiedTransactionalContext.Lock<TxnKeyEntry>(keys.AsSpan().Slice(0, keyCount));
                unifiedStoreKeyLocked = true;
            }

            phase = 0;
        }

        internal bool TryLockAllKeys(TimeSpan lock_timeout)
        {
            phase = 1;

            // Note: We've moved Sort inside the transaction because we must have a stable Tsavorite hash table (not in GROW phase)
            // during sorting as well as during locking itself. This should not be a significant impact on performance.

            // This does not call Tsavorite's SortKeyHashes because we need to consider isObject as well.
            MemoryExtensions.Sort(keys.AsSpan().Slice(0, keyCount), comparison.comparisonDelegate);

            // Issue unified store locks
            // TryLock will unlock automatically in case of partial failure
            if (keyCount > 0)
            {
                unifiedStoreKeyLocked = comparison.UnifiedTransactionalContext.TryLock<TxnKeyEntry>(keys.AsSpan().Slice(0, keyCount), lock_timeout);
                if (!unifiedStoreKeyLocked)
                {
                    phase = 0;
                    return false;
                }
            }

            phase = 0;
            return true;
        }

        internal void UnlockAllKeys()
        {
            phase = 2;
            if (unifiedStoreKeyLocked && keyCount > 0)
                comparison.UnifiedTransactionalContext.Unlock<TxnKeyEntry>(keys.AsSpan().Slice(0, keyCount));
            keyCount = 0;
            unifiedStoreKeyLocked = false;
            phase = 0;
        }

        internal string GetLockset()
        {
            StringBuilder sb = new();

            var delimiter = string.Empty;
            for (int ii = 0; ii < keyCount; ii++)
            {
                ref var entry = ref keys[ii];
                _ = sb.Append(delimiter);
                _ = sb.Append(entry.ToString());
            }

            if (sb.Length > 0)
                _ = sb.Append($" (phase: {(phase == 0 ? "none" : (phase == 1 ? "lock" : "unlock"))}))");
            return sb.ToString();
        }
    }
}