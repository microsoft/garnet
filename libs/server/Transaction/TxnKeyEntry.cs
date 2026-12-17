// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Numerics;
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

            TxnKeyEntry key = new() { keyHash = keyHash, lockType = type };

            AddKeys(key);
        }

        internal void AddKeys(params ReadOnlySpan<TxnKeyEntry> toAdd)
        {
            var neededLength = keyCount + toAdd.Length;

            // Grow the buffer if needed
            if (neededLength >= keys.Length)
            {
                var oldKeys = keys;
                keys = new TxnKeyEntry[(int)BitOperations.RoundUpToPowerOf2((uint)neededLength)];
                Array.Copy(oldKeys, keys, oldKeys.Length);
            }

            // Populate the new key slots
            toAdd.CopyTo(keys.AsSpan()[keyCount..]);
            keyCount += toAdd.Length;
        }

        /// <summary>
        /// Request exclusive locks for all keys added so far.
        /// </summary>
        internal void MakeExclusive()
        {
            for (var i = 0; i < keyCount; i++)
                keys[i].lockType = LockType.Exclusive;
        }

        /// <summary>
        /// Whether <see cref="LockAllKeys"/> took an exclusive lock that covers the given key.
        /// </summary>
        internal bool IsLockedExclusive(PinnedSpanByte key)
        {
            TxnKeyEntry entry = new()
            {
                keyHash = comparison.UnifiedTransactionalContext.GetKeyHash((FixedSpanByteKey)key),
                lockType = LockType.Exclusive
            };

            // Locking sorted the keys by bucket, and entries of the same bucket and lock type compare as equal
            return unifiedStoreKeyLocked && MemoryExtensions.BinarySearch(keys.AsSpan(0, keyCount), entry, comparison) >= 0;
        }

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

        internal void LockEntireKeyspace()
        {
            phase = 1;

            comparison.UnifiedTransactionalContext.LockEntireKeyspace();
            unifiedStoreKeyLocked = true;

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

        internal bool TryLockEntireKeyspace(TimeSpan lock_timeout)
        {
            phase = 1;

            unifiedStoreKeyLocked = comparison.UnifiedTransactionalContext.TryLockEntireKeyspace(lock_timeout, cancellationToken: default);
            if (!unifiedStoreKeyLocked)
            {
                phase = 0;
                return false;
            }

            phase = 0;
            return true;
        }

        internal void UnlockAllTransactionKeys()
        {
            phase = 2;
            if (unifiedStoreKeyLocked && keyCount > 0)
                comparison.UnifiedTransactionalContext.Unlock<TxnKeyEntry>(keys.AsSpan().Slice(0, keyCount));
            keyCount = 0;
            unifiedStoreKeyLocked = false;
            phase = 0;
        }

        internal void UnlockEntireKeyspace()
        {
            phase = 2;
            if (unifiedStoreKeyLocked)
            {
                comparison.UnifiedTransactionalContext.UnlockEntireKeyspace();
            }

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