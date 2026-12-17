// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    sealed partial class TransactionManager
    {
        /// <summary>
        /// Requires that all hash buckets get locked
        /// </summary>
        public void LockEntireKeyspace()
        {
            lockEntireKeyspace = true;
        }

        /// <summary>
        /// Indicates that the transaction runs a script, which can use any store and write to any key the transaction locks.
        /// </summary>
        internal void PrepareForScript()
        {
            AddTransactionStoreTypes(TransactionStoreTypes.Main | TransactionStoreTypes.Object | TransactionStoreTypes.Unified);
            lockKeysExclusively = true;
        }

        /// <summary>
        /// Whether this transaction locks every key
        /// </summary>
        internal bool HoldsAllLocks => lockEntireKeyspace;

        /// <summary>
        /// Whether this transaction locks at least one key
        /// </summary>
        internal bool HoldsAnyLock => lockEntireKeyspace || keyEntries.Count > 0;

        /// <summary>
        /// Whether this transaction, which must be running a script, holds the lock that covers <paramref name="key"/>.
        /// 
        /// Keys in the same hash bucket share a lock, so this can be true for a key the transaction did not ask to lock.
        /// </summary>
        internal bool HoldsLock(PinnedSpanByte key)
        {
            Debug.Assert(state == TxnState.Running && lockKeysExclusively);
            return lockEntireKeyspace || keyEntries.IsLockedExclusive(key);
        }

        /// <summary>
        /// Whether EXEC verified that this node serves <paramref name="key"/>.
        /// </summary>
        internal bool IsSlotVerified(PinnedSpanByte key, bool readOnly)
        {
            if (!clusterEnabled)
                return true;

            if (!readOnly && !slotsVerifiedForWrites)
                return false;

            for (var i = 0; i < txnKeysParseState.Count; i++)
            {
                if (txnKeysParseState.GetArgSliceByRef(i).ReadOnlySpan.SequenceEqual(key.ReadOnlySpan))
                    return true;
            }
            return false;
        }

        /// <summary>
        /// Save key entry
        /// </summary>
        /// <param name="key"></param>
        /// <param name="type"></param>
        public void SaveKeyEntryToLock(PinnedSpanByte key, LockType type)
        {
            // Indicate whether transaction has to perform a write operation (used to skip writing to AOF otherwise)
            if (type == LockType.Exclusive)
                commandFlags |= TransactionCommandFlags.Writes;
            keyEntries.AddKey(key, type);
        }

        /// <summary>
        /// Reset cached slot verification result
        /// </summary>
        public void ResetCacheSlotVerificationResult()
        {
            if (!clusterEnabled) return;
            respSession.clusterSession.ResetCachedSlotVerificationResult();
        }

        /// <summary>
        /// Reset cached slot verification result
        /// </summary>
        public void WriteCachedSlotVerificationMessage(ref MemoryResult<byte> output)
        {
            if (!clusterEnabled) return;
            respSession.clusterSession.WriteCachedSlotVerificationMessage(ref output);
        }

        /// <summary>
        /// Verify key ownership
        /// </summary>
        /// <param name="key"></param>
        /// <param name="type"></param>
        public void VerifyKeyOwnership(PinnedSpanByte key, LockType type)
        {
            if (!clusterEnabled || IsReplaying) return;

            var readOnly = type == LockType.Shared;
            if (!respSession.clusterSession.NetworkIterativeSlotVerify(key, readOnly, respSession.SessionAsking, waitForStableSlot: false))
            {
                this.state = TxnState.Aborted;
            }
        }

        /// <summary>
        /// Locks keys according to command's key specifications
        /// </summary>
        /// <param name="cmdInfo">Simplified command info</param>
        /// <param name="isSubCommand">Whether the command's key indices should be resolved as a subcommand (an extra
        /// token consumed by the parser). This is <c>cmdInfo.IsSubCommand</c> for regular subcommands, but is also true
        /// for BITOP, whose operation argument is consumed by the parser.</param>
        internal void LockTransactionKeys(SimpleRespCommandInfo cmdInfo, bool isSubCommand)
        {
            if (cmdInfo.KeySpecs == null || cmdInfo.KeySpecs.Length == 0)
                return;

            AddTransactionStoreType(cmdInfo.StoreType);

            foreach (var keySpec in cmdInfo.KeySpecs)
            {
                if (!respSession.parseState.TryGetKeySearchArgsFromSimpleKeySpec(keySpec, isSubCommand, out var searchArgs))
                    continue;

                var isReadOnly = (keySpec.Flags & KeySpecificationFlags.RO) == KeySpecificationFlags.RO;
                var lockType = isReadOnly ? LockType.Shared : LockType.Exclusive;

                for (var currIdx = searchArgs.firstIdx; currIdx <= searchArgs.lastIdx; currIdx += searchArgs.step)
                {
                    var key = respSession.parseState.GetArgSliceByRef(currIdx);
                    SaveKeyEntryToLock(key, lockType);
                    SaveKeyArgSlice(key);
                }
            }
        }

        /// <summary>
        /// Indicates that an update to <see cref="vectorManager"/>'s ContextMetadata may be necessary, and thus needs to be locked.
        /// </summary>
        internal void LockVectorSetContextMetadata()
        {
            lockVectorManagerContextMetadata = true;
        }
    }
}