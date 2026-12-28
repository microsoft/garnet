// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading.Tasks;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed unsafe partial class MigrateSession : IDisposable
    {
        /// <summary>
        /// Wait for config propagation based on the type of MigrateSession that is currently in progress
        /// </summary>
        /// <exception cref="GarnetException"></exception>
        private ValueTask<bool> WaitForConfigPropagationAsync()
        {
            if (transferOption == TransferOption.KEYS)
                return clusterSession.UnsafeBumpAndWaitForEpochTransitionAsync(migrationCancellationToken);
            else if (transferOption == TransferOption.SLOTS)
                return clusterProvider.BumpAndWaitForEpochTransitionAsync(migrationCancellationToken);
            else
                throw new GarnetException($"MigrateSession Invalid TransferOption {transferOption}");
        }

        /// <summary>
        /// Whether this session's published batches let a request on <paramref name="key"/> proceed, without the existence check.
        /// Always true for a slot this session does not migrate. <see cref="CollectionBasedKeyProtectionPolicy"/> adds the existence check.
        /// </summary>
        /// <param name="key">The requested key.</param>
        /// <param name="slot">Slot of <paramref name="key"/>.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        public bool CanAccessKey(PinnedSpanByte key, int slot, bool readOnly)
        {
            // Skip operation check since this session is not responsible for migrating the associated slot
            if (!ContainsSlot(slot))
                return true;

            var keyHash = HashUtils.MurmurHash2x64A(key.ToPointer(), key.Length);
            return transferOption == TransferOption.SLOTS
                ? CollectionBasedBatchProtection<BucketedBloomFilter>.CanAccess(slotsParallelMigrateOperations, keyHash, readOnly) &&
                    deferredKeysProtection.CanAccess(keyHash, readOnly)
                : CollectionBasedBatchProtection<KeysMigrationFilter>.CanAccess(keysMigrateOperations, keyHash, readOnly);
        }

        /// <summary>
        /// Keep a key that its batch transmits later, after the last batch, protected from writes until it is deleted.
        /// Called while the key's batch is still <see cref="BatchState.Transmitting"/>, so the epoch barrier of the batch's
        /// next transition publishes the addition before the batch stops protecting the key.
        /// </summary>
        /// <param name="key">The deferred key.</param>
        void ProtectDeferredKey(ReadOnlySpan<byte> key)
        {
            lock (deferredKeysLock)
                deferredKeysProtection.Protect(key);
        }
    }
}