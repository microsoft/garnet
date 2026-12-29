// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// This code implements operations associated with the MIGRATE KEYS transfer option.
    /// </summary>
    internal sealed partial class MigrateSession : IDisposable
    {
        /// <summary>
        /// Method used to migrate individual keys from store to target node.
        /// Used with MIGRATE KEYS option
        /// </summary>
        /// <returns>True on success, false otherwise</returns>
        private async Task<bool> MigrateKeysFromStoreAsync()
        {
            var migrateTask = keysMigrateOperations[0];

            try
            {
                // Transition keys to MIGRATING status
                migrateTask.PrepareKeys();
                migrateTask.PublishStateTransition(BatchState.Transmitting);
                if (!await WaitForConfigPropagationAsync().ConfigureAwait(false))
                {
                    logger?.LogError("Failed to protect MIGRATE KEYS batch");
                    return false;
                }
                migrationCancellationToken.ThrowIfCancellationRequested();

                // Discover Vector Sets linked namespaces
                var allKeys = migrateTask.Keys.Select(t => t.Item1);
                var indexesToMigrate = new Dictionary<byte[], (byte[] Value, DateTime? Expiration)>(ByteArrayComparer.Instance);
                _namespaces = clusterProvider.storeWrapper.DefaultDatabase.VectorManager.GetNamespacesForKeys(clusterProvider.storeWrapper, allKeys, indexesToMigrate);

                // Discover RangeIndex keys upfront
                var rangeIndexKeysToMigrate = clusterProvider.serverOptions.EnableRangeIndexPreview
                    ? clusterProvider.storeWrapper.DefaultDatabase.RangeIndexManager.GetRangeIndexKeysForMigration(clusterProvider.storeWrapper, allKeys)
                    : new HashSet<byte[]>(ByteArrayComparer.Instance);

                // If we have any namespaces, that implies Vector Sets, and if we have any of THOSE
                // we need to reserve destination sets on the other side
                if ((_namespaces?.Count ?? 0) > 0 && !await ReserveDestinationVectorSetsAsync().ConfigureAwait(false))
                {
                    logger?.LogError("Failed to reserve destination vector sets, migration failed");
                    return false;
                }

                // Transmit keys from store (skipping VectorSet and RangeIndex keys, which are handled out-of-band)
                var vectorSetLookup = indexesToMigrate.GetAlternateLookup<ReadOnlySpan<byte>>();
                var rangeIndexLookup = rangeIndexKeysToMigrate.GetAlternateLookup<ReadOnlySpan<byte>>();
                bool ShouldSkipKey(PinnedSpanByte key) =>
                    (indexesToMigrate.Count > 0 && vectorSetLookup.ContainsKey(key.ReadOnlySpan)) ||
                    (rangeIndexKeysToMigrate.Count > 0 && rangeIndexLookup.Contains(key.ReadOnlySpan));
                if (!await migrateTask.TransmitKeysAsync(ShouldSkipKey).ConfigureAwait(false))
                {
                    logger?.LogError("Failed transmitting keys from store");
                    return false;
                }

                // Move Vector Sets over after individual keys are moved
                if ((_namespaces?.Count ?? 0) > 0)
                {
                    // Actually move element data over. The pass scans a fixed log range for element records, so pause
                    // compaction: it would move unscanned elements past the range and truncate them.
                    await clusterProvider.storeWrapper.PauseCompactionAsync(_timeout, migrationCancellationToken).ConfigureAwait(false);
                    try
                    {
                        if (!await migrateTask.TransmitKeysNamespacesAsync(logger).ConfigureAwait(false))
                        {
                            logger?.LogError("Failed to transmit vector set (namespaced) element data, migration failed");
                            return false;
                        }
                    }
                    finally
                    {
                        clusterProvider.storeWrapper.ResumeCompaction();
                    }

                    // Move the indexes over
                    var gcs = migrateTask.Client;

                    var serializeBufferArr = ArrayPool<byte>.Shared.Rent(128);

                    try
                    {

                        foreach (var (key, (value, expiration)) in indexesToMigrate)
                        {
                            // Update the index context as we move it, so it arrives on the destination node pointed at the appropriate
                            // namespaces for element data
                            VectorManager.ReadIndex(value, out var oldContext, out _, out _, out _, out _, out _, out _, out _, out _);

                            var newContext = _namespaceMap[oldContext];
                            VectorManager.SetContextForMigration(value, newContext);

                            var neededSpace = VectorManager.GetMigratedIndexKeySerializationSize(key, value);

                            if (neededSpace > serializeBufferArr.Length)
                            {
                                ArrayPool<byte>.Shared.Return(serializeBufferArr);
                                serializeBufferArr = ArrayPool<byte>.Shared.Rent(neededSpace);
                            }

                            VectorManager.SerializeMigratedIndexKey(serializeBufferArr.AsSpan(), key, value, expiration);

                            if (gcs.NeedsInitialization)
                                SetMigrateHeader(gcs, isVectorSets: true);

                            while (!gcs.TryWriteRecordSpan(serializeBufferArr.AsSpan()[..neededSpace], MigrationRecordSpanType.VectorSetIndex, out var task))
                            {
                                if (!await migrateTask.HandleMigrateTaskResponseAsync(task).ConfigureAwait(false))
                                {
                                    logger?.LogCritical("Failed to migrate Vector Set key {key} during migration", SpanByte.ToShortString(key));
                                    return false;
                                }

                                SetMigrateHeader(gcs, isVectorSets: true);
                            }
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(serializeBufferArr);
                    }

                    if (!await migrateTask.HandleMigrateTaskResponseAsync(gcs.SendAndResetIterationBuffer(), drain: true).ConfigureAwait(false))
                    {
                        logger?.LogCritical("Final flush after Vector Set migration failed");
                        return false;
                    }
                }

                // Migrate RangeIndex keys (snapshot + chunk stream).
                // Keys are already in the batch (added by caller during key enumeration),
                // so they're protected by the Transmitting state. Mark for deletion so
                // DeleteKeysAsync() handles them in the Deleting state sequence.
                if (rangeIndexKeysToMigrate.Count > 0)
                {
                    logger?.LogWarning("Migrating {count} RangeIndex keys via KEYS path", rangeIndexKeysToMigrate.Count);

                    foreach (var key in rangeIndexKeysToMigrate)
                    {
                        if (!await TransmitRangeIndexAsync(migrateTask, key, RangeIndexManager.DefaultMigrationChunkSize, migrationCancellationToken).ConfigureAwait(false))
                        {
                            logger?.LogError("Failed to migrate RangeIndex key via KEYS path");
                            return false;
                        }
                    }

                    // Mark all transmitted RI keys in the batch for deletion by DeleteKeysAsync()
                    var keys = migrateTask.Keys;
                    for (var i = 0; i < keys.Count; i++)
                    {
                        if (rangeIndexKeysToMigrate.Contains(keys[i].Item1.ToArray()))
                            keys[i] = (keys[i].Item1, true);
                    }
                }

                // Final cleanup, which will also delete Vector Sets
                return await DeleteKeysAsync().ConfigureAwait(false);
            }
            finally
            {
                keysMigrateOperations[0].PublishStateTransition(BatchState.Idle);
            }
        }

        /// <summary>
        /// Delete local copy of keys if _copyOption is set to false.
        /// </summary>
        private async Task<bool> DeleteKeysAsync()
        {
            var migrateTask = keysMigrateOperations[0];
            // Transition to deleting to block read requests                
            migrateTask.PublishStateTransition(BatchState.Deleting);
            if (!await WaitForConfigPropagationAsync().ConfigureAwait(false))
            {
                logger?.LogError("Failed to protect MIGRATE KEYS batch deletion");
                return false;
            }
            migrationCancellationToken.ThrowIfCancellationRequested();

            // Delete keys
            migrateTask.DeleteKeys();

            // Release waiting operations; they retry and get ASK because the keys no longer exist here
            migrateTask.PublishStateTransition(BatchState.Idle);
            return true;
        }

        /// <summary>
        /// Method used to migrate keys from main and object stores.
        /// This method is used to process the MIGRATE KEYS transfer option.
        /// </summary>
        /// <returns></returns>
        public async Task<bool> MigrateKeysAsync()
        {
            var migrateTask = keysMigrateOperations[0];
            var enteredWorker = false;
            try
            {
                migrateTask.EnterWorker();
                enteredWorker = true;
                migrationCancellationToken.ThrowIfCancellationRequested();
                if (!await migrateTask.InitializeAsync().ConfigureAwait(false))
                    return false;

                // Migrate main store keys
                if (!await MigrateKeysFromStoreAsync().ConfigureAwait(false))
                    return false;
            }
            catch (OperationCanceledException) when (migrationCancellationToken.IsCancellationRequested)
            {
                logger?.LogWarning("MIGRATE KEYS was cancelled");
                return false;
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "An error has occurred");
                return false;
            }
            finally
            {
                if (enteredWorker)
                    migrateTask.ExitWorker();
            }
            return true;
        }
    }
}