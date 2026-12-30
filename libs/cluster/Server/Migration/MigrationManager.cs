// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed class MigrationManager
    {
        const int initialReceiveBufferSize = 1 << 12;
        readonly ILogger logger;
        readonly ClusterProvider clusterProvider;
        readonly MigrateSessionTaskStore migrationTaskStore;

        /// <summary>
        /// How in-flight migration batches protect their keys; fixed for the lifetime of the server.
        /// </summary>
        readonly MigrationProtectionType migrationProtection;

        /// <summary>
        /// NetworkBufferSettings for MigrateSession instances
        /// </summary>
        readonly NetworkBufferSettings networkBufferSettings;

        /// <summary>
        /// NetworkPool instance created according to spec
        /// </summary>
        readonly LimitedFixedBufferPool networkPool;

        /// <summary>
        /// Canceled when the server shuts down, so that requests waiting for a key protected by a migration batch stop waiting.
        /// </summary>
        readonly CancellationTokenSource shutdownCancellation = new();

        /// <summary>
        /// Get NetworkBuffers object
        /// </summary>
        public NetworkBufferSettings GetNetworkBufferSettings => networkBufferSettings;

        /// <summary>
        /// Get NetworkPool instance
        /// </summary>
        public LimitedFixedBufferPool GetNetworkPool => networkPool;

        public MigrationManager(ClusterProvider clusterProvider, ILogger logger = null)
        {
            this.logger = logger;
            this.migrationTaskStore = new MigrateSessionTaskStore(logger);
            this.clusterProvider = clusterProvider;
            this.migrationProtection = clusterProvider.serverOptions.MigrationProtection;
            var sendBufferSize = clusterProvider.serverOptions.GetMigrationSendBufferSize();
            this.networkBufferSettings = new NetworkBufferSettings(sendBufferSize, initialReceiveBufferSize);
            this.networkPool = networkBufferSettings.CreateBufferPool(ownerType: PoolOwnerType.Migration, logger: logger);

            logger?.LogInformation("NetworkBufferSettings.sendBufferSize:{sendBufferSize}", networkBufferSettings.sendBufferSize);
            logger?.LogInformation("NetworkBufferSettings.initialReceiveBufferSize:{initialReceiveBufferSize}", networkBufferSettings.initialReceiveBufferSize);
            logger?.LogInformation("NetworkBufferSettings.maxReceiveBufferSize:{maxReceiveBufferSize}", networkBufferSettings.maxReceiveBufferSize);
            logger?.LogInformation("ParallelMigrateTasks:{ParallelMigrateTasks}", clusterProvider.serverOptions.ParallelMigrateTaskCount);
            logger?.LogInformation("MigrateKeySendBatchSize:{MigrateKeySendBatchSize}", clusterProvider.serverOptions.MigrateKeySendBatchSize);
            logger?.LogInformation("MigrationPipelineDepth:{MigrationPipelineDepth}", clusterProvider.serverOptions.MigrationPipelineDepth);
            logger?.LogInformation("MigrationDeleteBatchSize:{MigrationDeleteBatchSize}", clusterProvider.serverOptions.MigrationDeleteBatchSize);
            logger?.LogInformation("MigrationProtection:{MigrationProtection}", migrationProtection);
            logger?.LogInformation("ServerOptions.LoggingFrequency:{LoggingFrequency}", clusterProvider.serverOptions.LoggingFrequency);
            logger?.LogInformation("StoreWrapper.LoggingFrequency:{LoggingFrequency}", clusterProvider.storeWrapper.loggingFrequency);
        }

        /// <summary>
        /// Dispose
        /// </summary>
        public void Dispose()
        {
            // Not disposed: sessions may still link to its token while the server shuts down.
            shutdownCancellation.Cancel();
            migrationTaskStore?.Dispose();
            networkPool?.Dispose();
        }

        /// <summary>
        /// Used to free up buffer pool
        /// </summary>
        public void Purge() => networkPool.Purge();

        public string GetBufferPoolStats() => networkPool.GetStats();

        /// <summary>
        /// Get number of active migrate sessions
        /// </summary>
        /// <returns></returns>
        public int GetMigrationTaskCount()
            => migrationTaskStore.GetNumSessions();

        /// <summary>
        ///  Add a new migration task in response to an associated request.
        /// </summary>
        /// <param name="clusterSession"></param>
        /// <param name="sourceNodeId"></param>
        /// <param name="targetAddress"></param>
        /// <param name="targetPort"></param>
        /// <param name="targetNodeId"></param>
        /// <param name="username"></param>
        /// <param name="passwd"></param>
        /// <param name="copyOption"></param>
        /// <param name="replaceOption"></param>
        /// <param name="timeout"></param>
        /// <param name="slots"></param>
        /// <param name="keys">Keys of MIGRATE ... KEYS, or null.</param>
        /// <param name="transferOption"></param>
        /// <param name="mSession"></param>
        /// <returns></returns>
        public bool TryAddMigrationTask(
            ClusterSession clusterSession,
            string sourceNodeId,
            string targetAddress,
            int targetPort,
            string targetNodeId,
            string username,
            string passwd,
            bool copyOption,
            bool replaceOption,
            int timeout,
            HashSet<int> slots,
            List<(PinnedSpanByte, bool)> keys,
            TransferOption transferOption,
            out MigrateSession mSession) => migrationTaskStore.TryAddMigrateSession(
                clusterSession,
                clusterProvider,
                sourceNodeId,
                targetAddress,
                targetPort,
                targetNodeId,
                username,
                passwd,
                copyOption,
                replaceOption,
                timeout,
                slots,
                keys,
                transferOption,
                out mSession);

        /// <summary>
        /// Remove provided migration task
        /// </summary>
        /// <param name="mSession"></param>
        /// <returns></returns>
        public bool TryRemoveMigrationTask(MigrateSession mSession)
            => migrationTaskStore.TryRemove(mSession);

        /// <summary>
        /// Remove migration task associated with provided target nodeId 
        /// </summary>
        /// <param name="targetNodeId"></param>
        /// <returns></returns>
        public bool TryRemoveMigrationTask(string targetNodeId)
            => migrationTaskStore.TryRemove(targetNodeId);

        /// <summary>
        /// Back-off envelope between probes while a request waits for a migration batch to clear its key.
        /// </summary>
        static readonly TimeSpan KeyAccessMinBackoff = TimeSpan.FromMilliseconds(1), KeyAccessMaxBackoff = TimeSpan.FromMilliseconds(16);

        /// <summary>
        /// Wait until no in-flight migration batch blocks a request on <paramref name="key"/>, in a MIGRATING slot,
        /// then report whether the source owns the key.
        /// </summary>
        /// <remarks>
        /// The key protection policy matching the configured <see cref="MigrationProtectionType"/> is created here for this
        /// request only, bound to <paramref name="api"/>, so it never sees another session's storage API. While waiting,
        /// releases the epoch <paramref name="clusterSession"/> is gated on so that the migration's epoch barriers can complete. If that epoch changed meanwhile, the slot's configuration
        /// may have changed too, so this returns false with <paramref name="retry"/> set and the caller must verify the slot again.
        /// Once the request has waited longer than <see cref="GarnetServerOptions.MigrationKeyOperationWaitTimeout"/>, or the server
        /// shuts down, this returns false with <paramref name="timedOut"/> set and the request fails with TRYAGAIN instead of holding
        /// its network thread any longer. The cancellation token behind it comes from <paramref name="clusterSession"/>, so that an
        /// asynchronous wait can later await on the same token.
        /// </remarks>
        /// <param name="api">Storage API of the calling client session.</param>
        /// <param name="clusterSession">The calling client session, whose epoch is released while waiting.</param>
        /// <param name="key">The requested key.</param>
        /// <param name="slot">Slot of <paramref name="key"/>.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        /// <param name="retry">Set when the epoch changed while waiting.</param>
        /// <param name="timedOut">Set when the wait exceeded the configured timeout, or the server is shutting down.</param>
        /// <returns>True if the source owns the key and serves the request; false if the request is redirected with -ASK, or on retry or timeout.</returns>
        public bool WaitForKeyAccess(ref BasicGarnetApi api, ClusterSession clusterSession,
            PinnedSpanByte key, int slot, bool readOnly, out bool retry, out bool timedOut)
        {
            switch (migrationProtection)
            {
                case MigrationProtectionType.CollectionBased:
                    var keyProtectionPolicy = new CollectionBasedKeyProtectionPolicy(ref api);
                    return WaitForKeyAccess(ref keyProtectionPolicy, clusterSession, key, slot, readOnly, out retry, out timedOut);
                default:
                    throw new GarnetException($"Unsupported migration protection {migrationProtection}");
            }
        }

        bool WaitForKeyAccess<TKeyProtectionPolicy>(ref TKeyProtectionPolicy keyProtectionPolicy, ClusterSession clusterSession,
            PinnedSpanByte key, int slot, bool readOnly, out bool retry, out bool timedOut)
            where TKeyProtectionPolicy : IKeyProtectionPolicy, allows ref struct
        {
            retry = false;
            timedOut = false;
            var epoch = clusterSession.EpochForWait;
            // Probes scan migration workers, so bound CPU-local retries before parking this synchronous caller.
            var spinner = ConfiguredSpinWait.CpuLocal();
            // Created on the first park only, so requests that never wait pay nothing for it.
            ExponentialBackoff backoff = default;
            // Started on the first wait only, for the same reason; the timeout is read live so it can be changed while running.
            var waiting = false;
            CancellationToken waitCancellation = default;
            try
            {
                KeyAccess access;
                while ((access = migrationTaskStore.CanOperateOnKey(ref keyProtectionPolicy, key, slot, readOnly)) == KeyAccess.Wait)
                {
                    if (!waiting)
                    {
                        waiting = true;
                        waitCancellation = clusterSession.BeginKeyMigrationWait(
                            clusterProvider.serverOptions.MigrationKeyOperationWaitTimeout, shutdownCancellation.Token);
                    }
                    else if (waitCancellation.IsCancellationRequested)
                    {
                        timedOut = true;
                        return false;
                    }

                    clusterSession.ReleaseEpochForWait();
                    if (!spinner.TryWait())
                    {
                        if (backoff.FailureCount == 0)
                            backoff = new(KeyAccessMinBackoff, KeyAccessMaxBackoff);
                        Thread.Sleep(backoff.RecordFailure());
                    }
                    clusterSession.AcquireEpochAfterWait();
                    if (epoch != clusterSession.EpochForWait)
                    {
                        retry = true;
                        return false;
                    }
                }
                return access == KeyAccess.Ok;
            }
            finally
            {
                if (waiting)
                    clusterSession.EndKeyMigrationWait();
            }
        }

        /// <summary>
        /// Check if provided key can be operated on, without the existence check. Client requests use <see cref="WaitForKeyAccess"/>.
        /// </summary>
        /// <param name="slot"></param>
        /// <param name="key"></param>
        /// <param name="readOnly"></param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool CanAccessKey(PinnedSpanByte key, int slot, bool readOnly)
            => migrationTaskStore.CanAccessKey(key, slot, readOnly);
    }
}