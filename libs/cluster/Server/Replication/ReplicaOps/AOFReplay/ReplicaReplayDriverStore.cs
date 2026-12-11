// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using Garnet.networking;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal class ReplicaReplayDriverStore(ClusterProvider clusterProvider, ILogger logger) : IDisposable
    {
        readonly ClusterProvider clusterProvider = clusterProvider;
        readonly ILogger logger = logger;
        readonly string primaryNodeId = clusterProvider.clusterManager.CurrentConfig.LocalNodePrimaryId;
        bool connected;

        /// <summary>
        /// Whether all streams from the specified primary have initialized and this replay group is still active.
        /// </summary>
        /// <param name="nodeId">Primary node ID.</param>
        public bool IsConnectedTo(string nodeId)
            => nodeId != null && primaryNodeId == nodeId && Volatile.Read(ref connected) && !Volatile.Read(ref disposed);

        /// <summary>
        /// Get replay driver for given sublogIdx
        /// </summary>
        /// <param name="physicalSublogIdx"></param>
        /// <returns></returns>
        public ReplicaReplayDriver GetReplayDriver(int physicalSublogIdx)
            => replicaReplayDrivers[physicalSublogIdx];

        /// <summary>
        /// Replay task instances per sublog (used with ShardedLog)
        /// </summary>
        readonly ReplicaReplayDriver[] replicaReplayDrivers = new ReplicaReplayDriver[clusterProvider.serverOptions.AofPhysicalSublogCount];

        /// <summary>
        /// Replay barrier used to coordinate connection of replay tasks
        /// </summary>
        readonly Barrier barrier = clusterProvider.serverOptions.AofPhysicalSublogCount > 1 ? new(clusterProvider.serverOptions.AofPhysicalSublogCount) : null;

        /// <summary>
        /// Disposed lock
        /// </summary>
        private SingleWriterMultiReaderLock _lock = new();

        /// <summary>
        /// Disposed flag
        /// </summary>
        private bool disposed = false;

        /// <summary>
        /// Cancellation token source for replay task group
        /// </summary>
        readonly CancellationTokenSource cts = new();

        internal CancellationToken ReplayCancellationToken => cts.Token;

        /// <summary>
        /// Add replica replay driver to this store
        /// </summary>
        /// <param name="physicalSublogIdx"></param>
        /// <param name="networkSender"></param>
        /// <returns>Whether the stream was initialized in this replay group.</returns>
        public bool AddReplicaReplayDriver(int physicalSublogIdx, INetworkSender networkSender)
        {
            try
            {
                _lock.ReadLock();
                if (disposed)
                    return false;
                if (replicaReplayDrivers[physicalSublogIdx] != null)
                    return false;
                replicaReplayDrivers[physicalSublogIdx] = new ReplicaReplayDriver(physicalSublogIdx, clusterProvider, networkSender, cts, logger);
                if (barrier != null && !barrier.SignalAndWait(clusterProvider.serverOptions.ReplicaSyncTimeout, cts.Token))
                    throw new GarnetException("Timed out initializing replica AOF streams", LogLevel.Warning, clientResponse: false);
                Volatile.Write(ref connected, true);
                return true;
            }
            finally
            {
                _lock.ReadUnlock();
            }
        }

        /// <summary>
        /// Dispose replica replay task group
        /// </summary>
        public void Dispose()
        {
            try
            {
                _lock.WriteLock();
                if (disposed)
                    return;
                Volatile.Write(ref disposed, true);
            }
            finally
            {
                _lock.WriteUnlock();
            }

            cts.Cancel();
            var replicaReplayTasks = replicaReplayDrivers;
            if (replicaReplayTasks != null)
            {
                for (var i = 0; i < replicaReplayTasks.Length; i++)
                    replicaReplayTasks[i]?.Dispose();
            }
            cts.Dispose();
        }
    }
}