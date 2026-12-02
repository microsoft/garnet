// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using Garnet.networking;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager : IDisposable
    {
        /// <summary>
        /// Replica replay driver store instance
        /// </summary>
        public ReplicaReplayDriverStore ReplicaReplayDriverStore;

        /// <summary>
        /// Initialize replica replay driver
        /// </summary>
        /// <param name="physicalSublogIdx"></param>
        /// <param name="networkSender"></param>
        /// <param name="replayDriverStore">Replay group owned by the initializing session.</param>
        /// <returns>Whether the stream was initialized.</returns>
        public bool InitializeReplicaReplayDriver(int physicalSublogIdx, INetworkSender networkSender, out ReplicaReplayDriverStore replayDriverStore)
        {
            replayDriverStore = Volatile.Read(ref ReplicaReplayDriverStore);
            return replayDriverStore != null && replayDriverStore.AddReplicaReplayDriver(physicalSublogIdx, networkSender);
        }

        /// <summary>
        /// Whether the configured primary has an initialized, active AOF stream group.
        /// </summary>
        /// <param name="config">Configuration snapshot used for reporting.</param>
        internal bool IsPrimaryStreamConnected(ClusterConfig config)
            => config.IsReplica && Volatile.Read(ref ReplicaReplayDriverStore)?.IsConnectedTo(config.LocalNodePrimaryId) == true;

        /// <summary>
        /// Resets the state of the replica replay driver store
        /// </summary>
        public void ResetReplicaReplayDriverStore()
        {
            ReplicaReplayDriverStore?.Dispose();
            AsyncUtils.BlockingWait(clusterProvider.storeWrapper.SuspendReplicaOnlyTasksAsync());
            if (clusterProvider.IsReplica())
                clusterProvider.storeWrapper.StartReplicaTasks();
            Volatile.Write(ref ReplicaReplayDriverStore, new ReplicaReplayDriverStore(clusterProvider, logger));
        }
    }
}