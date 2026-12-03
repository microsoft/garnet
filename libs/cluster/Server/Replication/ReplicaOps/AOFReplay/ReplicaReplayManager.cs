// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Garnet.common;
using Garnet.networking;
using Garnet.server;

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
        /// <returns>True if re</returns>
        public bool InitializeReplicaReplayDriver(int physicalSublogIdx, INetworkSender networkSender)
        {
            if (ReplicaReplayDriverStore.GetReplayDriver(physicalSublogIdx) != null)
                return false;

            ReplicaReplayDriverStore.AddReplicaReplayDriver(physicalSublogIdx, networkSender);
            return true;
        }

        /// <summary>
        /// Resets the state of the replica replay driver store
        /// </summary>
        public void ResetReplicaReplayDriverStore()
        {
            ReplicaReplayDriverStore?.Dispose();
            AsyncUtils.BlockingWait(clusterProvider.storeWrapper.SuspendReplicaOnlyTasksAsync());
            // A new replay generation cannot inherit failed barriers or buffered transactions.
            aofProcessor.Dispose();
            var replayDriverStore = new ReplicaReplayDriverStore(clusterProvider, logger);
            aofProcessor = new AofProcessor(storeWrapper, clusterProvider: clusterProvider, recordToAof: false, logger: logger, replayCancellationToken: replayDriverStore.ReplayCancellationToken);
            if (clusterProvider.IsReplica())
                clusterProvider.storeWrapper.StartReplicaTasks();
            ReplicaReplayDriverStore = replayDriverStore;
        }
    }
}