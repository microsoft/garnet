// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using Garnet.networking;
using Garnet.server;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager : IDisposable
    {
        readonly object replicaReplayLifecycleLock = new();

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
        /// Retire the replay generation used by a disconnected replication session.
        /// </summary>
        /// <param name="replayDriverStore">The session's cached replay generation.</param>
        internal void DisposeReplicaReplayDriverStore(ReplicaReplayDriverStore replayDriverStore)
        {
            // Sender disposal can reenter through a TLS session, so this lifecycle lock must be reentrant.
            lock (replicaReplayLifecycleLock)
            {
                replayDriverStore?.Dispose();
            }
        }

        long maxObservedSequenceNumber;

        /// <summary>
        /// Highest sequence number any replay processor of this replica has seen, including operations not applied
        /// </summary>
        public long MaxObservedSequenceNumber => Math.Max(maxObservedSequenceNumber, aofProcessor.MaxObservedSequenceNumber);

        /// <summary>
        /// Resets the state of the replica replay driver store
        /// </summary>
        public void ResetReplicaReplayDriverStore()
        {
            lock (replicaReplayLifecycleLock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                ReplicaReplayDriverStore?.Dispose();
                AsyncUtils.BlockingWait(clusterProvider.storeWrapper.SuspendReplicaOnlyTasksAsync());
                // Save the highest sequence number the old processor has seen, including buffered operations it did not apply.
                // The new processor starts without it, and those records are still in the log.
                maxObservedSequenceNumber = Math.Max(maxObservedSequenceNumber, aofProcessor.MaxObservedSequenceNumber);
                // A new replay generation cannot inherit failed barriers or buffered transactions.
                aofProcessor.Dispose();
                var replayDriverStore = new ReplicaReplayDriverStore(clusterProvider, logger);
                aofProcessor = new AofProcessor(storeWrapper, clusterProvider: clusterProvider, recordToAof: false, logger: logger, replayCancellationToken: replayDriverStore.ReplayCancellationToken);
                if (clusterProvider.IsReplica())
                    clusterProvider.storeWrapper.StartReplicaTasks();
                Volatile.Write(ref ReplicaReplayDriverStore, replayDriverStore);
            }
        }
    }
}