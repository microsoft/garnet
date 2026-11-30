// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.networking;
using Garnet.server.ACL;
using Garnet.server.Auth;
using Microsoft.Extensions.Logging;

namespace Garnet.server
{
    /// <summary>
    /// Cluster provider
    /// </summary>
    public interface IClusterProvider : IDisposable
    {
        /// <summary>
        /// Create cluster session
        /// </summary>
        IClusterSession CreateClusterSession(TransactionManager txnManager, IGarnetAuthenticator authenticator, UserHandle userHandle, GarnetSessionMetrics garnetSessionMetrics, BasicGarnetApi basicGarnetApi, StringBasicContext basicContext, VectorBasicContext vectorContext, INetworkSender networkSender, ILogger logger = null);


        /// <summary>
        /// Are we allowed to incur AOF data loss: { using null AOF device } OR { main memory replication AND no on-demand checkpoints }
        /// </summary>
        bool AllowDataLoss { get; }

        /// <summary>
        /// Flush config
        /// </summary>
        void FlushConfig();

        /// <summary>
        /// Get gossip stats
        /// </summary>
        MetricsItem[] GetGossipStats(bool metricsDisabled);

        /// <summary>
        /// Get replication info
        /// </summary>
        MetricsItem[] GetReplicationInfo();

        /// <summary>
        /// Get buffer poolt stats
        /// </summary>
        /// <returns></returns>
        MetricsItem[] GetBufferPoolStats();

        /// <summary>
        /// Get info on primary from replica perspective.
        /// </summary>
        /// <returns></returns>
        (AofAddress replication_offset, List<RoleInfo> replicaInfo) GetPrimaryInfo();

        /// <summary>
        /// Get info on replicas from primary perspective.
        /// </summary>
        /// <returns></returns>
        RoleInfo GetReplicaInfo();

        /// <summary>
        /// Reads the replica role and its primary information from one configuration snapshot.
        /// </summary>
        /// <param name="info">Replica information when the captured role is a replica.</param>
        /// <returns>True for a replica snapshot; false for a primary.</returns>
        bool TryGetReplicaInfo(out RoleInfo info);

        /// <summary>
        /// Purger buffer pool for provided manager
        /// </summary>
        /// <param name="managerType"></param>
        void PurgeBufferPool(ManagerType managerType);

        /// <summary>
        /// Issue a cluster publish message to remote nodes
        /// </summary>
        /// <param name="cmd"></param>
        /// <param name="channel"></param>
        /// <param name="message"></param>
        ValueTask ClusterPublishAsync(RespCommand cmd, Span<byte> channel, Span<byte> message);

        /// <summary>
        /// Is Primary
        /// </summary>
        /// <returns></returns>
        bool IsPrimary();

        /// <summary>
        /// Is replica
        /// </summary>
        /// <returns></returns>
        bool IsReplica();

        /// <summary>
        /// Whether application writes are paused for failover.
        /// </summary>
        bool IsWritePaused { get; }

        /// <summary>
        /// Advances the cluster epoch and waits for active sessions to observe the transition.
        /// </summary>
        /// <param name="token">Cancellation token for the transition wait.</param>
        /// <returns>True if sessions drained; false if the wait was canceled.</returns>
        ValueTask<bool> BumpAndWaitForEpochTransitionAsync(CancellationToken token = default);

        /// <summary>
        /// Returns true if the given nodeId is a replica, according to the current cluster configuration.
        /// </summary>
        bool IsReplica(string nodeId);

        /// <summary>
        /// On checkpoint initiated
        /// </summary>
        /// <param name="CheckpointCoveredAofAddress"></param>
        void OnCheckpointInitiated(ref AofAddress CheckpointCoveredAofAddress);

        /// <summary>
        /// Recover the cluster
        /// </summary>
        ValueTask RecoverAsync();

        /// <summary>
        /// Reset gossip stats
        /// </summary>
        void ResetGossipStats();

        /// <summary>
        /// Safe truncate AOF
        /// </summary>
        void AddNewCheckpointEntry(bool full, AofAddress CheckpointCoveredAofAddress, Guid storeCheckpointToken, Guid objectStoreCheckpointToken);

        /// <summary>
        /// Safe truncate AOF until address
        /// </summary>
        /// <param name="truncateUntil"></param>
        void SafeTruncateAOF(in AofAddress truncateUntil);

        /// <summary>
        /// Start cluster operations
        /// </summary>
        void Start();

        /// <summary>
        /// Update cluster auth (atomically)
        /// </summary>
        void UpdateClusterAuth(string clusterUsername, string clusterPassword);

        /// <summary>
        /// Notifies the cluster provider that the gossip-client configuration group changed at runtime so the
        /// live gossip clients can be swapped for new instances built from the updated configuration. The swap
        /// is best-effort: new work observes the replacement immediately and the previous clients are retired
        /// gracefully in the background so their in-flight requests can drain.
        /// </summary>
        void OnGossipClientConfigChanged();

        /// <summary>
        /// Get checkpoint info
        /// </summary>
        MetricsItem[] GetCheckpointInfo();

        /// <summary>
        /// RunID to identify checkpoint history
        /// </summary>
        /// <returns></returns>
        string GetRunId();

        /// <summary>
        /// Call to prevent this node from changing its current role.
        /// 
        /// If this returns true, must be followed by a single call to 
        /// <see cref="AllowRoleChange"/>
        /// </summary>
        bool PreventRoleChange();

        /// <summary>
        /// After a successful call to <see cref="PreventRoleChange"/>, 
        /// allows the node to change roles again.
        /// </summary>
        void AllowRoleChange();

        /// <summary>
        /// The nodes of the cluster as this node currently knows them, this node first.
        /// </summary>
        List<ClusterNodeDescription> GetClusterNodes();

        /// <summary>
        /// Send a message of a native module to another node's instance of that module, over the connection the
        /// cluster keeps to that node; to every other node when <paramref name="targetNodeId"/> is null. Delivery is
        /// best effort. Returns false if the target is not a known node or nothing could be sent.
        /// </summary>
        bool TrySendModuleMessage(string targetNodeId, ReadOnlySpan<byte> message);
    }

    /// <summary>
    /// A cluster node as the local node knows it.
    /// </summary>
    public readonly struct ClusterNodeDescription
    {
        /// <summary>The node's 40-character id.</summary>
        public readonly string NodeId;

        /// <summary>The node's address.</summary>
        public readonly string Address;

        /// <summary>The node's client port.</summary>
        public readonly int Port;

        /// <summary>Whether the node is a primary.</summary>
        public readonly bool IsPrimary;

        /// <summary>The id of the node's primary, when it is a replica.</summary>
        public readonly string PrimaryId;

        /// <summary>Whether this is the local node.</summary>
        public readonly bool IsMyself;

        /// <summary>Create a node description.</summary>
        public ClusterNodeDescription(string nodeId, string address, int port, bool isPrimary, string primaryId, bool isMyself)
        {
            NodeId = nodeId;
            Address = address;
            Port = port;
            IsPrimary = isPrimary;
            PrimaryId = primaryId;
            IsMyself = isMyself;
        }
    }

    /// <summary>
    /// Constants of the cluster transport used by native modules.
    /// </summary>
    public static class ClusterModuleMessaging
    {
        /// <summary>
        /// The reserved channel under which a native module's cluster message travels between nodes (as a cluster
        /// publish). It is never delivered to pub/sub subscribers.
        /// </summary>
        public static ReadOnlySpan<byte> Channel => "__garnet:module:message__"u8;
    }
}