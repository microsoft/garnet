// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal sealed partial class ClusterManager : IDisposable
    {
        const int maxRandomNodesToPoll = 3;
        public readonly TimeSpan gossipDelay;

        /// <summary>
        /// Cluster node timeout, read live so that a CONFIG SET is observed by in-flight gossip.
        /// </summary>
        public TimeSpan clusterTimeout
            => clusterProvider.storeWrapper.runtimeConfig.GetTimeSpan(ServerConfigType.CLUSTER_NODE_TIMEOUT);
        private volatile int numActiveTasks = 0;
        private readonly common.ReaderWriterLock activeMergeLock;
        public readonly GarnetClusterConnectionStore clusterConnectionStore;

        public GossipStats gossipStats;
        readonly int GossipSamplePercent;

        readonly ConcurrentDictionary<string, long> workerBanList = new();
        public readonly CancellationTokenSource ctsGossip = new();

        /// <summary>
        /// Return worker ban list
        /// </summary>
        /// <returns></returns>
        public List<string> GetBanList()
        {
            var banlist = new List<string>();
            foreach (var w in workerBanList)
            {
                var nodeId = w.Key;
                var expiry = w.Value;
                var diff = expiry - DateTimeOffset.UtcNow.Ticks;

                var str = $"{nodeId} : {(int)TimeSpan.FromTicks(diff).TotalSeconds}";
                banlist.Add(str);
            }
            return banlist;
        }

        /// <summary>
        /// Get connection info to populate CLUSTER NODES
        /// </summary>
        /// <param name="nodeId"></param>
        /// <param name="info"></param>
        /// <returns></returns>
        public bool GetConnectionInfo(string nodeId, out ConnectionInfo info)
            => clusterConnectionStore.GetConnectionInfo(nodeId, out info);

        /// <summary>
        /// Grace period applied once to the whole gossip client collection after a swap before the previous
        /// clients begin graceful retirement. Read live so a CONFIG SET is observed by the next swap.
        /// Widening this window lets callers that selected a previous client just before the swap finish
        /// issuing their requests against it rather than observing retirement.
        /// </summary>
        TimeSpan GossipClientSwapGrace
            => TimeSpan.FromSeconds(clusterProvider.storeWrapper.runtimeConfig.GetSeconds(ServerConfigType.GOSSIP_CLIENT_SWAP_GRACE));

        readonly object retireSync = new();
        readonly List<GarnetServerNode> pendingRetired = [];
        bool retireTaskActive;
        bool retireClosed;

        /// <summary>
        /// Swaps every live gossip client for a new instance built from the current runtime configuration and
        /// queues the previous clients for graceful retirement by <see cref="TaskType.GossipClientRetireTask"/>.
        /// Invoked when the GOSSIP_CLIENT configuration group changes via CONFIG SET. No-op once gossip is
        /// shutting down.
        /// </summary>
        public void SwapGossipClients()
        {
            if (ctsGossip.IsCancellationRequested)
                return;

            GarnetServerNode[] retired;
            try
            {
                retired = clusterConnectionStore.SwapAllConnections();
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "Failed to swap gossip clients after configuration change");
                return;
            }

            if (retired.Length == 0)
                return;

            lock (retireSync)
            {
                if (!retireClosed)
                {
                    pendingRetired.AddRange(retired);
                    if (retireTaskActive)
                        return;

                    retireTaskActive = clusterProvider.storeWrapper.TaskManager.RegisterAndRun(
                        TaskType.GossipClientRetireTask,
                        token => Task.Run(() => RetireGossipClientsAsync(token)));
                    if (retireTaskActive)
                        return;

                    // Registration fails only when the task manager is disposed; nothing else owns these nodes.
                    pendingRetired.Clear();
                }
            }

            foreach (var node in retired)
                DisposeRetiredNode(node);
        }

        /// <summary>
        /// Retires queued gossip clients in batches until none remain. Each batch waits for the swap grace window
        /// and then drains gracefully, bounded by the cluster node timeout. Cancellation ends the grace window
        /// early and forces each drain to dispose its client without waiting for outstanding replies.
        /// </summary>
        async Task RetireGossipClientsAsync(CancellationToken token)
        {
            while (true)
            {
                var grace = GossipClientSwapGrace;
                if (grace > TimeSpan.Zero && !token.IsCancellationRequested)
                {
                    try
                    {
                        await Task.Delay(grace, token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }

                GarnetServerNode[] batch;
                lock (retireSync)
                {
                    if (pendingRetired.Count == 0)
                    {
                        retireTaskActive = false;
                        _ = clusterProvider.storeWrapper.TaskManager.TryUnregister(TaskType.GossipClientRetireTask);
                        return;
                    }

                    batch = [.. pendingRetired];
                    pendingRetired.Clear();
                }

                using var drainCts = CancellationTokenSource.CreateLinkedTokenSource(token);
                drainCts.CancelAfter(clusterTimeout);
                var retirements = new Task[batch.Length];
                for (var i = 0; i < batch.Length; i++)
                    retirements[i] = RetireNodeAsync(batch[i], drainCts.Token);
                await Task.WhenAll(retirements).ConfigureAwait(false);
            }
        }

        async Task RetireNodeAsync(GarnetServerNode node, CancellationToken token)
        {
            try
            {
                await node.DisposeGracefullyAsync(token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "Error retiring gossip connection during configuration swap");
            }
        }

        void DisposeRetiredNode(GarnetServerNode node)
        {
            try
            {
                node.Dispose();
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "Error disposing retired gossip connection");
            }
        }

        /// <summary>
        /// Stops accepting retired gossip clients, cancels <see cref="TaskType.GossipClientRetireTask"/> (forcing
        /// in-progress drains to dispose their clients) and disposes any clients still queued.
        /// </summary>
        void StopGossipClientRetirement()
        {
            lock (retireSync)
                retireClosed = true;

            AsyncUtils.BlockingWait(clusterProvider.storeWrapper.TaskManager.CancelAsync(TaskType.GossipClientRetireTask));

            GarnetServerNode[] leftover;
            lock (retireSync)
            {
                retireTaskActive = false;
                leftover = [.. pendingRetired];
                pendingRetired.Clear();
            }

            foreach (var node in leftover)
                DisposeRetiredNode(node);
        }

        /// <summary>
        /// Get link status info for primary of this node.
        /// </summary>
        /// <param name="config">Snapshot of config to use for retrieving that information.</param>
        /// <returns>MetricsItem array of all the associated info.</returns>
        public MetricsItem[] GetPrimaryLinkStatus(ClusterConfig config)
        {
            ConnectionInfo info = new();
            var primaryId = config.LocalNodePrimaryId;

            if (primaryId != null)
                _ = clusterConnectionStore.GetConnectionInfo(primaryId, out info);

            var primaryLinkStatus = new MetricsItem[2]
            {
                new("master_link_status", info.connected ? "up" : "down"),
                new("master_last_io_seconds_ago", info.lastIO.ToString())
            };
            return primaryLinkStatus;
        }

        /// <summary>
        /// Pause merge config ops by setting numActiveMerge to MinValue.
        /// Called when FORGET op executes and waits until ongoing merge operations complete before executing FORGET
        /// Multiple FORGET ops can execute at the same time.
        /// </summary>
        public void SuspendConfigMerge() => activeMergeLock.WriteLock();

        /// <summary>
        /// Resume config merge
        /// </summary>
        public void ResumeConfigMerge() => activeMergeLock.WriteUnlock();

        /// <summary>
        /// Initiate meet and main gossip tasks
        /// </summary>
        void TryStartGossipTasks()
        {
            // Run one round of meet at start-up
            for (var i = 2; i <= CurrentConfig.NumWorkers; i++)
            {
                var (address, port) = CurrentConfig.GetWorkerAddress((ushort)i);
                RunMeetTask(address, port);
            }

            // Startup gossip background task
            _ = Interlocked.Increment(ref numActiveTasks);
            _ = Task.Run(GossipMainAsync);
        }

        /// <summary>
        /// Merge incoming config to evolve local version
        /// </summary>
        public bool TryMerge(ClusterConfig senderConfig, bool acquireLock = true)
        {
            try
            {
                if (acquireLock) activeMergeLock.ReadLock();
                if (workerBanList.ContainsKey(senderConfig.LocalNodeId))
                {
                    logger?.LogTrace("Cannot merge node <{nodeid}> because still in ban list", senderConfig.LocalNodeId);
                    return false;
                }

                while (true)
                {
                    var current = currentConfig;
                    var currentCopy = current.Copy();
                    var next = currentCopy.Merge(senderConfig, workerBanList, logger).HandleConfigEpochCollision(senderConfig, logger);
                    if (currentCopy == next) return false;
                    if (Interlocked.CompareExchange(ref currentConfig, next, current) == current)
                        break;
                }
                FlushConfig();
                return true;
            }
            finally
            {
                if (acquireLock) activeMergeLock.ReadUnlock();
            }
        }

        /// <summary>
        /// Run meet background task
        /// </summary>
        /// <param name="address"></param>
        /// <param name="port"></param>
        public void RunMeetTask(string address, int port)
            => _ = Task.Run(() => TryMeetAsync(address, port));

        /// <summary>
        /// This task will immediately communicate with the new node and try to merge the retrieve configuration to its own.
        /// If node to meet was previous in the ban list then it will not be added to the cluster.
        /// </summary>
        /// <param name="address">Address of node to issue meet to</param>
        /// <param name="port"> Port of node to issue meet to</param>
        /// <param name="acquireLock">Whether to acquire lock for merging. Default true</param>
        public async Task TryMeetAsync(string address, int port, bool acquireLock = true)
        {
            GarnetServerNode gsn = null;
            var conf = CurrentConfig;
            var nodeId = conf.GetWorkerNodeIdFromAddress(address, port);
            var created = false;

            gossipStats.UpdateMeetRequestsRecv();
            try
            {
                if (nodeId != null)
                    clusterConnectionStore.GetConnection(nodeId, out gsn);

                if (gsn == null)
                {
                    var endpoints = await Format.TryCreateEndpointAsync(address, port, tryConnect: true, logger: logger).ConfigureAwait(false);
                    if (endpoints == null || endpoints.Length == 0)
                    {
                        logger?.LogError("Invalid CLUSTER MEET endpoint!");
                        gossipStats.UpdateMeetRequestsFailed();
                        return;
                    }
                    gsn = new GarnetServerNode(clusterProvider, endpoints[0], tlsOptions?.TlsClientOptions, clusterConnectionStore.Epoch, logger: logger);
                    created = true;
                }

                // Initialize or reconnect the GarnetServerNode.
                if (!await gsn.TryInitializeAsync().ConfigureAwait(false))
                {
                    if (created) gsn.Dispose();
                    gossipStats.UpdateMeetRequestsFailed();
                    return;
                }

                // Send full config in Gossip
                ClusterConfig other = await gsn.TryMeetAsync(conf).ConfigureAwait(false);
                nodeId = other.LocalNodeId;
                gsn.NodeId = nodeId;

                logger?.LogInformation("MEET {nodeId} {address} {port}", nodeId, address, port);
                // Merge without a check because node is trusted as meet was issued by admin
                _ = TryMerge(other, acquireLock);

                gossipStats.UpdateMeetRequestsSucceed();
                gsn.RecordConnectionSuccess();

                // If failed to add newly created connection dispose of it to reclaim resources
                // Dispose only connections that this meet task has created to avoid conflicts with existing connections from gossip main thread
                // After connection is added we are no longer the owner. Background gossip task will be owner
                if (created && !await clusterConnectionStore.AddConnectionAsync(gsn).ConfigureAwait(false))
                    gsn.Dispose();
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Meet terminated with error");
                if (created) gsn?.Dispose();
                gossipStats.UpdateMeetRequestsFailed();
            }
        }

        /// <summary>
        /// Send a native module's message to one node, or to every other node, as a cluster publish on the channel
        /// reserved for module messages. Messages to one node are sent in the order of the calls.
        /// </summary>
        public bool TrySendModuleMessage(string targetNodeId, byte[] message)
        {
            CurrentConfig.GetAllNodeIds(out var nodeEntries);
            var channel = ClusterModuleMessaging.Channel.ToArray();
            var sent = false;
            foreach (var (nodeId, endpoint) in nodeEntries)
            {
                if (targetNodeId != null && !string.Equals(nodeId, targetNodeId, StringComparison.Ordinal))
                    continue;

                try
                {
                    var (_, gsn) = AsyncUtils.BlockingWait(clusterConnectionStore.GetOrAddAsync(clusterProvider, endpoint, tlsOptions, nodeId, logger: logger));
                    if (gsn == null)
                        continue;

                    // Initialization is best effort, as for publish forwarding
                    _ = AsyncUtils.BlockingWait(gsn.TryInitializeAsync());
                    gsn.TryClusterPublish(RespCommand.PUBLISH, channel, message);
                    sent = true;
                }
                catch (Exception ex)
                {
                    logger?.LogWarning(ex, "Failed to send a module message to node {nodeId}", nodeId);
                }
            }
            return sent;
        }

        /// <summary>
        /// Forward message by issuing CLUSTER PUBLISH|SPUBLISH
        /// </summary>
        /// <param name="cmd"></param>
        /// <param name="channel"></param>
        /// <param name="message"></param>
        public ValueTask TryClusterPublishAsync(RespCommand cmd, Span<byte> channel, Span<byte> message)
        {
            var conf = CurrentConfig;
            List<(string NodeId, IPEndPoint Endpoint)> nodeEntries = null;
            if (cmd == RespCommand.PUBLISH)
            {
                conf.GetAllNodeIds(out nodeEntries);
            }
            else
            {
                conf.GetNodeIdsForShard(out nodeEntries);
            }

            for (var entryIx = 0; entryIx < nodeEntries.Count; entryIx++)
            {
                var (nodeId, endpoint) = nodeEntries[entryIx];

                var getOrAddTask = clusterConnectionStore.GetOrAddAsync(clusterProvider, endpoint, tlsOptions, nodeId, logger: logger);

                GarnetServerNode gsn;
                if (getOrAddTask.IsCompletedSuccessfully)
                {
                    // Cannot remove .GetResult here, but it's gated by IsCompletedSuccessfully so safe
                    (_, gsn) = AsyncUtils.BlockingWait(getOrAddTask);
                }
                else
                {
                    // Otherwise copy channel & message and go async
                    return new(GoAsyncHelperAsync(getOrAddTask, default, entryIx, null, cmd, channel.ToArray(), message.ToArray()));
                }

                if (gsn == null)
                    continue;

                // Initialize or reconnect the GarnetServerNode.
                var initTask = gsn.TryInitializeAsync();
                if (initTask.IsCompletedSuccessfully)
                {
                    // Initialization is best-effort for publish forwarding. A live connection may still be
                    // available while gossip initialization is held back by reconnect backoff.
                    _ = AsyncUtils.BlockingWait(initTask);
                    gsn.TryClusterPublish(cmd, channel, message);
                }
                else
                {
                    // Copy channel & message and go async
                    return new(GoAsyncHelperAsync(default, initTask, entryIx, gsn, cmd, channel.ToArray(), message.ToArray()));
                }
            }

            // Completed synchronously
            return default;

            async Task GoAsyncHelperAsync(ValueTask<(bool Success, GarnetServerNode Node)> getOrAddTask, ValueTask<bool> initTask, int lastEntryIx, GarnetServerNode lastGsn, RespCommand cmd, Memory<byte> channel, Memory<byte> message)
            {
                // Finish the task which caused us to go async
                if (lastGsn == null)
                {
                    (_, lastGsn) = await getOrAddTask.ConfigureAwait(false);

                    if (lastGsn != null)
                        _ = await lastGsn.TryInitializeAsync().ConfigureAwait(false);
                }
                else
                {
                    _ = await initTask.ConfigureAwait(false);
                }

                if (lastGsn != null)
                {
                    lastGsn.TryClusterPublish(cmd, channel.Span, message.Span);
                }

                // Process remainder of entries, staying async
                for (var entryIx = lastEntryIx + 1; entryIx < nodeEntries.Count; entryIx++)
                {
                    var (nodeId, endpoint) = nodeEntries[entryIx];

                    var (_, gsn) = await clusterConnectionStore.GetOrAddAsync(clusterProvider, endpoint, tlsOptions, nodeId, logger: logger).ConfigureAwait(false);

                    if (gsn == null)
                        continue;

                    // Initialization is best-effort; TryClusterPublish verifies the connection is live.
                    _ = await gsn.TryInitializeAsync().ConfigureAwait(false);

                    // Publish to remote nodes
                    gsn.TryClusterPublish(cmd, channel.Span, message.Span);
                }
            }
        }

        /// <summary>
        /// Main gossip async task
        /// </summary>
        async Task GossipMainAsync()
        {
            // Main gossip loop
            try
            {
                while (true)
                {
                    ctsGossip.Token.ThrowIfCancellationRequested();

                    try
                    {
                        ExceptionInjectionHelper.TriggerException(ExceptionInjectionType.Cluster_Gossip_Round_Fail);
                        await InitConnectionsAsync().ConfigureAwait(false);

                        // Choose between full broadcast or sample gossip to few nodes
                        if (GossipSamplePercent == 100)
                            await BroadcastGossipSendAsync().ConfigureAwait(false);
                        else
                            await GossipSampleSendAsync().ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        // Nothing restarts this task, so letting a single failed round leave the loop would stop
                        // this node gossiping for the rest of the process. Its view then stops being offered to
                        // the rest of the cluster and no further configuration change can ever converge.
                        // Every round failure is classified here rather than in an exception filter, so one that
                        // races shutdown is still handled as a round failure: the outer handlers recognize
                        // cancellation by exception type and treat anything else as terminal. Cancellation makes
                        // the failure shutdown noise, so the loop ends without logging it.
                        if (!ctsGossip.Token.IsCancellationRequested)
                            logger?.LogWarning("Gossip round failed {msg}", ex.Message);
                    }

                    await Task.Delay(gossipDelay, ctsGossip.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (ctsGossip.Token.IsCancellationRequested)
            {
                // Suppress the exception if the task was cancelled because of store wrapper disposal
            }
            catch (Exception ex)
            {
                logger?.LogWarning("GossipMain terminated with error {msg}", ex.Message);
            }
            finally
            {
                try
                {
                    clusterConnectionStore.Dispose();
                }
                catch (Exception ex)
                {
                    logger?.LogWarning("Error disposing closing gossip connections {msg}", ex.Message);
                }
                _ = Interlocked.Decrement(ref numActiveTasks);
            }

            // Initialize new connections and reconnect failed nodes when their per-node backoff permits.
            async Task InitConnectionsAsync()
            {
                await DisposeBannedWorkerConnectionsAsync().ConfigureAwait(false);

                var current = currentConfig;
                var addresses = current.GetWorkerInfoForGossip();

                foreach (var a in addresses)
                {
                    ctsGossip.Token.ThrowIfCancellationRequested();
                    var nodeId = a.Item1;
                    var address = a.Item2;
                    var port = a.Item3;

                    if (workerBanList.ContainsKey(nodeId))
                        continue;

                    var endpoint = new IPEndPoint(IPAddress.Parse(address), port);
                    if (clusterConnectionStore.GetConnection(nodeId, out var existing) && !endpoint.Equals(existing.EndPoint))
                    {
                        // Endpoint changed; drop the stale connection before recreating it.
                        _ = await clusterConnectionStore.TryRemoveConnectionAsync(nodeId).ConfigureAwait(false);
                    }

                    var (_, gsn) = await clusterConnectionStore.GetOrAddAsync(clusterProvider, endpoint, tlsOptions, nodeId, logger: logger).ConfigureAwait(false);

                    if (gsn == null)
                    {
                        logger?.LogWarning("InitConnections: Could not create connection to remote node [{nodeId} {address}:{port}]",
                            nodeId, address, port);
                        continue;
                    }

                    // Reconnection is governed by each node's exponential backoff; TryInitializeAsync is a no-op
                    // when the node is already initialized or its backoff window has not elapsed.
                    _ = await gsn.TryInitializeAsync().ConfigureAwait(false);
                }

                async Task DisposeBannedWorkerConnectionsAsync()
                {
                    foreach (var w in workerBanList)
                    {
                        ctsGossip.Token.ThrowIfCancellationRequested();
                        var nodeId = w.Key;
                        var expiry = w.Value;

                        // Check if ban on worker has expired or not
                        if (!Expired(expiry))
                        {
                            // Remove connection for banned worker
                            _ = await clusterConnectionStore.TryRemoveConnectionAsync(nodeId).ConfigureAwait(false);
                        }
                        else // Remove worker from ban list
                            _ = workerBanList.TryRemove(nodeId, out var _);
                    }

                    static bool Expired(long expiry) => expiry < DateTimeOffset.UtcNow.Ticks;
                }
            }

            // Initiate a full broadcast gossip transmission
            async Task BroadcastGossipSendAsync()
            {
                // Issue async gossip tasks to all nodes
                uint offset = 0;
                while (clusterConnectionStore.GetConnectionAtOffset(offset, out var currNode))
                {
                    try
                    {
                        ctsGossip.Token.ThrowIfCancellationRequested();

                        if (!currNode.IsInitialized)
                        {
                            offset++;
                            continue;
                        }

                        // Issue gossip message to node and truck success metrics
                        if (currNode.TryGossip())
                        {
                            gossipStats.gossip_success_count++;
                            offset++;
                            continue;
                        }

                        gossipStats.gossip_timeout_count++;
                        var retryDelay = currNode.RecordConnectionFailure();
                        logger?.LogWarning("GOSSIP to remote node [{nodeId} {endpoint}] timeout; retrying in {retryDelay}",
                            currNode.NodeId, currNode.EndPoint, retryDelay);
                        offset++;
                    }
                    catch (Exception ex)
                    {
                        var retryDelay = currNode.RecordConnectionFailure();
                        logger?.LogWarning(ex, "GOSSIP to remote node [{nodeId} {endpoint}] failed; retrying in {retryDelay}",
                            currNode.NodeId, currNode.EndPoint, retryDelay);
                        gossipStats.gossip_failed_count++;
                        offset++;
                    }
                }
            }

            // Initiate sampling gossip transmission
            async Task GossipSampleSendAsync()
            {
                var nodeCount = clusterConnectionStore.Count;
                var fraction = (int)(Math.Ceiling(nodeCount * (GossipSamplePercent / 100.0f)));
                var count = Math.Max(Math.Min(1, nodeCount), fraction);

                var startTime = DateTimeOffset.UtcNow.Ticks;
                while (count > 0)
                {
                    var minSend = startTime;
                    GarnetServerNode currNode = null;

                    for (var i = 0; i < maxRandomNodesToPoll; i++)
                    {
                        // Pick the node with earliest send timestamp
                        if (clusterConnectionStore.GetRandomConnection(out var c) && c.IsInitialized && c.GossipSend < minSend)
                        {
                            minSend = c.GossipSend;
                            currNode = c;
                        }
                    }

                    if (currNode == null) break;

                    try
                    {
                        ctsGossip.Token.ThrowIfCancellationRequested();

                        // Issue gossip message to node and truck success metrics
                        if (currNode.TryGossip())
                        {
                            gossipStats.gossip_success_count++;
                            count--;
                            continue;
                        }

                        gossipStats.gossip_timeout_count++;
                        var retryDelay = currNode.RecordConnectionFailure();
                        logger?.LogWarning("GOSSIP to remote node [{nodeId} {endpoint}] timeout; retrying in {retryDelay}",
                            currNode.NodeId, currNode.EndPoint, retryDelay);
                    }
                    catch (Exception ex)
                    {
                        var retryDelay = currNode.RecordConnectionFailure();
                        logger?.LogError(ex, "GOSSIP to remote node [{nodeId} {endpoint}] failed; retrying in {retryDelay}",
                            currNode.NodeId, currNode.EndPoint, retryDelay);
                        gossipStats.gossip_failed_count++;
                    }

                    count--;
                }

            }
        }
    }
}