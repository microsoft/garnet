// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster.Server.Replication;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager : IDisposable
    {
        /// <summary>
        /// Try to replicate using diskless sync
        /// </summary>
        /// <param name="session">ClusterSession for this connection.</param>
        /// <param name="options">Options for the sync.</param>
        /// <returns>A boolean indicating whether replication initiation was successful, or false and an error message if not.</returns>
        public async Task<(bool Success, ReadOnlyMemory<byte> ErrorMessage)> TryReplicateDisklessSyncAsync(
            ClusterSession session,
            ReplicateSyncOptions options)
        {
            ReadOnlyMemory<byte> errorMessage = default;

            try
            {
                session?.ReleaseCurrentEpoch();
                logger?.LogTrace("CLUSTER REPLICATE {nodeid}", options.NodeId);
                if (options.TryAddReplica)
                {
                    var (success, error) = await clusterProvider.clusterManager.TryAddReplicaAsync(options.NodeId, options.Force, options.UpgradeLock, logger: logger).ConfigureAwait(false);
                    if (!success)
                    {
                        return (false, error);
                    }
                }

                // Create or update timestamp manager for sharded log if needed
                storeWrapper.appendOnlyFile.CreateOrUpdateKeySequenceManager();

                // Wait for threads to agree configuration change of this node
                if (session != null)
                {
                    await clusterProvider.BumpAndWaitForEpochTransitionAsync().ConfigureAwait(false);
                }

                if (options.Background)
                    _ = TryBeginReplicaSyncAsync(options.UpgradeLock, forceAsync: true);
                else
                {
                    var result = await TryBeginReplicaSyncAsync(options.UpgradeLock, forceAsync: false).ConfigureAwait(false);
                    if (result != null)
                    {
                        errorMessage = Encoding.ASCII.GetBytes(result);
                        return (false, errorMessage);
                    }
                }
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, $"{nameof(TryReplicateDisklessSyncAsync)}");
                return (false, errorMessage);
            }
            finally
            {
                session?.AcquireCurrentEpoch();
            }

            return (true, errorMessage);

            async Task<string> TryBeginReplicaSyncAsync(bool downgradeLock, bool forceAsync)
            {
                if (forceAsync)
                {
                    await Task.Yield();
                }

                var disklessSync = clusterProvider.serverOptions.ReplicaDisklessSync;
                GarnetClientSession gcs = null;
                var restoredPrimary = false;
                var attachId = Guid.NewGuid();
                Exception attachFailure = null;
                resetHandler ??= new CancellationTokenSource();
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ctsRepManager.Token, resetHandler.Token);
                try
                {

                    // Reset background replay tasks if this node was a replica
                    clusterProvider.replicationManager.ResetReplicaReplayDriverStore();

                    // Remove aofSync tasks if this node was a primary
                    aofSyncDriverStore.Reset();

                    // Reset the database in preparation for connecting to primary
                    // only if we expect to have disk checkpoint to recover from,
                    // otherwise the replica will receive a reset message from primary if needed.
                    // Pause VectorManager's background cleanup task first — Reset's
                    // post-Phase-2 Initialize() rewinds HeadAddress / BeginAddress /
                    // TailPageOffset and reallocates pages. Tsavorite's iterator path is
                    // safe (Initializing flag), but the cleanup task's POST-iterate RMWs
                    // on metadata records (ClearDeleteInProgress / UpdateContextMetadata)
                    // are NOT — they can dereference freed pagePointers and AVE. The pause
                    // serializes the entire cleanup-iteration (iterate + RMWs) with Reset
                    // by holding cleanupGate, restoring Reset's "store is quiesced" contract.
                    //
                    // Pass linkedCts.Token so a slow cleanup-iteration over a large keyspace
                    // doesn't block re-attach indefinitely if the broader replication is
                    // cancelled (ctsRepManager / resetHandler). If PauseCleanupAsync throws
                    // OCE, the try block isn't entered and ResumeCleanup is correctly skipped.
                    if (!disklessSync)
                    {
                        var vectorManager = storeWrapper.DefaultDatabase.VectorManager;
                        if (vectorManager != null)
                            await vectorManager.PauseCleanupAsync(linkedCts.Token).ConfigureAwait(false);
                        try
                        {
                            storeWrapper.Reset();
                        }
                        finally
                        {
                            vectorManager?.ResumeCleanup();
                        }
                    }

                    // Suspend background tasks that may interfere with AOF
                    await storeWrapper.SuspendPrimaryOnlyTasksAsync().ConfigureAwait(false);
                    ExceptionInjectionHelper.TriggerException(ExceptionInjectionType.Replication_Fail_After_Primary_Task_Drain);

                    // Send request to primary
                    //      Primary will initiate background task and start sending checkpoint data
                    //
                    // Replica waits for retrieval to complete before moving forward to recovery
                    //      Retrieval completion coordinated by remoteCheckpointRetrievalCompleted
                    var current = clusterProvider.clusterManager.CurrentConfig;
                    var (address, port) = current.GetLocalNodePrimaryAddress();
                    CheckpointEntry checkpointEntry = null;

                    if (!disklessSync)
                        checkpointEntry = GetLatestCheckpointEntryFromDisk();

                    if (address == null || port == -1)
                    {
                        var errorMsg = Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_NOT_ASSIGNED_PRIMARY_ERROR);
                        logger?.LogError("{msg}", errorMsg);
                        return errorMsg;
                    }

                    gcs = new(
                        new IPEndPoint(IPAddress.Parse(address), port),
                        networkBufferSettings: clusterProvider.replicationManager.GetIRSNetworkBufferSettings,
                        networkPool: clusterProvider.replicationManager.GetNetworkPool,
                        tlsOptions: clusterProvider.serverOptions.TlsOptions?.TlsClientOptions,
                        authUsername: clusterProvider.ClusterUsername,
                        authPassword: clusterProvider.ClusterPassword,
                        clientName: ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.ReplicaAttach, attachId));

                    // Used only for disk-based replication
                    if (!disklessSync)
                        recvCheckpointHandler = new ReceiveCheckpointHandler(clusterProvider, logger);

                    await gcs.ConnectAsync((int)clusterProvider.serverOptions.ReplicaSyncTimeout.TotalMilliseconds, linkedCts.Token).ConfigureAwait(false);

                    _ = OpenReplicaRecovery(attachId);
                    SyncMetadata syncMetadata = new(
                        fullSync: false,
                        originNodeRole: current.LocalNodeRole,
                        originNodeId: current.LocalNodeId,
                        currentPrimaryReplId: PrimaryReplId,
                        currentStoreVersion: storeWrapper.store.CurrentVersion,
                        currentAofBeginAddress: storeWrapper.appendOnlyFile.Log.BeginAddress,
                        currentAofTailAddress: storeWrapper.appendOnlyFile.Log.TailAddress,
                        currentReplicationOffset: ReplicationOffset,
                        checkpointEntry: checkpointEntry);

                    // Exception injection point for testing cluster reset during diskless replication
                    await ExceptionInjectionHelper.ResetAndWaitAsync(ExceptionInjectionType.Replication_InProgress_During_Diskless_Replica_Attach_Sync).WaitAsync(storeWrapper.runtimeConfig.GetTimeSpan(ServerConfigType.REPL_ATTACH_TIMEOUT), linkedCts.Token).ConfigureAwait(false);

                    var resp = await gcs.ExecuteClusterAttachSync(syncMetadata.ToByteArray()).
                        WaitAsync(storeWrapper.runtimeConfig.GetTimeSpan(ServerConfigType.REPL_ATTACH_TIMEOUT), linkedCts.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    attachFailure = ex;
                    if (ex is TimeoutException)
                        ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Attach_Timeout);
                    logger?.LogError(ex, $"{nameof(TryBeginReplicaSyncAsync)}");

                    restoredPrimary = options.AllowReplicaResetOnFailure;

                    return ex.Message;
                }
                finally
                {
#if DEBUG
                    await ExceptionInjectionHelper.ResetAndWaitAsync(ExceptionInjectionType.Replication_Pause_Diskless_Attach_Cleanup).ConfigureAwait(false);
#endif
                    await DrainReplicaRecoveryAsync(attachId, attachFailure).ConfigureAwait(false);
                    try
                    {
                        gcs?.Dispose();
                        recvCheckpointHandler?.Dispose();
                        recvCheckpointHandler = null;
                        if (!resetHandler.TryReset())
                        {
                            resetHandler.Dispose();
                            resetHandler = new CancellationTokenSource();
                        }
                        if (restoredPrimary)
                        {
                            clusterProvider.clusterManager.TryResetReplica();
                            await storeWrapper.SuspendReplicaOnlyTasksAsync().ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        try
                        {
                            CompleteReplicaAttach(attachId);
                        }
                        finally
                        {
                            EndRecovery(downgradeLock ? RecoveryStatus.ReadRole : RecoveryStatus.NoRecovery, downgradeLock);
                        }
                    }
                    if (restoredPrimary)
                        storeWrapper.StartPrimaryTasks();
                }
                return null;
            }
        }

        public AofAddress TryReplicaDisklessRecovery(SyncMetadata primarySyncMetadata, out ReadOnlySpan<byte> errorMessage)
        {
            try
            {
                errorMessage = [];
                logger?.LogSyncMetadata(LogLevel.Trace, nameof(TryReplicaDisklessRecovery), primarySyncMetadata);

                var aofBeginAddress = primarySyncMetadata.currentAofBeginAddress;
                var aofTailAddress = aofBeginAddress;
                var _replicationOffset = aofBeginAddress;

                if (!primarySyncMetadata.fullSync)
                {
                    // For diskless replication if we are performing a partial sync need to start streaming from replicationOffset
                    // hence our tail needs to be reset to that point
                    aofTailAddress = _replicationOffset = this.replicationOffset;
                }

                ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_Before_Diskless_Snapshot_Recovery);

                storeWrapper.appendOnlyFile.Log.Initialize(aofBeginAddress, aofTailAddress);

                // The primary streams to the new tail. Clear what this replica's AOF holds above it first, so that a later
                // recovery cannot continue from the streamed records into the history they replace.
                if (clusterProvider.serverOptions.AofReplayClearAboveTail)
                    storeWrapper.appendOnlyFile.Log.PrepareToAppend();

                // Set DB version
                storeWrapper.store.SetVersion(primarySyncMetadata.currentStoreVersion);

                // Update replicationId to mark any subsequent checkpoints as part of this history
                logger?.LogInformation("Updating ReplicationId");
                TryUpdateMyPrimaryReplId(primarySyncMetadata.currentPrimaryReplId);

                // Before advertising updated replication offset, wait for Vector Set ops to finish
                storeWrapper.DefaultDatabase.VectorManager?.WaitForVectorOperationsToComplete();

                // Full sync only: a partial sync replays AOF instead of streaming raw records.
                if (primarySyncMetadata.fullSync)
                {
                    // In full sync, a flush is done right before, so no reserved contexts should exist
                    storeWrapper.DefaultDatabase.VectorManager?.ReconcileRecoveredState(requireNoReservedContexts: true);
                }

                this.replicationOffset = _replicationOffset;

                // Mark this txn run as a read-write session if we are replaying as a replica
                // This is necessary to ensure that the stored procedure can perform write operations if needed
                clusterProvider.replicationManager.aofProcessor.SetInternalWriteSession();

                return this.replicationOffset;
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, $"{nameof(TryReplicaDisklessRecovery)}");
                errorMessage = Encoding.ASCII.GetBytes(ex.Message);
                return AofAddress.Create(clusterProvider.serverOptions.AofPhysicalSublogCount, -1);
            }
            finally
            {
                // Done with recovery at this point
                EndRecovery(RecoveryStatus.CheckpointRecoveredAtReplica, downgradeLock: false);
            }
        }
    }
}