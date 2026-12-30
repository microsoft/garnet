// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster.Server.Replication;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager : IDisposable
    {
        public ReceiveCheckpointHandler recvCheckpointHandler = null;

        /// <summary>
        /// Startup opt-in sampled once for this manager. The factory returns null without allocating a
        /// recorder unless enabled; all disk-based sessions share the resulting manager-lifetime instance.
        /// </summary>
        internal readonly ReplicaBenchmarkTiming BenchmarkTiming;

        CheckpointEntry cEntry;

        /// <summary>
        /// Try initiate replicate attach
        /// </summary>
        /// <param name="session">ClusterSession for this connection.</param>
        /// <param name="options">Options for the sync.</param>
        /// <returns>A boolean indicating whether replication initiation was successful, paired with an error message if not.</returns>
        public async Task<(bool Success, ReadOnlyMemory<byte> ErrorMessage)> TryReplicateDiskbasedSyncAsync(
            ClusterSession session,
            ReplicateSyncOptions options)
        {
            ReadOnlyMemory<byte> errorMessage = default;
            try
            {
                session?.ReleaseCurrentEpoch();
                logger?.LogTrace("CLUSTER REPLICATE {nodeid}", options.NodeId);
                // Update the configuration to make this node a replica of provided nodeId
                if (options.TryAddReplica)
                {
                    var (success, error) = await clusterProvider.clusterManager.TryAddReplicaAsync(options.NodeId, options.Force, options.UpgradeLock, logger: logger).ConfigureAwait(false); ;
                    if (!success)
                    {
                        return (false, error);
                    }
                }

                // Create or update timestamp manager for sharded log if needed
                storeWrapper.appendOnlyFile.CreateOrUpdateKeySequenceManager();

                // Wait for threads to agree
                if (session != null)
                {
                    await clusterProvider.BumpAndWaitForEpochTransitionAsync().ConfigureAwait(false);
                }

                // Initiate remote checkpoint retrieval
                if (options.Background)
                {
                    logger?.LogInformation("Initiating background checkpoint retrieval");
                    _ = ReplicaSyncAttachTaskAsync(options.UpgradeLock, forceAsync: true);
                }
                else
                {
                    logger?.LogInformation("Initiating foreground checkpoint retrieval");
                    var resp = await ReplicaSyncAttachTaskAsync(options.UpgradeLock, forceAsync: false).ConfigureAwait(false);
                    if (resp != null)
                    {
                        errorMessage = Encoding.ASCII.GetBytes(resp);
                        return (false, errorMessage);
                    }
                }

                return (true, default);
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, $"{nameof(TryReplicateDiskbasedSyncAsync)}");
                return (false, errorMessage);
            }
            finally
            {
                session?.AcquireCurrentEpoch();
            }

            async Task<string> ReplicaSyncAttachTaskAsync(bool downgradeLock, bool forceAsync)
            {
                if (forceAsync)
                {
                    await Task.Yield();
                }

                Debug.Assert(IsRecovering);
                GarnetClientSession gcs = null;
                var restoredPrimary = false;
                var attachId = Guid.NewGuid();
                Exception attachFailure = null;
                resetHandler ??= new CancellationTokenSource();
                try
                {
                    // Immediately try to connect to a primary, so we FAIL
                    // before resetting our local data
                    var current = clusterProvider.clusterManager.CurrentConfig;
                    var (address, port) = current.GetLocalNodePrimaryAddress();

                    if (address == null || port == -1)
                    {
                        var errorMsg = Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_NOT_ASSIGNED_PRIMARY_ERROR);
                        logger?.LogError("{msg}", errorMsg);
                        return errorMsg;
                    }

                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ctsRepManager.Token, resetHandler.Token);
                    gcs = new(
                        new IPEndPoint(IPAddress.Parse(address), port),
                        clusterProvider.replicationManager.GetIRSNetworkBufferSettings,
                        clusterProvider.replicationManager.GetNetworkPool,
                        tlsOptions: clusterProvider.serverOptions.TlsOptions?.TlsClientOptions,
                        authUsername: clusterProvider.ClusterUsername,
                        authPassword: clusterProvider.ClusterPassword,
                        clientName: ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.ReplicaAttach, attachId));
                    await gcs.ConnectAsync((int)clusterProvider.serverOptions.ReplicaSyncTimeout.TotalMilliseconds, linkedCts.Token).ConfigureAwait(false);

                    // Reset background replay iterator if this node was a replica
                    clusterProvider.replicationManager.ResetReplicaReplayDriverStore();

                    // Remove aofSync tasks if this node was a primary
                    aofSyncDriverStore.Reset();

                    // Reset replication offset
                    replicationOffset.SetValue(0);

                    // Reset the database in preparation for connecting to primary.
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

                    // Suspend background tasks that may interfere with AOF
                    await storeWrapper.SuspendPrimaryOnlyTasksAsync().ConfigureAwait(false);
                    ExceptionInjectionHelper.TriggerException(ExceptionInjectionType.Replication_Fail_After_Primary_Task_Drain);

                    // Send request to primary
                    //      Primary will initiate background task and start sending checkpoint data
                    //
                    // Replica waits for retrieval to complete before moving forward to recovery
                    //      Retrieval completion coordinated by remoteCheckpointRetrievalCompleted
                    recvCheckpointHandler = new ReceiveCheckpointHandler(clusterProvider, logger);

                    var nodeId = current.LocalNodeId;
                    cEntry = GetLatestCheckpointEntryFromDisk();
                    logger?.LogCheckpointEntry(LogLevel.Information, nameof(ReplicaSyncAttachTaskAsync), cEntry);

                    await storeWrapper.RecoverAOFAsync().ConfigureAwait(false);
                    logger?.LogInformation("InitiateReplicaSync: AOF BeginAddress:{beginAddress} AOF TailAddress:{tailAddress}", storeWrapper.appendOnlyFile.Log.BeginAddress, storeWrapper.appendOnlyFile.Log.TailAddress);

                    var beginAddress = storeWrapper.appendOnlyFile.Log.BeginAddress;
                    var tailAddress = storeWrapper.appendOnlyFile.Log.TailAddress;

                    // 1. Primary will signal checkpoint send complete
                    // 2. Replica will receive signal and recover checkpoint, initialize AOF
                    // 3. Replica signals recovery complete (here cluster replicate will return to caller)
                    // 4. Replica responds with aofStartAddress sync
                    // 5. Primary will initiate aof sync task
                    // 6. Primary releases checkpoint
                    // Exception injection point for testing cluster reset during disk-based replication
                    _ = OpenReplicaRecovery(attachId);
                    await ExceptionInjectionHelper.ResetAndWaitAsync(ExceptionInjectionType.Replication_InProgress_During_DiskBased_Replica_Attach_Sync).WaitAsync(storeWrapper.runtimeConfig.GetTimeSpan(ServerConfigType.REPL_ATTACH_TIMEOUT), linkedCts.Token).ConfigureAwait(false);
                    var resp = await gcs.ExecuteClusterInitiateReplicaSync(
                        nodeId,
                        PrimaryReplId,
                        cEntry.ToByteArray(),
                        beginAddress.Span,
                        tailAddress.Span).WaitAsync(storeWrapper.runtimeConfig.GetTimeSpan(ServerConfigType.REPL_ATTACH_TIMEOUT), linkedCts.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    attachFailure = ex;
                    if (ex is TimeoutException)
                        ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Attach_Timeout);
                    logger?.LogError(ex, "An error occurred at ReplicationManager.RetrieveStoreCheckpoint");

                    restoredPrimary = options.AllowReplicaResetOnFailure;

                    return ex.Message;
                }
                finally
                {
#if DEBUG
                    await ExceptionInjectionHelper.ResetAndWaitAsync(ExceptionInjectionType.Replication_Pause_Diskbased_Attach_Cleanup).ConfigureAwait(false);
#endif
                    await DrainReplicaRecoveryAsync(attachId, attachFailure).ConfigureAwait(false);
                    try
                    {
                        recvCheckpointHandler?.Dispose();
                        recvCheckpointHandler = null;
                        gcs?.Dispose();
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

        /// <summary>
        /// Check if device needs to be initialized with a specifi segment size depending on the checkpoint file type
        /// </summary>
        /// <param name="type">Checkpoint type</param>
        /// <param name="serverOptions">Server options to acquire segment bit counts</param>
        /// <returns>A tuple indicating whether to initialize and, if so, the segment size bits</returns>
        public static (bool shouldInitialize, int segmentSizeBits) ShouldInitialize(CheckpointFileType type, GarnetServerOptions serverOptions)
        {
            return type switch
            {
                CheckpointFileType.STORE_HLOG or CheckpointFileType.STORE_SNAPSHOT => (true, serverOptions.SegmentSizeBits()),
                CheckpointFileType.STORE_HLOG_OBJ or CheckpointFileType.STORE_SNAPSHOT_OBJ => (true, serverOptions.ObjectLogSegmentSizeBits()),
                _ => (false, 0)
            };
        }

        /// <summary>
        /// Get an IDevice that is also initialized if needed
        /// </summary>
        /// <param name="token"></param>
        /// <param name="type"></param>
        /// <returns></returns>
        public IDevice CreateCheckpointDevice(Guid token, CheckpointFileType type)
        {
            var device = type switch
            {
                CheckpointFileType.STORE_HLOG => GetStoreHLogDevice(isObj: false),
                CheckpointFileType.STORE_HLOG_OBJ => GetStoreHLogDevice(isObj: true),
                _ => clusterProvider.ReplicationLogCheckpointManager.GetDevice(type, token),
            };

            var (shouldInitialize, segmentSizeBits) = ShouldInitialize(type, clusterProvider.serverOptions);
            if (shouldInitialize)
                device.Initialize(segmentSize: 1L << segmentSizeBits);
            return device;

            IDevice GetStoreHLogDevice(bool isObj)
            {
                var opts = clusterProvider.serverOptions;
                if (opts.EnableStorageTier)
                {
                    var LogDir = !string.IsNullOrEmpty(opts.LogDir) ? opts.LogDir : Directory.GetCurrentDirectory();
                    var logFactory = opts.GetInitializedDeviceFactory(LogDir);

                    // Cluster mode permits only the default database, so the log devices are always database 0's
                    return logFactory.Get(GarnetServerOptions.GetHybridLogFileDescriptor(dbId: 0, isObj));
                }
                return null;
            }
        }

        /// <summary>
        /// Process request from primary to start recovery process from the retrieved checkpoint.
        /// </summary>
        /// <param name="recoverStoreFromToken"></param>
        /// <param name="replayAOFMap"></param>
        /// <param name="primaryReplicationId"></param>
        /// <param name="remoteCheckpoint"></param>
        /// <param name="beginAddress"></param>
        /// <param name="recoveredReplicationOffset"></param>
        /// <param name="errorMessage"></param>
        /// <returns></returns>
        public AofAddress TryReplicaDiskbasedRecovery(
            bool recoverStoreFromToken,
            ulong replayAOFMap,
            string primaryReplicationId,
            CheckpointEntry remoteCheckpoint,
            in AofAddress beginAddress,
            ref AofAddress recoveredReplicationOffset,
            out ReadOnlySpan<byte> errorMessage)
        {
            // This local phase covers checkpoint recovery, requested replay and replication-state setup.
            // It excludes subsequent live AOF catch-up and the benchmark's post-attach visibility marker.
            var recoveryStarted = BenchmarkTiming == null ? 0 : Stopwatch.GetTimestamp();
            try
            {
                errorMessage = [];
                UpdateLastPrimarySyncTime();

                logger?.LogInformation("Replica Recover Store: {storeVersion}>[{sIndexToken} {sHlogToken}]",
                    remoteCheckpoint.metadata.storeVersion,
                    remoteCheckpoint.metadata.storeIndexToken,
                    remoteCheckpoint.metadata.storeHlogToken);

#pragma warning disable VSTHRD002 // The replica-recovery RESP path is synchronous and must complete before sending a response.
                storeWrapper.RecoverCheckpointAsync(
                    replicaRecover: true,
                    recoverStoreFromToken,
                    remoteCheckpoint.metadata).AsTask().GetAwaiter().GetResult();
#pragma warning restore VSTHRD002

                if (replayAOFMap > 0)
                {
#if DEBUG
                    ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_Before_Diskbased_Aof_Replay);
#endif
                    logger?.LogError("ReplicaRecover: replay local AOF from {beginAddress} until {recoveredReplicationOffset}", beginAddress, recoveredReplicationOffset);
                    var replayUntil = recoveredReplicationOffset;
                    for (var sublogIdx = 0; sublogIdx < recoveredReplicationOffset.Length; sublogIdx++)
                        replayUntil[sublogIdx] = (((1UL) << sublogIdx) > 0) ? recoveredReplicationOffset[sublogIdx] : beginAddress[sublogIdx];
                    recoveredReplicationOffset = storeWrapper.ReplayAOF(replayUntil);

                    // The primary resumes streaming from the address it asked this replica to recover, so a shorter replay fails the sync
                    if (!recoveredReplicationOffset.EqualsAll(replayUntil))
                        ExceptionUtils.ThrowException(new GarnetException($"Local AOF replay reached {recoveredReplicationOffset} instead of the requested {replayUntil}"));
                }

                logger?.LogInformation("Initializing AOF");
                storeWrapper.appendOnlyFile.Log.Initialize(beginAddress, recoveredReplicationOffset);

                // The primary streams to the new tail. Clear what this replica's AOF holds above it first, so that a later
                // recovery cannot continue from the streamed records into the history they replace.
                if (clusterProvider.serverOptions.AofReplayClearAboveTail)
                    storeWrapper.appendOnlyFile.Log.PrepareToAppend();

                // Before we can use the replication offset, we must wait for queued Vector Set ops to complete
                storeWrapper.DefaultDatabase.VectorManager?.WaitForVectorOperationsToComplete();

                // Before we can use the replication offset, we must wait for queued Vector Set ops to complete
                storeWrapper.DefaultDatabase.VectorManager?.WaitForVectorOperationsToComplete();

                // Finally, advertise that we are caught up to the replication offset
                replicationOffset = recoveredReplicationOffset;
                logger?.LogInformation("ReplicaRecover: ReplicaReplicationOffset = {ReplicaReplicationOffset}", replicationOffset);

                // If checkpoint for main store was send add its token here in preparation for purge later on
                if (recoverStoreFromToken)
                {
                    cEntry.metadata.storeIndexToken = remoteCheckpoint.metadata.storeIndexToken;
                    cEntry.metadata.storeHlogToken = remoteCheckpoint.metadata.storeHlogToken;
                }

                checkpointStore.PurgeAllCheckpointsExceptEntry(cEntry);

                // Initialize in-memory checkpoint store and delete outdated checkpoint entries
                logger?.LogInformation("Initializing CheckpointStore");
                if (!InitializeCheckpointStore())
                    logger?.LogWarning("Failed acquiring latest memory checkpoint metadata at {method}", nameof(TryReplicaDiskbasedRecovery));

                // Update replicationId to mark any subsequent checkpoints as part of this history
                logger?.LogInformation("Updating ReplicationId");
                TryUpdateMyPrimaryReplId(primaryReplicationId);

                // Mark this txn run as a read-write session if we are replaying as a replica
                // This is necessary to ensure that the stored procedure can perform write operations if needed
                clusterProvider.replicationManager.aofProcessor.SetInternalWriteSession();

                // Publish only on success; the recovery-status transition in finally is outside this sample.
                BenchmarkTiming?.RecordRecovery(recoveryStarted);
                return this.replicationOffset;
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, $"{nameof(TryReplicaDiskbasedRecovery)}");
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