// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using Garnet.client;
using Garnet.cluster.Server.Replication;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed unsafe partial class ClusterSession : IClusterSession
    {
        /// <summary>
        /// Implements CLUSTER REPLICAS command
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        private bool NetworkClusterReplicas(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 1 argument
            if (parseState.Count != 1)
            {
                invalidParameters = true;
                return true;
            }

            var nodeId = parseState.GetString(0);
            var replicas = clusterProvider.clusterManager.ListReplicas(nodeId, clusterProvider);

            while (!RespWriteUtils.TryWriteArrayLength(replicas.Count, ref dcurr, dend))
                SendAndReset();

            foreach (var replica in replicas)
            {
                WriteAsciiLargeRespString(replica);
            }

            return true;
        }

        /// <summary>
        /// Implements CLUSTER REPLICATE command
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        private bool NetworkClusterReplicate(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting 1 or 2 arguments
            if (parseState.Count is < 1 or > 2)
            {
                invalidParameters = true;
                return true;
            }

            var background = true;
            var nodeId = parseState.GetString(0);

            if (parseState.Count > 1)
            {
                var backgroundFlagSpan = parseState.GetArgSliceByRef(1).ReadOnlySpan;

                if (backgroundFlagSpan.EqualsUpperCaseSpanIgnoringCase("SYNC"u8))
                    background = false;
                else if (backgroundFlagSpan.EqualsUpperCaseSpanIgnoringCase("ASYNC"u8))
                    background = true;
                else
                {
                    while (!RespWriteUtils.TryWriteError(
                               $"ERR Invalid CLUSTER REPLICATE FLAG ({Encoding.ASCII.GetString(backgroundFlagSpan)}) not valid",
                               ref dcurr, dend))
                        SendAndReset();
                    return true;
                }
            }

            if (!clusterProvider.serverOptions.EnableAOF)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_REPLICATION_AOF_TURNEDOFF, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                ReplicateSyncOptions syncOpts = new(
                    nodeId,
                    Background: background,
                    Force: false,
                    TryAddReplica: true,
                    AllowReplicaResetOnFailure: true,
                    UpgradeLock: false
                );

                // Cannot avoid blocking here we're on the network thread
                var (success, errorMessage) =
                    AsyncUtils.BlockingWait(
                        clusterProvider.serverOptions.ReplicaDisklessSync ?
                            clusterProvider.replicationManager.TryReplicateDisklessSyncAsync(this, syncOpts) :
                            clusterProvider.replicationManager.TryReplicateDiskbasedSyncAsync(this, syncOpts)
                    );

                if (success)
                {
                    while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    while (!RespWriteUtils.TryWriteError(errorMessage.Span, ref dcurr, dend))
                        SendAndReset();
                }
            }

            return true;
        }

        /// <summary>
        /// Implements CLUSTER reserve command (only for internode use).
        /// 
        /// Allows for pre-migration reservation of certain resources.
        /// 
        /// For now, this is only used for Vector Sets.
        /// </summary>
        private bool NetworkClusterReserve(VectorManager vectorManager, out bool invalidParameters)
        {
            if (parseState.Count < 2)
            {
                invalidParameters = true;
                return true;
            }

            var kind = parseState.GetArgSliceByRef(0);
            if (!kind.ReadOnlySpan.EqualsUpperCaseSpanIgnoringCase("VECTOR_SET_CONTEXTS"u8))
            {
                while (!RespWriteUtils.TryWriteError("Unrecognized reservation type"u8, ref dcurr, dend))
                    SendAndReset();

                invalidParameters = false;
                return true;
            }

            if (!parseState.TryGetInt(1, out var numVectorSetContexts) || numVectorSetContexts <= 0)
            {
                invalidParameters = true;
                return true;
            }

            invalidParameters = false;

            var newContexts = vectorManager.ReserveContextsForMigration(ref vectorBasicContext, numVectorSetContexts);

            while (!RespWriteUtils.TryWriteArrayLength(newContexts.Count, ref dcurr, dend))
                SendAndReset();

            foreach (var ctx in newContexts)
            {
                while (!RespWriteUtils.TryWriteInt64AsSimpleString((long)ctx, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// Implements CLUSTER appendlog command (only for internode use)
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterAppendLog"/>
        private bool NetworkClusterAppendLog(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 6 arguments (6-th argument is AOF page parsed later)
            if (parseState.Count > 6 || parseState.Count < 5)
            {
                invalidParameters = true;
                return true;
            }

            if (!IsConnectionBoundToCurrentAttach())
                ExceptionUtils.ThrowException(new GarnetException("aofsync stream does not belong to the current replica attach", LogLevel.Warning, clientResponse: false));

            var nodeId = parseState.GetString(0);

            if (!parseState.TryGetInt(1, out var physicalSublogIdx) ||
                !parseState.TryGetLong(2, allowLeadingZeros: true, out var previousAddress) ||
                !parseState.TryGetLong(3, allowLeadingZeros: true, out var currentAddress) ||
                !parseState.TryGetLong(4, allowLeadingZeros: true, out var nextAddress))
            {
                logger?.LogError("{str}", Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER));
                return true;
            }

            LogPrimaryStream(physicalSublogIdx, previousAddress, currentAddress, nextAddress, logger);

            var currentConfig = clusterProvider.clusterManager.CurrentConfig;
            var localRole = currentConfig.LocalNodeRole;
            var primaryId = currentConfig.LocalNodePrimaryId;
            if (localRole != NodeRole.REPLICA)
            {
                throw new GarnetException("aofsync node not a replica", LogLevel.Error, clientResponse: false);
            }
            else if (!primaryId.Equals(nodeId))
            {
                throw new GarnetException($"aofsync node replicating {primaryId}", LogLevel.Error, clientResponse: false);
            }
            else
            {
                // This is an initialization message
                if (previousAddress == -1 && currentAddress == -1 && nextAddress == -1)
                {
                    if (IsReplicating || (uint)physicalSublogIdx >= (uint)clusterProvider.serverOptions.AofPhysicalSublogCount)
                        throw new GarnetException($"Invalid APPENDLOG stream initialization for physical sublog {physicalSublogIdx}", LogLevel.Error, clientResponse: false);

                    // Suppress resync while the stream group initializes, including when no data follows.
                    IsReplicating = true;
                    if (!clusterProvider.replicationManager.InitializeReplicaReplayDriver(physicalSublogIdx, networkSender, out replicaReplayDriverStore))
                    {
                        IsReplicating = false;
                        replicaReplayDriverStore = null;
                        throw new GarnetException($"Failed to process {nameof(NetworkClusterAppendLog)}: [physicalSublogIdx: {physicalSublogIdx}] Received initialization message but ReplicaReplayDriver is already initialized!", LogLevel.Error, clientResponse: false);
                    }

                    while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                        SendAndReset();
                    return true;
                }

                var sbRecord = parseState.GetArgSliceByRef(5);
                ProcessPrimaryStream(physicalSublogIdx, sbRecord.ToPointer(), sbRecord.Length,
                    previousAddress, currentAddress, nextAddress);
            }

            return true;

            [Conditional("DEBUG")]
            static void LogPrimaryStream(int physicalSublogIdx, long previousAddress, long currentAddress, long nextAddress, ILogger logger)
            {
                var state = new GarnetTestLoggingEvent()
                {
                    Type = GarnetTestLoggingEventType.LogPrimaryStreamType,
                    Message = $"physicalSublogIdx: {physicalSublogIdx}, previousAddress: {previousAddress}, currentAddress: {currentAddress}, nextAddress: {nextAddress}",
                };

                logger?.LogTesting(state);
            }
        }

        /// <summary>
        /// Implements CLUSTER initiate_replica_sync command (only for internode use)
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterInitiateReplicaSync"/>
        private bool NetworkClusterInitiateReplicaSync(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 5 arguments
            if (parseState.Count != 5)
            {
                invalidParameters = true;
                return true;
            }

            if (!TryReadReplicaCheckpoint(2, out var replicaCheckpointEntry))
                return true;

            var replicaNodeId = parseState.GetString(0);
            var replicaAssignedPrimaryId = parseState.GetString(1);

            if (!TryReadAofAddress(3, out var replicaAofBeginAddress) ||
                !TryReadAofAddress(4, out var replicaAofTailAddress))
                return true;

            var beginPrimarySyncTask = clusterProvider.replicationManager.TryBeginDiskbasedSyncAsync(replicaNodeId, replicaAssignedPrimaryId, replicaCheckpointEntry, replicaAofBeginAddress, replicaAofTailAddress, clientAttachId);

            // No choice but to block here, we're on the network thread
            var (success, errorMessage) = AsyncUtils.BlockingWait(beginPrimarySyncTask);

            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_After_Primary_Sync);

            if (!success)
            {
                while (!RespWriteUtils.TryWriteError(errorMessage.Span, ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
            }

            return true;
        }

        /// <summary>
        /// Implements CLUSTER SNAPSHOT_DATA command (only for internode use).
        /// Unified command for receiving both file segments and metadata from a primary.
        /// API: CLUSTER SNAPSHOT_DATA token type startAddress data
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterSnapshotData"/>
        private bool NetworkClusterSnapshotData(out bool invalidParameters)
        {
            invalidParameters = false;

            if (parseState.Count != 4)
            {
                invalidParameters = true;
                return true;
            }

            var fileTokenBytes = parseState.GetArgSliceByRef(0).ReadOnlySpan;

            if (!parseState.TryGetInt(1, out var ckptFileTypeInt) ||
                !parseState.TryGetLong(2, out var startAddress))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            var data = parseState.GetArgSliceByRef(3).ReadOnlySpan;
            var ckptFileType = (CheckpointFileType)ckptFileTypeInt;

            if (!clusterProvider.replicationManager.TryEnterReplicaAttach(clientAttachId, out var attachGuard))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_NO_ACTIVE_CHECKPOINT_TRANSFER, ref dcurr, dend))
                    SendAndReset();
                return true;
            }
            using var attachLease = attachGuard;
#if DEBUG
            ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_Attach_Transfer);
#endif

            var checkpointHandler = clusterProvider.replicationManager.recvCheckpointHandler;
            if (checkpointHandler == null)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_NO_ACTIVE_CHECKPOINT_TRANSFER, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            checkpointHandler.ProcessSnapshotData(new Guid(fileTokenBytes), ckptFileType, startAddress, data);

            // Chunks acknowledge acceptance; the empty end marker waits for all writes and closes the sink.
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// Implements CLUSTER begin_replica_recover (only for internode use)
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterBeginReplicaRecover"/>
        private bool NetworkClusterBeginReplicaRecover(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 6 arguments
            if (parseState.Count != 6)
            {
                invalidParameters = true;
                return true;
            }

            if (!TryReadReplicaCheckpoint(3, out var entry))
                return true;

            if (!parseState.TryGetBool(0, out var recoverStoreFromToken) || !parseState.TryGetLong(1, out var replayAOFMap))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_BOOLEAN, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            var primaryReplicaId = parseState.GetString(2);
            if (!TryReadAofAddress(4, out var beginAddress) ||
                !TryReadAofAddress(5, out var tailAddress))
                return true;

            if (!clusterProvider.replicationManager.TryBeginReplicaRecovery(clientAttachId, out var recovery))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_REPLICA_RECOVERY_REJECTED, ref dcurr, dend))
                    SendAndReset();
                return true;
            }
            using var recoveryGuard = recovery;

#if DEBUG
            ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_At_Begin_Recovery);
#endif
            var replicationOffset = clusterProvider.replicationManager.TryReplicaDiskbasedRecovery(
                recoverStoreFromToken,
                (ulong)replayAOFMap,
                primaryReplicaId,
                entry,
                beginAddress,
                ref tailAddress,
                out var errorMessage);

            if (errorMessage.IsEmpty && !recoveryGuard.TryAuthorizeReply())
            {
                errorMessage = CmdStrings.RESP_ERR_REPLICA_ATTACH_ENDED;
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Ended_Attach_Reply);
            }

            if (errorMessage.IsEmpty)
            {
                while (!RespWriteUtils.TryWriteAsciiBulkString(replicationOffset.ToString(), ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteError(errorMessage, ref dcurr, dend))
                    SendAndReset();
            }

            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_After_Begin_Recovery);
            return true;
        }

        /// <summary>
        /// Implements CLUSTER attach_sync command (only for internode use)
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterAttachSync"/>
        private bool NetworkClusterAttachSync(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 1 arguments
            if (parseState.Count != 1)
            {
                invalidParameters = true;
                return true;
            }

            var checkpointEntryBytes = parseState.GetArgSliceByRef(0).ToArray();
            SyncMetadata syncMetadata;
            try
            {
                syncMetadata = SyncMetadata.FromByteArray(checkpointEntryBytes);
            }
            catch (Exception ex) when (ex is InvalidDataException or EndOfStreamException or ArgumentException or FormatException or OverflowException)
            {
                WriteInvalidReplicationMetadata(ex);
                return true;
            }

            var attachId = clientAttachId;

            ReplicationManager.ReplicaRecoveryGuard recovery = default;
            if (syncMetadata.originNodeRole != NodeRole.REPLICA &&
                !clusterProvider.replicationManager.TryBeginReplicaRecovery(attachId, out recovery))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_REPLICA_RECOVERY_REJECTED, ref dcurr, dend))
                    SendAndReset();
                return true;
            }
            using var recoveryGuard = recovery;
#if DEBUG
            if (syncMetadata.originNodeRole != NodeRole.REPLICA)
                ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_At_Begin_Recovery);
#endif

            ReadOnlySpan<byte> errorMessage;
            var replicationOffset = AofAddress.Create(clusterProvider.serverOptions.AofPhysicalSublogCount, -1);
            if (syncMetadata.originNodeRole == NodeRole.REPLICA)
            {
                var attachTask = clusterProvider.replicationManager.TryBeginDisklessSyncAsync(syncMetadata, attachId);

                // Must block here because we're on the network thread
                var (_, err) = AsyncUtils.BlockingWait(attachTask);
                errorMessage = err.Span;
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_After_Primary_Sync);
            }
            else
                replicationOffset = clusterProvider.replicationManager.TryReplicaDisklessRecovery(syncMetadata, out errorMessage);

            if (syncMetadata.originNodeRole != NodeRole.REPLICA && errorMessage.IsEmpty && !recoveryGuard.TryAuthorizeReply())
            {
                errorMessage = CmdStrings.RESP_ERR_REPLICA_ATTACH_ENDED;
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Ended_Attach_Reply);
            }

            if (errorMessage.IsEmpty)
            {
                while (!RespWriteUtils.TryWriteAsciiBulkString(replicationOffset.ToString(), ref dcurr, dend))
                    SendAndReset();
            }
            else
            {
                while (!RespWriteUtils.TryWriteError(errorMessage, ref dcurr, dend))
                    SendAndReset();
            }

            if (syncMetadata.originNodeRole != NodeRole.REPLICA)
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_After_Begin_Recovery);
            return true;
        }

        /// <summary>
        /// Check that an AOF stream connection belongs to the current attach. Untagged connections are accepted.
        /// </summary>
        bool IsConnectionBoundToCurrentAttach()
            => clientAttachId is not Guid attachId || clusterProvider.replicationManager.IsCurrentReplicaAttach(attachId);

        bool TryReadAofAddress(int index, out AofAddress address, bool serialized = false)
        {
            try
            {
                var argument = parseState.GetArgSliceByRef(index);
                address = serialized ? AofAddress.FromByteArray(argument.ToArray()) : AofAddress.FromSpan(argument.Span);
                if (address.Length != clusterProvider.serverOptions.AofPhysicalSublogCount)
                    throw new InvalidDataException("AOF address length does not match the configured sublog count.");
                return true;
            }
            catch (Exception ex) when (ex is InvalidDataException or EndOfStreamException or ArgumentException)
            {
                address = default;
                WriteInvalidReplicationMetadata(ex);
                return false;
            }
        }

        bool TryReadReplicaCheckpoint(int index, out CheckpointEntry entry)
        {
            try
            {
                entry = CheckpointEntry.FromByteArray(parseState.GetArgSliceByRef(index).ToArray());
                return true;
            }
            catch (Exception ex) when (ex is InvalidDataException or EndOfStreamException or ArgumentException or FormatException or OverflowException)
            {
                entry = null;
                WriteInvalidReplicationMetadata(ex);
                return false;
            }
        }

        void WriteInvalidReplicationMetadata(Exception exception)
        {
            logger?.LogWarning(exception, "Invalid replication metadata");
            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_INVALID_REPLICATION_METADATA, ref dcurr, dend))
                SendAndReset();
        }

        /// <summary>
        /// Implements CLUSTER SYNC
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.cluster.SnapshotIteratorManager"/>
        /// <seealso cref="M:Garnet.cluster.ReplicaSyncSession.TryWriteRecordSpan"/>        
        /// <seealso cref="M:Garnet.client.GarnetClientSession.SetClusterSyncHeader"/>
        private bool NetworkClusterSync(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 2 arguments
            if (parseState.Count != 2)
            {
                invalidParameters = true;
                return true;
            }

            if (!clusterProvider.replicationManager.TryEnterReplicaAttach(clientAttachId, out var attachGuard))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_REPLICA_RECOVERY_REJECTED, ref dcurr, dend))
                    SendAndReset();
                return true;
            }
            using var attachLease = attachGuard;
#if DEBUG
            ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_Attach_Transfer);
#endif

            var payload = parseState.GetArgSliceByRef(1);
            ReadOnlySpan<byte> response;
            if (ProcessSyncPayload(payload.ToPointer(), payload.Length))
            {
                response = CmdStrings.RESP_OK;
            }
            else
            {
                chunkedRecordReassembler?.Reset();
                logger?.LogError("Failed to apply sync batch");
                response = "-ERR Failed to apply sync batch\r\n"u8;
            }

            while (!RespWriteUtils.TryWriteDirect(response, ref dcurr, dend))
                SendAndReset();

            return true;

            static bool IsSyncDecodeException(Exception ex)
                => ex is TsavoriteException
                    or GarnetException { Panic: false }
                    or InvalidDataException
                    or EndOfStreamException
                    or ArgumentException
                    or FormatException
                    or OverflowException;

            bool ProcessSyncPayload(byte* payloadPtr, int payloadLength)
            {
                if (payloadLength < sizeof(int))
                    return false;

                var payloadEndPtr = payloadPtr + payloadLength;
                var recordCount = *(int*)payloadPtr;
                payloadPtr += sizeof(int);
                if (recordCount < 0)
                    return false;

                var i = 0;

                TrackImportProgress(recordCount, recordCount == 0);
                var storeWrapper = clusterProvider.storeWrapper;
                var vectorManager = storeWrapper.DefaultDatabase.VectorManager;
                var transientObjectIdMap = storeWrapper.store.Log.TransientObjectIdMap;

                DiskLogRecord diskLogRecord = default;
                try
                {
                    while (i < recordCount)
                    {
                        if (payloadPtr >= payloadEndPtr)
                            return false;
                        var kind = (MigrationRecordSpanType)(*payloadPtr);
                        payloadPtr++;

                        if (kind == MigrationRecordSpanType.LogRecord)
                        {
                            if (!RespReadUtils.GetSerializedRecordSpan(out var recordSpan, ref payloadPtr, payloadEndPtr))
                                return false;

                            try
                            {
                                diskLogRecord = DiskLogRecord.Deserialize(recordSpan, storeWrapper.GarnetObjectSerializer, transientObjectIdMap, storeWrapper.storeFunctions);
                            }
                            catch (Exception ex) when (IsSyncDecodeException(ex))
                            {
                                logger?.LogWarning(ex, "Invalid CLUSTER SYNC record payload");
                                return false;
                            }

                            // Streamed records carry the primary's native handle and bypass the RMW path that maintains the context reservation
                            vectorManager?.SanitizeAndTrackIngestedRecordIfApplicable(ref diskLogRecord);

                            _ = clusterProvider.replicationManager.AofProcessor.ApplySnapshotRecord(in diskLogRecord);
                            storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                            diskLogRecord.Dispose();
                            diskLogRecord = default; // prevent double-trigger in catch
                        }
                        else if (kind == MigrationRecordSpanType.ChunkedLogRecord)
                        {
                            // A record too large for one send buffer arrives as chunks (possibly across commands):
                            // [int chunkLength | continuation][chunk bytes]. GetSerializedRecordSpan cannot read these because the
                            // continuation flag makes the length read as negative.
                            if (payloadEndPtr - payloadPtr < sizeof(int))
                                return false;
                            var rawChunkLength = *(int*)payloadPtr;
                            payloadPtr += sizeof(int);
                            var moreChunksFollow = (rawChunkLength & ChunkedRecordConstants.ContinuationFlag) != 0;
                            var chunkLength = rawChunkLength & ~ChunkedRecordConstants.ContinuationFlag;
                            if (chunkLength < 0 || chunkLength > payloadEndPtr - payloadPtr)
                                return false;
                            var chunkSpan = new ReadOnlySpan<byte>(payloadPtr, chunkLength);
                            payloadPtr += chunkLength;

                            chunkedRecordReassembler ??= new();
                            bool chunkComplete;
                            try
                            {
                                chunkComplete = chunkedRecordReassembler.Append(chunkSpan, moreChunksFollow);
                            }
                            catch (Exception ex) when (IsSyncDecodeException(ex))
                            {
                                logger?.LogWarning(ex, "Invalid CLUSTER SYNC chunked record payload");
                                return false;
                            }

                            if (chunkComplete)
                            {
                                // The reassembler owns the inline buffer; pin it while the record it backs is used.
                                fixed (byte* headerPtr = chunkedRecordReassembler.InlineBuffer)
                                {
                                    try
                                    {
                                        diskLogRecord = CompleteChunkedRecordReassembly(headerPtr, storeWrapper, transientObjectIdMap);
                                    }
                                    catch (Exception ex) when (IsSyncDecodeException(ex))
                                    {
                                        logger?.LogWarning(ex, "Invalid CLUSTER SYNC reassembled record payload");
                                        return false;
                                    }

                                    // Streamed records carry the primary's native handle and bypass the RMW path that maintains the context reservation
                                    vectorManager?.SanitizeAndTrackIngestedRecordIfApplicable(ref diskLogRecord);

                                    _ = clusterProvider.replicationManager.AofProcessor.ApplySnapshotRecord(in diskLogRecord);
                                    storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                                    diskLogRecord.Dispose();
                                    diskLogRecord = default; // prevent double-trigger in catch
                                }
                                chunkedRecordReassembler.Reset();
                            }
                        }
                        else
                        {
                            logger?.LogWarning("Unexpected {TypeName}: {Kind}", nameof(MigrationRecordSpanType), kind);
                            return false;
                        }

                        i++;
                    }
                }
                catch
                {
                    // Dispose the diskLogRecord if there was an exception in SET
                    if (diskLogRecord.IsSet)
                    {
                        storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                        diskLogRecord.Dispose();
                    }
                    chunkedRecordReassembler?.Reset();
                    throw;
                }

                return payloadPtr == payloadEndPtr;
            }
        }

        /// <summary>
        /// Implements CLUSTER FLUSHALL
        /// </summary>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.cluster.ReplicaSyncSession.IssueFlushAllAsync"/>
        private bool NetworkClusterFlushAll(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 0 arguments
            if (parseState.Count != 0)
            {
                invalidParameters = true;
                return true;
            }

            if (!clusterProvider.replicationManager.TryEnterReplicaAttach(clientAttachId, out var attachGuard))
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_REPLICA_RECOVERY_REJECTED, ref dcurr, dend))
                    SendAndReset();
                return true;
            }
            using var attachLease = attachGuard;
#if DEBUG
            ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Replication_Pause_Attach_Transfer);
#endif

            if (clusterProvider.IsReplica())
                clusterProvider.storeWrapper.ResetForFullSync();
            else
                clusterProvider.storeWrapper.FlushAllDatabases(unsafeTruncateLog: false);

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// Implements an in-band CLUSTER ADVANCE_TIME pulse for one physical sublog.
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <seealso cref="M:Garnet.client.GarnetClientSession.ExecuteClusterAdvanceTime"/>
        private bool NetworkClusterAdvanceTime(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 2
            if (parseState.Count != 2)
            {
                invalidParameters = true;
                return true;
            }

            if (!parseState.TryGetInt(0, out var physicalSublogIdx) ||
                !parseState.TryGetLong(1, out var sequenceNumber))
            {
                logger?.LogError("{str}", Encoding.ASCII.GetString(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER));
                return true;
            }

            if (physicalSublogIdx < 0 || physicalSublogIdx >= clusterProvider.serverOptions.AofPhysicalSublogCount)
                return true;
            if (clusterProvider.replicationManager.CannotStreamAOF || !IsConnectionBoundToCurrentAttach())
                return true;

            // The pulse is meaningful only on the APPENDLOG session that established this driver
            // store; routing it globally would lose its ordering relative to that sublog stream.
            replicaReplayDriverStore?.GetReplayDriver(physicalSublogIdx)?.SignalTimeAdvance(sequenceNumber);
            return true;
        }

        /// <summary>
        /// Implements CLUSTER MLOG_KEY_TIME command.
        /// If node is replica, it returns the sequence number associated with the provided key otherwise the latest sequence number as generated by the sequence number generator.
        /// For nodes configured with single log it returns an error.
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        private bool NetworkClusterMlogKeyTime(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting 1 or 2 arguments (key and optional FRONTIER)
            if (parseState.Count < 1 || parseState.Count > 2)
            {
                invalidParameters = true;
                return true;
            }

            // Check if multi-log is enabled
            if (!clusterProvider.serverOptions.MultiLogEnabled)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_MULTI_LOG_DISABLED, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            var sbKey = parseState.GetArgSliceByRef(0).Span;

            long sequenceNumber;
            // Return sequence number for the specific key
            // Check if this node is a replica
            if (!clusterProvider.clusterManager.CurrentConfig.IsPrimary)
            {
                var getFrontier = parseState.Count == 2 ? parseState.GetBool(1) : false;
                // Get sequence number from the replay state
                var sn = clusterProvider.storeWrapper.appendOnlyFile.readConsistencyManager?.GetKeySequenceNumber(sbKey, getFrontier);
                sequenceNumber = sn.GetValueOrDefault(-1);
            }
            else
            {
                // Get sequence number from the primary's sequence number generator
                sequenceNumber = clusterProvider.storeWrapper.appendOnlyFile.seqNumGen.GetSequenceNumber();
            }
            while (!RespWriteUtils.TryWriteInt64(sequenceNumber, ref dcurr, dend))
                SendAndReset();

            return true;
        }
    }
}