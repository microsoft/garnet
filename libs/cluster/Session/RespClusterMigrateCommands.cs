// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed unsafe partial class ClusterSession : IClusterSession
    {
        long lastLog = 0;
        long totalKeyCount = 0;

        // Per-connection reassembly state for MigrationRecordSpanType.ChunkedLogRecord records whose chunks may span commands.
        ChunkedRecordReassembler chunkedRecordReassembler;

        /// <summary>
        /// Complete a reassembled <see cref="MigrationRecordSpanType.ChunkedLogRecord"/>. A non-inline object value is streamed
        /// from a <see cref="System.Buffers.ReadOnlySequence{T}"/> and deserialized with the object serializer (so it can exceed
        /// 2 GB), returned pre-deserialized alongside the small inline+key header; every other record is returned as one
        /// contiguous buffer. Returns true when the record has a streamed object value.
        /// </summary>
        /// <summary>
        /// Build the <see cref="DiskLogRecord"/> for a completed chunked record from the pieces reassembled by
        /// <see cref="chunkedRecordReassembler"/>: a fully-inline record from its contiguous inline buffer, else the inline portion
        /// plus the pre-populated overflow key/value and/or the streamed (now deserialized) object value.
        /// <paramref name="headerPtr"/> must point at the pinned inline buffer (<see cref="ChunkedRecordReassembler.InlineBuffer"/>)
        /// and remain pinned while the returned record is used.
        /// </summary>
        unsafe DiskLogRecord CompleteChunkedRecordReassembly(byte* headerPtr, StoreWrapper storeWrapper, ObjectIdMap transientObjectIdMap)
        {
            var reassembler = chunkedRecordReassembler;
            var headerSpan = PinnedSpanByte.FromPinnedPointer(headerPtr, reassembler.InlineSize);
            if (reassembler.RecordIsInline)
                return DiskLogRecord.Deserialize(headerSpan, storeWrapper.GarnetObjectSerializer, transientObjectIdMap, storeWrapper.storeFunctions);

            // Non-inline: deserialize the streamed object value (if any) from its chunks, then assign the pre-populated pieces.
            IHeapObject valueObject = null;
            if (reassembler.IsObjectValue)
                valueObject = (IHeapObject)storeWrapper.GarnetObjectSerializer.Deserialize(reassembler.ObjectValueSequence());

            return DiskLogRecord.CompleteDeserializeChunkedRecord(headerSpan, reassembler.KeyOverflow, reassembler.ValueOverflow,
                valueObject, transientObjectIdMap);
        }

        /// <summary>
        /// Logging of migrate session status
        /// </summary>
        /// <param name="keyCount"></param>
        /// <param name="completed"></param>
        private void TrackImportProgress(int keyCount, bool completed = false)
        {
            totalKeyCount += keyCount;
            var duration = TimeSpan.FromTicks(Stopwatch.GetTimestamp() - lastLog);
            if (completed || lastLog == 0 || duration >= clusterProvider.storeWrapper.loggingFrequency)
            {
                logger?.LogTrace("[{op}]: totalKeyCount:({totalKeyCount})", completed ? "COMPLETED" : "IMPORTING", totalKeyCount.ToString("N0"));
                lastLog = Stopwatch.GetTimestamp();
            }
        }

        /// <summary>
        /// Implements CLUSTER MIGRATE command (only for internode use)
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        /// <exception cref="Exception"></exception>
        private bool NetworkClusterMigrate(out bool invalidParameters)
        {
            invalidParameters = false;

            // Expecting exactly 4 arguments
            if (parseState.Count != 4)
            {
                invalidParameters = true;
                return true;
            }

            var replace = parseState.GetArgSliceByRef(1).ReadOnlySpan;
            var vectorSet = parseState.GetArgSliceByRef(2).ReadOnlySpan;
            var payloadStartPtr = parseState.GetArgSliceByRef(3).ToPointer();
            var lastParam = parseState.GetArgSliceByRef(parseState.Count - 1);

            var payloadEndPtr = lastParam.ToPointer() + lastParam.Length;

            var replaceOption = replace.EqualsUpperCaseSpanIgnoringCase("T"u8);
            var vectorSetOption = vectorSet.EqualsUpperCaseSpanIgnoringCase("T"u8);

            // Consume the receive buffer synchronously; reassemblers own any fragments retained across commands.
            var applied = Process(basicGarnetApi, new ReadOnlySpan<byte>(payloadStartPtr, (int)(payloadEndPtr - payloadStartPtr)), replaceOption, vectorSetOption);

            bool Process(BasicGarnetApi basicGarnetApi, ReadOnlySpan<byte> input, bool replaceOption, bool vectorSetOption)
            {
                if (input.Length < sizeof(int))
                    return false;
                var currentConfig = clusterProvider.clusterManager.CurrentConfig;
                byte migrateState = 0;

                fixed (byte* ptr = input)
                {
                    var payloadPtr = ptr;
                    var payloadEndPtr = ptr + input.Length;

                    var keyCount = *(int*)payloadPtr;
                    payloadPtr += sizeof(int);
                    if (keyCount < 0)
                        return false;
                    var i = 0;

                    TrackImportProgress(keyCount, keyCount == 0);
                    var storeWrapper = clusterProvider.storeWrapper;
                    var transientObjectIdMap = storeWrapper.store.Log.TransientObjectIdMap;

                    DiskLogRecord diskLogRecord = default;
                    try
                    {
                        if (vectorSetOption)
                        {
                            // Vector Sets need special handling
                            while (i < keyCount)
                            {
                                if (payloadPtr >= payloadEndPtr)
                                    return false;
                                var kind = (MigrationRecordSpanType)(*payloadPtr);
                                payloadPtr++;

                                if (!RespReadUtils.GetSerializedRecordSpan(out var payloadRaw, ref payloadPtr, payloadEndPtr))
                                    return false;

                                if (kind != MigrationRecordSpanType.VectorSetIndex)
                                    throw new InvalidOperationException($"Unexpected {nameof(MigrationRecordSpanType)}: {kind}");

                                var payload = payloadRaw.ReadOnlySpan;

                                VectorManager.DeserializeMigratedIndexKey(payload, out var keyBytes, out var valueBytes, out var expiration);

                                var slot = HashSlotUtils.HashSlot(keyBytes);
                                if (!currentConfig.IsImportingSlot(slot)) // Slot is not in importing state
                                {
                                    migrateState = 1;
                                }

                                // An error has occurred
                                if (migrateState > 0)
                                {
                                    i++;
                                    continue;
                                }

                                clusterProvider.storeWrapper.DefaultDatabase.VectorManager.HandleMigratedIndexKey(clusterProvider.storeWrapper.DefaultDatabase, clusterProvider.storeWrapper, keyBytes, valueBytes, expiration);
                                i++;
                            }
                        }
                        else
                        {
                            while (i < keyCount)
                            {
                                if (payloadPtr >= payloadEndPtr)
                                    return false;
                                var kind = (MigrationRecordSpanType)(*payloadPtr);
                                payloadPtr++;

                                if (kind == MigrationRecordSpanType.ChunkedLogRecord)
                                {
                                    // A record too large for one send buffer arrives as chunks (possibly across commands):
                                    // [int chunkLength | continuation][chunk bytes]. GetSerializedRecordSpan cannot read these
                                    // because the continuation flag makes the length read as negative.
                                    if (payloadPtr + sizeof(int) > payloadEndPtr)
                                        return false;
                                    var rawChunkLength = *(int*)payloadPtr;
                                    payloadPtr += sizeof(int);
                                    var moreChunksFollow = (rawChunkLength & ChunkedRecordConstants.ContinuationFlag) != 0;
                                    var chunkLength = rawChunkLength & ~ChunkedRecordConstants.ContinuationFlag;
                                    if (chunkLength < 0 || payloadPtr + chunkLength > payloadEndPtr)
                                        return false;
                                    var chunkSpan = new ReadOnlySpan<byte>(payloadPtr, chunkLength);
                                    payloadPtr += chunkLength;

                                    // An error has occurred; keep consuming chunks but do not process.
                                    if (migrateState > 0)
                                    {
                                        chunkedRecordReassembler?.Reset();
                                        i++;
                                        continue;
                                    }

                                    chunkedRecordReassembler ??= new();
                                    if (chunkedRecordReassembler.Append(chunkSpan, moreChunksFollow))
                                    {
                                        // The reassembler owns the inline buffer; pin it while the record it backs is used.
                                        fixed (byte* headerPtr = chunkedRecordReassembler.InlineBuffer)
                                        {
                                            diskLogRecord = CompleteChunkedRecordReassembly(headerPtr, storeWrapper, transientObjectIdMap);

                                            var slot = HashSlotUtils.HashSlot(diskLogRecord.Key);
                                            if (!currentConfig.IsImportingSlot(slot) || diskLogRecord.RecordType != 0) // Slot is not in importing state, or not a basic log record
                                            {
                                                migrateState = 1;
                                            }
                                            else
                                            {
                                                // Set if key replace flag is set or key does not exist
                                                var keySlice = PinnedSpanByte.FromPinnedSpan(diskLogRecord.Key);
                                                if (replaceOption || !Exists(keySlice))
                                                {
                                                    _ = basicGarnetApi.SET(in diskLogRecord);
                                                    storeWrapper.NotifyModulesOfMigratedKey(diskLogRecord.Key);
                                                }
                                            }

                                            storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                                            diskLogRecord.Dispose();
                                            diskLogRecord = default; // prevent double-trigger in finally
                                        }
                                        chunkedRecordReassembler.Reset();
                                    }

                                    i++;
                                    continue;
                                }

                                if (!RespReadUtils.GetSerializedRecordSpan(out var payloadRaw, ref payloadPtr, payloadEndPtr))
                                    return false;

                                // An error has occurred
                                if (migrateState > 0)
                                {
                                    i++;
                                    continue;
                                }

                                // Protocol enforcement: while receiving a RangeIndex stream, only SerializedRangeIndexStream records are valid
                                if (clusterProvider.serverOptions.EnableRangeIndexPreview && rangeIndexMigrationState.IsReceiving && kind != MigrationRecordSpanType.SerializedRangeIndexStream)
                                {
                                    logger?.LogError("Protocol violation: expected SerializedRangeIndexStream continuation after {ChunkCount} chunks, got {Kind}", rangeIndexMigrationState.CurrentChunkCount, kind);
                                    migrateState = 1;
                                    i++;
                                    continue;
                                }

                                if (kind == MigrationRecordSpanType.VectorSetElement)
                                {
                                    // This is a Vector Set namespace key being migrated - it won't necessarily look like it's "in" a hash slot
                                    // because it's dependent on some other key (the index key) being migrated which itself is in a moving hash slot

                                    // Vector Set elements are Namespace + Key + Value

                                    var payload = payloadRaw.Span;

                                    VectorManager.DeserializeMigratedElementKey(payload, out var namespaceBytes, out var keyBytes, out var valueBytes);

                                    // An error has occurred
                                    if (migrateState > 0)
                                    {
                                        i++;
                                        continue;
                                    }

                                    clusterProvider.storeWrapper.DefaultDatabase.VectorManager.HandleMigratedElementKey(ref stringBasicContext, ref vectorBasicContext, namespaceBytes, keyBytes, valueBytes);
                                }
                                else if (kind == MigrationRecordSpanType.SerializedRangeIndexStream)
                                {
                                    if (!clusterProvider.serverOptions.EnableRangeIndexPreview)
                                    {
                                        logger?.LogError("Received RangeIndex migration data but RangeIndex feature is not enabled");
                                        migrateState = 1;
                                        i++;
                                        continue;
                                    }

                                    if (!rangeIndexMigrationState.ProcessRecord(payloadRaw.ReadOnlySpan, currentConfig, ref stringBasicContext, replaceOption))
                                    {
                                        logger?.LogError("Failed to process RangeIndex migration record");
                                        migrateState = 1;
                                        i++;
                                        continue;
                                    }
                                }
                                else if (kind == MigrationRecordSpanType.LogRecord)
                                {
                                    // An error has occurred
                                    if (migrateState > 0)
                                    {
                                        i++;
                                        continue;
                                    }

                                    diskLogRecord = DiskLogRecord.Deserialize(payloadRaw, storeWrapper.GarnetObjectSerializer,
                                        transientObjectIdMap, storeWrapper.storeFunctions);

                                    var slot = HashSlotUtils.HashSlot(diskLogRecord.Key);
                                    if (!currentConfig.IsImportingSlot(slot) || diskLogRecord.RecordType != 0) // Slot is not in importing state, or not a basic log record
                                    {
                                        migrateState = 1;
                                        i++;
                                        continue;
                                    }

                                    // Set if key replace flag is set or key does not exist
                                    var keySlice = PinnedSpanByte.FromPinnedSpan(diskLogRecord.Key);
                                    if (replaceOption || !Exists(keySlice))
                                    {
                                        _ = basicGarnetApi.SET(in diskLogRecord);
                                        storeWrapper.NotifyModulesOfMigratedKey(diskLogRecord.Key);
                                    }

                                    storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                                    diskLogRecord.Dispose();
                                    diskLogRecord = default; // prevent double-trigger in finally
                                }
                                else
                                {
                                    throw new InvalidOperationException($"Unexpected {nameof(MigrationRecordSpanType)}: {kind}");
                                }

                                i++;
                            }
                        }
                    }
                    finally
                    {
                        if (diskLogRecord.IsSet)
                        {
                            storeWrapper.storeFunctions.OnDisposeDiskRecord(ref diskLogRecord, DisposeReason.DeserializedFromDisk);
                            diskLogRecord.Dispose();
                        }
                    }
                    return migrateState == 0 && payloadPtr == payloadEndPtr;
                }
            }

            if (!applied)
                logger?.LogError("Failed to apply migration batch; source must retain its keys");
#if DEBUG
            if (ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.Migration_Before_Batch_Response))
            {
                ExceptionInjectionHelper.ResetAndWait(ExceptionInjectionType.Migration_Before_Batch_Response);
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            }
#endif
            var response = applied ? CmdStrings.RESP_OK : "-ERR Failed to apply migration batch\r\n"u8;
            while (!RespWriteUtils.TryWriteDirect(response, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// Implements CLUSTER MTASKS command
        /// </summary>
        /// <param name="invalidParameters"></param>
        /// <returns></returns>
        private bool NetworkClusterMTasks(out bool invalidParameters)
        {
            invalidParameters = false;

            if (parseState.Count != 0)
            {
                invalidParameters = true;
                return true;
            }

            var mtasks = clusterProvider.migrationManager.GetMigrationTaskCount();
            while (!RespWriteUtils.TryWriteInt32(mtasks, ref dcurr, dend))
                SendAndReset();

            return true;
        }
    }
}