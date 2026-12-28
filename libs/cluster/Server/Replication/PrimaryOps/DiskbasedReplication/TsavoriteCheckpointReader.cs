// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed class TsavoriteSnapshotReader : ISnapshotReader
    {
        readonly ClusterProvider clusterProvider;
        readonly TimeSpan timeout;
        readonly ILogger logger;
        readonly (int ChunkSize, int PipelineDepth) transferSettings;
        readonly List<ISnapshotDataSource> fileDataSources = [];
        readonly List<ISnapshotDataSource> metadataDataSources = [];
        SectorAlignedBufferPool bufferPool;
        readonly SemaphoreSlim signalCompletion = new(0);

        /// <summary>
        /// Returns the physical segment size, or -1 for an unsegmented checkpoint file.
        /// </summary>
        public static long GetSegmentSize(CheckpointFileType type, GarnetServerOptions serverOptions)
        {
            return type switch
            {
                CheckpointFileType.STORE_HLOG or CheckpointFileType.STORE_SNAPSHOT => 1L << serverOptions.SegmentSizeBits(isObj: false),
                CheckpointFileType.STORE_HLOG_OBJ or CheckpointFileType.STORE_SNAPSHOT_OBJ => 1L << serverOptions.SegmentSizeBits(isObj: true),
                CheckpointFileType.STORE_INDEX => -1,
                _ => throw new ArgumentOutOfRangeException(nameof(type), type, "Unsupported checkpoint file type.")
            };
        }

        public TsavoriteSnapshotReader(
            ClusterProvider clusterProvider,
            CheckpointEntry checkpointEntry,
            LogFileInfo logFileInfo,
            long indexSize,
            TimeSpan timeout,
            (int ChunkSize, int PipelineDepth)? transferSettings = null,
            ILogger logger = null)
        {
            this.clusterProvider = clusterProvider;
            this.timeout = timeout;
            this.logger = logger;
            this.transferSettings = transferSettings ?? clusterProvider.storeWrapper.runtimeConfig.GetReplicaDiskBasedSyncSettings();

            // 1. send hlog file segments
            if (clusterProvider.serverOptions.EnableStorageTier && logFileInfo.hybridLogFileEndAddress > PageHeader.Size &&
                logFileInfo.hybridLogFileStartAddress < logFileInfo.hybridLogFileEndAddress)
            {
                fileDataSources.Add(CreateFileDataSource(
                    CheckpointFileType.STORE_HLOG,
                    checkpointEntry.metadata.storeHlogToken,
                    logFileInfo.hybridLogFileStartAddress,
                    logFileInfo.hybridLogFileEndAddress));

                if (logFileInfo.hasHybridLogObjects)
                    fileDataSources.Add(CreateFileDataSource(
                        CheckpointFileType.STORE_HLOG_OBJ,
                        checkpointEntry.metadata.storeHlogToken,
                        logFileInfo.hybridLogObjectFileStartAddress,
                        logFileInfo.hybridLogObjectFileEndAddress));
            }

            // 2. Send index file segments
            fileDataSources.Add(CreateFileDataSource(
                CheckpointFileType.STORE_INDEX,
                checkpointEntry.metadata.storeIndexToken,
                0,
                indexSize));

            // 3. Send snapshot files. The replica's recovery reads the snapshot file only from snapshotFileStartAddress, and the snapshot flush skips
            // pages that eviction passes, all below that address, so the file may lack them. The snapshot object log is written sequentially from 0,
            // so it has no gaps and is sent whole whenever it has data.
            if (logFileInfo.snapshotFileStartAddress < logFileInfo.snapshotFileEndAddress)
            {
                fileDataSources.Add(CreateFileDataSource(
                    CheckpointFileType.STORE_SNAPSHOT,
                    checkpointEntry.metadata.storeHlogToken,
                    logFileInfo.snapshotFileStartAddress,
                    logFileInfo.snapshotFileEndAddress));
            }

            if (logFileInfo.hasSnapshotObjects)
            {
                fileDataSources.Add(CreateFileDataSource(
                    CheckpointFileType.STORE_SNAPSHOT_OBJ,
                    checkpointEntry.metadata.storeHlogToken,
                    0,
                    logFileInfo.snapshotObjectFileEndAddress));
            }

            // 4. Metadata sources
            var storeCkptManager = clusterProvider.ReplicationLogCheckpointManager;

            metadataDataSources.Add(new TsavoriteMetadataSource(
                CheckpointFileType.STORE_INDEX,
                checkpointEntry.metadata.storeIndexToken,
                () => checkpointEntry.metadata.storeIndexToken != default
                    ? storeCkptManager.GetIndexCheckpointMetadata(checkpointEntry.metadata.storeIndexToken)
                    : []));

            metadataDataSources.Add(new TsavoriteMetadataSource(
                CheckpointFileType.STORE_SNAPSHOT,
                checkpointEntry.metadata.storeHlogToken,
                () => checkpointEntry.metadata.storeHlogToken != default
                    ? storeCkptManager.GetLogCheckpointMetadata(checkpointEntry.metadata.storeHlogToken)
                    : []));
        }

        /// <inheritdoc/>
        public IEnumerable<ISnapshotTransmitSource> GetTransmitSources()
        {
            foreach (var dataSource in fileDataSources)
            {
                yield return new FileTransmitSource(dataSource, transferSettings.PipelineDepth, logger);
            }

            foreach (var dataSource in metadataDataSources)
            {
                yield return new TsavoriteMetadataTransmitSource(dataSource, logger);
            }
        }

        private FileDataSource CreateFileDataSource(CheckpointFileType type, Guid token, long startOffset, long endOffset)
        {
            var maxBatchSize = transferSettings.ChunkSize;
            var device = CreateCheckpointDevice(type, token);
            try
            {
                bufferPool ??= new SectorAlignedBufferPool(1, (int)device.SectorSize);
                return new FileDataSource(
                    type,
                    token,
                    device,
                    startOffset,
                    endOffset,
                    maxBatchSize,
                    timeout,
                    bufferPool,
                    signalCompletion,
                    logger);
            }
            catch
            {
                device.Dispose();
                throw;
            }
        }

        private IDevice CreateCheckpointDevice(CheckpointFileType type, Guid token)
        {
            var device = type switch
            {
                CheckpointFileType.STORE_HLOG => GetStoreHLogDevice(isObj: false),
                CheckpointFileType.STORE_HLOG_OBJ => GetStoreHLogDevice(isObj: true),
                _ => clusterProvider.ReplicationLogCheckpointManager.GetDevice(type, token),
            };

            var segmentSize = GetSegmentSize(type, clusterProvider.serverOptions);
            switch (type)
            {
                case CheckpointFileType.STORE_HLOG:
                case CheckpointFileType.STORE_SNAPSHOT:
                case CheckpointFileType.STORE_HLOG_OBJ:
                case CheckpointFileType.STORE_SNAPSHOT_OBJ:
                    device.Initialize(segmentSize: segmentSize);
                    break;
            }

            return device;
        }

        private IDevice GetStoreHLogDevice(bool isObj)
        {
            var opts = clusterProvider.serverOptions;
            if (opts.EnableStorageTier)
            {
                var LogDir = !string.IsNullOrEmpty(opts.LogDir) ? opts.LogDir : Directory.GetCurrentDirectory();
                var logFactory = opts.GetInitializedDeviceFactory(LogDir);

                // These must match GarnetServerOptions.GetSettings, EnableStorageTier
                return logFactory.Get(new FileDescriptor("Store", isObj ? "hlog_objs" : "hlog"));
            }
            return null;
        }

        public void Dispose()
        {
            foreach (var ds in fileDataSources)
            {
                try { ds.Dispose(); }
                catch (Exception ex) { logger?.LogError(ex, "Error disposing file data source {type} {token}", ds.Type, ds.Token); }
            }
            fileDataSources.Clear();

            foreach (var ds in metadataDataSources)
            {
                try { ds.Dispose(); }
                catch (Exception ex) { logger?.LogError(ex, "Error disposing metadata data source {type} {token}", ds.Type, ds.Token); }
            }
            metadataDataSources.Clear();

            signalCompletion?.Dispose();
            bufferPool?.Free();
        }
    }
}