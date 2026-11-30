// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Local server session
    /// </summary>
    public class LocalServerSession : IDisposable
    {
        readonly GarnetSessionMetrics sessionMetrics;
        readonly GarnetLatencyMetricsSession LatencyMetrics;
        readonly ILogger logger = null;
        readonly StoreWrapper storeWrapper;
        internal readonly StorageSession storageSession;

        readonly ScratchBufferBuilder scratchBufferBuilder;
        readonly ScratchBufferAllocator scratchBufferAllocator;

        /// <summary>
        /// Basic Garnet API
        /// </summary>
        public BasicGarnetApi BasicGarnetApi;

        /// <summary>
        /// Basic Vector Context
        /// </summary>
        public VectorBasicContext VectorBasicContext;

        /// <summary>
        /// Create new local server session
        /// </summary>
        public LocalServerSession(StoreWrapper storeWrapper)
        {
            this.storeWrapper = storeWrapper;

            this.sessionMetrics = storeWrapper.serverOptions.MetricsSamplingFrequency > 0 ? new GarnetSessionMetrics() : null;
            this.LatencyMetrics = storeWrapper.serverOptions.LatencyMonitor ? new GarnetLatencyMetricsSession(storeWrapper.monitor) : null;
            logger = storeWrapper.sessionLogger != null ? new SessionLogger(storeWrapper.sessionLogger, $"[local] [local] [{GetHashCode():X8}] ") : null;

            logger?.LogDebug("Starting LocalServerSession");

            // Initialize session-local scratch buffer of size 64 bytes, used for constructing arguments in GarnetApi
            this.scratchBufferBuilder = new ScratchBufferBuilder();
            this.scratchBufferAllocator = new ScratchBufferAllocator();

            var dbRes = storeWrapper.TryGetOrAddDatabase(0, out var database, out _);
            Debug.Assert(dbRes, "Should always be able to get DB 0");

            // Create storage session and API
            this.storageSession = new StorageSession(storeWrapper, scratchBufferBuilder, scratchBufferAllocator, sessionMetrics, LatencyMetrics, dbId: 0, readSessionState: null, database.VectorManager, logger);
            this.BasicGarnetApi = new BasicGarnetApi(storageSession, storageSession.stringBasicContext, storageSession.objectBasicContext, storageSession.unifiedBasicContext);
            this.VectorBasicContext = storageSession.vectorBasicContext;
        }

        /// <summary>
        /// Delete a batch of keys under one synchronous epoch-protected scope.
        /// </summary>
        /// <param name="keys">Keys to delete; the caller bounds the batch size.</param>
        public void DeleteKeys(ReadOnlySpan<PinnedSpanByte> keys)
        {
            var unsafeContext = storageSession.unifiedBasicContext.Session.UnsafeContext;
            unsafeContext.BeginUnsafe();
            try
            {
                var modules = storeWrapper.nativeModuleHost;
                foreach (var key in keys)
                {
                    // Keys leave this way when they have been migrated to another node: modules that follow the
                    // keyspace are told, as they are of any other delete
                    if (storageSession.DELETE(key, ref unsafeContext) == GarnetStatus.OK)
                        modules?.OnKeyMoved(key.ReadOnlySpan, removed: true);
                }
            }
            finally
            {
                unsafeContext.EndUnsafe();
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            logger?.LogDebug("Disposing LocalServerSession");

            if (storeWrapper.serverOptions.MetricsSamplingFrequency > 0 || storeWrapper.serverOptions.LatencyMonitor)
                storeWrapper.monitor.AddMetricsHistorySessionDispose(sessionMetrics, LatencyMetrics);

            storageSession.Dispose();
        }
    }
}