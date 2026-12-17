// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Runtime.CompilerServices;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        private bool connectionsInitialized = false;

        // Pipeline state: tracks pending request metadata per provider
        private long pendingStartTimestamp;
        private int pendingBatchSize;
        private long pendingBytesSent;
        private long pendingBytesReceived;  // For non-LightClient tracking
        private bool pendingUsedReplica;

        internal void InitializeConnections(CancellationToken cancellationToken = default)
        {
            if (connectionsInitialized)
                return;
            if (!opts.Online)
            {
                if (workload.PrimaryRequests == null)
                    throw new InvalidOperationException("Must prepare an offline workload before connecting.");
                offlineFailureCancellation ??= new CancellationTokenSource();
                offlineCompletionCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken, offlineFailureCancellation.Token);
            }
            try
            {
                var primaryEndpoint = new IPEndPoint(IPAddress.Parse(primaryAddress), primaryPort);
                var replicaEndpoint = hasReplica ? new IPEndPoint(IPAddress.Parse(replicaAddress), replicaPort) : null;
                var tls = opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null;
                switch (opts.Client)
                {
                    case ClientType.LightClient:
                        InitializeLightClientConnections(primaryEndpoint, replicaEndpoint, tls);
                        break;
                    case ClientType.GarnetClientSession:
                        InitializeGarnetSessionConnections(primaryEndpoint, replicaEndpoint, tls);
                        break;
                    case ClientType.GarnetClient:
                        InitializeGarnetClientConnections(primaryEndpoint, replicaEndpoint, tls);
                        break;
                    case ClientType.SERedis:
                        InitializeSERedisConnections(primaryEndpoint, replicaEndpoint);
                        break;
                    default:
                        throw new NotSupportedException($"Client type {opts.Client} is not supported.");
                }
                Interlocked.Exchange(ref offlineResponseBytes, 0);
                connectionsInitialized = true;
            }
            catch
            {
                DisposeWorkerPoolConnections();
                throw;
            }
        }

        private void WaitForInitialization(Task task)
        {
            if (!task.Wait(OfflineRequestTimeoutMs, offlineCompletionCancellation?.Token ?? default))
                throw new TimeoutException($"Client initialization timed out for shard {shard}.");
        }

        /// <summary>
        /// Execute a single operation for worker pool mode.
        /// Worker calls this repeatedly, selecting providers randomly.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ExecuteSingleOnlineOperation()
        {
            // Lazy initialization of connections
            if (!connectionsInitialized)
                InitializeConnections();

            if (opts.Client == ClientType.LightClient)
            {
                ExecuteOnlineLightClientBatch(primaryLightClient, replicaLightClient);
                return;
            }
            var dbSizePerShard = opts.DbSize;
            var key = CreateKey(dbSizePerShard);
            var opStart = Stopwatch.GetTimestamp();

            // Route based on operation type
            var useReplica = ShouldUseReplica(opts.Op);

            switch (opts.Client)
            {
                case ClientType.LightClient:
                    ExecuteSingleLightClient(key, useReplica);
                    break;
                case ClientType.GarnetClientSession:
                    ExecuteSingleGarnetSession(key, useReplica);
                    break;
                case ClientType.GarnetClient:
                    ExecuteSingleGarnetClient(key, useReplica);
                    break;
            }
            var elapsed = Stopwatch.GetTimestamp() - opStart;
            if (elapsed > HISTOGRAM_LOWER_BOUND && elapsed < HISTOGRAM_UPPER_BOUND)
                histogram.RecordValue(elapsed);
            _ = Interlocked.Increment(ref opsCompleted);

            // Track per-endpoint metrics
            if (useReplica && hasReplica)
                _ = Interlocked.Increment(ref replicaOps);
            else
                _ = Interlocked.Increment(ref primaryOps);
        }

        /// <summary>
        /// Send-only: issue a single online operation without waiting for the response.
        /// Called during the parallel fan-out send phase of pipeline mode.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void SendSingleOnlineOperation()
        {
            if (!connectionsInitialized)
                InitializeConnections();

            var dbSizePerShard = opts.DbSize;
            var key = CreateKey(dbSizePerShard);
            var useReplica = ShouldUseReplica(opts.Op);

            switch (opts.Client)
            {
                case ClientType.LightClient:
                    SendSingleLightClient(key, useReplica);
                    break;
                case ClientType.GarnetClientSession:
                    SendSingleGarnetSession(key, useReplica);
                    break;
                case ClientType.GarnetClient:
                    // GarnetClient is async-based; send without awaiting
                    SendSingleGarnetClient(key, useReplica);
                    break;
            }
            // Record pending state for completion phase
            pendingStartTimestamp = Stopwatch.GetTimestamp();
            pendingBatchSize = 1;
            pendingBytesSent = 0;
            pendingUsedReplica = useReplica;
        }

        /// <summary>
        /// Complete pending for a previously sent online operation and record metrics.
        /// Called during the parallel fan-out complete phase of pipeline mode.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void CompletePendingAndRecordOnlineMetrics()
        {
            long completedTimestamp;
            switch (opts.Client)
            {
                case ClientType.LightClient:
                    CompleteSingleLightClient(pendingUsedReplica);
                    completedTimestamp = Stopwatch.GetTimestamp();
                    break;
                case ClientType.GarnetClientSession:
                    CompleteSingleGarnetSession(pendingUsedReplica);
                    completedTimestamp = Stopwatch.GetTimestamp();
                    break;
                case ClientType.GarnetClient:
                    CompleteSingleGarnetClient(pendingUsedReplica);
                    completedTimestamp = Stopwatch.GetTimestamp();
                    break;
                default:
                    completedTimestamp = Stopwatch.GetTimestamp();
                    break;
            }

            // Record latency
            var elapsed = completedTimestamp - pendingStartTimestamp;
            if (elapsed > HISTOGRAM_LOWER_BOUND && elapsed < HISTOGRAM_UPPER_BOUND)
                histogram.RecordValue(elapsed);

            // Update counters
            _ = Interlocked.Increment(ref opsCompleted);

            if (pendingUsedReplica && hasReplica)
                _ = Interlocked.Increment(ref replicaOps);
            else
                _ = Interlocked.Increment(ref primaryOps);
        }

        /// <summary>
        /// Dispose connections created in worker pool mode.
        /// </summary>
        private void DisposeWorkerPoolConnections()
        {
            primaryLightClient?.Dispose();
            replicaLightClient?.Dispose();
            primaryGarnetSession?.Dispose();
            replicaGarnetSession?.Dispose();
            primaryGarnetClient?.Dispose();
            replicaGarnetClient?.Dispose();
            primarySERedis?.Dispose();
            replicaSERedis?.Dispose();
            primaryLightClient = replicaLightClient = null;
            primaryGarnetSession = replicaGarnetSession = null;
            primaryGarnetClient = replicaGarnetClient = null;
            primarySERedis = replicaSERedis = null;
            primarySERedisServer = replicaSERedisServer = null;
            connectionsInitialized = false;
        }
    }
}