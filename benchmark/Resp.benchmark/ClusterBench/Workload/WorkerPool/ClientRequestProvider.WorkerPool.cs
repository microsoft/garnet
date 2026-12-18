// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Runtime.CompilerServices;

namespace Resp.benchmark
{
    public partial class ClientRequestProvider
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
                        InitializeGarnetClientSessionConnections(primaryEndpoint, replicaEndpoint, tls);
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
        /// Execute and complete an online operation for worker pool mode.
        /// Worker calls this repeatedly, selecting providers randomly.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ExecuteSingleOnlineOperation()
        {
            SendSingleOnlineOperation();
            CompletePendingAndRecordOnlineMetrics();
        }

        /// <summary>
        /// Send-only: issue a single online operation without waiting for the response.
        /// Shared by single-operation execution and the parallel fan-out send phase.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void SendSingleOnlineOperation()
        {
            if (!connectionsInitialized)
                InitializeConnections();

            var op = opts.Client == ClientType.SERedis ? SelectOpType() : opts.Op;
            var dbSizePerShard = opts.DbSize;
            var key = CreateKey(dbSizePerShard);
            pendingStartTimestamp = Stopwatch.GetTimestamp();
            var useReplica = ShouldUseReplica(op);
            pendingBatchSize = 1;
            pendingBytesSent = 0;
            pendingUsedReplica = useReplica;

            switch (opts.Client)
            {
                case ClientType.GarnetClient:
                    SendSingleGarnetClient(key, useReplica);
                    break;
                case ClientType.SERedis:
                    SendSingleSERedis(op, key, useReplica);
                    break;
                default:
                    throw new NotSupportedException($"Online client {opts.Client} is not supported.");
            }
        }

        /// <summary>
        /// Complete pending for a previously sent online operation and record metrics.
        /// Shared by single-operation execution and the parallel fan-out completion phase.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void CompletePendingAndRecordOnlineMetrics()
        {
            switch (opts.Client)
            {
                case ClientType.GarnetClient:
                    CompleteSingleGarnetClient(pendingUsedReplica);
                    break;
                case ClientType.SERedis:
                    CompleteSingleSERedis();
                    break;
                default:
                    throw new NotSupportedException($"Online client {opts.Client} is not supported.");
            }

            // Record latency
            var elapsed = Stopwatch.GetTimestamp() - pendingStartTimestamp;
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