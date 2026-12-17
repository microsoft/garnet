// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Runtime.CompilerServices;
using Garnet.client;
using Garnet.common;
using StackExchange.Redis;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        // Connection state for worker pool mode
        private LightClient primaryLightClient;
        private LightClient replicaLightClient;
        private GarnetClientSession primaryGarnetSession;
        private GarnetClientSession replicaGarnetSession;
        private GarnetClient primaryGarnetClient;
        private GarnetClient replicaGarnetClient;
        private ConnectionMultiplexer primarySERedis;
        private ConnectionMultiplexer replicaSERedis;
        private IServer primarySERedisServer;
        private IServer replicaSERedisServer;
        private bool connectionsInitialized = false;

        // Pipeline state: tracks pending request metadata per provider
        private long pendingStartTimestamp;
        private int pendingBatchSize;
        private long pendingBytesSent;
        private long pendingBytesReceived;  // For non-LightClient tracking
        private bool pendingUsedReplica;
        private Task pendingGarnetClientTask;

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
                var onResponse = opts.Online
                    ? new LightClient.OnResponseDelegateUnsafe(OnResponse)
                    : OnOfflineResponse;
                var bufferSize = offlineBufferSize > 0 ? offlineBufferSize : (1 << 17);
                var tls = opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null;
                switch (opts.Client)
                {
                    case ClientType.LightClient:
                        primaryLightClient = new LightClient(primaryEndpoint,
                            (int)(opts.Online ? OpType.NONE : opts.Op), onResponse, bufferSize, tls);
                        primaryLightClient.Connect();
                        if (opts.Online)
                            primaryLightClient.Authenticate(opts.Auth);
                        else
                            AuthenticateOfflineLightClient(primaryLightClient);
                        if (replicaEndpoint != null)
                        {
                            var replicaOp = opts.Online ? OpType.NONE
                                : workload.ReplicaRequests != null ? GetReadOperationType() : opts.Op;
                            replicaLightClient = new LightClient(replicaEndpoint, (int)replicaOp, onResponse, bufferSize, tls);
                            replicaLightClient.Connect();
                            if (opts.Online)
                            {
                                replicaLightClient.Authenticate(opts.Auth);
                                replicaLightClient.ReadOnly();
                            }
                            else
                            {
                                AuthenticateOfflineLightClient(replicaLightClient);
                                SetOfflineReadOnly(replicaLightClient);
                            }
                        }
                        break;
                    case ClientType.GarnetClientSession:
                        primaryGarnetSession = new GarnetClientSession(primaryEndpoint, new(), tlsOptions: tls);
                        primaryGarnetSession.Connect();
                        if (!string.IsNullOrEmpty(opts.Auth))
                            InitializeSessionCommand(primaryGarnetSession, "AUTH", opts.Auth);
                        if (replicaEndpoint != null)
                        {
                            replicaGarnetSession = new GarnetClientSession(replicaEndpoint, new(), tlsOptions: tls);
                            replicaGarnetSession.Connect();
                            if (!string.IsNullOrEmpty(opts.Auth))
                                InitializeSessionCommand(replicaGarnetSession, "AUTH", opts.Auth);
                            InitializeSessionCommand(replicaGarnetSession, "READONLY");
                        }
                        break;
                    case ClientType.GarnetClient:
                        primaryGarnetClient = new GarnetClient(primaryEndpoint, tls, recordLatency: opts.ClientHistogram);
                        primaryGarnetClient.Connect();
                        if (!string.IsNullOrEmpty(opts.Auth))
                            WaitForInitialization(primaryGarnetClient.ExecuteForStringResultAsync("AUTH", [opts.Auth]));
                        if (replicaEndpoint != null)
                        {
                            replicaGarnetClient = new GarnetClient(replicaEndpoint, tls, recordLatency: opts.ClientHistogram);
                            replicaGarnetClient.Connect();
                            if (!string.IsNullOrEmpty(opts.Auth))
                                WaitForInitialization(replicaGarnetClient.ExecuteForStringResultAsync("AUTH", [opts.Auth]));
                            WaitForInitialization(replicaGarnetClient.ExecuteForStringResultAsync("READONLY"));
                        }
                        break;
                    case ClientType.SERedis:
                        var primaryConfig = BenchUtils.GetConfig(primaryAddress, primaryPort, useTLS: opts.EnableTLS, tlsHost: opts.TlsHost);
                        primaryConfig.BacklogPolicy = BacklogPolicy.FailFast;
                        primaryConfig.AsyncTimeout = OfflineRequestTimeoutMs;
                        if (!string.IsNullOrEmpty(opts.Auth))
                            primaryConfig.Password = opts.Auth;
                        primarySERedis = ConnectionMultiplexer.Connect(primaryConfig);
                        primarySERedisServer = primarySERedis.GetServer(primaryEndpoint);
                        if (replicaEndpoint != null)
                        {
                            var replicaConfig = BenchUtils.GetConfig(replicaAddress, replicaPort, useTLS: opts.EnableTLS, tlsHost: opts.TlsHost);
                            replicaConfig.BacklogPolicy = BacklogPolicy.FailFast;
                            replicaConfig.AsyncTimeout = OfflineRequestTimeoutMs;
                            if (!string.IsNullOrEmpty(opts.Auth))
                                replicaConfig.Password = opts.Auth;
                            replicaSERedis = ConnectionMultiplexer.Connect(replicaConfig);
                            replicaSERedisServer = replicaSERedis.GetServer(replicaEndpoint);
                            WaitForInitialization(replicaSERedisServer.ExecuteAsync("READONLY"));
                        }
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

        private void InitializeSessionCommand(GarnetClientSession session, params string[] command)
        {
            session.Execute(command);
            session.CompletePending();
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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteSingleLightClient(string key, bool useReplica)
        {
            var client = (useReplica && replicaLightClient != null) ? replicaLightClient : primaryLightClient;
            var request = FormatRequest(opts.Op, key);

            fixed (byte* bufPtr = request)
            {
                client.Send(bufPtr, request.Length, 1);
                client.CompletePendingRequests();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SendSingleLightClient(string key, bool useReplica)
        {
            var client = (useReplica && replicaLightClient != null) ? replicaLightClient : primaryLightClient;
            var request = FormatRequest(opts.Op, key);

            fixed (byte* bufPtr = request)
            {
                client.Send(bufPtr, request.Length, 1);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteSingleGarnetSession(string key, bool useReplica)
        {
            var session = (useReplica && replicaGarnetSession != null) ? replicaGarnetSession : primaryGarnetSession;

            if (opts.Op == OpType.GET)
                session.Execute("GET", key);
            else if (opts.Op == OpType.SET)
                session.Execute("SET", key, GenerateValue());
            else
                session.Execute("GET", key);

            session.CompletePending();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SendSingleGarnetSession(string key, bool useReplica)
        {
            var session = (useReplica && replicaGarnetSession != null) ? replicaGarnetSession : primaryGarnetSession;

            if (opts.Op == OpType.GET)
                session.Execute("GET", key);
            else if (opts.Op == OpType.SET)
                session.Execute("SET", key, GenerateValue());
            else
                session.Execute("GET", key);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteSingleGarnetClient(string key, bool useReplica)
        {
            var client = (useReplica && replicaGarnetClient != null) ? replicaGarnetClient : primaryGarnetClient;

            if (opts.Op == OpType.GET)
                client.ExecuteForStringResultAsync("GET", [key]).GetAwaiter().GetResult();
            else if (opts.Op == OpType.SET)
                client.ExecuteForStringResultAsync("SET", [key, GenerateValue()]).GetAwaiter().GetResult();
            else
                client.ExecuteForStringResultAsync("GET", [key]).GetAwaiter().GetResult();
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
                    var lc = (pendingUsedReplica && replicaLightClient != null) ? replicaLightClient : primaryLightClient;
                    lc.CompletePendingRequests();
                    completedTimestamp = Stopwatch.GetTimestamp();
                    break;
                case ClientType.GarnetClientSession:
                    var gs = (pendingUsedReplica && replicaGarnetSession != null) ? replicaGarnetSession : primaryGarnetSession;
                    gs.CompletePending();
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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SendSingleGarnetClient(string key, bool useReplica)
        {
            var client = (useReplica && replicaGarnetClient != null) ? replicaGarnetClient : primaryGarnetClient;

            if (opts.Op == OpType.GET)
                pendingGarnetClientTask = client.StringGetAsMemoryAsync(key);
            else if (opts.Op == OpType.SET)
                pendingGarnetClientTask = client.StringSetAsync(key, GenerateValue());
            else
                pendingGarnetClientTask = client.StringGetAsMemoryAsync(key);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CompleteSingleGarnetClient(bool useReplica)
        {
            pendingGarnetClientTask?.GetAwaiter().GetResult();
            pendingGarnetClientTask = null;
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