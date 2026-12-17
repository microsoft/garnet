// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;
using Garnet.common;
using Garnet.common.Parsing;
using StackExchange.Redis;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        const int OfflineRequestTimeoutMs = 30_000;

        OfflineWorkloadBuffers workload;
        int batchCount;
        int offlineBufferSize;
        bool offlineBatchPending;
        long offlineResponseBytes;
        Exception offlineResponseError;
        CancellationTokenSource offlineFailureCancellation;
        CancellationTokenSource offlineCompletionCancellation;

        /// <summary>
        /// Pre-generate request buffers for offline mode.
        /// </summary>
        public void PrepareBuffers() => SetWorkload(BuildWorkload());

        /// <summary>
        /// Attach immutable batches shared by all providers targeting this shard.
        /// </summary>
        public void SetWorkload(SharedOfflineWorkloadBuffers shared)
        {
            if (offlineBatchPending || connectionsInitialized)
                throw new InvalidOperationException("Cannot replace an active offline workload.");
            workload = shared.Workload;
            batchCount = shared.BatchCount;
            offlineBufferSize = shared.OfflineBufferSize;
        }

        /// <summary>
        /// Build RESP bytes and reusable client arguments once per shard.
        /// </summary>
        public SharedOfflineWorkloadBuffers BuildWorkload()
        {
            if (opts.Op is not (OpType.GET or OpType.SET or OpType.MGET or OpType.MSET or OpType.INCR or OpType.DEL))
                throw new NotSupportedException($"Offline operation {opts.Op} is not supported.");
            var batchSize = opts.BatchSize.First();
            if (batchSize <= 0 || opts.DbSize <= 0 || opts.OfflineBufferPermutations <= 0)
                throw new ArgumentException("Offline batch size, database size and buffer permutations must be positive.");
            if (!opts.Online)
                ValidateFastLoadKeySpace();

            var mixed = ShouldGenerateMixedWorkload();
            var readOp = mixed ? GetReadOperationType() : opts.Op;
            var localWorkload = new OfflineWorkloadBuffers
            {
                PrimaryRequests = new Request[opts.OfflineBufferPermutations],
                ReplicaRequests = mixed ? new Request[opts.OfflineBufferPermutations] : null,
                ReadUseReplica = mixed ? new bool[opts.OfflineBufferPermutations] : null
            };
            var distinctKeys = new HashSet<string>(StringComparer.Ordinal);
            for (var b = 0; b < localWorkload.PrimaryRequests.Length; b++)
            {
                var seed = CombineSeed(CombineSeed(opts.WorkloadSeed, shard.Port), b);
                var deterministicRng = new Random(seed);
                var zipf = opts.Zipf ? CreateZipfGenerator(seed, opts.DbSize) : null;
                var keys = new string[batchSize];
                for (var i = 0; i < keys.Length; i++)
                {
                    keys[i] = keySource.CreateKey(deterministicRng, zipf?.Next() ?? deterministicRng.Next(opts.DbSize));
                    distinctKeys.Add(keys[i]);
                }
                localWorkload.PrimaryRequests[b] = CreateOfflineRequest(opts.Op, keys);
                if (mixed)
                {
                    localWorkload.ReplicaRequests[b] = CreateOfflineRequest(readOp, keys);
                    localWorkload.ReadUseReplica[b] = rng.Next(100) < opts.ReplicaOpsPercent;
                }
            }
            return new SharedOfflineWorkloadBuffers
            {
                Workload = localWorkload,
                BatchCount = localWorkload.PrimaryRequests.Length,
                OfflineBufferSize = ComputeOfflineBufferSize(localWorkload),
                DistinctKeys = distinctKeys.Count
            };
        }

        private Request CreateOfflineRequest(OpType op, string[] keys)
        {
            var multi = op is OpType.MGET or OpType.MSET;
            var hasValue = op is OpType.SET or OpType.MSET;
            var commandCount = multi ? 1 : keys.Length;
            var commands = new string[commandCount][];
            var name = op.ToString();
            var sb = new StringBuilder();
            for (var i = 0; i < commandCount; i++)
            {
                var keyCount = multi ? keys.Length : 1;
                var command = commands[i] = new string[checked(1 + keyCount * (hasValue ? 2 : 1))];
                command[0] = name;
                var index = 1;
                for (var k = 0; k < keyCount; k++)
                {
                    command[index++] = keys[multi ? k : i];
                    if (hasValue)
                        command[index++] = fixedValue;
                }
                sb.Append('*').Append(command.Length).Append("\r\n");
                foreach (var argument in command)
                    sb.Append('$').Append(argument.Length).Append("\r\n").Append(argument).Append("\r\n");
            }
            var data = Encoding.ASCII.GetBytes(sb.ToString());
            var request = new Request
            {
                Operation = op,
                OperationName = name,
                RespData = opts.Client == ClientType.LightClient ? data : null,
                ByteCount = data.Length,
                CommandCount = commandCount,
                Keys = opts.Client == ClientType.GarnetClient ? keys : null,
                Commands = opts.Client == ClientType.GarnetClientSession ? commands : null,
                EstimatedResponseBytes = CalculateRespReceivedBytes(op, multi ? keys.Length : 1) * (long)commandCount
            };
            if (opts.Client == ClientType.SERedis || (opts.Client == ClientType.GarnetClient && op == OpType.MSET))
            {
                request.Arguments = new string[commandCount][];
                for (var i = 0; i < commandCount; i++)
                    request.Arguments[i] = commands[i][1..];
            }
            return request;
        }

        private static int ComputeOfflineBufferSize(OfflineWorkloadBuffers buffers)
        {
            var maxLen = buffers.PrimaryRequests.Max(r => r.ByteCount);
            if (buffers.ReplicaRequests != null)
                maxLen = Math.Max(maxLen, buffers.ReplicaRequests.Max(r => r.ByteCount));
            var size = BitOperations.RoundUpToPowerOf2((uint)maxLen);
            if (size == 0 || size > int.MaxValue)
                throw new ArgumentException("Offline request exceeds the supported client buffer size.");
            return Math.Max((int)size, 1 << 17);
        }

        /// <summary>
        /// Load an exact partition of the fixed shard key space using the primary.
        /// </summary>
        public void LoadData()
        {
            if (!opts.Online)
                ValidateFastLoadKeySpace();
            var threadsPerShard = opts.NumThreads.First();
            var keyOffset = opts.UseFixedWorkerPool ? 0 : (int)((long)opts.DbSize * shardThreadIndex / threadsPerShard);
            var limit = opts.UseFixedWorkerPool ? opts.DbSize : (int)((long)opts.DbSize * (shardThreadIndex + 1) / threadsPerShard);
            var keysToLoad = limit - keyOffset;
            if (keysToLoad == 0)
                return;
            var sample = GenerateLoadBatch(1, keyOffset);
            var batchSize = Math.Min(keysToLoad, Math.Max(1, Math.Min(256, (120 * 1024) / sample.Length)));
            var bufferSize = BitOperations.RoundUpToPowerOf2(checked((uint)((long)batchSize * sample.Length)));
            if (bufferSize == 0 || bufferSize > int.MaxValue)
                throw new ArgumentException("Load batch exceeds the supported client buffer size.");
            var onResponse = opts.Online
                ? new LightClient.OnResponseDelegateUnsafe(OnResponse)
                : OnOfflineResponse;
            if (!opts.Online)
                offlineFailureCancellation ??= new CancellationTokenSource();
            using var client = new LightClient(
                new IPEndPoint(IPAddress.Parse(primaryAddress), primaryPort), (int)OpType.SET,
                onResponse, Math.Max((int)bufferSize, 1 << 17),
                opts.EnableTLS ? BenchUtils.GetTlsOptions(opts.TlsHost, opts.CertFileName, opts.CertPassword) : null);
            client.Connect();
            if (opts.Online)
                client.Authenticate(opts.Auth);
            else
                AuthenticateOfflineLightClient(client);
            for (var loaded = 0; loaded < keysToLoad;)
            {
                var count = Math.Min(batchSize, keysToLoad - loaded);
                var data = GenerateLoadBatch(count, keyOffset + loaded);
                client.Send(data, data.Length, count);
                if (opts.Online)
                    client.CompletePendingRequests();
                else
                    CompleteOfflineLightClient(client);
                loaded += count;
                Interlocked.Add(ref keysLoaded, count);
            }
        }

        internal void ValidateFastLoadKeySpace()
        {
            var capacity = SlotKeyEncoder.GetSuffixCapacity(opts.KeyLength - keySource.KeyPrefix.Length);
            if (capacity < opts.DbSize)
                throw new ArgumentException($"--keylength {opts.KeyLength} cannot encode {opts.DbSize} distinct keys for shard {shard}.");
        }

        internal void LoadDataFast(int worker, int workerCount)
        {
            var first = (long)opts.DbSize * worker / workerCount;
            var limit = (long)opts.DbSize * (worker + 1) / workerCount;
            if (first == limit)
                return;
            RespPerfBench.LoadDataFastRange(opts,
                new IPEndPoint(IPAddress.Parse(primaryAddress), primaryPort),
                first, limit, (int)Math.Min(opts.BatchSize.First(), limit - first),
                opts.KeyLength, fixedValue.Length, worker,
                index => keySource.CreateKey(null, (int)index));
            Interlocked.Add(ref keysLoaded, limit - first);
        }

        private byte[] GenerateLoadBatch(int batchSize, int startKeyIndex)
        {
            var sb = new StringBuilder();
            for (var i = 0; i < batchSize; i++)
            {
                var key = keySource.CreateKey(rng, startKeyIndex + i);
                sb.Append($"*3\r\n$3\r\nSET\r\n${key.Length}\r\n{key}\r\n${fixedValue.Length}\r\n{fixedValue}\r\n");
            }
            return Encoding.ASCII.GetBytes(sb.ToString());
        }

        /// <summary>
        /// Run prepared batches through the same send/completion path as worker-pool mode.
        /// </summary>
        public void RunOffline(ManualResetEventSlim startSignal, TimeSpan runTime)
        {
            if (!connectionsInitialized)
                InitializeConnections();
            startSignal.Wait();
            var sw = Stopwatch.StartNew();
            while (!done && sw.Elapsed < runTime)
                ExecuteSingleOfflineBatch();
        }

        /// <summary>
        /// Execute one prepared batch and observe every reply before recording success.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ExecuteSingleOfflineBatch()
        {
            SendSingleOfflineBatch();
            CompletePendingAndRecordOfflineMetrics();
        }

        /// <summary>
        /// Execute a prepared batch, deferring completion only for the void clients.
        /// </summary>
        public void SendSingleOfflineBatch()
        {
            if (workload.PrimaryRequests == null)
                throw new InvalidOperationException("Must prepare an offline workload before sending.");
            if (offlineBatchPending)
                throw new InvalidOperationException("The previous offline batch has not completed.");
            if (!connectionsInitialized)
                InitializeConnections();

            var batchIndex = rng.Next(batchCount);
            var readVariant = workload.ReplicaRequests != null && workload.ReadUseReplica[batchIndex];
            ref var request = ref (readVariant ? ref workload.ReplicaRequests[batchIndex] : ref workload.PrimaryRequests[batchIndex]);
            pendingUsedReplica = readVariant || ShouldUseReplica(request.Operation);
            pendingBatchSize = request.CommandCount;
            pendingBytesSent = request.ByteCount;
            pendingBytesReceived = request.EstimatedResponseBytes;
            pendingStartTimestamp = Stopwatch.GetTimestamp();
            offlineBatchPending = true;
            switch (opts.Client)
            {
                case ClientType.LightClient:
                    var light = pendingUsedReplica ? replicaLightClient : primaryLightClient;
                    light.Send(request.RespData, request.ByteCount, request.CommandCount);
                    break;
                case ClientType.GarnetClientSession:
                    var session = pendingUsedReplica ? replicaGarnetSession : primaryGarnetSession;
                    if (request.Operation == OpType.MGET)
                        session.ExecuteForArray(request.Commands[0]);
                    else
                        for (var i = 0; i < request.CommandCount; i++)
                            session.ExecuteBatch(request.Commands[i]);
                    session.CompletePending(wait: false);
                    break;
                case ClientType.GarnetClient:
                    var client = pendingUsedReplica ? replicaGarnetClient : primaryGarnetClient;
                    for (var i = 0; i < request.CommandCount; i++)
                    {
                        WaitForOfflineCommand(request.Operation switch
                        {
                            OpType.GET => client.StringGetAsync(request.Keys[i]),
                            OpType.SET => client.StringSetAsync(request.Keys[i], fixedValue),
                            OpType.MGET => client.StringGetAsync(request.Keys),
                            OpType.MSET => client.ExecuteForStringResultAsync("MSET", request.Arguments[0]),
                            OpType.INCR => client.StringIncrement(request.Keys[i]),
                            OpType.DEL => client.KeyDeleteAsync(request.Keys[i]),
                            _ => throw new NotSupportedException($"Offline operation {request.Operation} is not supported.")
                        });
                    }
                    break;
                case ClientType.SERedis:
                    var server = pendingUsedReplica ? replicaSERedisServer : primarySERedisServer;
                    for (var i = 0; i < request.CommandCount; i++)
                        WaitForOfflineCommand(server.ExecuteAsync(request.OperationName, request.Arguments[i], CommandFlags.NoRedirect));
                    break;
                default:
                    throw new NotSupportedException($"Offline client {opts.Client} is not supported.");
            }
        }

        /// <summary>
        /// Complete the selected batch and record command counts independently of key counts.
        /// </summary>
        public void CompletePendingAndRecordOfflineMetrics()
        {
            if (!offlineBatchPending)
                throw new InvalidOperationException("No offline batch is pending.");
            if (opts.Client == ClientType.LightClient)
                CompleteOfflineLightClient(pendingUsedReplica ? replicaLightClient : primaryLightClient);
            else if (opts.Client == ClientType.GarnetClientSession)
                (pendingUsedReplica ? replicaGarnetSession : primaryGarnetSession).CompletePending();

            offlineBatchPending = false;
            var elapsed = Stopwatch.GetTimestamp() - pendingStartTimestamp;
            if (elapsed > HISTOGRAM_LOWER_BOUND && elapsed < HISTOGRAM_UPPER_BOUND)
                histogram.RecordValue(elapsed);
            Interlocked.Add(ref opsCompleted, pendingBatchSize);
            Interlocked.Add(ref bytesSent, pendingBytesSent);
            if (opts.Client == ClientType.LightClient)
                Interlocked.Exchange(ref bytesReceived, Interlocked.Read(ref offlineResponseBytes));
            else
                Interlocked.Add(ref bytesReceived, pendingBytesReceived);
            if (pendingUsedReplica)
                Interlocked.Add(ref replicaOps, pendingBatchSize);
            else
                Interlocked.Add(ref primaryOps, pendingBatchSize);
        }

        private void WaitForOfflineCommand(Task task)
        {
            if (!task.Wait(OfflineRequestTimeoutMs, offlineCompletionCancellation.Token))
                throw new TimeoutException($"Offline command timed out for shard {shard}.");
        }

        private void CompleteOfflineLightClient(LightClient client)
        {
            var completed = client.CompletePendingRequests(OfflineRequestTimeoutMs,
                offlineCompletionCancellation?.Token ?? offlineFailureCancellation.Token);
            var error = Volatile.Read(ref offlineResponseError);
            if (error != null)
                ExceptionDispatchInfo.Capture(error).Throw();
            if (!completed)
            {
                offlineCompletionCancellation?.Token.ThrowIfCancellationRequested();
                throw new TimeoutException($"Offline response timed out for shard {shard}.");
            }
        }

        private void AuthenticateOfflineLightClient(LightClient client)
        {
            if (string.IsNullOrEmpty(opts.Auth))
                return;
            var data = Encoding.ASCII.GetBytes($"*2\r\n$4\r\nAUTH\r\n${opts.Auth.Length}\r\n{opts.Auth}\r\n");
            client.Send(data, data.Length, 1);
            CompleteOfflineLightClient(client);
        }

        private void SetOfflineReadOnly(LightClient client)
        {
            var data = "*1\r\n$8\r\nREADONLY\r\n"u8.ToArray();
            client.Send(data, data.Length, 1);
            CompleteOfflineLightClient(client);
        }

        private (int, int) OnOfflineResponse(byte* buffer, int bytesRead, int opType)
        {
            var current = buffer;
            var end = buffer + bytesRead;
            var count = 0;
            try
            {
                while (current < end)
                {
                    var next = current;
                    switch (*next)
                    {
                        case (byte)'*':
                            if (!RespReadUtils.TrySkipArrayReply(ref next, end, allowNestedArrays: false))
                                return CommitOfflineResponses(buffer, current, count);
                            break;
                        case (byte)'$':
                            if (!RespReadUtils.TryReadSignedLengthHeader(out var length, ref next, end))
                                return CommitOfflineResponses(buffer, current, count);
                            if (length > RespLimits.MaxArgumentLengthBytes)
                                throw new InvalidDataException("Offline reply bulk string exceeds the RESP length limit.");
                            if (length >= 0)
                            {
                                if (length + 2L > end - next)
                                    return CommitOfflineResponses(buffer, current, count);
                                next += length;
                                if (next[0] != '\r' || next[1] != '\n')
                                    throw new InvalidDataException("Invalid offline bulk string terminator.");
                                next += 2;
                            }
                            break;
                        case (byte)'-':
                            if (!RespReadUtils.TryReadErrorAsString(out var error, ref next, end))
                                return CommitOfflineResponses(buffer, current, count);
                            throw new InvalidOperationException($"Offline server error at shard {shard}: {error}");
                        case (byte)'+':
                        case (byte)':':
                            var terminator = new ReadOnlySpan<byte>(next, (int)(end - next)).IndexOf("\r\n"u8);
                            if (terminator < 0)
                                return CommitOfflineResponses(buffer, current, count);
                            next += terminator + 2;
                            break;
                        default:
                            throw new InvalidDataException($"Unexpected offline RESP reply type {(char)*next}.");
                    }
                    current = next;
                    count++;
                }
                return CommitOfflineResponses(buffer, current, count);
            }
            catch (Exception exception)
            {
                // The owning worker observes the error; network callbacks must not strand its wait.
                Interlocked.CompareExchange(ref offlineResponseError, exception, null);
                offlineFailureCancellation.Cancel();
                return (bytesRead, count);
            }
        }

        private (int, int) CommitOfflineResponses(byte* buffer, byte* current, int count)
        {
            var consumed = (int)(current - buffer);
            Interlocked.Add(ref offlineResponseBytes, consumed);
            return (consumed, count);
        }
    }
}