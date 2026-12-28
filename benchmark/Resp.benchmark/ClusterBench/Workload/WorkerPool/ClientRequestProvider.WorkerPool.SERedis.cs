// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using System.Net;
using System.Runtime.CompilerServices;
using StackExchange.Redis;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        private ConnectionMultiplexer primarySERedis;
        private ConnectionMultiplexer replicaSERedis;
        private IServer primarySERedisServer;
        private IServer replicaSERedisServer;
        private Task<RedisResult> pendingSERedisTask;

        private void InitializeSERedisConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint)
        {
            if (opts.DynamicShards)
            {
                var started = Stopwatch.GetTimestamp();
                primarySERedis = ConnectOnlineSERedis(OnlineSERedisConfiguration(primaryAddress, primaryPort, started), started);
                primarySERedisServer = primarySERedis.GetServer(primaryEndpoint);
                if (replicaEndpoint != null)
                {
                    started = Stopwatch.GetTimestamp();
                    replicaSERedis = ConnectOnlineSERedis(OnlineSERedisConfiguration(replicaAddress, replicaPort, started), started);
                    replicaSERedisServer = replicaSERedis.GetServer(replicaEndpoint);
                    WaitForOnlineTask(replicaSERedisServer.ExecuteAsync("READONLY", null, CommandFlags.NoRedirect), started);
                }
                return;
            }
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
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteSERedis(in Request request, bool useReplica)
        {
            var server = useReplica ? replicaSERedisServer : primarySERedisServer;
            for (var i = 0; i < request.CommandCount; i++)
                WaitForOfflineCommand(server.ExecuteAsync(request.OperationName, request.Arguments[i], CommandFlags.NoRedirect));
        }

        private void RunOnlineSERedis(ManualResetEventSlim startSignal, TimeSpan runTime)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(opts.IntraThreadParallelism, 1);
            InitializeConnections();
            var tasks = new Task[opts.IntraThreadParallelism];
            startSignal.Wait();

            var sw = Stopwatch.StartNew();
            while (!done && sw.Elapsed < runTime)
            {
                var opStart = Stopwatch.GetTimestamp();
                var primaryCount = 0;
                var replicaCount = 0;
                for (var i = 0; i < tasks.Length; i++)
                {
                    var op = SelectOpType();
                    var key = CreateKey(opts.DbSize);
                    var useReplica = ShouldUseReplica(op);
                    tasks[i] = SendSERedisCommand(op, key, useReplica);
                    if (useReplica)
                        replicaCount++;
                    else
                        primaryCount++;
                }

                Task.WaitAll(tasks);

                var elapsed = Stopwatch.GetTimestamp() - opStart;
                if (elapsed > HISTOGRAM_LOWER_BOUND && elapsed < HISTOGRAM_UPPER_BOUND)
                    histogram.RecordValue(elapsed);
                _ = Interlocked.Add(ref opsCompleted, tasks.Length);
                _ = Interlocked.Add(ref primaryOps, primaryCount);
                _ = Interlocked.Add(ref replicaOps, replicaCount);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Task<RedisResult> SendSERedisCommand(OpType op, string key, bool useReplica, string value = null)
        {
            var server = useReplica ? replicaSERedisServer : primarySERedisServer;
            var flags = CommandFlags.NoRedirect | (opts.DynamicShards ? CommandFlags.CommandRetryNever : CommandFlags.None);
            return op switch
            {
                OpType.GET => server.ExecuteAsync("GET", [key], flags),
                OpType.SET => server.ExecuteAsync("SET", [key, value ?? GenerateValue()], flags),
                OpType.INCR => server.ExecuteAsync("INCR", [key], flags),
                OpType.DEL => server.ExecuteAsync("DEL", [key], flags),
                _ => throw new NotSupportedException($"Online SERedis operation {op} is not supported.")
            };
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SendSingleSERedis(OpType op, string key, bool useReplica)
        {
            pendingSERedisTask = SendSERedisCommand(op, key, useReplica);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CompleteSingleSERedis()
        {
            pendingSERedisTask.GetAwaiter().GetResult();
            pendingSERedisTask = null;
        }
    }
}