// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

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

        private void InitializeSERedisConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint)
        {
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
    }
}