// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net;
using System.Net.Security;
using System.Runtime.CompilerServices;
using Garnet.client;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        private GarnetClient primaryGarnetClient;
        private GarnetClient replicaGarnetClient;
        private Task pendingGarnetClientTask;

        private void InitializeGarnetClientConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint, SslClientAuthenticationOptions tls)
        {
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
    }
}