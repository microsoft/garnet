// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net;
using System.Net.Security;
using System.Runtime.CompilerServices;
using Garnet.common;

namespace Resp.benchmark
{
    public unsafe partial class ClientRequestProvider
    {
        private LightClient primaryLightClient;
        private LightClient replicaLightClient;

        private void InitializeLightClientConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint, SslClientAuthenticationOptions tls)
        {
            var bufferSize = offlineBufferSize > 0 ? offlineBufferSize : (1 << 17);
            primaryLightClient = new LightClient(primaryEndpoint,
                (int)opts.Op, OnOfflineResponse, bufferSize, tls);
            primaryLightClient.Connect();
            AuthenticateOfflineLightClient(primaryLightClient);
            if (replicaEndpoint != null)
            {
                var replicaOp = workload.ReplicaRequests != null ? GetReadOperationType() : opts.Op;
                replicaLightClient = new LightClient(replicaEndpoint, (int)replicaOp, OnOfflineResponse, bufferSize, tls);
                replicaLightClient.Connect();
                AuthenticateOfflineLightClient(replicaLightClient);
                SetOfflineReadOnly(replicaLightClient);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteLightClient(in Request request, bool useReplica)
        {
            var client = useReplica ? replicaLightClient : primaryLightClient;
            client.Send(request.RespData, request.ByteCount, request.CommandCount);
        }
    }
}