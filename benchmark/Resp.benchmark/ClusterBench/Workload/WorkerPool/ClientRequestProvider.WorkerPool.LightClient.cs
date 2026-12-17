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
            var onResponse = opts.Online
                ? new LightClient.OnResponseDelegateUnsafe(OnResponse)
                : OnOfflineResponse;
            var bufferSize = offlineBufferSize > 0 ? offlineBufferSize : (1 << 17);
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
        private void CompleteSingleLightClient(bool useReplica)
        {
            var client = (useReplica && replicaLightClient != null) ? replicaLightClient : primaryLightClient;
            client.CompletePendingRequests();
        }
    }
}