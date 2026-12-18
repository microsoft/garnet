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
        private GarnetClientSession primaryGarnetSession;
        private GarnetClientSession replicaGarnetSession;

        private void InitializeGarnetClientSessionConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint, SslClientAuthenticationOptions tls)
        {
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
        }

        private void InitializeSessionCommand(GarnetClientSession session, params string[] command)
        {
            session.Execute(command);
            session.CompletePending();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ExecuteGarnetClientSession(in Request request, bool useReplica)
        {
            var session = useReplica ? replicaGarnetSession : primaryGarnetSession;
            if (request.Operation == OpType.MGET)
                session.ExecuteForArray(request.Commands[0]);
            else
                for (var i = 0; i < request.CommandCount; i++)
                    session.ExecuteBatch(request.Commands[i]);
            session.CompletePending(wait: false);
        }
    }
}