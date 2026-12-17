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

        private void InitializeGarnetSessionConnections(IPEndPoint primaryEndpoint, IPEndPoint replicaEndpoint, SslClientAuthenticationOptions tls)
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
        private void CompleteSingleGarnetSession(bool useReplica)
        {
            var session = (useReplica && replicaGarnetSession != null) ? replicaGarnetSession : primaryGarnetSession;
            session.CompletePending();
        }
    }
}