// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using Garnet.server;

namespace Garnet.cluster
{
    internal sealed unsafe partial class ClusterSession : IClusterSession
    {
        private bool TryFAILOVER()
        {
            var replicaAddress = string.Empty;
            var replicaPort = 0;
            var hasTarget = false;
            var timeout = -1;
            var abort = false;
            var force = false;

            var currTokenIdx = 0;
            while (currTokenIdx < parseState.Count)
            {
                if (!parseState.TryGetFailoverOption(currTokenIdx, out var failoverOption) ||
                    failoverOption == FailoverOption.DEFAULT || failoverOption == FailoverOption.INVALID)
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_SYNTAX_ERROR, ref dcurr, dend))
                        SendAndReset();

                    return true;
                }

                currTokenIdx++;

                switch (failoverOption)
                {
                    case FailoverOption.TO:
                        hasTarget = true;

                        // 1. Address
                        replicaAddress = parseState.GetString(currTokenIdx++);

                        // 2. Port
                        if (!parseState.TryGetInt(currTokenIdx++, out replicaPort))
                        {
                            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER, ref dcurr, dend))
                                SendAndReset();
                            return true;
                        }
                        break;
                    case FailoverOption.TIMEOUT:
                        if (!parseState.TryGetInt(currTokenIdx++, out timeout))
                        {
                            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER, ref dcurr, dend))
                                SendAndReset();
                            return true;
                        }
                        break;
                    case FailoverOption.ABORT:
                        abort = true;
                        break;
                    case FailoverOption.FORCE:
                        force = true;
                        break;
                    default:
                        throw new Exception($"Failover option {failoverOption} not supported");
                }
            }

            if (abort)
            {
                // A canceled handoff must not restore primary status after takeover may have started.
                clusterProvider.failoverManager.TryAbortReplicaFailover();
                while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            if (clusterProvider.clusterManager.CurrentConfig.LocalNodeRole != NodeRole.PRIMARY)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_CANNOT_FAILOVER_FROM_NON_MASTER, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            // Validate failing over node config
            if (hasTarget)
            {
                var replicaNodeId = clusterProvider.clusterManager.CurrentConfig.GetWorkerNodeIdFromAddress(replicaAddress, replicaPort) ??
                    clusterProvider.clusterManager.CurrentConfig.GetWorkerNodeIdFromAddressOrHostname(replicaAddress, replicaPort);
                if (replicaNodeId == null)
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_UNKNOWN_ENDPOINT, ref dcurr, dend))
                        SendAndReset();
                    return true;
                }

                var worker = clusterProvider.clusterManager.CurrentConfig.GetWorkerFromNodeId(replicaNodeId);
                if (worker.Role != NodeRole.REPLICA)
                {
                    while (!RespWriteUtils.TryWriteError($"ERR Node @{replicaAddress}:{replicaPort} is not a replica.", ref dcurr, dend))
                        SendAndReset();
                    return true;
                }

                if (worker.ReplicaOfNodeId != clusterProvider.clusterManager.CurrentConfig.LocalNodeId)
                {
                    while (!RespWriteUtils.TryWriteError($"ERR Node @{replicaAddress}:{replicaPort} is not my replica.", ref dcurr, dend))
                        SendAndReset();
                    return true;
                }

                replicaAddress = worker.PeerAddress;
                replicaPort = worker.PeerPort;
            }
            else if (clusterProvider.clusterManager.CurrentConfig.GetLocalNodeReplicaIds().Count == 0)
            {
                while (!RespWriteUtils.TryWriteError("ERR FAILOVER requires connected replicas."u8, ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            var timeoutTimeSpan = timeout <= 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromMilliseconds(timeout);
            if (!clusterProvider.failoverManager.TryStartPrimaryFailover(replicaAddress, replicaPort, force ? FailoverOption.FORCE : FailoverOption.DEFAULT, timeoutTimeSpan))
            {
                while (!RespWriteUtils.TryWriteError("ERR failed to start failover", ref dcurr, dend))
                    SendAndReset();
                return true;
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }
    }
}