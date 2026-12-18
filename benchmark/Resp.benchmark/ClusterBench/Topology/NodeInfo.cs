// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>Identity and endpoint of a primary or replica node.</summary>
    public class NodeInfo
    {
        /// <summary>Node ID from CLUSTER NODES output.</summary>
        public string NodeId { get; }

        /// <summary>Host address of the node.</summary>
        public string Address { get; }

        /// <summary>Port of the node.</summary>
        public int Port { get; }

        /// <summary>Creates immutable node metadata.</summary>
        /// <param name="nodeId">Cluster node ID.</param>
        /// <param name="address">Host address.</param>
        /// <param name="port">Listening port.</param>
        public NodeInfo(string nodeId, string address, int port)
        {
            NodeId = nodeId;
            Address = address;
            Port = port;
        }

        /// <inheritdoc/>
        public override string ToString() => $"{Address}:{Port}";
    }
}