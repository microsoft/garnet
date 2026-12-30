// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net.Sockets;
using Garnet.common;
using Garnet.networking;
using Microsoft.Extensions.Logging;

namespace Garnet.server
{
    internal sealed class LightClientTcpNetworkHandler : TcpNetworkHandler<LightClient>
    {
        public LightClientTcpNetworkHandler(LightClient serverHook, Socket socket, NetworkBufferSettings networkBufferSettings, LimitedFixedBufferPool networkPool, bool useTLS, IMessageConsumer messageConsumer, int networkSendThrottleMax = 8, ILogger logger = null)
            : base(serverHook, socket, networkBufferSettings, networkPool, useTLS, messageConsumer, networkSendThrottleMax: networkSendThrottleMax, logger: logger)
        {
        }

        /// <summary>
        /// The receive buffer, which <see cref="LightClient.ResponseBuffer"/> exposes as an array.
        /// </summary>
        public byte[] RawTransportBuffer => transportReceiveBuffer.array;

        /// <inheritdoc />
        protected override bool UseNativeOversizedReceiveBuffers => false;
    }
}