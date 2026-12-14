// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Globalization;

namespace Garnet.cluster
{
    /// <summary>
    /// Client name (CLIENT SETNAME) that binds a replication connection to one replica attach attempt:
    /// <c>{role}:{attachId:N}</c>. The receiving session reads the identity from its own connection name.
    /// </summary>
    internal static class ReplicaAttachConnectionName
    {
        /// <summary>Replica to primary connection that initiates a disk-based attach.</summary>
        internal const string ReplicaAttach = "TryReplicateDiskbasedSyncAsync";

        /// <summary>Primary to replica connection that sends the checkpoint and signals recovery.</summary>
        internal const string CheckpointTransfer = "SendCheckpoint";

        const int GuidLength = 32;

        /// <summary>
        /// Build a connection name that carries the attach identity.
        /// </summary>
        /// <param name="role">Role prefix of the connection.</param>
        /// <param name="attachId">Attach identity to append; the role alone is returned when null.</param>
        /// <returns>The connection name.</returns>
        internal static string Create(string role, Guid? attachId)
            => attachId.HasValue ? string.Create(CultureInfo.InvariantCulture, $"{role}:{attachId.Value:N}") : role;

        /// <summary>
        /// Extract the attach identity from a connection name.
        /// </summary>
        /// <param name="clientName">Connection name to parse.</param>
        /// <param name="attachId">The attach identity, if present.</param>
        /// <returns>True if the name carries an attach identity.</returns>
        internal static bool TryParse(string clientName, out Guid attachId)
        {
            attachId = default;
            return clientName != null &&
                clientName.Length > GuidLength + 1 &&
                clientName[^(GuidLength + 1)] == ':' &&
                Guid.TryParseExact(clientName.AsSpan(clientName.Length - GuidLength), "N", out attachId);
        }
    }
}