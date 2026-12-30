// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// Decides how a client request on a key in a MIGRATING slot is served, from the published state of a migrate
    /// session's batch protections and the calling client session's own storage access.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <see cref="MigrationManager"/> creates a policy for each request, bound to the calling client session's own storage
    /// API, and passes it by <c>ref</c> to generic code constrained on this interface, so calls are direct and inlinable;
    /// no virtual call is made per request. Implementations are <c>ref struct</c>s referencing that API, so a policy can
    /// never outlive the request or be shared with another session.
    /// </para>
    /// <para>
    /// The policy owns the order of its reads: published batch state and storage lookups run while the caller holds
    /// its epoch, and each policy reads them in the order that keeps its decision correct.
    /// </para>
    /// </remarks>
    internal interface IKeyProtectionPolicy
    {
        /// <summary>
        /// Decide how a request on <paramref name="key"/>, in MIGRATING slot <paramref name="slot"/>, is served.
        /// </summary>
        /// <param name="session">The migrate session registered for <paramref name="slot"/>, or null if there is none.</param>
        /// <param name="key">The requested key.</param>
        /// <param name="slot">Slot of <paramref name="key"/>.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        KeyAccess CanOperateOnKey(MigrateSession session, PinnedSpanByte key, int slot, bool readOnly);
    }

    /// <summary>
    /// Decision of an <see cref="IKeyProtectionPolicy"/> for a request on a key in a MIGRATING slot.
    /// </summary>
    internal enum KeyAccess : byte
    {
        /// <summary>
        /// The source owns the key; serve the request locally.
        /// </summary>
        Ok,

        /// <summary>
        /// The key is part of a batch being sent or deleted; release the epoch and retry.
        /// </summary>
        Wait,

        /// <summary>
        /// The destination owns the key; reply with -ASK.
        /// </summary>
        Ask,
    }
}