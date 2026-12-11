// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.CompilerServices;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// Client-side decision for <see cref="CollectionBasedBatchProtection{TFilter}"/>: wait while a batch that may hold the key is
    /// being sent or deleted; otherwise the source owns the key if it exists here, and the destination owns it if not.
    /// </summary>
    internal readonly ref struct CollectionBasedKeyProtectionPolicy : IKeyProtectionPolicy
    {
        readonly ref BasicGarnetApi api;

        /// <summary>
        /// Create a policy for one request that looks keys up through <paramref name="api"/>, the calling client session's storage API.
        /// </summary>
        public CollectionBasedKeyProtectionPolicy(ref BasicGarnetApi api) => this.api = ref api;

        /// <inheritdoc/>
        /// <remarks>
        /// Reads the published batch state before the existence check. The existence check is only meaningful once the
        /// state rules out deletion: a key's deletion runs during <see cref="BatchState.Deleting"/> without waiting for
        /// requests already holding their epoch, so checking existence first could observe a key that is deleted and
        /// committed before the state is read, and serve the request on the source.
        /// With no migrate session for the slot, no batch is in flight and ownership follows existence alone.
        /// </remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public KeyAccess CanOperateOnKey(MigrateSession session, PinnedSpanByte key, int slot, bool readOnly)
        {
            if (session != null && !session.CanAccessKey(key, slot, readOnly))
                return KeyAccess.Wait;

            return api.EXISTS(key) == GarnetStatus.OK ? KeyAccess.Ok : KeyAccess.Ask;
        }
    }
}