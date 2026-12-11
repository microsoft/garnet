// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// Protects the keys of a migrating slot while their batch is sent, and decides how client requests on them are served.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Implementations are structs so that generic code over <typeparamref name="TSelf"/> is compiled per implementation,
    /// making calls direct and inlinable. Each <see cref="MigrateSession.MigrateOperation{TBatchProtection}"/> holds its own
    /// batch protection in a field and exposes it by <c>ref</c>; never copy a batch protection into a local, because a copy
    /// shares the filter's arrays but not its other state.
    /// </para>
    /// <para>
    /// One writer (the migrate operation) calls <see cref="Prepare"/> and <see cref="PublishStateTransition"/>; any number of
    /// client sessions call <see cref="Check"/>. The session runs an epoch barrier after every published transition
    /// except the one to <see cref="BatchState.Idle"/>, which is what makes the plain field writes visible in order.
    /// </para>
    /// </remarks>
    /// <typeparam name="TSelf">The implementing struct.</typeparam>
    internal interface IMigrationBatchProtection<TSelf>
        where TSelf : struct, IMigrationBatchProtection<TSelf>
    {
        /// <summary>
        /// Whether a batch must be deleted from the source before it is committed.
        /// When true, the migrate operation publishes <see cref="BatchState.Deleting"/> and deletes the batch's keys before
        /// publishing <see cref="BatchState.Committed"/>.
        /// </summary>
        static abstract bool RequiresLocalDelete { get; }

        /// <summary>
        /// Whether this batch protection needs the batch's scanned log range (<see cref="CollectedBatch.HasAddressRange"/>).
        /// MIGRATE ... KEYS has no range, so it can only use batch protections that return false.
        /// </summary>
        static abstract bool RequiresAddressRange { get; }

        /// <summary>
        /// Decide how a request on <paramref name="key"/>, in a slot this session migrates, is served.
        /// The decision covers every migrate operation of the session.
        /// </summary>
        /// <typeparam name="TApi">Storage API of the calling session, kept generic so storage calls stay direct.</typeparam>
        /// <param name="api">Storage API of the calling session, used by batch protections that look the key up.</param>
        /// <param name="operations">All the session's migrate operations, whose batch protections are read in place.</param>
        /// <param name="key">The requested key.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        static abstract KeyAccess Check<TApi>(ref TApi api, ReadOnlySpan<MigrateSession.MigrateOperation<TSelf>> operations, PinnedSpanByte key, bool readOnly)
            where TApi : IGarnetApi;

        /// <summary>
        /// Currently published state.
        /// </summary>
        BatchState State { get; }

        /// <summary>
        /// Build the batch protection for <paramref name="batch"/>, replacing the previous batch's.
        /// Call only while nothing is protected (<see cref="BatchState.Idle"/> or <see cref="BatchState.Committed"/>).
        /// Clients do not see the batch until <see cref="BatchState.Transmitting"/> is published.
        /// </summary>
        void Prepare(in CollectedBatch batch);

        /// <summary>
        /// Publish <paramref name="next"/> to client sessions. Only sets the state; the caller runs the epoch barrier.
        /// </summary>
        void PublishStateTransition(BatchState next);
    }
}