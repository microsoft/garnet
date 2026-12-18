// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.cluster
{
    /// <summary>
    /// Protects the keys of a migrating slot while their batch is sent. Client requests on those keys are decided by an
    /// <see cref="IKeyProtectionPolicy"/>, which reads the published state of every migrate operation's batch protection.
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
    /// client sessions read its published state through an <see cref="IKeyProtectionPolicy"/>. The session runs an epoch barrier after every published transition
    /// that adds protection (to <see cref="BatchState.Transmitting"/> or <see cref="BatchState.Deleting"/>), which is what makes
    /// the plain field writes visible in order. Releasing to <see cref="BatchState.Idle"/> needs no barrier.
    /// </para>
    /// </remarks>
    /// <typeparam name="TSelf">The implementing struct.</typeparam>
    internal interface IMigrationBatchProtection<TSelf>
        where TSelf : struct, IMigrationBatchProtection<TSelf>
    {
        /// <summary>
        /// Whether a batch must be deleted from the source before its protection is released.
        /// When true, the migrate operation publishes <see cref="BatchState.Deleting"/> and deletes the batch's keys before
        /// publishing <see cref="BatchState.Idle"/>.
        /// </summary>
        static abstract bool RequiresLocalDelete { get; }

        /// <summary>
        /// Whether this batch protection needs the batch's scanned log range (<see cref="CollectedBatch.HasAddressRange"/>).
        /// MIGRATE ... KEYS has no range, so it can only use batch protections that return false.
        /// </summary>
        static abstract bool RequiresAddressRange { get; }

        /// <summary>
        /// Currently published state.
        /// </summary>
        BatchState State { get; }

        /// <summary>
        /// Build the batch protection for <paramref name="batch"/>, replacing the previous batch's.
        /// Call only while nothing is protected (<see cref="BatchState.Idle"/>).
        /// Clients do not see the batch until <see cref="BatchState.Transmitting"/> is published.
        /// </summary>
        void Prepare(in CollectedBatch batch);

        /// <summary>
        /// Publish <paramref name="next"/> to client sessions. Only sets the state; the caller runs the epoch barrier.
        /// </summary>
        void PublishStateTransition(BatchState next);
    }
}