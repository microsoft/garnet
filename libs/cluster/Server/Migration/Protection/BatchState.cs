// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.cluster
{
    /// <summary>
    /// Published state of one migrate operation's batch, as seen by client sessions.
    /// Every transition that adds protection (to <see cref="Transmitting"/> or <see cref="Deleting"/>) is followed by an
    /// epoch barrier. Releasing to <see cref="Idle"/> needs none: a request that still sees the previous state only waits
    /// and retries, and the next batch's keys are not protected until its own barrier.
    /// </summary>
    internal enum BatchState : byte
    {
        /// <summary>
        /// Nothing is protected. Clients ignore the batch. A batch returns here once it is sent (and deleted, when deleted
        /// locally); ownership of its keys is then decided by the <see cref="IKeyProtectionPolicy"/>.
        /// </summary>
        Idle,

        /// <summary>
        /// The batch is being sent. Writes to its keys wait; reads are allowed.
        /// </summary>
        Transmitting,

        /// <summary>
        /// Only when the batch is deleted locally (always for <see cref="CollectionBasedBatchProtection{TFilter}"/>): the local copy of the batch is being deleted. All access to its keys waits.
        /// </summary>
        Deleting,
    }
}