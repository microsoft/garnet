// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.cluster
{
    /// <summary>
    /// Published state of one migrate operation's batch, as seen by client sessions.
    /// Every transition except the one to <see cref="Idle"/> is followed by an epoch barrier.
    /// </summary>
    internal enum BatchState : byte
    {
        /// <summary>
        /// Nothing is published. Clients ignore the batch.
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

        /// <summary>
        /// The batch belongs to the destination; access to its keys gets ASK.
        /// </summary>
        Committed,
    }
}