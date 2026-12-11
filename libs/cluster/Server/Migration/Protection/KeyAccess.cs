// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Garnet.cluster
{
    /// <summary>
    /// Decision for a request on a key in a MIGRATING slot.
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