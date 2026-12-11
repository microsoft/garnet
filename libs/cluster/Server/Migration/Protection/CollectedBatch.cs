// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// A batch gathered by a migrate operation (slot scan) or given by the command (explicit keys),
    /// handed to <see cref="IMigrationBatchProtection{TSelf}.Prepare"/> before it is published.
    /// </summary>
    /// <remarks>
    /// Holds either <see cref="Keys"/> (gathered and copied by a scan) or <see cref="ExplicitKeys"/>
    /// (the command's keys, used in place without copying).
    /// </remarks>
    internal readonly ref struct CollectedBatch
    {
        /// <summary>
        /// Address used when the batch was not gathered from a log range.
        /// </summary>
        public const long NoAddress = -1;

        /// <summary>
        /// Gathered keys to protect and send, with their namespaces for vector set elements, or null.
        /// </summary>
        public readonly ArgSliceVector Keys;

        /// <summary>
        /// Keys given by MIGRATE ... KEYS, with their deletion marks (ignored here). Empty when <see cref="Keys"/> is set.
        /// </summary>
        public readonly ReadOnlySpan<(PinnedSpanByte Key, bool)> ExplicitKeys;

        /// <summary>
        /// Start of the scanned log range, inclusive, or <see cref="NoAddress"/>.
        /// </summary>
        public readonly long FromAddress;

        /// <summary>
        /// End of the scanned log range, exclusive, or <see cref="NoAddress"/>.
        /// </summary>
        public readonly long ToAddress;

        /// <summary>
        /// A gathered batch with no log range.
        /// </summary>
        public CollectedBatch(ArgSliceVector keys)
            : this(keys, NoAddress, NoAddress)
        {
        }

        /// <summary>
        /// A batch gathered by scanning the log range [<paramref name="fromAddress"/>, <paramref name="toAddress"/>).
        /// </summary>
        public CollectedBatch(ArgSliceVector keys, long fromAddress, long toAddress)
        {
            Keys = keys;
            FromAddress = fromAddress;
            ToAddress = toAddress;
        }

        /// <summary>
        /// The keys of MIGRATE ... KEYS, used in place. They have no log range.
        /// </summary>
        public CollectedBatch(ReadOnlySpan<(PinnedSpanByte Key, bool)> explicitKeys)
        {
            ExplicitKeys = explicitKeys;
            FromAddress = NoAddress;
            ToAddress = NoAddress;
        }

        /// <summary>
        /// Whether the batch carries a scanned log range.
        /// </summary>
        public bool HasAddressRange => FromAddress != NoAddress;
    }
}