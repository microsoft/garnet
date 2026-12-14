// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Garnet.common;
using Garnet.server;

namespace Garnet.cluster
{
    /// <summary>
    /// Key-based protection: a Bloom filter over the batch's keys, and deletion of each batch from the source before its
    /// protection is released. <see cref="CollectionBasedKeyProtectionPolicy"/> decides client requests from it, with an existence check for ownership.
    /// </summary>
    /// <remarks>
    /// The protocol of the former MigrationBatch sketch, behind <see cref="IMigrationBatchProtection{TSelf}"/>.
    /// It needs no log range, so it serves MIGRATE ... SLOTS and MIGRATE ... KEYS.
    /// </remarks>
    /// <typeparam name="TFilter">Membership filter, stored inline.</typeparam>
    internal struct CollectionBasedBatchProtection<TFilter> : IMigrationBatchProtection<CollectionBasedBatchProtection<TFilter>>
        where TFilter : struct, IBloomFilter
    {
        TFilter membershipFilter;
        BatchState state;

        /// <summary>
        /// Create an idle protection around <paramref name="membershipFilter"/>.
        /// </summary>
        public CollectionBasedBatchProtection(TFilter membershipFilter)
        {
            this.membershipFilter = membershipFilter;
            state = BatchState.Idle;
        }

        /// <inheritdoc/>
        public static bool RequiresLocalDelete => true;

        /// <inheritdoc/>
        public static bool RequiresAddressRange => false;

        /// <inheritdoc/>
        public readonly BatchState State => state;

        /// <inheritdoc/>
        public void Prepare(in CollectedBatch batch)
        {
            Debug.Assert(state == BatchState.Idle, $"Cannot prepare a batch while {state} is published");
            membershipFilter.Clear();
            if (batch.Keys != null)
            {
                foreach (var (ns, key, hasNamespace) in batch.Keys)
                {
                    var seed = hasNamespace ? (uint)VectorManager.ExtractContextFromNamespaces(ns.ReadOnlySpan) : 0;
                    membershipFilter.Add(key.ReadOnlySpan, seed);
                }
            }

            foreach (var (key, _) in batch.ExplicitKeys)
                membershipFilter.Add(key.ReadOnlySpan);
        }

        /// <summary>
        /// Add <paramref name="key"/> to the published protection without rebuilding it, for keys collected one at a time
        /// while the protection stays published. Callers serialize additions. A reader may miss a key while it is being
        /// added, so the key must stay protected otherwise until an epoch barrier follows the addition.
        /// </summary>
        /// <param name="key">The key to protect.</param>
        internal void Protect(ReadOnlySpan<byte> key) => membershipFilter.Add(key);

        /// <inheritdoc/>
        public void PublishStateTransition(BatchState next)
        {
            Debug.Assert(IsValidTransition(state, next), $"Invalid migration batch transition {state} -> {next}");
            state = next;
        }

        /// <summary>
        /// Whether no migrate operation's published batch blocks the request. Blocks while any migrate operation that may
        /// hold the key is <see cref="BatchState.Deleting"/>, or is <see cref="BatchState.Transmitting"/> and the request
        /// writes. A Bloom-filter false positive only makes a request wait for an unrelated batch, and a match in one
        /// operation must not hide a protected batch in another. <see cref="CollectionBasedKeyProtectionPolicy"/> decides ownership afterwards.
        /// </summary>
        /// <param name="operations">All the session's migrate operations.</param>
        /// <param name="keyHash">Unmasked MurmurHash2x64A hash of the requested key.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        internal static bool CanAccess(ReadOnlySpan<MigrateSession.MigrateOperation<CollectionBasedBatchProtection<TFilter>>> operations, ulong keyHash, bool readOnly)
        {
            foreach (var operation in operations)
            {
                if (!operation.BatchProtection.CanAccess(keyHash, readOnly))
                    return false;
            }

            return true;
        }

        /// <summary>
        /// Whether this protection lets a request on the key proceed: it blocks while it may hold the key and is
        /// <see cref="BatchState.Deleting"/>, or is <see cref="BatchState.Transmitting"/> and the request writes.
        /// </summary>
        /// <param name="keyHash">Unmasked MurmurHash2x64A hash of the requested key.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        internal bool CanAccess(ulong keyHash, bool readOnly)
        {
            if (!membershipFilter.Contains(keyHash))
                return true;

            switch (state)
            {
                case BatchState.Idle:
                    return true;
                case BatchState.Transmitting:
                    return readOnly;
                case BatchState.Deleting:
                    return false;
                default:
                    ThrowInvalidState(state);
                    return false;
            }
        }

        /// <summary>
        /// Whether the batch's membership filter may contain the key. False positives are possible; false negatives are not.
        /// </summary>
        /// <param name="keyHash">Unmasked MurmurHash2x64A hash of the key, seeded with its namespace for vector set elements.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool Contains(ulong keyHash) => membershipFilter.Contains(keyHash);

        /// <summary>
        /// Transitions: Idle → Transmitting → Deleting, and back to Idle from any state
        /// (batch sent and deleted, or migration failed and released its protection).
        /// </summary>
        static bool IsValidTransition(BatchState current, BatchState next)
            => next == BatchState.Idle || (current, next) switch
            {
                (BatchState.Idle, BatchState.Transmitting) => true,
                (BatchState.Transmitting, BatchState.Deleting) => true,
                // TODO: MIGRATE ... KEYS with vector sets reuses its single batch protection for the namespace pass,
                // which leaves it Idle without the user's keys before they are deleted. Remove this case with the fix.
                (BatchState.Idle, BatchState.Deleting) => true,
                _ => false,
            };

        [MethodImpl(MethodImplOptions.NoInlining)]
        static void ThrowInvalidState(BatchState state)
            => throw new GarnetException($"Invalid migration batch state: {state}");
    }
}