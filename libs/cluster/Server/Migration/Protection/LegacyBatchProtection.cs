// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Garnet.common;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// Key-based protection: a Bloom filter over the batch's keys, an existence check for ownership,
    /// and deletion of each batch from the source before it is committed.
    /// </summary>
    /// <remarks>
    /// The protocol of the former MigrationBatch sketch with <see cref="MigrateSession"/>'s <c>CanAccessKey</c>
    /// and <c>ClusterSlotVerify</c>'s existence check, behind <see cref="IMigrationBatchProtection{TSelf}"/>.
    /// It needs no log range, so it serves MIGRATE ... SLOTS and MIGRATE ... KEYS.
    /// </remarks>
    /// <typeparam name="TFilter">Membership filter, stored inline.</typeparam>
    internal struct LegacyBatchProtection<TFilter> : IMigrationBatchProtection<LegacyBatchProtection<TFilter>>
        where TFilter : struct, IBloomFilter
    {
        TFilter membershipFilter;
        BatchState state;

        /// <summary>
        /// Create an idle protection around <paramref name="membershipFilter"/>.
        /// </summary>
        public LegacyBatchProtection(TFilter membershipFilter)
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
            Debug.Assert(state is BatchState.Idle or BatchState.Committed, $"Cannot prepare a batch while {state} is published");
            membershipFilter.Clear();
            state = BatchState.Idle;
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

        /// <inheritdoc/>
        public void PublishStateTransition(BatchState next)
        {
            Debug.Assert(IsValidTransition(state, next), $"Invalid migration batch transition {state} -> {next}");
            state = next;
        }

        /// <inheritdoc/>
        /// <remarks>
        /// Waits while any migrate operation that may hold the key is <see cref="BatchState.Deleting"/>, or is
        /// <see cref="BatchState.Transmitting"/> and the request writes. Otherwise the key is owned by the source
        /// if it exists there, and by the destination if not. A Bloom-filter false positive only makes a request wait
        /// for an unrelated batch, and a match in one operation must not hide a protected batch in another.
        /// </remarks>
        public static KeyAccess Check<TApi>(ref TApi api, ReadOnlySpan<MigrateSession.MigrateOperation<LegacyBatchProtection<TFilter>>> operations, PinnedSpanByte key, bool readOnly)
            where TApi : IGarnetApi
        {
            if (!CanAccess(operations, HashUtils.MurmurHash2x64A(key.ReadOnlySpan), readOnly))
                return KeyAccess.Wait;

            return api.EXISTS(key) == GarnetStatus.OK ? KeyAccess.Ok : KeyAccess.Ask;
        }

        /// <summary>
        /// Whether no migrate operation's published batch blocks the request: the protection half of <see cref="Check"/>,
        /// without the existence check.
        /// </summary>
        /// <param name="operations">All the session's migrate operations.</param>
        /// <param name="keyHash">Unmasked MurmurHash2x64A hash of the requested key.</param>
        /// <param name="readOnly">Whether the request only reads the key.</param>
        internal static bool CanAccess(ReadOnlySpan<MigrateSession.MigrateOperation<LegacyBatchProtection<TFilter>>> operations, ulong keyHash, bool readOnly)
        {
            foreach (var operation in operations)
            {
                ref var batchProtection = ref operation.BatchProtection;
                if (!batchProtection.Contains(keyHash))
                    continue;

                switch (batchProtection.state)
                {
                    case BatchState.Idle:
                    case BatchState.Committed:
                        break;
                    case BatchState.Transmitting:
                        if (!readOnly)
                            return false;
                        break;
                    case BatchState.Deleting:
                        return false;
                    default:
                        ThrowInvalidState(batchProtection.state);
                        break;
                }
            }

            return true;
        }

        /// <summary>
        /// Whether the batch's membership filter may contain the key. False positives are possible; false negatives are not.
        /// </summary>
        /// <param name="keyHash">Unmasked MurmurHash2x64A hash of the key, seeded with its namespace for vector set elements.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool Contains(ulong keyHash) => membershipFilter.Contains(keyHash);

        /// <summary>
        /// Legacy transitions: Idle → Transmitting → Deleting → Committed, and back to Idle from any state
        /// (batch retired, or migration failed and released its protection).
        /// </summary>
        static bool IsValidTransition(BatchState current, BatchState next)
            => next == BatchState.Idle || (current, next) switch
            {
                (BatchState.Idle, BatchState.Transmitting) => true,
                (BatchState.Transmitting, BatchState.Deleting) => true,
                (BatchState.Deleting, BatchState.Committed) => true,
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