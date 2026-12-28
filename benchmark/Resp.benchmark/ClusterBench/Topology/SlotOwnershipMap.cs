// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Net;

namespace Resp.benchmark
{
    /// <summary>Coordinates MOVED ownership transfers between the startup shards.</summary>
    public sealed class SlotOwnershipMap
    {
        readonly Lock updateLock = new();
        readonly ShardInfo[] owners = new ShardInfo[SlotPrefixCatalog.SlotCount];
        readonly Dictionary<IPEndPoint, ShardInfo> endpoints = new();

        /// <summary>Captures the initial owners after dynamic sources have been initialized.</summary>
        /// <param name="shards">Startup shards sharing the same immutable dataset.</param>
        public SlotOwnershipMap(IReadOnlyList<ShardInfo> shards)
        {
            ArgumentNullException.ThrowIfNull(shards);
            foreach (var shard in shards)
            {
                if (shard.KeySource is not DynamicShardKeySource)
                    throw new ArgumentException("Ownership tracking requires dynamic key sources.", nameof(shards));
                endpoints.Add(new IPEndPoint(IPAddress.Parse(shard.Primary.Address), shard.Primary.Port), shard);
                foreach (var (start, end) in shard.InitialSlotRanges)
                {
                    for (var slot = start; slot <= end; slot++)
                    {
                        if ((uint)slot >= owners.Length || owners[slot] != null)
                            throw new ArgumentException("Initial slot assignments must be valid and disjoint.", nameof(shards));
                        owners[slot] = shard;
                    }
                }
            }
            if (owners.Any(owner => owner == null))
                throw new ArgumentException("Every slot must have an initial owner.", nameof(shards));
        }

        /// <summary>Resolves a redirect to a known startup primary.</summary>
        /// <param name="endpoint">Validated redirect endpoint.</param>
        public ShardInfo GetShard(IPEndPoint endpoint)
            => endpoints.TryGetValue(endpoint, out var shard)
                ? shard
                : throw new InvalidOperationException($"Redirect target {endpoint} is not a startup primary.");

        /// <summary>Applies an ownership change only while its reporting shard is the recorded owner.</summary>
        /// <param name="slot">Redirected hash slot.</param>
        /// <param name="reportingShard">Shard that returned MOVED.</param>
        /// <param name="destination">Validated destination shard.</param>
        /// <param name="timeoutMilliseconds">Remaining request budget for acquiring the writer lock.</param>
        /// <returns>The most recently recorded owner, including duplicate or superseded reports.</returns>
        public ShardInfo ApplyMoved(int slot, ShardInfo reportingShard, ShardInfo destination, int timeoutMilliseconds)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(slot);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, owners.Length);
            ArgumentNullException.ThrowIfNull(reportingShard);
            ArgumentNullException.ThrowIfNull(destination);
            var endpoint = new IPEndPoint(IPAddress.Parse(destination.Primary.Address), destination.Primary.Port);
            if (GetShard(endpoint) != destination)
                throw new ArgumentException("The destination must be a startup shard.", nameof(destination));
            ArgumentOutOfRangeException.ThrowIfLessThan(timeoutMilliseconds, 1);
            if (!updateLock.TryEnter(timeoutMilliseconds))
                throw new TimeoutException("The ownership update exceeded the request deadline.");
            try
            {
                var owner = owners[slot];
                if (owner == reportingShard && owner != destination)
                {
                    _ = ((DynamicShardKeySource)owner.KeySource).RemoveSlot(slot);
                    _ = ((DynamicShardKeySource)destination.KeySource).AddSlot(slot);
                    Volatile.Write(ref owners[slot], destination);
                    return destination;
                }
                return owner;
            }
            finally
            {
                updateLock.Exit();
            }
        }
    }
}