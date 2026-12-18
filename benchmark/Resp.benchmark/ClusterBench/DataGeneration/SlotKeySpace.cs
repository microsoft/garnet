// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Immutable mapped dataset description shared by all shards and workers.
    /// Prefixes and loaded key bounds are independent of live slot ownership.
    /// </summary>
    public sealed class SlotKeySpace
    {
        readonly SlotKeyDomain[] domains;

        /// <summary>Deterministic prefixes used by this dataset.</summary>
        public SlotPrefixCatalog Prefixes { get; }

        /// <summary>Total ASCII key length, including the prefix.</summary>
        public int KeyLength { get; }

        /// <summary>Number of configured keys per primary in the initial topology.</summary>
        public int KeysPerShard { get; }

        /// <summary>Precomputes key populations from the initial topology and preload configuration.</summary>
        /// <param name="prefixes">Immutable prefix catalog.</param>
        /// <param name="shards">Initial primary shards, with disjoint slot assignments.</param>
        /// <param name="keyLength">Total ASCII key length, at least eight bytes.</param>
        /// <param name="keysPerShard">Number of distinct keys loaded on each initial primary.</param>
        public SlotKeySpace(SlotPrefixCatalog prefixes, IReadOnlyList<ShardInfo> shards, int keyLength, int keysPerShard)
        {
            ArgumentNullException.ThrowIfNull(prefixes);
            ArgumentNullException.ThrowIfNull(shards);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyLength, 8);
            ArgumentOutOfRangeException.ThrowIfLessThan(keysPerShard, 1);

            Prefixes = prefixes;
            KeyLength = keyLength;
            KeysPerShard = keysPerShard;
            domains = new SlotKeyDomain[SlotPrefixCatalog.SlotCount];
            for (var slot = 0; slot < domains.Length; slot++)
                domains[slot] = new SlotKeyDomain(0, prefixes.PrefixesPerSlot);

            var slots = new ushort[SlotPrefixCatalog.SlotCount];
            var assignedSlots = new bool[SlotPrefixCatalog.SlotCount];
            foreach (var shard in shards)
            {
                ArgumentNullException.ThrowIfNull(shard);
                var slotCount = 0;
                for (var slot = 0; slot < slots.Length; slot++)
                    if (shard.OwnsInitialSlot(slot))
                        slots[slotCount++] = (ushort)slot;
                if (slotCount == 0)
                    throw new ArgumentException("Each initial shard must own at least one slot.", nameof(shards));

                var prefixCount = (long)slotCount * prefixes.PrefixesPerSlot;
                if ((keysPerShard - 1) / prefixCount >= SlotKeyEncoder.GetKeyCapacity(keyLength, SlotPrefixCatalog.PrefixLength))
                    throw new ArgumentOutOfRangeException(nameof(keysPerShard), keysPerShard,
                        "The shard's slot prefixes and key length cannot represent the requested database size.");

                for (var slotIndex = 0; slotIndex < slotCount; slotIndex++)
                {
                    var slot = slots[slotIndex];
                    if (assignedSlots[slot])
                        throw new ArgumentException($"Slot {slot} belongs to more than one initial shard.", nameof(shards));
                    assignedSlots[slot] = true;
                    var count = (keysPerShard / slotCount) + (slotIndex < keysPerShard % slotCount ? 1 : 0);
                    domains[slot] = new SlotKeyDomain(count, prefixes.PrefixesPerSlot);
                }
            }
        }

        /// <summary>Returns a slot's fixed key bounds, including empty domains.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        public SlotKeyDomain GetSlotKeyDomain(int slot)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(slot);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, domains.Length);
            return domains[slot];
        }

        /// <summary>Encodes a sampled suffix within the selected slot and prefix's loaded population.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <param name="suffixIndex">Suffix ordinal within the selected prefix's loaded population.</param>
        /// <param name="prefixIndex">Zero-based prefix index within the slot.</param>
        public string CreateKey(int slot, int suffixIndex, int prefixIndex = 0)
        {
            var domain = GetSlotKeyDomain(slot);
            ArgumentOutOfRangeException.ThrowIfNegative(suffixIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(suffixIndex, domain.GetSuffixCount(prefixIndex));
            return SlotKeyEncoder.FormatKey(Prefixes.GetPrefix(slot, prefixIndex), suffixIndex, KeyLength);
        }
    }
}