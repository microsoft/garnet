// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Garnet.common;

namespace Resp.benchmark
{
    /// <summary>
    /// Maps shard-local indexes to keys using a fixed snapshot of the shard's slots.
    /// Uses either shared slot prefixes or a legacy per-shard tag.
    /// Assumes slot ownership remains fixed for the operation; does not refresh topology.
    /// </summary>
    public class StaticShardKeySource
    {
        /// <summary>
        /// Key length (total bytes including hash-tag wrapper).
        /// </summary>
        private readonly int keyLen;

        /// <summary>
        /// The first prefix, or the common prefix for per-shard encoding.
        /// </summary>
        private readonly string keyPrefix;

        readonly SlotKeyEncoder slotKeyEncoder;
        readonly int[] slots;
        readonly int keyCount;

        /// <summary>
        /// The first key prefix used by this instance.
        /// </summary>
        public string KeyPrefix => keyPrefix;

        public StaticShardKeySource(PrimaryInfo shard, int keyLen)
        {
            if (keyLen < 8)
                throw new ArgumentException($"Key length must be at least 8 bytes (got {keyLen}). This is required for slot routing and base-62 encoding.", nameof(keyLen));

            this.keyLen = keyLen;
            this.keyPrefix = CreateLegacyPrefix(shard);
        }

        /// <summary>
        /// Distributes a fixed key domain across the shard's startup slots and catalog prefixes.
        /// Slot ordering is independent of the order of the shard's slot ranges.
        /// </summary>
        /// <param name="shard">Shard whose assigned slots define the initial key domain.</param>
        /// <param name="keyLen">Total ASCII key length, at least eight bytes.</param>
        /// <param name="slotKeyEncoder">Immutable key encoder shared by all shards and workers.</param>
        /// <param name="keyCount">Number of distinct keys in this shard's domain.</param>
        public StaticShardKeySource(PrimaryInfo shard, int keyLen, SlotKeyEncoder slotKeyEncoder, int keyCount)
        {
            ArgumentNullException.ThrowIfNull(shard);
            ArgumentNullException.ThrowIfNull(slotKeyEncoder);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyLen, 8);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyCount, 1);

            this.slotKeyEncoder = slotKeyEncoder;
            this.slots = Enumerable.Range(0, SlotPrefixCatalog.SlotCount).Where(shard.OwnsSlot).ToArray();
            if (slots.Length == 0)
                throw new ArgumentException("The shard must own at least one slot.", nameof(shard));

            var prefixCount = (long)slots.Length * slotKeyEncoder.Prefixes.PrefixesPerSlot;
            if ((keyCount - 1) / prefixCount >= SlotKeyEncoder.GetKeyCapacity(keyLen))
                throw new ArgumentOutOfRangeException(nameof(keyCount), keyCount,
                    "The shard's slot prefixes and key length cannot represent the requested database size.");

            this.keyLen = keyLen;
            this.keyCount = keyCount;
            this.keyPrefix = slotKeyEncoder.Prefixes.GetPrefix(slots[0]);
        }

        /// <summary>
        /// Creates a key for the captured shard slot assignment.
        /// Format: {tag} + base-62 encoded keyIndex, padded to keyLen.
        /// </summary>
        public string CreateKey(Random rng, int keyIndex = -1)
        {
            var idx = keyIndex >= 0 ? keyIndex : rng.Next(slotKeyEncoder == null ? int.MaxValue : keyCount);
            if (slotKeyEncoder != null)
            {
                ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(idx, keyCount, nameof(keyIndex));
                // Stripe indexes across slots, then prefixes, before advancing the suffix.
                var slot = slots[idx % slots.Length];
                var prefixIndex = idx / slots.Length % slotKeyEncoder.Prefixes.PrefixesPerSlot;
                var suffix = idx / (slots.Length * slotKeyEncoder.Prefixes.PrefixesPerSlot);
                return slotKeyEncoder.CreateKey(slot, suffix, keyLen, prefixIndex);
            }
            return SlotKeyEncoder.CreateKey(keyPrefix, idx, keyLen);
        }

        /// <summary>Selects a per-shard prefix using two-character tags, with a three-character fallback.</summary>
        static unsafe string CreateLegacyPrefix(PrimaryInfo shard)
        {
            byte* buf = stackalloc byte[3];
            for (byte c1 = 33; c1 < 127; c1++)
            {
                if (c1 is (byte)'{' or (byte)'}') continue;
                buf[0] = c1;
                for (byte c2 = 33; c2 < 127; c2++)
                {
                    if (c2 is (byte)'{' or (byte)'}') continue;
                    buf[1] = c2;
                    if (shard.OwnsSlot(HashSlotUtils.HashSlot(buf, 2)))
                        return $"{{{(char)c1}{(char)c2}}}";
                }
            }

            for (byte c1 = 33; c1 < 127; c1++)
            {
                if (c1 is (byte)'{' or (byte)'}') continue;
                buf[0] = c1;
                for (byte c2 = 33; c2 < 127; c2++)
                {
                    if (c2 is (byte)'{' or (byte)'}') continue;
                    buf[1] = c2;
                    for (byte c3 = 33; c3 < 127; c3++)
                    {
                        if (c3 is (byte)'{' or (byte)'}') continue;
                        buf[2] = c3;
                        if (shard.OwnsSlot(HashSlotUtils.HashSlot(buf, 3)))
                            return $"{{{(char)c1}{(char)c2}{(char)c3}}}";
                    }
                }
            }

            throw new Exception($"Failed to find a hash-tag for shard {shard}");
        }
    }
}