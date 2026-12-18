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
    public class StaticShardKeySource : IKeySource
    {
        /// <summary>
        /// Key length (total bytes including hash-tag wrapper).
        /// </summary>
        private readonly int keyLen;

        /// <summary>
        /// The first prefix, or the common prefix for per-shard encoding.
        /// </summary>
        private readonly string keyPrefix;

        readonly SlotKeySpace keySpace;
        readonly ushort[] slots;
        readonly int slotCount;
        readonly int keyCount;

        /// <summary>
        /// The first key prefix used by this instance.
        /// </summary>
        public string KeyPrefix => keyPrefix;

        public StaticShardKeySource(ShardInfo shard, int keyLen)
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
        /// <param name="keySpace">Immutable dataset shared by all shards and workers.</param>
        public StaticShardKeySource(ShardInfo shard, SlotKeySpace keySpace)
        {
            ArgumentNullException.ThrowIfNull(shard);
            ArgumentNullException.ThrowIfNull(keySpace);

            this.keySpace = keySpace;
            slots = new ushort[SlotPrefixCatalog.SlotCount];
            for (var slot = 0; slot < slots.Length; slot++)
                if (shard.OwnsInitialSlot(slot))
                    slots[slotCount++] = (ushort)slot;
            if (slotCount == 0)
                throw new ArgumentException("The shard must own at least one slot.", nameof(shard));

            this.keyLen = keySpace.KeyLength;
            this.keyCount = keySpace.KeysPerShard;
            this.keyPrefix = keySpace.Prefixes.GetPrefix(slots[0]);
        }

        /// <summary>
        /// Creates a key for the captured shard slot assignment.
        /// Format: {tag} + base-62 encoded keyIndex, padded to keyLen.
        /// </summary>
        public string CreateKey(Random rng, int keyIndex = -1)
        {
            var idx = keyIndex >= 0 ? keyIndex : rng.Next(keySpace == null ? int.MaxValue : keyCount);
            if (keySpace != null)
            {
                ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(idx, keyCount, nameof(keyIndex));
                // Stripe indexes across slots, then prefixes, before advancing the suffix.
                var slot = slots[idx % slotCount];
                var prefixIndex = idx / slotCount % keySpace.Prefixes.PrefixesPerSlot;
                var suffix = idx / (slotCount * keySpace.Prefixes.PrefixesPerSlot);
                return keySpace.CreateKey(slot, suffix, prefixIndex);
            }
            return SlotKeyEncoder.FormatKey(keyPrefix, idx, keyLen);
        }

        /// <summary>Selects a per-shard prefix using two-character tags, with a three-character fallback.</summary>
        static unsafe string CreateLegacyPrefix(ShardInfo shard)
        {
            var buf = stackalloc byte[3];
            for (byte c1 = 33; c1 < 127; c1++)
            {
                if (c1 is (byte)'{' or (byte)'}') continue;
                buf[0] = c1;
                for (byte c2 = 33; c2 < 127; c2++)
                {
                    if (c2 is (byte)'{' or (byte)'}') continue;
                    buf[1] = c2;
                    if (shard.OwnsInitialSlot(HashSlotUtils.HashSlot(buf, 2)))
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
                        if (shard.OwnsInitialSlot(HashSlotUtils.HashSlot(buf, 3)))
                            return $"{{{(char)c1}{(char)c2}{(char)c3}}}";
                    }
                }
            }

            throw new Exception($"Failed to find a hash-tag for shard {shard}");
        }
    }
}