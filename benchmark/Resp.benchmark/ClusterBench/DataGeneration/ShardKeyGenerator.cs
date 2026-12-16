// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Generates keys that route to a specific shard using Redis hash-tag mechanism.
    /// Uses either a shared slot-prefix map or a legacy per-shard tag,
    /// with a base-62 encoded suffix.
    /// </summary>
    public class ShardKeyGenerator
    {
        /// <summary>
        /// Key length (total bytes including hash-tag wrapper).
        /// </summary>
        private readonly int keyLen;

        /// <summary>
        /// The first prefix, or the common prefix for per-shard encoding.
        /// </summary>
        private readonly string keyPrefix;

        readonly KeyGenerator keyGenerator;
        readonly int[] slots;
        readonly int keyCount;

        /// <summary>
        /// The first key prefix used by this instance.
        /// </summary>
        public string KeyPrefix => keyPrefix;

        public ShardKeyGenerator(PrimaryInfo shard, int keyLen)
        {
            if (keyLen < 8)
                throw new ArgumentException($"Key length must be at least 8 bytes (got {keyLen}). This is required for slot routing and base-62 encoding.", nameof(keyLen));

            this.keyLen = keyLen;
            this.keyPrefix = PrefixGeneration.CreateLegacyPrefix(shard);
        }

        /// <summary>
        /// Distributes a fixed key domain across the shard's startup slots and catalog prefixes.
        /// Slot ordering is independent of the order of the shard's slot ranges.
        /// </summary>
        /// <param name="shard">Shard whose assigned slots define the initial key domain.</param>
        /// <param name="keyLen">Total ASCII key length, at least eight bytes.</param>
        /// <param name="keyGenerator">Immutable key encoder shared by all shards and workers.</param>
        /// <param name="keyCount">Number of distinct keys in this shard's domain.</param>
        public ShardKeyGenerator(PrimaryInfo shard, int keyLen, KeyGenerator keyGenerator, int keyCount)
        {
            ArgumentNullException.ThrowIfNull(shard);
            ArgumentNullException.ThrowIfNull(keyGenerator);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyLen, 8);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyCount, 1);

            this.keyGenerator = keyGenerator;
            this.slots = Enumerable.Range(0, PrefixGeneration.SlotCount).Where(shard.OwnsSlot).ToArray();
            if (slots.Length == 0)
                throw new ArgumentException("The shard must own at least one slot.", nameof(shard));

            var prefixCount = (long)slots.Length * keyGenerator.Prefixes.PrefixesPerSlot;
            if ((keyCount - 1) / prefixCount >= KeyGenerator.GetKeyCapacity(keyLen))
                throw new ArgumentOutOfRangeException(nameof(keyCount), keyCount,
                    "The shard's slot prefixes and key length cannot represent the requested database size.");

            this.keyLen = keyLen;
            this.keyCount = keyCount;
            this.keyPrefix = keyGenerator.Prefixes.GetPrefix(slots[0]);
        }

        /// <summary>
        /// Creates a key that routes to this shard.
        /// Format: {tag} + base-62 encoded keyIndex, padded to keyLen.
        /// </summary>
        public string CreateKey(Random rng, int keyIndex = -1)
        {
            var idx = keyIndex >= 0 ? keyIndex : rng.Next(keyGenerator == null ? int.MaxValue : keyCount);
            if (keyGenerator != null)
            {
                ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(idx, keyCount, nameof(keyIndex));
                // Stripe indexes across slots, then prefixes, before advancing the suffix.
                var slot = slots[idx % slots.Length];
                var prefixIndex = idx / slots.Length % keyGenerator.Prefixes.PrefixesPerSlot;
                var suffix = idx / (slots.Length * keyGenerator.Prefixes.PrefixesPerSlot);
                return keyGenerator.CreateKey(slot, suffix, keyLen, prefixIndex);
            }
            return KeyGenerator.CreateKey(keyPrefix, idx, keyLen);
        }
    }
}