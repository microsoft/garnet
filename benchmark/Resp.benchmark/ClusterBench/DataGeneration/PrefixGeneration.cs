// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Frozen;
using Garnet.common;

namespace Resp.benchmark
{
    /// <summary>
    /// Immutable, endpoint-independent hash-tag prefixes for every cluster slot.
    /// Instances can be shared by loaders and workload workers.
    /// </summary>
    public sealed class PrefixGeneration
    {
        /// <summary>Version of the deterministic prefix selection.</summary>
        public const int FormatVersion = 1;

        /// <summary>Number of Redis cluster hash slots.</summary>
        public const int SlotCount = 16384;

        /// <summary>Length of a prefix, including the braces around its three-character tag.</summary>
        public const int PrefixLength = 5;

        const int TagAlphabetSize = 92;

        readonly string[] prefixes;
        readonly FrozenDictionary<string, int> slotsByPrefix;

        /// <summary>Number of distinct prefixes available for each slot.</summary>
        public int PrefixesPerSlot { get; }

        /// <summary>
        /// Selects the first printable ASCII tags for each slot in ordinal order, excluding braces.
        /// Prefix selection is independent of topology, random seeds, and the requested prefix count.
        /// </summary>
        /// <param name="prefixesPerSlot">Positive number of prefixes required for every slot.</param>
        public PrefixGeneration(int prefixesPerSlot = 1)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(prefixesPerSlot, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(prefixesPerSlot,
                TagAlphabetSize * TagAlphabetSize * TagAlphabetSize / SlotCount);

            PrefixesPerSlot = prefixesPerSlot;
            prefixes = CreatePrefixes(prefixesPerSlot);
            slotsByPrefix = prefixes.Select((prefix, index) => (Prefix: prefix, Slot: index / prefixesPerSlot))
                .ToFrozenDictionary(entry => entry.Prefix, entry => entry.Slot, StringComparer.Ordinal);
        }

        /// <summary>Returns a prefix, including braces, for the specified slot.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <param name="prefixIndex">Zero-based prefix index within the slot.</param>
        public string GetPrefix(int slot, int prefixIndex = 0)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(slot);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, SlotCount);
            ArgumentOutOfRangeException.ThrowIfNegative(prefixIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(prefixIndex, PrefixesPerSlot);
            return prefixes[slot * PrefixesPerSlot + prefixIndex];
        }

        /// <summary>Returns the slot associated with a prefix from this map.</summary>
        /// <param name="prefix">Exact prefix, including braces.</param>
        public int GetSlot(string prefix)
        {
            ArgumentNullException.ThrowIfNull(prefix);
            if (!slotsByPrefix.TryGetValue(prefix, out var slot))
                throw new ArgumentException("Prefix does not belong to this map.", nameof(prefix));
            return slot;
        }

        /// <summary>Selects a per-shard prefix using two-character tags, with a three-character fallback.</summary>
        internal static unsafe string CreateLegacyPrefix(PrimaryInfo shard)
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

        static string[] CreatePrefixes(int prefixesPerSlot)
        {
            var result = new string[SlotCount * prefixesPerSlot];
            var counts = new int[SlotCount];
            var remaining = SlotCount;
            Span<byte> tag = stackalloc byte[3];
            for (byte first = 33; first < 127; first++)
            {
                if (first is (byte)'{' or (byte)'}') continue;
                tag[0] = first;
                for (byte second = 33; second < 127; second++)
                {
                    if (second is (byte)'{' or (byte)'}') continue;
                    tag[1] = second;
                    for (byte third = 33; third < 127; third++)
                    {
                        if (third is (byte)'{' or (byte)'}') continue;
                        tag[2] = third;
                        var slot = HashSlotUtils.HashSlot(tag);
                        if (counts[slot] == prefixesPerSlot) continue;
                        result[slot * prefixesPerSlot + counts[slot]++] =
                            string.Create(PrefixLength, (first, second, third), static (span, state) =>
                            {
                                span[0] = '{';
                                span[1] = (char)state.first;
                                span[2] = (char)state.second;
                                span[3] = (char)state.third;
                                span[4] = '}';
                            });
                        if (counts[slot] == prefixesPerSlot && --remaining == 0)
                            return result;
                    }
                }
            }
            throw new ArgumentOutOfRangeException(nameof(prefixesPerSlot), prefixesPerSlot,
                $"Three-character tags provide only {counts.Min()} prefixes for every slot.");
        }
    }
}