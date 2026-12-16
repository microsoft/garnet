// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Encodes fixed-length ASCII keys from explicit slots and zero-padded base-62 indexes.
    /// Does not select keys or track slot ownership.
    /// Instances can be shared by loaders and workload workers.
    /// </summary>
    public sealed class SlotKeyEncoder
    {
        const string Base62Digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

        /// <summary>Immutable prefix catalog used for slot-based keys.</summary>
        public SlotPrefixCatalog Prefixes { get; }

        /// <summary>Creates a key encoder backed by the supplied prefix catalog.</summary>
        /// <param name="prefixes">Immutable prefixes shared by all shards and workers.</param>
        public SlotKeyEncoder(SlotPrefixCatalog prefixes)
        {
            ArgumentNullException.ThrowIfNull(prefixes);
            Prefixes = prefixes;
        }

        /// <summary>
        /// Returns the supported key count per prefix for a total key length.
        /// Counts larger than the nonnegative Int64 index domain are capped at Int64.MaxValue.
        /// </summary>
        /// <param name="keyLength">Total ASCII key length, at least <see cref="SlotPrefixCatalog.PrefixLength"/>.</param>
        public static long GetKeyCapacity(int keyLength)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(keyLength, SlotPrefixCatalog.PrefixLength);
            return GetSuffixCapacity(keyLength - SlotPrefixCatalog.PrefixLength);
        }

        internal static long GetSuffixCapacity(int suffixLength)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(suffixLength);
            long capacity = 1;
            for (var i = 0; i < suffixLength; i++)
            {
                if (capacity > long.MaxValue / Base62Digits.Length)
                    return long.MaxValue;
                capacity *= Base62Digits.Length;
            }
            return capacity;
        }

        /// <summary>
        /// Creates a fixed-length ASCII key from a prefix and a zero-padded base-62 index.
        /// Rejects indexes that would truncate or wrap.
        /// </summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <param name="keyIndex">Index in [0, <see cref="GetKeyCapacity"/>).</param>
        /// <param name="keyLength">Total ASCII key length, including the prefix.</param>
        /// <param name="prefixIndex">Zero-based prefix index within the slot.</param>
        public string CreateKey(int slot, long keyIndex, int keyLength, int prefixIndex = 0)
        {
            var prefix = Prefixes.GetPrefix(slot, prefixIndex);
            ArgumentOutOfRangeException.ThrowIfNegative(keyIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(keyIndex, GetKeyCapacity(keyLength));
            return CreateKey(prefix, keyIndex, keyLength);
        }

        /// <summary>Formats a prefix and the low-order base-62 digits that fit in the suffix.</summary>
        internal static string CreateKey(string prefix, long keyIndex, int keyLength)
            => string.Create(keyLength, (Prefix: prefix, Index: keyIndex), static (span, state) =>
            {
                state.Prefix.AsSpan().CopyTo(span);
                var index = state.Index;
                for (var i = span.Length - 1; i >= state.Prefix.Length; i--)
                {
                    span[i] = Base62Digits[(int)(index % Base62Digits.Length)];
                    index /= Base62Digits.Length;
                }
            });

        /// <summary>
        /// Writes a fixed-length ASCII key into the destination without allocating.
        /// Validates all arguments before modifying the destination.
        /// </summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <param name="keyIndex">Index in [0, <see cref="GetKeyCapacity"/>).</param>
        /// <param name="destination">Buffer whose length specifies the total key length, including the prefix.</param>
        /// <param name="prefixIndex">Zero-based prefix index within the slot.</param>
        public void CreateKey(int slot, long keyIndex, Span<byte> destination, int prefixIndex = 0)
        {
            var prefix = Prefixes.GetPrefix(slot, prefixIndex);
            ArgumentOutOfRangeException.ThrowIfLessThan(destination.Length, SlotPrefixCatalog.PrefixLength, nameof(destination));
            ArgumentOutOfRangeException.ThrowIfNegative(keyIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(keyIndex, GetKeyCapacity(destination.Length));
            for (var i = 0; i < SlotPrefixCatalog.PrefixLength; i++)
                destination[i] = (byte)prefix[i];
            for (var i = destination.Length - 1; i >= SlotPrefixCatalog.PrefixLength; i--)
            {
                destination[i] = (byte)Base62Digits[(int)(keyIndex % Base62Digits.Length)];
                keyIndex /= Base62Digits.Length;
            }
        }
    }
}