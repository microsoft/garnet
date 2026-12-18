// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Encodes fixed-length ASCII keys from caller-supplied prefixes and zero-padded base-62 indexes.
    /// Does not select prefixes, sample suffixes, or track slot ownership.
    /// </summary>
    public static class SlotKeyEncoder
    {
        const string Base62Digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

        /// <summary>
        /// Returns the supported key count per prefix for a total key length.
        /// Counts larger than the nonnegative Int64 index domain are capped at Int64.MaxValue.
        /// </summary>
        /// <param name="keyLength">Total ASCII key length, including the prefix.</param>
        /// <param name="prefixLength">Length of the caller-supplied prefix.</param>
        public static long GetKeyCapacity(int keyLength, int prefixLength)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(prefixLength);
            ArgumentOutOfRangeException.ThrowIfLessThan(keyLength, prefixLength);
            return GetSuffixCapacity(keyLength - prefixLength);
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
        /// <param name="prefix">ASCII prefix selected by the key source.</param>
        /// <param name="keyIndex">Index in [0, <see cref="GetKeyCapacity"/>).</param>
        /// <param name="keyLength">Total ASCII key length, including the prefix.</param>
        public static string CreateKey(string prefix, long keyIndex, int keyLength)
        {
            ArgumentNullException.ThrowIfNull(prefix);
            ArgumentOutOfRangeException.ThrowIfNegative(keyIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(keyIndex, GetKeyCapacity(keyLength, prefix.Length));
            return FormatKey(prefix, keyIndex, keyLength);
        }

        /// <summary>Formats a prefix and the low-order base-62 digits that fit in the suffix.</summary>
        internal static string FormatKey(string prefix, long keyIndex, int keyLength)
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
    }
}