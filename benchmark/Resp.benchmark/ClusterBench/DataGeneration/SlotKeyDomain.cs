// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Immutable per-slot key domain whose prefix and suffix bounds survive ownership changes.
    /// Slot selection and suffix sampling are independent of key encoding.
    /// </summary>
    public readonly struct SlotKeyDomain
    {
        readonly int suffixCountPerPrefix;
        readonly int extraPrefixes;

        /// <summary>Number of loaded keys across all prefixes in this slot.</summary>
        public int KeyCount { get; }

        /// <summary>Number of catalog prefixes for this slot.</summary>
        public int PrefixCount { get; }

        internal SlotKeyDomain(int keyCount, int prefixCount)
        {
            KeyCount = keyCount;
            PrefixCount = prefixCount;
            suffixCountPerPrefix = keyCount / prefixCount;
            extraPrefixes = keyCount % prefixCount;
        }

        /// <summary>Returns the suffix population for uniform or Zipf sampling within a prefix.</summary>
        /// <param name="prefixIndex">Zero-based prefix index within the slot.</param>
        public int GetSuffixCount(int prefixIndex = 0)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(prefixIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(prefixIndex, PrefixCount);
            return suffixCountPerPrefix + (prefixIndex < extraPrefixes ? 1 : 0);
        }
    }
}