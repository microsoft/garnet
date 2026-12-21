// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Tsavorite.core;

namespace Tsavorite.test
{
    /// <summary>
    /// High-address mode: every store that a test creates starts its log, and its read cache, four pages below 2^48. The test then runs with 64-bit
    /// addresses that differ from their 47-bit stored form by 2^47, and its stored addresses wrap to 0 after four pages of writes. A fixture that
    /// reruns an existing fixture's tests in this mode derives from that fixture, enters the mode in its OneTimeSetUp, and exits it in its
    /// OneTimeTearDown.
    /// </summary>
    internal static class HighAddressMode
    {
        /// <summary>The address four pages above which each store's log starts: two laps, 2^48.</summary>
        internal const long LogStartTarget = 1L << 48;

        /// <summary>Start the log of every new store near <see cref="LogStartTarget"/>; returns the previous setting, for <see cref="Exit"/>.</summary>
        internal static long Enter()
        {
            var previous = TsavoriteBase.TestLogStartAddress;
            TsavoriteBase.TestLogStartAddress = LogStartTarget;
            return previous;
        }

        /// <summary>Restore the setting that <see cref="Enter"/> returned.</summary>
        internal static void Exit(long previous) => TsavoriteBase.TestLogStartAddress = previous;
    }
}