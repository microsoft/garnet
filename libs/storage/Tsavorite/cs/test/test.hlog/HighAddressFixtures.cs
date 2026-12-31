// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover Lookup and Scan compaction, and iteration.

    /// <summary><see cref="SpanByteLogCompactionTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class SpanByteLogCompactionTestsAtHighAddress : SpanByteLogCompactionTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }

    /// <summary><see cref="MoreLogCompactionTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class MoreLogCompactionTestsAtHighAddress : MoreLogCompactionTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }

    /// <summary><see cref="SpanByteIterationTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class SpanByteIterationTestsAtHighAddress : SpanByteIterationTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}