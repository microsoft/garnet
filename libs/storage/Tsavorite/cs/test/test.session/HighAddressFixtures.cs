// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test.ReadCacheTests
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover read-cache chains, and reads at addresses
    // that callers hold.

    /// <summary><see cref="ChainTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ChainTestsAtHighAddress : ChainTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test.readaddress
{
    /// <summary><see cref="ReadAddressTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ReadAddressTestsAtHighAddress : ReadAddressTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}