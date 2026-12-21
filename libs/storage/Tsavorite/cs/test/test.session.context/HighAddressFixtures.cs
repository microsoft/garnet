// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test.UnsafeContext
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover the unsafe context.

    /// <summary><see cref="BasicUnsafeContextTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class BasicUnsafeContextTestsAtHighAddress : BasicUnsafeContextTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}