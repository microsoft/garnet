// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover basic operations, pending operations and
    // locking.

    /// <summary><see cref="BasicTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class BasicTestsAtHighAddress : BasicTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }

    /// <summary><see cref="CompletePendingTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class CompletePendingTestsAtHighAddress : CompletePendingTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test.LockTests
{
    /// <summary><see cref="BasicLockTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class BasicLockTestsAtHighAddress : BasicLockTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}