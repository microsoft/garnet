// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test.Revivification
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover revivification free lists, hash chains that
    // collide on disk, and copies to the tail.

    /// <summary><see cref="RevivificationSpanByteTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class RevivificationSpanByteTestsAtHighAddress : RevivificationSpanByteTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test.Objects
{
    /// <summary><see cref="DiskChainCollisionTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class DiskChainCollisionTestsAtHighAddress : DiskChainCollisionTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test.CopyToTail
{
    /// <summary><see cref="CopyToTailTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class CopyToTailTestsAtHighAddress : CopyToTailTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}