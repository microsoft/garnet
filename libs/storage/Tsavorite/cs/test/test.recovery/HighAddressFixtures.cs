// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;

namespace Tsavorite.test.recovery
{
    // Existing fixtures rerun with every store's log started just below 2^48, chosen to cover checkpoints and recovery, the object store,
    // and read-cache eviction.

    /// <summary><see cref="RecoveryCheck1Tests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class RecoveryCheck1TestsAtHighAddress : RecoveryCheck1Tests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }

    /// <summary><see cref="ReadCacheEvictionTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ReadCacheEvictionTestsAtHighAddress : ReadCacheEvictionTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test.recovery.objects
{
    /// <summary><see cref="ObjectRecoveryTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ObjectRecoveryTestsAtHighAddress : ObjectRecoveryTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }

    /// <summary><see cref="ObjectRecoveryUndoFlushTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ObjectRecoveryUndoFlushTestsAtHighAddress : ObjectRecoveryUndoFlushTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}

namespace Tsavorite.test
{
    /// <summary><see cref="ObjectLogCompactionTests"/> in high-address mode; see <see cref="HighAddressMode"/>.</summary>
    [TestFixture]
    internal class ObjectLogCompactionTestsAtHighAddress : ObjectLogCompactionTests
    {
        long previousLogStart;

        [OneTimeSetUp]
        public void EnterHighAddressMode() => previousLogStart = HighAddressMode.Enter();

        [OneTimeTearDown]
        public void ExitHighAddressMode() => HighAddressMode.Exit(previousLogStart);
    }
}