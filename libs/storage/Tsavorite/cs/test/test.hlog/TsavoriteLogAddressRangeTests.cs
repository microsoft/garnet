// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    /// <summary>
    /// Verifies that <see cref="TsavoriteLog"/> uses the full logical-address range when mapping an address to a page, unlike the
    /// main-store allocators. The unpacked read-cache indicator is bit 50 (see <see cref="LogAddress"/>); the main-store allocators mask it
    /// off (via <c>LogAddress.GetPageOfAddress</c>), but TsavoriteLog has no read cache and must retain the full address.
    /// </summary>
    [TestFixture]
    internal class TsavoriteLogAddressRangeTests : TestBase
    {
        private TsavoriteLog log;
        private IDevice device;

        [SetUp]
        public void Setup()
        {
            // Clean up log files from previous test runs in case they weren't cleaned up
            DeleteDirectory(MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            log?.Dispose();
            log = null;
            device?.Dispose();
            device = null;

            // Deletes the test directory and verifies there are no leaked LightEpoch instances
            TestUtils.OnTearDown();
        }

        [Test]
        [Category("TsavoriteLog")]
        public void TsavoriteLogPageIsNotReadCacheBitMaskedTest()
        {
            const int pageSizeBits = 14;

            device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "addr-range.log"), deleteOnClose: true);
            log = new TsavoriteLog(new TsavoriteLogSettings
            {
                LogDevice = device,
                PageSizeBits = pageSizeBits,
                MemorySizeBits = 16,
                SegmentSizeBits = 16,
                LogCommitDir = MethodTestDir,
                TryRecoverLatest = false
            });

            const long lowPage = 5;
            long lowAddr = (lowPage << pageSizeBits) | 0x100;   // An address whose unpacked read-cache bit is clear.
            long highAddr = LogAddress.kIsReadCacheBitMask | lowAddr;

            // TsavoriteLog has no tagged addresses: even the main store's unpacked read-cache bit is part of its address.
            long expectedUnmaskedPage = highAddr >> pageSizeBits;
            ClassicAssert.AreEqual(expectedUnmaskedPage, log.AllocatorGetPage(highAddr));
            ClassicAssert.Greater(log.AllocatorGetPage(highAddr), (long)int.MaxValue);

            // Main-store wrappers strip the unpacked read-cache flag before selecting a page.
            long maskedPage = LogAddress.GetPageOfAddress(highAddr, pageSizeBits);
            ClassicAssert.AreEqual(lowPage, maskedPage);
            ClassicAssert.AreNotEqual(maskedPage, log.AllocatorGetPage(highAddr));

            // Bit 47 is now an ordinary byte-address bit in both allocators.
            long expandedAddr = (1L << 47) | lowAddr;
            ClassicAssert.AreEqual(expandedAddr >> pageSizeBits, LogAddress.GetPageOfAddress(expandedAddr, pageSizeBits));
            ClassicAssert.AreEqual(log.AllocatorGetPage(expandedAddr), LogAddress.GetPageOfAddress(expandedAddr, pageSizeBits));

            // Without a read-cache flag, TsavoriteLog and the main-store computation agree.
            ClassicAssert.AreEqual(lowPage, log.AllocatorGetPage(lowAddr));
            ClassicAssert.AreEqual(LogAddress.GetPageOfAddress(lowAddr, pageSizeBits), log.AllocatorGetPage(lowAddr));
        }
    }
}