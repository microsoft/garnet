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
    /// Verifies that the allocators use the full logical-address range when mapping an address to a page. Bit 47 is an ordinary address bit
    /// in memory. The main-store allocators strip only the in-memory read-cache flag, bit 62 (via <c>LogAddress.GetPageOfAddress</c>; see
    /// <see cref="LogAddress"/>), and <see cref="TsavoriteLog"/>, which has no read cache, strips nothing.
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
            long lowAddr = (lowPage << pageSizeBits) | 0x100;   // an address below bit 47
            long highAddr = (1L << 47) | lowAddr;               // the same address one stored-address lap higher

            // Neither computation masks off bit 47: the computed page retains it, exceeding the old 47-bit (and int) range.
            long expectedPage = highAddr >> pageSizeBits;
            ClassicAssert.AreEqual(expectedPage, log.AllocatorGetPage(highAddr));
            ClassicAssert.Greater(log.AllocatorGetPage(highAddr), (long)int.MaxValue);
            ClassicAssert.AreEqual(expectedPage, LogAddress.GetPageOfAddress(highAddr, pageSizeBits));

            // The main-store computation that the SpanByte/Object wrappers delegate to strips the in-memory read-cache flag.
            ClassicAssert.AreEqual(expectedPage, LogAddress.GetPageOfAddress(LogAddress.ToReadCacheAddress(highAddr), pageSizeBits));

            // Below bit 47, TsavoriteLog and the main-store computation agree.
            ClassicAssert.AreEqual(lowPage, log.AllocatorGetPage(lowAddr));
            ClassicAssert.AreEqual(LogAddress.GetPageOfAddress(lowAddr, pageSizeBits), log.AllocatorGetPage(lowAddr));
        }
    }
}