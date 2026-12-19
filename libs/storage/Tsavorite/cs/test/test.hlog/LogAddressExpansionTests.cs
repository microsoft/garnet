// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;

namespace Tsavorite.test
{
    /// <summary>
    /// Unit tests of the stored-address form and its three expansion rules (see <see cref="LogAddress"/>): a record's previous address expands
    /// below the record that holds it, a main-log address in the index expands from the index floor, and a read-cache address in the index expands
    /// near the read cache's HeadAddress.
    /// </summary>
    [TestFixture]
    internal class LogAddressExpansionTests : TestBase
    {
        const long TiB = 1L << 40;

        [Test]
        [Category("TsavoriteKV")]
        public void StoredAddressKeepsLowBitsAndReadCacheFlag()
        {
            // Below 2^47 a main-log address is stored unchanged, so the stored format is today's.
            ClassicAssert.AreEqual(12 * TiB, ToStoredAddress(12 * TiB));
            ClassicAssert.AreEqual(kAddressLap - FirstValidAddress, ToStoredAddress(kAddressLap - FirstValidAddress));

            // From 2^47 on, only the low 47 bits are kept, so bit 47, the stored read-cache flag, stays clear for a main-log address.
            ClassicAssert.AreEqual(2 * TiB, ToStoredAddress(130 * TiB));
            ClassicAssert.AreEqual(FirstValidAddress, ToStoredAddress(3 * kAddressLap + FirstValidAddress));
            ClassicAssert.IsFalse(IsStoredReadCache(ToStoredAddress(130 * TiB)));

            // A read-cache address carries its flag at bit 62 in memory and at bit 47 when stored.
            var readCacheAddress = ToReadCacheAddress(kAddressLap + FirstValidAddress);
            ClassicAssert.IsTrue(IsReadCache(readCacheAddress));
            ClassicAssert.IsFalse(IsReadCache(kAddressLap + FirstValidAddress));
            ClassicAssert.AreEqual(kAddressLap + FirstValidAddress, AbsoluteAddress(readCacheAddress));
            ClassicAssert.AreEqual(FirstValidAddress | kStoredReadCacheBitMask, ToStoredAddress(readCacheAddress));
            ClassicAssert.IsTrue(IsStoredReadCache(ToStoredAddress(readCacheAddress)));

            // The sentinels are stored unchanged, and no record address, which follows a page header, stores as one.
            ClassicAssert.AreEqual(kInvalidAddress, ToStoredAddress(kInvalidAddress));
            ClassicAssert.AreEqual(kTempInvalidAddress, ToStoredAddress(kTempInvalidAddress));
            ClassicAssert.IsTrue(IsStoredSentinel(kInvalidAddress));
            ClassicAssert.IsTrue(IsStoredSentinel(kTempInvalidAddress));
            ClassicAssert.IsFalse(IsStoredSentinel(ToStoredAddress(kAddressLap + FirstValidAddress)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void PreviousAddressExpandsBelowItsRecord()
        {
            // A record at 140 TiB that refers to 130 TiB stores 2 TiB; one at 140 TiB that refers to 100 TiB, across 2^47, stores 100 TiB;
            // and one at 31 TiB that refers to 12 TiB stores 12 TiB.
            ClassicAssert.AreEqual(130 * TiB, ExpandMainLogPreviousAddress(140 * TiB, ToStoredAddress(130 * TiB)));
            ClassicAssert.AreEqual(100 * TiB, ToStoredAddress(100 * TiB));
            ClassicAssert.AreEqual(100 * TiB, ExpandMainLogPreviousAddress(140 * TiB, ToStoredAddress(100 * TiB)));
            ClassicAssert.AreEqual(12 * TiB, ExpandMainLogPreviousAddress(31 * TiB, ToStoredAddress(12 * TiB)));

            // A record in lap 1 refers to a record in lap 0, at the smallest and the largest distance.
            var recordAddress = kAddressLap + 1000;
            ClassicAssert.AreEqual(recordAddress - 1, ExpandMainLogPreviousAddress(recordAddress, ToStoredAddress(recordAddress - 1)));
            ClassicAssert.AreEqual(recordAddress - (kAddressLap - 1), ExpandMainLogPreviousAddress(recordAddress, ToStoredAddress(recordAddress - (kAddressLap - 1))));
            ClassicAssert.AreEqual(kAddressLap - FirstValidAddress, ExpandMainLogPreviousAddress(kAddressLap + FirstValidAddress, ToStoredAddress(kAddressLap - FirstValidAddress)));

            // Several laps up, the expansion depends only on the distance.
            var highAddress = 5 * kAddressLap + 3 * TiB;
            ClassicAssert.AreEqual(highAddress - 100 * TiB, ExpandMainLogPreviousAddress(highAddress, ToStoredAddress(highAddress - 100 * TiB)));

            // The sentinels expand to themselves.
            ClassicAssert.AreEqual(kInvalidAddress, ExpandMainLogPreviousAddress(recordAddress, kInvalidAddress));
            ClassicAssert.AreEqual(kTempInvalidAddress, ExpandMainLogPreviousAddress(recordAddress, kTempInvalidAddress));

            // RecordInfo keeps the stored field and expands it through LogAddress.
            RecordInfo recordInfo = new();
            recordInfo.SetPreviousAddress(recordAddress - 1);
            ClassicAssert.AreEqual(ToStoredAddress(recordAddress - 1), recordInfo.StoredPreviousAddress);
            ClassicAssert.AreEqual(recordAddress - 1, recordInfo.ExpandMainLogPreviousAddress(recordAddress));
            ClassicAssert.AreEqual(recordAddress - 1, LogAddress.ExpandMainLogPreviousAddress(recordAddress, recordInfo.StoredPreviousAddress));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void ReadCachePreviousAddressExpandsBelowItsRecord()
        {
            // A read-cache record in lap 1 of the read cache's log refers to a read-cache record in lap 0.
            var recordAddress = ToReadCacheAddress(kAddressLap + 200);
            var previousAddress = ToReadCacheAddress(kAddressLap - 300);
            ClassicAssert.AreEqual(previousAddress, ExpandReadCachePreviousAddress(recordAddress, ToStoredAddress(previousAddress)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void AddressExpandsInTheLapAboveTheFloor()
        {
            var floor = kAddressLap - 10 * TiB;
            // The window crosses 2^47. An address at a lap boundary would store as the sentinel 0, but no record is there: each page starts with a header.
            foreach (var address in new[] { floor, floor + 1, kAddressLap - 1, kAddressLap + FirstValidAddress, floor + kAddressLap - 1 })
                ClassicAssert.AreEqual(address, ExpandFromFloor(floor, ToStoredAddress(address)), $"address {address}");

            // Outside the window, an address aliases the one a lap away.
            ClassicAssert.AreEqual(floor, ExpandFromFloor(floor, ToStoredAddress(floor + kAddressLap)));
            ClassicAssert.AreEqual(floor + kAddressLap - 1, ExpandFromFloor(floor, ToStoredAddress(floor - 1)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void ReadCacheHeadExpandsHalfALapEachSide()
        {
            var baseAddress = kAddressLap + 5;
            foreach (var address in new[] { baseAddress - kAddressLap / 2, baseAddress - 1, baseAddress, baseAddress + 1, baseAddress + kAddressLap / 2 - 1 })
                ClassicAssert.AreEqual(address, ExpandNear(baseAddress, ToStoredAddress(ToReadCacheAddress(address))), $"address {address}");

            // Half a lap above the base address aliases half a lap below it.
            ClassicAssert.AreEqual(baseAddress - kAddressLap / 2, ExpandNear(baseAddress, ToStoredAddress(ToReadCacheAddress(baseAddress + kAddressLap / 2))));
        }
    }
}