// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;

namespace Tsavorite.test
{
    /// <summary>
    /// Unit tests of the stored-address encoding and its three decode rules (see <see cref="LogAddress"/>): a record's previous address decodes
    /// below the record that holds it, a main-log address in the index decodes from the index floor, and a read-cache address in the index decodes
    /// near the read cache's HeadAddress.
    /// </summary>
    [TestFixture]
    internal class LogAddressDecodeTests : TestBase
    {
        const long TiB = 1L << 40;

        [Test]
        [Category("TsavoriteKV")]
        public void StoredAddressKeepsLowBitsAndReadCacheFlag()
        {
            // Below 2^47 a main-log address is stored unchanged, so the stored format is today's.
            ClassicAssert.AreEqual(12 * TiB, StoreAddress(12 * TiB));
            ClassicAssert.AreEqual(kAddressLap - FirstValidAddress, StoreAddress(kAddressLap - FirstValidAddress));

            // From 2^47 on, only the low 47 bits are kept, so bit 47, the stored read-cache flag, stays clear for a main-log address.
            ClassicAssert.AreEqual(2 * TiB, StoreAddress(130 * TiB));
            ClassicAssert.AreEqual(FirstValidAddress, StoreAddress(3 * kAddressLap + FirstValidAddress));
            ClassicAssert.IsFalse(IsStoredReadCache(StoreAddress(130 * TiB)));

            // A read-cache address carries its flag at bit 62 in memory and at bit 47 when stored.
            var readCacheAddress = ToReadCacheAddress(kAddressLap + FirstValidAddress);
            ClassicAssert.IsTrue(IsReadCache(readCacheAddress));
            ClassicAssert.IsFalse(IsReadCache(kAddressLap + FirstValidAddress));
            ClassicAssert.AreEqual(kAddressLap + FirstValidAddress, AbsoluteAddress(readCacheAddress));
            ClassicAssert.AreEqual(FirstValidAddress | kStoredReadCacheBitMask, StoreAddress(readCacheAddress));
            ClassicAssert.IsTrue(IsStoredReadCache(StoreAddress(readCacheAddress)));

            // The sentinels are stored unchanged, and no record address, which follows a page header, stores as one.
            ClassicAssert.AreEqual(kInvalidAddress, StoreAddress(kInvalidAddress));
            ClassicAssert.AreEqual(kTempInvalidAddress, StoreAddress(kTempInvalidAddress));
            ClassicAssert.IsTrue(IsStoredSentinel(kInvalidAddress));
            ClassicAssert.IsTrue(IsStoredSentinel(kTempInvalidAddress));
            ClassicAssert.IsFalse(IsStoredSentinel(StoreAddress(kAddressLap + FirstValidAddress)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void PreviousAddressDecodesBelowItsRecord()
        {
            // A record at 140 TiB that refers to 130 TiB stores 2 TiB; a record at 31 TiB that refers to 12 TiB stores 12 TiB.
            ClassicAssert.AreEqual(130 * TiB, DecodePreviousAddress(140 * TiB, StoreAddress(130 * TiB)));
            ClassicAssert.AreEqual(12 * TiB, DecodePreviousAddress(31 * TiB, StoreAddress(12 * TiB)));

            // A record in lap 1 refers to a record in lap 0, at the smallest and the largest distance.
            var recordAddress = kAddressLap + 1000;
            ClassicAssert.AreEqual(recordAddress - 1, DecodePreviousAddress(recordAddress, StoreAddress(recordAddress - 1)));
            ClassicAssert.AreEqual(recordAddress - (kAddressLap - 1), DecodePreviousAddress(recordAddress, StoreAddress(recordAddress - (kAddressLap - 1))));
            ClassicAssert.AreEqual(kAddressLap - FirstValidAddress, DecodePreviousAddress(kAddressLap + FirstValidAddress, StoreAddress(kAddressLap - FirstValidAddress)));

            // Several laps up, the decode depends only on the distance.
            var highAddress = 5 * kAddressLap + 3 * TiB;
            ClassicAssert.AreEqual(highAddress - 100 * TiB, DecodePreviousAddress(highAddress, StoreAddress(highAddress - 100 * TiB)));

            // The sentinels decode to themselves.
            ClassicAssert.AreEqual(kInvalidAddress, DecodePreviousAddress(recordAddress, kInvalidAddress));
            ClassicAssert.AreEqual(kTempInvalidAddress, DecodePreviousAddress(recordAddress, kTempInvalidAddress));

            // RecordInfo keeps the stored bits and decodes them through LogAddress.
            RecordInfo recordInfo = new();
            recordInfo.SetPreviousAddress(recordAddress - 1);
            ClassicAssert.AreEqual(StoreAddress(recordAddress - 1), recordInfo.RawPreviousAddress);
            ClassicAssert.AreEqual(recordAddress - 1, recordInfo.DecodePreviousAddress(recordAddress));
            ClassicAssert.AreEqual(recordAddress - 1, LogAddress.DecodePreviousAddress(recordAddress, recordInfo.RawPreviousAddress));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void ReadCachePreviousAddressDecodesBelowItsRecord()
        {
            // A read-cache record in lap 1 of the read cache's log refers to a read-cache record in lap 0.
            var recordAddress = ToReadCacheAddress(kAddressLap + 200);
            var previousAddress = ToReadCacheAddress(kAddressLap - 300);
            ClassicAssert.AreEqual(previousAddress, DecodePreviousAddress(recordAddress, StoreAddress(previousAddress)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void FloorDecodesItsLap()
        {
            var floor = kAddressLap - 10 * TiB;
            foreach (var address in new[] { floor, floor + 1, kAddressLap - 1, kAddressLap, kAddressLap + FirstValidAddress, floor + kAddressLap - 1 })
                ClassicAssert.AreEqual(address, DecodeFromFloor(floor, StoreAddress(address)), $"address {address}");

            // Outside the window, an address aliases the one a lap away.
            ClassicAssert.AreEqual(floor, DecodeFromFloor(floor, StoreAddress(floor + kAddressLap)));
            ClassicAssert.AreEqual(floor + kAddressLap - 1, DecodeFromFloor(floor, StoreAddress(floor - 1)));
        }

        [Test]
        [Category("TsavoriteKV")]
        public void ReadCacheHeadDecodesHalfALapEachSide()
        {
            var anchor = kAddressLap + 5;
            foreach (var address in new[] { anchor - kAddressLap / 2, anchor - 1, anchor, anchor + 1, anchor + kAddressLap / 2 - 1 })
                ClassicAssert.AreEqual(address, DecodeNear(anchor, StoreAddress(address) & kStoredAddressMask), $"address {address}");

            // Half a lap above the anchor aliases half a lap below it.
            ClassicAssert.AreEqual(anchor - kAddressLap / 2, DecodeNear(anchor, StoreAddress(anchor + kAddressLap / 2) & kStoredAddressMask));
        }
    }
}