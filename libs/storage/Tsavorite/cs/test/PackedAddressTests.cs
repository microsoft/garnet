// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;

namespace Tsavorite.test
{
    [TestFixture]
    public class PackedAddressTests : TestBase
    {
        private static IEnumerable<TestCaseData> AddressCases()
        {
            long[] addresses = [0, kTempInvalidAddress, FirstValidAddress, (1L << 47) - 8, 1L << 47, (1L << 48) + 64, (1L << 49) + 64, (1L << 50) - 8];
            foreach (var address in addresses)
                foreach (var readCache in new[] { false, true })
                    yield return new TestCaseData(address, readCache);
        }

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [TestCaseSource(nameof(AddressCases))]
        public void PackedRecordAndIndexAddressesPreserveFlags(long address, bool readCache)
        {
            var taggedAddress = address | (readCache ? kIsReadCacheBitMask : 0);
            RecordInfo info = new();
            info.SetTombstone();
            info.SetModified();
            info.SetIsInNewVersion();
            info.Seal();
            info.PreviousAddress = taggedAddress;

            var rawInfo = Unsafe.As<RecordInfo, long>(ref info);
            Assert.Multiple(() =>
            {
                Assert.That(info.PreviousAddress, Is.EqualTo(taggedAddress));
                Assert.That(rawInfo & ((1L << 47) - 1), Is.EqualTo(address >> 3));
                Assert.That(rawInfo & (1L << 47), Is.EqualTo(readCache ? 1L << 47 : 0));
                Assert.That(info.IsReadCache, Is.EqualTo(readCache));
                Assert.That(info.Valid && info.Tombstone && info.Modified && info.IsSealed && info.IsInNewVersion, Is.True);
                Assert.That(AbsoluteAddress(info.PreviousAddress), Is.EqualTo(address));
                Assert.That(IsReadCache(info.PreviousAddress), Is.EqualTo(readCache));
            });

            HashBucketEntry entry = new();
            entry.Set(taggedAddress, 0x7fff);
            entry.Tentative = true;
            Assert.Multiple(() =>
            {
                Assert.That(entry.Address, Is.EqualTo(taggedAddress));
                Assert.That(entry.word & ((1L << 47) - 1), Is.EqualTo(address >> 3));
                Assert.That(entry.word & (1L << 47), Is.EqualTo(readCache ? 1L << 47 : 0));
                Assert.That(entry.IsReadCache, Is.EqualTo(readCache));
                Assert.That(entry.Tag, Is.EqualTo(0x7fff));
                Assert.That(entry.Tentative, Is.True);
            });

            long[] boundaries = [0, 1, 7, 8, 9, 63, 64, 65, address, address + 1, address + 7, address + 8, MaxValidAddress, MaxValidAddress + 1, long.MaxValue];
            foreach (var boundary in boundaries)
                Assert.That(entry.IsAddressBelow(boundary), Is.EqualTo(taggedAddress < boundary), $"Address {taggedAddress}, boundary {boundary}");

            entry.Address = FirstValidAddress;
            Assert.That(entry.Address, Is.EqualTo(FirstValidAddress));
            Assert.That(entry.Tag, Is.EqualTo(0x7fff));
            Assert.That(entry.Tentative, Is.True);
            Assert.That(entry.IsReadCache, Is.False);
            info.IsReadCache = !readCache;
            Assert.That(AbsoluteAddress(info.PreviousAddress), Is.EqualTo(address));
            Assert.That(IsReadCache(info.PreviousAddress), Is.EqualTo(!readCache));
        }

        [Test]
        public void TemporaryInvalidAddressRemainsDistinctFromEmptyWords()
        {
            RecordInfo empty = default;
            RecordInfo initialized = new();
            Assert.That(empty.IsNull, Is.True);
            Assert.That(initialized.IsNull, Is.False);
            Assert.That(initialized.PreviousAddress, Is.EqualTo(kTempInvalidAddress));
            Assert.That(kTempInvalidAddress, Is.LessThan(PageHeader.Size));
            initialized.SetInvalid();
            Assert.That(initialized.IsNull, Is.False);
            Assert.That(Unsafe.As<RecordInfo, long>(ref initialized), Is.EqualTo(1));

            HashBucketEntry entry = new() { Address = kTempInvalidAddress };
            Assert.That(entry.word, Is.EqualTo(1));
            Assert.That(entry.Address, Is.EqualTo(kTempInvalidAddress));
        }

        [Test]
        public void RecordAddressCompareExchangePreservesState()
        {
            var first = (1L << 48) + FirstValidAddress;
            var second = ((1L << 49) + FirstValidAddress) | kIsReadCacheBitMask;
            RecordInfo info = new() { PreviousAddress = first, Modified = true };
            Assert.That(info.TryUpdateAddress(first, second), Is.True);
            Assert.That(info.TryUpdateAddress(first, FirstValidAddress), Is.False);
            Assert.That(info.PreviousAddress, Is.EqualTo(second));
            Assert.That(info.Valid && info.Modified && info.IsReadCache, Is.True);
        }

        [Test]
        public unsafe void HashAddressCompareExchangePreservesOverflowAndLatches()
        {
            var table = new TsavoriteBase();
            try
            {
                table.Initialize(1, 512);
                for (var ii = 0; ii < 32; ++ii)
                {
                    HashEntryInfo hei = new((long)(ii + 1) << HashBucketEntry.kHashTagShift);
                    table.FindOrCreateTag(ref hei, 0);
                    var stale = hei;
                    var address = (1L << 49) + FirstValidAddress + ii * 8;
                    if ((ii & 1) != 0)
                        address |= kIsReadCacheBitMask;
                    Assert.That(HashBucket.TryAcquireSharedLatch(ref hei), Is.True);
                    try
                    {
                        Assert.That(hei.TryCAS(address), Is.True);
                        Assert.That(stale.TryCAS(FirstValidAddress), Is.False);
                        Assert.That(hei.CurrentAddress, Is.EqualTo(address));
                        Assert.That(HashBucket.NumLatchedShared(hei.firstBucket), Is.EqualTo(1));
                    }
                    finally
                    {
                        HashBucket.ReleaseSharedLatch(ref hei);
                    }
                }

                for (var ii = 0; ii < 32; ++ii)
                {
                    HashEntryInfo hei = new((long)(ii + 1) << HashBucketEntry.kHashTagShift);
                    Assert.That(table.FindTag(ref hei), Is.True);
                    var address = (1L << 49) + FirstValidAddress + ii * 8;
                    Assert.That(hei.Address, Is.EqualTo(address | ((ii & 1) != 0 ? kIsReadCacheBitMask : 0)));
                    Assert.That(HashBucket.IsLatched(hei.firstBucket), Is.False);
                }
            }
            finally
            {
                table.Free();
            }
        }

        [TestCase(1L << 47)]
        [TestCase((1L << 49) + 64)]
        [TestCase((1L << 50) - 8)]
        public void FreeRecordRetainsHighAddressSizeAndMinimum(long address)
        {
            FreeRecord record = default;
            Assert.That(record.Set(address, 128, FirstValidAddress), Is.True);
            Assert.That(record.Address, Is.EqualTo(address));
            Assert.That(record.Size, Is.EqualTo(128));
            Assert.That(record.Set(FirstValidAddress, 64, FirstValidAddress), Is.False);
            Assert.That(record.TryPeek<StoreFunctions<SpanByteComparer, SpanByteRecordTriggers>, SpanByteAllocator<StoreFunctions<SpanByteComparer, SpanByteRecordTriggers>>>(
                128, null, false, address, out var size), Is.True);
            Assert.That(size, Is.EqualTo(128));

            FreeRecord.TakeResult result = new();
            Assert.That(record.TryTake(128, address + 8, out _, ref result), Is.False);
            Assert.That(record.TryTake(128, address, out var taken, ref result), Is.True);
            Assert.That(taken, Is.EqualTo(address));
            Assert.That(record.IsSet, Is.False);

            Assert.That(record.Set(address, 128, FirstValidAddress), Is.True);
            Assert.That(record.TryPeek<StoreFunctions<SpanByteComparer, SpanByteRecordTriggers>, SpanByteAllocator<StoreFunctions<SpanByteComparer, SpanByteRecordTriggers>>>(
                128, null, false, address + 8, out _), Is.False);
            Assert.That(record.IsSet, Is.False);
        }

        [Test]
        public void CheckpointMetadataRoundTripsUnpackedHighAddresses()
        {
            var address = (1L << 49) + FirstValidAddress;
            HybridLogRecoveryInfo logInfo = new();
            logInfo.Initialize(Guid.NewGuid(), 1);
            logInfo.beginAddress = address;
            logInfo.headAddress = address + 8;
            logInfo.flushedLogicalAddress = address + 16;
            logInfo.finalLogicalAddress = address + 24;
            using var logReader = new StreamReader(new MemoryStream(logInfo.ToByteArray()));
            HybridLogRecoveryInfo recoveredLog = new();
            recoveredLog.Initialize(logReader);
            Assert.That(recoveredLog.beginAddress, Is.EqualTo(address));
            Assert.That(recoveredLog.headAddress, Is.EqualTo(address + 8));
            Assert.That(recoveredLog.flushedLogicalAddress, Is.EqualTo(address + 16));
            Assert.That(recoveredLog.finalLogicalAddress, Is.EqualTo(address + 24));

            IndexRecoveryInfo indexInfo = new();
            indexInfo.Initialize(Guid.NewGuid(), 16);
            indexInfo.startLogicalAddress = address;
            indexInfo.finalLogicalAddress = address + 24;
            using var indexReader = new StreamReader(new MemoryStream(indexInfo.ToByteArray()));
            IndexRecoveryInfo recoveredIndex = new();
            recoveredIndex.Initialize(indexReader);
            Assert.That(recoveredIndex.startLogicalAddress, Is.EqualTo(address));
            Assert.That(recoveredIndex.finalLogicalAddress, Is.EqualTo(address + 24));
        }

        [TestCase(false)]
        [TestCase(true)]
        public void DownlevelCheckpointAddressFormatsAreRejected(bool index)
        {
            byte[] metadata;
            if (index)
            {
                IndexRecoveryInfo info = new();
                info.Initialize(Guid.NewGuid(), 16);
                metadata = info.ToByteArray();
            }
            else
            {
                HybridLogRecoveryInfo info = new();
                info.Initialize(Guid.NewGuid(), 1);
                metadata = info.ToByteArray();
            }

            var text = Encoding.UTF8.GetString(metadata);
            var downlevel = (index ? "1" : "7") + text[text.IndexOf('\n')..];
            using var reader = new StreamReader(new MemoryStream(Encoding.UTF8.GetBytes(downlevel)));
            Assert.Throws<TsavoriteException>(() =>
            {
                if (index)
                {
                    IndexRecoveryInfo info = new();
                    info.Initialize(reader);
                }
                else
                {
                    HybridLogRecoveryInfo info = new();
                    info.Initialize(reader);
                }
            });
        }
    }
}