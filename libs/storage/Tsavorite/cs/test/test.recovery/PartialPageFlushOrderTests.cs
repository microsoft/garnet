// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery.objects
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// ReadOnlyAddress is not always page-aligned (the log size tracker can move it within a page), so the object allocator can flush a page in
    /// several ranges. When a range starts in the middle of a sector, that sector also holds the end of the previous range of the page. The
    /// two writes of the sector must land in order, or the sector keeps only one range's records.
    /// </summary>
    [TestFixture]
    public class PartialPageFlushOrderTests : TestBase
    {
        /// <summary>The number of pages the log holds in memory; enough that nothing is flushed until the test shifts ReadOnlyAddress</summary>
        const int NumMemoryPages = 32;

        /// <summary>The number of log pages the records fill</summary>
        const int NumRecordPages = 3;

        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a range that must wait for the previous range of its page is given to complete without it</summary>
        static readonly TimeSpan BlockedWait = TimeSpan.FromSeconds(1);

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV")]
        public void FlushOfPageRangeStartingMidSectorWaitsForPreviousRangeOfPage()
        {
            Task secondRange = null;
            var numReleased = 0;

            var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "order.log"));
            var gatedLog = new GatedCompletionDevice(log);
            var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "order.obj.log"));
            var store = new TsavoriteKV<ClassStoreFunctions, ClassAllocator>(new()
            {
                IndexSize = 1L << 16,
                LogDevice = gatedLog,
                ObjectLogDevice = objlog,
                PageSize = MinKvLogPageSize,
                SegmentSize = 16 * MinKvLogPageSize,
                LogMemorySize = NumMemoryPages * MinKvLogPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestLargeObjectValue.Serializer())
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
            try
            {
                // Every record has the same size, so a record's address is the TailAddress after its upsert less that size, even when it did not fit
                // on the page the TailAddress was on before.
                var recordAddresses = new List<long>();
                using (var session = NewSession(store))
                {
                    var bContext = session.BasicContext;
                    var recordSize = 0L;
                    for (var key = 0; store.Log.TailAddress < NumRecordPages * MinKvLogPageSize; key++)
                    {
                        var tailBefore = store.Log.TailAddress;
                        _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(ValueSize(key)), Empty.Default);
                        if (key == 0)
                            recordSize = store.Log.TailAddress - tailBefore;
                        recordAddresses.Add(store.Log.TailAddress - recordSize);
                    }
                }

                // Extend the log file past the records, so that reading back a sector that has not been written yet returns zeros, as it does once
                // later pages have been written, rather than ending the read.
                ExtendFile(log, NumRecordPages * MinKvLogPageSize);

                // Flush the first page, so the page the test flushes in two ranges starts the flushes that follow.
                var pageStart = (long)MinKvLogPageSize;
                store.Log.ShiftReadOnlyAddress(pageStart, wait: true);
                ClassicAssert.AreEqual(pageStart, store.Log.FlushedUntilAddress, "only the first page must have been flushed");

                // The first range ends, and the second starts, at a record in the middle of a sector; the second ends at a later record.
                var sectorSize = (long)log.SectorSize;
                var firstRangeEndIndex = recordAddresses.FindIndex(address => address > pageStart + MinKvLogPageSize / 2 && address % sectorSize != 0);
                var firstRangeEnd = recordAddresses[firstRangeEndIndex];
                var secondRangeEnd = recordAddresses[firstRangeEndIndex + 4];
                ClassicAssert.Less(secondRangeEnd, pageStart + MinKvLogPageSize, "both ranges must be on the same page");

                // Hold the write of the first range.
                gatedLog.Gate = true;
                store.Log.ShiftReadOnlyAddress(firstRangeEnd, wait: false);
                gatedLog.WaitForPending(1, WaitTimeout);
                gatedLog.Gate = false;

                // The second range shares its first sector with the first range, so it must not complete before the first range's write does.
                secondRange = Task.Run(() => store.Log.ShiftReadOnlyAddress(secondRangeEnd, wait: true));
                ClassicAssert.IsFalse(secondRange.Wait(BlockedWait), "the flush of the second range completed while the first range's write was in flight");
                ClassicAssert.Less(store.Log.FlushedUntilAddress, firstRangeEnd, "the first range must not be marked flushed while its write is in flight");

                for (; numReleased < gatedLog.PendingCount; numReleased++)
                    gatedLog.Release(numReleased);
                ClassicAssert.IsTrue(secondRange.Wait(WaitTimeout), "the second range must be flushed once the first range is written");
                ClassicAssert.AreEqual(secondRangeEnd, store.Log.FlushedUntilAddress);

                // Evict both ranges and read every record in them from the device.
                store.Log.ShiftHeadAddress(secondRangeEnd, wait: true);
                using (var session = NewSession(store))
                {
                    var bContext = session.BasicContext;
                    TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                    for (var key = 0; recordAddresses[key] < secondRangeEnd; key++)
                    {
                        TestLargeObjectOutput output = new();
                        var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output, Empty.Default);
                        if (status.IsPending)
                            (status, output) = bContext.GetSinglePendingResult();
                        Assert.That(status.Found, Is.True, $"key {key} at address {recordAddresses[key]}, status {status}");
                        var value = output.valueObject?.value;
                        Assert.That(value, Is.Not.Null, $"key {key} at address {recordAddresses[key]} read back without its object");
                        Assert.That(value.Length, Is.EqualTo(ValueSize(key)), $"key {key} at address {recordAddresses[key]}");
                        Assert.That(value[^1], Is.EqualTo((byte)(value.Length * 2 - 1)), $"key {key} at address {recordAddresses[key]}");
                    }
                }
            }
            finally
            {
                gatedLog.Gate = false;
                for (; numReleased < gatedLog.PendingCount; numReleased++)
                    gatedLog.Release(numReleased);
                _ = secondRange?.Wait(WaitTimeout);
                store.Dispose();
                gatedLog.Dispose();
                objlog.Dispose();
            }
        }

        private static int ValueSize(int key) => 100 + key % 251;

        /// <summary>Writes one zeroed sector at <paramref name="address"/> in the first segment of <paramref name="device"/></summary>
        private static unsafe void ExtendFile(IDevice device, long address)
        {
            var sectorSize = (int)device.SectorSize;
            var buffer = NativeMemory.AlignedAlloc((nuint)sectorSize, (nuint)sectorSize);
            try
            {
                new Span<byte>(buffer, sectorSize).Clear();
                using var written = new ManualResetEventSlim();
                var writeError = 0u;
                device.WriteAsync((IntPtr)buffer, 0, (ulong)address, (uint)sectorSize, (errorCode, _, _, _) =>
                {
                    writeError = errorCode;
                    written.Set();
                }, null);
                ClassicAssert.IsTrue(written.Wait(WaitTimeout), "the write extending the log file did not complete");
                ClassicAssert.AreEqual(0u, writeError, "the write extending the log file failed");
            }
            finally
            {
                NativeMemory.AlignedFree(buffer);
            }
        }

        private static ClientSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions, ClassStoreFunctions, ClassAllocator> NewSession(
                TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
            => store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
    }
}