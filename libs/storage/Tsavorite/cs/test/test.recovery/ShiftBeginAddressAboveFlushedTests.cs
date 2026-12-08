// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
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
    /// Shifting BeginAddress above FlushedUntilAddress, as flushing the store to its tail does, leaves the pages below BeginAddress unwritten. The page holding
    /// the last address below BeginAddress is still written up to BeginAddress: a later flush of the rest of that page reads back its partial first sector,
    /// truncation reads its PageHeader to find the lowest object-log segment still in use, and recovery and scans read that page from its start.
    /// </summary>
    [TestFixture]
    public class ShiftBeginAddressAboveFlushedTests : TestBase
    {
        /// <summary>Where on the tail page BeginAddress is shifted to</summary>
        public enum BeginPosition
        {
            /// <summary>The tail itself, in the middle of a page and of a sector</summary>
            MidPage,

            /// <summary>The first record address on the tail page, just past its PageHeader</summary>
            FirstRecordOnPage,

            /// <summary>The start of the tail page</summary>
            PageStart,
        }

        /// <summary>The number of pages the log holds in memory</summary>
        const int NumMemoryPages = 32;

        /// <summary>The main-log segment size: small, so that the records below BeginAddress fill several segments</summary>
        const long SegmentSize = 16 * MinKvLogPageSize;

        /// <summary>The smallest object-log segment size; the objects below BeginAddress fill several of them</summary>
        const long ObjectLogSegmentSize = 1L << LogSettings.kMinObjectLogSegmentSizeBits;

        /// <summary>The number of records written before BeginAddress is shifted</summary>
        const int NumRecordsBeforeShift = 20_000;

        /// <summary>The number of records written after BeginAddress is shifted: these fill fewer pages than the log holds in memory</summary>
        const int NumRecordsAfterShift = 1_000;

        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task ShiftBeginAddressAboveFlushedThenCheckpointAndRecover([Values] BeginPosition beginPosition,
            [Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            var tailAfterUpsert = new long[NumRecordsBeforeShift];
            long beginAddress;
            Guid token;

            Prepare(out var log, out var objlog, out var store);
            try
            {
                using (var session = NewSession(store))
                {
                    var bContext = session.BasicContext;
                    for (var key = 0; key < NumRecordsBeforeShift; key++)
                    {
                        Upsert(bContext, key);
                        tailAfterUpsert[key] = store.Log.TailAddress;
                    }
                }

                var tailAddress = store.Log.TailAddress;
                var tailPageStart = tailAddress & ~(MinKvLogPageSize - 1L);
                beginAddress = beginPosition switch
                {
                    BeginPosition.MidPage => tailAddress,
                    BeginPosition.FirstRecordOnPage => tailPageStart + PageHeader.Size,
                    _ => tailPageStart,
                };
                ClassicAssert.Less(store.Log.FlushedUntilAddress, tailPageStart - MinKvLogPageSize, "the page before the tail page must not have been flushed");
                ClassicAssert.Greater(beginAddress / SegmentSize, 1, "the records below BeginAddress must fill more than one main-log segment");
                if (beginPosition == BeginPosition.MidPage)
                    ClassicAssert.AreNotEqual(0L, beginAddress % log.SectorSize, "BeginAddress must be in the middle of a sector");

                store.Log.ShiftBeginAddress(beginAddress, truncateLog: false);
                ClassicAssert.AreEqual(beginAddress, store.Log.BeginAddress);

                using (var session = NewSession(store))
                {
                    var bContext = session.BasicContext;
                    for (var key = NumRecordsBeforeShift; key < NumRecordsBeforeShift + NumRecordsAfterShift; key++)
                        Upsert(bContext, key);
                }

                // Flush the page holding BeginAddress, and the pages after it.
                var flushUntilAddress = store.Log.TailAddress;
                store.Log.ShiftReadOnlyAddress(flushUntilAddress, wait: false);
                ClassicAssert.IsTrue(SpinWait.SpinUntil(() => store.Log.FlushedUntilAddress >= flushUntilAddress, WaitTimeout),
                    $"FlushedUntilAddress {store.Log.FlushedUntilAddress} did not reach {flushUntilAddress}; BeginAddress {beginAddress}");

                // Completing the checkpoint truncates the log below BeginAddress.
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, checkpointType));
                await store.CompleteCheckpointAsync().AsTask().WaitAsync(WaitTimeout).ConfigureAwait(false);

                // The main log keeps the segment holding BeginAddress, and the object log the segment holding the first object written after the
                // records below the flushed pages; every earlier segment of each is removed.
                var beginSegment = beginAddress / SegmentSize;
                ClassicAssert.IsTrue(SpinWait.SpinUntil(() => !File.Exists(SegmentPath("log", beginSegment - 1)) && !File.Exists(SegmentPath("obj.log", 0)), WaitTimeout),
                    $"the log was not truncated below BeginAddress {beginAddress}: main-log segment {beginSegment - 1} exists {File.Exists(SegmentPath("log", beginSegment - 1))}, "
                    + $"object-log segment 0 exists {File.Exists(SegmentPath("obj.log", 0))}");
                for (var segment = 0L; segment < beginSegment; segment++)
                    ClassicAssert.IsFalse(File.Exists(SegmentPath("log", segment)), $"main-log segment {segment} is below BeginAddress {beginAddress}");
                ClassicAssert.IsTrue(File.Exists(SegmentPath("log", beginSegment)), $"main-log segment {beginSegment} holds BeginAddress {beginAddress}");
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            Prepare(out log, out objlog, out store);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ClassicAssert.AreEqual(beginAddress, store.Log.BeginAddress);

                // Every record at or above BeginAddress is found after recovery, from memory and, once evicted, from disk; no record below it is.
                VerifyRecords(store, tailAfterUpsert, beginAddress);
                store.Log.FlushAndEvict(wait: true);
                VerifyRecords(store, tailAfterUpsert, beginAddress);

                var numLiveRecords = NumRecordsAfterShift + Array.FindAll(tailAfterUpsert, tail => tail > beginAddress).Length;
                var numScannedRecords = 0;
                using (var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress))
                {
                    while (iter.GetNext())
                        numScannedRecords++;
                }
                ClassicAssert.AreEqual(numLiveRecords, numScannedRecords, "a scan from BeginAddress must return exactly the records at or above it");
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // The pages below the page holding BeginAddress are marked flushed without being written, up to the start of that page and no further, so
        // FlushedUntilAddress passes BeginAddress, and ShiftBeginAddress closes the records below it, only once the write of that page completes.
        [Test]
        [Category("TsavoriteKV")]
        public void ShiftBeginAddressWaitsForWriteOfPageHoldingBeginAddress()
        {
            GatedCompletionDevice gatedLog = null;
            Task shift = null;
            var numReleased = 0;

            Prepare(out var log, out var objlog, out var store, device => gatedLog = new GatedCompletionDevice(device));
            try
            {
                using (var session = NewSession(store))
                {
                    var bContext = session.BasicContext;
                    for (var key = 0; key < NumRecordsBeforeShift; key++)
                        Upsert(bContext, key);
                }

                // Complete the flushes already issued, so FlushedUntilAddress moves only for the shift below.
                store.Log.ShiftReadOnlyAddress(store.Log.ReadOnlyAddress, wait: true);

                var beginAddress = store.Log.TailAddress;
                var beginPageStart = beginAddress & ~(MinKvLogPageSize - 1L);
                ClassicAssert.Less(store.Log.FlushedUntilAddress, beginPageStart - MinKvLogPageSize, "pages below the page holding BeginAddress must not have been flushed");

                gatedLog.Gate = true;
                shift = Task.Run(() => store.Log.ShiftBeginAddress(beginAddress, truncateLog: false));
                gatedLog.WaitForPending(1, WaitTimeout);

                ClassicAssert.AreEqual(beginPageStart, store.Log.FlushedUntilAddress, "only the pages below the page holding BeginAddress may be marked flushed");
                ClassicAssert.IsFalse(shift.IsCompleted, "ShiftBeginAddress must wait for the write of the page holding BeginAddress");
                ClassicAssert.Less(store.Log.HeadAddress, beginAddress, "the records below BeginAddress must not be closed while their page is being written");

                gatedLog.Gate = false;
                for (; numReleased < gatedLog.PendingCount; numReleased++)
                    gatedLog.Release(numReleased);
                ClassicAssert.IsTrue(shift.Wait(WaitTimeout), "ShiftBeginAddress must complete once the page holding BeginAddress is written");
                ClassicAssert.AreEqual(beginAddress, store.Log.FlushedUntilAddress);
                ClassicAssert.AreEqual(beginAddress, store.Log.HeadAddress);
            }
            finally
            {
                if (gatedLog is not null)
                {
                    gatedLog.Gate = false;
                    for (; numReleased < gatedLog.PendingCount; numReleased++)
                        gatedLog.Release(numReleased);
                }
                _ = shift?.Wait(WaitTimeout);
                Destroy(log, objlog, store);
            }
        }

        // A record's address is at or above BeginAddress exactly when the tail after its upsert is above BeginAddress, because BeginAddress is a record address.
        private static void VerifyRecords(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, long[] tailAfterUpsert, long beginAddress)
        {
            using var session = NewSession(store);
            var bContext = session.BasicContext;
            TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
            for (var key = 0; key < NumRecordsBeforeShift + NumRecordsAfterShift; key++)
            {
                var expectedFound = key >= NumRecordsBeforeShift || tailAfterUpsert[key] > beginAddress;
                TestLargeObjectOutput output = new();
                var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output, Empty.Default);
                if (status.IsPending)
                    (status, output) = bContext.GetSinglePendingResult();
                Assert.That(status.Found, Is.EqualTo(expectedFound), $"key {key}, status {status}, BeginAddress {beginAddress}");
                if (expectedFound)
                {
                    var value = output.valueObject.value;
                    Assert.That(value.Length, Is.EqualTo(ValueSize(key)), $"key {key}");
                    Assert.That(value[^1], Is.EqualTo((byte)(value.Length * 2 - 1)), $"key {key}");
                }
            }
        }

        private static int ValueSize(int key) => 1000 + key % 251;

        private static void Upsert(BasicContext<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions, ClassStoreFunctions, ClassAllocator> bContext, int key)
            => _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(ValueSize(key)), Empty.Default);

        private static ClientSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions, ClassStoreFunctions, ClassAllocator> NewSession(
                TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
            => store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());

        private static string SegmentPath(string name, long segment) => Path.Combine(MethodTestDir, $"shift.{name}.{segment}");

        private static void Prepare(out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, Func<IDevice, IDevice> wrapLog = null)
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "shift.log"));
            if (wrapLog is not null)
                log = wrapLog(log);
            objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "shift.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 16,
                LogDevice = log,
                ObjectLogDevice = objlog,
                PageSize = MinKvLogPageSize,
                SegmentSize = SegmentSize,
                ObjectLogSegmentSize = ObjectLogSegmentSize,
                LogMemorySize = NumMemoryPages * MinKvLogPageSize,
                CheckpointDir = Path.Combine(MethodTestDir, "check-points")
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestLargeObjectValue.Serializer())
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
        }

        private static void Destroy(IDevice log, IDevice objlog, TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            store.Dispose();
            log.Dispose();
            objlog.Dispose();
        }
    }
}