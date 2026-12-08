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
    using ExtAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, RecordTriggersExtTests.ExtRecordTriggers>>;
    using ExtStoreFunctions = StoreFunctions<TestObjectKey.Comparer, RecordTriggersExtTests.ExtRecordTriggers>;

    /// <summary>
    /// Truncating the log to an address reads the PageHeader of the page holding the last address below it, to find the lowest object-log
    /// segment still in use. Truncating again to the same address, in the same process or after recovery, or to a lower address than an
    /// earlier truncation, must neither fail nor recreate a main-log segment that was removed.
    /// </summary>
    [TestFixture]
    public class RepeatedTruncationTests : TestBase
    {
        /// <summary>The main-log segment size: 16 pages</summary>
        const long SegmentSize = 16 * MinKvLogPageSize;

        /// <summary>The number of records written: they fill more than 7 main-log segments, and their objects more than 3 object-log segments</summary>
        const int NumRecords = 15_000;

        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RepeatedTruncationToSegmentStart()
        {
            // Both are at the start of a segment, so the page before each lies in the segment before it
            const long beginAddress = 4 * SegmentSize;
            const long laterBeginAddress = 6 * SegmentSize;

            var events = new RecordTriggersExtTests.TriggerEvents { CallOnTruncateFlag = true };
            Prepare(events, out var log, out var objlog, out var store);
            Guid token;
            try
            {
                using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var key = 0; key < NumRecords; key++)
                        _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(1000), Empty.Default);
                }
                store.Log.Flush(wait: true);
                ClassicAssert.Greater(store.Log.FlushedUntilAddress, laterBeginAddress + SegmentSize);

                store.Log.ShiftBeginAddress(beginAddress, truncateLog: true);
                WaitForTruncations(events, 1);
                ClassicAssert.IsFalse(SegmentExists("obj.log", 0), "the object-log segment holding only objects below BeginAddress must be removed");

                // Completing a checkpoint truncates the log to BeginAddress again.
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.FoldOver));
                await store.CompleteCheckpointAsync().AsTask().WaitAsync(WaitTimeout).ConfigureAwait(false);
                WaitForTruncations(events, 2);
                VerifySegmentsRemovedBelow(3);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            // After recovery, the next checkpoint truncates the log to the same BeginAddress.
            events = new RecordTriggersExtTests.TriggerEvents { CallOnTruncateFlag = true };
            Prepare(events, out log, out objlog, out store);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ClassicAssert.AreEqual(beginAddress, store.Log.BeginAddress);
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out _, CheckpointType.FoldOver));
                await store.CompleteCheckpointAsync().AsTask().WaitAsync(WaitTimeout).ConfigureAwait(false);
                WaitForTruncations(events, 1);
                VerifySegmentsRemovedBelow(3);
                ClassicAssert.IsTrue(SegmentExists("log", 3), "main-log segment 3 holds the page before BeginAddress and must be kept");

                // Truncating to a lower address than an earlier truncation does nothing.
                store.Log.ShiftBeginAddress(laterBeginAddress, truncateLog: true);
                WaitForTruncations(events, 2);
                VerifySegmentsRemovedBelow(5);
                store.Log.ShiftBeginAddress(beginAddress, truncateLog: true);
                WaitForTruncations(events, 3);
                VerifySegmentsRemovedBelow(5);
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // Reset restarts both logs from their beginning, as each replica attach does, so the object log is written again in the segments that a
        // truncation before the reset removed; truncating the new log removes them again.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public void TruncationAfterResetRemovesObjectLogSegmentsWrittenAgain()
        {
            const long beginAddress = 6 * SegmentSize;

            var events = new RecordTriggersExtTests.TriggerEvents { CallOnTruncateFlag = true };
            Prepare(events, out var log, out var objlog, out var store);
            try
            {
                using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
                var bContext = session.BasicContext;
                for (var key = 0; key < NumRecords; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(1000), Empty.Default);
                store.Log.Flush(wait: true);
                store.Log.ShiftBeginAddress(beginAddress, truncateLog: true);
                WaitForTruncations(events, 1);
                ClassicAssert.IsFalse(SegmentExists("obj.log", 1), "the truncation must remove more than one object-log segment");

                store.Reset();
                for (var key = 0; key < NumRecords; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(1000), Empty.Default);
                store.Log.Flush(wait: true);
                ClassicAssert.IsTrue(SegmentExists("obj.log", 0), "the log written after the reset must write object-log segment 0 again");

                store.Log.ShiftBeginAddress(beginAddress, truncateLog: true);
                WaitForTruncations(events, 2);
                VerifySegmentsRemovedBelow(5);
                for (var segment = 0; segment < 2; segment++)
                    ClassicAssert.IsFalse(SegmentExists("obj.log", segment), $"object-log segment {segment} of the log written after the reset must be removed");
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // OnTruncate fires once a truncation completes, and not if it throws.
        private static void WaitForTruncations(RecordTriggersExtTests.TriggerEvents events, int count)
            => ClassicAssert.IsTrue(SpinWait.SpinUntil(() => events.TruncateCount >= count, WaitTimeout), $"truncation {count} did not complete");

        // No main-log segment below firstMainLogSegment exists: none is removed and then recreated.
        private static void VerifySegmentsRemovedBelow(int firstMainLogSegment)
        {
            for (var segment = 0; segment < firstMainLogSegment; segment++)
                ClassicAssert.IsFalse(SegmentExists("log", segment), $"main-log segment {segment} must be removed");
        }

        private static bool SegmentExists(string name, int segment) => File.Exists(Path.Combine(MethodTestDir, $"trunc.{name}.{segment}"));

        private static void Prepare(RecordTriggersExtTests.TriggerEvents events, out IDevice log, out IDevice objlog, out TsavoriteKV<ExtStoreFunctions, ExtAllocator> store)
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "trunc.log"));
            objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "trunc.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 16,
                LogDevice = log,
                ObjectLogDevice = objlog,
                PageSize = MinKvLogPageSize,
                SegmentSize = SegmentSize,
                ObjectLogSegmentSize = 1L << LogSettings.kMinObjectLogSegmentSizeBits,
                LogMemorySize = 32 * MinKvLogPageSize,
                CheckpointDir = Path.Combine(MethodTestDir, "check-points")
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestLargeObjectValue.Serializer(), new RecordTriggersExtTests.ExtRecordTriggers(events))
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
        }

        private static void Destroy(IDevice log, IDevice objlog, TsavoriteKV<ExtStoreFunctions, ExtAllocator> store)
        {
            store.Dispose();
            log.Dispose();
            objlog.Dispose();
        }
    }
}