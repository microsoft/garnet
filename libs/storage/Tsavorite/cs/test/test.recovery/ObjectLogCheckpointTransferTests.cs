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
    /// Verifies that the byte ranges reported by <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.GetLogFileSize(Guid)"/>
    /// are sufficient to recover a Snapshot checkpoint on a different node. Cluster replication full sync transfers only
    /// those ranges of the main log, the main object log, the snapshot and the snapshot object log; the target node then
    /// recovers from them, so a range that stops short of the data referenced by the transferred main log leaves the
    /// target unable to deserialize its objects.
    /// </summary>
    [TestFixture]
    public class ObjectLogCheckpointTransferTests : TestBase
    {
        const int NumRecords = 6000;
        const long MainLogSegmentSize = 1L << 20;
        const long ObjectLogSegmentSize = 1L << 30;
        const int ThrottleCheckpointFlushDelayMs = 20;
        const string LogBaseName = "xfer.log";
        const string ObjectLogBaseName = "xfer.obj.log";
        const string CheckpointDirName = "check-points";

        /// <summary>The smallest object-log segment size, so that a few MB of objects fill several segments</summary>
        const long SmallObjectLogSegmentSize = 1L << LogSettings.kMinObjectLogSegmentSizeBits;
        const int NumLargeRecords = 400;
        const int LargeObjectSize = 64 << 10;

        /// <summary>The first key the checkpoint keeps; the main-log pages before it hold more than an object-log segment of objects</summary>
        const int FirstKeptKey = 300;

        string sourceDir;
        string targetDir;

        [SetUp]
        public void Setup()
        {
            RecreateDirectory(MethodTestDir);
            sourceDir = Path.Combine(MethodTestDir, "source");
            targetDir = Path.Combine(MethodTestDir, "target");
        }

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        // flushMainLogDuringCheckpoint models a concurrent main-log ReadOnly flush - the shift of
        // ReadOnlyAddress that flushes the pages it makes immutable - starting after the checkpoint has
        // captured its snapshot-start object-log position: it advances both FlushedUntilAddress and the
        // main object-log tail before the checkpoint records them at PERSISTENCE_CALLBACK.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task TransferredSnapshotCheckpointRecoversAllObjects([Values] bool flushMainLogDuringCheckpoint)
        {
            Prepare(sourceDir, out var log, out var objlog, out var store);
            Guid token;
            LogFileInfo logFileInfo;
            try
            {
                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var ii = 0; ii < NumRecords; ii++)
                        _ = bContext.Upsert(new TestObjectKey { key = ii }, new TestObjectValue { value = ii });
                }

                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));

                Task concurrentFlush = null;
                if (flushMainLogDuringCheckpoint)
                {
                    concurrentFlush = Task.Run(() =>
                    {
                        // The flush buffers are created immediately after the snapshot-start object-log position is captured,
                        // so this waits until the checkpoint is inside its (throttled) snapshot flush.
                        while (store._hybridLogCheckpoint.objectLogFlushBuffers is null)
                            Thread.Yield();
                        // Page-aligned, as produced by AllocatorBase.CalculateReadOnlyAddress for automatic and size-tracker shifts.
                        var readOnlyAddress = store.Log.TailAddress & ~(MinKvLogPageSize - 1);
                        store.Log.ShiftReadOnlyAddress(readOnlyAddress, wait: true);
                    });
                }

                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                if (concurrentFlush is not null)
                    await concurrentFlush.ConfigureAwait(false);

                logFileInfo = store.GetLogFileSize(token);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            // The concurrent flush puts flushedLogicalAddress above the snapshot's first page, so recovery must not need the part of the
            // snapshot file that is not transferred.
            if (flushMainLogDuringCheckpoint)
                ClassicAssert.Greater(logFileInfo.snapshotFileStartAddress, 0, "The concurrent flush did not complete during the snapshot flush");

            TransferCheckpoint(token, logFileInfo);

            Prepare(targetDir, out log, out objlog, out store);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                var bContext = session.BasicContext;
                for (var ii = 0; ii < NumRecords; ii++)
                {
                    var key = new TestObjectKey { key = ii };
                    TestObjectInput input = default;
                    TestObjectOutput output = new();
                    var status = bContext.Read(key, ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    ClassicAssert.IsTrue(status.Found, $"key {ii} not found on the transfer target");
                    ClassicAssert.AreEqual(ii, output.value.value, $"key {ii} has the wrong value on the transfer target");
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        [TestCase(1)]
        [TestCase(512)]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task TransferredSnapshotAfterFlushOmitsDiscardedMainLog(int discardedRecords)
        {
            Prepare(sourceDir, out var log, out var objlog, out var store);
            Guid token;
            LogFileInfo logFileInfo;
            try
            {
                using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                var bContext = session.BasicContext;
                for (var i = 0; i < discardedRecords; i++)
                    _ = bContext.Upsert(new TestObjectKey { key = i }, new TestObjectValue { value = i });

                store.Log.ShiftBeginAddress(store.Log.TailAddress, truncateLog: false);
                _ = bContext.Upsert(new TestObjectKey { key = discardedRecords }, new TestObjectValue { value = 42 });
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().ConfigureAwait(false);
                logFileInfo = store.GetLogFileSize(token);
                Assert.That(logFileInfo.hybridLogFileStartAddress, Is.EqualTo(logFileInfo.hybridLogFileEndAddress),
                    "The discarded prefix was not written and must not be included in checkpoint transfer.");
                if (discardedRecords > 1)
                    Assert.That(logFileInfo.hybridLogFileStartAddress, Is.GreaterThan(0),
                        "Exercise an empty main-log range beyond the first page.");
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            TransferCheckpoint(token, logFileInfo);
            Prepare(targetDir, out log, out objlog, out store);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                var bContext = session.BasicContext;
                var key = new TestObjectKey { key = discardedRecords };
                TestObjectInput input = default;
                TestObjectOutput output = new();
                var status = bContext.Read(key, ref input, ref output);
                if (status.IsPending)
                {
                    Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }
                Assert.That(status.Found, Is.True);
                Assert.That(output.value.value, Is.EqualTo(42));
                key = new TestObjectKey { key = 0 };
                Assert.That(bContext.Read(key, ref input, ref output).NotFound, Is.True);
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // A checkpoint records the object-log segment that the objects of the records it keeps start in. Once it completes, the log is truncated to its
        // BeginAddress (in a cluster, when it is the oldest checkpoint kept), which removes the object-log segments below that segment; the checkpoint's
        // object-log range must not start below it, or transferring the checkpoint reads segments that no longer exist.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task TransferredCheckpointAfterTruncationToItsBeginAddressRecovers()
        {
            Prepare(sourceDir, out var log, out var objlog, out var store, SmallObjectLogSegmentSize);
            Guid token;
            LogFileInfo logFileInfo;
            try
            {
                var keptFromAddress = 0L;
                using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    for (var key = 0; key < NumLargeRecords; key++)
                    {
                        if (key == FirstKeptKey)
                            keptFromAddress = store.Log.TailAddress;
                        _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(LargeObjectSize));
                    }
                }

                // Flush the records, then discard those before FirstKeptKey without truncating the log, as compaction does before a checkpoint.
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                store.Log.ShiftBeginAddress(keptFromAddress, truncateLog: false);
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().ConfigureAwait(false);

                // Truncate to the start of the checkpoint's main-log range, as cluster checkpoint cleanup does. Truncation runs in the background.
                store.Log.ShiftBeginAddress(store.GetLogFileSize(token).hybridLogFileStartAddress, truncateLog: true);
                var firstObjectLogSegment = Path.Combine(sourceDir, ObjectLogBaseName) + ".0";
                for (var ii = 0; ii < 1000 && File.Exists(firstObjectLogSegment); ii++)
                    Thread.Sleep(10);
                ClassicAssert.IsFalse(File.Exists(firstObjectLogSegment), "Truncation did not remove the first object-log segment");

                logFileInfo = store.GetLogFileSize(token);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            TransferCheckpoint(token, logFileInfo, SmallObjectLogSegmentSize);

            Prepare(targetDir, out log, out objlog, out store, SmallObjectLogSegmentSize);
            try
            {
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
                var bContext = session.BasicContext;
                for (var key = FirstKeptKey; key < NumLargeRecords; key++)
                {
                    TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                    TestLargeObjectOutput output = new();
                    var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    ClassicAssert.IsTrue(status.Found, $"key {key} not found on the transfer target");
                    ClassicAssert.AreEqual(LargeObjectSize, output.valueObject.value.Length, $"key {key} has the wrong value on the transfer target");
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // A replica resets its store and recovers a checkpoint in the same process each time it attaches. Recovery starts from an empty object log, as when the
        // process starts, and then sets the object-log tail of the log it recovers; the tail the store had before the reset must not carry over into it.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoveryAfterResetStartsFromEmptyObjectLog()
        {
            Prepare(sourceDir, out var log, out var objlog, out var store, SmallObjectLogSegmentSize);
            try
            {
                using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
                var bContext = session.BasicContext;
                for (var key = 0; key < NumLargeRecords; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(LargeObjectSize));
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().ConfigureAwait(false);

                store.Reset();
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                for (var key = 0; key < NumLargeRecords; key++)
                {
                    TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                    TestLargeObjectOutput output = new();
                    var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    ClassicAssert.IsTrue(status.Found, $"key {key} not found after recovery");
                    ClassicAssert.AreEqual(LargeObjectSize, output.valueObject.value.Length, $"key {key} has the wrong value after recovery");
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // Copies exactly the file ranges that TsavoriteSnapshotReader sends to a replica during full sync.
        private void TransferCheckpoint(Guid token, LogFileInfo logFileInfo, long objectLogSegmentSize = ObjectLogSegmentSize)
        {
            var sourceCheckpointDir = Path.Combine(sourceDir, CheckpointDirName, "cpr-checkpoints", token.ToString());
            var targetCheckpointDir = Path.Combine(targetDir, CheckpointDirName, "cpr-checkpoints", token.ToString());
            _ = Directory.CreateDirectory(targetCheckpointDir);
            foreach (var metadataFile in Directory.GetFiles(sourceCheckpointDir, "info.dat*"))
                File.Copy(metadataFile, Path.Combine(targetCheckpointDir, Path.GetFileName(metadataFile)));

            if (logFileInfo.hybridLogFileEndAddress > PageHeader.Size &&
                logFileInfo.hybridLogFileStartAddress < logFileInfo.hybridLogFileEndAddress)
            {
                CopyRange(Path.Combine(sourceDir, LogBaseName), Path.Combine(targetDir, LogBaseName),
                    logFileInfo.hybridLogFileStartAddress, logFileInfo.hybridLogFileEndAddress, MainLogSegmentSize);
                if (logFileInfo.hasHybridLogObjects)
                    CopyRange(Path.Combine(sourceDir, ObjectLogBaseName), Path.Combine(targetDir, ObjectLogBaseName),
                        logFileInfo.hybridLogObjectFileStartAddress, logFileInfo.hybridLogObjectFileEndAddress, objectLogSegmentSize);
            }

            if (logFileInfo.snapshotFileStartAddress < logFileInfo.snapshotFileEndAddress)
            {
                CopyRange(Path.Combine(sourceCheckpointDir, "snapshot.dat"), Path.Combine(targetCheckpointDir, "snapshot.dat"),
                    logFileInfo.snapshotFileStartAddress, logFileInfo.snapshotFileEndAddress, MainLogSegmentSize);
            }

            if (logFileInfo.hasSnapshotObjects)
            {
                CopyRange(Path.Combine(sourceCheckpointDir, "snapshot.obj.dat"), Path.Combine(targetCheckpointDir, "snapshot.obj.dat"),
                    0, logFileInfo.snapshotObjectFileEndAddress, objectLogSegmentSize);
            }
        }

        private static void CopyRange(string sourceBaseName, string targetBaseName, long startAddress, long endAddress, long segmentSize)
        {
            for (var segment = startAddress / segmentSize; startAddress < endAddress && segment <= (endAddress - 1) / segmentSize; segment++)
            {
                var segmentStartAddress = segment * segmentSize;
                var from = Math.Max(startAddress, segmentStartAddress) - segmentStartAddress;
                var to = Math.Min(endAddress, segmentStartAddress + segmentSize) - segmentStartAddress;

                var buffer = new byte[to - from];
                using (var sourceStream = File.OpenRead($"{sourceBaseName}.{segment}"))
                {
                    _ = sourceStream.Seek(from, SeekOrigin.Begin);
                    sourceStream.ReadExactly(buffer);
                }

                using var targetStream = new FileStream($"{targetBaseName}.{segment}", FileMode.Create, FileAccess.Write);
                _ = targetStream.Seek(from, SeekOrigin.Begin);
                targetStream.Write(buffer);
            }
        }

        private static void Prepare(string dir, out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
            => Prepare(dir, out log, out objlog, out store, ObjectLogSegmentSize, () => new TestObjectValue.Serializer());

        private static void Prepare(string dir, out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, long objectLogSegmentSize)
            => Prepare(dir, out log, out objlog, out store, objectLogSegmentSize, () => new TestLargeObjectValue.Serializer());

        private static void Prepare(string dir, out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, long objectLogSegmentSize,
            Func<IObjectSerializer<IHeapObject>> valueSerializerCreator)
        {
            _ = Directory.CreateDirectory(dir);
            log = Devices.CreateLogDevice(Path.Combine(dir, LogBaseName));
            objlog = Devices.CreateLogDevice(Path.Combine(dir, ObjectLogBaseName));
            store = new(new()
            {
                IndexSize = 1L << 22,
                LogDevice = log,
                ObjectLogDevice = objlog,
                SegmentSize = MainLogSegmentSize,
                ObjectLogSegmentSize = objectLogSegmentSize,
                LogMemorySize = 32 * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
                ThrottleCheckpointFlushDelayMs = ThrottleCheckpointFlushDelayMs,
                CheckpointDir = Path.Combine(dir, CheckpointDirName)
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), valueSerializerCreator)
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