// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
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
    /// Exercises the deferred object-load path of snapshot recovery (see <c>RecoverHybridLogFromSnapshotFileAsync</c>):
    /// the hybrid-log phase reads its pages without loading their objects, then after the snapshot pages have also been
    /// read (without their objects), objects are loaded once over the full recovered range honoring the final headAddress.
    /// The recovered range spans both the hybrid-log region (objects in the main object-log) and the snapshot region
    /// (objects in the snapshot object-log), with the device boundary at the checkpoint's FlushedUntilAddress.
    /// A <see cref="LogSizeTracker{TStoreFunctions, TAllocator}"/> is optionally attached to the recovery store to force
    /// eviction during the deferred load, covering: no eviction (both region loads run over resident pages), partial
    /// eviction (headAddress stays in the hybrid-log region so both loads run), and heavy eviction (headAddress is pushed
    /// into the snapshot region so only the snapshot-region load runs). A non-power-of-2 buffer is also covered.
    /// </summary>
    [TestFixture]
    public class ObjectRecoverySnapshotEvictionTests : TestBase
    {
        const int NumRecords = 6000;

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        // recoveryTargetPageCount: 0 => no size tracker (no eviction); otherwise attach a tracker whose target is that many
        // pages, forcing eviction during recovery. 4 is the minimum (LogSizeTracker.MinTargetPageCount). Small values force
        // the snapshot-only load; larger values leave the head in the hybrid-log region so both region loads run.
        // logMemoryPages: the max allocated page count; 24 is not a power of two, so BufferSize (next power of two = 32)
        // has empty slots that the load loop must skip.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task SnapshotRecoveryDeferredObjectLoad(
            [Values(0, 4, 8, 20, 64)] int recoveryTargetPageCount,
            [Values(32, 24)] int logMemoryPages)
        {
            var logMemorySize = (long)logMemoryPages * MinKvLogPageSize;

            // Write records (spanning many pages so some are flushed to the main log before the checkpoint, creating a
            // hybrid-log region) and take a Snapshot checkpoint capturing the still-mutable region as the snapshot region.
            Prepare(logMemorySize, out var log, out var objlog, out var store);
            try
            {
                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < NumRecords; i++)
                        _ = bContext.Upsert(new TestObjectKey { key = i }, new TestObjectValue { value = i });
                }

                _ = store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot);
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                Destroy(log, objlog, store);

                // Recover into a fresh store, optionally under memory pressure so the deferred object load must evict.
                Prepare(logMemorySize, out log, out objlog, out store);
                if (recoveryTargetPageCount > 0)
                {
                    var targetSize = (long)recoveryTargetPageCount * MinKvLogPageSize;
                    var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null);
                    store.Log.SetLogSizeTracker(tracker);
                }

                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                // Every record must recover correctly, whether it ended up resident or was evicted (and is read from disk).
                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < NumRecords; i++)
                    {
                        var key = new TestObjectKey { key = i };
                        TestObjectInput input = default;
                        TestObjectOutput output = new();
                        var status = bContext.Read(key, ref input, ref output);
                        if (status.IsPending)
                        {
                            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }

                        ClassicAssert.IsTrue(status.Found, $"key {i} not found (target pages {recoveryTargetPageCount}, mem pages {logMemoryPages})");
                        ClassicAssert.AreEqual(i, output.value.value, $"key {i} wrong value");
                    }
                }

                // With a small memory budget, eviction must have advanced the head above the begin address.
                if (recoveryTargetPageCount is > 0 and <= 8)
                    ClassicAssert.Greater(store.Log.HeadAddress, store.Log.BeginAddress, "expected eviction to advance HeadAddress");
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // After recovering an object store into a smaller memory budget (so snapshot object pages are evicted and their objects are read back from the
        // main object-log that the recovery flush copied them into), compact the read-only (evicted) region and truncate it, then verify every record is
        // still readable. Compaction reads each live evicted record's objects from the main object-log (validating the copied positions), and Truncate drops
        // the now-stale main-log and object-log segments using each page header's lowest-object-log position (which the recovery flush set to the main object-log).
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task SnapshotRecoveryThenCompactTruncate(
            [Values] CompactionType compactionType,
            [Values(32, 24)] int logMemoryPages)
        {
            var logMemorySize = (long)logMemoryPages * MinKvLogPageSize;

            Prepare(logMemorySize, out var log, out var objlog, out var store);
            try
            {
                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < NumRecords; i++)
                        _ = bContext.Upsert(new TestObjectKey { key = i }, new TestObjectValue { value = i });
                }

                _ = store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot);
                store.CompleteCheckpointAsync().AsTask().GetAwaiter().GetResult();
                Destroy(log, objlog, store);

                // Recover under memory pressure so snapshot object pages are evicted during recovery (their objects must be read back from the main object-log).
                Prepare(logMemorySize, out log, out objlog, out store);
                var targetSize = 8L * MinKvLogPageSize;
                var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null);
                store.Log.SetLogSizeTracker(tracker);

                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                // Recovery has forced eviction of snapshot object pages (their objects were copied into the main object-log). Relax the budget before
                // compaction so the tight recovery target does not starve Compact's allocation (Compact copies live records to the tail); the log still
                // spills to disk via its normal LogMemorySize-driven eviction, so compaction continues to read evicted records' objects from the main object-log.
                tracker.UpdateTargetSize(1L << 30, 1L << 27, 1L << 26);

                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;

                    // Compact the read-only (evicted) region up to SafeReadOnlyAddress — the resident recovered pages above it are the still-mutable snapshot
                    // region and cannot be compacted — reading each live evicted record's objects from the main object-log, then truncate the stale segments.
                    var compactUntil = session.Compact(store.Log.SafeReadOnlyAddress, compactionType);
                    store.Log.Truncate();
                    ClassicAssert.AreEqual(compactUntil, store.Log.BeginAddress, "BeginAddress should advance to compactUntil after Truncate");

                    // Every record must still be readable after Compact + Truncate.
                    for (var i = 0; i < NumRecords; i++)
                    {
                        var key = new TestObjectKey { key = i };
                        TestObjectInput input = default;
                        TestObjectOutput output = new();
                        var status = bContext.Read(key, ref input, ref output);
                        if (status.IsPending)
                        {
                            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }

                        ClassicAssert.IsTrue(status.Found, $"key {i} not found after compact/truncate (compactionType {compactionType}, mem pages {logMemoryPages})");
                        ClassicAssert.AreEqual(i, output.value.value, $"key {i} wrong value after compact/truncate");
                    }
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // A flush that ends mid-page and leaves the page resident (here ShiftReadOnlyAddress to the tail; a FoldOver checkpoint or its recovery does the same)
        // makes the next snapshot checkpoint's flushedLogicalAddress mid-page. The records below it on that page are on the main log, with their objects in the
        // main object-log, while the snapshot file's copy of the page holds only the records from that address on. With no records written after the flush the
        // snapshot holds no page; with 20 it holds the rest of that page; with 1000 it also holds enough later pages that a small recovery budget evicts the
        // flushed page, flushing its snapshot records to the main log first. With 512-byte sectors, NumRecords records end the flush on a sector boundary
        // (offset 2,560 on its page); one more ends it mid-sector (offset 2,592), so the main log's bytes before it in that sector must also be kept, both when
        // reading the snapshot's copy of the page and when flushing the page.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task SnapshotRecoveryAfterMidPageFlush(
            [Values(NumRecords, NumRecords + 1)] int recordsBeforeFlush,
            [Values(0, 20, 1000)] int recordsAfterFlush,
            [Values(0, 4)] int recoveryTargetPageCount)
        {
            var logMemorySize = 32L * MinKvLogPageSize;
            var totalRecords = recordsBeforeFlush + recordsAfterFlush;

            Prepare(logMemorySize, out var log, out var objlog, out var store);
            try
            {
                long flushedUntilAddress;
                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < recordsBeforeFlush; i++)
                        _ = bContext.Upsert(new TestObjectKey { key = i }, new TestObjectValue { value = i });

                    store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                    flushedUntilAddress = store.Log.FlushedUntilAddress;
                    ClassicAssert.Greater(flushedUntilAddress % MinKvLogPageSize, PageHeader.Size, "the flush must end past the first record on its page");
                    ClassicAssert.Less(store.Log.HeadAddress, flushedUntilAddress, "the flushed page must stay resident");

                    for (var i = recordsBeforeFlush; i < totalRecords; i++)
                        _ = bContext.Upsert(new TestObjectKey { key = i }, new TestObjectValue { value = i });
                }

                _ = store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot);
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                ClassicAssert.AreEqual(flushedUntilAddress, store.GetLogFileSize(token).hybridLogFileEndAddress, "the checkpoint's flushedLogicalAddress must be the mid-page flush point");
                Destroy(log, objlog, store);

                Prepare(logMemorySize, out log, out objlog, out store);
                if (recoveryTargetPageCount > 0)
                {
                    var targetSize = (long)recoveryTargetPageCount * MinKvLogPageSize;
                    var tracker = new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null);
                    store.Log.SetLogSizeTracker(tracker);
                }

                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < totalRecords; i++)
                    {
                        var key = new TestObjectKey { key = i };
                        TestObjectInput input = default;
                        TestObjectOutput output = new();
                        var status = bContext.Read(key, ref input, ref output);
                        if (status.IsPending)
                        {
                            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }

                        ClassicAssert.IsTrue(status.Found, $"key {i} not found (records before flush {recordsBeforeFlush}, after {recordsAfterFlush}, target pages {recoveryTargetPageCount})");
                        ClassicAssert.AreEqual(i, output.value.value, $"key {i} wrong value");
                    }
                }

                // Make sure the recovery flush of the flushed page from its mid-page boundary was exercised.
                if (recoveryTargetPageCount > 0 && recordsAfterFlush >= 1000)
                    ClassicAssert.GreaterOrEqual(store.Log.HeadAddress, flushedUntilAddress - (flushedUntilAddress % MinKvLogPageSize) + MinKvLogPageSize, "expected eviction to pass the flushed page");
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // Recovery under a small budget keeps the page holding the final HeadAddress resident above a mid-page cutoff, after flushing the page so its
        // snapshot records below the cutoff are on the main log, with their objects copied into the main object log. Their resident bytes still hold
        // the snapshot object-log positions. Here the cutoff is just past the one object record on its page and the records above it are inline, so the
        // page has no objects in memory, and the next flush of the page from HeadAddress starts mid-sector: it must keep the main log's bytes below
        // HeadAddress in that sector, or the object record is left pointing at the snapshot object-log position in the main object log.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task SnapshotRecoveryKeepsRecordsBelowMidSectorHeadAddress()
        {
            const int numSmallObjectRecords = 200;
            const int numInlineRecordsBefore = 800;
            const int numInlineRecordsAfter = 30;
            const int bigObjectKey = 1_000_000;
            const int bigObjectSize = 1 << 20;
            var logMemorySize = 32L * MinKvLogPageSize;
            var inlineValue = new byte[200];

            Prepare(logMemorySize, out var log, out var objlog, out var store, () => new TestLargeObjectValue.Serializer());
            try
            {
                long bigObjectRecordEnd;
                Guid token;
                using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    // Objects in the hybrid-log region, so the main object log holds other objects where the snapshot object log holds the big one.
                    var bContext = session.BasicContext;
                    var key = 0;
                    for (; key < numSmallObjectRecords; key++)
                        _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(100), Empty.Default);
                    for (; key < numSmallObjectRecords + numInlineRecordsBefore; key++)
                        _ = bContext.Upsert(new TestObjectKey { key = key }, inlineValue, Empty.Default);

                    // The only object record in the snapshot region, followed on its page and later pages by inline records.
                    _ = bContext.Upsert(new TestObjectKey { key = bigObjectKey }, new TestLargeObjectValue(bigObjectSize), Empty.Default);
                    bigObjectRecordEnd = store.Log.TailAddress;
                    for (; key < numSmallObjectRecords + numInlineRecordsBefore + numInlineRecordsAfter; key++)
                        _ = bContext.Upsert(new TestObjectKey { key = key }, inlineValue, Empty.Default);
                }
                ClassicAssert.Less(store.Log.FlushedUntilAddress, bigObjectRecordEnd, "the big object record must be in the snapshot region");

                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                Destroy(log, objlog, store);

                Prepare(logMemorySize, out log, out objlog, out store, () => new TestLargeObjectValue.Serializer());
                var targetSize = 8L * MinKvLogPageSize;
                store.Log.SetLogSizeTracker(new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null));
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
                ClassicAssert.AreEqual(bigObjectRecordEnd, store.Log.HeadAddress, "recovery must cut off the page just past the big object record");
                ClassicAssert.Greater(bigObjectRecordEnd % log.SectorSize, 0, "HeadAddress must be mid-sector");

                // Flush the rest of the page holding HeadAddress, if recovery's read-only shift has not, then read the big object record from the main log.
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                    TestLargeObjectOutput output = new();
                    var status = bContext.Read(new TestObjectKey { key = bigObjectKey }, ref input, ref output, Empty.Default);
                    ClassicAssert.IsTrue(status.IsPending, "the big object record must be read from disk");
                    (status, output) = bContext.GetSinglePendingResult();
                    ClassicAssert.IsTrue(status.Found);
                    ClassicAssert.AreEqual(bigObjectSize, output.valueObject.value.Length);
                    ClassicAssert.AreEqual(unchecked((byte)(bigObjectSize * 2 - 1)), output.valueObject.value[^1]);
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // Recovery that evicts a snapshot page first copies the page's objects from the snapshot object log, reading them ahead into several buffers when
        // they fill more than one. When the snapshot object log rejects the submission of a read after accepting an earlier one, the copy, and so recovery,
        // fails, but only once the accepted read completes, since the copy releases the buffers it reads into as it fails.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task SnapshotRecoveryCopyFailureWaitsForReadAhead()
        {
            const int numInlineRecordsAfter = 30;
            const int bigObjectKey = 1_000_000;
            const int bigObjectSize = 6 << 20;
            var logMemorySize = 32L * MinKvLogPageSize;
            var inlineValue = new byte[200];

            Prepare(logMemorySize, out var log, out var objlog, out var store, () => new TestLargeObjectValue.Serializer());
            var faults = new SnapshotObjectLogReadFaults();
            DeviceLogCommitCheckpointManager checkpointManager = null;
            try
            {
                Guid token;
                using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    // The big object's bytes fill more than one read buffer.
                    var bContext = session.BasicContext;
                    _ = bContext.Upsert(new TestObjectKey { key = bigObjectKey }, new TestLargeObjectValue(bigObjectSize), Empty.Default);
                    for (var key = 0; key < numInlineRecordsAfter; key++)
                        _ = bContext.Upsert(new TestObjectKey { key = key }, inlineValue, Empty.Default);
                }
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                Destroy(log, objlog, store);

                // Recover into a budget that evicts the big object's page, through a snapshot object log that holds its first read and rejects its second.
                checkpointManager = new(faults, new DefaultCheckpointNamingScheme(new DirectoryInfo(CheckpointDir).FullName));
                Prepare(logMemorySize, out log, out objlog, out store, () => new TestLargeObjectValue.Serializer(), checkpointManager);
                var targetSize = 8L * MinKvLogPageSize;
                store.Log.SetLogSizeTracker(new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null));
                var recovery = Task.Run(async () => await store.RecoverAsync(default, token).ConfigureAwait(false));

                var spinWait = new SpinWait();
                while ((faults.HeldReads is null || faults.HeldReads.PendingCount == 0) && !recovery.IsCompleted)
                    spinWait.SpinOnce();
                ClassicAssert.AreEqual(-1, Task.WaitAny([recovery], TimeSpan.FromSeconds(1)),
                    "Recovery failed while a read into the snapshot copy's buffers was in flight");
                faults.HeldReads.Release(0);

                var ex = Assert.CatchAsync(async () => await recovery.ConfigureAwait(false), "Recovery did not fail");
                Assert.That(ex, Is.InstanceOf<IOException>());
            }
            finally
            {
                Destroy(log, objlog, store);
                checkpointManager?.Dispose();
            }
        }

        /// <summary>
        /// Creates local-storage checkpoint devices, and the snapshot object log's device holds its first read until <see cref="HeldReads"/> releases
        /// it and rejects the submission of its second.
        /// </summary>
        private sealed class SnapshotObjectLogReadFaults : INamedDeviceFactoryCreator
        {
            private static readonly string SnapshotObjectLogFileName = new DefaultCheckpointNamingScheme(".").ObjectLogSnapshot(Guid.Empty).fileName;
            private readonly LocalStorageNamedDeviceFactoryCreator localStorage = new();

            /// <summary>The reads of the snapshot object log, once its device is created.</summary>
            internal volatile GatedCompletionDevice HeldReads;

            public INamedDeviceFactory Create(string baseName) => new Factory(localStorage.Create(baseName), this);

            private sealed class Factory(INamedDeviceFactory underlying, SnapshotObjectLogReadFaults owner) : INamedDeviceFactory
            {
                public IDevice Get(FileDescriptor fileInfo)
                {
                    var device = underlying.Get(fileInfo);
                    if (fileInfo.fileName != SnapshotObjectLogFileName)
                        return device;
                    owner.HeldReads = new GatedCompletionDevice(device) { Gate = true };
                    return new ThrowOnNthReadDevice(owner.HeldReads) { ThrowReadsAfter = 1 };
                }

                public Stream OpenRead(FileDescriptor fileInfo) => underlying.OpenRead(fileInfo);

                public bool IsFileNotFound(Exception exception) => underlying.IsFileNotFound(exception);

                public void Delete(FileDescriptor fileInfo) => underlying.Delete(fileInfo);

                public IEnumerable<FileDescriptor> ListContents(string path) => underlying.ListContents(path);

                public uint GetSectorSize(FileDescriptor fileInfo) => underlying.GetSectorSize(fileInfo);
            }
        }

        private static string CheckpointDir => Path.Combine(MethodTestDir, "check-points");

        private static void Prepare(long logMemorySize, out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store,
            Func<IObjectSerializer<IHeapObject>> valueSerializerCreator = null, ICheckpointManager checkpointManager = null)
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "snapevict.log"));
            objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "snapevict.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 22,
                LogDevice = log,
                ObjectLogDevice = objlog,
                SegmentSize = 1L << 20,
                LogMemorySize = logMemorySize,
                PageSize = MinKvLogPageSize,
                CheckpointDir = checkpointManager is null ? CheckpointDir : null,
                CheckpointManager = checkpointManager
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), valueSerializerCreator ?? (() => new TestObjectValue.Serializer()))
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