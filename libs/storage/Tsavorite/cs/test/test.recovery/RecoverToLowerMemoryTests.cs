// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LargeObjAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using LargeObjStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;
    using ObjAllocator = ObjectAllocator<StoreFunctions<LongKeyComparer, DefaultRecordTriggers>>;
    using ObjStoreFunctions = StoreFunctions<LongKeyComparer, DefaultRecordTriggers>;

    /// <summary>
    /// Recovers an <see cref="ObjectAllocator{TStoreFunctions}"/> store's Snapshot checkpoint into a smaller memory budget
    /// than was checkpointed, with a <see cref="LogSizeTracker{TStoreFunctions, TAllocator}"/> attached so recovery must
    /// evict snapshot pages to honor the budget. Garnet always uses the ObjectAllocator (even for string values), so this
    /// exercises the same allocator as the Garnet server. Every record — whether it stayed resident or was evicted to disk —
    /// must read back correctly. Regression for issue #1950 (a snapshot page lost during eviction-while-recovering).
    /// <see cref="RecoverWithMidPageHeadCountsOnlyResidentObjects"/> also covers FoldOver checkpoints, checking that the tracker counts only the objects
    /// that recovery leaves resident.
    /// </summary>
    [TestFixture]
    public class RecoverToLowerMemoryTests : TestBase
    {
        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        const int NumRecords = 2000;                 // spans enough pages that recovery reads in multiple batches and must evict

        // store1 budget; larger than the recovery budget => a still-mutable snapshot region at checkpoint whose page count
        // exceeds the recovery buffer, so recovery must evict snapshot pages (which is what surfaces #1950).
        const long InitialMemorySize = 63 * 1024;

        // The evict-while-recovering interleaving (and the optional concurrent resizer) is timing-sensitive, so repeat a few
        // times to reliably catch a regression.
        const int RepeatCount = 3;

        sealed class MyFunctions : SimpleLongSimpleFunctions { }

        static TsavoriteKV<ObjStoreFunctions, ObjAllocator> CreateStore(IDevice log, IDevice objlog, string checkpointDir, long memorySize)
            => new(new()
            {
                IndexSize = 1L << 20,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = 1,
                PageSize = MinKvLogPageSize,
                LogMemorySize = memorySize,
                SegmentSize = 1L << 20,
                CheckpointDir = checkpointDir,
            }, StoreFunctions.Create(LongKeyComparer.Instance, () => new TestObjectValue.Serializer(), DefaultRecordTriggers.Instance),
               (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        // recoveryMemorySize 18k => power-of-two BufferSize; 23k => non-power-of-two (MaxAllocatedPageCount 5, BufferSize 8)
        // so the read batch exceeds the resident set. startResizerDuringReads also runs the background resizer concurrently
        // with the post-recovery reads.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverSnapshotToLowerMemoryInlineOnly(
            [Values(18 * 1024, 23 * 1024)] long recoveryMemorySize,
            [Values(false, true)] bool startResizerDuringReads)
        {
            var keyArray = new byte[sizeof(long)];

            for (var iter = 0; iter < RepeatCount; iter++)
            {
                var dir = Path.Combine(MethodTestDir, $"it{iter}");
                _ = Directory.CreateDirectory(dir);
                var checkpointDir = Path.Combine(dir, "checkpoints");
                IDevice log = Devices.CreateLogDevice(Path.Combine(dir, "hlog.log"), deleteOnClose: false);
                IDevice objlog = Devices.CreateLogDevice(Path.Combine(dir, "hlog.obj.log"), deleteOnClose: false);
                try
                {
                    // Write all records (inline values) and take a Snapshot checkpoint. store1's own eviction (under
                    // InitialMemorySize) flushes most pages to the main log, leaving a still-mutable snapshot region.
                    Guid token;
                    using (var store1 = CreateStore(log, objlog, checkpointDir, InitialMemorySize))
                    {
                        using (var session = store1.NewSession<TestSpanByteKey, long, long, Empty, MyFunctions>(new MyFunctions()))
                        {
                            var bContext = session.BasicContext;
                            for (long key = 0; key < NumRecords; key++)
                            {
                                var keySpan = new Span<byte>(keyArray);
                                keySpan.AsRef<long>() = key;
                                _ = bContext.Upsert(TestSpanByteKey.FromArray(keyArray), keySpan);
                            }
                        }
                        var (success, checkpointToken) = await store1.TakeFullCheckpointAsync(CheckpointType.Snapshot).ConfigureAwait(false);
                        ClassicAssert.IsTrue(success);
                        token = checkpointToken;
                    }

                    // Recover into a smaller budget with a size tracker attached, so recovery evicts snapshot pages to fit.
                    var store2 = CreateStore(log, objlog, checkpointDir, recoveryMemorySize);
                    var tracker = new LogSizeTracker<ObjStoreFunctions, ObjAllocator>(store2.Log, recoveryMemorySize, recoveryMemorySize / 8, recoveryMemorySize / 16, logger: null);
                    store2.Log.SetLogSizeTracker(tracker);
                    _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);

                    try
                    {
                        if (startResizerDuringReads)
                            tracker.Start(CancellationToken.None);

                        using (var session = store2.NewSession<TestSpanByteKey, long, long, Empty, MyFunctions>(new MyFunctions()))
                        {
                            var bContext = session.BasicContext;
                            for (long key = 0; key < NumRecords; key++)
                            {
                                var keySpan = new Span<byte>(keyArray);
                                keySpan.AsRef<long>() = key;
                                long output = -1;
                                var status = bContext.Read(TestSpanByteKey.FromArray(keyArray), ref output);
                                if (status.IsPending)
                                {
                                    Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                                    (status, output) = GetSinglePendingResult(completedOutputs);
                                }
                                ClassicAssert.IsTrue(status.Found, $"iter {iter}: key {key} not found (recoveryMemorySize {recoveryMemorySize}, startResizer {startResizerDuringReads})");
                                ClassicAssert.AreEqual(key, output, $"iter {iter}: key {key} wrong value {output}");
                            }
                        }
                    }
                    finally
                    {
                        if (startResizerDuringReads)
                            tracker.Stop(wait: true);
                        store2.Dispose();
                    }
                }
                finally
                {
                    log.Dispose();
                    objlog.Dispose();
                    try { Directory.Delete(dir, recursive: true); } catch { }
                }
            }
        }

        /// <summary>
        /// Recovery replays the index from below the checkpoint's HeadAddress (here from BeginAddress, as there is no index checkpoint), so it reads
        /// pages it does not keep, and must evict them: nothing frees a page below HeadAddress afterward, so the tail would reuse its slot without
        /// clearing it. A memory size below BufferSize - 1 pages puts HeadAddress inside the last read batch, which leaves such pages resident.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoveryLeavesNoPageAllocatedBelowHeadAddress([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType,
            [Values(5, 6)] int memoryPages)
        {
            const int numRecords = 2000;
            var keyArray = new byte[sizeof(long)];
            var checkpointDir = Path.Combine(MethodTestDir, "checkpoints");
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.obj.log"), deleteOnClose: false);
            var memorySize = MinKvLogPageSize * memoryPages;

            Guid token;
            using (var store1 = CreateStore(log, objlog, checkpointDir, memorySize))
            {
                using (var session = store1.NewSession<TestSpanByteKey, long, long, Empty, MyFunctions>(new MyFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (long key = 0; key < numRecords; key++)
                    {
                        var keySpan = new Span<byte>(keyArray);
                        keySpan.AsRef<long>() = key;
                        _ = bContext.Upsert(TestSpanByteKey.FromArray(keyArray), keySpan);
                    }
                }
                var (success, checkpointToken) = await store1.TakeHybridLogCheckpointAsync(checkpointType).ConfigureAwait(false);
                ClassicAssert.IsTrue(success);
                token = checkpointToken;
            }

            using var store2 = CreateStore(log, objlog, checkpointDir, memorySize);
            _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);
            var allocator = store2.hlogBase;
            var headPage = allocator.GetPage(allocator.HeadAddress);
            var tailPage = allocator.GetPage(allocator.GetTailAddress());
            Assert.That(headPage, Is.GreaterThan(allocator.GetPage(allocator.BeginAddress)), "Recovery must read pages below HeadAddress");

            // Without a size tracker an evicted page keeps its memory, cleared, so check content rather than allocation. Every allocated slot that holds
            // no recovered data (the next page, allocated ahead, or a page evicted below HeadAddress) must be clear past its header, or the tail
            // will later build a page over the old page's bytes.
            var dataSlots = Enumerable.Range(headPage, tailPage + 1 - headPage).Select(page => allocator.GetPageIndexForPage(page)).ToHashSet();
            var pageSize = (int)allocator.GetPageSize();
            var bytes = new byte[pageSize - allocator.pageHeaderSize];
            var uncleared = Enumerable.Range(0, allocator.BufferSize).Where(slot =>
            {
                if (!allocator.IsAllocated(slot) || dataSlots.Contains(slot))
                    return false;
                Marshal.Copy(new IntPtr(allocator.GetPhysicalAddress(allocator.GetLogicalAddressOfStartOfPage(slot)) + allocator.pageHeaderSize), bytes, 0, bytes.Length);
                return bytes.AsSpan().IndexOfAnyExcept((byte)0) >= 0;
            }).ToList();
            Assert.That(uncleared, Is.Empty, $"Slots holding no recovered data (HeadAddress is on page {headPage}) still hold an old page's bytes");
        }

        /// <summary>
        /// A recovery after <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.Reset"/> must restore the index from the index checkpoint, as the first
        /// recovery does. Reset empties the index; a recovery that took it as already recovered would ignore the index checkpoint and replay the whole log
        /// from BeginAddress, reading every page below HeadAddress.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoveryAfterResetRestoresIndexCheckpoint([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            const int numRecords = 2000;
            var keyArray = new byte[sizeof(long)];
            var checkpointDir = Path.Combine(MethodTestDir, "checkpoints");
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.log"), deleteOnClose: false);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.obj.log"), deleteOnClose: false);
            var memorySize = MinKvLogPageSize * 5;

            Guid token;
            using (var store1 = CreateStore(log, objlog, checkpointDir, memorySize))
            {
                using (var session = store1.NewSession<TestSpanByteKey, long, long, Empty, MyFunctions>(new MyFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (long key = 0; key < numRecords; key++)
                    {
                        var keySpan = new Span<byte>(keyArray);
                        keySpan.AsRef<long>() = key;
                        _ = bContext.Upsert(TestSpanByteKey.FromArray(keyArray), keySpan);
                    }
                }
                var (success, checkpointToken) = await store1.TakeFullCheckpointAsync(checkpointType).ConfigureAwait(false);
                ClassicAssert.IsTrue(success);
                token = checkpointToken;
            }

            // The wrapper counts the main-log reads; disposing log disposes the device it wraps.
            var countingLog = new ThrowOnNthReadDevice(log);
            using var store2 = CreateStore(countingLog, objlog, checkpointDir, memorySize);
            _ = await store2.RecoverAsync(token).ConfigureAwait(false);
            var firstRecoveryReads = countingLog.ForwardedReadCount;

            store2.Reset();
            _ = await store2.RecoverAsync(token).ConfigureAwait(false);
            var secondRecoveryReads = countingLog.ForwardedReadCount - firstRecoveryReads;
            Assert.That(secondRecoveryReads, Is.EqualTo(firstRecoveryReads), "The recovery after Reset must read only what the first recovery read");

            using var readSession = store2.NewSession<TestSpanByteKey, long, long, Empty, MyFunctions>(new MyFunctions());
            var readContext = readSession.BasicContext;
            for (long key = 0; key < numRecords; key++)
            {
                var keySpan = new Span<byte>(keyArray);
                keySpan.AsRef<long>() = key;
                long output = -1;
                var status = readContext.Read(TestSpanByteKey.FromArray(keyArray), ref output);
                if (status.IsPending)
                {
                    Assert.That(readContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }
                ClassicAssert.IsTrue(status.Found, $"key {key} not found");
                ClassicAssert.AreEqual(key, output, $"key {key} wrong value {output}");
            }
        }

        static TsavoriteKV<LargeObjStoreFunctions, LargeObjAllocator> CreateObjectStore(IDevice log, IDevice objlog, string checkpointDir, long memorySize,
                bool heapSizedValues = false)
            => new(new()
            {
                IndexSize = 1L << 20,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = 0.9,               // exercise the logMutableFraction read-only region (and its recovery flush)
                PageSize = MinKvLogPageSize,
                LogMemorySize = memorySize,
                SegmentSize = 1L << 20,
                CheckpointDir = checkpointDir,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(),
                    () => heapSizedValues ? new HeapSizedObjectValue.Serializer() : new TestLargeObjectValue.Serializer(), DefaultRecordTriggers.Instance),
               (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        /// <summary>
        /// A <see cref="TestLargeObjectValue"/> whose heap size is its payload length, so a <see cref="LogSizeTracker{TStoreFunctions, TAllocator}"/> counts it.
        /// </summary>
        sealed class HeapSizedObjectValue : TestLargeObjectValue
        {
            public HeapSizedObjectValue(byte[] payload)
            {
                value = payload;
                HeapMemorySize = payload.Length;
            }

            public new sealed class Serializer : BinaryObjectSerializer<IHeapObject>
            {
                public override void Deserialize(out IHeapObject obj) => obj = new HeapSizedObjectValue(reader.ReadBytes(reader.ReadInt32()));

                public override void Serialize(IHeapObject obj)
                {
                    var payload = ((TestLargeObjectValue)obj).value;
                    writer.Write(payload.Length);
                    writer.Write(payload);
                }
            }
        }

        /// <summary>
        /// Companion to <see cref="RecoverSnapshotToLowerMemoryInlineOnly"/> that exercises the object path: records hold several-KB heap objects, so
        /// recovery eviction is driven by the object heap (not just page count) — the deferred object-load pass must flush-and-evict snapshot object pages
        /// (copying their objects into the main object-log) and deserialize the resident ones. Every object, resident or evicted-to-disk, must read back.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverSnapshotToLowerMemoryWithObjects(
            [Values(64 * 1024, 128 * 1024)] long recoveryMemorySize)
        {
            const int objSize = 2000;                // several-KB heap objects
            const int numObjRecords = 1000;

            var dir = MethodTestDir;
            var checkpointDir = Path.Combine(dir, "checkpoints");
            IDevice log = Devices.CreateLogDevice(Path.Combine(dir, "hlog.log"), deleteOnClose: false);
            IDevice objlog = Devices.CreateLogDevice(Path.Combine(dir, "hlog.obj.log"), deleteOnClose: false);
            try
            {
                Guid token;
                using (var store1 = CreateObjectStore(log, objlog, checkpointDir, 128 * 1024))
                {
                    using (var session = store1.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                    {
                        var bContext = session.BasicContext;
                        for (var key = 0; key < numObjRecords; key++)
                        {
                            var value = new TestLargeObjectValue(objSize);
                            value.value[0] = (byte)key;             // make each object's payload identifiable by key
                            value.value[1] = (byte)(key >> 8);
                            _ = bContext.Upsert(new TestObjectKey { key = key }, value);
                        }
                    }
                    var (success, checkpointToken) = await store1.TakeFullCheckpointAsync(CheckpointType.Snapshot).ConfigureAwait(false);
                    ClassicAssert.IsTrue(success);
                    token = checkpointToken;
                }

                // Recover into a smaller budget so the large object heap forces heavy (heap-driven) eviction during recovery.
                var store2 = CreateObjectStore(log, objlog, checkpointDir, recoveryMemorySize);
                var tracker = new LogSizeTracker<LargeObjStoreFunctions, LargeObjAllocator>(store2.Log, recoveryMemorySize, recoveryMemorySize / 8, recoveryMemorySize / 16, logger: null);
                store2.Log.SetLogSizeTracker(tracker);
                _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);

                try
                {
                    using (var session = store2.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                    {
                        var bContext = session.BasicContext;
                        for (var key = 0; key < numObjRecords; key++)
                        {
                            TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                            TestLargeObjectOutput output = new();
                            var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                            if (status.IsPending)
                            {
                                Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                                (status, output) = GetSinglePendingResult(completedOutputs);
                            }
                            ClassicAssert.IsTrue(status.Found, $"key {key} not found (recoveryMemorySize {recoveryMemorySize})");
                            ClassicAssert.AreEqual(objSize, output.valueObject.value.Length, $"key {key} wrong object size");
                            ClassicAssert.AreEqual((byte)key, output.valueObject.value[0], $"key {key} wrong object payload[0]");
                            ClassicAssert.AreEqual((byte)(key >> 8), output.valueObject.value[1], $"key {key} wrong object payload[1]");
                        }
                    }
                }
                finally
                {
                    store2.Dispose();
                }
            }
            finally
            {
                log.Dispose();
                objlog.Dispose();
            }
        }

        static TsavoriteKV<LargeObjStoreFunctions, LargeObjAllocator> CreateOverflowStore(IDevice log, IDevice objlog, string checkpointDir, long memorySize)
            => new(new()
            {
                IndexSize = 1L << 20,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = 0.9,
                PageSize = MinKvLogPageSize,
                LogMemorySize = memorySize,
                SegmentSize = 1L << 30,              // large object-log segment so a 16 MB+ overflow value is not split across segments
                MaxInlineValueSize = 0,              // store raw byte[] values as overflow (not objects)
                CheckpointDir = checkpointDir,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestObjectValue.Serializer(), DefaultRecordTriggers.Instance),
               (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        /// <summary>
        /// Snapshot-recovers records whose overflow VALUE spans several 4 MB chunks, so each has a directory and its value hint sizes only
        /// the top directory record, not the value. The snapshot-region recovery copy therefore cannot size such a record by its hint; it
        /// follows the record's directory to copy every chunk to the main object log. A trailing small (exact-size, at most 511 B) overflow
        /// record follows them on the page. Recovery uses a small heap budget so the object page is evicted and thus flushed through the
        /// snapshot-copy path. Every value must read back byte-for-byte.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverSnapshotHeaderedOverflowValue()
        {
            const int headeredLen = (16 * 1024 * 1024) + 5000;   // spans several 4 MB chunks -> a directory record
            const int numHeadered = 3;                           // records 0..2 have multi-chunk values; record 3 has a small trailing overflow value
            const int smallLen = 100;                            // <= kOutOfLineExactSizeCutoff (511) -> headerless and exactly sized by its hint

            static byte[] MakeValue(int key, int len) { var v = new byte[len]; new Span<byte>(v).Fill((byte)(0x30 + key)); return v; }

            var dir = MethodTestDir;
            var checkpointDir = Path.Combine(dir, "checkpoints");
            IDevice log = Devices.CreateLogDevice(Path.Combine(dir, "hlog.log"), deleteOnClose: false);
            IDevice objlog = Devices.CreateLogDevice(Path.Combine(dir, "hlog.obj.log"), deleteOnClose: false);
            try
            {
                Guid token;
                using (var store1 = CreateOverflowStore(log, objlog, checkpointDir, 1L << 20))
                {
                    using (var session = store1.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                    {
                        var bContext = session.BasicContext;
                        for (var key = 0; key < numHeadered; key++)
                            _ = bContext.Upsert(new TestObjectKey { key = key }, MakeValue(key, headeredLen).AsSpan(), Empty.Default);
                        _ = bContext.Upsert(new TestObjectKey { key = numHeadered }, MakeValue(numHeadered, smallLen).AsSpan(), Empty.Default);
                    }
                    var (success, checkpointToken) = await store1.TakeFullCheckpointAsync(CheckpointType.Snapshot).ConfigureAwait(false);
                    ClassicAssert.IsTrue(success);
                    token = checkpointToken;
                }

                // Recover into a small heap budget so the object page is evicted during recovery and thus flushed via the snapshot-copy path.
                var store2 = CreateOverflowStore(log, objlog, checkpointDir, 1L << 20);
                var budget = 4L << 20;
                var tracker = new LogSizeTracker<LargeObjStoreFunctions, LargeObjAllocator>(store2.Log, budget, budget / 8, budget / 16, logger: null);
                store2.Log.SetLogSizeTracker(tracker);
                _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);
                try
                {
                    using var session = store2.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
                    var bContext = session.BasicContext;
                    for (var key = 0; key <= numHeadered; key++)
                    {
                        var expectedLen = key < numHeadered ? headeredLen : smallLen;
                        TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Overflow, expectedSpanLength = expectedLen };
                        TestLargeObjectOutput output = new();
                        var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output, Empty.Default);
                        if (status.IsPending)
                        {
                            ClassicAssert.IsTrue(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true));
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }
                        ClassicAssert.IsTrue(status.Found, $"key {key} not found");
                        ClassicAssert.AreEqual(expectedLen, output.valueArray.Length, $"key {key} wrong length");
                        var badIndex = new ReadOnlySpan<byte>(output.valueArray).IndexOfAnyExcept((byte)(0x30 + key));
                        ClassicAssert.AreEqual(-1, badIndex, $"key {key} unexpected byte at index {badIndex}");
                    }
                }
                finally
                {
                    store2.Dispose();
                }
            }
            finally
            {
                log.Dispose();
                objlog.Dispose();
            }
        }

        /// <summary>
        /// FoldOver-recovers multiple records whose overflow VALUE is length-prefixed (&gt; 511 bytes). Recovery reads each record's value
        /// from the main object log at its stamped position, sizing the first read from the record's page-count hint, which must cover the
        /// prefix as well as the data. Every value must read back byte-for-byte, which fails if any record's position or extent is wrong.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverFoldOverHeaderedOverflowValue([Values(2000, 200000)] int headeredLen)
        {
            const int numRecords = 4;   // multiple length-prefixed records, so an error in any one record's position or extent is detected

            static byte[] MakeValue(int key, int len) { var v = new byte[len]; new Span<byte>(v).Fill((byte)(0x41 + key)); return v; }

            var dir = MethodTestDir;
            var checkpointDir = Path.Combine(dir, "checkpoints");
            IDevice log = Devices.CreateLogDevice(Path.Combine(dir, "hlog.log"), deleteOnClose: false);
            IDevice objlog = Devices.CreateLogDevice(Path.Combine(dir, "hlog.obj.log"), deleteOnClose: false);
            try
            {
                Guid token;
                using (var store1 = CreateOverflowStore(log, objlog, checkpointDir, 1L << 26))
                {
                    using (var session = store1.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                    {
                        var bContext = session.BasicContext;
                        for (var key = 0; key < numRecords; key++)
                            _ = bContext.Upsert(new TestObjectKey { key = key }, MakeValue(key, headeredLen).AsSpan(), Empty.Default);
                    }
                    var (success, checkpointToken) = await store1.TakeFullCheckpointAsync(CheckpointType.FoldOver).ConfigureAwait(false);
                    ClassicAssert.IsTrue(success);
                    token = checkpointToken;
                }

                var store2 = CreateOverflowStore(log, objlog, checkpointDir, 1L << 26);
                _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);
                try
                {
                    using var session = store2.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
                    var bContext = session.BasicContext;
                    for (var key = 0; key < numRecords; key++)
                    {
                        TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Overflow, expectedSpanLength = headeredLen };
                        TestLargeObjectOutput output = new();
                        var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output, Empty.Default);
                        if (status.IsPending)
                        {
                            ClassicAssert.IsTrue(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true));
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }
                        ClassicAssert.IsTrue(status.Found, $"key {key} not found");
                        ClassicAssert.AreEqual(headeredLen, output.valueArray.Length, $"key {key} wrong length");
                        var badIndex = new ReadOnlySpan<byte>(output.valueArray).IndexOfAnyExcept((byte)(0x41 + key));
                        ClassicAssert.AreEqual(-1, badIndex, $"key {key} unexpected byte at index {badIndex}");
                    }
                }
                finally
                {
                    store2.Dispose();
                }
            }
            finally
            {
                log.Dispose();
                objlog.Dispose();
            }
        }

        /// <summary>
        /// Recovers an object store whose final HeadAddress falls mid-page, so the head page holds records below HeadAddress whose objects stay on disk.
        /// HeadAddress lands mid-page either because the recovery budget holds only part of the object heap, so recovery cuts the head page off where the
        /// budget runs out, or because the checkpoint's own HeadAddress is mid-page: a FlushAndEvict partway through the writes, recovered with ample budget.
        /// For a Snapshot checkpoint, the writes after FlushAndEvict move the read-only address, and so flushedLogicalAddress, to the next page boundary,
        /// so recovery reads the head page from the main log. Recovery must load, and count in the tracker's heap size, only the objects of records from
        /// HeadAddress up, so evicting the whole log afterwards must bring the tracked heap size back to zero.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverWithMidPageHeadCountsOnlyResidentObjects(
            [Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType,
            [Values] bool midPageCheckpointHead)
        {
            const int objSize = 2000;
            const int numObjRecords = 1000;

            var checkpointDir = Path.Combine(MethodTestDir, "checkpoints");
            IDevice log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.log"), deleteOnClose: false);
            IDevice objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "hlog.obj.log"), deleteOnClose: false);
            try
            {
                Guid token;
                using (var store1 = CreateObjectStore(log, objlog, checkpointDir, 128 * 1024, heapSizedValues: true))
                {
                    using (var session = store1.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                    {
                        var bContext = session.BasicContext;
                        for (var key = 0; key < numObjRecords; key++)
                        {
                            if (midPageCheckpointHead && key == numObjRecords / 2)
                                store1.Log.FlushAndEvict(wait: true);

                            var payload = new byte[objSize];
                            payload[0] = (byte)key;             // make each object's payload identifiable by key
                            payload[1] = (byte)(key >> 8);
                            _ = bContext.Upsert(new TestObjectKey { key = key }, new HeapSizedObjectValue(payload));
                        }
                    }
                    ClassicAssert.IsTrue(store1.TryInitiateHybridLogCheckpoint(out token, checkpointType));
                    await store1.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                }

                // A 64 KB budget holds only part of the 2 MB object heap, so recovery cuts the head page off mid-page. With a mid-page checkpoint
                // HeadAddress, a 4 MB budget holds every resident object, so HeadAddress stays where the checkpoint had it.
                var recoveryMemorySize = midPageCheckpointHead ? 4L << 20 : 64L << 10;
                using var store2 = CreateObjectStore(log, objlog, checkpointDir, recoveryMemorySize, heapSizedValues: true);
                var tracker = new LogSizeTracker<LargeObjStoreFunctions, LargeObjAllocator>(store2.Log, recoveryMemorySize, recoveryMemorySize / 8, recoveryMemorySize / 16, logger: null);
                store2.Log.SetLogSizeTracker(tracker);
                _ = await store2.RecoverAsync(default, token).ConfigureAwait(false);
                ClassicAssert.Greater(store2.Log.HeadAddress % MinKvLogPageSize, PageHeader.Size, "HeadAddress must be past the first record on its page");
                ClassicAssert.Greater(tracker.LogHeapSizeBytes, 0, "recovery must load the resident objects");

                using (var session = store2.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var key = 0; key < numObjRecords; key++)
                    {
                        TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
                        TestLargeObjectOutput output = new();
                        var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                        if (status.IsPending)
                        {
                            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                            (status, output) = GetSinglePendingResult(completedOutputs);
                        }
                        ClassicAssert.IsTrue(status.Found, $"key {key} not found");
                        ClassicAssert.AreEqual(objSize, output.valueObject.value.Length, $"key {key} wrong object size");
                        ClassicAssert.AreEqual((byte)key, output.valueObject.value[0], $"key {key} wrong object payload[0]");
                        ClassicAssert.AreEqual((byte)(key >> 8), output.valueObject.value[1], $"key {key} wrong object payload[1]");
                    }
                }

                store2.Log.FlushAndEvict(wait: true);
                ClassicAssert.AreEqual(0, tracker.LogHeapSizeBytes, "evicting the whole log must release every object counted in the heap size");
            }
            finally
            {
                log.Dispose();
                objlog.Dispose();
            }
        }
    }
}