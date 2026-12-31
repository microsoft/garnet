// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using FailedFlushAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, FailedFlushTests.RecordingTriggers>>;
    using FailedFlushObjectAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, FailedFlushTests.RecordingTriggers>>;
    using FailedFlushObjectStoreFunctions = StoreFunctions<TestObjectKey.Comparer, FailedFlushTests.RecordingTriggers>;
    using FailedFlushStoreFunctions = StoreFunctions<LongKeyComparer, FailedFlushTests.RecordingTriggers>;

    /// <summary>
    /// A failed write of a main-log page range stops FlushedUntilAddress at the start of the range for good, since nothing retries the write.
    /// Every wait for the log to flush past that address, and every append that needs memory that only eviction past it would free, must then
    /// throw <see cref="TsavoriteFlushFailedException"/> rather than wait forever, and the application is told of each failed write through
    /// <see cref="IRecordTriggers.OnFlushFailed"/>.
    /// </summary>
    [TestFixture]
    internal class FailedFlushTests : TestBase
    {
        const int PageSize = MinKvLogPageSize;

        /// <summary>How long an operation may run before the test concludes that it waits for the failed flush forever.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a test waits before concluding that an operation does not complete while a flush is held.</summary>
        static readonly TimeSpan HoldTime = TimeSpan.FromSeconds(1);

        CallbackExceptionDevice device;

        /// <summary>The device under <see cref="device"/>, which holds the writes it captures while its gate is set.</summary>
        GatedCompletionDevice gate;
        TsavoriteKV<FailedFlushStoreFunctions, FailedFlushAllocator> store;
        LogSizeTracker<FailedFlushStoreFunctions, FailedFlushAllocator> tracker;

        /// <summary>The failed writes the store has reported through <see cref="IRecordTriggers.OnFlushFailed"/>.</summary>
        ConcurrentQueue<TsavoriteFlushFailedException> failures;

        /// <summary>For each report through <see cref="IRecordTriggers.OnFlushFailed"/>, whether an operation could already fail because of a
        /// failed write when the report was made.</summary>
        ConcurrentQueue<bool> failureVisibleAtReport;

        /// <summary>The next key <see cref="UpsertUntil"/> writes; the keys below it have been written.</summary>
        long nextKey;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            failures = new();
            failureVisibleAtReport = new();
            nextKey = 0;
        }

        [TearDown]
        public void TearDown()
        {
            tracker?.Stop(wait: true);
            tracker = null;
            store?.Dispose();
            store = null;
            device?.Dispose();
            device = null;
            gate = null;
            DeleteDirectory(MethodTestDir);
            OnTearDown();
        }

        /// <summary>
        /// A wait for the log to flush past a failed range throws, and so does an eviction, which waits for the flush, after evicting what
        /// was flushed. Each failed write is reported once, a wait below the failed range succeeds, and every record stays readable.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void WaitsPastAFailedFlushThrow()
        {
            CreateStore(memoryPages: 16);
            UpsertUntil(2L * PageSize);
            store.Log.Flush(wait: true);
            var flushedUntilAddress = store.Log.FlushedUntilAddress;

            device.FailWrites = true;
            UpsertUntil(store.Log.TailAddress + 2L * PageSize);
            var tailAddress = store.Log.TailAddress;

            var exception = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");
            Assert.That(exception.FromAddress, Is.EqualTo(flushedUntilAddress));
            Assert.That(exception.ErrorCode, Is.EqualTo(uint.MaxValue));
            Assert.That(exception.InnerException, Is.SameAs(device.Injected));
            Assert.That(store.Log.FlushedUntilAddress, Is.EqualTo(flushedUntilAddress));

            // The failed writes cover the flushed range, each reported once
            var reported = failures.OrderBy(failure => failure.FromAddress).ToArray();
            Assert.That(reported, Is.Not.Empty);
            Assert.That(reported[0].FromAddress, Is.EqualTo(flushedUntilAddress));
            for (var i = 1; i < reported.Length; i++)
                Assert.That(reported[i].FromAddress, Is.EqualTo(reported[i - 1].UntilAddress), $"failed write {i} must follow the one before it");
            Assert.That(reported[^1].UntilAddress, Is.EqualTo(tailAddress));
            Assert.That(reported.Select(failure => failure.InnerException), Has.All.SameAs(device.Injected));

            _ = ExpectFlushFailure(() => store.Log.FlushAndEvict(wait: true), "FlushAndEvict");
            Assert.That(store.Log.HeadAddress, Is.EqualTo(flushedUntilAddress), "the eviction must still evict what was flushed");

            store.Log.ShiftReadOnlyAddress(flushedUntilAddress, wait: true);

            Assert.That(failures, Has.Count.EqualTo(reported.Length), "a failed write must be reported only once");
            VerifyKeys(nextKey);
        }

        /// <summary>
        /// The store reports a failed write through <see cref="IRecordTriggers.OnFlushFailed"/> before any operation can fail because of it, so
        /// an application that ends the process there does so before a caller sees the failure.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AFailedWriteIsReportedBeforeAnOperationCanFail()
        {
            CreateStore(memoryPages: 16);
            UpsertUntil(store.Log.TailAddress + PageSize / 2);

            // A single write of part of a page fails, so a failure that an operation could see when it is reported can only be this one
            device.FailWrites = true;
            _ = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");

            Assert.That(failures, Has.Count.EqualTo(1));
            Assert.That(failureVisibleAtReport, Has.Count.EqualTo(1).And.All.False, "OnFlushFailed must run before an operation can fail because of the failed write");
        }

        /// <summary>
        /// A write that fails once the store's disposal has begun, such as one that disposing the device aborts, is not reported through
        /// <see cref="IRecordTriggers.OnFlushFailed"/>, so that an application that ends its process on a report does not turn a shutdown into
        /// a crash.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AWriteThatFailsDuringDisposalIsNotReported()
        {
            CreateStore(memoryPages: 16);
            UpsertUntil(store.Log.TailAddress + PageSize / 2);

            gate.Gate = true;
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);
            gate.WaitForPending(1, Timeout);

            // The release runs the write's callback on this thread, with the store still referenced, so a report would be recorded
            store.Dispose();
            gate.Release(0, errorCode: uint.MaxValue);
            store = null;

            Assert.That(failures, Is.Empty, "a write that failed after the store's disposal began must not be reported");
        }

        /// <summary>
        /// ShiftBeginAddress waits for the log to flush up to the new BeginAddress, so past a range whose write failed it throws, after moving
        /// BeginAddress. (Records not yet flushed when BeginAddress passes them are never written, so they cannot fail.)
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ShiftBeginAddressPastAFailedFlushThrows()
        {
            CreateStore(memoryPages: 16);
            device.FailWrites = true;
            UpsertUntil(2L * PageSize);
            var tailAddress = store.Log.TailAddress;
            var flushFailure = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");

            var exception = ExpectFlushFailure(() => store.Log.ShiftBeginAddress(tailAddress), "ShiftBeginAddress");
            Assert.That(exception.FromAddress, Is.EqualTo(flushFailure.FromAddress));
            Assert.That(store.Log.BeginAddress, Is.EqualTo(tailAddress), "BeginAddress moves before the wait for the flush");
        }

        /// <summary>
        /// An append that needs memory that only eviction past a failed flush would free throws. With 8 pages of memory, the page buffer holds
        /// the next page only if it is evicted; with 5 it also holds it, but MaxAllocatedPageCount does not. The appends before it succeed,
        /// a later append throws at once, and every record stays readable.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AppendsThatNeedEvictionPastAFailedFlushThrow([Values(8, 5)] int memoryPages)
        {
            CreateStore(memoryPages);
            device.FailWrites = true;

            var exception = ExpectFlushFailure(() => UpsertUntil(4L * memoryPages * PageSize), "Upsert");
            Assert.That(exception.FromAddress, Is.EqualTo(store.Log.FlushedUntilAddress));
            Assert.That(nextKey, Is.GreaterThan(0));

            var keysBeforeFailure = nextKey;
            _ = ExpectFlushFailure(() => UpsertUntil(store.Log.TailAddress + PageSize), "a later Upsert");
            Assert.That(nextKey, Is.EqualTo(keysBeforeFailure));

            VerifyKeys(nextKey);
        }

        /// <summary>
        /// A read that copies its record to the tail needs memory for the copy. Past a failed flush that keeps the log from freeing memory, the
        /// copy is skipped and the read still returns its record, since the copy only keeps the record hot; an append still throws. The read
        /// copies a record that it finds either in the immutable region of the log in memory or, as a pending read, on the device.
        /// </summary>
        /// <param name="fromDevice">Whether the reads that copy their records read them from the device, rather than from memory.</param>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ReadsThatCopyToTheTailReturnTheirRecordPastAFailedFlush([Values] bool fromDevice)
        {
            const int memoryPages = 8;
            CreateStore(memoryPages, readCopyOptions: new(fromDevice ? ReadCopyFrom.Device : ReadCopyFrom.AllImmutable, ReadCopyTo.MainLog));
            var evictedUntilAddress = 0L;
            if (fromDevice)
            {
                UpsertUntil(2L * PageSize);
                store.Log.FlushAndEvict(wait: true);
                evictedUntilAddress = store.Log.TailAddress;
            }

            device.FailWrites = true;
            _ = ExpectFlushFailure(() => UpsertUntil(4L * memoryPages * PageSize), "Upsert");
            var tailAddress = store.Log.TailAddress;
            if (fromDevice)
                Assert.That(store.Log.HeadAddress, Is.GreaterThanOrEqualTo(evictedUntilAddress), "the first records must be read from the device");
            else
                Assert.That(store.Log.ReadOnlyAddress, Is.GreaterThan(store.Log.HeadAddress), "some records must be immutable, so that reading them copies them");

            VerifyKeys(nextKey);
            Assert.That(store.Log.TailAddress, Is.EqualTo(tailAddress), "no read's copy can get memory");

            _ = ExpectFlushFailure(() => UpsertUntil(store.Log.TailAddress + PageSize), "a later Upsert");
        }

        /// <summary>
        /// With a size tracker, as Garnet runs, an append over the memory budget waits for the tracker to evict. Past a failed flush, the
        /// tracker evicts what was flushed and the append throws, rather than both waiting forever.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AppendsOverTheSizeTrackerBudgetPastAFailedFlushThrow()
        {
            const int memoryPages = 16;
            CreateStore(memoryPages);
            var targetSize = memoryPages * (long)PageSize;
            tracker = new(store.Log, targetSize, targetSize / 10, targetSize / 50, logger: null);
            store.Log.SetLogSizeTracker(tracker);
            tracker.Start(CancellationToken.None);

            UpsertUntil(4L * PageSize);
            store.Log.Flush(wait: true);
            var flushedUntilAddress = store.Log.FlushedUntilAddress;

            device.FailWrites = true;
            UpsertUntil(store.Log.TailAddress + 2L * PageSize);
            _ = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");

            // Memory outside the log, charged against its budget, makes the appends need the tracker to evict
            tracker.ExternalMemorySizeProvider = () => 4 * targetSize;
            _ = tracker.RefreshExternalMemorySize();

            var exception = ExpectFlushFailure(() => UpsertUntil(4L * memoryPages * PageSize), "Upsert");
            Assert.That(exception.FromAddress, Is.EqualTo(flushedUntilAddress));
            Assert.That(store.Log.HeadAddress, Is.EqualTo(flushedUntilAddress), "the tracker must evict everything that was flushed");

            VerifyKeys(nextKey);
        }

        /// <summary>
        /// A fold-over checkpoint makes the log durable by flushing it to its tail, so past a failed flush it fails, whether its flush fails
        /// or one before it did, and leaves the store at rest. A snapshot checkpoint writes the part of the log that is not flushed to its own
        /// file, so it succeeds, and recovering from it, as a restart would, restores every record.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task FoldOverCheckpointPastAFailedFlushFails([Values] bool readOnlyAtTail)
        {
            CreateStore(memoryPages: 16, deleteOnClose: false);
            UpsertUntil(2L * PageSize);
            store.Log.Flush(wait: true);

            device.FailWrites = true;
            UpsertUntil(store.Log.TailAddress + 2L * PageSize);
            if (readOnlyAtTail)
                _ = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");

            // The helper waits for its own checkpoint, so it reports the failure even if the checkpoint fails before the wait begins
            _ = ExpectFlushFailure(() => store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask().GetAwaiter().GetResult(),
                "the fold-over checkpoint");

            var (success, token) = await store.TakeHybridLogCheckpointAsync(CheckpointType.Snapshot).AsTask().WaitAsync(Timeout).ConfigureAwait(false);
            Assert.That(success, Is.True, "the failed checkpoint must leave the store at rest");

            store.Dispose();
            store = null;
            device.Dispose();
            device = null;

            CreateStore(memoryPages: 16);
            _ = await store.RecoverAsync(default, token).AsTask().WaitAsync(Timeout).ConfigureAwait(false);
            VerifyKeys(nextKey);
        }

        /// <summary>
        /// A fold-over checkpoint whose ReadOnlyAddress a shift that did not wait has already moved to the tail waits for that shift's flush,
        /// which is still in progress, so its log is on the device when it completes; if the flush fails, the checkpoint fails.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task FoldOverCheckpointWaitsForAFlushInProgress([Values] bool flushFails)
        {
            CreateStore(memoryPages: 16, deleteOnClose: false);

            // Records on the first page only, so that the shift's flush is a single write
            UpsertUntil(store.Log.TailAddress + PageSize / 2);
            var tailAddress = store.Log.TailAddress;

            gate.Gate = true;
            store.Log.ShiftReadOnlyAddress(tailAddress, wait: false);
            gate.WaitForPending(1, Timeout);

            var checkpoint = store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver).AsTask();
            Assert.That(await Task.WhenAny(checkpoint, Task.Delay(HoldTime)).ConfigureAwait(false), Is.Not.SameAs(checkpoint),
                "the fold-over checkpoint completed while its log was still being written");

            gate.Gate = false;
            gate.Release(0, errorCode: flushFails ? uint.MaxValue : 0);
            if (flushFails)
            {
                _ = ExpectFlushFailure(() => checkpoint.GetAwaiter().GetResult(), "the fold-over checkpoint");
                return;
            }

            var (success, token) = await checkpoint.WaitAsync(Timeout).ConfigureAwait(false);
            Assert.That(success, Is.True);
            Assert.That(store.Log.FlushedUntilAddress, Is.GreaterThanOrEqualTo(tailAddress), "the checkpoint completed before its log was flushed");

            store.Dispose();
            store = null;
            device.Dispose();
            device = null;

            CreateStore(memoryPages: 16);
            _ = await store.RecoverAsync(default, token).AsTask().WaitAsync(Timeout).ConfigureAwait(false);
            VerifyKeys(nextKey);
        }

        /// <summary>
        /// An ObjectAllocator issues each partial-page flush without waiting for the one before it, so a later part of a page can be written
        /// after an earlier part failed. FlushedUntilAddress must still stop at the start of the failed part, whose records were never
        /// written, so that a wait past it throws rather than reports them durable. Both parts start on a sector boundary, so the second
        /// part's write does not first read back the sector before it, and writes only its own records.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void APartialPageWriteAfterAFailedOneDoesNotPassIt()
        {
            const int objectPageSize = 1 << 16;
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "FailedFlush.obj.log"), deleteOnClose: true);
            using var objectGate = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "FailedFlushObjects.log"), deleteOnClose: true));
            using var objectStore = new TsavoriteKV<FailedFlushObjectStoreFunctions, FailedFlushObjectAllocator>(new()
            {
                IndexSize = 1L << 16,
                LogDevice = objectGate,
                ObjectLogDevice = objectLog,
                PageSize = objectPageSize,
                LogMemorySize = 16L * objectPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestObjectValue.Serializer(), new RecordingTriggers(failures, () => { }))
             , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            using var session = objectStore.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, int, TestObjectFunctionsDelete>(new TestObjectFunctionsDelete());
            var bContext = session.BasicContext;
            var key = 0;
            void UpsertWhile(Func<bool> condition)
            {
                while (condition())
                {
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestObjectValue { value = key }, 0);
                    key++;
                }
            }

            // Flush the first page, so that the parts below start at the second page's start and at a sector boundary within it
            var pageStart = objectStore.hlogBase.GetLogicalAddressOfStartOfPage(1);
            var sectorSize = (long)objectGate.SectorSize;
            UpsertWhile(() => objectStore.Log.TailAddress < pageStart + sectorSize);
            objectStore.Log.ShiftReadOnlyAddress(pageStart, wait: true);

            UpsertWhile(() => objectStore.Log.TailAddress < pageStart + 2 * sectorSize || objectStore.Log.TailAddress % sectorSize != 0);
            var failedUntilAddress = objectStore.Log.TailAddress;
            objectGate.Gate = true;
            objectStore.Log.ShiftReadOnlyAddress(failedUntilAddress, wait: false);
            objectGate.WaitForPending(1, Timeout);

            UpsertWhile(() => objectStore.Log.TailAddress < failedUntilAddress + sectorSize);
            var writtenUntilAddress = objectStore.Log.TailAddress;
            Assert.That(writtenUntilAddress, Is.LessThan(objectStore.hlogBase.GetLogicalAddressOfStartOfPage(2)), "both parts must be on the same page");
            objectStore.Log.ShiftReadOnlyAddress(writtenUntilAddress, wait: false);
            objectGate.WaitForPending(2, Timeout);

            objectGate.Gate = false;
            objectGate.Release(0, errorCode: uint.MaxValue);
            objectGate.Release(1);

            // The second part's write has completed once its page's LastFlushedUntilAddress reaches its end
            var pageIndex = objectStore.hlogBase.GetPageIndexForPage(1);
            Assert.That(SpinWait.SpinUntil(() => objectStore.hlogBase.PageStatusIndicator[pageIndex].LastFlushedUntilAddress >= writtenUntilAddress, Timeout),
                Is.True, "the second part's write did not complete");

            Assert.That(objectStore.Log.FlushedUntilAddress, Is.EqualTo(pageStart), "FlushedUntilAddress must stop at the start of the failed part");
            var exception = ExpectFlushFailure(() => objectStore.Log.ShiftReadOnlyAddress(writtenUntilAddress, wait: true), "a wait for the second part");
            Assert.That(exception.FromAddress, Is.EqualTo(pageStart));
        }

        /// <summary>A reset discards the log and its failed flushes, so waits for the new log's addresses succeed.</summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ResetForgetsAFailedFlush()
        {
            CreateStore(memoryPages: 16);
            device.FailWrites = true;
            UpsertUntil(2L * PageSize);
            _ = ExpectFlushFailure(() => store.Log.Flush(wait: true), "Flush");

            store.Reset();
            device.FailWrites = false;
            nextKey = 0;
            UpsertUntil(store.Log.TailAddress + 4L * PageSize);

            var flush = Task.Run(() => store.Log.FlushAndEvict(wait: true));
            Assert.That(flush.Wait(Timeout), Is.True, "FlushAndEvict did not finish");
            Assert.That(store.Log.HeadAddress, Is.EqualTo(store.Log.TailAddress));
            VerifyKeys(nextKey);
        }

        /// <summary>
        /// A flush issued before a reset can complete after it, with an error if resetting the device aborts it. That failure belongs to the
        /// discarded log: it is not reported, and waits for the new log's addresses succeed.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AFlushOfTheDiscardedLogThatFailsAfterAResetIsIgnored()
        {
            CreateStore(memoryPages: 16);
            UpsertUntil(store.Log.TailAddress + PageSize / 2);

            gate.Gate = true;
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false);
            gate.WaitForPending(1, Timeout);
            gate.Gate = false;

            // The write completes with an error and without touching the device or its source page, which the reset has freed
            store.Reset();
            gate.Release(0, errorCode: uint.MaxValue);
            Assert.That(failures, Is.Empty, "a failed write of the discarded log must not be reported");

            nextKey = 0;
            UpsertUntil(store.Log.TailAddress + 4L * PageSize);
            var flush = Task.Run(() => store.Log.FlushAndEvict(wait: true));
            Assert.That(flush.Wait(Timeout), Is.True, "FlushAndEvict did not finish");
            Assert.That(store.Log.HeadAddress, Is.EqualTo(store.Log.TailAddress));
            VerifyKeys(nextKey);
        }

        /// <summary>Creates the store, over a device whose writes fail while <see cref="CallbackExceptionDevice.FailWrites"/> is set, and are
        /// held while <see cref="GatedCompletionDevice.Gate"/> is set on <see cref="gate"/>.</summary>
        /// <param name="memoryPages">The log's memory size, in pages.</param>
        /// <param name="deleteOnClose">Whether disposing the device deletes the log file.</param>
        /// <param name="readCopyOptions">Which reads copy their record, and where; by default, none.</param>
        void CreateStore(int memoryPages, bool deleteOnClose = true, ReadCopyOptions readCopyOptions = default)
        {
            gate = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "FailedFlush.log"), deleteOnClose: deleteOnClose));
            device = new CallbackExceptionDevice(gate);
            store = new(new()
            {
                IndexSize = 1L << 16,
                LogDevice = device,
                PageSize = PageSize,
                LogMemorySize = memoryPages * (long)PageSize,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints"),
                ReadCopyOptions = readCopyOptions,
            }, StoreFunctions.Create(LongKeyComparer.Instance, new RecordingTriggers(failures, () => failureVisibleAtReport.Enqueue(IsFlushFailureVisible())))
             , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        /// <summary>Whether an operation that waits for the log to flush would now fail because of a failed write.</summary>
        bool IsFlushFailureVisible()
        {
            try
            {
                store.hlogBase.ThrowIfFlushFailedBelow(long.MaxValue);
                return false;
            }
            catch (TsavoriteFlushFailedException)
            {
                return true;
            }
        }

        /// <summary>Writes keys, from <see cref="nextKey"/> on and each with itself as its value, until the tail reaches <paramref name="tailAddress"/>.</summary>
        /// <param name="tailAddress">The tail address at which to stop.</param>
        void UpsertUntil(long tailAddress)
        {
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var bContext = session.BasicContext;
            while (store.Log.TailAddress < tailAddress)
            {
                var key = nextKey;
                _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref key));
                nextKey++;
            }
        }

        /// <summary>Verifies that each key below <paramref name="keyCount"/> is found with itself as its value.</summary>
        /// <param name="keyCount">The number of keys written.</param>
        void VerifyKeys(long keyCount)
        {
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var bContext = session.BasicContext;
            for (long key = 0; key < keyCount; key++)
            {
                long output = default;
                var status = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output);
                if (status.IsPending)
                {
                    _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                    using (outputs)
                    {
                        Assert.That(outputs.Next(), Is.True);
                        status = outputs.Current.Status;
                        output = outputs.Current.Output;
                    }
                }
                Assert.That(status.Found, Is.True, $"key {key} must be found");
                Assert.That(output, Is.EqualTo(key), $"key {key} must have its value");
            }
        }

        /// <summary>
        /// Runs <paramref name="action"/>, which waits forever if a failed flush is not reported, and returns the
        /// <see cref="TsavoriteFlushFailedException"/> that it must throw.
        /// </summary>
        /// <param name="action">The operation to run.</param>
        /// <param name="operation">The operation's name, for failure messages.</param>
        static TsavoriteFlushFailedException ExpectFlushFailure(Action action, string operation)
        {
            var task = Task.Factory.StartNew(action, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Assert.That(Task.WhenAny(task, Task.Delay(Timeout)).GetAwaiter().GetResult(), Is.SameAs(task),
                $"{operation} did not finish within {Timeout}, so it waits for the failed flush");
            Assert.That(task.Exception?.InnerException, Is.TypeOf<TsavoriteFlushFailedException>(), $"{operation} must throw {nameof(TsavoriteFlushFailedException)}");
            return (TsavoriteFlushFailedException)task.Exception.InnerException;
        }

        /// <summary>Record triggers that record the failed writes the store reports.</summary>
        internal readonly struct RecordingTriggers : IRecordTriggers
        {
            readonly ConcurrentQueue<TsavoriteFlushFailedException> failures;
            readonly Action onReport;

            /// <summary>Records each failed write in <paramref name="failures"/>.</summary>
            /// <param name="failures">The queue to record the failed writes in.</param>
            /// <param name="onReport">Called as each failed write is reported, before it is recorded.</param>
            public RecordingTriggers(ConcurrentQueue<TsavoriteFlushFailedException> failures, Action onReport)
            {
                this.failures = failures;
                this.onReport = onReport;
            }

            /// <inheritdoc/>
            public void OnFlushFailed(TsavoriteFlushFailedException exception)
            {
                onReport();
                failures.Enqueue(exception);
            }
        }
    }
}