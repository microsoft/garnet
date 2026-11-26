// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using ScanStoreFunctions = StoreFunctions<StreamingScanCorrectnessTests.ScanKeyComparer, DefaultRecordTriggers>;

    /// <summary>
    /// Tests that a streaming checkpoint streams each key's value in the checkpoint's version: its fuzzy region starts at the tail sampled
    /// in PREPARE, and compaction during its second scan neither makes that scan lose keys nor reclaims records the scan has yet to visit.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>Streaming checkpoint <b>phase 2</b> is the checkpoint's second scan. It samples the tail as its <b>bound</b>, and reports a
    /// record only if no newer record of its key lies between the record and the bound.</item>
    /// <item>A <b>retention</b> (<c>RetainBeginAddress</c>), which phase 2 holds while it runs, defers every BeginAddress shift past its
    /// limit until it is released.</item>
    /// </list>
    /// </remarks>
    [TestFixture]
    internal class StreamingScanCorrectnessTests : TestBase
    {
        /// <summary>How <see cref="StreamingRetainsUnvisitedCompactionSources"/> ends its stream.</summary>
        public enum StreamFailure
        {
            /// <summary>The stream completes.</summary>
            None,

            /// <summary>The stream's callback throws.</summary>
            CallbackException,

            /// <summary>The checkpoint's cancellation token is canceled from the stream's callback.</summary>
            Cancellation,
        }

        /// <summary>Places every key in one tag chain unless <paramref name="distinct"/>, which hashes keys normally.</summary>
        internal readonly struct ScanKeyComparer(bool distinct) : IKeyComparer
        {
            /// <summary>Whether keys get their own hash chains.</summary>
            readonly bool distinct = distinct;

            public bool Equals<TFirstKey, TSecondKey>(TFirstKey first, TSecondKey second)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => first.KeyBytes.SequenceEqual(second.KeyBytes);

            public long GetHashCode64<TKey>(TKey key) where TKey : IKey, allows ref struct
                => distinct ? SpanByteComparer.StaticGetHashCode64(key.KeyBytes) : 1;
        }

        /// <summary>Collects a streaming checkpoint's records by key.</summary>
        /// <param name="firstRecord">Runs once, from the callback for the first record streamed. The tests that pass it keep the read-only
        /// region empty, so phase 1 streams nothing, and write their first key before any other. It therefore runs during phase 2, after
        /// phase 2 sampled its bound, and before phase 2 reaches any later key's records.</param>
        sealed class CollectingStream(Action firstRecord = null) : IStreamingSnapshotIteratorFunctions
        {
            /// <summary>Distinct streamed keys, including replacements delivered by either scan phase.</summary>
            internal readonly Dictionary<long, long> records = [];

            /// <summary>Whether <c>firstRecord</c> has already run.</summary>
            bool invoked;

            public bool OnStart(Guid token, long currentVersion, long nextVersion) => true;
            public void OnStop(bool completed, long numberOfRecords) { }
            public void OnException(Exception exception, long numberOfRecords) { }
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord record, RecordMetadata metadata, long numberOfRecords)
                where TSourceLogRecord : ISourceLogRecord
            {
                records[BitConverter.ToInt64(record.Key)] = BitConverter.ToInt64(record.ValueSpan);
                if (!invoked)
                {
                    invoked = true;
                    firstRecord?.Invoke();
                }
                return true;
            }
        }

        /// <summary>Compaction functions that throw on the second record compaction examines, so compaction fails partway through its
        /// range.</summary>
        sealed class FailingCompaction : ICompactionFunctions
        {
            /// <summary>Records examined so far; examining the second throws.</summary>
            int visited;

            public bool IsDeleted<TSourceLogRecord>(in TSourceLogRecord record) where TSourceLogRecord : ISourceLogRecord
            {
                if (++visited == 2)
                    throw new InvalidOperationException("Injected compaction failure");
                return false;
            }
        }

        /// <summary>Record triggers that report each truncation of the log device.</summary>
        /// <param name="onTruncate">Receives the address the device was truncated to.</param>
        sealed class TruncationObserver(Action<long> onTruncate) : IRecordTriggers
        {
            public bool CallOnTruncate => true;
            public void OnTruncate(long newBeginAddress) => onTruncate(newBeginAddress);
        }

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown() => OnTearDown();

        /// <summary>
        /// A streaming checkpoint's fuzzy region must start at the tail sampled in PREPARE. Records below that address belong to the
        /// checkpoint's version whatever their new-version bit says, so an update in the next version must copy them rather than change them
        /// in place. A record keeps that bit after the checkpoint that set it, so with a start of 0, an RMW in the next version would update
        /// such a record in place, and phase 2 would stream the updated value.
        /// </summary>
        [Test]
        public async Task StreamingCheckpointFreezesRecordsBelowItsStart()
        {
            // Each key has its own tag chain; RMW adds its input to the value.
            using var log = new NullDevice();
            using var store = new TsavoriteKV<ScanStoreFunctions, SpanByteAllocator<ScanStoreFunctions>>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: true)), (settings, functions) => new(settings, functions));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new((input, value) => value + input));
            var key = BitConverter.GetBytes(1L);

            // Key 0 is written first, so phase 2 streams it first, and each callback below runs before phase 2 reaches key 1's record.
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(0L)), BitConverter.GetBytes(100L));

            // First checkpoint: its callback writes key 1 = 10 in that checkpoint's next version, which sets the record's new-version bit.
            // The bit stays set once the checkpoint completes.
            var keyAddress = 0L;
            var stream = new CollectingStream(() =>
            {
                keyAddress = store.Log.TailAddress;
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            });
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.That(store.hlogBase._wrapper.CreateLogRecord(keyAddress).Info.IsInNewVersion, Is.True);

            // Second checkpoint: nothing writes between here and its PREPARE, which therefore samples this tail, above key 1's record. Key
            // 0's callback records the fuzzy region's start and adds 5 to key 1 in the next version; the record lies below the start, so
            // the RMW must copy it rather than change the 10 that this checkpoint streams.
            var tailAtPrepare = store.Log.TailAddress;
            var checkpointStart = -1L;
            stream = new CollectingStream(() =>
            {
                checkpointStart = store._hybridLogCheckpoint.info.startLogicalAddress;
                long input = 5;
                _ = session.BasicContext.RMW(TestSpanByteKey.FromArray(key), ref input);
            });
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));

            // The region started at the PREPARE tail, the stream carried key 1's value in the checkpoint's version, and the RMW applied.
            var (status, output) = session.BasicContext.Read(TestSpanByteKey.FromArray(key));
            Assert.Multiple(() =>
            {
                Assert.That(checkpointStart, Is.EqualTo(tailAtPrepare), "The fuzzy region must start at the tail sampled in PREPARE.");
                Assert.That(stream.records, Is.EquivalentTo(new Dictionary<long, long> { [0] = 100, [1] = 10 }),
                    "The stream must carry the checkpoint version's value.");
                Assert.That(status.Found && output == 15, Is.True, "The update must still apply after the checkpoint.");
            });
        }

        /// <summary>
        /// A compaction that fails partway must not shift BeginAddress, even later. While a retention (<c>RetainBeginAddress</c>, which
        /// streaming phase 2 installs) is held, a shift past its limit is deferred until the retention is released; a failed compaction must
        /// request none, since applying it would discard records the compaction never copied.
        /// </summary>
        /// <param name="compactionType">Scan or lookup compaction.</param>
        [Test]
        public void FailedCompactionDoesNotDeferReclamation([Values] CompactionType compactionType)
        {
            using var log = new NullDevice();
            using var store = new TsavoriteKV<ScanStoreFunctions, SpanByteAllocator<ScanStoreFunctions>>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), (settings, functions) => new(settings, functions));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());

            // Three records, flushed so that compaction can cover them.
            for (long key = 0; key < 3; ++key)
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), BitConverter.GetBytes(key));
            store.Log.Flush(wait: true);

            // Compaction fails on its second record while the retention is held; releasing the retention must then shift nothing.
            var beginAddress = store.Log.BeginAddress;
            using (store.hlogBase.RetainBeginAddress(beginAddress))
            {
                Assert.Throws<InvalidOperationException>(() => session.Compact(store.Log.TailAddress, compactionType, new FailingCompaction()));
            }
            Assert.That(store.Log.BeginAddress, Is.EqualTo(beginAddress), "Partially failed copies must not authorize later reclamation.");
        }

        /// <summary>
        /// When a retention defers two BeginAddress shifts, one that also truncates the log device and a larger one that does not, releasing
        /// the retention must move BeginAddress to the larger address but truncate the device only to the truncating shift's address.
        /// </summary>
        [Test]
        public async Task DeferredTruncationKeepsItsOwnBoundary()
        {
            using var log = new NullDevice();

            // Reports the first device truncation past the retained BeginAddress.
            long retainedBegin = 0;
            var truncated = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            var functions = StoreFunctions.Create(new ScanKeyComparer(distinct: false), new TruncationObserver(address =>
            {
                if (address > retainedBegin)
                    truncated.TrySetResult(address);
            }));
            using var store = new TsavoriteKV<StoreFunctions<ScanKeyComparer, TruncationObserver>,
                SpanByteAllocator<StoreFunctions<ScanKeyComparer, TruncationObserver>>>(
                new() { IndexSize = 1L << 13, LogDevice = log, PageSize = MinKvLogPageSize, LogMemorySize = 1L << 20 },
                functions, (settings, storeFunctions) => new(settings, storeFunctions));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());

            // Key 1's record lies below truncateUntil, and key 2's between truncateUntil and logicalUntil.
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), BitConverter.GetBytes(10L));
            var truncateUntil = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(2L)), BitConverter.GetBytes(20L));
            var logicalUntil = store.Log.TailAddress;
            store.Log.Flush(wait: true);

            // Under the retention, both shifts are deferred and BeginAddress stays put. Releasing it moves BeginAddress to logicalUntil,
            // the larger request, but truncates the device only to truncateUntil, the only request to ask for truncation.
            retainedBegin = store.Log.BeginAddress;
            using (store.hlogBase.RetainBeginAddress(retainedBegin))
            {
                store.Log.ShiftBeginAddress(truncateUntil, truncateLog: true);
                store.Log.ShiftBeginAddress(logicalUntil, truncateLog: false);
                Assert.That(store.Log.BeginAddress, Is.EqualTo(retainedBegin));
            }
            Assert.That(store.Log.BeginAddress, Is.EqualTo(logicalUntil));
            Assert.That(await truncated.Task.WaitAsync(TimeSpan.FromSeconds(15)), Is.EqualTo(truncateUntil),
                "A larger logical-only shift must not authorize physical truncation beyond the explicit request.");
        }

        /// <summary>
        /// Installing a retention concurrently with a BeginAddress shift must leave BeginAddress fixed for as long as the retention is held.
        /// Either the shift publishes first and the retention keeps the new address, or the retention is installed first and defers the shift
        /// until its release; a shift admitted before the installation must not publish after it. Repeated to vary the interleaving.
        /// </summary>
        [Test]
        public async Task RetentionInstallationSerializesWithBeginAddressPublication()
        {
            using var log = new NullDevice();
            using var store = new TsavoriteKV<ScanStoreFunctions, SpanByteAllocator<ScanStoreFunctions>>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), (settings, functions) => new(settings, functions));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            for (long key = 0; key < 32; ++key)
            {
                // Add and flush a record, giving the shift a new, flushed address to move BeginAddress to.
                var previousBegin = store.Log.BeginAddress;
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), BitConverter.GetBytes(key));
                store.Log.Flush(wait: true);
                var target = store.Log.TailAddress;

                // Started together by the barrier: one task installs a retention and reports the BeginAddress it then sees, and holds the
                // retention until released; the other shifts BeginAddress to the tail.
                using var start = new Barrier(2);
                using var release = new ManualResetEventSlim();
                var registered = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
                var registration = Task.Run(() =>
                {
                    Assert.That(start.SignalAndWait(TimeSpan.FromSeconds(15)), Is.True);
                    using var retention = store.hlogBase.RetainBeginAddress(previousBegin);
                    var retained = store.Log.BeginAddress;
                    registered.TrySetResult(retained);
                    Assert.That(release.Wait(TimeSpan.FromSeconds(15)), Is.True);
                    Assert.That(store.Log.BeginAddress, Is.EqualTo(retained));
                });
                var shift = Task.Run(() =>
                {
                    Assert.That(start.SignalAndWait(TimeSpan.FromSeconds(15)), Is.True);
                    store.Log.ShiftBeginAddress(target);
                });
                try
                {
                    // Once the shift returns, BeginAddress must still be the address the retention saw.
                    var retained = await registered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                    await shift.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.That(store.Log.BeginAddress, Is.EqualTo(retained));
                }
                finally
                {
                    release.Set();
                    await registration.WaitAsync(TimeSpan.FromSeconds(15));
                }

                // Releasing the retention applied the shift if it was deferred.
                Assert.That(store.Log.BeginAddress, Is.EqualTo(target));
            }
        }

        /// <summary>
        /// Compaction during streaming phase 2 must not make phase 2 lose keys. Compaction copies the live records past phase 2's bound, so
        /// phase 2 never visits the copies, then shifts BeginAddress past the originals, which phase 2 has yet to visit. Phase 2's retention
        /// defers that shift until its callbacks end, whether the stream completes, fails, or is canceled; the deferred shift is then applied,
        /// and the next checkpoint streams every key.
        /// </summary>
        /// <param name="compactionType">Scan or lookup compaction.</param>
        /// <param name="failure">How the stream ends.</param>
        /// <param name="nullDevice">Use a null device. Otherwise use a file device, and evict the log after compacting, so that phase 2 reads
        /// the originals from disk.</param>
        [Test]
        public async Task StreamingRetainsUnvisitedCompactionSources([Values] CompactionType compactionType,
            [Values] StreamFailure failure, [Values] bool nullDevice)
        {
            using var cancellation = new CancellationTokenSource();
            using IDevice log = nullDevice ? new NullDevice()
                : Devices.CreateLogDevice(Path.Join(MethodTestDir, "stream.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, SpanByteAllocator<ScanStoreFunctions>>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), (settings, functions) => new(settings, functions));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());

            // 32 keys in one shared tag chain; midpoint is key 16's address. Nothing is read-only, so phase 1 is empty and phase 2, bounded
            // at sampledTail, streams every key.
            long midpoint = 0;
            for (long key = 0; key < 32; ++key)
            {
                if (key == 16)
                    midpoint = store.Log.TailAddress;
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), BitConverter.GetBytes(key + 100));
            }
            var sampledTail = store.Log.TailAddress;
            var retainedBegin = store.Log.BeginAddress;
            long compactedUntil = 0;
            long beginDuringCallback = 0;

            // Key 0's callback compacts the whole log, through key 16's address and then through sampledTail. Both compactions copy live
            // records past sampledTail and ask to shift BeginAddress to their end, past originals phase 2 has not yet visited.
            var stream = new CollectingStream(() =>
            {
                // Phase 1 is empty. This callback runs in phase 2 after its upper address has been sampled. Compaction needs its range
                // read-only, hence the flush.
                store.Log.Flush(wait: true);
                _ = session.Compact(midpoint, compactionType);
                compactedUntil = session.Compact(sampledTail, compactionType);
                beginDuringCallback = store.Log.BeginAddress;
                Assert.That(store.Log.TailAddress, Is.GreaterThan(sampledTail), "Compaction must copy beyond the streaming upper bound.");
                if (!nullDevice)
                    store.Log.FlushAndEvict(wait: true);
                if (failure == StreamFailure.CallbackException)
                    throw new InvalidOperationException("Injected streaming callback failure");
                if (failure == StreamFailure.Cancellation)
                    cancellation.Cancel();
            });

            // Unless the stream fails, phase 2 must stream every key's original value.
            Assert.That(store.TryInitiateFullCheckpoint(out _, CheckpointType.StreamingSnapshot,
                streamingSnapshotIteratorFunctions: stream, cancellationToken: cancellation.Token), Is.True);
            var checkpoint = store.CompleteCheckpointAsync().AsTask();
            if (failure == StreamFailure.CallbackException)
                Assert.ThrowsAsync<InvalidOperationException>(async () => await checkpoint.WaitAsync(TimeSpan.FromSeconds(15)));
            else if (failure == StreamFailure.Cancellation)
                Assert.That(async () => await checkpoint.WaitAsync(TimeSpan.FromSeconds(15)), Throws.InstanceOf<OperationCanceledException>());
            else
            {
                await checkpoint.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.That(stream.records.Count, Is.EqualTo(32), "Compaction must not make phase 2 skip the unvisited original records.");
                for (long key = 0; key < 32; ++key)
                    Assert.That(stream.records[key], Is.EqualTo(key + 100));
            }

            // However the stream ended, BeginAddress stayed retained during the callback, and the deferred shift ran when phase 2 ended.
            Assert.That(beginDuringCallback, Is.EqualTo(retainedBegin), "BeginAddress must remain constrained until callbacks finish.");
            Assert.That(store.Log.BeginAddress, Is.EqualTo(compactedUntil), "Deferred compaction reclamation must run without another compaction.");

            // The next checkpoint streams every key, from the compaction's copies: the stream left no callbacks or retention behind.
            var nextStream = new CollectingStream();
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: nextStream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.That(nextStream.records.Count, Is.EqualTo(32), "A failed stream must not retain stale callbacks or retention state.");
        }
    }
}