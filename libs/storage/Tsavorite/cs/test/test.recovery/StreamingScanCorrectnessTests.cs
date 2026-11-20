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

    [TestFixture]
    internal class StreamingScanCorrectnessTests : TestBase
    {
        public enum StreamFailure { None, CallbackException, Cancellation }

        /// <summary>Places every key in one tag chain unless <paramref name="distinct"/>, which hashes keys normally.</summary>
        internal readonly struct ScanKeyComparer(bool distinct) : IKeyComparer
        {
            /// <summary>Whether keys get their own hash chains; colliding keys can hold the hash slot of a deleted key.</summary>
            readonly bool distinct = distinct;

            public bool Equals<TFirstKey, TSecondKey>(TFirstKey first, TSecondKey second)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => first.KeyBytes.SequenceEqual(second.KeyBytes);

            public long GetHashCode64<TKey>(TKey key) where TKey : IKey, allows ref struct
                => distinct ? SpanByteComparer.StaticGetHashCode64(key.KeyBytes) : 1;
        }

        sealed class CollectingScan(Action onStart = null) : IScanIteratorFunctions
        {
            /// <summary>Keys and values actually delivered by the lookup scan.</summary>
            internal readonly Dictionary<long, long> records = [];

            public bool OnStart(long beginAddress, long endAddress)
            {
                onStart?.Invoke();
                return true;
            }
            public void OnStop(bool completed, long numberOfRecords) { }
            public void OnException(Exception exception, long numberOfRecords) { }
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord record, RecordMetadata metadata, long numberOfRecords,
                out CursorRecordResult result) where TSourceLogRecord : ISourceLogRecord
            {
                records.Add(BitConverter.ToInt64(record.Key), BitConverter.ToInt64(record.ValueSpan));
                result = CursorRecordResult.Accept;
                return true;
            }
        }

        sealed class CollectingStream(Action firstRecord = null) : IStreamingSnapshotIteratorFunctions
        {
            /// <summary>Distinct streamed keys, including replacements delivered by either scan phase.</summary>
            internal readonly Dictionary<long, long> records = [];

            /// <summary>Whether the reentrant operation has already run.</summary>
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

        sealed class FailingCompaction : ICompactionFunctions
        {
            /// <summary>Allows lookup compaction to copy one record before the injected failure.</summary>
            int visited;

            public bool IsDeleted<TSourceLogRecord>(in TSourceLogRecord record) where TSourceLogRecord : ISourceLogRecord
            {
                if (++visited == 2)
                    throw new InvalidOperationException("Injected compaction failure");
                return false;
            }
        }

        sealed class CopyOnlyFunctions : SpanByteFunctions<Empty>
        {
            public override bool InPlaceWriter(ref LogRecord logRecord, ref PinnedSpanByte input, ReadOnlySpan<byte> src,
                ref SpanByteAndMemory output, ref UpsertInfo upsertInfo) => false;
        }

        sealed class TruncationObserver(Action<long> onTruncate) : IRecordTriggers
        {
            public bool CallOnTruncate => true;
            public void OnTruncate(long newBeginAddress) => onTruncate(newBeginAddress);
        }

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown() => OnTearDown();

        [Test]
        public void BoundedLookupSkipsElidedRecords([Values] bool objectAllocator, [Values] bool largeKey, [Values] bool evict)
        {
            if (objectAllocator)
                CheckElidedRecords<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), largeKey ? 2048 : sizeof(long), evict);
            else
                CheckElidedRecords<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), largeKey ? 256 : sizeof(long), evict);
        }

        void CheckElidedRecords<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, int keyLength, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "scan.log"), deleteOnClose: true);
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "scan.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), factory);
            using var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, SpanByteAndMemory, Empty, CopyOnlyFunctions>(new());
            var basic = session.BasicContext;
            var key = new byte[keyLength];
            BitConverter.TryWriteBytes(key, 1L);
            var originalAddress = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(11L));
            _ = basic.Delete(TestSpanByteKey.FromArray(key));
            var survivingKey = BitConverter.GetBytes(2L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(survivingKey), BitConverter.GetBytes(20L));

            Assert.That(store.hlogBase._wrapper.CreateLogRecord(originalAddress).Info.Invalid, Is.True,
                "The old non-tombstone record must actually have been elided.");
            if (evict)
                store.Log.FlushAndEvict(wait: true);
            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, store.Log.TailAddress, maxAddress: store.Log.TailAddress);
            Assert.That(scanner.records, Is.EquivalentTo(new Dictionary<long, long> { [2] = 20 }));
            var stream = new CollectingStream();
            _ = store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15)).GetAwaiter().GetResult();
            Assert.That(stream.records, Is.EquivalentTo(scanner.records));
        }

        [Test]
        public void BoundedLookupRetainsSealedValidVersion([Values] bool objectAllocator, [Values] bool evict)
        {
            if (objectAllocator)
                CheckSealedVersion<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), evict);
            else
                CheckSealedVersion<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), evict);
        }

        void CheckSealedVersion<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "bounded.log"), deleteOnClose: true);
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "bounded.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), factory);
            using var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, SpanByteAndMemory, Empty, CopyOnlyFunctions>(new());
            var basic = session.BasicContext;
            var otherKey = BitConverter.GetBytes(2L);
            var key = BitConverter.GetBytes(1L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(otherKey), BitConverter.GetBytes(20L));
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(9L));
            var originalAddress = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var bound = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), new byte[256]);
            var original = store.hlogBase._wrapper.CreateLogRecord(originalAddress);
            Assert.That(original.Info.Valid && original.Info.SkipOnScan, Is.True);
            if (evict)
                store.Log.FlushAndEvict(wait: true);

            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, bound, maxAddress: bound);
            Assert.That(scanner.records, Is.EquivalentTo(new Dictionary<long, long> { [1] = 10, [2] = 20 }));
        }

        [Test]
        public void BoundedLookupReportsKeyElidedAfterBound([Values] bool objectAllocator, [Values] bool snapshot, [Values] bool evict)
        {
            if (objectAllocator)
                CheckKeyElidedAfterBound<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), snapshot, evict);
            else
                CheckKeyElidedAfterBound<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), snapshot, evict);
        }

        void CheckKeyElidedAfterBound<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, bool snapshot, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "elided.log"), deleteOnClose: true);
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "elided.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), factory);
            using var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, SpanByteAndMemory, Empty, CopyOnlyFunctions>(new());
            var key = BitConverter.GetBytes(1L);
            var sourceAddress = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));

            // Runs after the scan samples its bound: copies the key above the bound and elides its only in-range record.
            void UpdateAfterBound()
            {
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(11L));
                var source = store.hlogBase._wrapper.CreateLogRecord(sourceAddress).Info;
                Assert.That(source.Invalid && source.IsSealed, Is.True, "The update must elide the in-range record.");
                if (evict)
                    store.Log.FlushAndEvict(wait: true);
            }

            // IterateLookupSnapshot samples its bound before calling OnStart.
            var scanner = new CollectingScan(snapshot ? UpdateAfterBound : null);
            if (snapshot)
                _ = session.IterateLookupSnapshot(ref scanner);
            else
            {
                var bound = store.Log.TailAddress;
                UpdateAfterBound();
                long cursor = 0;
                _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, bound, maxAddress: bound);
            }
            Assert.That(scanner.records.Keys, Is.EquivalentTo([1L]), "A key live past the bound must be reported.");
        }

        [Test]
        public void BoundedLookupSkipsUnsealedInvalidRecord([Values] bool objectAllocator)
        {
            if (objectAllocator)
                CheckUnsealedInvalidRecord<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                CheckUnsealedInvalidRecord<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        void CheckUnsealedInvalidRecord<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = new NullDevice();
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), factory);
            using var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, SpanByteAndMemory, Empty, CopyOnlyFunctions>(new());
            var key = BitConverter.GetBytes(1L);
            var discardedAddress = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));

            // Recovery leaves a discarded later-version record in this state: it clears Sealed on each page it
            // loads into memory, then invalidates the record.
            store.hlogBase._wrapper.CreateLogRecord(discardedAddress).InfoRef.SetInvalid();
            var bound = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(11L));
            var discarded = store.hlogBase._wrapper.CreateLogRecord(discardedAddress).Info;
            Assert.That(discarded.Invalid && !discarded.IsSealed, Is.True);

            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, bound, maxAddress: bound);
            Assert.That(scanner.records, Is.Empty, "An invalid unsealed record must not be reported, even if its key has a record past the bound.");
        }

        [Test]
        public async Task StreamingSkipsElidedRecordOfKeyRecreatedAfterSample([Values] bool objectAllocator)
        {
            if (objectAllocator)
                await CheckRecreatedKey<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                await CheckRecreatedKey<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        async Task CheckRecreatedKey<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = new NullDevice();
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: true)), factory);
            using var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, SpanByteAndMemory, Empty, CopyOnlyFunctions>(new());
            var key = BitConverter.GetBytes(1L);
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(0L)), BitConverter.GetBytes(100L));
            var preDeleteAddress = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(5L));
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(6L));
            _ = session.BasicContext.Delete(TestSpanByteKey.FromArray(key));
            var preDelete = store.hlogBase._wrapper.CreateLogRecord(preDeleteAddress).Info;
            Assert.That(preDelete.Invalid && preDelete.IsSealed && !preDelete.Tombstone, Is.True, "The update must elide the first record.");

            // Phase 2 streams key 0 first; its callback re-creates the deleted key above the sampled tail.
            var stream = new CollectingStream(() =>
            {
                Assert.That(store.stateMachineDriver.SystemState.Phase, Is.EqualTo(Phase.IN_PROGRESS), "The key must be re-created during phase 2.");
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(1L));
            });
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.That(stream.records, Is.EquivalentTo(new Dictionary<long, long> { [0] = 100 }),
                "A key deleted before the checkpoint must not be streamed with its pre-delete value.");
        }

        [Test]
        public async Task StreamingCheckpointFreezesRecordsBelowItsStart()
        {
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
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(0L)), BitConverter.GetBytes(100L));

            // Writing the key during the first checkpoint's new version leaves its record with the new-version bit set.
            var keyAddress = 0L;
            var stream = new CollectingStream(() =>
            {
                keyAddress = store.Log.TailAddress;
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            });
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.That(store.hlogBase._wrapper.CreateLogRecord(keyAddress).Info.IsInNewVersion, Is.True);

            // Phase 2 streams key 0 first. Its callback updates the key in the second checkpoint's new version, which must
            // copy the record rather than change the value that checkpoint captures.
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
            var (status, output) = session.BasicContext.Read(TestSpanByteKey.FromArray(key));
            Assert.Multiple(() =>
            {
                Assert.That(checkpointStart, Is.EqualTo(tailAtPrepare), "The fuzzy region must start at the tail sampled in PREPARE.");
                Assert.That(stream.records, Is.EquivalentTo(new Dictionary<long, long> { [0] = 100, [1] = 10 }),
                    "The stream must carry the checkpoint version's value.");
                Assert.That(status.Found && output == 15, Is.True, "The update must still apply after the checkpoint.");
            });
        }

        [Test]
        public void CompactionSkipsMissingTag([Values] CompactionType compactionType, [Values] bool objectAllocator, [Values] bool evict)
        {
            if (objectAllocator)
                CheckCompactionMissingTag<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, evict);
            else
                CheckCompactionMissingTag<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, evict);
        }

        void CheckCompactionMissingTag<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, CompactionType compactionType, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "missing-tag.log"), deleteOnClose: true);
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "missing-tag.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: true)), factory);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            var basic = session.BasicContext;
            var key = BitConverter.GetBytes(1L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var compactUntil = store.Log.TailAddress;
            var survivingKey = BitConverter.GetBytes(2L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(survivingKey), BitConverter.GetBytes(20L));
            if (evict)
                store.Log.FlushAndEvict(wait: true);
            else
                store.Log.Flush(wait: true);

            RemoveTag(store, key);
            using (var iter = store.Log.Scan(store.Log.BeginAddress, compactUntil))
            {
                Assert.That(iter.GetNext(), Is.True);
                Assert.That(iter.Info.Invalid || iter.Info.Tombstone, Is.False,
                    "The regression requires a non-tombstone scan record whose tag is absent.");
            }
            var tail = store.Log.TailAddress;
            Assert.That(session.Compact(compactUntil, compactionType), Is.EqualTo(compactUntil));
            Assert.That(store.Log.BeginAddress, Is.EqualTo(compactUntil));
            Assert.That(store.Log.TailAddress, Is.EqualTo(tail), "Compaction must not reinsert the unreachable source.");
            Assert.That(store.FindHashBucketEntryForKey(TestSpanByteKey.FromArray(key), out _), Is.False);
            long input = 0, output = 0;
            Assert.That(basic.Read(TestSpanByteKey.FromArray(key), ref input, ref output).Found, Is.False);
            var status = basic.Read(TestSpanByteKey.FromArray(survivingKey), ref input, ref output);
            if (status.IsPending)
            {
                Assert.That(basic.CompletePendingWithOutputs(out var outputs, wait: true), Is.True);
                using (outputs)
                {
                    Assert.That(outputs.Next(), Is.True);
                    Assert.That(outputs.Current.Status.Found, Is.True);
                    Assert.That(outputs.Current.Output, Is.EqualTo(20L), "The live key outside the compacted range must be preserved.");
                }
            }
            else
            {
                Assert.That(status.Found, Is.True);
                Assert.That(output, Is.EqualTo(20L), "The live key outside the compacted range must be preserved.");
            }
        }

        [Test]
        public void PendingCompactionSkipsMissingTag([Values] bool objectAllocator)
        {
            if (objectAllocator)
                CheckPendingCompactionMissingTag<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                CheckPendingCompactionMissingTag<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        void CheckPendingCompactionMissingTag<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            using var log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "pending-missing-tag.log"), deleteOnClose: true);
            using var objectLog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "pending-missing-tag.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ScanStoreFunctions, TAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1
            }, StoreFunctions.Create(new ScanKeyComparer(distinct: false)), factory);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new());
            var basic = session.BasicContext;
            var key = BitConverter.GetBytes(1L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var sourceEnd = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(2L)), BitConverter.GetBytes(20L));
            store.Log.FlushAndEvict(wait: true);
            using var iter = store.Log.Scan(store.Log.BeginAddress, sourceEnd);
            Assert.That(iter.GetNext(), Is.True);
            var source = (ISourceLogRecord)iter;
            Assert.That(basic.CompactionCopyToTail(in source, iter.CurrentAddress, iter.NextAddress).IsPending, Is.True,
                "The colliding disk record must force the conditional copy to search through IO.");

            // Model the tag disappearing after the liveness search has gone pending, without changing its saved source.
            RemoveTag(store, key);
            var tail = store.Log.TailAddress;
            Assert.That(basic.CompletePendingWithOutputs(out var outputs, wait: true), Is.True);
            using (outputs)
            {
                Assert.That(outputs.Next(), Is.True, "The pending copy must finish successfully without inserting.");
                Assert.That(outputs.Current.Status.IsFaulted || outputs.Current.Status.IsCanceled, Is.False);
                Assert.That(outputs.Next(), Is.False);
            }
            Assert.That(store.Log.TailAddress, Is.EqualTo(tail), "The continuation must not allocate or reinsert its saved source.");
            Assert.That(store.FindHashBucketEntryForKey(TestSpanByteKey.FromArray(key), out _), Is.False);
        }

        static void RemoveTag<TAllocator>(TsavoriteKV<ScanStoreFunctions, TAllocator> store, byte[] key)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            store.epoch.Resume();
            try
            {
                HashEntryInfo hei = new(store.storeFunctions.GetKeyHashCode64(TestSpanByteKey.FromArray(key)));
                Assert.That(store.FindTag(ref hei), Is.True);
                Assert.That(hei.TryElide(), Is.True);
                Assert.That(store.FindTag(ref hei), Is.False);
            }
            finally
            {
                store.epoch.Suspend();
            }
        }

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
            for (long key = 0; key < 3; ++key)
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), BitConverter.GetBytes(key));
            store.Log.Flush(wait: true);
            var beginAddress = store.Log.BeginAddress;
            using (store.hlogBase.RetainBeginAddress(beginAddress))
            {
                Assert.Throws<InvalidOperationException>(() => session.Compact(store.Log.TailAddress, compactionType, new FailingCompaction()));
            }
            Assert.That(store.Log.BeginAddress, Is.EqualTo(beginAddress), "Partially failed copies must not authorize later reclamation.");
        }

        [Test]
        public async Task DeferredTruncationKeepsItsOwnBoundary()
        {
            using var log = new NullDevice();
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
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(1L)), BitConverter.GetBytes(10L));
            var truncateUntil = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(2L)), BitConverter.GetBytes(20L));
            var logicalUntil = store.Log.TailAddress;
            store.Log.Flush(wait: true);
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
                var previousBegin = store.Log.BeginAddress;
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), BitConverter.GetBytes(key));
                store.Log.Flush(wait: true);
                var target = store.Log.TailAddress;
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
                    var retained = await registered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                    await shift.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.That(store.Log.BeginAddress, Is.EqualTo(retained));
                }
                finally
                {
                    release.Set();
                    await registration.WaitAsync(TimeSpan.FromSeconds(15));
                }
                Assert.That(store.Log.BeginAddress, Is.EqualTo(target));
            }
        }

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
            var stream = new CollectingStream(() =>
            {
                // Phase 1 is empty. This callback runs in phase 2 after its upper address has been sampled.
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
            Assert.That(beginDuringCallback, Is.EqualTo(retainedBegin), "BeginAddress must remain constrained until callbacks finish.");
            Assert.That(store.Log.BeginAddress, Is.EqualTo(compactedUntil), "Deferred compaction reclamation must run without another compaction.");

            var nextStream = new CollectingStream();
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: nextStream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.That(nextStream.records.Count, Is.EqualTo(32), "A failed stream must not retain stale callbacks or retention state.");
        }
    }
}