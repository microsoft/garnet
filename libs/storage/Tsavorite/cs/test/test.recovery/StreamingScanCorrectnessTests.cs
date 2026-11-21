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
    /// Tests that lookup scans, streaming checkpoints and compaction report each key's right version when records in their range have
    /// been elided, sealed or invalidated, when a key's hash-index tag is absent, and when compaction runs during a streaming checkpoint.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>A <b>lookup scan</b> reports a record only if no newer record of its key lies between it and the scan's bound, its maxAddress.
    /// A <c>ScanCursor</c> with a maxAddress, <c>IterateLookupSnapshot</c>, and streaming checkpoint phase 2 are bounded lookup scans.</item>
    /// <item>An update that does not change a record in place copies it to the tail and <b>seals</b> the source, which stays valid. If the
    /// source was the only record in its tag chain and no checkpoint freezes it, the update instead <b>elides</b> it: it removes the source
    /// from the chain and marks it sealed and invalid. An in-place delete of a chain's only record makes it a tombstone, then elides it,
    /// removing the chain's hash-index entry.</item>
    /// <item><see cref="CopyOnlyFunctions"/> makes every upsert copy, and <see cref="ScanKeyComparer"/> can put every key in one tag chain, so
    /// the tests choose which records are elided and which keys share a hash-index entry.</item>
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
            /// <summary>Whether keys get their own hash chains; colliding keys can hold the hash slot of a deleted key.</summary>
            readonly bool distinct = distinct;

            public bool Equals<TFirstKey, TSecondKey>(TFirstKey first, TSecondKey second)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => first.KeyBytes.SequenceEqual(second.KeyBytes);

            public long GetHashCode64<TKey>(TKey key) where TKey : IKey, allows ref struct
                => distinct ? SpanByteComparer.StaticGetHashCode64(key.KeyBytes) : 1;
        }

        /// <summary>Collects a lookup scan's records by key.</summary>
        /// <param name="onStart">Runs from <see cref="OnStart"/>. <c>IterateLookupSnapshot</c> calls that after sampling its bound, so
        /// writes made here land past the bound.</param>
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

        /// <summary>Upsert functions that never write in place, so every update of an existing key copies it to the tail and seals or
        /// elides the source.</summary>
        sealed class CopyOnlyFunctions : SpanByteFunctions<Empty>
        {
            public override bool InPlaceWriter(ref LogRecord logRecord, ref PinnedSpanByte input, ReadOnlySpan<byte> src,
                ref SpanByteAndMemory output, ref UpsertInfo upsertInfo) => false;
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
        /// A bounded lookup scan and a streaming checkpoint must not report a deleted key's elided records once another key holds the deleted
        /// key's hash-index entry. Following that entry finds no newer record of the deleted key in the scan's range, and the deleted key has
        /// no record past the bound, so the scan must skip them; reporting them would return a deleted key, and fields its elision released.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="largeKey">Use a key longer than eight bytes. The object allocator keeps its 2048-byte key out of line, in an overflow
        /// allocation that elision releases; the span-byte allocator keeps its 256-byte key inline.</param>
        /// <param name="evict">Flush and evict the log before scanning, so that the records are read from disk.</param>
        [Test]
        public void BoundedLookupSkipsElidedRecords([Values] bool objectAllocator, [Values] bool largeKey, [Values] bool evict)
        {
            if (objectAllocator)
                CheckElidedRecords<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), largeKey ? 2048 : sizeof(long), evict);
            else
                CheckElidedRecords<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), largeKey ? 256 : sizeof(long), evict);
        }

        /// <summary>Runs <see cref="BoundedLookupSkipsElidedRecords"/> for one allocator.</summary>
        void CheckElidedRecords<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, int keyLength, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            // Every key shares one tag chain (distinct: false), so all keys use the same hash-index entry.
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

            // Key 1 is written twice. The second write copies the key's only record, eliding the 10-record. The delete makes the 11-record
            // a tombstone and elides it too, removing the chain's hash-index entry; key 2's insert then creates that entry again.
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

            // A scan bounded at the tail must report only key 2.
            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, store.Log.TailAddress, maxAddress: store.Log.TailAddress);
            Assert.That(scanner.records, Is.EquivalentTo(new Dictionary<long, long> { [2] = 20 }));

            // So must a streaming checkpoint: phase 1 streams the log if it was evicted, as the read-only region then covers it all, and
            // phase 2 streams it otherwise.
            var stream = new CollectingStream();
            _ = store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15)).GetAwaiter().GetResult();
            Assert.That(stream.records, Is.EquivalentTo(scanner.records));
        }

        /// <summary>
        /// A bounded lookup scan must report a key's latest record at the bound even after an update past the bound sealed it. Older records
        /// of its tag chain precede that record, so the update seals it but does not elide it, and it stays valid.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="evict">Flush and evict the log before scanning, so that the records are read from disk.</param>
        [Test]
        public void BoundedLookupRetainsSealedValidVersion([Values] bool objectAllocator, [Values] bool evict)
        {
            if (objectAllocator)
                CheckSealedVersion<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), evict);
            else
                CheckSealedVersion<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), evict);
        }

        /// <summary>Runs <see cref="BoundedLookupRetainsSealedValidVersion"/> for one allocator.</summary>
        void CheckSealedVersion<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            // Every key shares one tag chain (distinct: false).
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

            // Key 2's record and key 1's 9-record come first in the chain, so each later update of key 1 seals its source but does not
            // elide it. The 10-record is key 1's latest record at the bound.
            _ = basic.Upsert(TestSpanByteKey.FromArray(otherKey), BitConverter.GetBytes(20L));
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(9L));
            var originalAddress = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var bound = store.Log.TailAddress;

            // Past the bound, an update copies key 1 again and seals the 10-record, which must stay valid.
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), new byte[256]);
            var original = store.hlogBase._wrapper.CreateLogRecord(originalAddress);
            Assert.That(original.Info.Valid && original.Info.SkipOnScan, Is.True);
            if (evict)
                store.Log.FlushAndEvict(wait: true);

            // At the bound, key 1's value is 10 and key 2's is 20.
            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, bound, maxAddress: bound);
            Assert.That(scanner.records, Is.EquivalentTo(new Dictionary<long, long> { [1] = 10, [2] = 20 }));
        }

        /// <summary>
        /// A bounded lookup scan must report a key whose only record in its range was elided, by an update made after the scan sampled its
        /// bound. The key existed at the bound and still exists past it; reporting it is what slot migration and <c>IterateLookupSnapshot</c>'s
        /// callers, such as KEYS, need.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="snapshot">Scan with <c>IterateLookupSnapshot</c>, which samples its own bound, rather than with a bounded
        /// <c>ScanCursor</c>.</param>
        /// <param name="evict">Flush and evict the log after the update, so that the scan reads the elided record from disk.</param>
        [Test]
        public void BoundedLookupReportsKeyElidedAfterBound([Values] bool objectAllocator, [Values] bool snapshot, [Values] bool evict)
        {
            if (objectAllocator)
                CheckKeyElidedAfterBound<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), snapshot, evict);
            else
                CheckKeyElidedAfterBound<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), snapshot, evict);
        }

        /// <summary>Runs <see cref="BoundedLookupReportsKeyElidedAfterBound"/> for one allocator.</summary>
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

            // Key 1's 10-record is the only record in the log, and so the only record of its tag chain.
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

            // IterateLookupSnapshot samples its bound before calling OnStart; a ScanCursor's bound is sampled here before the update.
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

            // Only the key is checked: these callers use the reported key, not the elided record's value.
            Assert.That(scanner.records.Keys, Is.EquivalentTo([1L]), "A key live past the bound must be reported.");
        }

        /// <summary>
        /// A bounded lookup scan must not report an invalid record that is not sealed, even when its key has a record past the bound. Such a
        /// record is not a version of its key: recovery, for example, leaves a record it discards in this state.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public void BoundedLookupSkipsUnsealedInvalidRecord([Values] bool objectAllocator)
        {
            if (objectAllocator)
                CheckUnsealedInvalidRecord<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                CheckUnsealedInvalidRecord<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="BoundedLookupSkipsUnsealedInvalidRecord"/> for one allocator.</summary>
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

            // Model a record that recovery discards: recovery clears Sealed on each page it loads into memory, then invalidates the
            // records of the version it discards.
            store.hlogBase._wrapper.CreateLogRecord(discardedAddress).InfoRef.SetInvalid();

            // Past the bound, the upsert inserts a new record of key 1, leaving the discarded record invalid and not sealed.
            var bound = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(11L));
            var discarded = store.hlogBase._wrapper.CreateLogRecord(discardedAddress).Info;
            Assert.That(discarded.Invalid && !discarded.IsSealed, Is.True);

            // The scan must skip the discarded record although key 1 now has a record past the bound.
            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner, bound, maxAddress: bound);
            Assert.That(scanner.records, Is.Empty, "An invalid unsealed record must not be reported, even if its key has a record past the bound.");
        }

        /// <summary>
        /// A streaming checkpoint must not stream a key deleted in its version, even when the key is re-created during phase 2. The re-created
        /// record lies past phase 2's bound, the tail it sampled, so it belongs to the next version and is not streamed. Other bounded lookup
        /// scans report an elided record whose key has a record past their bound, because such a key existed at the bound. Phase 2 must not:
        /// here the elided record holds the key's value from before the delete, so reporting it would stream a deleted key.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public async Task StreamingSkipsElidedRecordOfKeyRecreatedAfterSample([Values] bool objectAllocator)
        {
            if (objectAllocator)
                await CheckRecreatedKey<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                await CheckRecreatedKey<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="StreamingSkipsElidedRecordOfKeyRecreatedAfterSample"/> for one allocator.</summary>
        async Task CheckRecreatedKey<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            // Each key has its own tag chain (distinct: true), so key 1's chain holds only key 1's records.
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

            // Key 0 is written first, so phase 2 streams it first, and its callback below runs before phase 2 reaches key 1's records.
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(0L)), BitConverter.GetBytes(100L));

            // Key 1 is written as 5, then 6, then deleted, all before the checkpoint:
            // - writing 6 copies the 5-record, its chain's only record, and so elides it: it is sealed and invalid but not a tombstone,
            //   and still holds 5;
            // - the delete makes the 6-record a tombstone and elides it too, removing key 1's hash-index entry.
            var preDeleteAddress = store.Log.TailAddress;
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(5L));
            _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(6L));
            _ = session.BasicContext.Delete(TestSpanByteKey.FromArray(key));
            var preDelete = store.hlogBase._wrapper.CreateLogRecord(preDeleteAddress).Info;
            Assert.That(preDelete.Invalid && preDelete.IsSealed && !preDelete.Tombstone, Is.True, "The update must elide the first record.");

            // Key 0's callback re-creates key 1 as 1, past phase 2's bound. When phase 2 then reaches the 5-record, key 1 has a record past
            // the bound, so a scan that reported elided records of such keys would stream key 1 as 5. Phase 2 skips every invalid record.
            var stream = new CollectingStream(() =>
            {
                Assert.That(store.stateMachineDriver.SystemState.Phase, Is.EqualTo(Phase.IN_PROGRESS), "The key must be re-created during phase 2.");
                _ = session.BasicContext.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(1L));
            });
            _ = await store.TakeFullCheckpointAsync(CheckpointType.StreamingSnapshot, streamingSnapshotIteratorFunctions: stream)
                .AsTask().WaitAsync(TimeSpan.FromSeconds(15));

            // In the checkpoint's version only key 0 exists.
            Assert.That(stream.records, Is.EquivalentTo(new Dictionary<long, long> { [0] = 100 }),
                "A key deleted before the checkpoint must not be streamed with its pre-delete value.");
        }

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
        /// Compaction must skip a record whose key has no hash-index entry (its tag is absent). No lookup can reach that record, so copying it
        /// to the tail would make its key readable again; inserting the copy would also need the absent entry.
        /// </summary>
        /// <param name="compactionType">Scan or lookup compaction.</param>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="evict">Evict the log before compacting, so that compaction reads its range from disk.</param>
        [Test]
        public void CompactionSkipsMissingTag([Values] CompactionType compactionType, [Values] bool objectAllocator, [Values] bool evict)
        {
            if (objectAllocator)
                CheckCompactionMissingTag<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, evict);
            else
                CheckCompactionMissingTag<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, evict);
        }

        /// <summary>Runs <see cref="CompactionSkipsMissingTag"/> for one allocator.</summary>
        void CheckCompactionMissingTag<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory, CompactionType compactionType, bool evict)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            // Each key has its own tag chain (distinct: true).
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

            // Key 1's record is the only record below compactUntil; key 2's lies above it, outside the compacted range. Compaction needs
            // its range read-only, so the log is flushed, and evicted when compaction must read the range from disk.
            var key = BitConverter.GetBytes(1L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var compactUntil = store.Log.TailAddress;
            var survivingKey = BitConverter.GetBytes(2L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(survivingKey), BitConverter.GetBytes(20L));
            if (evict)
                store.Log.FlushAndEvict(wait: true);
            else
                store.Log.Flush(wait: true);

            // Remove key 1's hash-index entry. Its record stays in the log, valid and not a tombstone, so compaction's scan supplies it.
            RemoveTag(store, key);
            using (var iter = store.Log.Scan(store.Log.BeginAddress, compactUntil))
            {
                Assert.That(iter.GetNext(), Is.True);
                Assert.That(iter.Info.Invalid || iter.Info.Tombstone, Is.False,
                    "The test needs a non-tombstone scan record whose tag is absent.");
            }

            // Compaction must finish the range without copying key 1's record to the tail or re-creating its entry.
            var tail = store.Log.TailAddress;
            Assert.That(session.Compact(compactUntil, compactionType), Is.EqualTo(compactUntil));
            Assert.That(store.Log.BeginAddress, Is.EqualTo(compactUntil));
            Assert.That(store.Log.TailAddress, Is.EqualTo(tail), "Compaction must not reinsert the unreachable source.");
            Assert.That(store.FindHashBucketEntryForKey(TestSpanByteKey.FromArray(key), out _), Is.False);
            long input = 0, output = 0;
            Assert.That(basic.Read(TestSpanByteKey.FromArray(key), ref input, ref output).Found, Is.False);

            // Key 2, outside the compacted range, keeps its value; reading it needs IO if the log was evicted.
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

        /// <summary>
        /// A compaction copy whose search for a newer record of its key needs IO must finish without inserting when the key's hash-index
        /// entry disappears during that IO. The copy's saved source is then unreachable, as in <see cref="CompactionSkipsMissingTag"/>.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public void PendingCompactionSkipsMissingTag([Values] bool objectAllocator)
        {
            if (objectAllocator)
                CheckPendingCompactionMissingTag<ObjectAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                CheckPendingCompactionMissingTag<SpanByteAllocator<ScanStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="PendingCompactionSkipsMissingTag"/> for one allocator.</summary>
        void CheckPendingCompactionMissingTag<TAllocator>(Func<AllocatorSettings, ScanStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ScanStoreFunctions>
        {
            // Every key shares one tag chain (distinct: false).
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

            // The chain holds key 1's record, then key 2's at its head; both are evicted to disk.
            var key = BitConverter.GetBytes(1L);
            _ = basic.Upsert(TestSpanByteKey.FromArray(key), BitConverter.GetBytes(10L));
            var sourceEnd = store.Log.TailAddress;
            _ = basic.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(2L)), BitConverter.GetBytes(20L));
            store.Log.FlushAndEvict(wait: true);

            // Copying key 1's record first searches its chain for a newer record of key 1. The chain's head, key 2's record, is on disk,
            // so the copy goes pending.
            using var iter = store.Log.Scan(store.Log.BeginAddress, sourceEnd);
            Assert.That(iter.GetNext(), Is.True);
            var source = (ISourceLogRecord)iter;
            Assert.That(basic.CompactionCopyToTail(in source, iter.CurrentAddress, iter.NextAddress).IsPending, Is.True,
                "The colliding disk record must force the conditional copy to search through IO.");

            // Model the tag disappearing after the liveness search has gone pending, without changing its saved source. The continuation
            // must then complete without error, allocate nothing, and leave the entry absent.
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

        /// <summary>Removes the hash-index entry of <paramref name="key"/>'s tag, leaving its records in the log. When keys share one tag chain,
        /// this removes the entry for all of them.</summary>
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