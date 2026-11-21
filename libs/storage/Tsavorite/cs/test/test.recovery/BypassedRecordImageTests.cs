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
    using ImageStoreFunctions = StoreFunctions<BypassedRecordImageTests.CollidingKeyComparer, DefaultRecordTriggers>;

    /// <summary>
    /// Tests that a deleted key stays deleted when one of its records was superseded after it was flushed.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>A <b>bypass</b>: an RMW, delete, or upsert that supersedes an in-memory record alone in its tag chain gives the new record the
    /// superseded record's PreviousAddress, so no chain reaches the superseded record, which is then invalidated, in memory only.</item>
    /// <item>An <b>image</b>: the bytes a flush wrote for a record. A record bypassed after its flush keeps an image that reads as live.</item>
    /// <item><b>Eliding in place</b>: a delete of a key's only record removes it from its chain and clears the hash entry.</item>
    /// </list>
    /// Without <c>RecordInfo.BypassedLiveImage</c>, a later delete elides the key's newest record in place, and the stale image becomes the
    /// key's only record that reads as live: recovery, compaction, and lookup scans bring the key back with its old value, 10.
    /// <para>Each sequence writes filler records after the key's first record, so that record is on an earlier page than any later flush
    /// starts on. A partial flush rewrites the whole sector holding FlushedUntilAddress from memory, which would otherwise overwrite the
    /// stale image with the invalidated record and hide the problem. The filler keys hash elsewhere, so the key stays alone in its
    /// chain.</para>
    /// </remarks>
    [TestFixture]
    internal class BypassedRecordImageTests : TestBase
    {
        /// <summary>The operations that follow the key's first record, once that record is flushed but still in memory.</summary>
        public enum Sequence
        {
            /// <summary>An RMW copies the record, bypassing it; a delete then deletes the copy in place.</summary>
            RmwThenDelete,

            /// <summary>A delete bypasses the record with a tombstone; an upsert bypasses the tombstone; a delete then deletes the upserted
            /// record in place.</summary>
            DeleteUpsertDelete,

            /// <summary>Control: an upsert searches only the mutable region, so it links its record in front of the flushed record rather
            /// than bypassing it; a delete then cannot elide the upserted record, whose chain continues.</summary>
            UpsertThenDelete,
        }

        /// <summary>The key that is deleted.</summary>
        const long Key = 1;

        /// <summary>A key with the same hash bucket and tag as <see cref="Key"/>, which can take its hash entry once that entry is cleared.</summary>
        const long CollidingKey = 2;

        /// <summary>The first filler key; filler keys hash normally, away from <see cref="Key"/>'s chain.</summary>
        const long FirstFillerKey = 1000;

        /// <summary>Hashes <see cref="Key"/> and <see cref="CollidingKey"/> to one bucket and tag, and every other key by its bytes.</summary>
        internal readonly struct CollidingKeyComparer : IKeyComparer
        {
            public bool Equals<TFirstKey, TSecondKey>(TFirstKey first, TSecondKey second)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => first.KeyBytes.SequenceEqual(second.KeyBytes);

            public long GetHashCode64<TKey>(TKey key) where TKey : IKey, allows ref struct
                => BitConverter.ToInt64(key.KeyBytes) is Key or CollidingKey ? 1 : SpanByteComparer.StaticGetHashCode64(key.KeyBytes);
        }

        /// <summary>Long values; RMW adds its input to the value. Upserts can be made to copy, and can run actions around the insert.</summary>
        sealed class ImageFunctions : SimpleLongSimpleFunctions
        {
            /// <summary>Whether an upsert never writes in place, so that superseding a mutable record bypasses it.</summary>
            internal bool copyUpserts;

            /// <summary>Runs in InitialWriter: after the new record is allocated, before it is inserted.</summary>
            internal Action beforeInsert;

            /// <summary>Runs in PostInitialWriter: after the new record is inserted, before the record it bypassed is invalidated.</summary>
            internal Action afterInsert;

            public ImageFunctions() : base((input, value) => value + input) { }

            public override bool InPlaceWriter(ref LogRecord logRecord, ref long input, ReadOnlySpan<byte> srcValue, ref long output, ref UpsertInfo upsertInfo)
                => !copyUpserts && base.InPlaceWriter(ref logRecord, ref input, srcValue, ref output, ref upsertInfo);

            public override bool InitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ReadOnlySpan<byte> srcValue, ref long output,
                ref UpsertInfo upsertInfo)
            {
                beforeInsert?.Invoke();
                return base.InitialWriter(ref dstLogRecord, in sizeInfo, ref input, srcValue, ref output, ref upsertInfo);
            }

            public override void PostInitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ReadOnlySpan<byte> srcValue, ref long output,
                ref UpsertInfo upsertInfo)
                => afterInsert?.Invoke();
        }

        /// <summary>Collects a lookup scan's records by key.</summary>
        sealed class CollectingScan : IScanIteratorFunctions
        {
            /// <summary>Keys and values the scan reported.</summary>
            internal readonly Dictionary<long, long> records = [];

            public bool OnStart(long beginAddress, long endAddress) => true;
            public void OnStop(bool completed, long numberOfRecords) { }
            public void OnException(Exception exception, long numberOfRecords) { }
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord record, RecordMetadata metadata, long numberOfRecords,
                out CursorRecordResult result) where TSourceLogRecord : ISourceLogRecord
            {
                records[BitConverter.ToInt64(record.Key)] = BitConverter.ToInt64(record.ValueSpan);
                result = CursorRecordResult.Accept;
                return true;
            }
        }

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown() => OnTearDown();

        /// <summary>A log device whose file survives its disposal, so that a new store can recover from it.</summary>
        static IDevice CreateDevice(string name) => Devices.CreateLogDevice(Path.Join(MethodTestDir, name));

        /// <summary>A store whose read-only region moves only when a test shifts it.</summary>
        static TsavoriteKV<ImageStoreFunctions, TAllocator> CreateStore<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory,
                IDevice log, IDevice objectLog)
            where TAllocator : IAllocator<ImageStoreFunctions>
            => new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 20,
                MutableFraction = 1,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(new CollidingKeyComparer()), factory);

        static TestSpanByteKey KeyOf(long key) => TestSpanByteKey.FromArray(BitConverter.GetBytes(key));

        /// <summary>
        /// Writes <see cref="Key"/> = 10, then filler records onto the next page, flushes both pages while keeping them in memory, and runs
        /// <paramref name="sequence"/>. Returns the address of the key's first record, whose image is stale once the sequence bypasses it.
        /// </summary>
        static long RunSequence<TAllocator>(TsavoriteKV<ImageStoreFunctions, TAllocator> store,
                BasicContext<TestSpanByteKey, long, long, Empty, ImageFunctions, ImageStoreFunctions, TAllocator> basic, Sequence sequence)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            var keyAddress = store.Log.TailAddress;
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
            for (var filler = FirstFillerKey; store.hlogBase.GetPage(store.Log.TailAddress) == store.hlogBase.GetPage(keyAddress); filler++)
                _ = basic.Upsert(KeyOf(filler), BitConverter.GetBytes(filler));
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            switch (sequence)
            {
                case Sequence.RmwThenDelete:
                    long input = 5;
                    _ = basic.RMW(KeyOf(Key), ref input);
                    _ = basic.Delete(KeyOf(Key));
                    break;
                case Sequence.DeleteUpsertDelete:
                    _ = basic.Delete(KeyOf(Key));
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(20L));
                    _ = basic.Delete(KeyOf(Key));
                    break;
                case Sequence.UpsertThenDelete:
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(20L));
                    _ = basic.Delete(KeyOf(Key));
                    break;
            }
            return keyAddress;
        }

        /// <summary>Reads <paramref name="key"/>, completing any IO.</summary>
        static (bool found, long value) Read<TAllocator>(BasicContext<TestSpanByteKey, long, long, Empty, ImageFunctions, ImageStoreFunctions, TAllocator> basic,
                long key)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            long input = 0, output = 0;
            var status = basic.Read(KeyOf(key), ref input, ref output);
            if (status.IsPending)
            {
                Assert.That(basic.CompletePendingWithOutputs(out var outputs, wait: true), Is.True);
                using (outputs)
                {
                    Assert.That(outputs.Next(), Is.True);
                    status = outputs.Current.Status;
                    output = outputs.Current.Output;
                }
            }
            return (status.Found, output);
        }

        /// <summary>The address and header of the record that <see cref="Key"/>'s hash entry points to, which must be in memory.</summary>
        static (long address, RecordInfo info) KeyChainHead<TAllocator>(TsavoriteKV<ImageStoreFunctions, TAllocator> store)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Assert.That(store.FindHashBucketEntryForKey(KeyOf(Key), out var entry), Is.True, "The deleted key's hash entry must remain.");
            return (entry.Address, store.hlogBase._wrapper.CreateLogRecord(entry.Address).Info);
        }

        /// <summary>
        /// A deleted key must not come back after recovery from a checkpoint that replays its stale image. With no index checkpoint,
        /// recovery rebuilds the hash index from the log, pointing the key's tag at each of its records whose image is valid, in address
        /// order. Garnet's log-only checkpoints between full ones are recovered this way. A full checkpoint is a control: its index
        /// already lacks the key, and recovery replays only the log after it.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="checkpointType">How the checkpoint writes the log: FoldOver flushes it, and Snapshot writes the unflushed part to a
        /// separate file.</param>
        /// <param name="sequence">The operations that delete the key.</param>
        /// <param name="fullCheckpoint">Take an index checkpoint with the log checkpoint.</param>
        [Test]
        public async Task RecoveryKeepsKeyDeleted([Values] bool objectAllocator, [Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType,
            [Values] Sequence sequence, [Values] bool fullCheckpoint)
        {
            if (objectAllocator)
                await CheckRecovery<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType, sequence, fullCheckpoint);
            else
                await CheckRecovery<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType, sequence, fullCheckpoint);
        }

        /// <summary>Runs <see cref="RecoveryKeepsKeyDeleted"/> for one allocator.</summary>
        async Task CheckRecovery<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, CheckpointType checkpointType, Sequence sequence,
                bool fullCheckpoint)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                _ = RunSequence(store, session.BasicContext, sequence);
                Assert.That(Read(session.BasicContext, Key).found, Is.False);

                // The delete leaves a tombstone in the key's chain. It is marked when the sequence bypassed the flushed record; in the
                // control, the chain continues to that record, so the tombstone needs no mark.
                var (_, head) = KeyChainHead(store);
                Assert.That(head.Tombstone, Is.True);
                Assert.That(head.BypassedLiveImage, Is.EqualTo(sequence != Sequence.UpsertThenDelete));

                (_, token) = fullCheckpoint
                    ? await store.TakeFullCheckpointAsync(checkpointType)
                    : await store.TakeHybridLogCheckpointAsync(checkpointType);
            }

            // Recover into a new store over the same files.
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                _ = fullCheckpoint ? await store.RecoverAsync(token) : await store.RecoverAsync(default, token);
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var (found, value) = Read(session.BasicContext, Key);
                Assert.That(found, Is.False, $"The deleted key was recovered with value {value}.");
                Assert.That(Read(session.BasicContext, FirstFillerKey), Is.EqualTo((true, FirstFillerKey)));
            }
        }

        /// <summary>
        /// Compaction must not copy a deleted key's stale image to the tail. It copies a record only if the key's chain holds no newer
        /// record of it; once the page is evicted, compaction reads the image as live. Without the marked tombstone, the delete cleared
        /// the key's hash entry, and with a colliding key holding that entry again, the search found no newer record and copied the image.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="compactionType">Scan or lookup compaction.</param>
        /// <param name="sequence">The operations that delete the key.</param>
        /// <param name="collidingKey">Insert <see cref="CollidingKey"/> before compacting.</param>
        [Test]
        public void CompactionKeepsKeyDeleted([Values] bool objectAllocator, [Values] CompactionType compactionType,
            [Values(Sequence.RmwThenDelete, Sequence.DeleteUpsertDelete)] Sequence sequence, [Values] bool collidingKey)
        {
            if (objectAllocator)
                CheckCompaction<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, sequence, collidingKey);
            else
                CheckCompaction<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), compactionType, sequence, collidingKey);
        }

        /// <summary>Runs <see cref="CompactionKeepsKeyDeleted"/> for one allocator.</summary>
        void CheckCompaction<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, CompactionType compactionType, Sequence sequence,
                bool collidingKey)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            using var log = CreateDevice("main.log");
            using var objectLog = CreateDevice("main.obj.log");
            using var store = CreateStore(factory, log, objectLog);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
            var basic = session.BasicContext;

            // Evict the log, so compaction reads the key's first record from its stale image.
            var keyAddress = RunSequence(store, basic, sequence);
            store.Log.FlushAndEvict(wait: true);
            var compactUntil = store.Log.TailAddress;
            if (collidingKey)
                _ = basic.Upsert(KeyOf(CollidingKey), BitConverter.GetBytes(20L));

            // Compaction covers the stale image, and must leave the key deleted and the other keys intact.
            Assert.That(session.Compact(compactUntil, compactionType), Is.GreaterThan(keyAddress));
            var (found, value) = Read(basic, Key);
            Assert.That(found, Is.False, $"Compaction brought back the deleted key with value {value}.");
            Assert.That(Read(basic, FirstFillerKey), Is.EqualTo((true, FirstFillerKey)));
            if (collidingKey)
                Assert.That(Read(basic, CollidingKey), Is.EqualTo((true, 20L)));
        }

        /// <summary>
        /// A lookup scan, as SCAN and KEYS use, must not report a deleted key from its stale image. It reports a record only if the key's
        /// chain holds no newer record of it, so it fails the same way compaction does.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="collidingKey">Insert <see cref="CollidingKey"/> before scanning.</param>
        [Test]
        public void LookupScanSkipsDeletedKey([Values] bool objectAllocator, [Values] bool collidingKey)
        {
            if (objectAllocator)
                CheckScan<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), collidingKey);
            else
                CheckScan<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), collidingKey);
        }

        /// <summary>Runs <see cref="LookupScanSkipsDeletedKey"/> for one allocator.</summary>
        void CheckScan<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, bool collidingKey)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            using var log = CreateDevice("main.log");
            using var objectLog = CreateDevice("main.obj.log");
            using var store = CreateStore(factory, log, objectLog);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());

            // Evict the log, so the scan reads the key's first record from its stale image.
            _ = RunSequence(store, session.BasicContext, Sequence.RmwThenDelete);
            store.Log.FlushAndEvict(wait: true);
            if (collidingKey)
                _ = session.BasicContext.Upsert(KeyOf(CollidingKey), BitConverter.GetBytes(20L));

            long cursor = 0;
            var scanner = new CollectingScan();
            _ = session.ScanCursor(ref cursor, long.MaxValue, scanner);
            Assert.That(scanner.records.TryGetValue(Key, out var value), Is.False, $"The scan reported the deleted key with value {value}.");
            Assert.That(scanner.records.ContainsKey(CollidingKey), Is.EqualTo(collidingKey));
            Assert.That(scanner.records.ContainsKey(FirstFillerKey), Is.True);
        }

        /// <summary>
        /// A key superseded and deleted while its records are mutable must still be elided: its bypassed record is invalidated before any
        /// flush can write it, so no image of it reads as live, and removing the deleted key from its chain spares later lookups an IO.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public void MutableBypassIsStillElided([Values] bool objectAllocator)
        {
            if (objectAllocator)
                CheckMutableBypass<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                CheckMutableBypass<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="MutableBypassIsStillElided"/> for one allocator.</summary>
        void CheckMutableBypass<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            using var log = CreateDevice("main.log");
            using var objectLog = CreateDevice("main.obj.log");
            using var store = CreateStore(factory, log, objectLog);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new() { copyUpserts = true });
            var basic = session.BasicContext;

            // The second upsert copies the key's mutable record, bypassing it, so its record is not marked.
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(11L));
            Assert.That(KeyChainHead(store).info.BypassedLiveImage, Is.False);

            // The delete elides that record in place, clearing the key's hash entry.
            _ = basic.Delete(KeyOf(Key));
            Assert.That(store.FindHashBucketEntryForKey(KeyOf(Key), out _), Is.False, "A key deleted while mutable must still be elided.");
            Assert.That(Read(basic, Key).found, Is.False);
        }

        /// <summary>
        /// A key used as a lock: set, aged into the flushed read-only region, deleted, then set and deleted repeatedly while its records are
        /// mutable. The first delete bypasses a flushed record, so its tombstone is marked; each later set bypasses the key's tombstone and
        /// inherits the mark, and each later delete leaves the set's record in the chain. So the chain holds one record of the key, its
        /// newest, and the key recovers as deleted.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public async Task LockCycleKeepsOneRecordInChain([Values] bool objectAllocator)
        {
            if (objectAllocator)
                await CheckLockCycle<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                await CheckLockCycle<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="LockCycleKeepsOneRecordInChain"/> for one allocator.</summary>
        async Task CheckLockCycle<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var basic = session.BasicContext;

                // Set the key, age it into the flushed read-only region, delete it, then set and delete it once more.
                _ = RunSequence(store, basic, Sequence.DeleteUpsertDelete);
                for (var cycle = 0; cycle < 3; ++cycle)
                {
                    // Each check finds the newest tombstone, marked, at the head of the chain with nothing behind it.
                    var (headAddress, head) = KeyChainHead(store);
                    Assert.Multiple(() =>
                    {
                        Assert.That(head.Tombstone && head.BypassedLiveImage, Is.True, $"cycle {cycle}: {head}");
                        Assert.That(head.PreviousAddress, Is.LessThan(store.Log.BeginAddress), $"cycle {cycle}: the chain must hold one record of the key");
                    });

                    // Set the key, bypassing that tombstone, and delete it again in place.
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(30L + cycle));
                    _ = basic.Delete(KeyOf(Key));
                    Assert.That(KeyChainHead(store).address, Is.GreaterThan(headAddress));
                }
                (_, token) = await store.TakeHybridLogCheckpointAsync(CheckpointType.FoldOver);
            }

            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                _ = await store.RecoverAsync(default, token);
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var (found, value) = Read(session.BasicContext, Key);
                Assert.That(found, Is.False, $"The deleted key was recovered with value {value}.");
            }
        }

        /// <summary>
        /// The mark is written with the record, so it survives recovery: the recovered tombstone stays marked, a record that bypasses it
        /// inherits the mark, and a later delete is not elided either. The key stays deleted through a second recovery.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="checkpointType">How the checkpoint writes the log.</param>
        [Test]
        public async Task MarkedTombstoneSurvivesRecovery([Values] bool objectAllocator, [Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            if (objectAllocator)
                await CheckMarkedTombstoneRecovery<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType);
            else
                await CheckMarkedTombstoneRecovery<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType);
        }

        /// <summary>Runs <see cref="MarkedTombstoneSurvivesRecovery"/> for one allocator.</summary>
        async Task CheckMarkedTombstoneRecovery<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, CheckpointType checkpointType)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                _ = RunSequence(store, session.BasicContext, Sequence.RmwThenDelete);
                (_, token) = await store.TakeHybridLogCheckpointAsync(checkpointType);
            }

            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                _ = await store.RecoverAsync(default, token);
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var basic = session.BasicContext;

                // Recovery pointed the key's hash entry at the marked tombstone.
                var (tombstoneAddress, tombstone) = KeyChainHead(store);
                Assert.That(tombstone.Tombstone && tombstone.BypassedLiveImage, Is.True, $"recovered head: {tombstone}");

                // An RMW recreates the key, bypassing the tombstone, and a delete deletes the new record in place. It stays in the chain.
                long input = 7;
                _ = basic.RMW(KeyOf(Key), ref input);
                _ = basic.Delete(KeyOf(Key));
                var (headAddress, head) = KeyChainHead(store);
                Assert.That(headAddress, Is.GreaterThan(tombstoneAddress));
                Assert.That(head.Tombstone && head.BypassedLiveImage, Is.True, $"new head: {head}");
                (_, token) = await store.TakeHybridLogCheckpointAsync(checkpointType);
            }

            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                _ = await store.RecoverAsync(default, token);
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var (found, value) = Read(session.BasicContext, Key);
                Assert.That(found, Is.False, $"The deleted key was recovered with value {value}.");
            }
        }

        /// <summary>
        /// ReadOnlyAddress can pass a mutable record while an operation bypasses it, and the new record must then be marked. Before the
        /// insert, as when the allocation refreshes the epoch, the bypassed record's flush may already have read it while valid. After the
        /// insert, the flush waits for this thread, so the mark is conservative; it is decided at the bypassed record's invalidation
        /// because a callback that refreshed the epoch before then would let that flush run.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="afterInsert">Shift ReadOnlyAddress after the new record is inserted rather than before.</param>
        [Test]
        public void MarksBypassWhenReadOnlyPassesTheSource([Values] bool objectAllocator, [Values] bool afterInsert)
        {
            if (objectAllocator)
                CheckReadOnlyDuringBypass<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), afterInsert);
            else
                CheckReadOnlyDuringBypass<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), afterInsert);
        }

        /// <summary>Runs <see cref="MarksBypassWhenReadOnlyPassesTheSource"/> for one allocator.</summary>
        void CheckReadOnlyDuringBypass<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, bool afterInsert)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            using var log = CreateDevice("main.log");
            using var objectLog = CreateDevice("main.obj.log");
            using var store = CreateStore(factory, log, objectLog);
            var functions = new ImageFunctions { copyUpserts = true };
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(functions);
            var basic = session.BasicContext;
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
            var sourceAddress = KeyChainHead(store).address;

            // During the next upsert, another thread shifts ReadOnlyAddress past the key's mutable record. This thread's epoch holds back
            // the flush that the shift starts; the shifting thread does not wait for it.
            void ShiftReadOnly()
            {
                var shifter = new Thread(() => store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: false));
                shifter.Start();
                shifter.Join();
            }
            if (afterInsert)
                functions.afterInsert = ShiftReadOnly;
            else
                functions.beforeInsert = ShiftReadOnly;

            // The upsert copies the record, bypassing it; the record it inserts must be marked.
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(11L));
            functions.beforeInsert = functions.afterInsert = null;
            Assert.That(sourceAddress, Is.LessThan(store.Log.ReadOnlyAddress));
            var (headAddress, head) = KeyChainHead(store);
            Assert.That(headAddress, Is.GreaterThan(sourceAddress));
            Assert.That(head.BypassedLiveImage, Is.True);
        }
    }
}