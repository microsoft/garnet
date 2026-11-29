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
    /// Tests that a deleted key stays deleted when one of its records was superseded or deleted after it was flushed.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>A <b>bypass</b>: an RMW, delete, or upsert that supersedes an in-memory record alone in its tag chain gives the new record the
    /// superseded record's PreviousAddress, so no chain reaches the superseded record, which is then invalidated, in memory only.</item>
    /// <item>An <b>image</b>: the bytes a flush wrote for a record. A record invalidated or tombstoned in memory after its flush keeps an
    /// image that reads as live.</item>
    /// <item><b>Eliding in place</b>: a delete of a key's only record, or an RMW that deletes it with nothing to replace it, tombstones
    /// the record in memory, removes it from its chain, and clears the hash entry.</item>
    /// </list>
    /// Tsavorite bypasses or elides only a record at or above ReadOnlyAddress, which no flush has written yet, and checks again just before it
    /// does, in case a callback refreshed the operation's epoch. A flushed record stays in its chain behind the record that supersedes it, so
    /// recovery, compaction, and lookup scans, which skip a record only if its key has a newer one, find that newer record. Were the flushed
    /// record bypassed or elided instead, its stale image would become the key's only record that reads as live once the key's newer records
    /// were elided, and all three would bring the key back with its old value, 10.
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
            /// <summary>An RMW copies the record, and a delete then deletes the copy in place. Had the RMW bypassed the flushed record,
            /// the delete would elide the copy.</summary>
            RmwThenDelete,

            /// <summary>A delete supersedes the record with a tombstone, an upsert supersedes the tombstone, and a delete then deletes the
            /// upserted record in place. Had the first delete bypassed the flushed record, the upsert would bypass the tombstone, and the
            /// last delete would elide the upserted record.</summary>
            DeleteUpsertDelete,

            /// <summary>Control: an upsert searches only the mutable region, so it links its record in front of the flushed record rather
            /// than bypassing it; a delete then cannot elide the upserted record, whose chain continues.</summary>
            UpsertThenDelete,

            /// <summary>An RMW deletes the record with <see cref="RMWAction.ExpireAndStop"/>, as Garnet's DELIFGREATER, DELIFEQ, and DELEX
            /// do when their condition holds, so nothing replaces it. Eliding the flushed record in place would clear the key's hash
            /// entry.</summary>
            ExpireAndStop,

            /// <summary>An RMW expires the record with <see cref="RMWAction.ExpireAndResume"/>, and its initial update then declines to
            /// create a new one, as Garnet's SET XX does for an expired key, so nothing replaces it. Eliding the flushed record in place
            /// would clear the key's hash entry.</summary>
            ExpireAndResume,
        }

        /// <summary>The operation that supersedes the key's mutable record in <see cref="ReadOnlyShiftDuringBypassKeepsKeyDeleted"/>, with
        /// the callbacks that run before and after it inserts its new record.</summary>
        public enum BypassingOperation
        {
            /// <summary>An upsert writes a new record: InitialWriter, then PostInitialWriter.</summary>
            Upsert,

            /// <summary>An RMW copies the record: CopyUpdater, then PostCopyUpdater.</summary>
            Rmw,

            /// <summary>A delete writes a tombstone: InitialDeleter, then PostInitialDeleter.</summary>
            Delete,
        }

        /// <summary>The key that is deleted.</summary>
        const long Key = 1;

        /// <summary>A key with the same hash bucket and tag as <see cref="Key"/>, which can take its hash entry once that entry is cleared.</summary>
        const long CollidingKey = 2;

        /// <summary>The first filler key; filler keys hash normally, away from <see cref="Key"/>'s chain.</summary>
        const long FirstFillerKey = 1000;

        /// <summary>An RMW input for which <see cref="ImageFunctions"/> asks for <see cref="RMWAction.ExpireAndStop"/>.</summary>
        const long ExpireAndStopInput = long.MinValue;

        /// <summary>An RMW input for which <see cref="ImageFunctions"/> asks for <see cref="RMWAction.ExpireAndResume"/> and then declines
        /// the initial update.</summary>
        const long ExpireAndResumeInput = long.MinValue + 1;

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

        /// <summary>
        /// Long values; RMW adds its input to the value, except for the inputs that expire the record. Updates can be made to write new
        /// records, and actions can run around the insert of a new record.
        /// </summary>
        sealed class ImageFunctions : SimpleLongSimpleFunctions
        {
            /// <summary>Whether upserts, RMWs, and deletes never update a record in place, so that superseding a mutable record writes a
            /// new record, which bypasses it if it is alone in its chain.</summary>
            internal bool noInPlaceUpdates;

            /// <summary>Runs after the new record is allocated, before it is inserted: in InitialWriter, CopyUpdater, and
            /// InitialDeleter.</summary>
            internal Action beforeInsert;

            /// <summary>Runs after the new record is inserted, before the record it bypassed is invalidated: in PostInitialWriter,
            /// PostCopyUpdater, and PostInitialDeleter.</summary>
            internal Action afterInsert;

            /// <summary>Runs in NeedCopyUpdate when it asks to expire the record: after CanElide has accepted the record for elision, and
            /// before the RMW deletes it in place.</summary>
            internal Action beforeExpire;

            public ImageFunctions() : base((input, value) => value + input) { }

            public override bool InPlaceWriter(ref LogRecord logRecord, ref long input, ReadOnlySpan<byte> srcValue, ref long output, ref UpsertInfo upsertInfo)
                => !noInPlaceUpdates && base.InPlaceWriter(ref logRecord, ref input, srcValue, ref output, ref upsertInfo);

            public override bool InitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ReadOnlySpan<byte> srcValue, ref long output,
                ref UpsertInfo upsertInfo)
            {
                beforeInsert?.Invoke();
                return base.InitialWriter(ref dstLogRecord, in sizeInfo, ref input, srcValue, ref output, ref upsertInfo);
            }

            public override void PostInitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ReadOnlySpan<byte> srcValue, ref long output,
                ref UpsertInfo upsertInfo)
                => afterInsert?.Invoke();

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref long input, ref long output, ref RMWInfo rmwInfo)
                => !noInPlaceUpdates && base.InPlaceUpdater(ref logRecord, ref input, ref output, ref rmwInfo);

            public override bool NeedCopyUpdate<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref long input, ref long output, ref RMWInfo rmwInfo)
            {
                if (input is not (ExpireAndStopInput or ExpireAndResumeInput))
                    return base.NeedCopyUpdate(in srcLogRecord, ref input, ref output, ref rmwInfo);
                beforeExpire?.Invoke();
                rmwInfo.Action = input == ExpireAndStopInput ? RMWAction.ExpireAndStop : RMWAction.ExpireAndResume;
                return false;
            }

            public override bool NeedInitialUpdate<TKey>(TKey key, ref long input, ref long output, ref RMWInfo rmwInfo)
                => input != ExpireAndResumeInput && base.NeedInitialUpdate(key, ref input, ref output, ref rmwInfo);

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input,
                ref long output, ref RMWInfo rmwInfo)
            {
                beforeInsert?.Invoke();
                return base.CopyUpdater(in srcLogRecord, ref dstLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
            }

            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input,
                ref long output, ref RMWInfo rmwInfo)
            {
                afterInsert?.Invoke();
                return base.PostCopyUpdater(in srcLogRecord, ref dstLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
            }

            public override bool InPlaceDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
                => !noInPlaceUpdates && base.InPlaceDeleter(ref dstLogRecord, ref deleteInfo);

            public override bool InitialDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
            {
                beforeInsert?.Invoke();
                return base.InitialDeleter(ref dstLogRecord, ref deleteInfo);
            }

            public override void PostInitialDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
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

        /// <summary>Writes filler records until the tail leaves the page that holds <paramref name="address"/>.</summary>
        static void WriteFillersPastPageOf<TAllocator>(TsavoriteKV<ImageStoreFunctions, TAllocator> store,
                BasicContext<TestSpanByteKey, long, long, Empty, ImageFunctions, ImageStoreFunctions, TAllocator> basic, long address)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            for (var filler = FirstFillerKey; store.hlogBase.GetPage(store.Log.TailAddress) == store.hlogBase.GetPage(address); filler++)
                _ = basic.Upsert(KeyOf(filler), BitConverter.GetBytes(filler));
        }

        /// <summary>
        /// Writes <see cref="Key"/> = 10, then filler records onto the next page, flushes both pages while keeping them in memory, and runs
        /// <paramref name="sequence"/>. Returns the address of the key's first record, whose image is stale once the sequence supersedes it.
        /// </summary>
        static long RunSequence<TAllocator>(TsavoriteKV<ImageStoreFunctions, TAllocator> store,
                BasicContext<TestSpanByteKey, long, long, Empty, ImageFunctions, ImageStoreFunctions, TAllocator> basic, Sequence sequence)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
            var keyAddress = KeyChainHead(store).address;
            WriteFillersPastPageOf(store, basic, keyAddress);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            switch (sequence)
            {
                case Sequence.RmwThenDelete:
                    {
                        long input = 5;
                        _ = basic.RMW(KeyOf(Key), ref input);
                        _ = basic.Delete(KeyOf(Key));
                        break;
                    }
                case Sequence.DeleteUpsertDelete:
                    _ = basic.Delete(KeyOf(Key));
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(20L));
                    _ = basic.Delete(KeyOf(Key));
                    break;
                case Sequence.UpsertThenDelete:
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(20L));
                    _ = basic.Delete(KeyOf(Key));
                    break;
                case Sequence.ExpireAndStop:
                case Sequence.ExpireAndResume:
                    {
                        var input = sequence == Sequence.ExpireAndStop ? ExpireAndStopInput : ExpireAndResumeInput;
                        _ = basic.RMW(KeyOf(Key), ref input);
                        break;
                    }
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

        /// <summary>The in-memory records of <see cref="Key"/>'s chain, newest first; empty if the key's hash entry is clear.</summary>
        static List<(long address, RecordInfo info)> KeyChain<TAllocator>(TsavoriteKV<ImageStoreFunctions, TAllocator> store)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            List<(long address, RecordInfo info)> chain = [];
            if (store.FindHashBucketEntryForKey(KeyOf(Key), out var entry))
            {
                for (var address = entry.Address; address >= store.Log.HeadAddress; address = chain[^1].info.PreviousAddress)
                    chain.Add((address, store.hlogBase._wrapper.CreateLogRecord(address).Info));
            }
            return chain;
        }

        /// <summary>Describes a chain from <see cref="KeyChain"/> for an assertion message.</summary>
        static string Describe(List<(long address, RecordInfo info)> chain)
            => chain.Count == 0 ? "the hash entry is clear" : string.Join(" -> ", chain.ConvertAll(record => $"{record.address} [{record.info}]"));

        /// <summary>
        /// Asserts that <paramref name="chain"/>, from <see cref="KeyChain"/>, starts with a tombstone and reaches the record at
        /// <paramref name="keyAddress"/>, so that record was neither bypassed nor elided.
        /// </summary>
        static void AssertKeptBehindTombstone(List<(long address, RecordInfo info)> chain, long keyAddress, string when)
            => Assert.That(chain.Count > 0 && chain[0].info.Tombstone && chain.Exists(record => record.address == keyAddress), Is.True,
                $"{when}, the key's chain must start with a tombstone and reach the record at {keyAddress}; it is {Describe(chain)}");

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
            long keyAddress;
            List<(long address, RecordInfo info)> chain;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                keyAddress = RunSequence(store, session.BasicContext, sequence);
                Assert.That(Read(session.BasicContext, Key).found, Is.False);

                // The chain is checked after recovery, so that a failure first shows whether the key came back.
                chain = KeyChain(store);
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

            // The sequence's last operation left a tombstone at the head of the key's chain, with the flushed record still behind it.
            AssertKeptBehindTombstone(chain, keyAddress, "Before the checkpoint");
        }

        /// <summary>
        /// Compaction must not copy a deleted key's stale image to the tail. It copies a record only if the key's chain holds no newer
        /// record of it; once the page is evicted, compaction reads the image as live. Had the flushed record been bypassed or elided, the
        /// key's hash entry would be clear, or held by a colliding key, so the search would find no newer record and copy the image.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="compactionType">Scan or lookup compaction.</param>
        /// <param name="sequence">The operations that delete the key.</param>
        /// <param name="collidingKey">Insert <see cref="CollidingKey"/> before compacting.</param>
        [Test]
        public void CompactionKeepsKeyDeleted([Values] bool objectAllocator, [Values] CompactionType compactionType,
            [Values(Sequence.RmwThenDelete, Sequence.DeleteUpsertDelete, Sequence.ExpireAndStop, Sequence.ExpireAndResume)] Sequence sequence,
            [Values] bool collidingKey)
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
        /// chain holds no newer record of it, so it would fail the same way compaction would.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="sequence">The operations that delete the key.</param>
        /// <param name="collidingKey">Insert <see cref="CollidingKey"/> before scanning.</param>
        [Test]
        public void LookupScanSkipsDeletedKey([Values] bool objectAllocator,
            [Values(Sequence.RmwThenDelete, Sequence.DeleteUpsertDelete, Sequence.ExpireAndStop, Sequence.ExpireAndResume)] Sequence sequence,
            [Values] bool collidingKey)
        {
            if (objectAllocator)
                CheckScan<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), sequence, collidingKey);
            else
                CheckScan<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), sequence, collidingKey);
        }

        /// <summary>Runs <see cref="LookupScanSkipsDeletedKey"/> for one allocator.</summary>
        void CheckScan<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, Sequence sequence, bool collidingKey)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            using var log = CreateDevice("main.log");
            using var objectLog = CreateDevice("main.obj.log");
            using var store = CreateStore(factory, log, objectLog);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());

            // Evict the log, so the scan reads the key's first record from its stale image.
            _ = RunSequence(store, session.BasicContext, sequence);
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
            var functions = new ImageFunctions { noInPlaceUpdates = true };
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(functions);
            var basic = session.BasicContext;

            // The second upsert copies the key's mutable record and bypasses it, so nothing follows the copy in the key's chain.
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
            _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(11L));
            Assert.That(KeyChainHead(store).info.PreviousAddress, Is.LessThan(store.Log.BeginAddress), "A mutable record must still be bypassed.");

            // The delete elides the copy in place, clearing the key's hash entry.
            functions.noInPlaceUpdates = false;
            _ = basic.Delete(KeyOf(Key));
            Assert.That(store.FindHashBucketEntryForKey(KeyOf(Key), out _), Is.False, "A key deleted while mutable must still be elided.");
            Assert.That(Read(basic, Key).found, Is.False);
        }

        /// <summary>
        /// A key used as a lock: set, aged into the flushed read-only region, deleted, then set and deleted repeatedly while its records are
        /// mutable. The first delete leaves the flushed record in the chain, behind its tombstone. Every later record of the key then links
        /// to an earlier valid record, so none can be bypassed or elided, and each set adds a record to the chain until BeginAddress passes
        /// the key's older records; that is the cost of keeping a flushed record. The key reads and recovers as deleted throughout.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        [Test]
        public async Task LockCycleKeepsReadOnlyRecordInChain([Values] bool objectAllocator)
        {
            if (objectAllocator)
                await CheckLockCycle<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
            else
                await CheckLockCycle<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions));
        }

        /// <summary>Runs <see cref="LockCycleKeepsReadOnlyRecordInChain"/> for one allocator.</summary>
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

                // Set the key, age it into the flushed read-only region, delete it, then set and delete it once more. The chain then holds
                // the set's record, deleted in place, the first delete's tombstone, and the flushed record.
                var keyAddress = RunSequence(store, basic, Sequence.DeleteUpsertDelete);
                for (var cycle = 0; cycle < 3; ++cycle)
                {
                    var chain = KeyChain(store);
                    Assert.Multiple(() =>
                    {
                        AssertKeptBehindTombstone(chain, keyAddress, $"In cycle {cycle}");
                        Assert.That(chain, Has.Count.EqualTo(3 + cycle), $"cycle {cycle}: each set adds one record to the chain: {Describe(chain)}");
                    });

                    // Set the key, which writes a record linked to the tombstone, and delete it again in place.
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(30L + cycle));
                    _ = basic.Delete(KeyOf(Key));
                    Assert.That(Read(basic, Key).found, Is.False, $"cycle {cycle}");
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
        /// Recovery rebuilds the key's chain from the log, so the flushed record stays behind the recovered tombstone. A record that
        /// recreates the key after recovery links to that tombstone, a delete of it in place leaves it in the chain, and the key stays
        /// deleted through a second recovery.
        /// </summary>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="checkpointType">How the checkpoint writes the log.</param>
        [Test]
        public async Task RetainedChainSurvivesRecovery([Values] bool objectAllocator, [Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
            if (objectAllocator)
                await CheckRetainedChainRecovery<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType);
            else
                await CheckRetainedChainRecovery<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), checkpointType);
        }

        /// <summary>Runs <see cref="RetainedChainSurvivesRecovery"/> for one allocator.</summary>
        async Task CheckRetainedChainRecovery<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, CheckpointType checkpointType)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            long keyAddress;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                keyAddress = RunSequence(store, session.BasicContext, Sequence.RmwThenDelete);
                (_, token) = await store.TakeHybridLogCheckpointAsync(checkpointType);
            }

            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                _ = await store.RecoverAsync(default, token);
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(new());
                var basic = session.BasicContext;

                // Recovery pointed the key's hash entry at the tombstone, whose chain still reaches the flushed record.
                var recovered = KeyChain(store);
                AssertKeptBehindTombstone(recovered, keyAddress, "After recovery");

                // An RMW recreates the key with a record linked to the tombstone, and a delete deletes that record in place. It stays in
                // the chain.
                long input = 7;
                _ = basic.RMW(KeyOf(Key), ref input);
                _ = basic.Delete(KeyOf(Key));
                var chain = KeyChain(store);
                AssertKeptBehindTombstone(chain, keyAddress, "After the delete");
                Assert.That(chain.Count > 1 && chain[1].address == recovered[0].address, Is.True,
                    $"The new record must link to the recovered tombstone at {recovered[0].address}; the chain is {Describe(chain)}");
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
        /// ReadOnlyAddress can pass a mutable record while an operation that is to bypass it runs. If it passes before the new record is
        /// inserted, the record's flush may already have written it while valid, so the operation must link its new record to it instead of
        /// bypassing it. Here the operation's own thread shifts ReadOnlyAddress and waits for that flush, as an epoch refresh would let it
        /// run. Had the operation bypassed the record, a delete of the key's newest record in place would elide it, and the stale image would
        /// become the key's only record that reads as live. If ReadOnlyAddress passes after the insert, here by another thread, its flush
        /// waits for the operation's thread, which refreshes its epoch only after invalidating the bypassed record; so the bypass stands, and
        /// the key is elided as before.
        /// </summary>
        /// <remarks>
        /// TryAllocateRecord retries an operation whose allocation refreshed the epoch, so only a callback can bring the operation to its
        /// insert with a refreshed epoch, and callbacks must not refresh it. The test's callbacks shift ReadOnlyAddress to emulate one that
        /// did.
        /// </remarks>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="operation">The operation that supersedes the key's mutable record.</param>
        /// <param name="afterInsert">Shift ReadOnlyAddress after the new record is inserted rather than before.</param>
        [Test]
        public async Task ReadOnlyShiftDuringBypassKeepsKeyDeleted([Values] bool objectAllocator, [Values] BypassingOperation operation, [Values] bool afterInsert)
        {
            if (objectAllocator)
                await CheckReadOnlyShiftDuringBypass<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), operation, afterInsert);
            else
                await CheckReadOnlyShiftDuringBypass<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), operation, afterInsert);
        }

        /// <summary>Runs <see cref="ReadOnlyShiftDuringBypassKeepsKeyDeleted"/> for one allocator.</summary>
        async Task CheckReadOnlyShiftDuringBypass<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, BypassingOperation operation,
                bool afterInsert)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            long sourceAddress, headPreviousAddress, beginAddress;
            List<(long address, RecordInfo info)> chain;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                var functions = new ImageFunctions();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(functions);
                var basic = session.BasicContext;

                // Write the key, then fillers onto the next page. A shift of ReadOnlyAddress to the start of that page flushes the key's page
                // whole, so no later flush rewrites the key's image, and leaves the new record, written at the tail, mutable.
                _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
                sourceAddress = KeyChainHead(store).address;
                WriteFillersPastPageOf(store, basic, sourceAddress);
                var readOnlyTarget = store.hlogBase.GetLogicalAddressOfStartOfPage(store.hlogBase.GetPage(sourceAddress) + 1);

                // Before the insert, the operation's own thread shifts and waits for the flush, which refreshes its epoch. After the insert,
                // another thread shifts without waiting, and the flush it starts waits for the operation's thread.
                if (afterInsert)
                {
                    functions.afterInsert = () =>
                    {
                        var shifter = new Thread(() => store.Log.ShiftReadOnlyAddress(readOnlyTarget, wait: false));
                        shifter.Start();
                        shifter.Join();
                    };
                }
                else
                    functions.beforeInsert = () => store.Log.ShiftReadOnlyAddress(readOnlyTarget, wait: true);

                // Supersede the key's mutable record with a new record, planned to bypass it.
                functions.noInPlaceUpdates = true;
                switch (operation)
                {
                    case BypassingOperation.Upsert:
                        _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(11L));
                        break;
                    case BypassingOperation.Rmw:
                        {
                            long input = 1;
                            _ = basic.RMW(KeyOf(Key), ref input);
                            break;
                        }
                    case BypassingOperation.Delete:
                        _ = basic.Delete(KeyOf(Key));
                        break;
                }
                functions.noInPlaceUpdates = false;
                functions.beforeInsert = functions.afterInsert = null;

                // Complete the flush, which has written the key's record either way. The chain is checked after recovery, so that a
                // failure first shows whether the key came back.
                store.Log.ShiftReadOnlyAddress(readOnlyTarget, wait: true);
                var (headAddress, head) = KeyChainHead(store);
                Assert.That(headAddress, Is.GreaterThanOrEqualTo(readOnlyTarget), "The new record must be mutable.");
                headPreviousAddress = head.PreviousAddress;
                beginAddress = store.Log.BeginAddress;

                // Delete the key's newest record in place, setting the key again first if the operation deleted it.
                if (operation == BypassingOperation.Delete)
                    _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(12L));
                _ = basic.Delete(KeyOf(Key));
                Assert.That(Read(basic, Key).found, Is.False);
                chain = KeyChain(store);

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
                Assert.That(Read(session.BasicContext, FirstFillerKey), Is.EqualTo((true, FirstFillerKey)));
            }

            // A record that the shift passed before the insert stays in the chain, behind every later record of the key. A bypass of one
            // that the shift passed only after the insert stands, and the delete elides the key.
            if (afterInsert)
            {
                Assert.That(headPreviousAddress, Is.LessThan(beginAddress), "A bypass of a record that the shift passed after the insert must stand.");
                Assert.That(chain, Is.Empty, $"With the bypass standing, the delete must elide the key; its chain is {Describe(chain)}");
            }
            else
            {
                Assert.That(headPreviousAddress, Is.EqualTo(sourceAddress), "A record that the shift passed before the insert must stay in the chain.");
                AssertKeptBehindTombstone(chain, sourceAddress, "After the delete");
            }
        }

        /// <summary>
        /// ReadOnlyAddress can also pass a mutable record while an RMW that is to delete it in place runs, with nothing to replace it:
        /// after CanElide accepts the record and before the RMW tombstones it in memory. The record's flush may then have written it while it
        /// was live, so the RMW must write a tombstone record in front of it instead. Here NeedCopyUpdate, on the operation's own thread,
        /// shifts ReadOnlyAddress past the record and waits for that flush, as an epoch refresh would let it run, and then asks to expire the
        /// record. Had the RMW deleted the record in place, its stale image would be the key's only record that reads as live, and recovery
        /// would bring the key back.
        /// </summary>
        /// <remarks>
        /// Callbacks must not refresh the epoch, so only a callback that breaks that rule reaches this check; the test's NeedCopyUpdate
        /// emulates one.
        /// </remarks>
        /// <param name="objectAllocator">Use the object allocator rather than the span-byte allocator.</param>
        /// <param name="sequence">The RMW deletion: <see cref="Sequence.ExpireAndStop"/>, or <see cref="Sequence.ExpireAndResume"/> with an
        /// initial update that declines.</param>
        [Test]
        public async Task ReadOnlyShiftBeforeElisionInPlaceKeepsKeyDeleted([Values] bool objectAllocator,
            [Values(Sequence.ExpireAndStop, Sequence.ExpireAndResume)] Sequence sequence)
        {
            if (objectAllocator)
                await CheckReadOnlyShiftBeforeElisionInPlace<ObjectAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), sequence);
            else
                await CheckReadOnlyShiftBeforeElisionInPlace<SpanByteAllocator<ImageStoreFunctions>>((settings, functions) => new(settings, functions), sequence);
        }

        /// <summary>Runs <see cref="ReadOnlyShiftBeforeElisionInPlaceKeepsKeyDeleted"/> for one allocator.</summary>
        async Task CheckReadOnlyShiftBeforeElisionInPlace<TAllocator>(Func<AllocatorSettings, ImageStoreFunctions, TAllocator> factory, Sequence sequence)
            where TAllocator : IAllocator<ImageStoreFunctions>
        {
            Guid token;
            long sourceAddress;
            List<(long address, RecordInfo info)> chain;
            using (var log = CreateDevice("main.log"))
            using (var objectLog = CreateDevice("main.obj.log"))
            using (var store = CreateStore(factory, log, objectLog))
            {
                var functions = new ImageFunctions();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, ImageFunctions>(functions);
                var basic = session.BasicContext;

                // Write the key, then fillers onto the next page. A shift of ReadOnlyAddress to the start of that page flushes the key's page
                // whole, so no later flush rewrites the key's image, and leaves a tombstone record written at the tail mutable.
                _ = basic.Upsert(KeyOf(Key), BitConverter.GetBytes(10L));
                sourceAddress = KeyChainHead(store).address;
                WriteFillersPastPageOf(store, basic, sourceAddress);
                var readOnlyTarget = store.hlogBase.GetLogicalAddressOfStartOfPage(store.hlogBase.GetPage(sourceAddress) + 1);

                // The RMW must not update the mutable record in place, so it reaches NeedCopyUpdate, which shifts ReadOnlyAddress and waits
                // for the flush on the operation's own thread before it asks to expire the record.
                functions.noInPlaceUpdates = true;
                functions.beforeExpire = () => store.Log.ShiftReadOnlyAddress(readOnlyTarget, wait: true);
                var input = sequence == Sequence.ExpireAndStop ? ExpireAndStopInput : ExpireAndResumeInput;
                _ = basic.RMW(KeyOf(Key), ref input);
                functions.noInPlaceUpdates = false;
                functions.beforeExpire = null;

                // The chain is checked after recovery, so that a failure first shows whether the key came back.
                Assert.That(sourceAddress, Is.LessThan(store.Log.ReadOnlyAddress), "The shift must have passed the key's record.");
                Assert.That(Read(basic, Key).found, Is.False);
                chain = KeyChain(store);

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
                Assert.That(Read(session.BasicContext, FirstFillerKey), Is.EqualTo((true, FirstFillerKey)));
            }

            // The RMW wrote a tombstone record in front of the key's record rather than deleting it in place.
            AssertKeptBehindTombstone(chain, sourceAddress, "After the RMW");
        }
    }
}