// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// Recovery restores hash bucket entries from an index checkpoint and re-indexes only the records at or above that index
    /// checkpoint's start address. A free record that revivification reuses for another key below that address after the index
    /// checkpoint is therefore not reachable after recovering a later hybrid-log checkpoint that pairs with it.
    /// </summary>
    [TestFixture]
    public class RevivificationRecoveryTests : TestBase
    {
        IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            RecreateDirectory(MethodTestDir);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "RevivificationRecovery.log"), deleteOnClose: false);
        }

        [TearDown]
        public void TearDown()
        {
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        TsavoriteKV<LongStoreFunctions, LongAllocator> CreateStore() => new(new()
        {
            IndexSize = 1L << 13,
            LogDevice = log,
            MutableFraction = 1,
            PageSize = MinKvLogPageSize,
            LogMemorySize = 1L << 20,
            CheckpointDir = MethodTestDir,
            RevivificationSettings = RevivificationSettings.PowerOf2Bins
        }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance)
            , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
        );

        static byte[] Bytes(long value) => BitConverter.GetBytes(value);

        static void Upsert(BasicContext<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongStoreFunctions, LongAllocator> context, long key, long value)
            => Assert.That(context.Upsert(TestSpanByteKey.FromArray(Bytes(key)), Bytes(value)).IsCompletedSuccessfully, Is.True);

        static Status Delete(BasicContext<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongStoreFunctions, LongAllocator> context, long key)
            => context.Delete(TestSpanByteKey.FromArray(Bytes(key)));

        static (bool found, long value) Read(TsavoriteKV<LongStoreFunctions, LongAllocator> store, long key)
        {
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var context = session.BasicContext;
            long output = default;
            var status = context.Read(TestSpanByteKey.FromArray(Bytes(key)), ref output);
            if (status.IsPending)
            {
                Assert.That(context.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                (status, output) = GetSinglePendingResult(completedOutputs);
            }
            return (status.Found, output);
        }

        static async Task TakeCheckpointAsync(TsavoriteKV<LongStoreFunctions, LongAllocator> store, bool full)
        {
            while (!(full ? store.TryInitiateFullCheckpoint(out _, CheckpointType.Snapshot) : store.TryInitiateHybridLogCheckpoint(out _, CheckpointType.Snapshot)))
                await Task.Yield();
            await store.CompleteCheckpointAsync();
        }

        /// <summary>
        /// A key inserted into a freed record below the index checkpoint's start address must survive recovery of a later
        /// hybrid-log checkpoint.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task KeyInsertedAfterIndexCheckpointSurvivesRecovery()
        {
            const long DeletedKey = 1, InsertedKey = 2;
            using (var store = CreateStore())
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
                var context = session.BasicContext;

                Upsert(context, DeletedKey, 10);
                await TakeCheckpointAsync(store, full: true);

                // Deleting the only record of its key in the mutable region moves the record to the free list. The inserted key has
                // the same size, so it can take that record.
                Assert.That(Delete(context, DeletedKey).Record.InPlaceUpdated, Is.True);
                Upsert(context, InsertedKey, 20);

                await TakeCheckpointAsync(store, full: false);
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync();
                Assert.That(Read(store, InsertedKey), Is.EqualTo((true, 20L)), "the key inserted after the index checkpoint was lost");
                Assert.That(Read(store, DeletedKey).found, Is.False, "the deleted key was resurrected");
            }
        }

        /// <summary>
        /// A key inserted into a freed record below the start address of a recovered index checkpoint must survive recovery of a
        /// hybrid-log checkpoint taken after that recovery, which pairs with the same index checkpoint.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task KeyInsertedAfterRecoveredIndexCheckpointSurvivesRecovery()
        {
            const long DeletedKey = 1, InsertedKey = 2;
            using (var store = CreateStore())
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
                Upsert(session.BasicContext, DeletedKey, 10);
                await TakeCheckpointAsync(store, full: true);
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
                var context = session.BasicContext;

                Assert.That(Delete(context, DeletedKey).Record.InPlaceUpdated, Is.True);
                Upsert(context, InsertedKey, 20);

                await TakeCheckpointAsync(store, full: false);
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync();
                Assert.That(Read(store, InsertedKey), Is.EqualTo((true, 20L)), "the key inserted after recovering the index checkpoint was lost");
                Assert.That(Read(store, DeletedKey).found, Is.False, "the deleted key was resurrected");
            }
        }

        /// <summary>
        /// Records freed below the index checkpoint's start address cannot be reused, so they must not take the free list's slots from
        /// records freed above it.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public async Task FreeRecordsBelowIndexCheckpointDoNotFillFreeList()
        {
            const long AboveKey = 1_000_000, InsertedKey = 2_000_000;
            using var store = CreateStore();
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var context = session.BasicContext;

            // Enough records below the index checkpoint to fill the bin that records of this size go to
            var firstAddress = store.Log.TailAddress;
            Upsert(context, 0, 0);
            var recordSize = (int)(store.Log.TailAddress - firstAddress);
            var pool = store.RevivificationManager.freeRecordPool;
            Assert.That(pool.GetBinIndex(recordSize, out var binIndex), Is.True);
            var belowCount = pool.bins[binIndex].recordCount;
            for (var key = 1; key < belowCount; key++)
                Upsert(context, key, key);

            await TakeCheckpointAsync(store, full: true);
            Upsert(context, AboveKey, 10);

            for (var key = 0; key < belowCount; key++)
                Assert.That(Delete(context, key).Record.InPlaceUpdated, Is.True);
            Assert.That(Delete(context, AboveKey).Record.InPlaceUpdated, Is.True);

            var tailAddress = store.Log.TailAddress;
            Upsert(context, InsertedKey, 20);
            Assert.That(store.Log.TailAddress, Is.EqualTo(tailAddress), "the inserted key did not reuse the record freed above the index checkpoint");
        }

        /// <summary>
        /// Resetting the store rewinds the log, so an index checkpoint taken before the reset must not stop free records from being reused.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public async Task FreeRecordIsReusedAfterReset()
        {
            const long DeletedKey = 1, InsertedKey = 2;
            using var store = CreateStore();
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var context = session.BasicContext;

            Upsert(context, DeletedKey, 10);
            await TakeCheckpointAsync(store, full: true);
            store.Reset();

            Upsert(context, DeletedKey, 10);
            Assert.That(Delete(context, DeletedKey).Record.InPlaceUpdated, Is.True);
            var tailAddress = store.Log.TailAddress;
            Upsert(context, InsertedKey, 20);
            Assert.That(store.Log.TailAddress, Is.EqualTo(tailAddress), "the inserted key did not reuse the freed record");
        }

        /// <summary>
        /// Resetting the store discards its log, so the records freed before the reset must not be reused: their addresses lie above the
        /// tail of the new log, or hold the records of the checkpoint that the store then recovers.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task RecordFreedBeforeResetIsNotReused([Values] bool recover)
        {
            const int NumKeys = 10;
            const long InsertedKey = 1_000;
            using var store = CreateStore();
            using (var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions()))
            {
                var context = session.BasicContext;
                for (var key = 0; key < NumKeys; key++)
                    Upsert(context, key, key);
                if (recover)
                    await TakeCheckpointAsync(store, full: false);
                for (var key = 0; key < NumKeys; key++)
                    Assert.That(Delete(context, key).Record.InPlaceUpdated, Is.True);
            }

            store.Reset();
            if (recover)
                _ = await store.RecoverAsync();

            using (var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions()))
            {
                var tailAddress = store.Log.TailAddress;
                Upsert(session.BasicContext, InsertedKey, 20);
                Assert.That(store.Log.TailAddress, Is.GreaterThan(tailAddress), "the inserted key took a record freed before the reset");
            }

            Assert.That(Read(store, InsertedKey), Is.EqualTo((true, 20L)), "the inserted key was lost");
            for (var key = 0; key < NumKeys; key++)
                Assert.That(Read(store, key), Is.EqualTo((recover, recover ? key : 0L)), $"key {key} does not have its recovered value");
        }

        /// <summary>
        /// A delete whose tombstone goes into a freed record below the index checkpoint's start address must survive recovery of a
        /// later hybrid-log checkpoint, rather than leave the key's earlier record reachable.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task DeleteAfterIndexCheckpointSurvivesRecovery()
        {
            const long DeletedKey = 1, FreedKey = 2;
            using (var store = CreateStore())
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
                var context = session.BasicContext;

                Upsert(context, DeletedKey, 10);
                var freedAddress = store.Log.TailAddress;
                Upsert(context, FreedKey, 20);
                await TakeCheckpointAsync(store, full: true);

                // Move the freed key's record to the free list, then make the deleted key's record read-only while the freed record
                // stays mutable, so the delete writes a tombstone record that can take the freed record.
                Assert.That(Delete(context, FreedKey).Record.InPlaceUpdated, Is.True);
                store.Log.ShiftReadOnlyAddress(freedAddress, wait: true);
                Assert.That(Delete(context, DeletedKey).Record.Created, Is.True);

                await TakeCheckpointAsync(store, full: false);
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync();
                Assert.That(Read(store, DeletedKey).found, Is.False, "the key deleted after the index checkpoint was resurrected");
                Assert.That(Read(store, FreedKey).found, Is.False, "the freed key was resurrected");
            }
        }
    }
}