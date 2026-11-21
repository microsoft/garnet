// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
#if DEBUG
using System.Threading;
#endif
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// Tests that a write is kept, by its checkpoint or by the log replayed after it, when its thread refreshed its epoch in the middle of the
    /// write while a checkpoint ran.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>An operation's <b>version</b>: the checkpoint version its session read when it last refreshed. A checkpoint of version v contains
    /// the (v) writes below the tail it samples. Garnet logs each write to its AOF with the write's version and, after recovering checkpoint v,
    /// replays only entries of a later version, as checkpoint v is to contain the rest. <see cref="RecoverAndReplay"/> applies the same rule.</item>
    /// <item>An <b>epoch refresh</b>: the thread announces the current epoch, which lets checkpoint transitions that wait for it proceed. A write
    /// relies on not refreshing between reading its version and inserting its record.</item>
    /// </list>
    /// Each test pauses a write where it waits, which refreshes or suspends its epoch, and runs a whole checkpoint there, with the write's epoch
    /// suspended as the wait would suspend it. Before the fix, the write then inserted its record beyond the tail the checkpoint had sampled,
    /// still with the version from before the checkpoint, so recovery did not read the record and the replay skipped the write. DEBUG-only hooks
    /// at each wait make this deterministic.
    /// </remarks>
    [TestFixture]
    public class AllocationWaitCheckpointTests : TestBase
    {
        /// <summary>The write that is paused.</summary>
        public enum Operation
        {
            /// <summary>An upsert, which writes a new record because the key's record is read-only.</summary>
            Upsert,

            /// <summary>An RMW, which copies the key's read-only record.</summary>
            RMW,

            /// <summary>A delete, which writes a tombstone because the key's record is read-only.</summary>
            Delete,
        }

        /// <summary>The key that the paused write writes.</summary>
        const long Key = 1;

        /// <summary>A key that another session writes, while the paused write waits, to turn a page.</summary>
        const long PageTurnKey = 2;

        /// <summary>The first filler key; fillers fill pages so that the paused write's allocation turns a page.</summary>
        const long FirstFillerKey = 1000;

        /// <summary>The value of <see cref="Key"/> before the paused write.</summary>
        const long InitialValue = 10;

        /// <summary>The value the paused upsert writes.</summary>
        const long UpsertValue = 30;

        /// <summary>The input the paused RMW adds to the value.</summary>
        const long RmwInput = 5;

        /// <summary>The log's page size; small, so that a few records fill a page.</summary>
        const int PageSize = 1 << 12;

        /// <summary>Bounds each test's waits, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>Long values; RMW adds its input to the value. Records the version of the operation that last inserted a record.</summary>
        sealed class VersionFunctions : SimpleLongSimpleFunctions
        {
            /// <summary>The version of the operation that last inserted a record, which is the version Garnet logs it with; 0 if none has since
            /// a test reset it.</summary>
            internal long insertVersion;

            public VersionFunctions() : base((input, value) => input + value) { }

            public override void PostInitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ReadOnlySpan<byte> srcValue,
                    ref long output, ref UpsertInfo upsertInfo)
                => insertVersion = upsertInfo.Version;

            public override void PostInitialUpdater(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, ref long output, ref RMWInfo rmwInfo)
                => insertVersion = rmwInfo.Version;

            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo,
                    ref long input, ref long output, ref RMWInfo rmwInfo)
            {
                insertVersion = rmwInfo.Version;
                return true;
            }

            public override void PostInitialDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
                => insertVersion = deleteInfo.Version;
        }

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown() => OnTearDown();

        /// <summary>A log device whose file survives its disposal, so that a new store can recover from it.</summary>
        static IDevice CreateDevice() => Devices.CreateLogDevice(Path.Join(MethodTestDir, "main.log"));

        static TsavoriteKV<LongStoreFunctions, LongAllocator> CreateStore(IDevice log, long logMemorySize, double mutableFraction)
            => new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = PageSize,
                LogMemorySize = logMemorySize,
                MutableFraction = mutableFraction,
                CheckpointDir = Path.Join(MethodTestDir, "checkpoints")
            }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance), (settings, functions) => new(settings, functions));

        static TestSpanByteKey KeyOf(long key) => TestSpanByteKey.FromArray(BitConverter.GetBytes(key));

        static void Upsert(BasicContext<TestSpanByteKey, long, long, Empty, VersionFunctions, LongStoreFunctions, LongAllocator> basic, long key, long value)
            => Assert.That(basic.Upsert(KeyOf(key), BitConverter.GetBytes(value)).IsCompletedSuccessfully, Is.True);

        /// <summary>Runs <paramref name="operation"/> on <see cref="Key"/>.</summary>
        static Status Run(BasicContext<TestSpanByteKey, long, long, Empty, VersionFunctions, LongStoreFunctions, LongAllocator> basic, Operation operation)
        {
            switch (operation)
            {
                case Operation.Upsert:
                    return basic.Upsert(KeyOf(Key), BitConverter.GetBytes(UpsertValue));
                case Operation.RMW:
                    var input = RmwInput;
                    return basic.RMW(KeyOf(Key), ref input);
                default:
                    return basic.Delete(KeyOf(Key));
            }
        }

        /// <summary>What <see cref="Key"/> reads after <paramref name="operation"/> on <see cref="InitialValue"/>.</summary>
        static (bool found, long value) Expected(Operation operation) => operation switch
        {
            Operation.Upsert => (true, UpsertValue),
            Operation.RMW => (true, InitialValue + RmwInput),
            _ => (false, 0),
        };

        /// <summary>Reads <paramref name="key"/>, completing any IO.</summary>
        static (bool found, long value) Read(BasicContext<TestSpanByteKey, long, long, Empty, VersionFunctions, LongStoreFunctions, LongAllocator> basic, long key)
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

        /// <summary>The allocated size of an upsert's or RMW's record, measured by writing a scratch filler. The log's first record is not used:
        /// it can be larger.</summary>
        static long RecordSize(TsavoriteKV<LongStoreFunctions, LongAllocator> store,
                BasicContext<TestSpanByteKey, long, long, Empty, VersionFunctions, LongStoreFunctions, LongAllocator> basic)
        {
            if (store.Log.TailAddress == store.Log.BeginAddress)
                Upsert(basic, FirstFillerKey - 2, 0);
            var before = store.Log.TailAddress;
            Upsert(basic, FirstFillerKey - 1, 0);
            return store.Log.TailAddress - before;
        }

        /// <summary>
        /// Writes fillers until the tail is on <paramref name="page"/> and no record of <paramref name="recordSize"/> fits on that page, so the
        /// next such record turns the page. With <paramref name="fillWithTombstones"/>, tombstones, which may be smaller, then fill the rest, by
        /// deleting fillers on page 0, which must be read-only so that each delete writes a tombstone.
        /// </summary>
        static void FillPage(TsavoriteKV<LongStoreFunctions, LongAllocator> store,
                BasicContext<TestSpanByteKey, long, long, Empty, VersionFunctions, LongStoreFunctions, LongAllocator> basic, int page, long recordSize,
                bool fillWithTombstones)
        {
            // The tail's page and the space left on it. A full page's tail reads as the next page's start, before that page is turned.
            (long page, long remaining) Tail()
            {
                var tail = store.Log.TailAddress;
                var offset = store.hlogBase.GetOffsetOnPage(tail);
                return offset == 0 ? (store.hlogBase.GetPage(tail) - 1, 0) : (store.hlogBase.GetPage(tail), PageSize - offset);
            }

            for (var filler = FirstFillerKey; Tail().page < page || Tail().remaining >= recordSize; filler++)
                Upsert(basic, filler, filler);

            if (fillWithTombstones)
            {
                var tombstoneSize = store.hlog.GetDeleteRecordSize(KeyOf(Key)).AllocatedInlineRecordSize;
                for (var deleted = FirstFillerKey; Tail().remaining >= tombstoneSize; deleted++)
                {
                    var before = store.Log.TailAddress;
                    Assert.That(basic.Delete(KeyOf(deleted)).IsCompletedSuccessfully, Is.True);
                    Assert.That(store.Log.TailAddress, Is.GreaterThan(before), "A delete of a filler on page 0 did not write a tombstone");
                }
            }
            Assert.That(Tail().page, Is.EqualTo(page));
        }

        /// <summary>Takes a hybrid-log checkpoint and waits for it to complete. The calling thread must not hold the epoch: the checkpoint's
        /// transitions wait for every thread that does.</summary>
        static Guid TakeCheckpoint(TsavoriteKV<LongStoreFunctions, LongAllocator> store, CheckpointType checkpointType)
        {
            var checkpoint = Task.Run(async () => await store.TakeHybridLogCheckpointAsync(checkpointType));
            Assert.That(checkpoint.Wait(Timeout), Is.True, "The checkpoint did not complete");
            Assert.That(checkpoint.Result.success, Is.True);
            return checkpoint.Result.token;
        }

        /// <summary>
        /// Recovers the checkpoint <paramref name="token"/> into a new store, then repeats <paramref name="operation"/> if its version,
        /// <paramref name="insertVersion"/>, is not older than the recovered store's, as Garnet's AOF replay would, and reads <see cref="Key"/>.
        /// </summary>
        static async Task<(bool found, long value)> RecoverAndReplay(Guid token, Operation operation, long insertVersion, long logMemorySize,
                double mutableFraction)
        {
            using var log = CreateDevice();
            using var store = CreateStore(log, logMemorySize, mutableFraction);
            _ = await store.RecoverAsync(default, token);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, VersionFunctions>(new());
            if (insertVersion >= store.CurrentVersion && Run(session.BasicContext, operation).IsPending)
                Assert.That(session.BasicContext.CompletePending(wait: true), Is.True);
            return Read(session.BasicContext, Key);
        }

        /// <summary>
        /// A write whose allocation turns a page waits there to retry, and a whole checkpoint runs meanwhile. The write must take the version
        /// after the checkpoint, so that the AOF replay after recovery repeats it.
        /// </summary>
        /// <param name="checkpointType">How the checkpoint writes the log: FoldOver flushes it, and Snapshot writes the unflushed part to a
        /// separate file.</param>
        /// <param name="operation">The write that is paused.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task WriteThatWaitsAtPageTurnIsReplayed([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType,
                [Values] Operation operation)
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
            await Task.CompletedTask;
#else
            // With a small mutable fraction every page turn moves ReadOnlyAddress, so the allocation that turns the page shifts it, which
            // refreshes the epoch, and then waits to retry.
            const long LogMemorySize = 1L << 20;
            const double MutableFraction = 0.1;

            Guid token = default;
            long insertVersion, versionAfterCheckpoint;
            using (var log = CreateDevice())
            using (var store = CreateStore(log, LogMemorySize, MutableFraction))
            {
                var functions = new VersionFunctions();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, VersionFunctions>(functions);
                var basic = session.BasicContext;

                // Key's record is the first on page 0, which turning to page 2 makes read-only, so each operation on Key writes a new record.
                Upsert(basic, Key, InitialValue);
                FillPage(store, basic, page: 2, RecordSize(store, basic), fillWithTombstones: operation == Operation.Delete);

                // The operation's record turns to page 3. When its allocation waits to retry, suspend its epoch, as the wait may, and run a
                // whole checkpoint.
                var paused = 0;
                store.hlogBase.testOnAllocateRetryWait = () =>
                {
                    if (Interlocked.Exchange(ref paused, 1) != 0)
                        return;
                    store.epoch.Suspend();
                    try
                    {
                        token = TakeCheckpoint(store, checkpointType);
                    }
                    finally
                    {
                        store.epoch.Resume();
                    }
                };
                functions.insertVersion = 0;
                try
                {
                    Assert.That(Run(basic, operation).IsCompletedSuccessfully, Is.True);
                }
                finally
                {
                    store.hlogBase.testOnAllocateRetryWait = null;
                }
                Assert.That(paused, Is.EqualTo(1), "The operation's allocation did not wait at the page turn");
                insertVersion = functions.insertVersion;
                versionAfterCheckpoint = store.CurrentVersion;
            }

            // Before the fix, the operation inserted its record beyond the checkpoint's tail with the version from before the checkpoint:
            // recovery did not read the record, and the replay skipped the operation.
            Assert.That(await RecoverAndReplay(token, operation, insertVersion, LogMemorySize, MutableFraction), Is.EqualTo(Expected(operation)),
                $"The write was lost: its version was {insertVersion}, and the version after the checkpoint {versionAfterCheckpoint}");
#endif
        }

        /// <summary>
        /// An upsert whose allocation fails because the log is full of unflushed pages waits for a flush between attempts, with its epoch
        /// suspended, and a whole checkpoint runs meanwhile. Its retry must take the version after the checkpoint.
        /// </summary>
        /// <param name="checkpointType">How the checkpoint writes the log.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task WriteRetriedAfterAllocateFailedIsReplayed([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
            await Task.CompletedTask;
#else
            // Four pages of memory, and a device that holds every write: allocating a fifth page needs page 0 flushed, so it fails.
            const long LogMemorySize = 4 * PageSize;
            const double MutableFraction = 0.9;

            Guid token = default;
            long insertVersion, versionAfterCheckpoint;
            using (var log = new GatedCompletionDevice(CreateDevice()) { Gate = true })
            using (var store = CreateStore(log, LogMemorySize, MutableFraction))
            {
                var functions = new VersionFunctions();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, VersionFunctions>(functions);
                var basic = session.BasicContext;
                FillPage(store, basic, page: 3, RecordSize(store, basic), fillWithTombstones: false);

                // While the upsert waits between attempts: release the held writes, so page 0 is flushed, and run a whole checkpoint. Then
                // write a record on page 4 in another session, so that the upsert's retry allocates within that page: an allocation that
                // turns a page may refresh the epoch, which would retry the upsert regardless of this wait.
                var paused = 0;
                store.testOnAllocateFailedWait = () =>
                {
                    if (Interlocked.Exchange(ref paused, 1) != 0)
                        return;
                    log.Gate = false;
                    for (var index = 0; index < log.PendingCount; index++)
                        log.Release(index);
                    token = TakeCheckpoint(store, checkpointType);
                    var pageTurn = Task.Run(() =>
                    {
                        using var otherSession = store.NewSession<TestSpanByteKey, long, long, Empty, VersionFunctions>(new());
                        Upsert(otherSession.BasicContext, PageTurnKey, 0);
                    });
                    Assert.That(pageTurn.Wait(Timeout), Is.True, "The other session's upsert did not complete");
                };

                // The upsert writes a new key, Key.
                functions.insertVersion = 0;
                try
                {
                    Assert.That(Run(basic, Operation.Upsert).IsCompletedSuccessfully, Is.True);
                }
                finally
                {
                    store.testOnAllocateFailedWait = null;
                }
                Assert.That(paused, Is.EqualTo(1), "The upsert's allocation did not fail");
                insertVersion = functions.insertVersion;
                versionAfterCheckpoint = store.CurrentVersion;
            }

            // Before the fix, the retry kept the version from before the checkpoint, and inserted its record beyond the checkpoint's tail.
            Assert.That(await RecoverAndReplay(token, Operation.Upsert, insertVersion, LogMemorySize, MutableFraction), Is.EqualTo((true, UpsertValue)),
                $"The write was lost: its version was {insertVersion}, and the version after the checkpoint {versionAfterCheckpoint}");
#endif
        }

        /// <summary>
        /// A pending RMW whose record's page HeadAddress has passed, but which is not yet closed, waits for the page to close when its read
        /// completes, refreshing its epoch, and a whole checkpoint runs meanwhile. The RMW must take the version after the checkpoint.
        /// </summary>
        /// <param name="checkpointType">How the checkpoint writes the log.</param>
        [Test, Category(TsavoriteKVTestCategory), Category(CheckpointRestoreCategory)]
        public async Task PendingRmwThatWaitsForPageCloseIsReplayed([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType)
        {
#if !DEBUG
            Assert.Ignore("Requires a test hook that exists only in DEBUG builds");
            await Task.CompletedTask;
#else
            const long LogMemorySize = 1L << 20;
            const double MutableFraction = 0.9;

            Guid token = default;
            long insertVersion, versionAfterCheckpoint;
            using (var log = CreateDevice())
            using (var store = CreateStore(log, LogMemorySize, MutableFraction))
            {
                var functions = new VersionFunctions();
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, VersionFunctions>(functions);
                var basic = session.BasicContext;

                // Key's record is on page 0; flush it and the fillers that follow onto page 1, keeping them in memory. The tail must pass page 1's
                // first record, the HeadAddress target below: a shift waits for the log to be flushed through its target.
                Upsert(basic, Key, InitialValue);
                for (var filler = FirstFillerKey; store.Log.TailAddress <= store.hlogBase.GetFirstValidLogicalAddressOnPage(1); filler++)
                    Upsert(basic, filler, filler);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

                // Move HeadAddress past page 0 while another thread holds the epoch, so page 0 cannot close yet. The RMW then reads Key's
                // record from disk, and completing it must wait for page 0 to close.
                using var holder = new EpochHolder(store.epoch);
                store.Log.ShiftHeadAddress(store.hlogBase.GetFirstValidLogicalAddressOnPage(1), wait: false);
                var input = RmwInput;
                Assert.That(basic.RMW(KeyOf(Key), ref input).IsPending, Is.True);

                // When the completion waits for page 0 to close, suspend its epoch, as the wait's refreshes allow, release the holder, which
                // closes page 0, and run a whole checkpoint.
                var paused = 0;
                store.testOnSpinWaitUntilClosed = () =>
                {
                    if (Interlocked.Exchange(ref paused, 1) != 0)
                        return;
                    store.epoch.Suspend();
                    try
                    {
                        holder.Release();
                        token = TakeCheckpoint(store, checkpointType);
                    }
                    finally
                    {
                        store.epoch.Resume();
                    }
                };
                functions.insertVersion = 0;
                try
                {
                    Assert.That(basic.CompletePending(wait: true), Is.True);
                }
                finally
                {
                    store.testOnSpinWaitUntilClosed = null;
                }
                Assert.That(paused, Is.EqualTo(1), "The RMW's completion did not wait for the page to close");
                insertVersion = functions.insertVersion;
                versionAfterCheckpoint = store.CurrentVersion;
            }

            // Before the fix, the RMW kept the version from before the checkpoint, and inserted its record beyond the checkpoint's tail.
            Assert.That(await RecoverAndReplay(token, Operation.RMW, insertVersion, LogMemorySize, MutableFraction), Is.EqualTo(Expected(Operation.RMW)),
                $"The write was lost: its version was {insertVersion}, and the version after the checkpoint {versionAfterCheckpoint}");
#endif
        }
    }
}