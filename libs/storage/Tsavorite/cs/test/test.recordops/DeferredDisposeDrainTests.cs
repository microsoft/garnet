// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using DrainAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DeferredDisposeDrainTests.DeleteTrackingTriggers>>;
    using DrainStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DeferredDisposeDrainTests.DeleteTrackingTriggers>;

    /// <summary>
    /// Tests of the object allocator's deferred-disposal drain worker. A Delete of a record whose ReadOnly flush is in flight marks the record's
    /// disposal, and the drain disposes it once the flush completes. The flush completion hands that drain to the worker: a completion must not
    /// take the store epoch or wait, because what it waited for could be a completion that its own thread, or work queued behind it, must deliver.
    /// </summary>
    /// <remarks>
    /// The main log and the object log each sit behind a <see cref="GatedCompletionDevice"/>, so a test chooses which writes have completed, and
    /// in what order. <see cref="GatedCompletionDevice.ReleaseOnCallingThread"/> makes the releasing thread the write's completion thread.
    /// </remarks>
    [TestFixture]
    internal class DeferredDisposeDrainTests : TestBase
    {
        /// <summary>Record triggers that report deletions to a <see cref="DeleteTracker"/>.</summary>
        internal struct DeleteTrackingTriggers : IRecordTriggers
        {
            /// <summary>Counts the delete triggers that run, and those that run on a thread that is completing held writes.</summary>
            internal readonly DeleteTracker tracker;
            public DeleteTrackingTriggers(DeleteTracker tracker) => this.tracker = tracker;
            public readonly bool CallOnEvict => false;
            public readonly bool CallOnFlush => false;
            public readonly bool CallOnDiskRead => false;

            public readonly void OnDispose(ref LogRecord logRecord, DisposeReason reason)
            {
                if (reason == DisposeReason.Deleted)
                    tracker?.RecordDelete();
            }

            public readonly void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason) { }

            // Explicit defaults/no-ops (rather than relying on the IRecordTriggers defaults) so calls
            // through the TRecordTriggers generic constraint resolve here instead of boxing to dispatch the DIMs.
            public readonly bool CallPostCopyToTail => false;
            public readonly bool CallOnTruncate => false;
            public readonly void OnFlush(ref LogRecord logRecord, long logicalAddress) { }
            public readonly void OnEvict(ref LogRecord logRecord, EvictionSource source) { }
            public readonly void OnDiskRead(ref LogRecord logRecord) { }
            public readonly void OnRecovery(Guid checkpointToken) { }
            public readonly void OnRecoverySnapshotRead(ref LogRecord logRecord) { }
            public readonly void OnCheckpoint(CheckpointTrigger trigger, Guid checkpointToken) { }
            public readonly void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress,
                                                                  ref LogRecord dstLogRecord, long dstLogicalAddress)
                where TSourceLogRecord : ISourceLogRecord, allows ref struct
            { }
            public readonly void OnTruncate(long newBeginAddress) { }
        }

        /// <summary>Counts the delete triggers that run, and those that run while their thread is completing a held write: during a flush
        /// completion, which must hand the drain off rather than run it.</summary>
        internal sealed class DeleteTracker
        {
            /// <summary>Whether this thread is running a test's release of held writes, and so the completions of those writes.</summary>
            [ThreadStatic]
            static bool completingWrites;

            /// <summary>The number of delete triggers that have run.</summary>
            int deletedCount;

            /// <summary>The number of delete triggers that have run on a thread while it was completing held writes.</summary>
            int deletedDuringACompletion;

            internal int DeletedCount => Volatile.Read(ref deletedCount);

            internal int DeletedDuringACompletion => Volatile.Read(ref deletedDuringACompletion);

            /// <summary>Run <paramref name="release"/>, which releases held writes, as the completion thread of the writes it completes. A thread id
            /// would not do: a ThreadPool thread that ran a completion may run the drain worker's loop afterwards.</summary>
            internal static void AsCompletionThread(Action release)
            {
                completingWrites = true;
                try
                {
                    release();
                }
                finally
                {
                    completingWrites = false;
                }
            }

            internal void RecordDelete()
            {
                if (completingWrites)
                    _ = Interlocked.Increment(ref deletedDuringACompletion);
                _ = Interlocked.Increment(ref deletedCount);
            }
        }

        /// <summary>
        /// Holds an epoch on a thread of its own until released. An epoch action bumped while it holds the epoch stays pending, because this
        /// thread's older epoch makes the action unsafe to run; and a thread that suspends while this one holds the epoch does not drain the
        /// action, because it is not the last holder. So a holder taken before a bump keeps the action from running, and one taken after keeps it
        /// pending, but eligible, once the first is released: it then runs on whichever thread next takes the epoch.
        /// </summary>
        sealed class EpochHolder : IDisposable
        {
            /// <summary>Set once the holder's thread holds the epoch.</summary>
            readonly ManualResetEventSlim holding = new(false);

            /// <summary>Set to make the holder's thread release the epoch.</summary>
            readonly ManualResetEventSlim release = new(false);

            /// <summary>The holder's thread.</summary>
            readonly Thread thread;

            internal EpochHolder(LightEpoch epoch)
            {
                thread = new Thread(() =>
                {
                    epoch.Resume();
                    try
                    {
                        holding.Set();
                        _ = release.Wait(WaitTimeout);
                    }
                    finally
                    {
                        epoch.Suspend();
                    }
                })
                { IsBackground = true };
                thread.Start();
                Assert.That(holding.Wait(WaitTimeout), Is.True, "The epoch holder did not take the epoch");
            }

            /// <summary>Release the epoch, and wait for the holder's thread to end.</summary>
            internal void Release()
            {
                release.Set();
                Assert.That(thread.Join(WaitTimeout), Is.True, "The epoch holder did not release the epoch");
            }

            /// <inheritdoc/>
            /// <remarks>The events are left to the collector: the holder's thread may still be returning from its wait.</remarks>
            public void Dispose()
            {
                release.Set();
                _ = thread.Join(WaitTimeout);
            }
        }

        /// <summary>Holds the drain worker at the start of its next drain, before it takes the epoch, until <see cref="Resume"/>.</summary>
        sealed class WorkerHold : IDisposable
        {
            /// <summary>Set once the worker is held.</summary>
            internal readonly ManualResetEventSlim Held = new(false);

            /// <summary>Set to let the worker go on.</summary>
            readonly ManualResetEventSlim resume = new(false);

            /// <summary>1 once a drain has been held; only the first is.</summary>
            int taken;

            internal WorkerHold() => ObjectFlushInjection.Hook = (phase, logicalAddress) =>
            {
                if (phase != ObjectFlushPhase.DeferredDisposeDrain || Interlocked.Exchange(ref taken, 1) != 0)
                    return;
                Held.Set();
                _ = resume.Wait(WaitTimeout);
            };

            /// <summary>Let the held worker go on.</summary>
            internal void Resume() => resume.Set();

            /// <inheritdoc/>
            /// <remarks>The events are left to the collector: the worker may still be returning from its wait.</remarks>
            public void Dispose()
            {
                resume.Set();
                ObjectFlushInjection.Reset();
            }
        }

        /// <summary>
        /// A thread that does what a capture of a superseded value would: it holds the store epoch and a value object's claim, and allocates
        /// object-log pages, the last of which must wait for an object-log flush.
        /// </summary>
        sealed class ClaimedAllocationWaiter : IDisposable
        {
            /// <summary>Set just before the allocation that must wait.</summary>
            internal readonly ManualResetEventSlim AboutToWait = new(false);

            /// <summary>Set once that allocation has returned.</summary>
            internal readonly ManualResetEventSlim Allocated = new(false);

            /// <summary>The object whose claim the thread holds.</summary>
            readonly HeapObjectBase heldObject;

            /// <summary>The thread.</summary>
            readonly Thread thread;

            /// <summary>The object's phase word before the claim, which releasing the claim restores.</summary>
            int priorWord;

            /// <summary>Whether the thread took the claim.</summary>
            volatile bool claimed;

            /// <summary>1 once the claim is released, by the thread or by the test.</summary>
            int claimReleased;

            /// <summary>What the thread threw, if anything.</summary>
            internal Exception Failure { get; private set; }

            /// <summary>Whether the thread has ended.</summary>
            internal bool IsDone => !thread.IsAlive;

            internal ClaimedAllocationWaiter(LightEpoch storeEpoch, ObjectLog objectLog, HeapObjectBase heldObject, int pagesBeforeTheWait)
            {
                this.heldObject = heldObject;
                thread = new Thread(() =>
                {
                    storeEpoch.Resume();
                    try
                    {
                        if (!heldObject.TryClaim(out priorWord))
                            throw new InvalidOperationException("The object was superseded, so it could not be claimed");
                        claimed = true;
                        for (var i = 0; i < pagesBeforeTheWait; i++)
                            AllocatePage(objectLog);
                        AboutToWait.Set();
                        AllocatePage(objectLog);
                        Allocated.Set();
                    }
                    catch (Exception ex)
                    {
                        Failure = ex;
                    }
                    finally
                    {
                        ReleaseClaim();
                        storeEpoch.Suspend();
                    }
                })
                { IsBackground = true };
                thread.Start();
            }

            /// <summary>Allocate a whole object-log page, as a writer does, under one hold of the object log's epoch.</summary>
            static void AllocatePage(ObjectLog objectLog)
            {
                var resumed = objectLog.epoch.ResumeIfNotProtected();
                try
                {
                    _ = objectLog.Allocate(objectLog.PageSize);
                }
                finally
                {
                    if (resumed)
                        objectLog.epoch.Suspend();
                }
            }

            /// <summary>Release the object's claim, unless it was released already. The test calls this too, to free a flush spinning for the
            /// claim while the thread is stuck.</summary>
            internal void ReleaseClaim()
            {
                if (claimed && Interlocked.Exchange(ref claimReleased, 1) == 0)
                    heldObject.ReleaseClaim(priorWord);
            }

            /// <summary>Wait for the thread to end.</summary>
            internal bool Join(TimeSpan timeout) => thread.Join(timeout);

            /// <inheritdoc/>
            /// <remarks>The events are left to the collector: the thread may still be using them.</remarks>
            public void Dispose()
            {
                ReleaseClaim();
                _ = thread.Join(WaitTimeout);
            }
        }

        /// <summary>How long a test waits for something that should happen.</summary>
        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a test waits for something that never happens while a completion thread is stuck.</summary>
        static readonly TimeSpan HangBound = TimeSpan.FromSeconds(10);

        TsavoriteKV<DrainStoreFunctions, DrainAllocator> store;
        IDevice log, objectLogDevice;
        GatedCompletionDevice gatedLog, gatedObjectLog;
        DeleteTracker tracker;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "DeferredDisposeDrainTests.log"), deleteOnClose: true);
            objectLogDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "DeferredDisposeDrainTests.obj.log"), deleteOnClose: true);
            gatedLog = new GatedCompletionDevice(log);
            gatedObjectLog = new GatedCompletionDevice(objectLogDevice);
            tracker = new DeleteTracker();

            // Pages small enough for a test to fill one, and four object-log pages, the fewest an object log has, so a test can fill its ring.
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = gatedLog,
                ObjectLogDevice = gatedObjectLog,
                PageSize = MinKvLogPageSize,
                LogMemorySize = 1L << 15,
                ObjectLogPageSize = 1L << LogSettings.kMinPageSizeBits,
                ObjectLogMemorySize = (long)ObjectLog.MinPageCount << LogSettings.kMinPageSizeBits,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestObjectValue.Serializer(), new DeleteTrackingTriggers(tracker)),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        [TearDown]
        public void TearDown()
        {
            ObjectFlushInjection.Reset();

            // Let every held write complete before the store frees the pages they write from.
            if (store is not null)
                _ = ReleaseHeldWritesUntil(() => true, WaitTimeout);
            store?.Dispose();
            store = null;
            gatedLog?.Dispose();
            gatedLog = null;
            gatedObjectLog?.Dispose();
            gatedObjectLog = null;
            log?.Dispose();
            log = null;
            objectLogDevice?.Dispose();
            objectLogDevice = null;
            OnTearDown();
        }

        /// <summary>The store's epoch.</summary>
        LightEpoch Epoch => store.hlogBase.epoch;

        /// <summary>The object log ReadOnly flushes write; created on first use.</summary>
        ObjectLog MainObjectLog => store.hlogBase.RecoveryFlushObjectLog;

        void Upsert(int key)
        {
            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, int, TestObjectFunctionsDelete>(new TestObjectFunctionsDelete());
            _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, new TestObjectValue { value = key }, 0);
        }

        void Delete(int key)
        {
            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, int, TestObjectFunctionsDelete>(new TestObjectFunctionsDelete());
            _ = session.BasicContext.Delete(new TestObjectKey { key = key });
        }

        /// <summary>The address of the record the next upsert writes: the tail, or the first page's first valid address on an empty log.</summary>
        long NextRecordAddress()
        {
            var address = store.Log.TailAddress;
            var firstValidAddress = store.hlogBase.GetFirstValidLogicalAddressOnPage(store.hlogBase.GetPage(address));
            return address < firstValidAddress ? firstValidAddress : address;
        }

        /// <summary>Whether the record at <paramref name="logicalAddress"/> has its disposal marked.</summary>
        bool IsMarked(long logicalAddress) => store.hlogBase._wrapper.CreateLogRecord(logicalAddress).Info.DeferredDispose;

        /// <summary>Complete every held main-log write, each on this thread, which thereby runs any page flush callback that write completes.</summary>
        void ReleaseHeldMainLogWrites()
        {
            for (var i = 0; i < gatedLog.PendingCount; i++)
                gatedLog.ReleaseOnCallingThread(i);
        }

        /// <summary>Open both gates, and keep releasing what they hold until <paramref name="done"/> holds or <paramref name="timeout"/> passes:
        /// a released write's completion can issue more writes, and work waiting for a held write issues more once it has it.</summary>
        bool ReleaseHeldWritesUntil(Func<bool> done, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (true)
            {
                gatedLog.ReleaseAll();
                gatedObjectLog.ReleaseAll();
                var allCompleted = gatedLog.WaitForReleasedCompletions(timeout) & gatedObjectLog.WaitForReleasedCompletions(timeout);
                if (allCompleted && done())
                    return true;
                if (DateTime.UtcNow >= deadline)
                    return false;
                Thread.Sleep(10);
            }
        }

        /// <summary>Make the log durable with a ReadOnly flush, and return how many object-log bytes that flush wrote.</summary>
        long FlushForObjectLogBytes(ObjectLog objectLog)
        {
            var tailAddress = objectLog.TailAddress;
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            return objectLog.TailAddress - tailAddress;
        }

        /// <summary>Allocate unreferenced bytes in <paramref name="objectLog"/>, so that the next <paramref name="nextBytes"/> bytes it allocates
        /// end exactly at the end of a page; return that address.</summary>
        static long PadObjectLog(ObjectLog objectLog, long nextBytes)
        {
            var resumed = objectLog.epoch.ResumeIfNotProtected();
            try
            {
                long remaining = objectLog.RemainingOnPage(objectLog.TailAddress);
                if (remaining < nextBytes)
                {
                    _ = objectLog.Allocate((int)remaining);
                    remaining = objectLog.PageSize;
                }
                if (remaining > nextBytes)
                    _ = objectLog.Allocate((int)(remaining - nextBytes));

                var endAddress = objectLog.TailAddress + nextBytes;
                Assert.That(objectLog.GetOffsetOnPage(endAddress), Is.Zero, "The padding must leave the next bytes ending a page");
                return endAddress;
            }
            finally
            {
                if (resumed)
                    objectLog.epoch.Suspend();
            }
        }

        /// <summary>Upsert <paramref name="key"/>, start the new record's ReadOnly flush with its writes held, and delete the record, so that its
        /// disposal is marked; return the record's address. <see cref="CompleteHeldFlushOnThisThread"/> completes the flush.</summary>
        long UpsertAndDeleteDuringItsFlush(int key)
        {
            var address = NextRecordAddress();
            Upsert(key);
            var held = gatedLog.PendingCount;
            gatedLog.Gate = gatedObjectLog.Gate = true;

            // No other thread holds the epoch, so the shift runs the flush on this thread, and has issued all of its writes when it returns.
            store.hlogBase.ShiftReadOnlyAddressWithWait(store.Log.TailAddress, wait: false);
            Assert.That(gatedLog.PendingCount, Is.GreaterThan(held), "Precondition: the record's flush is held");
            gatedLog.Gate = gatedObjectLog.Gate = false;

            Assert.That(store.hlog.IsFrozenForFlush(address), Is.True, "Precondition: the record's flush is in flight");
            Delete(key);
            Assert.That(IsMarked(address), Is.True, "Precondition: the deletion of a record whose flush is in flight is marked");
            return address;
        }

        /// <summary>Complete the held flush on this thread: its object-log writes first, whose completion notifies the page's flush that its
        /// object bytes are durable, then its main-log writes, the last of which runs the page's flush callback here.</summary>
        void CompleteHeldFlushOnThisThread() => DeleteTracker.AsCompletionThread(() =>
        {
            for (var i = 0; i < gatedObjectLog.PendingCount; i++)
                gatedObjectLog.ReleaseOnCallingThread(i);
            ReleaseHeldMainLogWrites();
        });

        /// <summary>
        /// A flush completion hands the drain of a deletion that waited for the flush to the drain worker, rather than taking the store epoch on
        /// the completion thread. The record's object bytes are made durable first, so the main-log write is the last part of the page's flush,
        /// and its completion, which this thread runs, runs the page's flush callback. Without the hand-off the drain runs in that callback: in
        /// Debug builds the flush-completion contract check fails on the drain's epoch entry, and in Release builds the delete trigger runs on this
        /// thread.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void FlushCompletionHandsTheDrainToTheWorkerTest()
        {
            var address = UpsertAndDeleteDuringItsFlush(1);
            Assert.That(tracker.DeletedCount, Is.Zero, "Precondition: the deletion waits for the flush");

            CompleteHeldFlushOnThisThread();
            Assert.That(store.Log.FlushedUntilAddress, Is.GreaterThan(address), "Precondition: this thread completed the record's flush");

            Assert.That(store.hlogBase.WaitForDeferredDisposeDrains(WaitTimeout), Is.True, "The drain worker did not drain the flushed range");
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The drain must run the deletion once the flush completes");
            Assert.That(tracker.DeletedDuringACompletion, Is.Zero, "The drain ran in the flush's completion");

            // Eviction finds the mark claimed, so the deletion ran exactly once.
            store.Log.ShiftHeadAddress(store.Log.TailAddress, wait: true);
            Assert.That(store.Log.HeadAddress, Is.GreaterThan(address), "Precondition: the record was evicted");
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The deletion must run exactly once");
        }

        /// <summary>
        /// The two-page deadlock. One object-log flush completion completes the flushes of two main-log pages, P and then Q. P's range holds a mark,
        /// so P's drain takes the store epoch, which runs the pending start of the next ReadOnly flush. That flush starts mid-sector at the end of
        /// Q's, so it waits for Q's flush to complete, and Q's completion is the object-log completion's next notification. With the drain on the
        /// completion thread, that thread waits for itself. With the hand-off it returns, delivers Q's completion, and the worker's flush proceeds.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void OneObjectLogCompletionOfTwoPagesDoesNotWaitForItselfTest()
        {
            var objectLog = MainObjectLog;
            var sectorSize = (int)log.SectorSize;

            // The size of a record, and the object-log bytes that a flush of one record writes, which P's flush will write.
            var firstAddress = NextRecordAddress();
            Upsert(0);
            var recordSize = store.Log.TailAddress - firstAddress;
            var objectBytesPerRecord = FlushForObjectLogBytes(objectLog);
            Upsert(1);
            Assert.That(FlushForObjectLogBytes(objectLog), Is.EqualTo(objectBytesPerRecord), "Precondition: a flush of one record writes a fixed number of object-log bytes");

            // Fill the first page until one more record fits on it, and make all of it durable.
            var firstPageEnd = store.hlogBase.GetLogicalAddressOfStartOfPage(1);
            var key = 2;
            while (firstPageEnd - store.Log.TailAddress >= 2 * recordSize)
                Upsert(key++);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            // P's record is the last on the first page and Q's the first on the second, so Q's flush ends mid-sector.
            var pKey = key++;
            var pAddress = store.Log.TailAddress;
            Upsert(pKey);
            Upsert(key++);
            var qEnd = store.Log.TailAddress;
            Assert.That(store.hlogBase.GetPage(pAddress), Is.Zero, "Precondition: P's record is on the first page");
            Assert.That(qEnd - recordSize, Is.EqualTo(store.hlogBase.GetFirstValidLogicalAddressOnPage(1)), "Precondition: Q's record is the first on the second page");
            Assert.That(qEnd % sectorSize, Is.Not.Zero, "Precondition: Q's flush ends mid-sector");

            // P's object bytes end at the end of an object-log page, so Q's object-log write starts a page and is issued at once, rather than
            // after P's write completes. The object log's one advance over both writes then completes P's flush and Q's.
            var pObjectLogEnd = PadObjectLog(objectLog, objectBytesPerRecord);

            gatedLog.Gate = true;
            gatedObjectLog.Gate = true;
            store.hlogBase.ShiftReadOnlyAddressWithWait(qEnd, wait: false);
            Assert.That(objectLog.TailAddress, Is.EqualTo(pObjectLogEnd + objectBytesPerRecord), "Precondition: P's object bytes end at the end of an object-log page");
            Assert.That(gatedObjectLog.PendingCount, Is.GreaterThanOrEqualTo(2), "Precondition: P's and Q's object-log writes are held");

            // Both pages' main-log writes complete, so each page's flush waits only for its object bytes.
            ReleaseHeldMainLogWrites();
            Assert.That(store.Log.FlushedUntilAddress, Is.LessThanOrEqualTo(pAddress), "Precondition: P's flush waits for its object bytes");

            Delete(pKey);
            Assert.That(IsMarked(pAddress), Is.True, "Precondition: the deletion of P's record is marked");

            // The next ReadOnly flush, of the deletion's tombstone, starts at the end of Q's flush. The first holder keeps it from running; the
            // second keeps it pending once the first is gone, so that it runs on whichever thread next takes the epoch.
            using var olderHolder = new EpochHolder(Epoch);
            store.hlogBase.ShiftReadOnlyAddressWithWait(store.Log.TailAddress, wait: false);
            var nextFlushEnd = store.hlogBase.ReadOnlyAddress;
            using var newerHolder = new EpochHolder(Epoch);
            olderHolder.Release();
            Assert.That(store.hlogBase.SafeReadOnlyAddress, Is.EqualTo(qEnd), "Precondition: the next flush has not started");

            try
            {
                // Every object-log write but the first, which starts at the object log's FlushedUntilAddress, completes on this thread: Q's, and
                // P's second page if its padding spanned one. Each callback has returned before the next step, and none can advance the object
                // log past the first.
                var objectLogFlushedUntil = objectLog.FlushedUntilAddress;
                for (var i = 1; i < gatedObjectLog.PendingCount; i++)
                    gatedObjectLog.ReleaseOnCallingThread(i);
                Assert.That(objectLog.FlushedUntilAddress, Is.EqualTo(objectLogFlushedUntil), "Precondition: Q's object bytes alone do not advance the object log");

                // P's object-log write completes on a thread of its own, and the object log advances over both writes at once.
                var completion = Task.Run(() => DeleteTracker.AsCompletionThread(() => gatedObjectLog.ReleaseOnCallingThread(0)));
                Assert.That(completion.Wait(HangBound), Is.True,
                    "The completion thread waited for itself: P's drain started the next flush there, which waits for Q's flush to complete");
                Assert.That(store.Log.FlushedUntilAddress, Is.GreaterThanOrEqualTo(qEnd), "Q's flush did not complete");
                Assert.That(store.hlogBase.WaitForDeferredDisposeDrains(WaitTimeout), Is.True, "The drain worker did not drain P's range");
                Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The drain must run P's deletion once");
                Assert.That(tracker.DeletedDuringACompletion, Is.Zero, "The drain ran in the object-log flush's completion");
                Assert.That(store.hlogBase.SafeReadOnlyAddress, Is.EqualTo(nextFlushEnd), "Precondition: the drain's epoch entry started the next flush");
            }
            finally
            {
                // The gates open before the epoch holder goes, because a holder that is the last to leave the epoch runs the pending flush.
                gatedLog.ReleaseAll();
                gatedObjectLog.ReleaseAll();
                newerHolder.Dispose();
            }
        }

        /// <summary>
        /// A thread holds a value object's claim and the store epoch, as the proposed captures of superseded values into the main object log
        /// would, and waits for space in the object log's page ring, which a held object-log write keeps full. That write's completion completes a
        /// main-log page whose range holds a mark. With the drain on the completion thread, its epoch entry runs the pending ReadOnly flush of the
        /// record that holds the object, which spins for the claim; the completion never returns to set the flush event the waiting thread needs,
        /// and the waiting thread never releases the claim. With the hand-off, the completion returns and the waiting thread gets its space; the
        /// worker's flush then waits for the claim, which is only a wait.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void CompletionDoesNotWaitForAClaimHeldByAnObjectLogAllocationTest()
        {
            var objectLog = MainObjectLog;

            // Fill the first page. The first record on the second page holds O, the object the next ReadOnly flush claims first.
            var markedAddress = NextRecordAddress();
            const int markedKey = 0;
            var key = markedKey;
            while (true)
            {
                Upsert(key);
                if (store.hlogBase.GetPage(store.Log.TailAddress - 1) == 1)
                    break;
                key++;
            }
            var oAddress = store.hlogBase.GetFirstValidLogicalAddressOnPage(1);
            var o = (HeapObjectBase)store.hlogBase._wrapper.CreateLogRecord(oAddress).ValueObject;
            Assert.That(((TestObjectValue)o).value, Is.EqualTo(key), "Precondition: O's record is the first on the second page");

            // The first page's object bytes start on the object log's second page, so the completion of their writes moves the object log's
            // FlushedUntilAddress off its first page, which only that frees for the waiting allocation.
            _ = PadObjectLog(objectLog, nextBytes: 0);

            gatedLog.Gate = true;
            gatedObjectLog.Gate = true;
            store.hlogBase.ShiftReadOnlyAddressWithWait(store.hlogBase.GetLogicalAddressOfStartOfPage(1), wait: false);
            Assert.That(gatedObjectLog.PendingCount, Is.GreaterThanOrEqualTo(2), "Precondition: the padding's and the first page's object-log writes are held");
            ReleaseHeldMainLogWrites();

            Delete(markedKey);
            Assert.That(IsMarked(markedAddress), Is.True, "Precondition: the deletion of a record on the first page is marked");

            // The next ReadOnly flush, from the start of the second page, stays pending; see EpochHolder.
            using var olderHolder = new EpochHolder(Epoch);
            store.hlogBase.ShiftReadOnlyAddressWithWait(store.Log.TailAddress, wait: false);
            var nextFlushEnd = store.hlogBase.ReadOnlyAddress;

            // Every held object-log write but the first completes on this thread, each callback returning before the next step; the object log
            // cannot advance past the first.
            var objectLogFlushedUntil = objectLog.FlushedUntilAddress;
            for (var i = 1; i < gatedObjectLog.PendingCount; i++)
                gatedObjectLog.ReleaseOnCallingThread(i);
            Assert.That(objectLog.FlushedUntilAddress, Is.EqualTo(objectLogFlushedUntil), "Precondition: the object log cannot advance past its first held write");

            // An allocation of a page past the ring, PageCount pages after FlushedUntilAddress's, waits for a flush.
            var pagesBeforeTheWait = objectLog.PageCount + objectLog.GetPage(objectLogFlushedUntil) - 1 - objectLog.GetPage(objectLog.TailAddress);
            Assert.That(pagesBeforeTheWait, Is.GreaterThanOrEqualTo(0), "Precondition: the object log's ring has room before the wait");

            using var waiter = new ClaimedAllocationWaiter(Epoch, objectLog, o, pagesBeforeTheWait);
            Assert.That(waiter.AboutToWait.Wait(WaitTimeout), Is.True, $"The waiter did not reach its allocation: {waiter.Failure}");
            using var newerHolder = new EpochHolder(Epoch);
            olderHolder.Release();
            Assert.That(waiter.Allocated.Wait(TimeSpan.FromMilliseconds(200)), Is.False, "Precondition: the allocation waits for an object-log flush");
            Assert.That(store.hlogBase.SafeReadOnlyAddress, Is.EqualTo(store.hlogBase.GetLogicalAddressOfStartOfPage(1)), "Precondition: the next flush has not started");

            Task completion = null;
            try
            {
                completion = Task.Run(() => DeleteTracker.AsCompletionThread(() => gatedObjectLog.ReleaseOnCallingThread(0)));
                Assert.That(waiter.Allocated.Wait(HangBound), Is.True,
                    "The allocation never got its space: the completion that frees it spins, in the flush its drain started, for the claim the allocating thread holds");
                Assert.That(completion.Wait(HangBound), Is.True, "The completion thread did not return");
                Assert.That(waiter.Failure, Is.Null, "The waiter failed");

                // Only the drain worker takes the epoch now, so its epoch entry starts the next flush, which waits for O's claim and then for
                // object-log space.
                Assert.That(SpinWait.SpinUntil(() => store.hlogBase.SafeReadOnlyAddress == nextFlushEnd, HangBound), Is.True,
                    "Precondition: the drain's epoch entry started the next flush");
            }
            finally
            {
                // Without the hand-off the completion thread spins for the claim, and releasing it lets that thread go on. The gates open before
                // the epoch holder goes, because a holder that is the last to leave the epoch runs the pending flush, which needs object-log space.
                waiter.ReleaseClaim();
                gatedLog.ReleaseAll();
                gatedObjectLog.ReleaseAll();
                newerHolder.Dispose();
            }

            Assert.That(ReleaseHeldWritesUntil(() => waiter.IsDone && completion.IsCompleted && store.hlogBase.WaitForDeferredDisposeDrains(TimeSpan.Zero),
                WaitTimeout), Is.True, "The store did not wind down");
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The drain must run the deletion once");
            Assert.That(tracker.DeletedDuringACompletion, Is.Zero, "The drain ran in the object-log flush's completion");
        }

        /// <summary>
        /// Eviction runs a mark that the drain worker has not reached, and the worker, once it reaches the range, finds the mark claimed, so the
        /// deletion runs exactly once. The worker is held at the start of its drain, before it takes the epoch, so eviction is not held up.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void EvictionRunsAMarkTheHeldWorkerHasNotReachedTest()
        {
            if (!ObjectFlushInjection.IsAvailable)
                Assert.Ignore("ObjectFlushInjection is compiled out in Release, so the drain worker cannot be held.");

            using var workerHold = new WorkerHold();
            var address = UpsertAndDeleteDuringItsFlush(1);
            CompleteHeldFlushOnThisThread();
            Assert.That(workerHold.Held.Wait(WaitTimeout), Is.True, "The drain worker did not start the drain of the flushed range");
            Assert.That(tracker.DeletedCount, Is.Zero, "Precondition: the held worker has not drained");

            store.Log.ShiftHeadAddress(store.Log.TailAddress, wait: true);
            Assert.That(store.Log.HeadAddress, Is.GreaterThan(address), "Precondition: the record was evicted");
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "Eviction must run the mark the worker has not reached");

            workerHold.Resume();
            Assert.That(store.hlogBase.WaitForDeferredDisposeDrains(WaitTimeout), Is.True, "The resumed worker did not finish its drain");
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The resumed worker ran the deletion again");
        }

        /// <summary>
        /// Disposing the store while the drain worker is held at the start of a drain, with another range pending behind it, does not hang.
        /// Disposal waits for the held drain, which runs its deletion once, and drops the pending range, whose mark, like any mark no drain has
        /// reached, disposal drops along with the pages' objects.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        public void DisposeWithADrainHeldAndAnotherPendingDoesNotHangTest()
        {
            if (!ObjectFlushInjection.IsAvailable)
                Assert.Ignore("ObjectFlushInjection is compiled out in Release, so the drain worker cannot be held.");

            using var workerHold = new WorkerHold();
            _ = UpsertAndDeleteDuringItsFlush(1);
            CompleteHeldFlushOnThisThread();
            Assert.That(workerHold.Held.Wait(WaitTimeout), Is.True, "The drain worker did not start the drain of the first flushed range");

            // This flush completes on this thread while the worker is held, so its range is pending once this returns.
            _ = UpsertAndDeleteDuringItsFlush(2);
            CompleteHeldFlushOnThisThread();

            var dispose = Task.Run(store.Dispose);
            Assert.That(dispose.Wait(TimeSpan.FromMilliseconds(500)), Is.False, "Disposal must wait for the drain that is running");
            workerHold.Resume();
            Assert.That(dispose.Wait(HangBound), Is.True, "Disposal hung");
            store = null;
            Assert.That(tracker.DeletedCount, Is.EqualTo(1), "The held drain must run its deletion once, and disposal must drop the pending range");
        }
    }
}