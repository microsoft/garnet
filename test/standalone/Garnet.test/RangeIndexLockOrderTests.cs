// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#if DEBUG
using System;
using System.Threading;
#endif
using System.Threading.Tasks;
using NUnit.Framework;
#if DEBUG
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;
#endif

namespace Garnet.test
{
    /// <summary>
    /// Tests that a RangeIndex operation holds no RangeIndex lock across a store call, so that it cannot deadlock with a delete or an eviction
    /// of its key, and that it still never uses a tree that was removed while it held no lock.
    /// </summary>
    /// <remarks>
    /// Terms used in these tests:
    /// <list type="bullet">
    /// <item>The <b>RangeIndex lock</b>: RangeIndexManager's per-key reader-writer lock. RI.GET, RI.SET and the other field operations hold
    /// it shared while they use the key's BfTree; a DEL, an expiration or a page eviction of the key's record takes it exclusive to remove the
    /// tree, while it holds the key's bucket latch (DEL, expiration) or the store epoch (eviction).</item>
    /// <item>The <b>stub</b>: the key's record in the store, which holds the tree's native pointer.</item>
    /// </list>
    /// Before the fix, an RI read took the shared lock and then read the stub with a store Read, so the Read could wait for a DEL that waited
    /// for the lock, or for a page close whose eviction trigger waited for it. The read now takes the lock after the Read, and confirms that no
    /// tree was removed in between. DEBUG-only hooks pause a read at the points where these interleavings happen.
    /// </remarks>
    [TestFixture]
    public class RangeIndexLockOrderTests : TestBase
    {
        /// <summary>The server under test; each test creates it with the options it needs.</summary>
        GarnetServer server;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            server = null;
            TestUtils.OnTearDown();
        }

#if DEBUG
        /// <summary>The RangeIndex key.</summary>
        const string Key = "ri";

        /// <summary>The field the tests set and read.</summary>
        const string Field = "field1";

        /// <summary>The value of <see cref="Field"/>.</summary>
        const string Value = "value1";

        /// <summary>Bounds each test's waits, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a test waits for an operation that must not be blocked by a paused read.</summary>
        static readonly TimeSpan UnblockedTimeout = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Holds an epoch on a dedicated thread until released, so that epoch actions that wait for every holder of an older epoch, such as a
        /// page close or a deferred tree disposal, stay queued until then.
        /// </summary>
        sealed class EpochHolder : IDisposable
        {
            /// <summary>The thread that holds the epoch.</summary>
            readonly Thread thread;

            /// <summary>Set once the thread holds the epoch.</summary>
            readonly ManualResetEventSlim acquired = new();

            /// <summary>Set to make the thread release the epoch.</summary>
            readonly ManualResetEventSlim release = new();

            internal EpochHolder(LightEpoch epoch)
            {
                thread = new Thread(() =>
                {
                    epoch.Resume();
                    acquired.Set();
                    release.Wait();
                    epoch.Suspend();
                })
                { IsBackground = true };
                thread.Start();
                ClassicAssert.IsTrue(acquired.Wait(Timeout), "The holder thread did not acquire the epoch");
            }

            /// <summary>Releases the epoch and waits until the thread has.</summary>
            internal void Release()
            {
                release.Set();
                ClassicAssert.IsTrue(thread.Join(Timeout), "The holder thread did not release the epoch");
            }

            public void Dispose()
            {
                if (!release.IsSet)
                    Release();
                acquired.Dispose();
                release.Dispose();
            }
        }

        /// <summary>
        /// Returns a hook that pauses the first thread to invoke it, setting <paramref name="paused"/> and waiting for
        /// <paramref name="resume"/>; later invocations do nothing.
        /// </summary>
        static Action PauseFirstCall(ManualResetEventSlim paused, ManualResetEventSlim resume)
        {
            var calls = 0;
            return () =>
            {
                if (Interlocked.Exchange(ref calls, 1) == 0)
                {
                    paused.Set();
                    _ = resume.Wait(Timeout);
                }
            };
        }

        /// <summary>Starts a server with RangeIndex enabled and creates <see cref="Key"/> with <see cref="Field"/> set.</summary>
        void StartServerWithIndex(string backend, string pageSize = default, int pageCount = 0)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableRangeIndexPreview: true, pageSize: pageSize, pageCount: pageCount);
            server.Start();

            using var connection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = connection.GetDatabase(0);
            ClassicAssert.AreEqual("OK", (string)db.Execute("RI.CREATE", Key, backend, "CACHESIZE", "65536", "MINRECORD", "8"));
            ClassicAssert.AreEqual("OK", (string)db.Execute("RI.SET", Key, Field, Value));
        }
#endif

        /// <summary>
        /// A DEL of the key must complete while an RI read of the key is paused before it reads the stub; the resumed read then reports the
        /// index missing.
        /// </summary>
        /// <remarks>
        /// Before the fix, the paused read already held the key's shared lock. The DEL took the key's bucket latch and then waited for the
        /// exclusive lock, and the read, once resumed, retried the bucket latch forever. The DEL's thread kept the store epoch meanwhile, so no
        /// flush or page close could finish either.
        /// </remarks>
        [Test]
        public async Task DeleteIsNotBlockedByReadAboutToReadStub()
        {
#if !DEBUG
            Assert.Ignore("Needs the DEBUG-only RangeIndex test hooks.");
            await Task.CompletedTask;
#else
            StartServerWithIndex("MEMORY");
            var rangeIndexManager = server.Provider.StoreWrapper.rangeIndexManager;

            // Separate connections: a server session runs one command at a time, so a DEL on the reader's connection would wait behind it.
            using var readerConnection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var deleterConnection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());

            using var paused = new ManualResetEventSlim();
            using var resume = new ManualResetEventSlim();
            rangeIndexManager.testBeforeStubRead = PauseFirstCall(paused, resume);
            try
            {
                // Pause an RI read at the start of its first attempt.
                var read = Task.Run(() => readerConnection.GetDatabase(0).Execute("RI.GET", Key, Field));
                ClassicAssert.IsTrue(paused.Wait(Timeout), "The RI read did not reach the hook");

                // The DEL completes while the read is paused, and removes the tree.
                var delete = Task.Run(() => deleterConnection.GetDatabase(0).KeyDelete(Key));
                ClassicAssert.IsTrue(delete.Wait(UnblockedTimeout), "The DEL waited for the paused RI read");
                ClassicAssert.IsTrue(await delete);
                ClassicAssert.AreEqual(0, rangeIndexManager.LiveIndexCount);

                // The resumed read finds the key deleted.
                resume.Set();
                var ex = Assert.ThrowsAsync<RedisServerException>(async () => await read.WaitAsync(Timeout));
                ClassicAssert.IsTrue(ex.Message.Contains("range index"), ex.Message);
            }
            finally
            {
                resume.Set();
                rangeIndexManager.testBeforeStubRead = null;
            }
#endif
        }

        /// <summary>
        /// If the key is deleted after an RI read has read the stub and before it takes the shared lock, the read must read the stub again and
        /// report the index missing, rather than use the tree the stub referenced.
        /// </summary>
        /// <remarks>
        /// The read holds no lock across its store Read, so this window exists; the read closes it by checking, under the lock, that no tree
        /// of a key that shares its key's slot of removal counts was removed since before the Read. The test holds the store epoch on another
        /// thread, which keeps the deleted tree from being disposed: a read that used the tree would return the deleted value, rather than
        /// touch freed memory.
        /// </remarks>
        [Test]
        public async Task ReadRereadsStubWhenTreeIsRemovedBeforeItLocks()
        {
#if !DEBUG
            Assert.Ignore("Needs the DEBUG-only RangeIndex test hooks.");
            await Task.CompletedTask;
#else
            StartServerWithIndex("MEMORY");
            var rangeIndexManager = server.Provider.StoreWrapper.rangeIndexManager;

            using var readerConnection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            using var deleterConnection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());

            using var epochHolder = new EpochHolder(server.Provider.StoreWrapper.DefaultDatabase.Epoch);
            using var paused = new ManualResetEventSlim();
            using var resume = new ManualResetEventSlim();
            rangeIndexManager.testBeforeSharedLock = PauseFirstCall(paused, resume);
            try
            {
                // Pause an RI read after it has read the stub, which references the live tree, and before it takes the shared lock.
                var read = Task.Run(() => readerConnection.GetDatabase(0).Execute("RI.GET", Key, Field));
                ClassicAssert.IsTrue(paused.Wait(Timeout), "The RI read did not reach the hook");

                // Delete the key, which removes the tree; the epoch holder keeps its disposal queued.
                var delete = Task.Run(() => deleterConnection.GetDatabase(0).KeyDelete(Key));
                ClassicAssert.IsTrue(delete.Wait(UnblockedTimeout), "The DEL waited for the paused RI read");
                ClassicAssert.IsTrue(await delete);
                ClassicAssert.AreEqual(0, rangeIndexManager.LiveIndexCount);

                // The resumed read must see the removal under the lock, read the stub again, and find the key deleted.
                resume.Set();
                var ex = Assert.ThrowsAsync<RedisServerException>(async () => await read.WaitAsync(Timeout),
                    "The RI read used the tree of a key deleted before it took the lock");
                ClassicAssert.IsTrue(ex.Message.Contains("range index"), ex.Message);
            }
            finally
            {
                resume.Set();
                rangeIndexManager.testBeforeSharedLock = null;
            }
#endif
        }

        /// <summary>
        /// An RI read whose stub's page is being evicted must complete. The read goes pending and waits for the page to close, and closing the
        /// page runs the stub's eviction trigger, which takes the key's exclusive lock.
        /// </summary>
        /// <remarks>
        /// Before the fix, the read held the key's shared lock while it waited, so the page close deadlocked with it, whether the close ran on
        /// another thread or, through the read's own epoch refreshes while it waited, on the read's thread. The test holds the store epoch on
        /// another thread so that the close stays queued until the read waits for it, which Tsavorite's DEBUG-only hook in that wait reports.
        /// </remarks>
        [Test]
        public async Task PendingReadIsNotDeadlockedByPageClose()
        {
#if !DEBUG
            Assert.Ignore("Needs the DEBUG-only Tsavorite test hook.");
            await Task.CompletedTask;
#else
            // Small pages, and a page count that bypasses the log size tracker, so that only this test moves ReadOnlyAddress and HeadAddress.
            const long PageSize = 4096;
            StartServerWithIndex("DISK", pageSize: "4k", pageCount: 64);
            var store = server.Provider.StoreWrapper.store;

            using var connection = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = connection.GetDatabase(0);

            // The stub is below the tail. Fill past the end of its page, so that a page-aligned HeadAddress can pass it.
            var stubPageEnd = (store.Log.TailAddress & ~(PageSize - 1)) + PageSize;
            for (var i = 0; store.Log.TailAddress < stubPageEnd + PageSize / 2; i++)
                ClassicAssert.IsTrue(db.StringSet($"fill{i}", "fill"));

            // Flush the log. The flush snapshots the tree to its flush file, from which a read restores it after the eviction.
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            // Evict the stub's page, keeping the page close queued behind the epoch holder.
            var newHeadAddress = store.Log.ReadOnlyAddress & ~(PageSize - 1);
            ClassicAssert.GreaterOrEqual(newHeadAddress, stubPageEnd);
            using var epochHolder = new EpochHolder(server.Provider.StoreWrapper.DefaultDatabase.Epoch);
            store.Log.ShiftHeadAddress(newHeadAddress, wait: false);

            using var waiting = new ManualResetEventSlim();
            store.testOnSpinWaitUntilClosed = waiting.Set;
            try
            {
                // The read goes pending and waits for the stub's page to close.
                var read = Task.Run(() => db.Execute("RI.GET", Key, Field));
                ClassicAssert.IsTrue(waiting.Wait(Timeout), "The RI read did not wait for its page to close");

                // Let the page close run; the read then restores the tree and returns the value.
                epochHolder.Release();
                var result = await read.WaitAsync(Timeout);
                ClassicAssert.AreEqual(Value, (string)result);
            }
            finally
            {
                store.testOnSpinWaitUntilClosed = null;
            }
#endif
        }
    }
}