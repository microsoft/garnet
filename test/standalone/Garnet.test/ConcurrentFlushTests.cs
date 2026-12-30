// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.networking;
using Garnet.server;
using NUnit.Framework;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test
{
    [TestFixture]
    public class ConcurrentFlushTests : TestBase
    {
        GarnetServer server;
        StoreWrapper wrapper;
        GarnetDatabase database;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            var args = TestContext.CurrentContext.Test.Arguments;
            var sublogCount = args.Length > 0 && args[0] is int count ? count : 1;
            var options = TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir,
                logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint,
                enableCluster: false,
                enableAOF: true,
                lowMemory: true,
                commitFrequencyMs: -1,
                sublogCount: sublogCount);
            server = new GarnetServer(options);
            server.Start();
            wrapper = server.Provider.StoreWrapper;
            database = wrapper.DefaultDatabase;
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public void ConcurrentFlushDatabaseAndFlushAll(int sublogCount, bool unsafeTruncateLog)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();
            db.StringSet("string", "value");
            db.HashSet("hash", "field", "value");
            using var start = new ManualResetEventSlim();
            var tasks = new Task[8];
            for (var i = 0; i < tasks.Length; i++)
            {
                var flushAll = (i & 1) != 0;
                tasks[i] = Task.Run(() =>
                {
                    start.Wait();
                    if (flushAll)
                        wrapper.FlushAllDatabases(unsafeTruncateLog);
                    else
                        wrapper.FlushDatabase(unsafeTruncateLog);
                });
            }

            start.Set();
            Assert.That(Task.WhenAll(tasks).Wait(TimeSpan.FromSeconds(30)), Is.True);
            Assert.That(db.KeyExists("string"), Is.False);
            Assert.That(db.KeyExists("hash"), Is.False);
        }

        [Test]
        public void ReplayCopySharesFlushSerialization()
        {
            var copy = new GarnetDatabase(database.Id, database, enableAof: false);
            using var started = new ManualResetEventSlim();
            Task flush;
            copy.FlushLock.WriteLock();
            try
            {
                flush = Task.Run(() =>
                {
                    started.Set();
                    wrapper.FlushDatabase(unsafeTruncateLog: false);
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(flush.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
            }
            finally
            {
                copy.FlushLock.WriteUnlock();
            }
            Assert.That(flush.Wait(TimeSpan.FromSeconds(10)), Is.True);
        }

        [Test]
        public void InvalidReplayBoundaryReleasesFlushLock()
        {
            var boundary = new AofAddress(1);
            boundary[0] = -1;
            Assert.Throws<GarnetException>(() =>
                DatabaseManagerBase.ReplayFlushDatabase(database, unsafeTruncateLog: false, boundary));

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            database.FlushLock.WriteLock(timeout.Token);
            database.FlushLock.WriteUnlock();
        }

        [Test]
        public void FlushSerializationDoesNotBlockAnotherDatabase()
        {
            Assert.That(wrapper.TryGetOrAddDatabase(1, out var other, out _), Is.True);
            Task flush;
            database.FlushLock.WriteLock();
            try
            {
                flush = Task.Run(() => wrapper.FlushDatabase(unsafeTruncateLog: false, dbId: other.Id));
                Assert.That(flush.Wait(TimeSpan.FromSeconds(10)), Is.True);
            }
            finally
            {
                database.FlushLock.WriteUnlock();
            }
        }

        [Test]
        public void FlushSerializationDoesNotBlockOrdinaryWrites()
        {
            database.FlushLock.WriteLock();
            try
            {
                var write = Task.Run(() =>
                {
                    using var session = (RespServerSession)server.Provider.GetSession(WireFormat.ASCII, null);
                    return session.basicGarnetApi.SET(
                        PinnedSpanByte.FromPinnedSpan("key"u8),
                        PinnedSpanByte.FromPinnedSpan("value"u8));
                });
                Assert.That(write.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(write.Result, Is.EqualTo(GarnetStatus.OK));
            }
            finally
            {
                database.FlushLock.WriteUnlock();
            }
        }

        [TestCase("DEFAULT")]
        [TestCase("SYNC")]
        [TestCase("API")]
        public void FlushUsesTheRequestedDatabase(string mode)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            redis.GetDatabase(0).StringSet("keep", "db0");
            redis.GetDatabase(1).StringSet("discard", "db1");
            var untouchedTail = database.AppendOnlyFile.Log.TailAddress;

            if (mode == "API")
                Assert.That(server.Store.FlushDB(dbId: 1), Is.True);
            else
            {
                object[] arguments = mode == "SYNC" ? ["SYNC"] : [];
                Assert.That(redis.GetDatabase(1).Execute("FLUSHDB", arguments).ToString(), Is.EqualTo("OK"));
            }

            Assert.That(redis.GetDatabase(0).StringGet("keep").ToString(), Is.EqualTo("db0"));
            Assert.That(redis.GetDatabase(1).KeyExists("discard"), Is.False);
            Assert.That(database.AppendOnlyFile.Log.TailAddress.Equals(untouchedTail), Is.True);
        }

        [TestCase("REPLICAOF")]
        [TestCase("SECONDARYOF")]
        [TestCase("SLAVEOF")]
        [TestCase("CLUSTER REPLICATE")]
        public void RecoveryCommandsAbortFlushTransactions(string command)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase();
            db.StringSet("original", "value");
            using var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Newlines);
            Assert.That(client.Execute("MULTI", 1), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("FLUSHDB SYNC", 1), Is.EqualTo("+QUEUED\r\n"));
            var request = command == "CLUSTER REPLICATE"
                ? $"{command} {new string('0', 40)}"
                : $"{command} 127.0.0.1 1";
            Assert.That(client.Execute(request, 1), Is.EqualTo("-ERR unknown command\r\n"));
            Assert.That(client.Execute("EXEC", 1),
                Is.EqualTo("-EXECABORT Transaction discarded because of previous errors.\r\n"));
            Assert.That(db.StringGet("original").ToString(), Is.EqualTo("value"));
        }

        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public async Task TransactionalFlushReusesAndReleasesExclusion(int sublogCount, bool abort)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            redis.GetDatabase(0).StringSet("original", "db0");
            redis.GetDatabase(1).StringSet("original", "db1");
            using var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes);
            Assert.That(client.Execute("SELECT 1", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("WATCH original", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("MULTI", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("FLUSHDB SYNC", 9), Is.EqualTo("+QUEUED\r\n"));
            Assert.That(client.Execute("FLUSHALL SYNC", 9), Is.EqualTo("+QUEUED\r\n"));
            Assert.That(client.Execute("FLUSHDB SYNC", 9), Is.EqualTo("+QUEUED\r\n"));
            if (abort)
                redis.GetDatabase(1).StringSet("original", "changed");

            var expected = abort ? "*-1\r\n" : "*3\r\n+OK\r\n+OK\r\n+OK\r\n";
            Assert.That(await Task.Run(() => client.Execute("EXEC", expected.Length)).WaitAsync(TimeSpan.FromSeconds(10)),
                Is.EqualTo(expected));
            Assert.That(redis.GetDatabase(0).KeyExists("original"), Is.EqualTo(abort));
            Assert.That(redis.GetDatabase(1).KeyExists("original"), Is.EqualTo(abort));
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            foreach (var db in wrapper.GetDatabasesSnapshot())
            {
                db.FlushLock.WriteLock(cancellation.Token);
                db.FlushLock.WriteUnlock();
            }
        }

        [TestCase(1, 0, false)]
        [TestCase(1, 0, true)]
        [TestCase(2, 1, false)]
        [TestCase(2, 1, true)]
        public async Task TransactionalBackgroundSaveAndFlushComplete(int sublogCount, int dbId, bool flushFirst)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            redis.GetDatabase(dbId).StringSet("original", "value");
            Assert.That(wrapper.TryGetDatabase(dbId, out var selected), Is.True);
            var lastSaveTime = selected.LastSaveTime;
            using var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes);
            Assert.That(client.Execute($"SELECT {dbId}", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("MULTI", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute(flushFirst ? "FLUSHDB SYNC" : "BGSAVE", 9), Is.EqualTo("+QUEUED\r\n"));
            Assert.That(client.Execute(flushFirst ? "BGSAVE" : "FLUSHDB SYNC", 9), Is.EqualTo("+QUEUED\r\n"));
            var expected = flushFirst
                ? "*2\r\n+OK\r\n+Background saving started\r\n"
                : "*2\r\n+Background saving started\r\n+OK\r\n";
            Assert.That(await Task.Run(() => client.Execute("EXEC", expected.Length)).WaitAsync(TimeSpan.FromSeconds(10)),
                Is.EqualTo(expected));
            Assert.That(redis.GetDatabase(dbId).KeyExists("original"), Is.False);
            Assert.That(() => selected.LastSaveTime, Is.GreaterThan(lastSaveTime).After(10_000, 10));
            Assert.That(selected.LastSaveSucceeded, Is.True);
        }

        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public async Task FlushTransactionWaitsBeforeRegisteringVersion(int sublogCount, bool streaming)
        {
            using var session = (RespServerSession)server.Provider.GetSession(WireFormat.ASCII, null);
            session.txnManager.commandFlags = TransactionCommandFlags.FlushDb;
            using var started = new ManualResetEventSlim();
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            using var iterator = new BlockingStreamingSnapshot();
            iterator.Continue.Set();
            database.FlushLock.WriteLock();
            var transaction = Task.Run(() =>
            {
                started.Set();
                var running = session.txnManager.Run();
                if (running)
                    session.txnManager.Reset(true);
                return running;
            });
            try
            {
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(transaction.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
                // This caller owns flush exclusion, so its checkpoint must not wait for the pending transaction.
                var success = streaming
                    ? (await database.TakeStreamingCheckpointUnderFlushLockAsync(iterator, cancellation.Token)).success
                    : await database.StateMachineDriver.RunAsync(
                        Checkpoint.Full(database.Store, CheckpointType.Snapshot, out _), cancellation.Token);
                Assert.That(success, Is.True);
                Assert.That(transaction.IsCompleted, Is.False);
            }
            finally
            {
                cancellation.Cancel();
                database.FlushLock.WriteUnlock();
                Assert.That(await transaction.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            }
        }

#if DEBUG
        [TestCase(1, false, false)]
        [TestCase(1, false, true)]
        [TestCase(1, true, false)]
        [TestCase(1, true, true)]
        [TestCase(2, false, false)]
        [TestCase(2, false, true)]
        [TestCase(2, true, false)]
        [TestCase(2, true, true)]
        [NonParallelizable]
        public async Task TransactionalFlushAndCheckpointComplete(int sublogCount, bool allDatabases, bool streaming)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            redis.GetDatabase(0).StringSet("original", "db0");
            redis.GetDatabase(1).StringSet("original", "db1");
            Assert.That(wrapper.TryGetDatabase(1, out var selected), Is.True);
            using var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes);
            Assert.That(client.Execute("SELECT 1", 5), Is.EqualTo("+OK\r\n"));
            Assert.That(client.Execute("MULTI", 5), Is.EqualTo("+OK\r\n"));
            var command = allDatabases ? "FLUSHALL" : "FLUSHDB";
            Assert.That(client.Execute($"{command} SYNC", 9), Is.EqualTo("+QUEUED\r\n"));
            Assert.That(client.Execute("SET after value", 9), Is.EqualTo("+QUEUED\r\n"));

            const ExceptionInjectionType pause = ExceptionInjectionType.Failover_Pause_Before_Transactional_Flush;
            using var scope = ExceptionInjectionHelper.EnabledScope(pause);
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            using var started = new ManualResetEventSlim();
            using var iterator = new BlockingStreamingSnapshot();
            iterator.Continue.Set();
            const string expected = "*2\r\n+OK\r\n+OK\r\n";
            var transaction = Task.Run(() => client.Execute("EXEC", expected.Length));
            Task<bool> checkpoint = null;
            try
            {
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(TimeSpan.FromSeconds(10));
                using var probe = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
                var lockAvailable = false;
                try
                {
                    Assert.Throws<OperationCanceledException>(() =>
                    {
                        selected.FlushLock.WriteLock(probe.Token);
                        lockAvailable = true;
                    }, "The admitted flush transaction must already own flush exclusion.");
                }
                finally
                {
                    if (lockAvailable)
                        selected.FlushLock.WriteUnlock();
                }
                checkpoint = Task.Run(async () =>
                {
                    started.Set();
                    return streaming
                        ? (await selected.TakeStreamingCheckpointAsync(iterator, cancellation.Token)).success
                        : await wrapper.TakeCheckpointAsync(background: false, dbId: selected.Id, token: cancellation.Token) == CheckpointStatus.Success;
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(checkpoint.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
                ExceptionInjectionHelper.EnableException(pause);
                Assert.That(await transaction.WaitAsync(TimeSpan.FromSeconds(5)), Is.EqualTo(expected),
                    "The transaction must finish while a concurrent checkpoint waits for flush exclusion.");
                Assert.That(await checkpoint.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            }
            finally
            {
                ExceptionInjectionHelper.SuspendParking();
                ExceptionInjectionHelper.DisableException(pause);
                cancellation.Cancel();
                try
                {
                    if (checkpoint != null)
                    {
                        try { await checkpoint.WaitAsync(TimeSpan.FromSeconds(10)); }
                        catch (OperationCanceledException) { }
                    }
                    await transaction.WaitAsync(TimeSpan.FromSeconds(10));
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }

            Assert.That(redis.GetDatabase(1).KeyExists("original"), Is.False);
            Assert.That(redis.GetDatabase(1).StringGet("after").ToString(), Is.EqualTo("value"));
            Assert.That(redis.GetDatabase(0).KeyExists("original"), Is.EqualTo(!allDatabases));
        }

        [TestCase(1, false)]
        [TestCase(2, true)]
        [NonParallelizable]
        public async Task AsyncFlushRetainsSelectedDatabase(int sublogCount, bool disconnect)
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            redis.GetDatabase(0).StringSet("keep", "db0");
            redis.GetDatabase(1).StringSet("discard", "db1");
            Assert.That(wrapper.TryGetOrAddDatabase(1, out var selected, out _), Is.True);
            var untouchedTail = database.AppendOnlyFile.Log.TailAddress;
            var selectedTail = selected.AppendOnlyFile.Log.TailAddress;
            var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes);
            try
            {
                Assert.That(client.Execute("SELECT 1", 5), Is.EqualTo("+OK\r\n"));
                const ExceptionInjectionType pause = ExceptionInjectionType.Flush_Pause_Before_Async_Execution;
                using (ExceptionInjectionHelper.EnabledScope(pause))
                {
                    try
                    {
                        Assert.That(client.Execute("FLUSHDB ASYNC", 5), Is.EqualTo("+OK\r\n"));
                        await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.That(client.Execute("SELECT 0", 5), Is.EqualTo("+OK\r\n"));
                        if (disconnect)
                        {
                            client.Dispose();
                            client = null;
                        }
                        Assert.That(redis.GetDatabase(1).StringGet("discard").ToString(), Is.EqualTo("db1"),
                            "ASYNC must acknowledge the queued operation before its execution.");
                    }
                    finally
                    {
                        ExceptionInjectionHelper.EnableException(pause);
                    }

                    Assert.That(() => selectedTail.AnyLesser(selected.AppendOnlyFile.Log.TailAddress) ||
                        untouchedTail.AnyLesser(database.AppendOnlyFile.Log.TailAddress), Is.True.After(10_000, 10));
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                    selected.FlushLock.WriteLock(timeout.Token);
                    selected.FlushLock.WriteUnlock();
                }

                Assert.That(redis.GetDatabase(0).StringGet("keep").ToString(), Is.EqualTo("db0"));
                Assert.That(redis.GetDatabase(1).KeyExists("discard"), Is.False);
                Assert.That(database.AppendOnlyFile.Log.TailAddress.Equals(untouchedTail), Is.True,
                    "A later SELECT must not redirect the queued flush or its AOF marker.");
            }
            finally
            {
                client?.Dispose();
            }
        }
#endif

        [TestCase(false)]
        [TestCase(true)]
        public void CheckpointWaitsForFlush(bool streaming)
        {
            using var started = new ManualResetEventSlim();
            using var iterator = new BlockingStreamingSnapshot();
            iterator.Continue.Set();
            Task<bool> checkpoint;
            database.FlushLock.WriteLock();
            try
            {
                checkpoint = Task.Run(async () =>
                {
                    started.Set();
                    return streaming
                        ? (await database.TakeStreamingCheckpointAsync(iterator)).success
                        : await wrapper.TakeCheckpointAsync(background: false) == CheckpointStatus.Success;
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(checkpoint.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
            }
            finally
            {
                database.FlushLock.WriteUnlock();
            }
            Assert.That(checkpoint.Wait(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(checkpoint.Result, Is.True);
        }

        [TestCase(1)]
        [TestCase(2)]
        public async Task BackgroundCheckpointReturnsBeforeFlushExclusion(int sublogCount)
        {
            using var started = new ManualResetEventSlim();
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            Task<CheckpointStatus> request;
            var lastSaveTime = database.LastSaveTime;
            database.FlushLock.WriteLock();
            try
            {
                request = Task.Run(() =>
                {
                    started.Set();
                    return wrapper.TakeCheckpointAsync(background: true, token: cancellation.Token);
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(request.Wait(TimeSpan.FromSeconds(1)), Is.True,
                    "BGSAVE must return without waiting for exclusion that its caller can own.");
                Assert.That(await request, Is.EqualTo(CheckpointStatus.Success));
                Assert.That(database.LastSaveTime, Is.EqualTo(lastSaveTime));
            }
            finally
            {
                database.FlushLock.WriteUnlock();
            }
            Assert.That(() => database.LastSaveTime, Is.GreaterThan(lastSaveTime).After(10_000, 10));
            Assert.That(database.LastSaveSucceeded, Is.True);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void CanceledCheckpointWaitDoesNotUnlockFlush(bool streaming)
        {
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            using var iterator = new BlockingStreamingSnapshot();
            using var started = new ManualResetEventSlim();
            Task flush;
            database.FlushLock.WriteLock();
            try
            {
                var checkpoint = Task.Run(async () => streaming
                    ? (await database.TakeStreamingCheckpointAsync(iterator, cancellation.Token)).success
                    : await wrapper.TakeCheckpointAsync(background: false, token: cancellation.Token) == CheckpointStatus.Success);
                if (streaming)
                    Assert.CatchAsync<OperationCanceledException>(async () => await checkpoint.WaitAsync(TimeSpan.FromSeconds(10)));
                else
                {
                    Assert.That(checkpoint.Wait(TimeSpan.FromSeconds(10)), Is.True);
                    Assert.That(checkpoint.Result, Is.False);
                }

                flush = Task.Run(() =>
                {
                    started.Set();
                    wrapper.FlushDatabase(unsafeTruncateLog: false);
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(flush.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
            }
            finally
            {
                database.FlushLock.WriteUnlock();
            }
            Assert.That(flush.Wait(TimeSpan.FromSeconds(10)), Is.True);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void StreamingCheckpointRetainsFlushLockUntilCompletion(bool cancel)
        {
            using var cancellation = new CancellationTokenSource();
            using var iterator = new BlockingStreamingSnapshot();
            using var started = new ManualResetEventSlim();
            var checkpoint = Task.Run(async () => await database.TakeStreamingCheckpointAsync(iterator, cancellation.Token));
            Task flush;
            try
            {
                Assert.That(iterator.Started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                flush = Task.Run(() =>
                {
                    started.Set();
                    wrapper.FlushDatabase(unsafeTruncateLog: false);
                });
                Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(flush.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
                if (cancel)
                {
                    cancellation.Cancel();
                    Assert.That(checkpoint.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
                    Assert.That(flush.IsCompleted, Is.False);
                }
            }
            finally
            {
                iterator.Continue.Set();
            }
            if (cancel)
                Assert.CatchAsync<OperationCanceledException>(async () => await checkpoint.WaitAsync(TimeSpan.FromSeconds(10)));
            else
            {
                Assert.That(checkpoint.Wait(TimeSpan.FromSeconds(10)), Is.True);
                Assert.That(checkpoint.Result.success, Is.True);
            }
            Assert.That(flush.Wait(TimeSpan.FromSeconds(10)), Is.True);
        }

        [Test]
        public void CanceledStreamingCheckpointDoesNotStartStateMachine()
        {
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            using var iterator = new BlockingStreamingSnapshot();
            Assert.CatchAsync<OperationCanceledException>(async () =>
                await database.TakeStreamingCheckpointAsync(iterator, cancellation.Token).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var checkpoint = wrapper.TakeCheckpointAsync(background: false, token: timeout.Token);
            Assert.That(checkpoint.Wait(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(checkpoint.Result, Is.EqualTo(CheckpointStatus.Success));
        }

        [TestCase(false)]
        [TestCase(true)]
        public void CheckpointPauseDoesNotBlockFlush(bool replay)
        {
            Assert.That(wrapper.TryPauseCheckpoints(), Is.True);
            try
            {
                var flush = Task.Run(() =>
                {
                    if (replay)
                        DatabaseManagerBase.ReplayFlushDatabase(database, unsafeTruncateLog: false, default);
                    else
                        wrapper.FlushDatabase(unsafeTruncateLog: false);
                });
                Assert.That(flush.Wait(TimeSpan.FromSeconds(10)), Is.True);
            }
            finally
            {
                wrapper.ResumeCheckpoints();
            }
        }

        sealed class BlockingStreamingSnapshot : IStreamingSnapshotIteratorFunctions, IDisposable
        {
            internal readonly ManualResetEventSlim Started = new();
            internal readonly ManualResetEventSlim Continue = new();

            public bool OnStart(Guid checkpointToken, long currentVersion, long nextVersion)
            {
                Started.Set();
                if (!Continue.Wait(TimeSpan.FromSeconds(30)))
                    ExceptionUtils.ThrowException(new TimeoutException("The streaming checkpoint callback was not released."));
                return true;
            }

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata,
                long numberOfRecords) where TSourceLogRecord : ISourceLogRecord => true;

            public void OnStop(bool completed, long numberOfRecords) { }

            public void OnException(Exception exception, long numberOfRecords) => ExceptionUtils.ThrowException(exception);

            public void Dispose()
            {
                Started.Dispose();
                Continue.Dispose();
            }
        }
    }
}