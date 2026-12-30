// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    public class AofFlushReplayTests : TestBase
    {
        GarnetServer server;
        AofProcessor processor;

        [SetUp]
        public void Setup() => TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            processor?.Dispose();
            processor = null;
            server?.Dispose();
            server = null;
            TestUtils.OnTearDown();
        }

        void StartServer(int sublogCount = 1, int replayTaskCount = 1, bool recover = false, int commitFrequencyMs = -1)
        {
            var options = TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir,
                logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint,
                enableCluster: false,
                enableAOF: true,
                tryRecover: recover,
                lowMemory: true,
                commitFrequencyMs: commitFrequencyMs,
                sublogCount: sublogCount,
                replayTaskCount: replayTaskCount);
            options.FailOnRecoveryError = true;
            server = new GarnetServer(options);
            server.Start();
        }

        [TestCase(1, 1, AofEntryType.FlushDb, -1, false)]
        [TestCase(1, 2, AofEntryType.FlushAll, -1, false)]
        [TestCase(2, 2, AofEntryType.FlushDb, -1, false)]
        [TestCase(2, 2, AofEntryType.FlushAll, -1, false)]
        [TestCase(1, 1, AofEntryType.FlushDb, 0, false)]
        [TestCase(2, 2, AofEntryType.FlushAll, 0, false)]
        [TestCase(1, 1, AofEntryType.FlushDb, -1, true)]
        [TestCase(1, 2, AofEntryType.FlushAll, 0, true)]
        [TestCase(2, 1, AofEntryType.FlushDb, 0, true)]
        [TestCase(2, 2, AofEntryType.FlushAll, -1, true)]
        [TestCase(4, 4, AofEntryType.FlushDb, -1, false)]
        [TestCase(4, 2, AofEntryType.FlushAll, -1, true)]
        public async Task LiveFlushPersistsItsBoundaryAcrossRestarts(int sublogCount, int replayTaskCount, AofEntryType entryType,
            int commitFrequencyMs, bool asynchronous)
        {
            StartServer(sublogCount, replayTaskCount, commitFrequencyMs: commitFrequencyMs);
            AofAddress boundary;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase();
                db.StringSet("before:string", "old");
                db.HashSet("before:hash", "field", "old");
                Assert.That(await server.Provider.StoreWrapper.TakeCheckpointAsync(background: false),
                    Is.EqualTo(CheckpointStatus.Success));

                var log = server.Provider.StoreWrapper.appendOnlyFile.Log;
                boundary = log.TailAddress;
                Assert.That(db.Execute(entryType == AofEntryType.FlushDb ? "FLUSHDB" : "FLUSHALL", asynchronous ? "ASYNC" : "SYNC").ToString(),
                    Is.EqualTo("OK"));
                if (asynchronous)
                    Assert.That(() => boundary.AnyLesser(log.TailAddress), Is.True.After(10_000, 10),
                        "ASYNC acknowledges scheduling, so wait for the flush marker before appending later writes.");
                Assert.That(log.BeginAddress.Equals(boundary), Is.True);
                _ = await server.Store.CommitAOFAsync(default);
                for (var i = 0; i < sublogCount; i++)
                    AssertFlushMarker(log, boundary[i], i, entryType, 0, boundary);
                Assert.That(db.KeyExists("before:string"), Is.False);
                Assert.That(db.KeyExists("before:hash"), Is.False);
                db.StringSet("after", "new");
                _ = await server.Store.CommitAOFAsync(default);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(sublogCount, replayTaskCount, recover: true);
                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                var db = redis.GetDatabase();
                Assert.That(db.KeyExists("before:string"), Is.False);
                Assert.That(db.KeyExists("before:hash"), Is.False);
                Assert.That(db.StringGet("after").ToString(), Is.EqualTo("new"));
                Assert.That(server.Provider.StoreWrapper.appendOnlyFile.Log.BeginAddress.Equals(boundary), Is.True);
            }
        }

        [TestCase(1, false)]
        [TestCase(1, true)]
        [TestCase(2, false)]
        [TestCase(2, true)]
        public async Task LiveFlushRecordsEachAffectedDatabase(int sublogCount, bool flushAll)
        {
            StartServer(sublogCount);
            AofAddress expectedBegin0, boundary1;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                redis.GetDatabase(0).StringSet("before", "db0");
                redis.GetDatabase(1).StringSet("before", "db1");
                var wrapper = server.Provider.StoreWrapper;
                Assert.That(await wrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
                var db0 = wrapper.DefaultDatabase;
                Assert.That(wrapper.TryGetOrAddDatabase(1, out var db1, out _), Is.True);
                var boundary0 = db0.AppendOnlyFile.Log.TailAddress;
                boundary1 = db1.AppendOnlyFile.Log.TailAddress;
                expectedBegin0 = flushAll ? boundary0 : db0.AppendOnlyFile.Log.BeginAddress;

                Assert.That(redis.GetDatabase(1).Execute(flushAll ? "FLUSHALL" : "FLUSHDB", "SYNC").ToString(), Is.EqualTo("OK"));

                Assert.That(redis.GetDatabase(0).KeyExists("before"), Is.EqualTo(!flushAll));
                Assert.That(redis.GetDatabase(1).KeyExists("before"), Is.False);
                if (!flushAll)
                    Assert.That(db0.AppendOnlyFile.Log.TailAddress.Equals(boundary0), Is.True);
                _ = await server.Store.CommitAOFAsync(default);
                var entryType = flushAll ? AofEntryType.FlushAll : AofEntryType.FlushDb;
                for (var i = 0; i < sublogCount; i++)
                {
                    AssertFlushMarker(db1.AppendOnlyFile.Log, boundary1[i], i, entryType, 1, boundary1);
                    if (flushAll)
                        AssertFlushMarker(db0.AppendOnlyFile.Log, boundary0[i], i, entryType, 0, boundary0);
                }

                redis.GetDatabase(0).StringSet("after", "db0");
                redis.GetDatabase(1).StringSet("after", "db1");
                _ = await server.Store.CommitAOFAsync(default);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(sublogCount, recover: true);
                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                Assert.That(redis.GetDatabase(0).KeyExists("before"), Is.EqualTo(!flushAll));
                Assert.That(redis.GetDatabase(1).KeyExists("before"), Is.False);
                Assert.That(redis.GetDatabase(0).StringGet("after").ToString(), Is.EqualTo("db0"));
                Assert.That(redis.GetDatabase(1).StringGet("after").ToString(), Is.EqualTo("db1"));
                var wrapper = server.Provider.StoreWrapper;
                Assert.That(wrapper.DefaultDatabase.AppendOnlyFile.Log.BeginAddress.Equals(expectedBegin0), Is.True);
                Assert.That(wrapper.TryGetOrAddDatabase(1, out var db1, out _), Is.True);
                Assert.That(db1.AppendOnlyFile.Log.BeginAddress.Equals(boundary1), Is.True);
            }
        }

        [TestCase(1, 1, false)]
        [TestCase(1, 1, true)]
        [TestCase(1, 2, false)]
        [TestCase(1, 2, true)]
        [TestCase(2, 2, false)]
        [TestCase(2, 2, true)]
        public async Task SwapAndFlushRecoverTheSameAof(int sublogCount, int replayTaskCount, bool swapBeforeFlush)
        {
            StartServer(sublogCount, replayTaskCount);
            var persistedDbId = swapBeforeFlush ? 1 : 0;
            var flushedDbId = swapBeforeFlush ? 0 : 1;
            AofAddress boundary;
            using (var client = TestUtils.CreateRequest(countResponseType: CountResponseType.Bytes))
            {
                for (var dbId = 0; dbId < 2; dbId++)
                {
                    Assert.That(client.Execute($"SELECT {dbId}", 5), Is.EqualTo("+OK\r\n"));
                    Assert.That(client.Execute($"SET before db{dbId}", 5), Is.EqualTo("+OK\r\n"));
                }
                var wrapper = server.Provider.StoreWrapper;
                Assert.That(await wrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
                Assert.That(wrapper.TryGetOrAddDatabase(persistedDbId, out var database, out _), Is.True);
                var log = database.AppendOnlyFile.Log;

                Assert.That(client.Execute("SELECT 0", 5), Is.EqualTo("+OK\r\n"));
                if (swapBeforeFlush)
                    Assert.That(client.Execute("SWAPDB 0 1", 5), Is.EqualTo("+OK\r\n"));

                // SWAPDB records each database's new label in its AOF, so the flush's boundary is the tail after that record.
                boundary = log.TailAddress;
                Assert.That(client.Execute("FLUSHDB SYNC", 5), Is.EqualTo("+OK\r\n"));
                if (!swapBeforeFlush)
                    Assert.That(client.Execute("SWAPDB 0 1", 5), Is.EqualTo("+OK\r\n"));

                Assert.That(client.Execute($"SELECT {flushedDbId}", 5), Is.EqualTo("+OK\r\n"));
                Assert.That(client.Execute("EXISTS before", 4), Is.EqualTo(":0\r\n"));
                Assert.That(client.Execute("SET after flushed", 5), Is.EqualTo("+OK\r\n"));
                Assert.That(client.Execute($"SELECT {1 - flushedDbId}", 5), Is.EqualTo("+OK\r\n"));
                Assert.That(client.Execute("EXISTS before", 4), Is.EqualTo(":1\r\n"));
                Assert.That(client.Execute("SET after untouched", 5), Is.EqualTo("+OK\r\n"));
                _ = await server.Store.CommitAOFAsync(default);
                Assert.That(log.BeginAddress.Equals(boundary), Is.True);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(sublogCount, replayTaskCount, recover: true);
                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                // Recovery restores the labels SWAPDB recorded in the AOFs, so the flushed store comes back as the database it was flushed through.
                var flushed = redis.GetDatabase(flushedDbId);
                var untouched = redis.GetDatabase(1 - flushedDbId);
                Assert.That(flushed.KeyExists("before"), Is.False);
                Assert.That(flushed.StringGet("after").ToString(), Is.EqualTo("flushed"));
                Assert.That(untouched.StringGet("before").ToString(), Is.EqualTo($"db{1 - persistedDbId}"));
                Assert.That(untouched.StringGet("after").ToString(), Is.EqualTo("untouched"));
                Assert.That(server.Provider.StoreWrapper.TryGetOrAddDatabase(flushedDbId, out var database, out _), Is.True);
                Assert.That(database.AppendOnlyFile.Log.BeginAddress.Equals(boundary), Is.True);
            }
        }

        [TestCase(1, 1, false)]
        [TestCase(1, 2, true)]
        [TestCase(2, 1, true)]
        [TestCase(2, 2, false)]
        [TestCase(4, 2, false)]
        public async Task ConcurrentLiveFlushesRecoverLaterWrites(int sublogCount, int replayTaskCount, bool unsafeTruncateLog)
        {
            StartServer(sublogCount, replayTaskCount);
            AofAddress boundary;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase();
                for (var i = 0; i < 16; i++)
                    db.StringSet($"before:{i}", "old");
                db.HashSet("before:hash", "field", "old");
                var wrapper = server.Provider.StoreWrapper;
                Assert.That(await wrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
                var database = wrapper.DefaultDatabase;
                using var ready = new CountdownEvent(4);
                var flushes = new Task[4];
                database.FlushLock.WriteLock();
                try
                {
                    for (var i = 0; i < flushes.Length; i++)
                    {
                        var worker = i;
                        flushes[i] = Task.Factory.StartNew(() =>
                        {
                            ready.Signal();
                            switch (worker)
                            {
                                case 0:
                                    Assert.That(server.Store.FlushDB(unsafeTruncateLog: unsafeTruncateLog), Is.True);
                                    break;
                                case 1:
                                    wrapper.FlushDatabase(unsafeTruncateLog);
                                    break;
                                case 2:
                                    wrapper.FlushAllDatabases(unsafeTruncateLog);
                                    break;
                                case 3:
                                    object[] arguments = unsafeTruncateLog ? ["SYNC", "UNSAFETRUNCATELOG"] : ["SYNC"];
                                    Assert.That(db.Execute("FLUSHALL", arguments).ToString(), Is.EqualTo("OK"));
                                    break;
                            }
                        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
                    }
                    Assert.That(ready.Wait(TimeSpan.FromSeconds(10)), Is.True);
                    foreach (var flush in flushes)
                        Assert.That(flush.IsCompleted, Is.False, "All callers must contend on the held flush lock.");
                }
                finally
                {
                    database.FlushLock.WriteUnlock();
                }
                await Task.WhenAll(flushes).WaitAsync(TimeSpan.FromSeconds(30));

                var log = database.AppendOnlyFile.Log;
                boundary = log.BeginAddress;
                _ = await server.Store.CommitAOFAsync(default);
                for (var i = 0; i < sublogCount; i++)
                {
                    var header = MemoryMarshal.Read<AofHeader>(ReadRecord(log, boundary[i], i));
                    Assert.That(header.opType, Is.AnyOf(AofEntryType.FlushDb, AofEntryType.FlushAll));
                    Assert.That(header.UnsafeTruncateLog, Is.EqualTo(unsafeTruncateLog));
                    AssertFlushMarker(log, boundary[i], i, header.opType, 0, boundary);
                }

                for (var i = 0; i < 16; i++)
                {
                    Assert.That(db.KeyExists($"before:{i}"), Is.False);
                    db.StringSet($"after:{i}", $"new:{i}");
                }
                Assert.That(db.KeyExists("before:hash"), Is.False);
                db.HashSet("after:hash", "field", "new");
                _ = await server.Store.CommitAOFAsync(default);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(sublogCount, replayTaskCount, recover: true);
                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                var db = redis.GetDatabase();
                for (var i = 0; i < 16; i++)
                {
                    Assert.That(db.KeyExists($"before:{i}"), Is.False);
                    Assert.That(db.StringGet($"after:{i}").ToString(), Is.EqualTo($"new:{i}"));
                }
                Assert.That(db.KeyExists("before:hash"), Is.False);
                Assert.That(db.HashGet("after:hash", "field").ToString(), Is.EqualTo("new"));
                Assert.That(server.Provider.StoreWrapper.appendOnlyFile.Log.BeginAddress.Equals(boundary), Is.True);
            }
        }

        [TestCase(1)]
        [TestCase(2)]
        public async Task LiveFlushUsesConfiguredAofCommitPolicy(int sublogCount)
        {
            StartServer(sublogCount);
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            redis.GetDatabase().StringSet("before", "value");
            _ = await server.Store.CommitAOFAsync(default);
            var wrapper = server.Provider.StoreWrapper;
            var log = wrapper.appendOnlyFile.Log;
            var committed = log.CommittedUntilAddress;
            var boundary = log.TailAddress;

            wrapper.FlushAllDatabases(unsafeTruncateLog: false);

            Assert.That(log.BeginAddress.Equals(boundary), Is.True);
            Assert.That(boundary.AnyLesser(log.TailAddress), Is.True, "The flush must append a marker.");
            Assert.That(log.CommittedUntilAddress.Equals(committed), Is.True, "The flush must not force an AOF commit.");
            _ = await server.Store.CommitAOFAsync(default);
            for (var i = 0; i < sublogCount; i++)
                AssertFlushMarker(log, boundary[i], i, AofEntryType.FlushAll, 0, boundary);
        }

        [TestCase(1, 1, AofEntryType.FlushDb, true)]
        [TestCase(1, 2, AofEntryType.FlushDb, true)]
        [TestCase(2, 1, AofEntryType.FlushDb, true)]
        [TestCase(2, 2, AofEntryType.FlushDb, true)]
        [TestCase(1, 1, AofEntryType.FlushAll, true)]
        [TestCase(1, 2, AofEntryType.FlushAll, true)]
        [TestCase(2, 1, AofEntryType.FlushAll, true)]
        [TestCase(2, 2, AofEntryType.FlushAll, true)]
        [TestCase(1, 1, AofEntryType.FlushDb, false)]
        [TestCase(1, 2, AofEntryType.FlushDb, false)]
        [TestCase(2, 1, AofEntryType.FlushDb, false)]
        [TestCase(1, 1, AofEntryType.FlushAll, false)]
        [TestCase(1, 2, AofEntryType.FlushAll, false)]
        [TestCase(2, 1, AofEntryType.FlushAll, false)]
        public async Task FlushReplaysWithoutLosingLaterRecords(int sublogCount, int replayTaskCount, AofEntryType entryType, bool withRecordedBoundary)
        {
            StartServer(sublogCount, replayTaskCount);
            AofAddress boundary;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                db.StringSet("before:string", "old");
                db.HashSet("before:hash", "field", "old");
                Assert.That(await server.Provider.StoreWrapper.TakeCheckpointAsync(background: false),
                    Is.EqualTo(CheckpointStatus.Success));

                var log = server.Provider.StoreWrapper.appendOnlyFile.Log;
                boundary = withRecordedBoundary ? log.TailAddress : log.BeginAddress;
                if (withRecordedBoundary)
                    log.EnqueueSafeFlushAOF(entryType, unsafeTruncateLog: false, dbId: 0, boundary);
                else
                    log.EnqueueSafeFlushAOF(entryType, unsafeTruncateLog: false, dbId: 0);

                for (var i = 0; i < 16; i++)
                    db.StringSet($"after:{i}", $"value:{i}");
                db.HashSet("after:hash", "field", "new");
                _ = await server.Store.CommitAOFAsync(default);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(sublogCount, replayTaskCount, recover: true);

                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                var db = redis.GetDatabase();
                Assert.That(db.KeyExists("before:string"), Is.False);
                Assert.That(db.KeyExists("before:hash"), Is.False);
                for (var i = 0; i < 16; i++)
                    Assert.That(db.StringGet($"after:{i}").ToString(), Is.EqualTo($"value:{i}"));
                Assert.That(db.HashGet("after:hash", "field").ToString(), Is.EqualTo("new"));
                Assert.That(server.Provider.StoreWrapper.appendOnlyFile.Log.BeginAddress.Equals(boundary), Is.True,
                    "Replay must retain exactly the recorded prefix boundary, or leave it unchanged for legacy records.");
            }
        }

        [TestCase(AofEntryType.FlushDb, 0)]
        [TestCase(AofEntryType.FlushDb, 1)]
        [TestCase(AofEntryType.FlushDb, 255)]
        [TestCase(AofEntryType.FlushAll, 0)]
        [TestCase(AofEntryType.FlushAll, 1)]
        [TestCase(AofEntryType.FlushAll, 255)]
        public async Task RecordedFlushIsScopedToItsDatabase(AofEntryType entryType, int recordedDbId)
        {
            StartServer();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                redis.GetDatabase(0).StringSet("keep", "db0");
                redis.GetDatabase(1).StringSet("before", "db1");
                Assert.That(await server.Provider.StoreWrapper.TakeCheckpointAsync(background: false),
                    Is.EqualTo(CheckpointStatus.Success));
                Assert.That(server.Provider.StoreWrapper.TryGetOrAddDatabase(1, out var database, out _), Is.True);
                var log = database.AppendOnlyFile.Log;
                log.EnqueueSafeFlushAOF(entryType, unsafeTruncateLog: false, dbId: recordedDbId, log.TailAddress);
                redis.GetDatabase(0).StringSet("after", "db0");
                redis.GetDatabase(1).StringSet("after", "db1");
                _ = await server.Store.CommitAOFAsync(default);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                server.Dispose(false);
                server = null;
                StartServer(recover: true);
                using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                Assert.That(redis.GetDatabase(0).StringGet("keep").ToString(), Is.EqualTo("db0"));
                Assert.That(redis.GetDatabase(0).StringGet("after").ToString(), Is.EqualTo("db0"));
                Assert.That(redis.GetDatabase(1).KeyExists("before"), Is.False);
                Assert.That(redis.GetDatabase(1).StringGet("after").ToString(), Is.EqualTo("db1"));
            }
        }

        [Test]
        public async Task RecordedFlushDoesNotAppendOrUseCurrentTail([Values] bool asReplica)
        {
            StartServer();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();
            db.StringSet("before", "value");
            var wrapper = server.Provider.StoreWrapper;
            var log = wrapper.appendOnlyFile.Log;
            var boundary = log.TailAddress;
            log.EnqueueSafeFlushAOF(AofEntryType.FlushDb, unsafeTruncateLog: true, dbId: 0, boundary);
            db.StringSet("later", "value");
            _ = await server.Store.CommitAOFAsync(default);
            var record = ReadRecord(log, boundary[0]);
            var tail = log.TailAddress;
            processor = new AofProcessor(wrapper);

            Replay(processor, record, asReplica);

            Assert.That(db.KeyExists("before"), Is.False);
            Assert.That(db.KeyExists("later"), Is.False);
            Assert.That(log.BeginAddress.Equals(boundary), Is.True);
            Assert.That(log.TailAddress.Equals(tail), Is.True, "Replay must not append another flush marker.");

            log.TruncateUntil(tail);
            Replay(processor, record, asReplica);
            Assert.That(log.BeginAddress.Equals(tail), Is.True, "An older recorded boundary cannot rewind truncation.");
        }

        [TestCase(4, AofEntryType.FlushDb)]
        [TestCase(5, AofEntryType.FlushDb)]
        [TestCase(4, AofEntryType.FlushAll)]
        [TestCase(5, AofEntryType.FlushAll)]
        public void LegacyFlushClearsDataWithoutTruncation(byte headerVersion, AofEntryType entryType)
        {
            StartServer();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();
            db.StringSet("before", "value");
            var wrapper = server.Provider.StoreWrapper;
            var log = wrapper.appendOnlyFile.Log;
            var begin = log.BeginAddress;
            var tail = log.TailAddress;
            var header = new AofHeader
            {
                aofHeaderVersion = headerVersion,
                HeaderType = AofHeaderType.BasicHeader,
                opType = entryType,
                sessionID = -1
            };
            var record = new byte[AofHeader.TotalSize];
            MemoryMarshal.Write(record.AsSpan(), in header);
            processor = new AofProcessor(wrapper);

            Replay(processor, record, asReplica: false);

            Assert.That(db.KeyExists("before"), Is.False);
            Assert.That(log.BeginAddress.Equals(begin), Is.True);
            Assert.That(log.TailAddress.Equals(tail), Is.True);
        }

        [TestCase("missing-address")]
        [TestCase("header-only")]
        [TestCase("wrong-length")]
        [TestCase("negative-address")]
        [TestCase("past-tail")]
        [TestCase("legacy-version")]
        [TestCase("chunked")]
        public async Task InvalidRecordedBoundaryDoesNotClearData(string invalidRecord)
        {
            StartServer();
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();
            db.StringSet("keep", "value");
            var wrapper = server.Provider.StoreWrapper;
            var log = wrapper.appendOnlyFile.Log;
            var boundary = log.TailAddress;
            log.EnqueueSafeFlushAOF(AofEntryType.FlushDb, unsafeTruncateLog: false, dbId: 0, boundary);
            _ = await server.Store.CommitAOFAsync(default);
            var record = ReadRecord(log, boundary[0]);
            switch (invalidRecord)
            {
                case "missing-address":
                    Array.Resize(ref record, record.Length - 1);
                    break;
                case "header-only":
                    Array.Resize(ref record, AofHeader.TotalSize);
                    break;
                case "wrong-length":
                    record[AofHeader.TotalSize] = 1;
                    break;
                case "negative-address":
                    BitConverter.GetBytes(-1L).CopyTo(record, AofHeader.TotalSize + sizeof(int));
                    break;
                case "past-tail":
                    BitConverter.GetBytes(log.GetTailAddress(0) + 1).CopyTo(record, AofHeader.TotalSize + sizeof(int));
                    break;
                case "legacy-version":
                    record[0] = AofHeader.FlushTruncationAddressVersion - 1;
                    break;
                case "chunked":
                    record[1] = (byte)AofHeaderType.BasicChunkHeader;
                    break;
            }
            var begin = log.BeginAddress;
            var tail = log.TailAddress;
            processor = new AofProcessor(wrapper);

            Assert.Throws<GarnetException>(() => Replay(processor, record, asReplica: false));

            Assert.That(db.StringGet("keep").ToString(), Is.EqualTo("value"));
            Assert.That(log.BeginAddress.Equals(begin), Is.True);
            Assert.That(log.TailAddress.Equals(tail), Is.True);
        }

        [TestCase(2, false)]
        [TestCase(2, true)]
        [TestCase(4, false)]
        [TestCase(4, true)]
        public void InvalidLastSublogBoundaryDoesNotClearData(int sublogCount, bool pastTail)
        {
            StartServer(sublogCount);
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase();
            db.StringSet("keep:string", "value");
            db.HashSet("keep:hash", "field", "value");
            var wrapper = server.Provider.StoreWrapper;
            var database = wrapper.DefaultDatabase;
            var log = database.AppendOnlyFile.Log;
            var begin = log.BeginAddress;
            var tail = log.TailAddress;
            var boundary = tail;
            boundary[sublogCount - 1] = pastTail ? tail[sublogCount - 1] + 1 : -1;

            Assert.Throws<GarnetException>(() => DatabaseManagerBase.ReplayFlushDatabase(database, false, boundary));

            Assert.That(db.StringGet("keep:string").ToString(), Is.EqualTo("value"));
            Assert.That(db.HashGet("keep:hash", "field").ToString(), Is.EqualTo("value"));
            Assert.That(log.BeginAddress.Equals(begin), Is.True);
            Assert.That(log.TailAddress.Equals(tail), Is.True);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            database.FlushLock.WriteLock(timeout.Token);
            database.FlushLock.WriteUnlock();
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task MalformedPersistedFlushFailsRecovery(bool missingBoundary)
        {
            StartServer();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
                redis.GetDatabase().StringSet("before", "value");
            var log = server.Provider.StoreWrapper.appendOnlyFile.Log;
            var header = new AofHeader
            {
                HeaderType = AofHeaderType.BasicHeader,
                opType = AofEntryType.FlushDb,
                sessionID = -1
            };
            var record = new byte[AofHeader.TotalSize + (missingBoundary ? 0 : sizeof(int) + sizeof(long))];
            MemoryMarshal.Write(record.AsSpan(), in header);
            if (!missingBoundary)
            {
                BitConverter.GetBytes(sizeof(long)).CopyTo(record, AofHeader.TotalSize);
                BitConverter.GetBytes(-1L).CopyTo(record, AofHeader.TotalSize + sizeof(int));
            }
            log.SingleLog.Enqueue(record);
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = null;

            var options = TestUtils.GetGarnetServerOptions(
                checkpointDir: TestUtils.MethodTestDir, logDir: TestUtils.MethodTestDir,
                endpoint: TestUtils.EndPoint, enableCluster: false, enableAOF: true,
                tryRecover: true, lowMemory: true, commitFrequencyMs: -1);
            options.FailOnRecoveryError = true;
            server = new GarnetServer(options);
            var exception = Assert.Catch(() => server.Start());
            Assert.That(exception.ToString(), Does.Contain("flush").IgnoreCase);
        }

        static unsafe void AssertFlushMarker(GarnetLog log, long address, int sublogIdx, AofEntryType entryType, int dbId,
            in AofAddress boundary)
        {
            var record = ReadRecord(log, address, sublogIdx);
            var header = MemoryMarshal.Read<AofHeader>(record);
            Assert.That(header.aofHeaderVersion, Is.GreaterThanOrEqualTo(AofHeader.FlushTruncationAddressVersion));
            Assert.That(header.opType, Is.EqualTo(entryType));
            Assert.That(header.databaseId, Is.EqualTo(dbId));
            fixed (byte* ptr = record)
            {
                var payload = AofHeader.SkipHeader(ptr);
                Assert.That(*(int*)payload, Is.EqualTo(boundary.Length * sizeof(long)));
                var addresses = new ReadOnlySpan<long>(payload + sizeof(int), boundary.Length);
                for (var i = 0; i < addresses.Length; i++)
                    Assert.That(addresses[i], Is.EqualTo(boundary[i]));
            }
            Assert.That(log.GetSubLog(sublogIdx).CommittedUntilAddress,
                Is.GreaterThanOrEqualTo(address + log.HeaderSize + record.Length));
        }

        static byte[] ReadRecord(GarnetLog log, long address, int sublogIdx = 0)
        {
            using var scan = log.Scan(sublogIdx, address, log.GetTailAddress(sublogIdx));
            Assert.That(scan.GetNext(out var record, out _, out _), Is.True);
            return record;
        }

        static unsafe void Replay(AofProcessor processor, byte[] record, bool asReplica)
        {
            fixed (byte* ptr = record)
                processor.ProcessAofRecordInternal(0, ptr, record.Length, asReplica, out _);
        }
    }
}