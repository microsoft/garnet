// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test
{
    [TestFixture]
    public class RespAofTests : TestBase
    {
        GarnetServer server;
        private IReadOnlyDictionary<string, RespCommandsInfo> respCustomCommandsInfo;

        static readonly SortedSetEntry[] entries =
        [
            new SortedSetEntry("a", 1),
            new SortedSetEntry("b", 2),
            new SortedSetEntry("c", 3),
            new SortedSetEntry("d", 4),
            new SortedSetEntry("e", 5),
            new SortedSetEntry("f", 6),
            new SortedSetEntry("g", 7),
            new SortedSetEntry("h", 8),
            new SortedSetEntry("i", 9),
            new SortedSetEntry("j", 10)
        ];

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            ClassicAssert.IsTrue(TestUtils.TryGetCustomCommandsInfo(out respCustomCommandsInfo));
            ClassicAssert.IsNotNull(respCustomCommandsInfo);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, lowMemory: true);
            server.Start();
        }

        [TearDown]
        public void TearDown()
        {
            server.Dispose();
            TestUtils.OnTearDown();
        }

        [Test]
        public async Task AofSetValueConditionalRecoverTestAsync([Values] bool evict, [Values("IFEQ", "IFNE", "IFDEQ", "IFDNE")] string condition)
        {
            long expiration;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                db.Execute("SET", "clear", "old", "EX", 60);
                db.Execute("SET", "keep", "old", "EX", 60);
                expiration = (long)db.Execute("PEXPIRETIME", "keep");
                if (evict)
                    server.Provider.StoreWrapper.store.Log.FlushAndEvict(wait: true);

                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "clear", "new", condition, ComparisonFor(condition, condition is "IFEQ" or "IFDEQ" ? "old" : "different")));
                ClassicAssert.AreEqual("old", (string)db.Execute("SET", "keep", "new", "KEEPTTL", condition, ComparisonFor(condition, condition is "IFEQ" or "IFDEQ" ? "old" : "different"), "GET"));
                ClassicAssert.IsTrue(db.Execute("SET", "clear", "rejected", condition, ComparisonFor(condition, condition is "IFEQ" or "IFDEQ" ? "old" : "new"), "EX", 120).IsNull);
                ClassicAssert.IsTrue(db.Execute("SET", "missing", "new", "IFEQ", "").IsNull);
                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "created", "new", "IFNE", ""));
                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "created-digest", "new", "IFDNE", "bad"));
                db.Execute("SET", "expired-digest", "old", "PX", 20);
                if (evict)
                    server.Provider.StoreWrapper.store.Log.FlushAndEvict(wait: true);
                await Task.Delay(50);
                ClassicAssert.IsTrue(db.Execute("SET", "expired-digest", "new", "IFDNE", "bad", "GET").IsNull);

                db.Execute("SET", "deterministic", "old", "PX", 200);
                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "deterministic", "new", condition, ComparisonFor(condition, condition is "IFEQ" or "IFDEQ" ? "old" : "different")));
            }

            _ = await server.Store.CommitAOFAsync(default);
            await Task.Delay(250);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                ClassicAssert.AreEqual("new", (string)db.StringGet("clear"));
                ClassicAssert.AreEqual(-1, (long)db.Execute("PTTL", "clear"));
                ClassicAssert.AreEqual("new", (string)db.StringGet("keep"));
                ClassicAssert.AreEqual(expiration, (long)db.Execute("PEXPIRETIME", "keep"));
                ClassicAssert.AreEqual("new", (string)db.StringGet("deterministic"));
                ClassicAssert.IsFalse(db.KeyExists("missing"));
                ClassicAssert.AreEqual("new", (string)db.StringGet("created"));
                ClassicAssert.AreEqual("new", (string)db.StringGet("created-digest"));
                ClassicAssert.AreEqual("new", (string)db.StringGet("expired-digest"));
                ClassicAssert.AreEqual(-1, (long)db.Execute("PTTL", "expired-digest"));
            }
        }

        [Test]
        public async Task AofDeleteValueConditionalRecoverTestAsync([Values(0, 1, 2)] int storageRegion)
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                foreach (var key in new[] { "alias", "equal", "not-equal", "keep-equal", "keep-not-equal", "digest-equal", "digest-not-equal", "keep-digest" })
                    db.StringSet(key, "old");
                var store = server.Provider.StoreWrapper.store;
                if (storageRegion == 1)
                    store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                else if (storageRegion == 2)
                    store.Log.FlushAndEvict(wait: true);

                ClassicAssert.AreEqual(1, (long)db.Execute("DELIFEQ", "alias", "old"));
                ClassicAssert.AreEqual(1, (long)db.Execute("DELEX", "equal", "IFEQ", "old"));
                ClassicAssert.AreEqual(1, (long)db.Execute("DELEX", "not-equal", "IFNE", "different"));
                ClassicAssert.AreEqual(0, (long)db.Execute("DELIFEQ", "keep-equal", "different"));
                ClassicAssert.AreEqual(0, (long)db.Execute("DELEX", "keep-not-equal", "IFNE", "old"));
                ClassicAssert.AreEqual(1, (long)db.Execute("DELEX", "digest-equal", "IFDEQ", ComparisonFor("IFDEQ", "old")));
                ClassicAssert.AreEqual(1, (long)db.Execute("DELEX", "digest-not-equal", "IFDNE", ComparisonFor("IFDNE", "different")));
                ClassicAssert.AreEqual(0, (long)db.Execute("DELEX", "keep-digest", "IFDEQ", ComparisonFor("IFDEQ", "different")));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                ClassicAssert.IsFalse(db.KeyExists("alias"));
                ClassicAssert.IsFalse(db.KeyExists("equal"));
                ClassicAssert.IsFalse(db.KeyExists("not-equal"));
                ClassicAssert.AreEqual("old", (string)db.StringGet("keep-equal"));
                ClassicAssert.AreEqual("old", (string)db.StringGet("keep-not-equal"));
                ClassicAssert.IsFalse(db.KeyExists("digest-equal"));
                ClassicAssert.IsFalse(db.KeyExists("digest-not-equal"));
                ClassicAssert.AreEqual("old", (string)db.StringGet("keep-digest"));
            }
        }

        [Test]
        public async Task AofRmwDeleteRecoverTestAsync([Values(0, 1, 2)] int storageRegion,
            [Values("GETDEL", "DELIFGREATER")] string command)
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                ClassicAssert.AreEqual(1, (long)db.Execute("SETWITHETAG", "deleted", "old"));
                ClassicAssert.AreEqual(1, (long)db.Execute("SETWITHETAG", "kept", "old"));
                var store = server.Provider.StoreWrapper.store;
                if (storageRegion == 1)
                    store.Log.Flush(wait: true);
                else if (storageRegion == 2)
                    store.Log.FlushAndEvict(wait: true);

                var aof = server.Provider.StoreWrapper.appendOnlyFile.Log;
                var before = aof.GetTailAddress(0);
                if (command == "GETDEL")
                    ClassicAssert.IsTrue(db.Execute(command, "missing").IsNull);
                else
                {
                    ClassicAssert.AreEqual(0, (long)db.Execute(command, "missing", 2));
                    ClassicAssert.AreEqual(0, (long)db.Execute(command, "kept", 1));
                }
                ClassicAssert.AreEqual(before, aof.GetTailAddress(0), "No-op deletions must not append to AOF.");

                if (command == "GETDEL")
                    ClassicAssert.AreEqual("old", (string)db.Execute(command, "deleted"));
                else
                    ClassicAssert.AreEqual(1, (long)db.Execute(command, "deleted", 2));
                ClassicAssert.IsFalse(db.KeyExists("deleted"));
                ClassicAssert.Greater(aof.GetTailAddress(0), before, "A successful deletion must append to AOF.");
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true);
            server.Start();
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase();
                ClassicAssert.IsFalse(db.KeyExists("deleted"));
                ClassicAssert.AreEqual("old", (string)db.StringGet("kept"));
                ClassicAssert.IsFalse(db.KeyExists("missing"));
            }
        }

        private static string ComparisonFor(string condition, string value)
            => condition is "IFDEQ" or "IFDNE"
                ? System.IO.Hashing.XxHash3.HashToUInt64(System.Text.Encoding.UTF8.GetBytes(value)).ToString("x16")
                : value;

        [Test]
        public async Task AofUpsertStoreRecoverTestAsync()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
            }
        }

        [Test, CancelAfter(60_000)]
        public void ParallelRecoveryOwnsEpochForCommittedPrefixWithMutableSuffix(
            [Values(2, 3)] int replayTaskCount)
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true,
                commitFrequencyMs: -1, replayTaskCount: replayTaskCount, memorySize: "1m",
                pageSize: "16k", aofMemorySize: "128k", aofPageSize: "32k");
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            Assert.That(db.StringSet("recovery-first", "one"), Is.True);
            _ = db.Execute("COMMITAOF");
            Assert.That(db.StringSet("recovery-second", "two"), Is.True);
            _ = db.Execute("COMMITAOF");
            var storeWrapper = server.Provider.StoreWrapper;
            var committedPrefix = storeWrapper.TailAddress;

            // A mutable suffix makes replayed commit metadata advance the read-only boundary.
            Assert.That(db.KeyDelete(["recovery-first", "recovery-second"]), Is.EqualTo(2));
            Assert.That(storeWrapper.TailAddress[0], Is.GreaterThan(committedPrefix[0]));
            Assert.That(db.KeyExists("recovery-first"), Is.False);
            Assert.That(db.KeyExists("recovery-second"), Is.False);

            var replayedUntil = storeWrapper.ReplayAOF(committedPrefix);
            Assert.That(replayedUntil[0], Is.EqualTo(committedPrefix[0]));
            Assert.That(db.StringGet("recovery-first"), Is.EqualTo((RedisValue)"one"));
            Assert.That(db.StringGet("recovery-second"), Is.EqualTo((RedisValue)"two"));
        }

        [Test, CancelAfter(60_000)]
        public void ReplayReportsAddressReachedWhenRequestedAddressIsNotCommitted()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, commitFrequencyMs: -1);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            Assert.That(db.StringSet("committed", "one"), Is.True);
            _ = db.Execute("COMMITAOF");
            var storeWrapper = server.Provider.StoreWrapper;
            var committed = storeWrapper.TailAddress;

            // The replay cannot pass the committed prefix, so the address it reports must not be the requested one
            Assert.That(db.StringSet("uncommitted", "two"), Is.True);
            var requested = storeWrapper.TailAddress;
            Assert.That(requested[0], Is.GreaterThan(committed[0]));

            var replayedUntil = storeWrapper.ReplayAOF(requested);
            Assert.That(replayedUntil[0], Is.LessThan(requested[0]));
            Assert.That(replayedUntil[0], Is.GreaterThanOrEqualTo(committed[0]));
        }

        [Test, CancelAfter(60_000)]
        public void MultiLogReplayReportsBeginAddressWhenSublogHasNoRecoveredCommit()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, commitFrequencyMs: -1, aofPhysicalSublogCount: 2);
            server.Start();

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
            var db = redis.GetDatabase(0);
            var storeWrapper = server.Provider.StoreWrapper;
            var begin = storeWrapper.appendOnlyFile.Log.BeginAddress;

            // An empty requested range needs no replay, so it is complete even without recovered commit metadata
            var emptyRange = storeWrapper.ReplayAOF(begin);
            Assert.That(emptyRange.EqualsAll(begin), Is.True);

            for (var i = 0; i < 100; i++)
                Assert.That(db.StringSet($"key{i}", "value"), Is.True);
            var requested = storeWrapper.TailAddress;
            Assert.That(requested.AnyGreater(begin), Is.True);

            // No sublog has committed metadata, so nothing is replayed and the requested address must not be reported
            var replayedUntil = storeWrapper.ReplayAOF(requested);
            Assert.That(replayedUntil.EqualsAll(begin), Is.True, $"replayed {replayedUntil}, begin {begin}, requested {requested}");
            Assert.That(replayedUntil.EqualsAll(requested), Is.False);
        }

        [Test]
        public async Task AofSetConditionalOnNonStringKeysRecoverTestAsync()
        {
            DateTime? expireTime;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                _ = db.ListRightPush("list", ["a", "b"]);
                _ = db.HashSet("hash", "f", "v");
                _ = db.SetAdd("set", "m");
                ClassicAssert.IsTrue(db.KeyExpire("set", TimeSpan.FromSeconds(100)));
                expireTime = db.KeyExpireTime("set");

                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "list", "v1", "XX"));
                ClassicAssert.IsTrue(db.Execute("SET", "hash", "v2", "NX").IsNull);
                ClassicAssert.AreEqual("OK", (string)db.Execute("SET", "set", "v3", "KEEPTTL", "XX"));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual("v1", (string)db.StringGet("list"));
                ClassicAssert.AreEqual(RedisType.Hash, db.KeyType("hash"));
                ClassicAssert.AreEqual("v", (string)db.HashGet("hash", "f"));
                ClassicAssert.AreEqual("v3", (string)db.StringGet("set"));
                ClassicAssert.AreEqual(expireTime, db.KeyExpireTime("set"));
            }
        }

        [Test]
        public async Task AofShardedRecoverWritesBetweenCommitsTestAsync()
        {
            // Recovery replays the resident tail page under epoch protection, so each commit between writes must end its chunk
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, aofPhysicalSublogCount: 2);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 8; i++)
                {
                    db.StringSet($"key{i}", $"value{i}");
                    _ = await server.Store.CommitAOFAsync(default);
                }
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, aofPhysicalSublogCount: 2);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 8; i++)
                    ClassicAssert.AreEqual($"value{i}", (string)db.StringGet($"key{i}"));
            }
        }

        [Test, CancelAfter(60_000)]
        public async Task AofShardedRecoverSkipsCommitsPastSequenceLimitTestAsync(CancellationToken cancellationToken)
        {
            // Sublog 0 commits past sublog 1, so recovery stops sublog 0 at sublog 1's last commit; adjacent commits after
            // that point arrive in their own chunk and must not be applied
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, commitFrequencyMs: -1, aofPhysicalSublogCount: 2);
            server.Start();

            var appendOnlyFile = server.Provider.StoreWrapper.appendOnlyFile;
            var key = Enumerable.Range(0, 100).Select(i => $"key{i}").First(k => appendOnlyFile.Log.GetPhysicalSublogIdx(Encoding.ASCII.GetBytes(k)) == 0);
            var sublog = appendOnlyFile.Log.GetSubLog(0);
            long prefixCommit;

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                Assert.That(db.StringSet(key, "committed"), Is.True);
                _ = await server.Store.CommitAOFAsync(cancellationToken);
                prefixCommit = sublog.CommittedUntilAddress;
                Assert.That(db.StringSet(key, "past-limit"), Is.True);
            }

            // Commit only sublog 0, twice, with cookies past every write
            for (var i = 0; i < 2; i++)
                sublog.Commit(spinWait: true, cookie: BitConverter.GetBytes(appendOnlyFile.seqNumGen.GetSequenceNumber()));
            Assert.That(sublog.CommittedUntilAddress, Is.GreaterThan(prefixCommit));

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, commitFrequencyMs: -1, aofPhysicalSublogCount: 2);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
                Assert.That((string)redis.GetDatabase(0).StringGet(key), Is.EqualTo("committed"));

            // The commit worker applies replayed commit metadata asynchronously; wait for it, then make sure it stays put
            var recovered = server.Provider.StoreWrapper.appendOnlyFile.Log.GetSubLog(0);
            Assert.That(() => recovered.CommittedUntilAddress, Is.EqualTo(prefixCommit).After(5_000, 10));
            await Task.Delay(200, cancellationToken);
            Assert.That(recovered.CommittedUntilAddress, Is.EqualTo(prefixCommit), "Commit metadata past the recovery limit must not be applied.");
        }

        [Test]
        public async Task AofUpsertStoreAutoCommitRecoverTestAsync()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");
            }

            await server.Store.WaitForCommitAsync();
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
            }
        }

        [Test]
        [CancelAfter(10_000)]
        public async Task AofUpsertStoreCommitTaskRecoverTestAsync()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: false, enableAOF: true, commitFrequencyMs: 100);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");
            }

            await server.Store.WaitForCommitAsync();
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
            }
        }

        [Test]
        public void AofUpsertStoreAutoCommitCommitWaitRecoverTest()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: false, enableAOF: true, commitWait: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");
            }
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
            }
        }

        [Test]
        [SuppressMessage("Usage", "SER304:Repeated queued operations may suit the variadic overload", Justification = "Separate ops are intentional")]
        public void AofTransactionStoreAutoCommitCommitWaitRecoverTest()
        {
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: false, enableAOF: true, commitWait: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var transaction = db.CreateTransaction();
                _ = transaction.StringSetAsync("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                _ = transaction.StringSetAsync("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");

                ClassicAssert.IsTrue(transaction.Execute());
            }
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
            }
        }

        [Test]
        public async Task AofUpsertStoreCkptRecoverTestAsync()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1");
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2");

                // Issue and wait for DB save
                var server = redis.GetServer(TestUtils.EndPoint);
                server.Save(SaveType.BackgroundSave);
                while (server.LastSave().Ticks == DateTimeOffset.FromUnixTimeSeconds(0).Ticks) Thread.Sleep(10);

                // Issue additional SET for AOF to process
                db.StringSet("SeAofUpsertRecoverTestKey3", "SeAofUpsertRecoverTestValue3");
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey3");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue3", recoveredValue.ToString());
            }
        }

        [Test]
        public async Task AofRMWStoreRecoverTestAsync()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofUpsertRecoverTestKey1", "SeAofUpsertRecoverTestValue1", expiry: TimeSpan.FromDays(1), when: When.NotExists);
                db.StringSet("SeAofUpsertRecoverTestKey2", "SeAofUpsertRecoverTestValue2", expiry: TimeSpan.FromDays(1), when: When.NotExists);
                db.Execute("SETWITHETAG", "SeAofUpsertRecoverTestKey3", "SeAofUpsertRecoverTestValue3");
                db.Execute("SETIFMATCH", "SeAofUpsertRecoverTestKey3", "UpdatedSeAofUpsertRecoverTestValue3", "1");
                db.Execute("SET", "SeAofUpsertRecoverTestKey4", "2");
                var res = db.Execute("INCR", "SeAofUpsertRecoverTestKey4");
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue1", recoveredValue.ToString());
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofUpsertRecoverTestValue2", recoveredValue.ToString());
                ExpectedEtagTest(db, "SeAofUpsertRecoverTestKey3", "UpdatedSeAofUpsertRecoverTestValue3", 2);
                recoveredValue = db.StringGet("SeAofUpsertRecoverTestKey4");
                ClassicAssert.AreEqual("3", recoveredValue.ToString());
            }
        }

        [Test]
        public async Task AofDeleteStoreRecoverTestAsync()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.StringSet("SeAofDeleteRecoverTestKey1", "SeAofDeleteRecoverTestKey1");
                db.StringSet("SeAofDeleteRecoverTestKey2", "SeAofDeleteRecoverTestKey2");

                var val = (string)db.StringGet("SeAofDeleteRecoverTestKey1");
                ClassicAssert.AreEqual("SeAofDeleteRecoverTestKey1", val);

                val = (string)db.StringGet("SeAofDeleteRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofDeleteRecoverTestKey2", val);

                db.KeyDelete("SeAofDeleteRecoverTestKey1");
                val = (string)db.StringGet("SeAofDeleteRecoverTestKey1");
                ClassicAssert.AreEqual(null, val);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var val = (string)db.StringGet("SeAofDeleteRecoverTestKey1");
                ClassicAssert.AreEqual(null, val);

                val = (string)db.StringGet("SeAofDeleteRecoverTestKey2");
                ClassicAssert.AreEqual("SeAofDeleteRecoverTestKey2", val);
            }
        }

        [Test]
        public async Task AofExpiryRMWStoreRecoverTestAsync()
        {
            // Test AOF recovery of main store records with an expiry time

            var expireTime = DateTime.UtcNow + TimeSpan.FromMinutes(1);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Add 1st string to main store with long expiry
                db.StringSet("AofExpiryRMWStoreRecoverTestKey1", "AofExpiryRMWStoreRecoverTestValue1", expiry: TimeSpan.FromDays(1), when: When.NotExists);
                // Add 2nd string to main store with short expiry
                db.StringSet("AofExpiryRMWStoreRecoverTestKey2", "AofExpiryRMWStoreRecoverTestValue2", expiry: TimeSpan.FromSeconds(1), when: When.NotExists);
                // Wait for 2nd string record to expire
                Thread.Sleep(2000);

                // Set values for 1st and 2nd records only if they don't exist
                db.StringSet("AofExpiryRMWStoreRecoverTestKey1", "AofExpiryRMWStoreRecoverTestValue3", expiry: TimeSpan.FromDays(1), when: When.NotExists);
                db.StringSet("AofExpiryRMWStoreRecoverTestKey2", "AofExpiryRMWStoreRecoverTestValue4", expiry: TimeSpan.FromSeconds(10), when: When.NotExists);

                // Set expiry time for 1st string
                db.KeyExpire("AofExpiryRMWStoreRecoverTestKey1", expireTime);
                Thread.Sleep(2000);

                // Verify 1st string did not change
                var recoveredValue = db.StringGet("AofExpiryRMWStoreRecoverTestKey1");
                ClassicAssert.AreEqual("AofExpiryRMWStoreRecoverTestValue1", recoveredValue.ToString());

                // Verify 1st string expiry time
                var recoveredValueExpTime = db.KeyExpireTime("AofExpiryRMWStoreRecoverTestKey1");
                ClassicAssert.IsTrue(recoveredValueExpTime.HasValue);
                Assert.That(recoveredValueExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(200)));

                // Verify 2nd string did change
                recoveredValue = db.StringGet("AofExpiryRMWStoreRecoverTestKey2");
                ClassicAssert.AreEqual("AofExpiryRMWStoreRecoverTestValue4", recoveredValue.ToString());

                // Verify 2nd string ttl
                var recoveredValueTtl = db.KeyTimeToLive("AofExpiryRMWStoreRecoverTestKey2");
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.LessOrEqual(recoveredValueTtl.Value.TotalMilliseconds, 10_000);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }

            // Commit to AOF and restart server
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Verify 1st string value has not changed
                var recoveredValue = db.StringGet("AofExpiryRMWStoreRecoverTestKey1");
                ClassicAssert.AreEqual("AofExpiryRMWStoreRecoverTestValue1", recoveredValue.ToString());

                // Verify 1st string expiry time
                var recoveredValueExpTime = db.KeyExpireTime("AofExpiryRMWStoreRecoverTestKey1");
                ClassicAssert.IsTrue(recoveredValueExpTime.HasValue);
                Assert.That(recoveredValueExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(2)));

                // Verify 2nd string did change
                recoveredValue = db.StringGet("AofExpiryRMWStoreRecoverTestKey2");
                ClassicAssert.AreEqual("AofExpiryRMWStoreRecoverTestValue4", recoveredValue.ToString());

                // Verify 2nd string ttl
                var recoveredValueTtl = db.KeyTimeToLive("AofExpiryRMWStoreRecoverTestKey2");
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.Less(recoveredValueTtl.Value.TotalSeconds, 8);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }
        }

        [Test]
        public async Task AofExpiryUpsertStoreRecoverTestAsync()
        {
            // Test AOF recovery of main store records with an expiry time

            var expireTime = DateTime.UtcNow + TimeSpan.FromMinutes(1);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Add 1st string to main store with long expiry
                db.StringSet("AofExpiryUpsertStoreRecoverTestKey1", "AofExpiryUpsertStoreRecoverTestValue1", expiry: TimeSpan.FromDays(1));
                // Add 2nd string to main store with short expiry
                db.StringSet("AofExpiryUpsertStoreRecoverTestKey2", "AofExpiryUpsertStoreRecoverTestValue2", expiry: TimeSpan.FromSeconds(1));
                // Wait for 2nd string record to expire
                Thread.Sleep(2000);

                // Set value for 2nd record (which has expired)
                db.StringSet("AofExpiryUpsertStoreRecoverTestKey2", "AofExpiryUpsertStoreRecoverTestValue4", expiry: TimeSpan.FromSeconds(10));

                // Set expiry time for 1st string
                db.KeyExpire("AofExpiryUpsertStoreRecoverTestKey1", expireTime);
                Thread.Sleep(2000);

                // Verify 1st string did not change
                var recoveredValue = db.StringGet("AofExpiryUpsertStoreRecoverTestKey1");
                ClassicAssert.AreEqual("AofExpiryUpsertStoreRecoverTestValue1", recoveredValue.ToString());

                // Verify 1st string expiry time
                var recoveredValueExpTime = db.KeyExpireTime("AofExpiryUpsertStoreRecoverTestKey1");
                ClassicAssert.IsTrue(recoveredValueExpTime.HasValue);
                Assert.That(recoveredValueExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(200)));

                // Verify 2nd string did change
                recoveredValue = db.StringGet("AofExpiryUpsertStoreRecoverTestKey2");
                ClassicAssert.AreEqual("AofExpiryUpsertStoreRecoverTestValue4", recoveredValue.ToString());

                // Verify 2nd string ttl
                var recoveredValueTtl = db.KeyTimeToLive("AofExpiryUpsertStoreRecoverTestKey2");
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.LessOrEqual(recoveredValueTtl.Value.TotalMilliseconds, 10_000);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }

            // Commit to AOF and restart server
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Verify 1st string value has not changed
                var recoveredValue = db.StringGet("AofExpiryUpsertStoreRecoverTestKey1");
                ClassicAssert.AreEqual("AofExpiryUpsertStoreRecoverTestValue1", recoveredValue.ToString());

                // Verify 1st string expiry time
                var recoveredValueExpTime = db.KeyExpireTime("AofExpiryUpsertStoreRecoverTestKey1");
                ClassicAssert.IsTrue(recoveredValueExpTime.HasValue);
                Assert.That(recoveredValueExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(2)));

                // Verify 2nd string did change
                recoveredValue = db.StringGet("AofExpiryUpsertStoreRecoverTestKey2");
                ClassicAssert.AreEqual("AofExpiryUpsertStoreRecoverTestValue4", recoveredValue.ToString());

                // Verify 2nd string ttl
                var recoveredValueTtl = db.KeyTimeToLive("AofExpiryUpsertStoreRecoverTestKey2");
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.Less(recoveredValueTtl.Value.TotalSeconds, 8);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }
        }

        [Test]
        public async Task AofRMWObjectStoreRecoverTestAsync()
        {
            var key = "AofRMWObjectStoreRecoverTestKey";

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var added = db.SortedSetAdd(key, entries);

                var score = db.SortedSetScore(key, "a");
                ClassicAssert.True(score.HasValue);
                ClassicAssert.AreEqual(1, score.Value);

                score = db.SortedSetScore(key, "x");
                ClassicAssert.False(score.HasValue);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var score = db.SortedSetScore(key, "a");
                ClassicAssert.True(score.HasValue);
                ClassicAssert.AreEqual(1, score.Value);

                score = db.SortedSetScore(key, "x");
                ClassicAssert.False(score.HasValue);
            }
        }

        [Test]
        public async Task AofDeleteObjectStoreRecoverTestAsync()
        {
            var key1 = "AofDeleteObjectStoreRecoverTestKey1";
            var key2 = "AofDeleteObjectStoreRecoverTestKey2";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var added = db.SortedSetAdd(key1, entries);
                var score = db.SortedSetScore(key1, "a");
                ClassicAssert.True(score.HasValue);
                ClassicAssert.AreEqual(1, score.Value);

                score = db.SortedSetScore(key1, "x");
                ClassicAssert.False(score.HasValue);

                added = db.SortedSetAdd(key2, entries);
                score = db.SortedSetScore(key2, "a");
                ClassicAssert.True(score.HasValue);
                ClassicAssert.AreEqual(1, score.Value);

                score = db.SortedSetScore(key2, "x");
                ClassicAssert.False(score.HasValue);

                db.KeyDelete(key1);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var exist1 = db.KeyExists(key1);
                ClassicAssert.IsFalse(exist1);
                var exist2 = db.KeyExists(key2);
                ClassicAssert.IsTrue(exist2);
            }
        }

        [Test]
        public async Task AofExpiryRMWObjectStoreRecoverTestAsync()
        {
            // Test AOF recovery of object store records with an expiry time

            var key1 = "AofExpiryRMWObjectStoreRecoverTestKey1";
            var key2 = "AofExpiryRMWObjectStoreRecoverTestKey2";
            RedisValue[] values1_1 = ["AofExpiryRMWObjectStoreRecoverTestValue1_1", "AofExpiryRMWObjectStoreRecoverTestValue1_2"];
            RedisValue[] values1_2 = ["AofExpiryRMWObjectStoreRecoverTestValue1_3", "AofExpiryRMWObjectStoreRecoverTestValue1_4"];
            RedisValue[] values2_1 = ["AofExpiryRMWObjectStoreRecoverTestValue2_1", "AofExpiryRMWObjectStoreRecoverTestValue2_2"];
            RedisValue[] values2_2 = ["AofExpiryRMWObjectStoreRecoverTestValue2_3", "AofExpiryRMWObjectStoreRecoverTestValue2_4"];

            var expireTime = DateTime.UtcNow + TimeSpan.FromSeconds(45);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Add 1st list to object store with long expiry
                db.ListRightPush(key1, values1_1);
                db.KeyExpire(key1, expireTime);

                var recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                // Add 2nd list to object store with short expiry
                db.ListRightPush(key2, values2_1);
                db.KeyExpire(key2, TimeSpan.FromSeconds(1));

                recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                // Wait for 2nd list record to expire
                Thread.Sleep(2000);

                recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                // Push to elements to 1st list and 2nd list (now empty)
                db.ListRightPush(key1, values1_2);
                db.ListRightPush(key2, values2_2);

                recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                // Add longer expiry to 2nd list
                db.KeyExpire(key2, TimeSpan.FromSeconds(15));

                recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                Thread.Sleep(2000);

                recoveredValuesExpTimeXxx = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTimeXxx.HasValue);

                // Verify 1st list has values from both pushes
                var recoveredValues = db.ListRange(key1);
                CollectionAssert.AreEqual(values1_1.Union(values1_2), recoveredValues);

                // Verify expiry time of 1st list
                var recoveredValuesExpTime = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTime.HasValue);
                Assert.That(recoveredValuesExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(2)));

                // Verify 2nd list has values only from 2nd push
                recoveredValues = db.ListRange(key2);
                CollectionAssert.AreEqual(values2_2, recoveredValues);

                // Verify 2nd list ttl
                var recoveredValueTtl = db.KeyTimeToLive(key2);
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.Less(recoveredValueTtl.Value.TotalSeconds, 13);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }

            // Commit to AOF and restart server
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // Verify 1st list has values from both pushes
                var recoveredValues = db.ListRange(key1);
                CollectionAssert.AreEqual(values1_1.Union(values1_2), recoveredValues);

                // Verify expiry time of 1st list
                var recoveredValuesExpTime = db.KeyExpireTime(key1);
                ClassicAssert.IsTrue(recoveredValuesExpTime.HasValue);
                Assert.That(recoveredValuesExpTime.Value, Is.EqualTo(expireTime).Within(TimeSpan.FromMilliseconds(2)));

                // Verify 2nd list has values only from 2nd push
                recoveredValues = db.ListRange(key2);
                CollectionAssert.AreEqual(values2_2, recoveredValues);
                var recoveredValueTtl = db.KeyTimeToLive(key2);

                // Verify 2nd list ttl
                ClassicAssert.IsTrue(recoveredValueTtl.HasValue);
                ClassicAssert.Less(recoveredValueTtl.Value.TotalSeconds, 13);
                ClassicAssert.Greater(recoveredValueTtl.Value.TotalSeconds, 0);
            }
        }

        [Test]
        public async Task AofRMWObjectStoreCopyUpdateRecoverTestAsync()
        {
            var key = "AofRMWObjectStoreRecoverTestKey";

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                for (int i = 0; i < 100; i++)
                {
                    SortedSetEntry[] entry = [new SortedSetEntry("a", 1), new SortedSetEntry("b", 2)];
                    db.SortedSetAdd(key + i, entry);

                    var score = db.SortedSetScore(key + i, "a");
                    ClassicAssert.True(score.HasValue);
                    ClassicAssert.AreEqual(1, score.Value);

                }
                SortedSetEntry[] newEntries = [new SortedSetEntry("bbbb", 4)];
                db.SortedSetAdd("AofRMWObjectStoreRecoverTestKey" + 1, newEntries);
            }
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var score = db.SortedSetScore(key + 1, "bbbb");
                ClassicAssert.True(score.HasValue);
                ClassicAssert.AreEqual(4, score.Value);

                score = db.SortedSetScore(key + 1, "x");
                ClassicAssert.False(score.HasValue);
            }
        }

        [Test]
        public async Task AofUpsertObjectStoreRecoverTestAsync()
        {
            var origList = new RedisValue[] { "a", "b", "c", "d" };
            var key1 = "lkey1";
            var key2 = "lkey2";

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var count = db.ListRightPush(key1, origList);
                ClassicAssert.AreEqual(4, count);

                var result = db.ListRange(key1);
                ClassicAssert.AreEqual(origList, result);

                var rb = db.KeyRename(key1, key2);
                ClassicAssert.IsTrue(rb);
                result = db.ListRange(key1);
                ClassicAssert.AreEqual(Array.Empty<RedisValue>(), result);

                result = db.ListRange(key2);
                ClassicAssert.AreEqual(origList, result);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var result = db.ListRange(key2);
                ClassicAssert.AreEqual(origList, result);
            }
        }

        [Test]
        public async Task AofUpsertCustomObjectRecoverTestAsync()
        {
            void RegisterCustomCommand(GarnetServer gServer)
            {
                var factory = new MyDictFactory();
                gServer.Register.NewCommand("MYDICTSET", CommandType.ReadModifyWrite, factory, new MyDictSet(), respCustomCommandsInfo["MYDICTSET"]);
                gServer.Register.NewCommand("MYDICTGET", CommandType.Read, factory, new MyDictGet(), respCustomCommandsInfo["MYDICTGET"]);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true);
            RegisterCustomCommand(server);
            server.Start();

            var mainKey1 = "key1";
            var subKey = "subKey";
            var subKeyValue = "subKeyValue";
            var mainKey2 = "key2";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);

                db.Execute("MYDICTSET", mainKey1, subKey, subKeyValue);
                var retValue = db.Execute("MYDICTGET", mainKey1, subKey);
                ClassicAssert.AreEqual(subKeyValue, (string)retValue);

                var rb = db.KeyRename(mainKey1, mainKey2);
                ClassicAssert.IsTrue(rb);
                retValue = db.Execute("MYDICTGET", mainKey1, subKey);
                ClassicAssert.IsTrue(retValue.IsNull);

                retValue = db.Execute("MYDICTGET", mainKey2, subKey);
                ClassicAssert.AreEqual(subKeyValue, (string)retValue);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            RegisterCustomCommand(server);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var retValue = db.Execute("MYDICTGET", mainKey2, subKey);
                ClassicAssert.AreEqual(subKeyValue, (string)retValue);
            }
        }

        [Test]
        public async Task AofUpsertCustomScriptRecoverTestAsync()
        {
            static void ValidateServerData(IDatabase db, string strKey, string strValue, string listKey, string listValue)
            {
                var retValue = db.StringGet(strKey);
                ClassicAssert.AreEqual(strValue, (string)retValue);
                var retList = db.ListRange(listKey);
                ClassicAssert.AreEqual(1, retList.Length);
                ClassicAssert.AreEqual(listValue, (string)retList[0]);
            }

            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true);
            server.Register.NewProcedure("SETMAINANDOBJECT", () => new SetStringAndList());
            server.Start();

            var strKey = "StrKey";
            var strValue = "StrValue";
            var listKey = "ListKey";
            var listValue = "ListValue";

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                db.Execute("SETMAINANDOBJECT", strKey, strValue, listKey, listValue);
                ValidateServerData(db, strKey, strValue, listKey, listValue);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Register.NewProcedure("SETMAINANDOBJECT", () => new SetStringAndList());
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                ValidateServerData(redis.GetDatabase(0), strKey, strValue, listKey, listValue);
            }
        }

        [Test]
        public async Task AofMultiRMWStoreCkptRecoverTestAsync()
        {
            long ret = 0;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                var server = redis.GetServer(TestUtils.EndPoint);
                ret = db.StringIncrement("key1", 2);
                ClassicAssert.AreEqual(2, ret);

                server.Save(SaveType.BackgroundSave);
                long lastSave = server.LastSave().Ticks;
                while (lastSave == DateTimeOffset.FromUnixTimeSeconds(0).Ticks)
                {
                    Thread.Yield();
                    lastSave = server.LastSave().Ticks;
                }

                ret = db.StringIncrement("key1", 2);
                ClassicAssert.AreEqual(4, ret);

                // Wait one second to ensure that the last save time is updated
                Thread.Sleep(1000);

                server.Save(SaveType.BackgroundSave);
                long lastSave2 = server.LastSave().Ticks;
                while (lastSave2 == lastSave)
                {
                    Thread.Yield();
                    lastSave2 = server.LastSave().Ticks;
                }

                ret = db.StringIncrement("key1", 2);
                ClassicAssert.AreEqual(6, ret);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ret = db.StringIncrement("key1", 2);
                ClassicAssert.AreEqual(8, ret);
            }
        }

        [Test]
        public async Task AofListObjectStoreRecoverTestAsync()
        {
            var key = "AofListObjectStoreRecoverTest";
            var ldata = new RedisValue[] { "a", "b", "c", "d" };
            RedisValue[] returned_data_before_recovery = default;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                var count = db.ListLeftPush(key, ldata);
                ClassicAssert.AreEqual(4, count);

                ldata = [.. ldata.Select(x => x).Reverse()];
                returned_data_before_recovery = db.ListRange(key);
                ClassicAssert.AreEqual(ldata, returned_data_before_recovery);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var returnedData = db.ListRange(key);
                ClassicAssert.AreEqual(returned_data_before_recovery, returnedData);
                ClassicAssert.AreEqual(ldata, returnedData);
            }
        }

        [Test]
        public async Task AofObjectStoreRMWDeleteRecoverListTestAsync()
        {
            // Verify LPOP that empties a list is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWDeleteRecoverListKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.ListLeftPush(key, "value1");
                var popped = db.ListLeftPop(key);
                ClassicAssert.AreEqual("value1", popped.ToString());

                // Key should not exist after popping the only element
                ClassicAssert.IsFalse(db.KeyExists(key));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                // After recovery, the key should still not exist
                ClassicAssert.IsFalse(db.KeyExists(key));
            }
        }

        [Test]
        public async Task AofObjectStoreRMWDeleteRecoverSortedSetTestAsync()
        {
            // Verify ZREM that removes one member from a sorted set is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWDeleteRecoverSortedSetKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.SortedSetAdd(key, [new SortedSetEntry("top1", 50), new SortedSetEntry("top2", 60)]);
                db.SortedSetRemove(key, "top1");

                // Sorted set should have one remaining member
                var score = db.SortedSetScore(key, "top1");
                ClassicAssert.IsFalse(score.HasValue);

                score = db.SortedSetScore(key, "top2");
                ClassicAssert.IsTrue(score.HasValue);
                ClassicAssert.AreEqual(60, score.Value);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // After recovery, "top1" should still be absent
                var score = db.SortedSetScore(key, "top1");
                ClassicAssert.IsFalse(score.HasValue);

                score = db.SortedSetScore(key, "top2");
                ClassicAssert.IsTrue(score.HasValue);
                ClassicAssert.AreEqual(60, score.Value);
            }
        }

        [Test]
        public async Task AofObjectStoreRMWDeleteRecoverSortedSetEmptyTestAsync()
        {
            // Verify ZREM that empties a sorted set completely is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWDeleteRecoverSortedSetEmptyKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.SortedSetAdd(key, [new SortedSetEntry("top1", 50)]);
                db.SortedSetRemove(key, "top1");

                // Key should not exist after removing the only member
                ClassicAssert.IsFalse(db.KeyExists(key));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsFalse(db.KeyExists(key));
            }
        }

        [Test]
        public async Task AofObjectStoreRMWDeleteRecoverHashTestAsync()
        {
            // Verify HDEL that removes fields from a hash is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWDeleteRecoverHashKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.HashSet(key, [new HashEntry("hkey1", "v1"), new HashEntry("hkey2", "v2")]);
                db.HashDelete(key, ["hkey1", "hkey2"]);

                // Key should not exist after deleting all hash fields
                ClassicAssert.IsFalse(db.KeyExists(key));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsFalse(db.KeyExists(key));
            }
        }

        [Test]
        public async Task AofObjectStoreRMWDeleteRecoverSetTestAsync()
        {
            // Verify SREM that empties a set is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWDeleteRecoverSetKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.SetAdd(key, ["member1", "member2"]);
                db.SetRemove(key, ["member1", "member2"]);

                ClassicAssert.IsFalse(db.KeyExists(key));
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsFalse(db.KeyExists(key));
            }
        }

        [Test]
        public async Task AofObjectStoreRMWPartialDeleteRecoverHashTestAsync()
        {
            // Verify HDEL that removes only some fields (not emptying the hash) is persisted to AOF and recovered correctly
            var key = "AofObjectStoreRMWPartialDeleteRecoverHashKey";
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                db.HashSet(key, [new HashEntry("hkey1", "v1"), new HashEntry("hkey2", "v2"), new HashEntry("hkey3", "v3")]);
                db.HashDelete(key, "hkey1");
                db.HashDelete(key, "hkey2");

                // Key should still exist with remaining field
                ClassicAssert.IsTrue(db.KeyExists(key));
                ClassicAssert.AreEqual("v3", db.HashGet(key, "hkey3").ToString());
                ClassicAssert.IsFalse(db.HashGet(key, "hkey1").HasValue);
                ClassicAssert.IsFalse(db.HashGet(key, "hkey2").HasValue);
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                // After recovery, deleted fields should remain deleted
                ClassicAssert.IsTrue(db.KeyExists(key));
                ClassicAssert.AreEqual("v3", db.HashGet(key, "hkey3").ToString());
                ClassicAssert.IsFalse(db.HashGet(key, "hkey1").HasValue);
                ClassicAssert.IsFalse(db.HashGet(key, "hkey2").HasValue);
            }
        }

        [Test]
        public async Task AofCustomTxnRecoverTestAsync()
        {
            server.Register.NewTransactionProc("READWRITETX", () => new ReadWriteTxn(), new RespCommandsInfo { Arity = 4 });
            string readkey = "readme";
            string readVal = "surewhynot";

            string writeKey1 = "writeme";
            string writeKey2 = "writemetoo";

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.IsTrue(db.StringSet(readkey, readVal));

                RedisResult result = db.Execute("READWRITETX", readkey, writeKey1, writeKey2);

                ClassicAssert.AreEqual("SUCCESS", result.ToString());
            }

            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);

            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Register.NewTransactionProc("READWRITETX", () => new ReadWriteTxn(), new RespCommandsInfo { Arity = 4 });
            server.Start();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);

                string readKeysVal = db.StringGet(readkey);
                ClassicAssert.AreEqual(readVal, readKeysVal);

                string writeKeysVal = db.StringGet(writeKey1);
                ClassicAssert.AreEqual(readVal, writeKeysVal);

                string writeKeysVal2 = db.StringGet(writeKey2);
                ClassicAssert.AreEqual(readVal, writeKeysVal2);
            }
        }

        // Tests that the transaction's finalize step is currently written once into AOF, and replayed twice during replay
        [Test]
        public async Task AofTransactionFinalizeStepTestAsync()
        {
            const string txnName = "AOFFINDOUBLEREP";
            const string key = "key1";
            server.Dispose(false);
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true);
            server.Register.NewTransactionProc(txnName, () => new AofFinalizeDoubleReplayTxn(), new RespCommandsInfo { Arity = 2 });
            server.Start();

            int resultPostTxn = 0;
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                db.Execute(txnName, key);

                var res = db.StringGet(key);
                resultPostTxn = (int)res;
            }

            // so now commit AOF, kill server and force a replay
            _ = await server.Store.CommitAOFAsync(default);
            server.Dispose(false);

            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: true, enableAOF: true, lowMemory: true);
            server.Register.NewTransactionProc(txnName, () => new AofFinalizeDoubleReplayTxn(), new RespCommandsInfo { Arity = 2 });
            server.Start();

            // post replay we should end up at the exact state. This test should break right away because currently we do double replay
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig()))
            {
                var db = redis.GetDatabase(0);
                var res = db.StringGet(key);
                int resultAfterRecovery = (int)res;
                ClassicAssert.AreEqual(resultPostTxn, resultAfterRecovery);
            }
        }

        // Regression test for https://github.com/microsoft/garnet/issues/1749
        // A SET / RMW / DEL whose AOF entry exceeds AofPageSize used to leave the per-bucket ephemeral X-lock
        // held forever (the AOF Enqueue threw "Entry does not fit on page" before EphemeralXUnlock could run),
        // pinning subsequent ops on the same key in an infinite RETRY_LATER loop and burning 100% CPU.
        // The server is rebuilt with a small AofPageSize to trigger the oversize path with small payloads.
        [Test]
        public void OversizedAofEntryDoesNotHangServer()
        {
            const string key = "oversized-aof-key";

            server.Dispose(false);
            // 4 KB AOF page so we can trigger the oversize path with a small payload.
            // Also shrink main-log PageSize to 1 KB so we satisfy the AofPageSize >= 2 * PageSize
            // startup validation introduced for https://github.com/microsoft/garnet/issues/1811.
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableAOF: true, pageSize: "4k", aofPageSize: "8k");
            server.Start();

            // 1) SET with a value larger than the AOF page. The AOF Enqueue throws and StackExchange.Redis
            //    will see the connection drop. Use a tight syncTimeout so a buggy server hang is detected.
            var oversizedValue = new string('A', 8 * 1024);
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig() + ",syncTimeout=3000,abortConnect=false"))
            {
                var db = redis.GetDatabase(0);
                Assert.Throws<RedisConnectionException>(() => db.StringSet(key, oversizedValue));
            }

            // 2) From a fresh connection issue several operations on the same key. Before the fix these would
            //    spin forever inside Tsavorite waiting on the leaked ephemeral X-lock. With the fix they return
            //    promptly. We don't care what GET returns, only that the server does not hang.
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig() + ",syncTimeout=3000"))
            {
                var db = redis.GetDatabase(0);

                // Reads use an ephemeral S-lock on the same hash bucket, so they block on a leaked X-lock.
                Assert.DoesNotThrow(() => _ = db.StringGet(key));

                // RMW operations (e.g. APPEND) use the same EphemeralX path as SET; verify they don't hang either.
                Assert.DoesNotThrow(() => _ = db.StringAppend(key, "x"));

                // Delete also takes the ephemeral X-lock; verify it can complete.
                Assert.DoesNotThrow(() => _ = db.KeyDelete(key));

                // A small SET on the same key after recovery must succeed end-to-end.
                Assert.DoesNotThrow(() => _ = db.StringSet(key, "ok"));
                ClassicAssert.AreEqual("ok", (string)db.StringGet(key));
            }
        }

        private static void ExpectedEtagTest(IDatabase db, string key, string expectedValue, long expected)
        {
            RedisResult res = db.Execute("GETWITHETAG", key);
            if (expectedValue == null)
            {
                ClassicAssert.IsTrue(res.IsNull);
                return;
            }

            RedisResult[] etagAndVal = (RedisResult[])res;
            RedisResult etag = etagAndVal[0];
            RedisResult val = etagAndVal[1];

            if (expected == -1)
            {
                ClassicAssert.IsTrue(etag.IsNull);
            }

            ClassicAssert.AreEqual(expectedValue, val.ToString());
        }
    }
}