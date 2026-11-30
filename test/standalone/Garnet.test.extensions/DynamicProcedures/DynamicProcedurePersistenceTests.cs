// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.DynamicProcedures
{
    [TestFixture]
    [NonParallelizable]
    public class DynamicProcedurePersistenceTests : TestBase
    {
        GarnetServer server;
        LbState lbState;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            StartServer(tryRecover: false);
        }

        [TearDown]
        public void TearDown()
        {
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        void StartServer(bool tryRecover)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: tryRecover, enableAOF: true);
            DynamicProcedureTests.RegisterSamples(server, out lbState);
            server.Start();
        }

        async Task RestartAsync()
        {
            _ = await server.Store.CommitAOFAsync(default).ConfigureAwait(false);
            server.Dispose(false);
            StartServer(tryRecover: true);
        }

        [Test]
        public async Task EffectsAreReplayedFromAof()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                _ = db.StringSet("router", "counter");
                for (var i = 0; i < 5; i++)
                    _ = db.Execute("RINCR", "router");
                _ = db.StringSet("a", 100);
                _ = db.Execute("XFER", "a", "b", 30);
                _ = db.Execute("DYN.CALL", "RPUSH", "list", "x", "y");
                _ = db.Execute("AFF.SET", "aff", "v");

                // An unhandled exception after a write: the write stands and is logged
                _ = Assert.Throws<RedisServerException>(() => db.Execute("DYN.THROW", "thrown"));

                // Inside MULTI/EXEC the dynamic command's writes join the EXEC's frame
                var tran = db.CreateTransaction();
                _ = tran.StringSetAsync("plain", "1");
                _ = tran.ExecuteAsync("RINCR", "router");
                ClassicAssert.IsTrue(tran.Execute());
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual("6", (string)db.StringGet("counter"));
                ClassicAssert.AreEqual("70", (string)db.StringGet("a"));
                ClassicAssert.AreEqual("30", (string)db.StringGet("b"));
                CollectionAssert.AreEqual(new[] { "x", "y" }, db.ListRange("list").Select(v => (string)v).ToArray());
                ClassicAssert.AreEqual("v", (string)db.StringGet("aff"));
                ClassicAssert.AreEqual("thrown", (string)db.StringGet("thrown"));
                ClassicAssert.AreEqual("1", (string)db.StringGet("plain"));
            }
        }

        [Test]
        public async Task VerbatimInvocationsRebuildGroupState()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                _ = db.Execute("LB.ADD", "board", "alice", "5");
                _ = db.Execute("LB.ADD", "board", "bob", "9");
                _ = db.Execute("LB.ADD", "other", "carol", "2");
                ClassicAssert.AreEqual("9", (string)db.Execute("LB.BEST", "board"));
            }

            // No checkpoint: replay re-runs the procedure, which rebuilds both the keys and the group state
            await RestartAsync().ConfigureAwait(false);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(0, lbState.LoadCount);
                ClassicAssert.AreEqual("9", (string)db.Execute("LB.BEST", "board"));
                ClassicAssert.AreEqual("2", (string)db.Execute("LB.BEST", "other"));
                ClassicAssert.AreEqual(5, db.SortedSetScore("board", "alice"));
                ClassicAssert.AreEqual(9, db.SortedSetScore("board", "bob"));
            }
        }

        [Test]
        public async Task GroupStateIsSavedWithCheckpointAndReplayedAfterIt()
        {
            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                _ = db.Execute("LB.ADD", "board", "alice", "5");
                _ = db.Execute("LB.ADD", "board", "bob", "9");

                // Checkpoint: the state is saved, consistently with the keyspace, on the owner thread
                ClassicAssert.AreEqual("OK", (string)db.Execute("SAVE"));
                ClassicAssert.AreEqual(1, lbState.SaveCount);

                // After the checkpoint: applied by verbatim replay on top of the loaded state
                _ = db.Execute("LB.ADD", "board", "alice", "10");
                _ = db.Execute("LB.ADD", "late", "dave", "1");
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(1, lbState.LoadCount, "the checkpoint's state is loaded before AOF replay");
                ClassicAssert.AreEqual("15", (string)db.Execute("LB.BEST", "board"));
                ClassicAssert.AreEqual("1", (string)db.Execute("LB.BEST", "late"));
                ClassicAssert.AreEqual(15, db.SortedSetScore("board", "alice"), "each entry is applied exactly once");
                ClassicAssert.AreEqual(9, db.SortedSetScore("board", "bob"));

                // A second checkpoint and restart, with nothing in the AOF after it
                ClassicAssert.AreEqual("OK", (string)db.Execute("SAVE"));
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(1, lbState.LoadCount);
                ClassicAssert.AreEqual("15", (string)db.Execute("LB.BEST", "board"));
                ClassicAssert.AreEqual(15, db.SortedSetScore("board", "alice"));
            }
        }

        [Test]
        public async Task CheckpointUnderAffineTrafficRecoversStateAndKeysTogether()
        {
            const int clients = 4;
            const int perClient = 300;

            var writers = Enumerable.Range(0, clients).Select(c => Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));
                var d = r.GetDatabase(0);
                for (var i = 0; i < perClient; i++)
                    _ = d.Execute("LB.ADD", "b" + (i % 4), "m", "1");
            })).ToArray();

            using (var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 3; i++)
                {
                    await Task.Delay(20).ConfigureAwait(false);
                    ClassicAssert.AreEqual("OK", (string)db.Execute("SAVE"));
                }
            }

            await Task.WhenAll(writers).ConfigureAwait(false);
            await RestartAsync().ConfigureAwait(false);

            using (var redis2 = ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true)))
            {
                var db = redis2.GetDatabase(0);
                var total = 0;
                for (var i = 0; i < 4; i++)
                {
                    var score = (int)db.SortedSetScore("b" + i, "m").Value;
                    total += score;

                    // The state is the best score per board, which for monotone increments is the final score
                    ClassicAssert.AreEqual(score, lbState.Best["b" + i], $"board b{i}");
                }
                ClassicAssert.AreEqual(clients * perClient, total);
            }
        }
    }
}
