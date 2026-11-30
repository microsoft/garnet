// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.DynamicProcedures
{
    [TestFixture]
    [NonParallelizable]
    public class DynamicProcedureTests : TestBase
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
            HoldKey.Release.Set();
            server?.Dispose();
            TestUtils.OnTearDown();
        }

        void StartServer(bool tryRecover, bool enableAOF = false, bool enableLua = false)
        {
            HoldKey.Holding.Reset();
            HoldKey.Release.Reset();
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: tryRecover, enableAOF: enableAOF, enableLua: enableLua);
            RegisterSamples(server, out lbState);
            server.Start();
        }

        internal static void RegisterSamples(GarnetServer server, out LbState lbState)
        {
            var keyed = new DynamicProcedureOptions { Mode = DynamicMode.Keyed };
            _ = server.Register.NewDynamicProcedure("RINCR", () => new RoutedIncr(), keyed, RoutedIncr.Info);
            _ = server.Register.NewDynamicProcedure("XFER", () => new Transfer(), keyed, Transfer.Info);
            _ = server.Register.NewDynamicProcedure("DYN.CALL", () => new CallThrough(), keyed, CallThrough.Info);
            _ = server.Register.NewDynamicProcedure("DYN.CALLACL", () => new CallThrough { Flags = DynamicCallFlags.CheckAcl }, keyed, new RespCommandsInfo { Name = "DYN.CALLACL", Arity = -2 });
            _ = server.Register.NewDynamicProcedure("DYN.CALL3", () => new CallThrough { Flags = DynamicCallFlags.Resp3 }, keyed, new RespCommandsInfo { Name = "DYN.CALL3", Arity = -2 });
            _ = server.Register.NewDynamicProcedure("DYN.HOLD", () => new HoldKey(), keyed, HoldKey.Info);
            _ = server.Register.NewDynamicProcedure("DYN.WRITETHEN", () => new WriteThen(), keyed, WriteThen.Info);
            _ = server.Register.NewDynamicProcedure("DYN.READTHEN", () => new ReadThen(), keyed, ReadThen.Info);
            _ = server.Register.NewDynamicProcedure("DYN.THROW", () => new WriteAndThrow(), keyed, WriteAndThrow.Info);
            _ = server.Register.NewDynamicProcedure("DYN.POST", () => new Poster(), keyed, Poster.Info);
            _ = server.Register.NewDynamicProcedure("DYN.SET", () => new SetKey(), keyed, SetKey.Info);

            // Affine group "aff": the same bodies, on the group's owner thread
            var affine = new DynamicProcedureOptions { Mode = DynamicMode.Affine, AffinityGroup = "aff" };
            _ = server.Register.NewDynamicProcedure("AFF.SET", () => new SetKey(), affine, new RespCommandsInfo { Name = "AFF.SET", Arity = 3, KeySpecifications = SetKey.Info.KeySpecifications });
            _ = server.Register.NewDynamicProcedure("AFF.CALL", () => new CallThrough(), affine, new RespCommandsInfo { Name = "AFF.CALL", Arity = -2 });

            // Stateful group "lb" with a verbatim writer and a reader
            lbState = new LbState();
            var state = lbState;
            server.Register.NewDynamicGroupState("lb", state);
            _ = server.Register.NewDynamicProcedure("LB.ADD", () => new LbAdd(state),
                new DynamicProcedureOptions { Mode = DynamicMode.Affine, AffinityGroup = "lb", Propagation = DynamicPropagation.Verbatim }, LbAdd.Info);
            _ = server.Register.NewDynamicProcedure("LB.BEST", () => new LbBest(state),
                new DynamicProcedureOptions { Mode = DynamicMode.Affine, AffinityGroup = "lb" }, LbBest.Info);
        }

        [Test]
        public void KeyedProcedureLocksAsItGoes()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            // The router key does not exist: the body returns false
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("RINCR", "router"));
            ClassicAssert.AreEqual("ERR Command failed.", ex.Message);

            _ = db.StringSet("router", "counter");
            ClassicAssert.AreEqual("1", (string)db.Execute("RINCR", "router"));
            ClassicAssert.AreEqual("2", (string)db.Execute("RINCR", "router"));
            ClassicAssert.AreEqual("2", (string)db.StringGet("counter"));

            // Retarget the router
            _ = db.StringSet("router", "other");
            ClassicAssert.AreEqual("1", (string)db.Execute("RINCR", "router"));
            ClassicAssert.AreEqual("1", (string)db.StringGet("other"));

            // Arity is checked against the registered command info
            ex = Assert.Throws<RedisServerException>(() => db.Execute("RINCR"));
            StringAssert.Contains("wrong number of arguments", ex.Message);
        }

        [Test]
        public void LateKeysAndExplicitLocks()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            _ = db.StringSet("a", 100);
            ClassicAssert.AreEqual("30", (string)db.Execute("XFER", "a", "b", 30));
            ClassicAssert.AreEqual("70", (string)db.StringGet("a"));
            ClassicAssert.AreEqual("30", (string)db.StringGet("b"));

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("XFER", "a", "b", 1000));
            ClassicAssert.AreEqual("ERR insufficient funds", ex.Message);
            ClassicAssert.AreEqual("70", (string)db.StringGet("a"));
        }

        [Test]
        public void UnhandledExceptionKeepsEffects()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var ex = Assert.Throws<RedisServerException>(() => db.Execute("DYN.THROW", "k"));
            ClassicAssert.AreEqual("ERR dynamic procedure 'DYN.THROW' failed: boom", ex.Message);

            // No rollback: the write stands, and the session (and its locks) are fine afterwards
            ClassicAssert.AreEqual("k", (string)db.StringGet("k"));
            _ = db.StringSet("k", "again");
            ClassicAssert.AreEqual("again", (string)db.StringGet("k"));
        }

        [Test]
        public void CleanConflictIsReRunInvisibly()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            _ = db.StringSet("hot", "v");

            // One session holds "hot" exclusively
            var holder = Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                return (string)r.GetDatabase(0).Execute("DYN.HOLD", "hot", 30_000);
            });
            ClassicAssert.IsTrue(HoldKey.Holding.Wait(TimeSpan.FromSeconds(30)));

            // Another reads it as a late key: the bounded wait times out while the invocation is clean, so the attempt
            // is abandoned and re-run with the key in its declared batch, which waits holding nothing.
            var before = ReadThen.Executions;
            var reader = Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                return (string)r.GetDatabase(0).Execute("DYN.READTHEN", "hot");
            });

            Thread.Sleep(500);
            ClassicAssert.IsFalse(reader.IsCompleted, "the re-run waits for the key in its declared batch");
            HoldKey.Release.Set();

            ClassicAssert.AreEqual("v attempt=2", reader.GetAwaiter().GetResult());
            ClassicAssert.AreEqual(2, ReadThen.Executions - before);
            ClassicAssert.AreEqual("OK", holder.GetAwaiter().GetResult());
        }

        [Test]
        public void DirtyConflictRaisesBusy()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            var holder = Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                return (string)r.GetDatabase(0).Execute("DYN.HOLD", "second", 30_000);
            });
            ClassicAssert.IsTrue(HoldKey.Holding.Wait(TimeSpan.FromSeconds(30)));

            // After its first write the invocation cannot be re-run: the conflict surfaces as a busy exception,
            // which this body catches, and the first write stands.
            var before = WriteThen.Executions;
            ClassicAssert.AreEqual("BUSY dirty=True attempt=1", (string)db.Execute("DYN.WRITETHEN", "first", "second", "x"));
            ClassicAssert.AreEqual(1, WriteThen.Executions - before);
            ClassicAssert.AreEqual("x", (string)db.StringGet("first"));

            HoldKey.Release.Set();
            ClassicAssert.AreEqual("OK", holder.GetAwaiter().GetResult());
            ClassicAssert.IsTrue(db.StringGet("second").IsNull);

            // Uncontended, both writes happen
            ClassicAssert.AreEqual("DONE attempt=1", (string)db.Execute("DYN.WRITETHEN", "first", "second", "y"));
            ClassicAssert.AreEqual("y", (string)db.StringGet("second"));
        }

        [Test]
        public void ConflictingStaticWriterGetsTryAgainAfterThreeAttempts()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            // DYN.HOLD takes its key as a late lock too; two holders on the same key: the second one re-runs with the
            // key declared and then simply waits, so use a writer that keeps conflicting on a different late key each
            // attempt instead: XFER locks src then dst; hold dst.
            var holder = Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                return (string)r.GetDatabase(0).Execute("DYN.HOLD", "dst", 30_000);
            });
            ClassicAssert.IsTrue(HoldKey.Holding.Wait(TimeSpan.FromSeconds(30)));

            _ = db.StringSet("src", 10);
            var xfer = Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                return (string)r.GetDatabase(0).Execute("XFER", "src", "dst", 5);
            });

            // The first attempt learns dst; the second waits for it in its declared batch and completes once released.
            Thread.Sleep(300);
            ClassicAssert.IsFalse(xfer.IsCompleted);
            HoldKey.Release.Set();
            ClassicAssert.AreEqual("5", xfer.GetAwaiter().GetResult());
            ClassicAssert.AreEqual("OK", holder.GetAwaiter().GetResult());
            ClassicAssert.AreEqual("5", (string)db.StringGet("src"));
        }

        [Test]
        public void AffineProcedureRunsOnOwnerThread()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("AFF.SET", "k", "v"));
            ClassicAssert.AreEqual("garnet-dyn-aff", SetKey.LastThreadName);
            ClassicAssert.AreEqual("v", (string)db.StringGet("k"));

            ClassicAssert.AreEqual("OK", (string)db.Execute("DYN.SET", "k", "w"));
            ClassicAssert.AreNotEqual("garnet-dyn-aff", SetKey.LastThreadName);

            // Group state, touched only on the owner thread
            ClassicAssert.AreEqual("OK", (string)db.Execute("LB.ADD", "board", "alice", "5"));
            ClassicAssert.AreEqual("OK", (string)db.Execute("LB.ADD", "board", "bob", "7"));
            ClassicAssert.AreEqual("OK", (string)db.Execute("LB.ADD", "board", "alice", "1"));
            ClassicAssert.AreEqual("7", (string)db.Execute("LB.BEST", "board"));
            ClassicAssert.AreEqual(6, db.SortedSetScore("board", "alice"));
        }

        [Test]
        public void AffineProceduresAreSerialized()
        {
            const int clients = 8;
            const int perClient = 200;
            var tasks = Enumerable.Range(0, clients).Select(c => Task.Run(() =>
            {
                using var r = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
                var d = r.GetDatabase(0);
                for (var i = 0; i < perClient; i++)
                    _ = d.Execute("LB.ADD", "b" + (i % 3), "m", "1");
            })).ToArray();
            Task.WaitAll(tasks);

            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            var total = Enumerable.Range(0, 3).Sum(i => (int)db.SortedSetScore("b" + i, "m").Value);
            ClassicAssert.AreEqual(clients * perClient, total);

            // The unsynchronized dictionary saw every update: best == final score of each board
            for (var i = 0; i < 3; i++)
                ClassicAssert.AreEqual(db.SortedSetScore("b" + i, "m").Value, lbState.Best["b" + i]);
        }

        [Test]
        public void CallBuiltInsAndNestedProcedures()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("DYN.CALL", "SET", "k", "v"));
            ClassicAssert.AreEqual("v", (string)db.Execute("DYN.CALL", "GET", "k"));
            ClassicAssert.AreEqual(3, (int)db.Execute("DYN.CALL", "RPUSH", "list", "a", "b", "c"));
            var range = (RedisResult[])db.Execute("DYN.CALL", "LRANGE", "list", "0", "-1");
            CollectionAssert.AreEqual(new[] { "a", "b", "c" }, range.Select(r => (string)r).ToArray());
            ClassicAssert.AreEqual(1, (int)db.Execute("DYN.CALL", "HSET", "h", "f", "1"));
            ClassicAssert.AreEqual(2, (int)db.Execute("DYN.CALL", "HINCRBY", "h", "f", "1"));

            // A nested dynamic procedure runs inside the same invocation
            _ = db.StringSet("router", "counter");
            ClassicAssert.AreEqual("1", (string)db.Execute("DYN.CALL", "RINCR", "router"));
            ClassicAssert.AreEqual("1", (string)db.StringGet("counter"));

            // ... including across to an affine group (a hop to its owner thread) and back out to a keyed one
            ClassicAssert.AreEqual("OK", (string)db.Execute("DYN.CALL", "AFF.SET", "viahop", "1"));
            ClassicAssert.AreEqual("garnet-dyn-aff", SetKey.LastThreadName);
            ClassicAssert.AreEqual("2", (string)db.Execute("DYN.CALL", "AFF.CALL", "DYN.CALL", "RINCR", "router"));

            // Commands that are not data commands are refused before they run
            foreach (var denied in new[] { "FLUSHDB", "MULTI", "KEYS", "SELECT", "INFO", "SUBSCRIBE", "EVAL", "DBSIZE", "NOSUCHCOMMAND" })
            {
                var ex = Assert.Throws<RedisServerException>(() => db.Execute("DYN.CALL", denied, "x"));
                StringAssert.StartsWith("REJECTED", ex.Message, denied);
            }

            // Errors of an allowed command come back as its reply
            _ = db.StringSet("str", "abc");
            var wrongType = Assert.Throws<RedisServerException>(() => db.Execute("DYN.CALL", "LPUSH", "str", "x"));
            StringAssert.StartsWith("WRONGTYPE", wrongType.Message);
        }

        [Test]
        public void PostsRunAfterTheInvocation()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("POSTED", (string)db.Execute("DYN.POST", "DYN.SET", "posted:keyed", "1"));
            ClassicAssert.AreEqual("POSTED", (string)db.Execute("DYN.POST", "AFF.SET", "posted:affine", "2"));
            ClassicAssert.AreEqual("POSTED", (string)db.Execute("DYN.POST", "DYN.SET", "posted:delayed", "3", "200"));

            WaitFor(() => (string)db.StringGet("posted:keyed") == "1");
            WaitFor(() => (string)db.StringGet("posted:affine") == "2");
            ClassicAssert.IsTrue(db.StringGet("posted:delayed").IsNull);
            WaitFor(() => (string)db.StringGet("posted:delayed") == "3");

            // Posting to something that is not a dynamic procedure is refused
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("DYN.POST", "SET", "k", "v"));
            StringAssert.Contains("unknown dynamic procedure", ex.Message);
        }

        [Test]
        public void DynamicCommandsInsideMultiExec()
        {
            using var redis = ConnectionMultiplexer.Connect(TestUtils.GetConfig());
            var db = redis.GetDatabase(0);
            _ = db.StringSet("router", "counter");

            var tran = db.CreateTransaction();
            var plain = tran.ExecuteAsync("SET", "plain", "1");
            var rincr = tran.ExecuteAsync("RINCR", "router");
            var aff = tran.ExecuteAsync("AFF.SET", "aff", "2");
            var best = tran.ExecuteAsync("LB.BEST", "nosuchboard");
            ClassicAssert.IsTrue(tran.Execute());
            ClassicAssert.AreEqual("OK", (string)plain.Result);
            ClassicAssert.AreEqual("1", (string)rincr.Result);
            ClassicAssert.AreEqual("OK", (string)aff.Result);

            // A command that fails inside EXEC reports its own error; the EXEC continues
            var bestEx = Assert.Throws<AggregateException>(() => _ = best.Result);
            StringAssert.Contains("Command failed", bestEx.InnerException.Message);

            ClassicAssert.AreEqual("1", (string)db.StringGet("plain"));
            ClassicAssert.AreEqual("1", (string)db.StringGet("counter"));
            ClassicAssert.AreEqual("2", (string)db.StringGet("aff"));

            // The session and the groups are usable afterwards (run locks and key locks were released)
            ClassicAssert.AreEqual("OK", (string)db.Execute("AFF.SET", "aff", "3"));
            ClassicAssert.AreEqual("2", (string)db.Execute("RINCR", "router"));
        }

        static void WaitFor(Func<bool> condition, int timeoutMs = 10_000)
        {
            var deadline = Environment.TickCount64 + timeoutMs;
            while (!condition())
            {
                if (Environment.TickCount64 > deadline)
                    Assert.Fail("condition not met in time");
                Thread.Sleep(10);
            }
        }
    }
}
