// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Garnet.server.Auth.Settings;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.NativeModules
{
    /// <summary>
    /// Tests of the host for native modules written against the Valkey module API. The test module
    /// (NativeModules/gtmodule.c) is compiled with the system C compiler; the tests are skipped where there is none.
    /// </summary>
    [TestFixture]
    [NonParallelizable]
    public class NativeModuleTests : TestBase
    {
        static string modulePath;
        GarnetServer server;

        [OneTimeSetUp]
        public void BuildModule()
        {
            modulePath = BuildTestModule("gtmodule");
        }

        /// <summary>Compile NativeModules/&lt;name&gt;.c into a shared object; ignores the test when that is not possible.</summary>
        internal static string BuildTestModule(string name) => TestUtils.BuildNativeTestModule(name);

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

        void StartServer(bool tryRecover = false, bool enableAOF = false, bool loadAtStartup = true, string moduleArgs = null, bool lowMemory = false)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: tryRecover, enableAOF: enableAOF, lowMemory: lowMemory,
                enableNativeModules: true,
                enableModuleCommand: ConnectionProtectionOption.Yes,
                nativeModuleDirs: [Path.GetDirectoryName(modulePath)],
                loadNativeModules: loadAtStartup ? [moduleArgs == null ? modulePath : $"{modulePath} {moduleArgs}"] : null);
            server.Start();
        }

        async Task RestartAsync(bool lowMemory = false)
        {
            _ = await server.Store.CommitAOFAsync(default).ConfigureAwait(false);
            server.Dispose(false);
            server = null;
            StartServer(tryRecover: true, enableAOF: true, lowMemory: lowMemory);
        }

        static ConnectionMultiplexer Connect() => ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));

        [Test]
        public void LoadsModuleAndRunsCommands()
        {
            StartServer(moduleArgs: "one two");
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            var modules = (RedisResult[])db.Execute("MODULE", "LIST");
            ClassicAssert.AreEqual(1, modules.Length);
            var fields = (RedisResult[])modules[0];
            ClassicAssert.AreEqual("name", (string)fields[0]);
            ClassicAssert.AreEqual("gtmodule", (string)fields[1]);
            ClassicAssert.AreEqual("ver", (string)fields[2]);
            ClassicAssert.AreEqual(3, (int)fields[3]);
            ClassicAssert.AreEqual(modulePath, (string)fields[5]);
            CollectionAssert.AreEqual(new[] { "one", "two" }, ((RedisResult[])fields[7]).Select(r => (string)r).ToArray());

            ClassicAssert.AreEqual("hello", (string)db.Execute("GT.HELLO"));
            ClassicAssert.AreEqual("hello garnet (6)", (string)db.Execute("gt.hello", "garnet"));

            // INFO MODULES: the module in Valkey's format, and its commands as dynamic procedures of its group
            var info = db.Execute("INFO", "MODULES").ToString().Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
            StringAssert.StartsWith("module:name=gtmodule,ver=3,api=1,", info.Single(l => l.StartsWith("module:")));
            var hello = info.Single(l => l.StartsWith("dynproc_GT.HELLO:"));
            StringAssert.Contains("calls=2,", hello);
            StringAssert.Contains("mode=affine,group=module:gtmodule,propagation=explicit", hello);
            var arity = Assert.Throws<RedisServerException>(() => db.Execute("GT.HELLO", "a", "b"));
            StringAssert.Contains("wrong number of arguments for 'gt.hello' command", arity.Message);

            // Replies of every shape, with postponed lengths
            var reply = (RedisResult[])db.Execute("GT.REPLY");
            ClassicAssert.AreEqual(8, reply.Length);
            ClassicAssert.AreEqual(42, (int)reply[0]);
            ClassicAssert.AreEqual("simple", (string)reply[1]);
            CollectionAssert.AreEqual(new byte[] { (byte)'b', (byte)'u', (byte)'f', 0, (byte)'f', (byte)'e', (byte)'r' }, (byte[])reply[2]);
            ClassicAssert.AreEqual("cstring", (string)reply[3]);
            ClassicAssert.IsTrue(reply[4].IsNull);
            ClassicAssert.AreEqual("1.5", (string)reply[5]);
            CollectionAssert.AreEqual(new[] { 1, 2 }, ((RedisResult[])reply[6]).Select(r => (int)r).ToArray());
            ClassicAssert.AreEqual(0, ((RedisResult[])reply[7]).Length);

            // printf-style error formatting goes through the shim's variadic entry point
            var formatted = Assert.Throws<RedisServerException>(() => db.Execute("GT.ERROR", "7"));
            ClassicAssert.AreEqual("ERR formatted 7 text 1.50", formatted.Message);

            // OnLoad saw its arguments
            var stats = (RedisResult[])db.Execute("GT.STATS");
            ClassicAssert.AreEqual(2, (int)stats[2]);

            // A module may replace the arguments it is reported with
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.RUNTIMEARGS", "three", "four", "five"));
            fields = (RedisResult[])((RedisResult[])db.Execute("MODULE", "LIST"))[0];
            CollectionAssert.AreEqual(new[] { "three", "four", "five" }, ((RedisResult[])fields[7]).Select(r => (string)r).ToArray());
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.RUNTIMEARGS"));
            fields = (RedisResult[])((RedisResult[])db.Execute("MODULE", "LIST"))[0];
            ClassicAssert.AreEqual(0, ((RedisResult[])fields[7]).Length);
        }

        [Test]
        public void KeyApisOfBuiltInTypes()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // Strings: direct memory access and StringSet
            ClassicAssert.AreEqual(1, (int)db.Execute("GT.INCR", "n"));
            ClassicAssert.AreEqual(2, (int)db.Execute("GT.INCR", "n"));
            ClassicAssert.AreEqual("2", (string)db.StringGet("n"));
            _ = db.StringSet("n", "41");
            ClassicAssert.AreEqual(42, (int)db.Execute("GT.INCR", "n"));
            _ = db.ListLeftPush("alist", "x");
            var wrongType = Assert.Throws<RedisServerException>(() => db.Execute("GT.INCR", "alist"));
            StringAssert.StartsWith("WRONGTYPE", wrongType.Message);

            // Hashes (variadic HashSet / HashGet)
            var hash = (RedisResult[])db.Execute("GT.HASH", "h", "field", "value");
            ClassicAssert.AreEqual("value", (string)hash[0]);
            ClassicAssert.AreEqual("value", (string)hash[1]);
            ClassicAssert.AreEqual(1, (int)hash[2]);
            ClassicAssert.AreEqual(0, (int)hash[3]);
            ClassicAssert.AreEqual(2, (int)hash[4]);
            ClassicAssert.AreEqual("value", (string)db.HashGet("h", "field"));
            ClassicAssert.AreEqual("value", (string)db.HashGet("h", "cfield"));
            ClassicAssert.IsFalse(db.HashExists("h", "gone"));

            // Lists
            var list = (RedisResult[])db.Execute("GT.LIST", "l", "tail");
            ClassicAssert.AreEqual("head", (string)list[0]);
            ClassicAssert.AreEqual(1, (int)list[1]);
            CollectionAssert.AreEqual(new[] { "tail" }, db.ListRange("l").Select(v => (string)v).ToArray());

            // Sorted sets, with a score-range iterator: after a += 10 and d removed, [2, 11] holds b, c, a
            var zset = (RedisResult[])db.Execute("GT.ZSET", "z");
            CollectionAssert.AreEqual(new[] { "b", "2", "c", "3", "a", "11", "1" }, zset.Select(r => (string)r).ToArray());
            ClassicAssert.AreEqual(3, db.SortedSetLength("z"));

            // A key the command did not declare is locked when it is opened
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.LATE", "late", "v"));
            ClassicAssert.AreEqual("v", (string)db.StringGet("late"));

            // Expiration
            ClassicAssert.AreEqual(-2, (int)db.Execute("GT.EXPIRE", "nosuchkey", "100000"));
            var expire = (RedisResult[])db.Execute("GT.EXPIRE", "late", "100000");
            ClassicAssert.AreEqual(-1, (int)expire[0]);
            ClassicAssert.AreEqual(1, (int)expire[1]);
            ClassicAssert.IsTrue(db.KeyTimeToLive("late").HasValue);
        }

        [Test]
        public void CallRunsBuiltInCommands()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.CALL", "SET", "k", "v"));
            ClassicAssert.AreEqual("v", (string)db.Execute("GT.CALL", "GET", "k"));
            ClassicAssert.AreEqual(2, (int)db.Execute("GT.CALL", "RPUSH", "list", "a", "b"));
            CollectionAssert.AreEqual(new[] { "a", "b" }, ((RedisResult[])db.Execute("GT.CALL", "LRANGE", "list", "0", "-1")).Select(r => (string)r).ToArray());

            // Call-reply accessors, checked inside the module
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.CALLTYPES"));

            // A module command can call another module command (same module: inline on its thread)
            ClassicAssert.AreEqual(1, (int)db.Execute("GT.CALL", "GT.INCR", "nested"));
            ClassicAssert.AreEqual("1", (string)db.StringGet("nested"));

            // Commands that modules may not call are refused
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("GT.CALL", "FLUSHDB"));
            ClassicAssert.AreEqual("ERR call failed", ex.Message);
        }

        [Test]
        public void ModuleDataType()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.IsTrue(db.Execute("GT.CNT.GET", "c").IsNull);
            ClassicAssert.AreEqual(5, (int)db.Execute("GT.CNT.INCR", "c", "5"));
            ClassicAssert.AreEqual(12, (int)db.Execute("GT.CNT.INCR", "c", "7"));
            CollectionAssert.AreEqual(new[] { 12, 2 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c")).Select(r => (int)r).ToArray());

            // Generic commands work on module values without the module's involvement
            ClassicAssert.AreEqual("gtcounter", (string)db.Execute("TYPE", "c"));
            ClassicAssert.IsTrue(db.KeyExists("c"));
            ClassicAssert.IsTrue(db.KeyRename("c", "c2"));
            CollectionAssert.AreEqual(new[] { 12, 2 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c2")).Select(r => (int)r).ToArray());
            ClassicAssert.IsTrue(db.KeyExpire("c2", TimeSpan.FromHours(1)));
            ClassicAssert.AreEqual(13, (int)db.Execute("GT.CNT.INCR", "c2", "1"));
            ClassicAssert.IsTrue(db.KeyTimeToLive("c2").HasValue, "an update keeps the expiration");

            // Type checks, both ways
            _ = db.StringSet("str", "x");
            var wrong = Assert.Throws<RedisServerException>(() => db.Execute("GT.CNT.INCR", "str", "1"));
            StringAssert.StartsWith("WRONGTYPE", wrong.Message);
            wrong = Assert.Throws<RedisServerException>(() => db.StringGet("c2"));
            StringAssert.StartsWith("WRONGTYPE", wrong.Message);
            wrong = Assert.Throws<RedisServerException>(() => db.Execute("GT.INCR", "c2"));
            StringAssert.StartsWith("WRONGTYPE", wrong.Message);

            ClassicAssert.IsTrue(db.KeyDelete("c2"));
            ClassicAssert.IsTrue(db.Execute("GT.CNT.GET", "c2").IsNull);

            // Deleting a key eventually frees its native value, through the type's free callback on the module's
            // thread, once no record of the log refers to it any more.
            ClassicAssert.AreEqual(1, (int)db.Execute("GT.CNT.INCR", "tofree", "1"));
            ClassicAssert.IsTrue(db.KeyDelete("tofree"));
            var freed = 0;
            for (var i = 0; i < 200 && freed == 0; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                freed = (int)((RedisResult[])db.Execute("GT.STATS"))[1];
            }
            ClassicAssert.GreaterOrEqual(freed, 1);

            var total = (int)((RedisResult[])db.Execute("GT.STATS"))[0];
            ClassicAssert.AreEqual(14, total);
        }

        [Test]
        public void SecondDataTypeIsMeasuredWithMemUsage2()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // A module may hold several types; this one has only the newer memory callback, which is also handed a key
            // context
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.BLOB.SET", "blob", "5000"));
            ClassicAssert.AreEqual("gtblobtyp", (string)db.Execute("TYPE", "blob"));
            var state = ((RedisResult[])db.Execute("GT.BLOB.LEN", "blob")).Select(r => (long)r).ToArray();
            ClassicAssert.AreEqual(5000, state[0]);
            ClassicAssert.GreaterOrEqual(state[1], 1, "the value was measured through mem_usage2");
            ClassicAssert.AreEqual(state[1], state[2], "every measurement was given a key context");

            // The two types do not mix
            ClassicAssert.AreEqual(1, (int)db.Execute("GT.CNT.INCR", "counter", "1"));
            ClassicAssert.IsTrue(((RedisResult[])db.Execute("GT.BLOB.LEN", "counter"))[0].IsNull);
            var wrong = Assert.Throws<RedisServerException>(() => db.Execute("GT.CNT.INCR", "blob", "1"));
            StringAssert.StartsWith("WRONGTYPE", wrong.Message);

            // Replacing a value of one size by another
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.BLOB.SET", "blob", "10"));
            ClassicAssert.AreEqual(10, (long)((RedisResult[])db.Execute("GT.BLOB.LEN", "blob"))[0]);
            ClassicAssert.IsTrue(db.KeyDelete("blob"));
            ClassicAssert.IsTrue(((RedisResult[])db.Execute("GT.BLOB.LEN", "blob"))[0].IsNull);
        }

        [Test]
        public void ConcurrentClientsAreSerializedOnTheModuleThread()
        {
            StartServer();
            const int clients = 8;
            const int perClient = 250;
            var tasks = Enumerable.Range(0, clients).Select(c => Task.Run(() =>
            {
                using var r = Connect();
                var d = r.GetDatabase(0);
                for (var i = 0; i < perClient; i++)
                {
                    _ = d.Execute("GT.CNT.INCR", "shared", "1");
                    _ = d.Execute("GT.CNT.INCR", "own:" + c, "1");
                    _ = d.Execute("GT.INCR", "str:" + (i % 5));
                }
            })).ToArray();
            Task.WaitAll(tasks);

            using var redis = Connect();
            var db = redis.GetDatabase(0);
            ClassicAssert.AreEqual(clients * perClient, (int)((RedisResult[])db.Execute("GT.CNT.GET", "shared"))[0]);
            for (var c = 0; c < clients; c++)
                ClassicAssert.AreEqual(perClient, (int)((RedisResult[])db.Execute("GT.CNT.GET", "own:" + c))[0]);
            ClassicAssert.AreEqual(clients * perClient, Enumerable.Range(0, 5).Sum(i => (int)db.StringGet("str:" + i)));

            // The module's unsynchronized global saw every increment
            ClassicAssert.AreEqual(2 * clients * perClient, (int)((RedisResult[])db.Execute("GT.STATS"))[0]);
        }

        [Test]
        public async Task PropagatedCommandsAreReplayedFromAof()
        {
            StartServer(enableAOF: true);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                _ = db.Execute("GT.CNT.INCR", "c", "5");          // ReplicateVerbatim
                _ = db.Execute("GT.CNT.INCR", "c", "7");
                _ = db.Execute("GT.INCR", "n");                    // ReplicateVerbatim
                _ = db.Execute("GT.INCR", "n");
                _ = db.Execute("GT.LATE", "late", "v");            // Replicate("SET", ...)
                _ = db.Execute("GT.CALL", "RPUSH", "list", "a");   // Call with '!'
                _ = db.Execute("GT.HASH", "h", "f", "v");
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                CollectionAssert.AreEqual(new[] { 12, 2 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c")).Select(r => (int)r).ToArray());
                ClassicAssert.AreEqual("2", (string)db.StringGet("n"));
                ClassicAssert.AreEqual("v", (string)db.StringGet("late"));
                CollectionAssert.AreEqual(new[] { "a" }, db.ListRange("list").Select(v => (string)v).ToArray());
                ClassicAssert.AreEqual("v", (string)db.HashGet("h", "f"));

                // Replay re-ran the module's commands, so its own state was rebuilt too
                ClassicAssert.AreEqual(12, (int)((RedisResult[])db.Execute("GT.STATS"))[0]);
            }
        }

        [Test]
        public async Task CheckpointSavesValuesAndAuxData()
        {
            StartServer(enableAOF: true);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 50; i++)
                    _ = db.Execute("GT.CNT.INCR", "c:" + (i % 10), "2");
                ClassicAssert.AreEqual("OK", (string)db.Execute("SAVE"));

                // After the checkpoint: replayed on top of the recovered values and aux data
                for (var i = 0; i < 10; i++)
                    _ = db.Execute("GT.CNT.INCR", "c:" + i, "1");
                _ = db.Execute("GT.CNT.INCR", "fresh", "100");
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                for (var i = 0; i < 10; i++)
                    CollectionAssert.AreEqual(new[] { 11, 6 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c:" + i)).Select(r => (int)r).ToArray(), $"c:{i}");
                CollectionAssert.AreEqual(new[] { 100, 1 }, ((RedisResult[])db.Execute("GT.CNT.GET", "fresh")).Select(r => (int)r).ToArray());
                ClassicAssert.AreEqual("gtcounter", (string)db.Execute("TYPE", "c:0"));

                // aux data: 100 at the checkpoint, plus 10 + 100 replayed
                ClassicAssert.AreEqual(210, (int)((RedisResult[])db.Execute("GT.STATS"))[0]);

                // A second checkpoint with nothing after it
                ClassicAssert.AreEqual("OK", (string)db.Execute("SAVE"));
            }

            await RestartAsync().ConfigureAwait(false);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                CollectionAssert.AreEqual(new[] { 11, 6 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c:3")).Select(r => (int)r).ToArray());
                ClassicAssert.AreEqual(210, (int)((RedisResult[])db.Execute("GT.STATS"))[0]);
                ClassicAssert.AreEqual(12, (int)db.Execute("GT.CNT.INCR", "c:3", "1"));
            }
        }

        [Test]
        public void ValuesSurviveEvictionToDisk()
        {
            // A small log: most values are flushed (serialized with rdb_save on a flush thread) and evicted, then
            // read back from disk and materialized again with rdb_load when the module asks for them.
            StartServer(lowMemory: true);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            const int keys = 2000;
            for (var i = 0; i < keys; i++)
                ClassicAssert.AreEqual(i + 1, (int)db.Execute("GT.CNT.INCR", "c:" + i, (i + 1).ToString()));

            // Pad the log so that the first records leave memory
            for (var i = 0; i < 2000; i++)
                _ = db.StringSet("pad:" + i, new string('x', 200));

            for (var i = 0; i < keys; i += 7)
                CollectionAssert.AreEqual(new[] { i + 1, 1 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c:" + i)).Select(r => (int)r).ToArray(), $"c:{i}");

            // Updating a value that lives on disk copies it to the tail first
            for (var i = 0; i < keys; i += 11)
                ClassicAssert.AreEqual(i + 2, (int)db.Execute("GT.CNT.INCR", "c:" + i, "1"));
            for (var i = 0; i < keys; i += 11)
                CollectionAssert.AreEqual(new[] { i + 2, 2 }, ((RedisResult[])db.Execute("GT.CNT.GET", "c:" + i)).Select(r => (int)r).ToArray(), $"c:{i}");
        }

        [Test]
        public void RuntimeLoadAndFailures()
        {
            StartServer(loadAtStartup: false);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            _ = Assert.Throws<RedisServerException>(() => db.Execute("GT.HELLO"));

            // OnLoad returns an error: nothing of the module remains
            var failed = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath, "fail"));
            StringAssert.Contains("Error loading the extension", failed.Message);
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);

            var missing = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", "/nonexistent/module.so"));
            StringAssert.Contains("Error loading the extension", missing.Message);

            // Now load it for real, at run time
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOAD", modulePath, "x"));
            ClassicAssert.AreEqual(1, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            ClassicAssert.AreEqual("hello", (string)db.Execute("GT.HELLO"));
            ClassicAssert.AreEqual(3, (int)db.Execute("GT.CNT.INCR", "c", "3"));

            // Loading it twice is refused
            var twice = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath));
            StringAssert.Contains("already loaded", twice.Message);

            // A module that registered a data type cannot be unloaded: its values could no longer be read
            var unload = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "UNLOAD", "gtmodule"));
            StringAssert.Contains("data types", unload.Message);
            ClassicAssert.AreEqual(3, (int)((RedisResult[])db.Execute("GT.CNT.GET", "c"))[0]);
        }

        [Test]
        public void TimersDictionariesSubcommandsAndConfigs()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // OnLoad ran a Call (PING) and LoadConfigs applied the default of its numeric parameter
            var stats = (RedisResult[])db.Execute("GT.STATS");
            ClassicAssert.AreEqual(1, (int)stats[3]);
            ClassicAssert.AreEqual(77, (int)stats[4]);

            // Timers fire on the module's thread as invocations of their own, with keyspace access
            var id = (long)db.Execute("GT.TIMER", "timed", "50");
            ClassicAssert.Greater(id, 0);
            for (var i = 0; i < 500 && db.StringGet("timed").IsNull; i++)
                System.Threading.Thread.Sleep(10);
            ClassicAssert.AreEqual("1", (string)db.StringGet("timed"));

            // A stopped timer never fires
            var stopped = (long)db.Execute("GT.TIMER", "never", "60000");
            ClassicAssert.AreEqual(1, (int)db.Execute("GT.TIMER.STOP", stopped));
            ClassicAssert.AreEqual(0, (int)db.Execute("GT.TIMER.STOP", stopped));
            ClassicAssert.IsTrue(db.StringGet("never").IsNull);

            // The dictionary API, checked inside the module
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.DICT"));

            // Subcommands
            ClassicAssert.AreEqual("OK", (string)db.Execute("GT.SUB", "SET", "subkey", "v"));
            ClassicAssert.AreEqual("v", (string)db.Execute("gt.sub", "get", "subkey"));
            ClassicAssert.AreEqual("gt.sub|name", (string)db.Execute("GT.SUB", "NAME"));
            var unknown = Assert.Throws<RedisServerException>(() => db.Execute("GT.SUB", "NOSUCH"));
            StringAssert.Contains("unknown subcommand", unknown.Message);
        }

        [Test]
        public async Task ModuleCommandsRunInsideMultiExec()
        {
            StartServer(enableAOF: true);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                // A module command inside MULTI/EXEC joins the transaction: it sees and changes values of its data
                // type with the transaction's other commands, and what it propagates is logged in the transaction.
                var tran = db.CreateTransaction();
                var set = tran.StringSetAsync("plain", "1");
                var incr = tran.ExecuteAsync("GT.CNT.INCR", "c", "5");
                var again = tran.ExecuteAsync("GT.CNT.INCR", "c", "2");
                var get = tran.ExecuteAsync("GT.CNT.GET", "c");
                ClassicAssert.IsTrue(tran.Execute());
                ClassicAssert.IsTrue(set.Result);
                ClassicAssert.AreEqual(5, (int)incr.Result);
                ClassicAssert.AreEqual(7, (int)again.Result);
                ClassicAssert.AreEqual(7, (int)((RedisResult[])get.Result)[0]);

                // A discarded transaction leaves nothing
                var discarded = db.CreateTransaction();
                discarded.AddCondition(Condition.KeyExists("nosuchkey"));
                _ = discarded.ExecuteAsync("GT.CNT.INCR", "c", "100");
                ClassicAssert.IsFalse(discarded.Execute());
                ClassicAssert.AreEqual(7, (int)((RedisResult[])db.Execute("GT.CNT.GET", "c"))[0]);

                ClassicAssert.AreEqual(8, (int)db.Execute("GT.CNT.INCR", "c", "1"));
            }

            // The transaction's module commands are replayed from the append-only file
            await RestartAsync().ConfigureAwait(false);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual(8, (int)((RedisResult[])db.Execute("GT.CNT.GET", "c"))[0]);
                ClassicAssert.AreEqual("1", (string)db.StringGet("plain"));
            }
        }

        [Test]
        public void DisabledByDefault()
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, enableModuleCommand: ConnectionProtectionOption.Yes);
            server.Start();
            using var redis = Connect();
            var db = redis.GetDatabase(0);
            var ex = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath));
            StringAssert.Contains("native modules are disabled", ex.Message);
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
        }
    }
}