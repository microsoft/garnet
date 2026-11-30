// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.server.Auth.Settings;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.NativeModules
{
    /// <summary>
    /// Tests of the native module host beyond commands and data types (NativeModules/gtxmodule.c): blocking clients,
    /// thread-safe contexts, keyspace notifications, server events, scans, configuration parameters, INFO, command
    /// metadata, transactions and scripts, ACL and client information, authentication, command filters, loading,
    /// unloading and load security. Nothing here waits a fixed time for an outcome: outcomes are polled for.
    /// </summary>
    [TestFixture]
    [NonParallelizable]
    public class NativeModuleExtendedTests : TestBase
    {
        static string modulePath;
        static string moduleDirectory;
        GarnetServer server;

        [OneTimeSetUp]
        public void BuildModule()
        {
            modulePath = NativeModuleTests.BuildTestModule("gtxmodule");
            moduleDirectory = Path.GetDirectoryName(modulePath);
        }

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

        void StartServer(bool tryRecover = false, bool enableAOF = false, bool loadAtStartup = true, string moduleArgs = null, bool enableLua = false,
            bool useAcl = false, IEnumerable<string> moduleConfig = null, bool withModuleDirectory = true, bool relaxedChecks = true,
            IEnumerable<string> sha256 = null, bool requirePin = false)
        {
            server = TestUtils.CreateGarnetServer(TestUtils.MethodTestDir, tryRecover: tryRecover, enableAOF: enableAOF,
                enableNativeModules: true,
                enableModuleCommand: ConnectionProtectionOption.Yes,
                enableLua: enableLua,
                useAcl: useAcl,
                loadNativeModules: loadAtStartup ? [moduleArgs == null ? modulePath : $"{modulePath} {moduleArgs}"] : null,
                nativeModuleDirs: withModuleDirectory ? [moduleDirectory] : null,
                nativeModuleRelaxedChecks: relaxedChecks,
                nativeModuleSha256: sha256,
                nativeModuleRequirePin: requirePin,
                moduleConfig: moduleConfig);
            server.Start();
        }

        static ConnectionMultiplexer Connect() => ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));

        /// <summary>Poll for a condition; fails the test if it does not hold within the timeout.</summary>
        static void WaitFor(Func<bool> condition, string what, int timeoutMs = 30_000)
        {
            var deadline = Environment.TickCount64 + timeoutMs;
            while (!condition())
            {
                if (Environment.TickCount64 > deadline)
                    Assert.Fail($"Timed out waiting for {what}");
                Thread.Sleep(5);
            }
        }

        static string[] Strings(RedisResult result) => ((RedisResult[])result).Select(r => r.IsNull ? null : r.ToString()).ToArray();

        /// <summary>A flat name/value reply as a dictionary (a trailing unpaired element is ignored).</summary>
        static Dictionary<string, long> Counters(RedisResult result)
        {
            var items = (RedisResult[])result;
            var counters = new Dictionary<string, long>();
            for (var i = 0; i + 1 < items.Length; i += 2)
                counters[items[i].ToString()] = (long)items[i + 1];
            return counters;
        }

        /// <summary>The context flags a command saw, without the protocol flag (which depends on what the client library negotiated).</summary>
        static string[] Flags(RedisResult result) => Strings(result).Where(f => f != "resp3").ToArray();

        static long[] State(IDatabase db) => ((RedisResult[])db.Execute("GTX.STATE")).Select(r => (long)r).ToArray();

        [Test]
        public void BlockedClientIsUnblockedByBackgroundThread()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // The command returns without a reply; a thread takes the module lock, increments the key and unblocks
            // the client; the reply callback then replies with what the thread produced.
            ClassicAssert.AreEqual("value:1", (string)db.Execute("GTX.BLOCK", "counter", "20"));
            ClassicAssert.AreEqual("value:2", (string)db.Execute("GTX.BLOCK", "counter", "0"));

            // Without a reply callback, what the thread wrote to its thread-safe context is the reply
            ClassicAssert.AreEqual("value:3", (string)db.Execute("GTX.BLOCK", "counter", "5", "THREADREPLY"));
            ClassicAssert.AreEqual("3", (string)db.StringGet("counter"));

            // Many clients blocked at once, each unblocked by its own thread
            var tasks = Enumerable.Range(0, 32).Select(i => db.ExecuteAsync("GTX.BLOCK", "shared", (i % 4).ToString())).ToArray();
            Task.WaitAll(tasks);
            CollectionAssert.AreEquivalent(Enumerable.Range(1, 32).Select(i => $"value:{i}"), tasks.Select(t => (string)t.Result));
            ClassicAssert.AreEqual("32", (string)db.StringGet("shared"));

            // Every callback ran on the thread that ran OnLoad
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void BlockedClientTimesOut()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // The thread would unblock after 300 ms; the client's timeout is 20 ms
            ClassicAssert.AreEqual("timedout", (string)db.Execute("GTX.BLOCK", "late", "300", "20"));

            // The thread still does its work and releases the handle
            WaitFor(() => (string)db.StringGet("late") == "1", "the background thread to finish");
        }

        [Test]
        public void ClientBlockedOnKeyIsServedWhenTheKeyIsWritten()
        {
            StartServer();
            using var redis = Connect();
            using var other = Connect();
            var db = redis.GetDatabase(0);
            var otherDb = other.GetDatabase(0);

            // An element is there: no blocking
            _ = db.ListRightPush("list", "first");
            ClassicAssert.AreEqual("first", (string)db.Execute("GTX.BLPOP", "list", "10000"));

            // Nothing there: the client blocks until another client pushes
            var blockedBefore = State(db)[3];
            var pending = otherDb.ExecuteAsync("GTX.BLPOP", "list", "30000");
            WaitFor(() => State(db)[3] == blockedBefore + 1, "the client to block");
            ClassicAssert.IsFalse(pending.IsCompleted);
            _ = db.ListRightPush("list", "second");
            ClassicAssert.AreEqual("second", (string)pending.Result);
            ClassicAssert.AreEqual(0, db.ListLength("list"));

            // A write of another kind wakes the client, whose reply callback finds nothing and keeps waiting;
            // then the timeout ends the wait.
            blockedBefore = State(db)[3];
            pending = otherDb.ExecuteAsync("GTX.BLPOP", "other", "300");
            WaitFor(() => State(db)[3] == blockedBefore + 1, "the client to block");
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.SIGNAL", "other"));
            ClassicAssert.AreEqual("timedout", (string)pending.Result);

            // CLIENT UNBLOCK ends the wait through the timeout callback, or with an error
            blockedBefore = State(db)[3];
            var clientId = (long)otherDb.Execute("CLIENT", "ID");
            pending = otherDb.ExecuteAsync("GTX.BLPOP", "other", "0");
            WaitFor(() => State(db)[3] == blockedBefore + 1, "the client to block");
            ClassicAssert.AreEqual(1, (int)db.Execute("CLIENT", "UNBLOCK", clientId));
            ClassicAssert.AreEqual("timedout", (string)pending.Result);

            blockedBefore = State(db)[3];
            pending = otherDb.ExecuteAsync("GTX.BLPOP", "other", "0");
            WaitFor(() => State(db)[3] == blockedBefore + 1, "the client to block");
            ClassicAssert.AreEqual(1, (int)db.Execute("CLIENT", "UNBLOCK", clientId, "ERROR"));
            var ex = Assert.Throws<AggregateException>(() => pending.Wait());
            StringAssert.Contains("UNBLOCKED", ex.InnerException.Message);
        }

        [Test]
        public void BackgroundThreadsWriteThroughTheModuleLock()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // A thread with a thread-safe context of its own
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", "bg", "from-thread"));
            WaitFor(() => (string)db.StringGet("bg") == "from-thread", "the background write");

            // A function queued by a thread for the module's main thread
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", "oneshot", "from-main", "ONESHOT"));
            WaitFor(() => (string)db.StringGet("oneshot") == "from-main", "the queued function");

            // Many at once, while clients write the same keys
            for (var i = 0; i < 50; i++)
            {
                ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", $"k{i % 5}", $"v{i}"));
                _ = db.StringSet($"k{i % 5}", "client");
            }
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", "last", "done"));
            WaitFor(() => (string)db.StringGet("last") == "done", "the background writes");
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void ExpiredKeysAreReportedWhenTheyAreRemoved()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            _ = db.StringSet("lasting", "v");
            _ = db.StringSet("fleeting", "v", TimeSpan.FromMilliseconds(50));
            _ = db.HashSet("fleeting:hash", "f", "v");
            _ = db.KeyExpire("fleeting:hash", TimeSpan.FromMilliseconds(50));
            WaitFor(() => !db.KeyExists("fleeting") && !db.KeyExists("fleeting:hash"), "the keys to expire");
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.EVENTS", "RESET"));

            // A key whose time has come reads as missing; the module hears of it when the expired key scan removes it
            _ = db.Execute("EXPDELSCAN");
            var counts = Counters(db.Execute("GTX.EVENTS"));
            ClassicAssert.AreEqual(2, counts["expired"]);
            ClassicAssert.AreEqual(1, counts.Count, string.Join(" ", counts.Keys));

            // Once is enough
            _ = db.Execute("EXPDELSCAN");
            ClassicAssert.AreEqual(2, Counters(db.Execute("GTX.EVENTS"))["expired"]);
            ClassicAssert.IsTrue(db.KeyExists("lasting"));
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void FileDescriptorEventLoop()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            RedisResult[] Loop() => (RedisResult[])db.Execute("GTX.LOOP", "STATE");

            // START also checks what the registration refuses
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.LOOP", "START"));

            // Bytes written to the pipe by a command are read by the callback, on the module's thread, two at a time:
            // a descriptor that stays readable calls back until it is drained
            ClassicAssert.AreEqual(5, (int)db.Execute("GTX.LOOP", "WRITE", "abcde"));
            WaitFor(() => (long)Loop()[1] == 5, "the pipe to be read");
            ClassicAssert.AreEqual("abcde", (string)Loop()[2]);
            ClassicAssert.GreaterOrEqual((long)Loop()[0], 3);

            // ...and so are bytes written by a thread of the module's own
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.LOOP", "BG", "fgh"));
            WaitFor(() => (long)Loop()[1] == 8, "the bytes written by the thread");
            ClassicAssert.AreEqual("abcdefgh", (string)Loop()[2]);

            // A writable event whose callback removes it: one call, though the pipe stays writable
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.LOOP", "WRITABLE"));
            WaitFor(() => (long)Loop()[3] == 1, "the writable callback");
            ClassicAssert.AreEqual(1, (int)db.Execute("GTX.LOOP", "WRITE", "i"));
            WaitFor(() => (long)Loop()[1] == 9, "one more byte");
            ClassicAssert.AreEqual(1, (long)Loop()[3]);

            // Every callback ran on the module's thread
            ClassicAssert.AreEqual(0, State(db)[2]);

            // Once removed, the descriptor is no longer watched; a new pipe can take its place
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.LOOP", "STOP"));
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.LOOP", "START"));
            ClassicAssert.AreEqual(2, (int)db.Execute("GTX.LOOP", "WRITE", "xy"));
            WaitFor(() => (long)Loop()[1] == 2, "the new pipe to be read");
            ClassicAssert.AreEqual("xy", (string)Loop()[2]);

            // Unloading a module that still watches a descriptor forgets the descriptor
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "UNLOAD", "gtx"));
        }

        [Test]
        public void KeyApiWritesRaiseNoKeyspaceEvents()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            _ = db.StringSet("k:d", "to be deleted");
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.EVENTS", "RESET"));

            // A string reference needs an existing hash field; it never shares the module's buffer here, and it gives
            // the field the buffer's bytes
            const int ok = 0, err = 1;
            var results = ((RedisResult[])db.Execute("GTX.KEYAPI", "k")).Select(r => (int)r).ToArray();
            CollectionAssert.AreEqual(new[] { err, err, ok, 0, ok }, results);

            ClassicAssert.AreEqual("string", (string)db.StringGet("k:s"));
            ClassicAssert.IsNotNull(db.KeyTimeToLive("k:s"));
            ClassicAssert.AreEqual(1, db.ListLength("k:l"));
            ClassicAssert.IsFalse(db.KeyExists("k:d"));
            ClassicAssert.IsFalse(db.KeyExists("k:nokey"));
            CollectionAssert.AreEqual(new[] { new HashEntry("f", "other") }, db.HashGetAll("k:h"));

            // The key API works below the level of commands: only the module's own answer is in the list
            var events = (RedisResult[])db.Execute("GTX.EVENTS");
            ClassicAssert.AreEqual(1, events.Length, string.Join(" ", events.Select(e => e.ToString())));
        }

        [Test]
        public void KeyspaceEventsReachTheModuleInOrder()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            _ = db.StringSet("s1", "v");
            _ = db.StringSet("s2", "v");
            _ = db.StringIncrement("n1");
            _ = db.HashSet("h1", "f", "v");
            _ = db.ListRightPush("l1", "e");
            _ = db.KeyExpire("s1", TimeSpan.FromMinutes(5));
            _ = db.KeyDelete("s2");
            _ = db.KeyRename("s1", "s3");
            _ = db.StringGet("s3");
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.NOTIFY", "mine"));

            // A module command issued after the writes runs after their notifications
            var events = (RedisResult[])db.Execute("GTX.EVENTS");
            var counts = Counters(db.Execute("GTX.EVENTS"));
            ClassicAssert.AreEqual(2, counts["set"]);
            ClassicAssert.AreEqual(1, counts["incrby"]);
            ClassicAssert.AreEqual(1, counts["hset"]);
            ClassicAssert.AreEqual(1, counts["rpush"]);
            ClassicAssert.AreEqual(1, counts["expire"]);
            ClassicAssert.AreEqual(1, counts["del"]);
            ClassicAssert.AreEqual(1, counts["rename_from"]);
            ClassicAssert.AreEqual(1, counts["rename_to"]);
            ClassicAssert.AreEqual(1, counts["gtx.custom"]);
            ClassicAssert.AreEqual("mine", events[^1].ToString());
            ClassicAssert.IsFalse(counts.ContainsKey("get"), "reads are not reported");

            // A notification handler queues a job that writes; it has run by the time the module answers
            _ = db.StringSet("mirror:a", "1");
            _ = db.Execute("GTX.EVENTS");
            ClassicAssert.AreEqual("1", (string)db.StringGet("mirrored:mirror:a"));

            // Commands inside MULTI/EXEC and commands the module itself calls are reported too
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.EVENTS", "RESET"));
            var txn = db.CreateTransaction();
            _ = txn.StringSetAsync("t1", "a");
            _ = txn.HashSetAsync("t2", "f", "v");
            ClassicAssert.IsTrue(txn.Execute());
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", "viacall", "x", "ONESHOT"));
            WaitFor(() => (string)db.StringGet("viacall") == "x", "the queued function");
            counts = Counters(db.Execute("GTX.EVENTS"));
            ClassicAssert.AreEqual(2, counts["set"]);
            ClassicAssert.AreEqual(1, counts["hset"]);
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void ServerEventsReachTheModule()
        {
            StartServer(moduleArgs: "CLIENTS");
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            Dictionary<string, long> Events() => Counters(db.Execute("GTX.SRVEVENTS"));

            // Its own load
            ClassicAssert.AreEqual(1, Events()["module"]);

            // Flush: before and after
            _ = db.StringSet("a", "b");
            _ = db.Execute("FLUSHDB");
            var events = Events();
            ClassicAssert.AreEqual(1, events["flush_start"]);
            ClassicAssert.AreEqual(1, events["flush_end"]);

            // Checkpoint: start and end
            _ = db.Execute("SAVE");
            WaitFor(() => Events()["persist_end"] == 1, "the checkpoint end event");
            ClassicAssert.AreEqual(1, Events()["persist_start"]);

            // CONFIG SET of a module parameter
            _ = db.Execute("CONFIG", "SET", "gtx.limit", "20");
            WaitFor(() => Events()["config"] == 1, "the config event");
            ClassicAssert.AreEqual("gtx.limit", ((RedisResult[])db.Execute("GTX.SRVEVENTS"))[^1].ToString());

            // The cron loop ticks
            WaitFor(() => Events()["cron"] >= 3, "cron ticks");

            // Clients connecting and disconnecting
            var connectedBefore = Events()["client_connected"];
            var disconnectedBefore = Events()["client_disconnected"];
            using (var other = Connect())
            {
                _ = other.GetDatabase(0).Ping();
                WaitFor(() => Events()["client_connected"] > connectedBefore, "the client connected event");
            }
            WaitFor(() => Events()["client_disconnected"] > disconnectedBefore, "the client disconnected event");

            ClassicAssert.AreEqual(0, Events()["off_main_thread"]);
        }

        [Test]
        public void ScansSeeTheKeyspace()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.IsTrue(db.Execute("GTX.RANDOMKEY").IsNull);
            CollectionAssert.AreEqual(new long[] { 0, 0, 0, 0, 0 }, ((RedisResult[])db.Execute("GTX.SCAN")).Select(r => (long)r));

            for (var i = 0; i < 300; i++)
                _ = db.StringSet($"str{i}", "12345");
            for (var i = 0; i < 20; i++)
                db.HashSet($"hash{i}", [new HashEntry("a", "1"), new HashEntry("b", "2")]);
            _ = db.SetAdd("set", ["x", "y"]);
            _ = db.SortedSetAdd("zset", [new SortedSetEntry("m1", 1), new SortedSetEntry("m2", 2.5)]);

            // keys, strings, string bytes, hashes, dbsize
            CollectionAssert.AreEqual(new long[] { 322, 300, 1500, 20, 322 }, ((RedisResult[])db.Execute("GTX.SCAN")).Select(r => (long)r));
            ClassicAssert.IsTrue(db.KeyExists((string)db.Execute("GTX.RANDOMKEY")));

            // The elements of a hash, a set and a sorted set
            CollectionAssert.AreEquivalent(new[] { "a", "1", "b", "2" }, Strings(db.Execute("GTX.SCANKEY", "hash0")));
            CollectionAssert.AreEquivalent(new[] { "x", null, "y", null }, Strings(db.Execute("GTX.SCANKEY", "set")));
            CollectionAssert.AreEquivalent(new[] { "m1", "1", "m2", "2.5" }, Strings(db.Execute("GTX.SCANKEY", "zset")));
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("GTX.SCANKEY", "nosuchkey")).Length);

            // A scan while other clients write keeps working
            using var cts = new CancellationTokenSource();
            var writer = Task.Run(() =>
            {
                using var other = Connect();
                var otherDb = other.GetDatabase(0);
                for (var i = 0; !cts.IsCancellationRequested; i++)
                    _ = otherDb.StringSet($"str{i % 300}", "12345");
            });
            for (var i = 0; i < 20; i++)
            {
                var result = ((RedisResult[])db.Execute("GTX.SCAN")).Select(r => (long)r).ToArray();
                ClassicAssert.AreEqual(322, result[4]);
                ClassicAssert.GreaterOrEqual(result[0], 322);
            }
            cts.Cancel();
            writer.Wait();
        }

        [Test]
        public void ConfigurationParametersThroughConfig()
        {
            StartServer(moduleConfig: ["gtx.limit=42", "gtx.name=fromoption"]);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // flag, limit, name, mode, applied
            CollectionAssert.AreEqual(new[] { "0", "42", "fromoption", "1", "1" }, Strings(db.Execute("GTX.CONFIG")));

            var all = Strings(db.Execute("CONFIG", "GET", "gtx.*"));
            CollectionAssert.AreEqual(new[] { "gtx.flag", "no", "gtx.limit", "42", "gtx.name", "fromoption", "gtx.mode", "fast", "gtx.frozen", "42" }, all);
            CollectionAssert.AreEqual(new[] { "gtx.mode", "fast" }, Strings(db.Execute("CONFIG", "GET", "GTX.MODE")));
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("CONFIG", "GET", "gtx.nosuch")).Length);

            // Several parameters at once; the apply callback runs once per distinct callback
            ClassicAssert.AreEqual("OK", (string)db.Execute("CONFIG", "SET", "gtx.limit", "500", "gtx.mode", "turbo", "gtx.flag", "yes", "gtx.name", "bob"));
            CollectionAssert.AreEqual(new[] { "1", "500", "bob", "2", "2" }, Strings(db.Execute("GTX.CONFIG")));

            // Refused by the range, by the module, for being immutable, for not being a name of the enum
            StringAssert.Contains("must be between 1 and 1000", Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.limit", "5000")).Message);
            StringAssert.Contains("thirteen is refused", Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.limit", "13")).Message);
            StringAssert.Contains("immutable", Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.frozen", "3")).Message);
            StringAssert.Contains("slow, fast, turbo", Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.mode", "warp")).Message);
            StringAssert.Contains("'yes' or 'no'", Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.flag", "maybe")).Message);

            // A failure restores the parameters set before it in the same command
            _ = Assert.Throws<RedisServerException>(() => db.Execute("CONFIG", "SET", "gtx.name", "carol", "gtx.limit", "13"));
            CollectionAssert.AreEqual(new[] { "1", "500", "bob", "2", "2" }, Strings(db.Execute("GTX.CONFIG")));
        }

        [Test]
        public void InfoSectionsAndServerInfo()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            var info = db.Execute("INFO", "gtx").ToString();
            StringAssert.Contains("# gtx_stats", info);
            StringAssert.Contains("gtx_greeting:hello", info);
            StringAssert.Contains("gtx_ratio:0.5", info);
            StringAssert.Contains("gtx_limits:limit=10,flag=0", info);
            StringAssert.Contains("# gtx_extra", info);
            StringAssert.Contains("gtx_unloads:0", info);

            // One section by its full name
            info = db.Execute("INFO", "gtx_extra").ToString();
            StringAssert.Contains("# gtx_extra", info);
            StringAssert.DoesNotContain("gtx_stats", info);

            // INFO MODULES and INFO EVERYTHING include the module's sections; plain INFO does not
            StringAssert.Contains("gtx_greeting:hello", db.Execute("INFO", "MODULES").ToString());
            StringAssert.Contains("gtx_greeting:hello", db.Execute("INFO", "EVERYTHING").ToString());
            StringAssert.DoesNotContain("gtx_greeting", db.Execute("INFO").ToString());
            _ = Assert.Throws<RedisServerException>(() => db.Execute("INFO", "nosuchsection"));

            // What the module reads of the server's INFO
            ClassicAssert.AreEqual("garnet", (string)db.Execute("GTX.SERVERINFO", "server_name"));
            ClassicAssert.IsFalse(db.Execute("GTX.SERVERINFO", "redis_version").IsNull);
            ClassicAssert.IsFalse(db.Execute("GTX.SERVERINFO", "redis_version", "server").IsNull);
            ClassicAssert.IsTrue(db.Execute("GTX.SERVERINFO", "nosuchfield").IsNull);
        }

        [Test]
        public void CommandInfoDeclaresArityKeysAndDocs()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.KS", "a", "b"));
            ClassicAssert.AreEqual("b", (string)db.StringGet("a"));
            ClassicAssert.AreEqual("a", (string)db.StringGet("b"));

            // The arity given with the command info is enforced before the module is called
            StringAssert.Contains("wrong number of arguments", Assert.Throws<RedisServerException>(() => db.Execute("GTX.KS", "a")).Message);

            var info = (RedisResult[])((RedisResult[])db.Execute("COMMAND", "INFO", "GTX.KS"))[0];
            ClassicAssert.AreEqual("GTX.KS", info[0].ToString());
            ClassicAssert.AreEqual(3, (int)info[1]);
            var keySpecs = db.Execute("COMMAND", "INFO", "GTX.KS").ToString();

            var keys = Strings(db.Execute("COMMAND", "GETKEYS", "GTX.KS", "k1", "k2"));
            CollectionAssert.AreEqual(new[] { "k1", "k2" }, keys);

            var docs = db.Execute("COMMAND", "DOCS", "GTX.KS");
            StringAssert.Contains("Swaps two values", string.Join(" ", Flatten(docs)));
        }

        static IEnumerable<string> Flatten(RedisResult result)
        {
            if (result.IsNull)
                yield break;
            if (result.Resp2Type == ResultType.Array)
            {
                foreach (var item in (RedisResult[])result)
                {
                    foreach (var s in Flatten(item))
                        yield return s;
                }
            }
            else
            {
                yield return result.ToString();
            }
        }

        [Test]
        public void ModuleCommandsInsideTransactionsAndScripts()
        {
            StartServer(enableLua: true);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            CollectionAssert.AreEquivalent(new[] { "primary" }, Flags(db.Execute("GTX.FLAGS")));

            // Inside MULTI/EXEC: the commands run in the transaction, see the MULTI flag and cannot block
            var txn = db.CreateTransaction();
            var flags = txn.ExecuteAsync("GTX.FLAGS");
            var repl = txn.ExecuteAsync("GTX.REPL", "m1", "a", "m2", "b");
            var set = txn.StringSetAsync("m3", "c");
            var block = txn.ExecuteAsync("GTX.BLOCK", "counter", "0");
            ClassicAssert.IsTrue(txn.Execute());
            CollectionAssert.AreEquivalent(new[] { "multi", "primary", "deny-blocking" }, Flags(flags.Result));
            ClassicAssert.AreEqual("OK", (string)repl.Result);
            ClassicAssert.IsTrue(set.Result);
            StringAssert.Contains("Blocking module command called from transaction", Assert.Throws<AggregateException>(() => block.Wait()).InnerException.Message);
            CollectionAssert.AreEqual(new[] { "a", "b", "c" }, db.StringGet(["m1", "m2", "m3"]).Select(v => (string)v));
            ClassicAssert.IsTrue(db.StringGet("counter").IsNull);

            // From a script
            CollectionAssert.AreEquivalent(new[] { "lua", "primary", "deny-blocking" }, Flags(db.ScriptEvaluate("return redis.call('GTX.FLAGS')")));
            ClassicAssert.AreEqual("OK", (string)db.ScriptEvaluate("return redis.call('GTX.REPL', 'l1', 'x')"));
            ClassicAssert.AreEqual("x", (string)db.StringGet("l1"));
            StringAssert.Contains("Blocking module command called from Lua script",
                Assert.Throws<RedisServerException>(() => db.ScriptEvaluate("return redis.call('GTX.BLOCK', 'counter', '0')")).Message);
        }

        [Test]
        public async Task PropagatedCommandsSurviveRestart()
        {
            StartServer(enableAOF: true);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                // One command that propagates two SETs (one unit), a transaction with a module command, a write made
                // by a background thread under the module lock, and one made through a blocked client's thread
                ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.REPL", "r1", "a", "r2", "b"));
                var txn = db.CreateTransaction();
                _ = txn.StringSetAsync("t1", "x");
                _ = txn.ExecuteAsync("GTX.REPL", "t2", "y", "t3", "z");
                ClassicAssert.IsTrue(txn.Execute());
                ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.BG", "bg", "thread"));
                WaitFor(() => (string)db.StringGet("bg") == "thread", "the background write");
                ClassicAssert.AreEqual("value:1", (string)db.Execute("GTX.BLOCK", "counter", "0"));
                ClassicAssert.AreEqual("value:2", (string)db.Execute("GTX.BLOCK", "counter", "0"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.KS", "ks1", "ks2"));
            }

            _ = await server.Store.CommitAOFAsync(default).ConfigureAwait(false);
            server.Dispose(false);
            server = null;
            StartServer(tryRecover: true, enableAOF: true);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                CollectionAssert.AreEqual(new[] { "a", "b", "x", "y", "z", "thread", "2", "ks2", "ks1" },
                    db.StringGet(["r1", "r2", "t1", "t2", "t3", "bg", "counter", "ks1", "ks2"]).Select(v => (string)v));

                // The module heard about recovery (start and end) and about the keys that were replayed
                var events = Counters(db.Execute("GTX.SRVEVENTS"));
                ClassicAssert.AreEqual(2, events["loading"]);
                ClassicAssert.AreEqual(0, events["off_main_thread"]);
                ClassicAssert.Greater(Counters(db.Execute("GTX.EVENTS"))["set"], 0);
            }
        }

        [Test]
        public void UsersAclChecksAndClientInformation()
        {
            StartServer(useAcl: true);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            _ = db.Execute("ACL", "SETUSER", "limited", "on", "nopass", "+get", "-set");

            ClassicAssert.AreEqual("allowed", (string)db.Execute("GTX.ACL.CHECK", "default", "SET", "k", "v"));
            ClassicAssert.AreEqual("allowed", (string)db.Execute("GTX.ACL.CHECK", "limited", "GET", "k"));
            ClassicAssert.AreEqual("denied", (string)db.Execute("GTX.ACL.CHECK", "limited", "SET", "k", "v"));
            ClassicAssert.AreEqual("denied", (string)db.Execute("GTX.ACL.CHECK", "limited", "GTX.ECHO", "x"));
            ClassicAssert.AreEqual("nouser", (string)db.Execute("GTX.ACL.CHECK", "nosuchuser", "GET", "k"));

            // A user private to the module: may GET, may not SET
            var moduleUser = (RedisResult[])db.Execute("GTX.ACL.MODUSER");
            ClassicAssert.AreEqual(1, (int)moduleUser[0]);
            ClassicAssert.AreEqual(0, (int)moduleUser[1]);
            StringAssert.Contains("+get", moduleUser[3].ToString());

            // The calling client: id, user, name, address known, database, an id that does not exist
            _ = db.Execute("CLIENT", "SETNAME", "tester");
            var client = (RedisResult[])db.Execute("GTX.CLIENT");
            ClassicAssert.AreEqual((long)db.Execute("CLIENT", "ID"), (long)client[0]);
            ClassicAssert.AreEqual("default", client[1].ToString());
            ClassicAssert.AreEqual("tester", client[2].ToString());
            ClassicAssert.AreEqual(1, (int)client[3]);
            ClassicAssert.AreEqual(0, (int)client[4]);
            ClassicAssert.AreEqual(0, (int)client[5]);
        }

        [Test]
        public async Task ModuleTakesPartInAuthentication()
        {
            StartServer(useAcl: true);

            using var session = TestUtils.GetGarnetClientSession();
            session.Connect();

            // The module's own user: its password check decides
            ClassicAssert.AreEqual("OK", await session.ExecuteAsync("AUTH", "gtxuser", "letmein").ConfigureAwait(false));
            ClassicAssert.AreEqual("default", await session.ExecuteAsync("ACL", "WHOAMI").ConfigureAwait(false));

            var denied = Assert.ThrowsAsync<Exception>(async () => await session.ExecuteAsync("AUTH", "gtxuser", "wrong").ConfigureAwait(false));
            StringAssert.Contains("WRONGPASS", denied.Message);

            // Any other user is left to the server
            var unknown = Assert.ThrowsAsync<Exception>(async () => await session.ExecuteAsync("AUTH", "nosuchuser", "x").ConfigureAwait(false));
            StringAssert.Contains("WRONGPASS", unknown.Message);
            ClassicAssert.AreEqual("OK", await session.ExecuteAsync("AUTH", "default", "").ConfigureAwait(false));

            // Authenticating again told the module that the user it had authenticated changed
            using var redis = Connect();
            var db = redis.GetDatabase(0);
            WaitFor(() => State(db)[1] >= 1, "the user-changed callback");
            ClassicAssert.AreEqual(0, State(db)[2]);

            // A check the module makes on a thread of its own: the client stays in its AUTH until the module has
            // unblocked it, and the module's second callback then lets it in, or not
            ClassicAssert.AreEqual("OK", await session.ExecuteAsync("AUTH", "gtxslow", "slowpass").ConfigureAwait(false));
            ClassicAssert.AreEqual("default", await session.ExecuteAsync("ACL", "WHOAMI").ConfigureAwait(false));
            denied = Assert.ThrowsAsync<Exception>(async () => await session.ExecuteAsync("AUTH", "gtxslow", "wrong").ConfigureAwait(false));
            StringAssert.Contains("WRONGPASS", denied.Message);

            // The module gives up on the client: denied, with no second callback
            denied = Assert.ThrowsAsync<Exception>(async () => await session.ExecuteAsync("AUTH", "gtxabort", "x").ConfigureAwait(false));
            StringAssert.Contains("WRONGPASS", denied.Message);

            // The connection is as usable as before, and each verdict was freed on the module's thread
            ClassicAssert.AreEqual("OK", await session.ExecuteAsync("AUTH", "gtxuser", "letmein").ConfigureAwait(false));
            WaitFor(() => State(db)[4] == 2, "the verdicts to be freed");
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void CommandFilterRewritesCommands()
        {
            StartServer();
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            // Without the filter
            StringAssert.Contains("unknown command", Assert.Throws<RedisServerException>(() => db.Execute("GTX.REWRITEME", "x")).Message);
            CollectionAssert.AreEqual(new[] { "a", "DROPME" }, Strings(db.Execute("GTX.ECHO", "a", "DROPME")));

            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.FILTER", "ON"));

            // An unknown command becomes a known one; an argument is dropped; other commands pass unchanged
            CollectionAssert.AreEqual(new[] { "rewritten", "x" }, Strings(db.Execute("GTX.REWRITEME", "x")));
            CollectionAssert.AreEqual(new[] { "a", "b" }, Strings(db.Execute("GTX.ECHO", "a", "b", "DROPME")));
            ClassicAssert.IsTrue(db.StringSet("k", "v"));
            ClassicAssert.AreEqual("v", (string)db.StringGet("k"));
            StringAssert.Contains("unknown command", Assert.Throws<RedisServerException>(() => db.Execute("NOSUCHCOMMAND", "x")).Message);

            // Inside MULTI/EXEC
            var txn = db.CreateTransaction();
            var rewritten = txn.ExecuteAsync("GTX.REWRITEME", "y");
            ClassicAssert.IsTrue(txn.Execute());
            CollectionAssert.AreEqual(new[] { "rewritten", "y" }, Strings(rewritten.Result));

            ClassicAssert.Greater((long)db.Execute("GTX.FILTER", "COUNT"), 5);

            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.FILTER", "OFF"));
            StringAssert.Contains("unknown command", Assert.Throws<RedisServerException>(() => db.Execute("GTX.REWRITEME", "x")).Message);
            ClassicAssert.AreEqual(0, State(db)[2]);
        }

        [Test]
        public void ModuleCanBeUnloadedAndLoadedAgain()
        {
            StartServer(loadAtStartup: false);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOAD", modulePath));
            ClassicAssert.AreEqual(1, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            CollectionAssert.AreEqual(new[] { "x" }, Strings(db.Execute("GTX.ECHO", "x")));
            ClassicAssert.AreEqual("OK", (string)db.Execute("GTX.FILTER", "ON"));
            _ = db.StringSet("k", "v");

            StringAssert.Contains("already loaded", Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath)).Message);
            StringAssert.Contains("no such module", Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "UNLOAD", "nosuchmodule")).Message);

            // Unload: OnUnload runs, the commands, parameters, INFO sections, filter and subscriptions go away
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "UNLOAD", "gtx"));
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            StringAssert.Contains("unknown command", Assert.Throws<RedisServerException>(() => db.Execute("GTX.ECHO", "x")).Message);
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("CONFIG", "GET", "gtx.*")).Length);
            _ = Assert.Throws<RedisServerException>(() => db.Execute("INFO", "gtx"));
            StringAssert.DoesNotContain("GTX.", db.Execute("INFO", "MODULES").ToString());
            ClassicAssert.IsTrue(db.StringSet("k2", "v"));
            ClassicAssert.IsNull(((RedisResult[])db.Execute("COMMAND", "INFO", "GTX.ECHO"))[0].IsNull ? null : "present");

            // Load again, with values for its parameters and arguments
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOADEX", modulePath, "CONFIG", "gtx.limit", "77", "CONFIG", "gtx.name", "carol", "ARGS", "CLIENTS"));
            CollectionAssert.AreEqual(new[] { "0", "77", "carol", "1", "1" }, Strings(db.Execute("GTX.CONFIG")));
            ClassicAssert.AreEqual(0, State(db)[0], "a freshly mapped image starts from its initial state");

            // Unload and load repeatedly
            for (var i = 0; i < 5; i++)
            {
                ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "UNLOAD", "gtx"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOAD", modulePath));
                ClassicAssert.AreEqual("value:" + (i + 1), (string)db.Execute("GTX.BLOCK", "counter", "0"));
            }

            // A module that fails to load, or is given a parameter it does not have, leaves nothing behind
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "UNLOAD", "gtx"));
            _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath, "FAIL"));
            _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOADEX", modulePath, "CONFIG", "gtx.nosuch", "1"));
            _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOADEX", modulePath, "CONFIG", "gtx.limit"));
            ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOAD", modulePath));
            CollectionAssert.AreEqual(new[] { "x" }, Strings(db.Execute("GTX.ECHO", "x")));
        }

        [Test]
        public void ModuleWithBlockedClientCannotBeUnloaded()
        {
            StartServer();
            using var redis = Connect();
            using var other = Connect();
            var db = redis.GetDatabase(0);

            var blockedBefore = State(db)[3];
            var pending = other.GetDatabase(0).ExecuteAsync("GTX.BLPOP", "list", "0");
            WaitFor(() => State(db)[3] == blockedBefore + 1, "the client to block");

            StringAssert.Contains("blocked clients", Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "UNLOAD", "gtx")).Message);

            _ = db.ListRightPush("list", "e");
            ClassicAssert.AreEqual("e", (string)pending.Result);
            ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "UNLOAD", "gtx"));
        }

        [Test]
        public void LoadSecurity()
        {
            // No module directory configured: a client cannot load anything
            StartServer(loadAtStartup: false, withModuleDirectory: false);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath));
                ClassicAssert.AreEqual(0, ((RedisResult[])db.Execute("MODULE", "LIST")).Length);
            }
            server.Dispose();

            // A directory is configured: only modules inside it, and not through a path that leaves it
            StartServer(loadAtStartup: false);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                var outside = Path.Combine(TestUtils.MethodTestDir, "outside");
                _ = Directory.CreateDirectory(outside);
                var copy = Path.Combine(outside, "libcopy.so");
                File.Copy(modulePath, copy, overwrite: true);
                _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", copy));
                _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", Path.Combine(moduleDirectory, "..", "nosuch.so")));
                _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", "/etc/hostname"));

                // A symbolic link inside the directory to a file outside it is followed before the check
                var link = Path.Combine(moduleDirectory, "liblink.so");
                File.Delete(link);
                _ = File.CreateSymbolicLink(link, copy);
                try
                {
                    _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", link));
                }
                finally
                {
                    File.Delete(link);
                }

                ClassicAssert.AreEqual("OK", (string)db.Execute("MODULE", "LOAD", modulePath));
            }
            server.Dispose();

            // Full checks: a file owned by the user the server runs as (and so replaceable by it) is refused
            if (!Environment.IsPrivilegedProcess)
            {
                StartServer(loadAtStartup: false, relaxedChecks: false);
                using (var redis = Connect())
                {
                    var db = redis.GetDatabase(0);
                    _ = Assert.Throws<RedisServerException>(() => db.Execute("MODULE", "LOAD", modulePath));
                }
                server.Dispose();
            }

            // SHA-256 pins
            var digest = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(modulePath))).ToLowerInvariant();
            var wrong = new string('0', 64);

            StartServer(sha256: [$"{modulePath}={digest}"], requirePin: true);
            using (var redis = Connect())
                ClassicAssert.AreEqual(1, ((RedisResult[])redis.GetDatabase(0).Execute("MODULE", "LIST")).Length);
            server.Dispose();
            server = null;

            // A module whose file does not match its pin, or that has no pin when pins are required, fails startup
            _ = Assert.Throws<GarnetException>(() => StartServer(sha256: [$"{modulePath}={wrong}"]));
            server?.Dispose();
            server = null;
            _ = Assert.Throws<GarnetException>(() => StartServer(requirePin: true));
            server?.Dispose();
            server = null;
        }
    }
}