// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Interfaces;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.NativeModules
{
    /// <summary>
    /// Runs real Valkey modules on Garnet's native module host: valkey-bloom, valkey-json and valkey-search.
    /// A test runs when the environment variable for its module points at the built shared object
    /// (GARNET_TEST_VALKEY_BLOOM, GARNET_TEST_VALKEY_JSON, GARNET_TEST_VALKEY_SEARCH), and is ignored otherwise;
    /// NativeModules/build-valkey-modules.sh builds the modules at the commits these tests were written against.
    /// </summary>
    /// <remarks>
    /// The server runs as a process of its own, as it does in a deployment, and a restart is a new process: a
    /// module's image has one set of globals for the life of a process, and these modules (like most) expect to be
    /// loaded into a fresh one.
    /// </remarks>
    [TestFixture]
    [NonParallelizable]
    public class ValkeyModuleCompatibilityTests : TestBase
    {
        Process server;
        string serverDirectory;

        [SetUp]
        public void Setup()
        {
            serverDirectory = TestUtils.MethodTestDir;
            TestUtils.DeleteDirectory(serverDirectory, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            // What the server said is the only trace of a failure inside it
            if (TestContext.CurrentContext.Result.Outcome.Status == TestStatus.Failed)
                TestContext.Out.WriteLine($"GarnetServer output:\n{ServerOutput()}");
            StopServer();
            TestUtils.DeleteDirectory(serverDirectory);
            TestUtils.OnTearDown();
        }

        static string ModulePath(string variable)
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
                Assert.Ignore("Native modules are supported on Linux only");

            var path = Environment.GetEnvironmentVariable(variable);
            if (string.IsNullOrWhiteSpace(path))
                Assert.Ignore($"Set {variable} to the module's shared object to run this test (see NativeModules/build-valkey-modules.sh)");
            if (!File.Exists(path))
                Assert.Fail($"{variable} points at '{path}', which does not exist");
            return path;
        }

        static string Bloom => ModulePath("GARNET_TEST_VALKEY_BLOOM");

        static string Json => ModulePath("GARNET_TEST_VALKEY_JSON");

        static string Search => ModulePath("GARNET_TEST_VALKEY_SEARCH");

        static int Port => ((IPEndPoint)TestUtils.EndPoint).Port;

        /// <summary>Start GarnetServer (the build next to this test assembly) as a child process with the modules loaded.</summary>
        void StartServer(string[] modules, bool recover = false, IEnumerable<string> moduleConfig = null)
        {
            var baseDirectory = Path.GetDirectoryName(typeof(ValkeyModuleCompatibilityTests).Assembly.Location);
            var serverAssembly = Path.Combine(baseDirectory, "GarnetServer.dll");
            ClassicAssert.IsTrue(File.Exists(serverAssembly), $"{serverAssembly} not found");

            var psi = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                WorkingDirectory = baseDirectory,
            };
            foreach (var arg in new[]
            {
                serverAssembly, "--port", Port.ToString(), "--bind", "127.0.0.1",
                "--storage-tier", "--logdir", Path.Combine(serverDirectory, "log"), "--checkpointdir", Path.Combine(serverDirectory, "checkpoint"),
                "--aof", "--enable-native-modules", "--logger-level", "Warning",
            })
                psi.ArgumentList.Add(arg);
            if (recover)
                psi.ArgumentList.Add("--recover");
            foreach (var module in modules)
            {
                psi.ArgumentList.Add("--loadmodule");
                psi.ArgumentList.Add(module);
            }
            if (moduleConfig != null)
            {
                psi.ArgumentList.Add("--module-config");
                psi.ArgumentList.Add(string.Join(",", moduleConfig));
            }

            var output = new StringBuilder();
            server = new Process { StartInfo = psi };
            server.OutputDataReceived += (_, e) => { if (e.Data != null) lock (output) _ = output.AppendLine(e.Data); };
            server.ErrorDataReceived += (_, e) => { if (e.Data != null) lock (output) _ = output.AppendLine(e.Data); };
            ClassicAssert.IsTrue(server.Start());
            server.BeginOutputReadLine();
            server.BeginErrorReadLine();
            serverOutput = output;

            // Ready when it answers
            var deadline = Environment.TickCount64 + 60_000;
            while (true)
            {
                if (server.HasExited)
                    Assert.Fail($"GarnetServer exited with code {server.ExitCode}:\n{ServerOutput()}");
                try
                {
                    using var probe = new TcpClient();
                    probe.Connect(IPAddress.Loopback, Port);
                    break;
                }
                catch (SocketException)
                {
                    if (Environment.TickCount64 > deadline)
                        Assert.Fail($"GarnetServer did not start listening:\n{ServerOutput()}");
                    Thread.Sleep(20);
                }
            }
        }

        StringBuilder serverOutput;

        string ServerOutput()
        {
            if (serverOutput == null)
                return string.Empty;
            lock (serverOutput)
                return serverOutput.ToString();
        }

        void StopServer()
        {
            var process = server;
            server = null;
            if (process == null)
                return;
            try
            {
                if (!process.HasExited)
                {
                    process.Kill();
                    _ = process.WaitForExit(30_000);
                }
            }
            catch (InvalidOperationException)
            {
                // already gone
            }
            finally
            {
                process.Dispose();
            }
        }

        /// <summary>Make the append-only file durable, end the server process, and start a new one that recovers.</summary>
        void Restart(string[] modules)
        {
            using (var redis = Connect())
                _ = redis.GetDatabase(0).Execute("COMMITAOF");
            StopServer();
            StartServer(modules, recover: true);
        }

        static ConnectionMultiplexer Connect() => ConnectionMultiplexer.Connect(TestUtils.GetConfig(allowAdmin: true));

        /// <summary>A numeric field of an INFO section.</summary>
        static long InfoValue(IDatabase db, string section, string field)
        {
            foreach (var line in db.Execute("INFO", section).ToString().Split('\n'))
            {
                var separator = line.IndexOf(':');
                if (separator > 0 && line[..separator] == field)
                    return long.Parse(line[(separator + 1)..].Trim());
            }

            Assert.Fail($"INFO {section} has no field {field}");
            return 0;
        }

        static void WaitFor(Func<bool> condition, string what, int timeoutMs = 60_000)
        {
            var deadline = Environment.TickCount64 + timeoutMs;
            while (!condition())
            {
                if (Environment.TickCount64 > deadline)
                    Assert.Fail($"Timed out waiting for {what}");
                Thread.Sleep(10);
            }
        }

        static string[] Strings(RedisResult result) => ((RedisResult[])result).Select(r => r.IsNull ? null : r.ToString()).ToArray();

        /// <summary>The keys an FT.SEARCH ... NOCONTENT reply names, sorted.</summary>
        static string[] SearchKeys(IDatabase db, string index, string query, params object[] more)
        {
            var args = new List<object> { index, query };
            args.AddRange(more);
            args.Add("NOCONTENT");
            var reply = (RedisResult[])db.Execute("FT.SEARCH", args);
            return reply.Skip(1).Select(r => r.ToString()).OrderBy(k => k, StringComparer.Ordinal).ToArray();
        }

        static byte[] Vector(params float[] values)
        {
            var bytes = new byte[values.Length * sizeof(float)];
            Buffer.BlockCopy(values, 0, bytes, 0, bytes.Length);
            return bytes;
        }

        [Test]
        public void ValkeyBloom()
        {
            var modules = new[] { Bloom };

            // A fixed seed makes the filters, and so every reply below, the same in every run
            StartServer(modules, moduleConfig: ["bf.bloom-use-random-seed=no"]);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                var list = (RedisResult[])db.Execute("MODULE", "LIST");
                ClassicAssert.AreEqual(1, list.Length);
                ClassicAssert.AreEqual("bf", ((RedisResult[])list[0])[1].ToString());

                // Commands
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.ADD", "f1", "a"));
                ClassicAssert.AreEqual(0, (int)db.Execute("BF.ADD", "f1", "a"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.EXISTS", "f1", "a"));
                ClassicAssert.AreEqual(0, (int)db.Execute("BF.EXISTS", "f1", "nope"));
                CollectionAssert.AreEqual(new[] { 1, 1, 0 }, ((RedisResult[])db.Execute("BF.MADD", "f1", "b", "c", "a")).Select(r => (int)r));
                CollectionAssert.AreEqual(new[] { 1, 1, 0 }, ((RedisResult[])db.Execute("BF.MEXISTS", "f1", "a", "b", "x")).Select(r => (int)r));
                ClassicAssert.AreEqual(3, (int)db.Execute("BF.CARD", "f1"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("BF.RESERVE", "f2", "0.001", "1000"));
                StringAssert.Contains("exists", Assert.Throws<RedisServerException>(() => db.Execute("BF.RESERVE", "f2", "0.001", "1000")).Message);
                CollectionAssert.AreEqual(new[] { 1, 1 }, ((RedisResult[])db.Execute("BF.INSERT", "f3", "CAPACITY", "500", "ERROR", "0.01", "ITEMS", "x", "y")).Select(r => (int)r));
                var info = Strings(db.Execute("BF.INFO", "f3"));
                ClassicAssert.AreEqual("500", info[Array.IndexOf(info, "Capacity") + 1]);
                ClassicAssert.AreEqual(1000, (int)db.Execute("BF.INFO", "f2", "CAPACITY"));

                // The values are keys like any other
                ClassicAssert.AreEqual("bloomfltr", (string)db.Execute("TYPE", "f1"));
                ClassicAssert.IsTrue(db.KeyExists("f1"));
                ClassicAssert.IsTrue(db.KeyDelete("f2"));
                ClassicAssert.IsTrue(db.KeyRename("f3", "f4"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.EXISTS", "f4", "x"));
                ClassicAssert.IsTrue(db.KeyExpire("f4", TimeSpan.FromHours(1)));
                ClassicAssert.Greater(db.KeyTimeToLive("f4").Value.TotalSeconds, 0);
                _ = db.StringSet("str", "v");
                StringAssert.Contains("WRONGTYPE", Assert.Throws<RedisServerException>(() => db.Execute("BF.ADD", "str", "a")).Message);

                // Inside a transaction
                var txn = db.CreateTransaction();
                var added = txn.ExecuteAsync("BF.ADD", "f1", "in-txn");
                var exists = txn.ExecuteAsync("BF.EXISTS", "f1", "in-txn");
                ClassicAssert.IsTrue(txn.Execute());
                ClassicAssert.AreEqual(1, (int)added.Result);
                ClassicAssert.AreEqual(1, (int)exists.Result);

                // Configuration parameters and INFO
                var configs = Strings(db.Execute("CONFIG", "GET", "bf.*"));
                CollectionAssert.Contains(configs, "bf.bloom-capacity");
                ClassicAssert.AreEqual("OK", (string)db.Execute("CONFIG", "SET", "bf.bloom-capacity", "250"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.ADD", "f5", "a"));
                ClassicAssert.AreEqual(250, (int)db.Execute("BF.INFO", "f5", "CAPACITY"));
                StringAssert.Contains("bf_bloom_num_objects", db.Execute("INFO", "bf").ToString());

                // A large filter, many items, concurrent clients
                ClassicAssert.AreEqual("OK", (string)db.Execute("BF.RESERVE", "big", "0.01", "200000"));
                var tasks = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
                {
                    for (var i = 0; i < 500; i++)
                        _ = db.Execute("BF.ADD", "big", $"item-{t}-{i}");
                })).ToArray();
                Task.WaitAll(tasks);
                ClassicAssert.AreEqual(4000, (int)db.Execute("BF.CARD", "big"));
                _ = db.Execute("SAVE");

                // After the checkpoint: replayed from the append-only file
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.ADD", "f1", "after-save"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.ADD", "late", "only-in-aof"));
            }

            Restart(modules);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                CollectionAssert.AreEqual(new[] { 1, 1, 1, 1, 1, 0 },
                    ((RedisResult[])db.Execute("BF.MEXISTS", "f1", "a", "b", "c", "in-txn", "after-save", "nope")).Select(r => (int)r));
                ClassicAssert.AreEqual(5, (int)db.Execute("BF.CARD", "f1"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.EXISTS", "late", "only-in-aof"));
                ClassicAssert.AreEqual(1, (int)db.Execute("BF.EXISTS", "f4", "x"));
                ClassicAssert.AreEqual(250, (int)db.Execute("BF.INFO", "f5", "CAPACITY"));
                ClassicAssert.AreEqual(4000, (int)db.Execute("BF.CARD", "big"));
                for (var t = 0; t < 8; t++)
                    ClassicAssert.AreEqual(1, (int)db.Execute("BF.EXISTS", "big", $"item-{t}-499"));
                ClassicAssert.IsFalse(db.KeyExists("f2"));
            }
        }

        [Test]
        public void ValkeyJson()
        {
            var modules = new[] { Json };
            StartServer(modules);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc", ".", "{\"a\":1,\"b\":[1,2,3],\"c\":{\"d\":\"hi\"}}"));
                ClassicAssert.AreEqual("{\"a\":1,\"b\":[1,2,3],\"c\":{\"d\":\"hi\"}}", (string)db.Execute("JSON.GET", "doc"));
                ClassicAssert.AreEqual("[1,2,3]", (string)db.Execute("JSON.GET", "doc", "$.b[*]"));
                ClassicAssert.AreEqual("[6]", (string)db.Execute("JSON.NUMINCRBY", "doc", "$.a", "5"));
                ClassicAssert.AreEqual(5, (int)((RedisResult[])db.Execute("JSON.ARRAPPEND", "doc", "$.b", "4", "5"))[0]);
                ClassicAssert.AreEqual("object", ((RedisResult[])db.Execute("JSON.TYPE", "doc", "$.c"))[0].ToString());
                CollectionAssert.AreEquivalent(new[] { "a", "b", "c" }, Strings(((RedisResult[])db.Execute("JSON.OBJKEYS", "doc", "$"))[0]));
                ClassicAssert.AreEqual(2, (int)((RedisResult[])db.Execute("JSON.STRLEN", "doc", "$.c.d"))[0]);
                ClassicAssert.AreEqual(1, (int)db.Execute("JSON.DEL", "doc", "$.c"));
                ClassicAssert.AreEqual("{\"a\":6,\"b\":[1,2,3,4,5]}", (string)db.Execute("JSON.GET", "doc"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc2", ".", "{\"a\":100}"));
                CollectionAssert.AreEqual(new[] { "[6]", "[100]", null }, Strings(db.Execute("JSON.MGET", "doc", "doc2", "nodoc", "$.a")));
                ClassicAssert.IsTrue(db.Execute("JSON.GET", "nodoc").IsNull);
                _ = Assert.Throws<RedisServerException>(() => db.Execute("JSON.SET", "bad", ".", "{not json"));

                // Keys like any other
                ClassicAssert.AreEqual("ReJSON-RL", (string)db.Execute("TYPE", "doc"));
                ClassicAssert.IsTrue(db.KeyRename("doc2", "doc3"));
                ClassicAssert.AreEqual("[100]", (string)db.Execute("JSON.GET", "doc3", "$.a"));
                _ = db.StringSet("str", "v");
                StringAssert.Contains("WRONGTYPE", Assert.Throws<RedisServerException>(() => db.Execute("JSON.GET", "str")).Message);

                // Commands that scan the keyspace
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "deep", ".", "{\"x\":{\"y\":{\"z\":[1,{\"w\":2}]}}}"));
                var deepest = (RedisResult[])db.Execute("JSON.DEBUG", "MAX-DEPTH-KEY");
                ClassicAssert.AreEqual("deep", deepest[1].ToString());

                // Configuration and INFO
                CollectionAssert.Contains(Strings(db.Execute("CONFIG", "GET", "json.*")), "json.max-path-limit");
                StringAssert.Contains("json_num_documents:3", db.Execute("INFO", "json").ToString());

                // In a transaction, with a built-in command
                var txn = db.CreateTransaction();
                _ = txn.ExecuteAsync("JSON.SET", "t", ".", "{\"n\":1}");
                var incremented = txn.ExecuteAsync("JSON.NUMINCRBY", "t", "$.n", "41");
                _ = txn.StringSetAsync("plain", "v");
                ClassicAssert.IsTrue(txn.Execute());
                ClassicAssert.AreEqual("[42]", (string)incremented.Result);

                // Many documents and concurrent updates of one
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "counter", ".", "{\"n\":0}"));
                var tasks = Enumerable.Range(0, 8).Select(t => Task.Run(() =>
                {
                    for (var i = 0; i < 250; i++)
                    {
                        _ = db.Execute("JSON.NUMINCRBY", "counter", "$.n", "1");
                        _ = db.Execute("JSON.SET", $"many:{t}:{i}", ".", $"{{\"t\":{t},\"i\":{i}}}");
                    }
                })).ToArray();
                Task.WaitAll(tasks);
                ClassicAssert.AreEqual("[2000]", (string)db.Execute("JSON.GET", "counter", "$.n"));

                _ = db.Execute("SAVE");
                ClassicAssert.AreEqual("[7]", (string)db.Execute("JSON.NUMINCRBY", "doc", "$.a", "1"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "late", ".", "[1,2]"));
            }

            Restart(modules);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                ClassicAssert.AreEqual("{\"a\":7,\"b\":[1,2,3,4,5]}", (string)db.Execute("JSON.GET", "doc"));
                ClassicAssert.AreEqual("[1,2]", (string)db.Execute("JSON.GET", "late"));
                ClassicAssert.AreEqual("[42]", (string)db.Execute("JSON.GET", "t", "$.n"));
                ClassicAssert.AreEqual("[2000]", (string)db.Execute("JSON.GET", "counter", "$.n"));
                ClassicAssert.AreEqual("{\"t\":7,\"i\":249}", (string)db.Execute("JSON.GET", "many:7:249"));
                ClassicAssert.AreEqual("[100]", (string)db.Execute("JSON.GET", "doc3", "$.a"));
                ClassicAssert.AreEqual("v", (string)db.StringGet("plain"));
            }
        }

        [Test]
        public void ValkeySearch()
        {
            var modules = new[] { Search };
            StartServer(modules);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                // Keys that exist before the index does are found by its initial scan
                for (var i = 1; i <= 6; i++)
                    db.HashSet($"item:{i}", [new HashEntry("color", i % 2 == 0 ? "red" : "blue"), new HashEntry("qty", i * 10)]);
                _ = db.StringSet("item:string", "not a hash");
                db.HashSet("other:1", [new HashEntry("color", "red")]);

                ClassicAssert.AreEqual("OK", (string)db.Execute("FT.CREATE", "items", "ON", "HASH", "PREFIX", "1", "item:", "SCHEMA", "color", "TAG", "qty", "NUMERIC"));
                CollectionAssert.Contains(Strings(db.Execute("FT._LIST")), "items");
                WaitFor(() => SearchKeys(db, "items", "@color:{red}").Length == 3, "the initial scan to index the existing keys");
                CollectionAssert.AreEqual(new[] { "item:2", "item:4", "item:6" }, SearchKeys(db, "items", "@color:{red}"));
                CollectionAssert.AreEqual(new[] { "item:2", "item:3", "item:4" }, SearchKeys(db, "items", "@qty:[20 40]"));
                CollectionAssert.AreEqual(new[] { "item:4" }, SearchKeys(db, "items", "@color:{red} @qty:[35 45]"));

                // Changes reach the index through keyspace notifications: a new key, an update, a delete, an expiry set
                db.HashSet("item:7", [new HashEntry("color", "red"), new HashEntry("qty", 70)]);
                _ = db.HashSet("item:1", "color", "red");
                _ = db.KeyDelete("item:2");
                WaitFor(() => SearchKeys(db, "items", "@color:{red}").SequenceEqual(["item:1", "item:4", "item:6", "item:7"]), "the index to follow the changes");

                // The content of the documents
                var withContent = (RedisResult[])db.Execute("FT.SEARCH", "items", "@qty:[70 70]");
                ClassicAssert.AreEqual(1, (int)withContent[0]);
                ClassicAssert.AreEqual("item:7", withContent[1].ToString());
                CollectionAssert.AreEquivalent(new[] { "color", "red", "qty", "70" }, Strings(withContent[2]));

                // Vectors
                ClassicAssert.AreEqual("OK", (string)db.Execute("FT.CREATE", "vectors", "ON", "HASH", "PREFIX", "1", "vec:", "SCHEMA",
                    "v", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2", "tag", "TAG"));
                var points = new (float X, float Y)[] { (0, 0), (1, 1), (5, 5), (10, 10) };
                for (var i = 0; i < points.Length; i++)
                    db.HashSet($"vec:{i}", [new HashEntry("v", Vector(points[i].X, points[i].Y)), new HashEntry("tag", i % 2 == 0 ? "even" : "odd")]);
                WaitFor(() => SearchKeys(db, "vectors", "*=>[KNN 4 @v $q]", "PARAMS", "2", "q", Vector(0, 0)).Length == 4, "the vectors to be indexed");
                CollectionAssert.AreEqual(new[] { "vec:0", "vec:1" }, SearchKeys(db, "vectors", "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", Vector(0.6f, 0.6f)));
                CollectionAssert.AreEqual(new[] { "vec:2" }, SearchKeys(db, "vectors", "@tag:{even}=>[KNN 1 @v $q]", "PARAMS", "2", "q", Vector(9, 9)));

                // valkey-search offers each vector it indexed back to the hash that holds it (once for the change and
                // possibly once more for the index's initial scan). That is not a change of the hash: it must not come
                // back as a keyspace event and be indexed, and offered, again without end.
                ClassicAssert.LessOrEqual(InfoValue(db, "search", "search_vector_registry_shared_externally_cnt"), 2 * points.Length);

                // Index information and many concurrent queries (each blocks its client while worker threads run it)
                var ftInfo = Strings(db.Execute("FT.INFO", "items"));
                ClassicAssert.AreEqual("items", ftInfo[Array.IndexOf(ftInfo, "index_name") + 1]);
                var queries = Enumerable.Range(0, 64).Select(_ => db.ExecuteAsync("FT.SEARCH", "items", "@color:{red}", "NOCONTENT")).ToArray();
                Task.WaitAll(queries);
                foreach (var query in queries)
                    ClassicAssert.AreEqual(4, (int)((RedisResult[])query.Result)[0]);

                // Dropping an index
                ClassicAssert.AreEqual("OK", (string)db.Execute("FT.CREATE", "temporary", "ON", "HASH", "PREFIX", "1", "tmp:", "SCHEMA", "f", "TAG"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("FT.DROPINDEX", "temporary"));
                CollectionAssert.DoesNotContain(Strings(db.Execute("FT._LIST")), "temporary");
                StringAssert.Contains("not found", Assert.Throws<RedisServerException>(() => db.Execute("FT.SEARCH", "temporary", "@f:{x}")).Message);

                StringAssert.Contains("search_", db.Execute("INFO", "search").ToString());
                ClassicAssert.LessOrEqual(InfoValue(db, "search", "search_vector_registry_shared_externally_cnt"), 2 * points.Length, "no vector changed since");

                _ = db.Execute("SAVE");

                // After the checkpoint
                db.HashSet("item:8", [new HashEntry("color", "red"), new HashEntry("qty", 80)]);
                _ = db.KeyDelete("item:4");
            }

            Restart(modules);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                // The index definitions come back with the checkpoint; their contents are rebuilt from the keys that
                // were recovered and the changes that were replayed
                CollectionAssert.AreEquivalent(new[] { "items", "vectors" }, Strings(db.Execute("FT._LIST")));
                WaitFor(() => SearchKeys(db, "items", "@color:{red}").SequenceEqual(["item:1", "item:6", "item:7", "item:8"]), "the index to be rebuilt after restart");
                WaitFor(() => SearchKeys(db, "vectors", "*=>[KNN 4 @v $q]", "PARAMS", "2", "q", Vector(0, 0)).Length == 4, "the vector index to be rebuilt after restart");
                CollectionAssert.AreEqual(new[] { "vec:0", "vec:1" }, SearchKeys(db, "vectors", "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", Vector(0.6f, 0.6f)));

                // And keep following changes
                db.HashSet("item:9", [new HashEntry("color", "red"), new HashEntry("qty", 90)]);
                WaitFor(() => SearchKeys(db, "items", "@qty:[85 95]").SequenceEqual(["item:9"]), "the index to follow a change after restart");

                // FLUSHDB empties the keyspace and, through the flush event, tells valkey-search, which (outside its
                // coordinated mode) drops the indexes of the flushed database
                _ = db.Execute("FLUSHDB");
                WaitFor(() => Strings(db.Execute("FT._LIST")).Length == 0, "the indexes to be dropped by the flush");
                StringAssert.Contains("not found", Assert.Throws<RedisServerException>(() => db.Execute("FT.SEARCH", "items", "@color:{red}")).Message);
                CollectionAssert.IsEmpty(Strings(db.Execute("KEYS", "*")));
                ClassicAssert.AreEqual(0, (long)db.Execute("DBSIZE"));
            }
        }

        [Test]
        public void ValkeySearchOverValkeyJson()
        {
            // valkey-search finds valkey-json through the API it shares, and hears about JSON changes through the
            // keyspace events valkey-json publishes
            var modules = new[] { Json, Search };
            StartServer(modules);
            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);

                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc:0", ".", "{\"kind\":\"a\",\"n\":1}"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("FT.CREATE", "docs", "ON", "JSON", "PREFIX", "1", "doc:", "SCHEMA", "$.kind", "AS", "kind", "TAG", "$.n", "AS", "n", "NUMERIC"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc:1", ".", "{\"kind\":\"a\",\"n\":5}"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc:2", ".", "{\"kind\":\"b\",\"n\":7}"));
                WaitFor(() => SearchKeys(db, "docs", "@kind:{a}").SequenceEqual(["doc:0", "doc:1"]), "the JSON documents to be indexed");
                CollectionAssert.AreEqual(new[] { "doc:1", "doc:2" }, SearchKeys(db, "docs", "@n:[5 7]"));

                // A change inside a document, and a delete
                ClassicAssert.AreEqual("[\"b\"]", (string)db.Execute("JSON.GET", "doc:2", "$.kind"));
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc:2", "$.kind", "\"a\""));
                ClassicAssert.AreEqual(1, (int)db.Execute("JSON.DEL", "doc:0"));
                WaitFor(() => SearchKeys(db, "docs", "@kind:{a}").SequenceEqual(["doc:1", "doc:2"]), "the index to follow the JSON changes");

                _ = db.Execute("SAVE");
                ClassicAssert.AreEqual("OK", (string)db.Execute("JSON.SET", "doc:3", ".", "{\"kind\":\"a\",\"n\":9}"));
            }

            Restart(modules);

            using (var redis = Connect())
            {
                var db = redis.GetDatabase(0);
                WaitFor(() => SearchKeys(db, "docs", "@kind:{a}").SequenceEqual(["doc:1", "doc:2", "doc:3"]), "the JSON index to be rebuilt after restart");
                ClassicAssert.AreEqual("{\"kind\":\"a\",\"n\":9}", (string)db.Execute("JSON.GET", "doc:3"));
            }
        }

        [Test]
        public void AllThreeModulesTogether()
        {
            StartServer([Bloom, Json, Search], moduleConfig: ["bf.bloom-use-random-seed=no"]);
            using var redis = Connect();
            var db = redis.GetDatabase(0);

            CollectionAssert.AreEquivalent(new[] { "bf", "json", "search" }, ((RedisResult[])db.Execute("MODULE", "LIST")).Select(m => ((RedisResult[])m)[1].ToString()));

            // Each module runs on a thread of its own: clients of all three work at once
            ClassicAssert.AreEqual("OK", (string)db.Execute("FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "h:", "SCHEMA", "t", "TAG"));
            ClassicAssert.AreEqual("OK", (string)db.Execute("BF.RESERVE", "filter", "0.000001", "100000"));
            var tasks = Enumerable.Range(0, 6).Select(t => Task.Run(() =>
            {
                for (var i = 0; i < 200; i++)
                {
                    switch (t % 3)
                    {
                        case 0:
                            _ = db.Execute("BF.ADD", "filter", $"{t}:{i}");
                            break;
                        case 1:
                            _ = db.Execute("JSON.SET", $"j:{t}:{i}", ".", $"{{\"i\":{i}}}");
                            break;
                        default:
                            db.HashSet($"h:{t}:{i}", [new HashEntry("t", "x")]);
                            _ = db.Execute("FT.SEARCH", "idx", "@t:{x}", "LIMIT", "0", "1", "NOCONTENT");
                            break;
                    }
                }
            })).ToArray();
            Task.WaitAll(tasks);

            ClassicAssert.AreEqual(400, (int)db.Execute("BF.CARD", "filter"));
            ClassicAssert.AreEqual("{\"i\":199}", (string)db.Execute("JSON.GET", "j:4:199"));
            WaitFor(() => (int)((RedisResult[])db.Execute("FT.SEARCH", "idx", "@t:{x}", "LIMIT", "0", "0"))[0] == 400, "every hash to be indexed");

            var info = db.Execute("INFO", "MODULES").ToString();
            StringAssert.Contains("module:name=bf", info);
            StringAssert.Contains("module:name=json", info);
            StringAssert.Contains("module:name=search", info);
        }
    }
}