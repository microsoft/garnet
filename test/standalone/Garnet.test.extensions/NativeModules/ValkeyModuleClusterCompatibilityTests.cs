// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Interfaces;
using NUnit.Framework.Legacy;

namespace Garnet.test.NativeModules
{
    /// <summary>
    /// Runs valkey-bloom, valkey-json and valkey-search on the nodes of a Garnet cluster: replication to a replica
    /// (attached before the data, after it, after a checkpoint; with disk-based and diskless full sync), a replica
    /// that is killed and comes back, failover, slot migration, and valkey-search's coordinator, which searches
    /// across the shards of the cluster. See <see cref="ValkeyModuleCompatibilityTests"/> for how the modules are
    /// found; these tests need all three and are ignored otherwise.
    /// </summary>
    /// <remarks>
    /// Every node is a process of its own (<see cref="GarnetServerProcess"/>), and each test talks to each node over
    /// a connection of its own (<see cref="RespConnection"/>) rather than through a cluster client.
    /// </remarks>
    [TestFixture]
    [NonParallelizable]
    public class ValkeyModuleClusterCompatibilityTests : TestBase
    {
        /// <summary>valkey-search's coordinator listens on the port of its node plus this.</summary>
        const int CoordinatorPortOffset = 20294;

        const int MaxNodes = 4;

        static int firstNodePort;

        readonly List<GarnetServerProcess> nodes = [];
        readonly List<RespConnection> connections = [];
        string root;
        bool coordinator;
        bool diskless;

        [SetUp]
        public void Setup()
        {
            root = TestUtils.MethodTestDir;
            TestUtils.DeleteDirectory(root, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            // What the servers said is the only trace of a failure inside them
            if (TestContext.CurrentContext.Result.Outcome.Status == TestStatus.Failed)
            {
                for (var i = 0; i < nodes.Count; i++)
                    TestContext.Out.WriteLine($"GarnetServer {i} (port {nodes[i].Port}) output:\n{nodes[i].Output}");
            }

            foreach (var connection in connections)
                connection.Dispose();
            connections.Clear();
            foreach (var node in nodes)
                node.Dispose();
            nodes.Clear();
            TestUtils.DeleteDirectory(root);
            TestUtils.OnTearDown();
        }

        #region Nodes

        /// <summary>
        /// The first of <see cref="MaxNodes"/> consecutive ports for the nodes. A node's coordinator port is fixed by
        /// its own port, and both have to be free. The coordinator ports are taken from the range this test host
        /// leases for itself (which stays clear of the ports the system hands to outgoing connections), and the
        /// nodes use the ports that far below them.
        /// </summary>
        static int FirstNodePort()
        {
            if (firstNodePort != 0)
                return firstNodePort;

            for (var attempt = 0; attempt < 64; attempt++)
            {
                var coordinatorPort = TestPortAllocator.Reserve(MaxNodes, $"Garnet.test.extensions.valkey-cluster.{attempt}");
                var nodePort = coordinatorPort - CoordinatorPortOffset;
                if (nodePort < 1024)
                    continue;
                if (Enumerable.Range(nodePort, MaxNodes).All(TestUtils.IsPortFree))
                    return firstNodePort = nodePort;
            }

            Assert.Fail("No run of free ports for the nodes of the cluster and their coordinators");
            return 0;
        }

        int Port(int node) => FirstNodePort() + node;

        string NodeDirectory(int node) => Path.Combine(root, $"node{node}");

        GarnetServerProcess StartNode(int node, bool recover = false)
        {
            var arguments = new List<string>
            {
                "--cluster", "--lua",
                "--loadmodule", ValkeyModules.Bloom,
                "--loadmodule", ValkeyModules.Json,
                "--loadmodule", coordinator ? $"{ValkeyModules.Search} --use-coordinator" : ValkeyModules.Search,
                // A fixed seed makes the filters the same on every node and in every run
                "--module-config", "bf.bloom-use-random-seed=no",
            };
            if (diskless)
                arguments.Add("--repl-diskless-sync");
            if (recover)
                arguments.Add("--recover");
            return GarnetServerProcess.Start(Port(node), NodeDirectory(node), arguments);
        }

        /// <summary>Start <paramref name="count"/> nodes and return a connection to each.</summary>
        RespConnection[] StartNodes(int count, bool coordinator = false, bool diskless = false)
        {
            this.coordinator = coordinator;
            this.diskless = diskless;
            for (var node = 0; node < count; node++)
                nodes.Add(StartNode(node));
            return Enumerable.Range(0, count).Select(Connect).ToArray();
        }

        RespConnection Connect(int node)
        {
            var connection = new RespConnection(Port(node));
            connections.Add(connection);
            return connection;
        }

        /// <summary>End a node's process at once and start a new one in its place, which recovers.</summary>
        RespConnection RestartNode(int node)
        {
            nodes[node].Kill();
            foreach (var connection in connections.Where(connection => connection.Port == Port(node)))
                connection.Dispose();
            _ = connections.RemoveAll(connection => connection.Port == Port(node));

            nodes[node] = StartNode(node, recover: true);
            return Connect(node);
        }

        /// <summary>Introduce the nodes to each other; <paramref name="slots"/> gives the slot range of each primary.</summary>
        static void FormCluster(RespConnection[] all, params (int Node, int First, int Last)[] slots)
        {
            foreach (var (node, first, last) in slots)
                ClassicAssert.AreEqual("OK", all[node].Execute("CLUSTER", "ADDSLOTSRANGE", first, last));
            for (var node = 0; node < all.Length; node++)
                ClassicAssert.AreEqual("OK", all[node].Execute("CLUSTER", "SET-CONFIG-EPOCH", node + 1));
            for (var node = 1; node < all.Length; node++)
                ClassicAssert.AreEqual("OK", all[0].Execute("CLUSTER", "MEET", "127.0.0.1", all[node].Port));
            WaitFor(() => all.All(node => ClusterNodes(node).Length == all.Length), "the nodes to know each other");
        }

        static string[] ClusterNodes(RespConnection node)
            => ((string)node.Execute("CLUSTER", "NODES")).Split('\n', StringSplitOptions.RemoveEmptyEntries);

        /// <summary>The line of CLUSTER NODES that describes the node itself (it lists the slots the node owns).</summary>
        static string Myself(RespConnection node) => ClusterNodes(node).Single(line => line.Contains("myself"));

        static string Info(RespConnection node, string section, string field)
        {
            foreach (var line in ((string)node.Execute("INFO", section)).Split("\r\n"))
            {
                var separator = line.IndexOf(':');
                if (separator > 0 && line[..separator] == field)
                    return line[(separator + 1)..];
            }
            return null;
        }

        static bool IsLinkUp(RespConnection replica)
            => Info(replica, "REPLICATION", "master_link_status") == "up" && Info(replica, "REPLICATION", "master_sync_in_progress") == "False";

        /// <summary>Make <paramref name="replica"/> a replica of <paramref name="primary"/> and wait until it has synchronized.</summary>
        static void Attach(RespConnection replica, RespConnection primary)
        {
            var primaryId = (string)primary.Execute("CLUSTER", "MYID");
            WaitFor(() => ClusterNodes(replica).Any(line => line.StartsWith(primaryId, StringComparison.Ordinal)), "the replica to know its primary");
            ClassicAssert.AreEqual("OK", replica.Execute("CLUSTER", "REPLICATE", primaryId));
            WaitFor(() => IsLinkUp(replica), "the replica to synchronize");
            ClassicAssert.AreEqual("OK", replica.Execute("READONLY"));
        }

        #endregion

        #region Helpers

        static void WaitFor(Func<bool> condition, string what, int timeoutMs = 90_000)
        {
            var deadline = Environment.TickCount64 + timeoutMs;
            while (true)
            {
                try
                {
                    if (condition())
                        return;
                }
                catch (RespErrorException) when (Environment.TickCount64 <= deadline)
                {
                    // a node that is changing role, or a slot that is changing hands, answers with an error for a while
                }

                if (Environment.TickCount64 > deadline)
                    Assert.Fail($"Timed out waiting for {what}");
                Thread.Sleep(20);
            }
        }

        static string[] Strings(object reply) => ((object[])reply).Select(item => item?.ToString()).ToArray();

        /// <summary>
        /// Run a command that names a key on the node that serves the key: on <paramref name="first"/>, or on the
        /// node a MOVED reply names.
        /// </summary>
        object Route(RespConnection first, params object[] command)
        {
            var reply = first.TryExecute(out var error, command);
            if (error == null)
                return reply;
            if (!error.StartsWith("MOVED ", StringComparison.Ordinal))
                throw new RespErrorException(error);

            var port = int.Parse(error[(error.LastIndexOf(':') + 1)..], CultureInfo.InvariantCulture);
            return connections.First(connection => connection.Port == port).Execute(command);
        }

        /// <summary>The keys an FT.SEARCH ... NOCONTENT reply names, sorted.</summary>
        static string[] SearchKeys(RespConnection node, string index, string query, params object[] more)
        {
            var command = new List<object> { "FT.SEARCH", index, query };
            command.AddRange(more);
            command.Add("NOCONTENT");
            return ((object[])node.Execute([.. command])).Skip(1).Select(key => key.ToString()).OrderBy(key => key, StringComparer.Ordinal).ToArray();
        }

        /// <summary>How many documents a query matches (FT.SEARCH ... LIMIT 0 0), or -1 if the node answered with an error.</summary>
        static long Count(RespConnection node, string index, string query, params object[] more)
        {
            var command = new List<object> { "FT.SEARCH", index, query };
            command.AddRange(more);
            command.AddRange(["LIMIT", 0, 0]);
            var reply = node.TryExecute(out var error, [.. command]);
            return error == null ? (long)((object[])reply)[0] : -1;
        }

        static string[] Indexes(RespConnection node)
        {
            var reply = node.TryExecute(out var error, "FT._LIST");
            return error == null ? [.. Strings(reply).OrderBy(name => name, StringComparer.Ordinal)] : null;
        }

        static byte[] Vector(params float[] values)
        {
            var bytes = new byte[values.Length * sizeof(float)];
            Buffer.BlockCopy(values, 0, bytes, 0, bytes.Length);
            return bytes;
        }

        /// <summary>A reply as text, for comparing what two nodes answer.</summary>
        static string Describe(object reply) => reply switch
        {
            null => "(nil)",
            object[] items => "[" + string.Join(",", items.Select(Describe)) + "]",
            RespErrorException error => "error:" + error.Message,
            _ => reply.ToString(),
        };

        /// <summary>Something a client reads from a node, as text: what two nodes answer can be compared.</summary>
        sealed record Read(string Name, Func<RespConnection, string> Ask);

        /// <summary>A command, and its reply as it comes.</summary>
        static Read Command(params object[] command)
            => new(string.Join(" ", command.Select(argument => argument is byte[]? "<bytes>" : argument.ToString())), node => Answer(node, command));

        /// <summary>The keys a query finds, in order of name: two nodes may list the same keys in different orders.</summary>
        static Read Found(string index, string query, params object[] more)
            => new($"FT.SEARCH {index} {query}", node =>
            {
                try
                {
                    return string.Join(",", SearchKeys(node, index, query, more));
                }
                catch (RespErrorException error)
                {
                    return "error:" + error.Message;
                }
            });

        /// <summary>What a node answers to a command: its reply as text, or the error it gives.</summary>
        static string Answer(RespConnection node, params object[] command)
        {
            var reply = node.TryExecute(out var error, command);
            return error == null ? Describe(reply) : "error:" + error;
        }

        /// <summary>Wait until the replica answers every one of the reads exactly as the primary does.</summary>
        static void WaitForSameAnswers(RespConnection primary, RespConnection replica, IEnumerable<Read> reads, string what)
        {
            foreach (var read in reads)
            {
                var deadline = Environment.TickCount64 + 90_000;
                while (true)
                {
                    var expected = read.Ask(primary);
                    var actual = read.Ask(replica);
                    if (expected == actual && !expected.StartsWith("error:", StringComparison.Ordinal))
                        break;
                    if (Environment.TickCount64 > deadline)
                        Assert.Fail($"{what}: '{read.Name}' answers '{expected}' on the primary and '{actual}' on the replica");
                    Thread.Sleep(20);
                }
            }
        }

        /// <summary>
        /// FT.CREATE, or FT.DROPINDEX. With the coordinator such a command waits for the other nodes to agree, and is
        /// refused while they cannot be reached (just after the cluster formed, say): it is sent again until it is
        /// done.
        /// </summary>
        static void ChangeIndexes(RespConnection node, params object[] command)
        {
            var creating = command[0].ToString() == "FT.CREATE";
            var deadline = Environment.TickCount64 + 90_000;
            while (true)
            {
                var reply = node.TryExecute(out var error, command);
                if (error == null)
                {
                    ClassicAssert.AreEqual("OK", reply);
                    return;
                }

                // An earlier attempt went through, though this node answered that it could not tell
                if (error.Contains(creating ? "already exists" : "not found", StringComparison.OrdinalIgnoreCase))
                    return;
                if (Environment.TickCount64 > deadline)
                    Assert.Fail($"{command[0]} {command[1]}: {error}");
                Thread.Sleep(100);
            }
        }

        static readonly string[] Colors = ["red", "blue"];

        #endregion

        /// <summary>When the replica attaches, relative to the data.</summary>
        public enum AttachPoint
        {
            /// <summary>Before the data: everything arrives on the replication stream.</summary>
            BeforeData,
            /// <summary>After the data: the replica takes a full sync, which carries the modules' values and their state.</summary>
            AfterData,
            /// <summary>After the data and a checkpoint of the primary, and more data after that.</summary>
            AfterCheckpoint,
        }

        /// <summary>
        /// A primary and its replica: the values of the three modules, their indexes and what module commands write
        /// inside transactions and scripts reach the replica, which answers every read as the primary does and keeps
        /// doing so as the data changes.
        /// </summary>
        [Test]
        public void PrimaryAndReplica([Values] AttachPoint attachPoint, [Values] bool disklessSync)
        {
            var all = StartNodes(2, diskless: disklessSync);
            var (primary, replica) = (all[0], all[1]);
            FormCluster(all, (0, 0, 16383));

            if (attachPoint == AttachPoint.BeforeData)
                Attach(replica, primary);

            // valkey-bloom
            ClassicAssert.AreEqual("OK", primary.Execute("BF.RESERVE", "filter", "0.001", "1000"));
            CollectionAssert.AreEqual(new object[] { 1L, 1L, 1L }, (object[])primary.Execute("BF.MADD", "filter", "a", "b", "c"));
            CollectionAssert.AreEqual(new object[] { 1L, 1L }, (object[])primary.Execute("BF.INSERT", "inserted", "CAPACITY", "500", "ERROR", "0.01", "ITEMS", "x", "y"));

            // valkey-json
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc", ".", "{\"a\":1,\"b\":[1,2,3]}"));
            ClassicAssert.AreEqual("[6]", primary.Execute("JSON.NUMINCRBY", "doc", "$.a", 5));
            _ = primary.Execute("JSON.ARRAPPEND", "doc", "$.b", 4);

            // Module commands of both in a transaction and in a script, with built-in commands
            ClassicAssert.AreEqual("OK", primary.Execute("MULTI"));
            _ = primary.Execute("BF.ADD", "{t}filter", "in-txn");
            _ = primary.Execute("JSON.SET", "{t}doc", ".", "{\"n\":1}");
            _ = primary.Execute("JSON.NUMINCRBY", "{t}doc", "$.n", 41);
            _ = primary.Execute("SET", "{t}plain", "v");
            CollectionAssert.AreEqual(new object[] { 1L, "OK", "[42]", "OK" }, (object[])primary.Execute("EXEC"));
            ClassicAssert.AreEqual("[43]", primary.Execute("EVAL",
                "redis.call('BF.ADD', KEYS[1], 'in-script'); return redis.call('JSON.NUMINCRBY', KEYS[2], '$.n', 1)", 2, "{t}filter", "{t}doc"));

            // valkey-search: an index over hashes, one over vectors and one over JSON documents
            ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "items", "ON", "HASH", "PREFIX", 1, "item:", "SCHEMA", "color", "TAG", "qty", "NUMERIC"));
            for (var i = 1; i <= 6; i++)
                _ = primary.Execute("HSET", $"item:{i}", "color", Colors[i % 2], "qty", i * 10);
            _ = primary.Execute("HSET", "item:{m}old", "color", "red", "qty", 1000);
            ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "vectors", "ON", "HASH", "PREFIX", 1, "vec:", "SCHEMA",
                "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "tag", "TAG"));
            var points = new (float X, float Y)[] { (0, 0), (1, 1), (5, 5), (10, 10) };
            for (var i = 0; i < points.Length; i++)
                _ = primary.Execute("HSET", $"vec:{i}", "v", Vector(points[i].X, points[i].Y), "tag", i % 2 == 0 ? "even" : "odd");
            ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "docs", "ON", "JSON", "PREFIX", 1, "doc:", "SCHEMA", "$.kind", "AS", "kind", "TAG", "$.n", "AS", "n", "NUMERIC"));
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:1", ".", "{\"kind\":\"a\",\"n\":5}"));
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:2", ".", "{\"kind\":\"b\",\"n\":7}"));

            if (attachPoint == AttachPoint.AfterCheckpoint)
            {
                ClassicAssert.AreEqual("OK", primary.Execute("SAVE"));

                // After the checkpoint: these reach the replica from the primary's append-only file
                _ = primary.Execute("HSET", "item:8", "color", "red", "qty", 80);
                _ = primary.Execute("BF.ADD", "filter", "after-save");
                ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:3", ".", "{\"kind\":\"a\",\"n\":9}"));
            }

            if (attachPoint != AttachPoint.BeforeData)
                Attach(replica, primary);

            var afterCheckpoint = attachPoint == AttachPoint.AfterCheckpoint;
            WaitFor(() => SearchKeys(primary, "items", "@color:{red}").Length == (afterCheckpoint ? 5 : 4), "the primary to index the hashes");
            WaitFor(() => SearchKeys(primary, "docs", "@kind:{a}").Length == (afterCheckpoint ? 2 : 1), "the primary to index the documents");
            WaitFor(() => SearchKeys(primary, "vectors", "*=>[KNN 4 @v $q]", "PARAMS", 2, "q", Vector(0, 0)).Length == 4, "the primary to index the vectors");

            // Everything a client can read, on the primary and on the replica
            var reads = new List<Read>
            {
                Command("BF.MEXISTS", "filter", "a", "b", "c", "after-save", "nope"),
                Command("BF.INFO", "filter", "CAPACITY"),
                Command("BF.CARD", "filter"),
                Command("BF.MEXISTS", "inserted", "x", "y"),
                Command("BF.MEXISTS", "{t}filter", "in-txn", "in-script"),
                Command("TYPE", "filter"),
                Command("JSON.GET", "doc"),
                Command("JSON.GET", "{t}doc"),
                Command("JSON.GET", "doc:1"),
                Command("JSON.GET", "doc:2", "$.kind"),
                Command("JSON.GET", "doc:3"),
                Command("TYPE", "doc"),
                Command("GET", "{t}plain"),
                Command("DBSIZE"),
                Found("items", "@color:{red}"),
                Found("items", "@qty:[20 40]"),
                Found("items", "@color:{blue} @qty:[25 55]"),
                Command("FT.SEARCH", "items", "@qty:[60 60]", "RETURN", 1, "color"),
                Found("vectors", "*=>[KNN 2 @v $q]", "PARAMS", 2, "q", Vector(0.6f, 0.6f)),
                Found("vectors", "@tag:{even}=>[KNN 1 @v $q]", "PARAMS", 2, "q", Vector(9, 9)),
                Found("docs", "@kind:{a}"),
                Found("docs", "@n:[5 7]"),
            };
            WaitFor(() => Indexes(replica)?.SequenceEqual(["docs", "items", "vectors"]) == true, "the indexes on the replica");
            WaitForSameAnswers(primary, replica, reads, "After the replica attached");

            // What the replica answers is what was written
            ClassicAssert.AreEqual(afterCheckpoint ? "[1,1,1,1,0]" : "[1,1,1,0,0]", Answer(replica, "BF.MEXISTS", "filter", "a", "b", "c", "after-save", "nope"));
            ClassicAssert.AreEqual("1000", Answer(replica, "BF.INFO", "filter", "CAPACITY"));
            ClassicAssert.AreEqual("[1,1]", Answer(replica, "BF.MEXISTS", "{t}filter", "in-txn", "in-script"));
            ClassicAssert.AreEqual("bloomfltr", Answer(replica, "TYPE", "filter"));
            ClassicAssert.AreEqual("{\"a\":6,\"b\":[1,2,3,4]}", Answer(replica, "JSON.GET", "doc"));
            ClassicAssert.AreEqual("{\"n\":43}", Answer(replica, "JSON.GET", "{t}doc"));
            ClassicAssert.AreEqual("v", Answer(replica, "GET", "{t}plain"));
            CollectionAssert.AreEqual(new[] { "item:2", "item:3", "item:4" }, SearchKeys(replica, "items", "@qty:[20 40]"));
            CollectionAssert.AreEqual(new[] { "item:3", "item:5" }, SearchKeys(replica, "items", "@color:{blue} @qty:[25 55]"));
            ClassicAssert.AreEqual("[1,item:6,[color,red]]", Answer(replica, "FT.SEARCH", "items", "@qty:[60 60]", "RETURN", 1, "color"));
            CollectionAssert.AreEqual(new[] { "vec:0", "vec:1" }, SearchKeys(replica, "vectors", "*=>[KNN 2 @v $q]", "PARAMS", 2, "q", Vector(0.6f, 0.6f)));
            CollectionAssert.AreEqual(new[] { "vec:2" }, SearchKeys(replica, "vectors", "@tag:{even}=>[KNN 1 @v $q]", "PARAMS", 2, "q", Vector(9, 9)));
            CollectionAssert.AreEqual(new[] { "doc:1", "doc:2" }, SearchKeys(replica, "docs", "@n:[5 7]"));

            // The replica keeps following: new keys, changed keys, deleted keys, a renamed key, a change inside a document
            _ = primary.Execute("HSET", "item:7", "color", "red", "qty", 70);
            _ = primary.Execute("HSET", "item:1", "color", "red");
            ClassicAssert.AreEqual(1L, primary.Execute("DEL", "item:2"));
            ClassicAssert.AreEqual("OK", primary.Execute("RENAME", "item:{m}old", "item:{m}new"));
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:2", "$.kind", "\"a\""));
            ClassicAssert.AreEqual(1L, primary.Execute("JSON.DEL", "doc:1"));
            ClassicAssert.AreEqual(1L, primary.Execute("BF.ADD", "filter", "late"));
            _ = primary.Execute("HSET", "vec:9", "v", Vector(0.5f, 0.5f), "tag", "odd");
            reads.Add(Command("BF.EXISTS", "filter", "late"));
            reads.Add(Found("items", "@qty:[1000 1000]"));

            var red = afterCheckpoint ? new[] { "item:1", "item:4", "item:6", "item:7", "item:8", "item:{m}new" } : ["item:1", "item:4", "item:6", "item:7", "item:{m}new"];
            WaitFor(() => SearchKeys(primary, "items", "@color:{red}").SequenceEqual(red), "the primary's index to follow the changes");
            WaitFor(() => SearchKeys(primary, "docs", "@kind:{a}").SequenceEqual(afterCheckpoint ? ["doc:2", "doc:3"] : ["doc:2"]), "the primary's JSON index to follow the changes");
            WaitFor(() => SearchKeys(primary, "vectors", "*=>[KNN 2 @v $q]", "PARAMS", 2, "q", Vector(0.6f, 0.6f)).SequenceEqual(["vec:1", "vec:9"]), "the primary's vector index to follow the changes");
            WaitForSameAnswers(primary, replica, reads, "After the changes");
            CollectionAssert.AreEqual(red, SearchKeys(replica, "items", "@color:{red}"));
            CollectionAssert.AreEqual(new[] { "item:{m}new" }, SearchKeys(replica, "items", "@qty:[1000 1000]"));
            ClassicAssert.AreEqual("1", Answer(replica, "BF.EXISTS", "filter", "late"));
            ClassicAssert.AreEqual("(nil)", Answer(replica, "JSON.GET", "doc:1"));

            // A key that expires leaves the primary's index when the primary removes it, and the replica's when that
            // removal reaches the replica
            _ = primary.Execute("HSET", "item:ttl", "color", "green", "qty", 5);
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:ttl", ".", "{\"kind\":\"temporary\",\"n\":0}"));
            WaitFor(() => SearchKeys(replica, "items", "@color:{green}").SequenceEqual(["item:ttl"]) && SearchKeys(replica, "docs", "@kind:{temporary}").SequenceEqual(["doc:ttl"]),
                "the replica to index the keys that will expire");
            ClassicAssert.AreEqual(1L, primary.Execute("PEXPIRE", "item:ttl", 100));
            ClassicAssert.AreEqual(1L, primary.Execute("PEXPIRE", "doc:ttl", 100));
            WaitFor(() => (long)primary.Execute("EXISTS", "item:ttl") == 0 && (long)primary.Execute("EXISTS", "doc:ttl") == 0, "the keys to expire");
            _ = primary.Execute("EXPDELSCAN");
            WaitFor(() => SearchKeys(primary, "items", "@color:{green}").Length == 0 && SearchKeys(primary, "docs", "@kind:{temporary}").Length == 0, "the expired keys to leave the primary's indexes");
            WaitFor(() => SearchKeys(replica, "items", "@color:{green}").Length == 0 && SearchKeys(replica, "docs", "@kind:{temporary}").Length == 0, "the expired keys to leave the replica's indexes");
            WaitForSameAnswers(primary, replica, reads, "After the keys expired");

            // A replica serves reads and refuses writes, of module commands as of any others
            StringAssert.StartsWith("MOVED ", Assert.Throws<RespErrorException>(() => replica.Execute("BF.ADD", "filter", "on-replica")).Message);
            StringAssert.StartsWith("MOVED ", Assert.Throws<RespErrorException>(() => replica.Execute("JSON.SET", "doc", "$.a", 0)).Message);
            _ = Assert.Throws<RespErrorException>(() => replica.Execute("FT.CREATE", "mine", "ON", "HASH", "PREFIX", 1, "mine:", "SCHEMA", "t", "TAG"));
            ClassicAssert.AreEqual(Answer(primary, "BF.CARD", "filter"), Answer(replica, "BF.CARD", "filter"));

            // An index that is dropped, and a flush (outside its coordinated mode valkey-search drops the indexes of
            // a database that is flushed), reach the replica too
            ClassicAssert.AreEqual("OK", primary.Execute("FT.DROPINDEX", "docs"));
            WaitFor(() => Indexes(replica)?.SequenceEqual(["items", "vectors"]) == true, "the dropped index to go from the replica");
            ClassicAssert.AreEqual("OK", primary.Execute("FLUSHALL"));
            WaitFor(() => (long)replica.Execute("DBSIZE") == 0 && Indexes(replica)?.Length == 0, "the flush to reach the replica");
            ClassicAssert.AreEqual(0L, primary.Execute("DBSIZE"));
            ClassicAssert.IsEmpty(Indexes(primary));
        }

        /// <summary>
        /// A replica that attaches while clients write, is killed and comes back, and is then made the primary:
        /// through all of it the two nodes end up with the same filters, documents and indexes.
        /// </summary>
        [Test]
        public void ReplicaRestartAndFailover()
        {
            const int Writes = 1500;

            var all = StartNodes(2);
            var (primary, replica) = (all[0], all[1]);
            FormCluster(all, (0, 0, 16383));

            ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "items", "ON", "HASH", "PREFIX", 1, "item:", "SCHEMA", "color", "TAG", "qty", "NUMERIC"));
            ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "docs", "ON", "JSON", "PREFIX", 1, "doc:", "SCHEMA", "$.kind", "AS", "kind", "TAG"));
            ClassicAssert.AreEqual("OK", primary.Execute("BF.RESERVE", "filter", "0.0001", "100000"));

            // Three clients write, one for each module, while the replica attaches
            var written = new int[3];
            var writers = Enumerable.Range(0, 3).Select(writer => Task.Run(() =>
            {
                using var connection = new RespConnection(Port(0));
                for (var i = 0; i < Writes; i++)
                {
                    switch (writer)
                    {
                        case 0:
                            _ = connection.Execute("BF.ADD", "filter", $"w-{i}");
                            break;
                        case 1:
                            _ = connection.Execute("JSON.SET", $"doc:{i}", ".", $"{{\"kind\":\"{(i % 2 == 0 ? "a" : "b")}\",\"n\":{i}}}");
                            break;
                        default:
                            _ = connection.Execute("HSET", $"item:{i}", "color", Colors[i % 2], "qty", i);
                            break;
                    }
                    Volatile.Write(ref written[writer], i + 1);
                }
            })).ToArray();

            WaitFor(() => Enumerable.Range(0, written.Length).All(writer => Volatile.Read(ref written[writer]) >= Writes / 10), "the writers to get going");
            Attach(replica, primary);
            Task.WaitAll(writers);

            var reads = new List<Read>
            {
                Command("BF.CARD", "filter"),
                Command("BF.MEXISTS", "filter", "w-0", $"w-{Writes - 1}", "while-down", "after-failover"),
                Command("DBSIZE"),
                Command("JSON.GET", $"doc:{Writes - 1}"),
                Command("FT.SEARCH", "items", "@color:{red}", "LIMIT", 0, 0),
                Command("FT.SEARCH", "items", "@color:{blue}", "LIMIT", 0, 0),
                Found("items", "@color:{green}"),
                Command("FT.SEARCH", "docs", "@kind:{a}", "LIMIT", 0, 0),
                Found("docs", "@kind:{z}"),
            };
            WaitFor(() => Count(primary, "items", "@color:{red}") == Writes / 2 && Count(primary, "docs", "@kind:{a}") == Writes / 2, "the primary to index what was written");
            WaitForSameAnswers(primary, replica, reads, "After attaching under load");
            ClassicAssert.AreEqual(Writes.ToString(), Answer(replica, "BF.CARD", "filter"));
            ClassicAssert.AreEqual($"[{Writes / 2}]", Answer(replica, "FT.SEARCH", "items", "@color:{red}", "LIMIT", 0, 0));

            // The replica is killed; the primary goes on; the replica comes back and catches up
            nodes[1].Kill();
            _ = primary.Execute("HSET", "item:down", "color", "green", "qty", 1);
            ClassicAssert.AreEqual(1L, primary.Execute("BF.ADD", "filter", "while-down"));
            ClassicAssert.AreEqual("OK", primary.Execute("JSON.SET", "doc:down", ".", "{\"kind\":\"z\",\"n\":0}"));
            replica = RestartNode(1);
            WaitFor(() => IsLinkUp(replica), "the replica to come back");
            ClassicAssert.AreEqual("OK", replica.Execute("READONLY"));
            WaitFor(() => SearchKeys(primary, "items", "@color:{green}").SequenceEqual(["item:down"]) && SearchKeys(primary, "docs", "@kind:{z}").SequenceEqual(["doc:down"]),
                "the primary to index what was written while the replica was down");
            WaitFor(() => Indexes(replica)?.SequenceEqual(["docs", "items"]) == true, "the indexes on the restarted replica");
            WaitForSameAnswers(primary, replica, reads, "After the replica came back");

            // Failover: the replica becomes the primary, takes writes and new indexes; the old primary follows it
            ClassicAssert.AreEqual("OK", replica.Execute("CLUSTER", "FAILOVER"));
            WaitFor(() => Info(replica, "REPLICATION", "role") == "master" && Info(primary, "REPLICATION", "role") == "slave" && IsLinkUp(primary), "the nodes to change roles");
            var (newPrimary, newReplica) = (replica, primary);
            ClassicAssert.AreEqual("OK", newReplica.Execute("READONLY"));

            WaitFor(() => (long)newPrimary.Execute("BF.ADD", "filter", "after-failover") >= 0, "the new primary to take writes");
            ClassicAssert.AreEqual("OK", newPrimary.Execute("JSON.SET", "doc:after", ".", "{\"kind\":\"y\",\"n\":0}"));
            _ = newPrimary.Execute("HSET", "item:after", "color", "purple", "qty", 2);
            ClassicAssert.AreEqual("OK", newPrimary.Execute("FT.CREATE", "late", "ON", "HASH", "PREFIX", 1, "late:", "SCHEMA", "t", "TAG"));
            _ = newPrimary.Execute("HSET", "late:1", "t", "x");
            reads.Add(Found("items", "@color:{purple}"));
            reads.Add(Found("docs", "@kind:{y}"));
            reads.Add(Found("late", "@t:{x}"));
            WaitFor(() => SearchKeys(newPrimary, "items", "@color:{purple}").Length == 1 && SearchKeys(newPrimary, "docs", "@kind:{y}").Length == 1 && SearchKeys(newPrimary, "late", "@t:{x}").Length == 1,
                "the new primary to index what it was given");
            WaitFor(() => Indexes(newReplica)?.SequenceEqual(["docs", "items", "late"]) == true, "the new index on the old primary");
            WaitForSameAnswers(newPrimary, newReplica, reads, "After the failover");
            ClassicAssert.AreEqual("[1,1,1,1]", Answer(newReplica, "BF.MEXISTS", "filter", "w-0", $"w-{Writes - 1}", "while-down", "after-failover"));
            ClassicAssert.AreEqual((Writes + 2).ToString(), Answer(newReplica, "BF.CARD", "filter"));
            CollectionAssert.AreEqual(new[] { "item:after" }, SearchKeys(newReplica, "items", "@color:{purple}"));
            CollectionAssert.AreEqual(new[] { "late:1" }, SearchKeys(newReplica, "late", "@t:{x}"));

            // The old primary is a replica now
            StringAssert.StartsWith("MOVED ", Assert.Throws<RespErrorException>(() => newReplica.Execute("BF.ADD", "filter", "x")).Message);
            _ = Assert.Throws<RespErrorException>(() => newReplica.Execute("FT.CREATE", "mine", "ON", "HASH", "PREFIX", 1, "mine:", "SCHEMA", "t", "TAG"));
        }

        /// <summary>
        /// Two primaries, each with a replica, and valkey-search's coordinator: an index created on one node exists
        /// on all four, and a search on any node (a replica too) covers the whole cluster. It keeps doing so while
        /// slots migrate between the primaries, after a failover, and after a primary restarts.
        /// </summary>
        [Test]
        public void SearchAcrossShardsWithTheCoordinator()
        {
            const int Keys = 120;

            var all = StartNodes(4, coordinator: true);
            var (a, b, replicaOfA, replicaOfB) = (all[0], all[1], all[2], all[3]);
            FormCluster(all, (0, 0, 8191), (1, 8192, 16383));
            Attach(replicaOfA, a);
            Attach(replicaOfB, b);

            // Indexes created on different nodes reach every node
            ChangeIndexes(a, "FT.CREATE", "items", "ON", "HASH", "PREFIX", 1, "item:", "SCHEMA", "color", "TAG", "qty", "NUMERIC");
            ChangeIndexes(b, "FT.CREATE", "docs", "ON", "JSON", "PREFIX", 1, "doc:", "SCHEMA", "$.kind", "AS", "kind", "TAG", "$.n", "AS", "n", "NUMERIC");
            ChangeIndexes(a, "FT.CREATE", "vectors", "ON", "HASH", "PREFIX", 1, "vec:", "SCHEMA", "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2");
            ChangeIndexes(a, "FT.CREATE", "temporary", "ON", "HASH", "PREFIX", 1, "tmp:", "SCHEMA", "t", "TAG");
            WaitFor(() => all.All(node => Indexes(node)?.SequenceEqual(["docs", "items", "temporary", "vectors"]) == true), "the indexes to reach every node");

            // ... and an index dropped on one node goes from all of them
            ChangeIndexes(b, "FT.DROPINDEX", "temporary");
            WaitFor(() => all.All(node => Indexes(node)?.SequenceEqual(["docs", "items", "vectors"]) == true), "the dropped index to go from every node");

            // Keys go to the primary that serves their slot; half of them, more or less, to each
            for (var i = 0; i < Keys; i++)
            {
                _ = Route(a, "HSET", $"item:{i}", "color", Colors[i % 2], "qty", i);
                ClassicAssert.AreEqual("OK", Route(a, "JSON.SET", $"doc:{i}", ".", $"{{\"kind\":\"{(i % 3 == 0 ? "a" : "b")}\",\"n\":{i}}}"));
                _ = Route(a, "HSET", $"vec:{i}", "v", Vector(i, i));
                ClassicAssert.AreEqual(1L, Route(a, "BF.ADD", $"bf:{i}", "x"));
            }

            // A script that runs module commands, on the node that serves its keys
            ClassicAssert.AreEqual("[42]", Route(a, "EVAL",
                "redis.call('BF.ADD', KEYS[1], 'in-script'); redis.call('JSON.SET', KEYS[2], '.', '{\"n\":1}'); return redis.call('JSON.NUMINCRBY', KEYS[2], '$.n', 41)",
                2, "{s}filter", "{s}doc"));

            // A search on any node covers the cluster; LOCALONLY shows what each node holds itself
            void WaitForCounts(int expected, string index, string query, string what)
                => WaitFor(() => all.All(node => Count(node, index, query) == expected), what);

            long[] Local(string index, string query) => [.. all.Select(node => Count(node, index, query, "LOCALONLY"))];

            WaitForCounts(Keys / 2, "items", "@color:{red}", "every node to find the hashes of the whole cluster");
            WaitForCounts(Keys / 3, "docs", "@kind:{a}", "every node to find the documents of the whole cluster");
            var local = Local("items", "@color:{red}");
            ClassicAssert.AreEqual(Keys / 2, local[0] + local[1], "the two primaries hold the keys between them");
            ClassicAssert.Greater(local[0], 0);
            ClassicAssert.Greater(local[1], 0);
            WaitFor(() => Local("items", "@color:{red}") is var l && l[2] == l[0] && l[3] == l[1], "each replica to index what its primary holds");

            foreach (var node in all)
            {
                CollectionAssert.AreEqual(new[] { "item:10", "item:11", "item:12", "item:13" }, SearchKeys(node, "items", "@qty:[10 13]"));
                CollectionAssert.AreEqual(new[] { "vec:10", "vec:11", "vec:9" }, SearchKeys(node, "vectors", "*=>[KNN 3 @v $q]", "PARAMS", 2, "q", Vector(10.2f, 10.2f)));
                ClassicAssert.AreEqual("[1,doc:9,[$,{\"kind\":\"a\",\"n\":9}]]", Describe(node.Execute("FT.SEARCH", "docs", "@n:[9 9]")));
            }

            // The primaries, between them, report every document of the index
            var info = Strings(a.Execute("FT.INFO", "items", "PRIMARY"));
            ClassicAssert.AreEqual(Keys.ToString(), info[Array.IndexOf(info, "num_docs") + 1]);

            // Slots 0-4095, with their keys, move from one primary to the other. The values move with them, and the
            // indexes follow: on the node that gains the keys, on the one that loses them, and on their replicas.
            ClassicAssert.AreEqual("OK", a.Execute("MIGRATE", "127.0.0.1", b.Port, "", 0, 60000, "SLOTSRANGE", 0, 4095));
            WaitFor(() => !Myself(a).Contains("0-4095") && all.All(node => ClusterNodes(node).Single(line => line.Contains($":{b.Port}@")).Contains("0-4095")),
                "the slots to change hands");
            WaitFor(() => Local("items", "@color:{red}") is var l && l[0] + l[1] == Keys / 2 && l[0] < local[0] && l[2] == l[0] && l[3] == l[1],
                "the indexes to follow the migrated keys");
            WaitForCounts(Keys / 2, "items", "@color:{red}", "every node to find the hashes after the migration");
            WaitForCounts(Keys / 3, "docs", "@kind:{a}", "every node to find the documents after the migration");
            foreach (var node in all)
                CollectionAssert.AreEqual(new[] { "vec:49", "vec:50", "vec:51" }, SearchKeys(node, "vectors", "*=>[KNN 3 @v $q]", "PARAMS", 2, "q", Vector(50.2f, 50.2f)));
            for (var i = 0; i < Keys; i++)
            {
                ClassicAssert.AreEqual(1L, Route(a, "BF.EXISTS", $"bf:{i}", "x"));
                ClassicAssert.AreEqual($"[{i}]", Route(a, "JSON.GET", $"doc:{i}", "$.n"));
            }

            // Failover of one shard: its replica takes over, and searches still cover the cluster
            ClassicAssert.AreEqual("OK", replicaOfA.Execute("CLUSTER", "FAILOVER"));
            WaitFor(() => Info(replicaOfA, "REPLICATION", "role") == "master" && Info(a, "REPLICATION", "role") == "slave" && IsLinkUp(a), "the nodes of the shard to change roles");
            ClassicAssert.AreEqual("OK", a.Execute("READONLY"));
            for (var i = Keys; i < Keys + 20; i++)
            {
                var key = $"item:{i}";
                var color = Colors[i % 2];
                WaitFor(() => Route(b, "HSET", key, "color", color, "qty", 0) != null, "a write after the failover");
            }
            WaitForCounts(Keys / 2 + 10, "items", "@color:{red}", "every node to find the hashes after the failover");

            // A primary takes a checkpoint, takes more writes, is killed and recovers: its indexes come back with the
            // checkpoint, their contents with the keys it recovers
            ClassicAssert.AreEqual("OK", b.Execute("SAVE"));
            for (var i = Keys + 20; i < Keys + 40; i++)
            {
                var key = $"item:{i}";
                var color = Colors[i % 2];
                WaitFor(() => Route(b, "HSET", key, "color", color, "qty", 0) != null, "a write after the checkpoint");
            }
            WaitForCounts(Keys / 2 + 20, "items", "@color:{red}", "every node to find the hashes before the restart");
            ClassicAssert.AreEqual("AOF file committed", b.Execute("COMMITAOF"));
            all[1] = b = RestartNode(1);
            WaitFor(() => Info(b, "REPLICATION", "role") == "master" && Indexes(b)?.SequenceEqual(["docs", "items", "vectors"]) == true, "the restarted primary to have its indexes");
            WaitFor(() => Count(b, "items", "@color:{red}", "LOCALONLY") is var count && count > 0 && count == Count(replicaOfB, "items", "@color:{red}", "LOCALONLY"),
                "the restarted primary to index the keys it recovered");
            WaitFor(() => new[] { a, b, replicaOfA }.All(node => Count(node, "items", "@color:{red}") == Keys / 2 + 20), "searches to cover the cluster after the restart");
            WaitFor(() => new[] { a, b, replicaOfA }.All(node => Count(node, "docs", "@kind:{a}") == Keys / 3), "searches of the documents to cover the cluster after the restart");
        }

        /// <summary>
        /// Without the coordinator each primary has its own indexes, replicated to its replicas. Keys that migrate
        /// arrive on the target, and on the target's replica, as keys its indexes do not know yet, and leave the
        /// source's index as they go; values of the modules' own types arrive whole.
        /// </summary>
        [Test]
        public void SlotMigration()
        {
            const int Keys = 40;

            var all = StartNodes(3);
            var (source, target, targetReplica) = (all[0], all[1], all[2]);
            FormCluster(all, (0, 0, 8191), (1, 8192, 16383));
            Attach(targetReplica, target);

            foreach (var primary in new[] { source, target })
                ClassicAssert.AreEqual("OK", primary.Execute("FT.CREATE", "items", "ON", "HASH", "PREFIX", 1, "item:", "SCHEMA", "color", "TAG"));
            WaitFor(() => Indexes(targetReplica)?.SequenceEqual(["items"]) == true, "the index on the target's replica");

            // Keys of the source only
            var hashes = new List<string>();
            var filters = new List<string>();
            var documents = new List<string>();
            for (var i = 0; hashes.Count < Keys; i++)
            {
                if ((long)source.Execute("CLUSTER", "KEYSLOT", $"item:{i}") <= 8191)
                    hashes.Add($"item:{i}");
            }
            foreach (var key in hashes)
            {
                _ = source.Execute("HSET", key, "color", "red");
                var tag = $"{{{key}}}";
                filters.Add($"{tag}filter");
                documents.Add($"{tag}doc");
                ClassicAssert.AreEqual(1L, source.Execute("BF.ADD", filters[^1], key));
                ClassicAssert.AreEqual("OK", source.Execute("JSON.SET", documents[^1], ".", $"{{\"key\":\"{key}\"}}"));
            }
            WaitFor(() => Count(source, "items", "@color:{red}") == Keys, "the source to index its keys");
            ClassicAssert.AreEqual(0, Count(target, "items", "@color:{red}"));

            ClassicAssert.AreEqual("OK", source.Execute("MIGRATE", "127.0.0.1", target.Port, "", 0, 60000, "SLOTSRANGE", 0, 8191));
            WaitFor(() => (long)source.Execute("DBSIZE") == 0 && (long)target.Execute("DBSIZE") == 3 * Keys && (long)targetReplica.Execute("DBSIZE") == 3 * Keys, "the keys to move");
            WaitFor(() => all.All(node => ClusterNodes(node).Single(line => line.Contains($":{target.Port}@")).Contains("0-16383")), "every node to learn that the slots changed hands");

            // The indexes followed the keys
            WaitFor(() => Count(source, "items", "@color:{red}") == 0, "the source's index to lose the keys");
            WaitFor(() => Count(target, "items", "@color:{red}") == Keys, "the target's index to gain the keys");
            WaitFor(() => Count(targetReplica, "items", "@color:{red}") == Keys, "the index of the target's replica to gain the keys");
            CollectionAssert.AreEqual(hashes.OrderBy(key => key, StringComparer.Ordinal), SearchKeys(targetReplica, "items", "@color:{red}", "LIMIT", 0, Keys));

            // The modules' values arrived whole, on the target and on its replica
            foreach (var node in new[] { target, targetReplica })
            {
                for (var i = 0; i < Keys; i++)
                {
                    ClassicAssert.AreEqual(1L, node.Execute("BF.EXISTS", filters[i], hashes[i]));
                    ClassicAssert.AreEqual(0L, node.Execute("BF.EXISTS", filters[i], "something else"));
                    ClassicAssert.AreEqual($"{{\"key\":\"{hashes[i]}\"}}", node.Execute("JSON.GET", documents[i]));
                }
                ClassicAssert.AreEqual("bloomfltr", node.Execute("TYPE", filters[0]));
                ClassicAssert.AreEqual("ReJSON-RL", node.Execute("TYPE", documents[0]));
            }

            // And the target goes on from there
            ClassicAssert.AreEqual(1L, target.Execute("BF.ADD", filters[0], "more"));
            ClassicAssert.AreEqual("OK", target.Execute("JSON.SET", documents[0], "$.n", 1));
            _ = target.Execute("HSET", hashes[0], "color", "blue");
            WaitFor(() => Count(targetReplica, "items", "@color:{blue}") == 1 && Count(targetReplica, "items", "@color:{red}") == Keys - 1, "the replica to follow a change of a migrated key");
            ClassicAssert.AreEqual("[1]", targetReplica.Execute("JSON.GET", documents[0], "$.n"));
            ClassicAssert.AreEqual(1L, targetReplica.Execute("BF.EXISTS", filters[0], "more"));
        }
    }
}