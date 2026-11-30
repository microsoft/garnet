// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.cluster
{
    /// <summary>
    /// Native modules in cluster mode: replication of what module commands propagate (alone, as a unit, inside
    /// MULTI/EXEC, from a background thread), module state reaching a replica with a full sync (disk-based and
    /// diskless), keyspace notifications on a replica, messages between the module's instances on two nodes, the
    /// slot rules for keys a command did not declare, and the notifications of a slot migration.
    /// </summary>
    [TestFixture]
    [NonParallelizable]
    public class ClusterNativeModuleTests : TestBase
    {
        ClusterTestContext context;

        const int TestTimeout = 180_000;

        readonly Dictionary<string, LogLevel> monitorTests = [];

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup(monitorTests);
        }

        [TearDown]
        public void TearDown()
        {
            context?.TearDown();
        }

        /// <summary>
        /// The nodes of a test cluster share one process, and a module image has one set of globals: each node loads
        /// its own copy of each module.
        /// </summary>
        static string[] ModulesForNode(int node, params string[] names)
        {
            var paths = new string[names.Length];
            for (var i = 0; i < names.Length; i++)
            {
                var built = TestUtils.BuildNativeTestModule(names[i]);
                var copy = Path.Combine(Path.GetDirectoryName(built), $"lib{names[i]}.node{node}.so");
                if (!File.Exists(copy) || File.GetLastWriteTimeUtc(copy) < File.GetLastWriteTimeUtc(built))
                    File.Copy(built, copy, overwrite: true);
                paths[i] = copy;
            }
            return paths;
        }

        void CreateNodes(int count, bool diskless, params string[] modules)
        {
            context.CreateInstances(count, disableObjects: false, enableAOF: true, enableDisklessSync: diskless,
                configureOptions: (node, options) =>
                {
                    var paths = ModulesForNode(node, modules);
                    options.EnableNativeModules = true;
                    options.NativeModuleRelaxedChecks = true;
                    options.NativeModuleDirs = [Path.GetDirectoryName(paths[0])];
                    options.LoadModule = paths;
                });
            context.CreateConnection();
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

        static RedisResult Run(IServer server, string command, params object[] args)
            => server.Execute(0, command, args, CommandFlags.NoRedirect);

        static long[] Longs(RedisResult result) => ((RedisResult[])result).Select(r => (long)r).ToArray();

        static string[] Strings(RedisResult result) => ((RedisResult[])result).Select(r => r.IsNull ? null : r.ToString()).ToArray();

        /// <summary>How many keyspace events of a name the gtx module on a node has seen (GTX.EVENTS: name, count, ..., last key).</summary>
        static long KeyEvents(IServer server, string name)
        {
            var events = Strings(Run(server, "GTX.EVENTS"));
            for (var i = 0; i + 1 < events.Length; i += 2)
            {
                if (events[i] == name)
                    return long.Parse(events[i + 1]);
            }
            return 0;
        }

        /// <summary>A key name with the prefix whose slot the predicate accepts.</summary>
        static string KeyInSlot(string prefix, Func<int, bool> accept)
        {
            for (var i = 0; ; i++)
            {
                var key = $"{prefix}{i}";
                if (accept(ClusterTestUtils.HashSlot(System.Text.Encoding.ASCII.GetBytes(key))))
                    return key;
            }
        }

        /// <summary>Nodes 0 and 1 are primaries with half of the slots each; node 2 is a replica of <paramref name="replicaOf"/>.</summary>
        void CreateTwoShardsAndReplica(int replicaOf)
        {
            CreateNodes(3, diskless: false, "gtxmodule");

            _ = context.clusterTestUtils.AddDelSlotsRange(0, [(0, 8191)], addslot: true, logger: context.logger);
            _ = context.clusterTestUtils.AddDelSlotsRange(1, [(8192, 16383)], addslot: true, logger: context.logger);
            for (var node = 0; node < 3; node++)
                context.clusterTestUtils.SetConfigEpoch(node, node + 1, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.Meet(0, 2, logger: context.logger);
            for (var a = 0; a < 3; a++)
            {
                for (var b = 0; b < 3; b++)
                {
                    if (a != b)
                        context.clusterTestUtils.WaitUntilNodeIsKnown(a, b, logger: context.logger);
                }
            }

            ClassicAssert.AreEqual("OK", context.clusterTestUtils.ClusterReplicate(2, replicaOf, logger: context.logger));
            context.clusterTestUtils.WaitForReplicaRecovery(2, context.logger);
        }

        /// <summary>When the replica attaches, relative to the workload.</summary>
        public enum AttachPoint
        {
            /// <summary>Before the workload: everything arrives on the replication stream.</summary>
            BeforeWorkload,
            /// <summary>After the workload: the replica takes a full sync, which carries the modules' values and state.</summary>
            AfterWorkload,
            /// <summary>After the workload and a checkpoint of the primary.</summary>
            AfterCheckpoint,
        }

        [Test, Order(1), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterNativeModuleReplication([Values] AttachPoint attachPoint, [Values] bool diskless)
        {
            const int primary = 0;
            const int replica = 1;

            CreateNodes(2, diskless, "gtmodule", "gtxmodule");

            _ = context.clusterTestUtils.AddDelSlotsRange(primary, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primary, primary + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replica, replica + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primary, replica, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primary, replica, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replica, primary, logger: context.logger);

            var primaryServer = context.clusterTestUtils.GetServer(primary);

            void Attach()
            {
                var resp = context.clusterTestUtils.ClusterReplicate(replica, primary, logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);
                context.clusterTestUtils.WaitForReplicaRecovery(replica, context.logger);
            }

            if (attachPoint == AttachPoint.BeforeWorkload)
                Attach();

            // A value of the module's data type, changed by commands that are replicated verbatim. The module also
            // keeps a total across all its values, saved as aux data.
            ClassicAssert.AreEqual(5, (long)Run(primaryServer, "GT.CNT.INCR", "{a}c", "5"));
            ClassicAssert.AreEqual(7, (long)Run(primaryServer, "GT.CNT.INCR", "{a}c", "2"));
            ClassicAssert.AreEqual(10, (long)Run(primaryServer, "GT.CNT.INCR", "{b}c", "10"));

            // One command that propagates two commands as a unit
            ClassicAssert.AreEqual("OK", (string)Run(primaryServer, "GTX.REPL", "{r}1", "a", "{r}2", "b"));

            // Module commands inside MULTI/EXEC, with a built-in command
            var db = context.clusterTestUtils.GetDatabase();
            var txn = db.CreateTransaction();
            _ = txn.StringSetAsync("{t}1", "x");
            _ = txn.ExecuteAsync("GT.CNT.INCR", "{t}c", "3");
            _ = txn.ExecuteAsync("GTX.REPL", "{t}2", "y", "{t}3", "z");
            ClassicAssert.IsTrue(txn.Execute());

            // A write made by a background thread under the module lock, propagated from there
            ClassicAssert.AreEqual("value:1", (string)Run(primaryServer, "GTX.BLOCK", "{k}counter", "0"));
            ClassicAssert.AreEqual("value:2", (string)Run(primaryServer, "GTX.BLOCK", "{k}counter", "0"));

            if (attachPoint == AttachPoint.AfterCheckpoint)
            {
                var lastSave = context.clusterTestUtils.LastSave(primary, context.logger);
                context.clusterTestUtils.Checkpoint(primary, context.logger);
                context.clusterTestUtils.WaitCheckpoint(primary, lastSave, context.logger);
            }

            if (attachPoint != AttachPoint.BeforeWorkload)
                Attach();

            // More of everything once the replica is attached
            ClassicAssert.AreEqual(8, (long)Run(primaryServer, "GT.CNT.INCR", "{a}c", "1"));
            ClassicAssert.AreEqual("OK", (string)Run(primaryServer, "GTX.REPL", "{r}1", "a2", "{r}3", "c"));
            ClassicAssert.AreEqual("value:3", (string)Run(primaryServer, "GTX.BLOCK", "{k}counter", "0"));
            txn = db.CreateTransaction();
            _ = txn.ExecuteAsync("GT.CNT.INCR", "{t}c", "4");
            _ = txn.StringSetAsync("{t}1", "x2");
            ClassicAssert.IsTrue(txn.Execute());

            var primaryTotal = Longs(Run(primaryServer, "GT.STATS"))[0];
            ClassicAssert.AreEqual(5 + 2 + 10 + 3 + 1 + 4, primaryTotal);

            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);

            var replicaServer = context.clusterTestUtils.GetServer(replica);
            context.clusterTestUtils.ReadOnly(replica, context.logger);

            // Values of the module's type, read through the module on the replica
            CollectionAssert.AreEqual(new long[] { 8, 3 }, Longs(Run(replicaServer, "GT.CNT.GET", "{a}c")));
            ClassicAssert.AreEqual(10, Longs(Run(replicaServer, "GT.CNT.GET", "{b}c"))[0]);
            ClassicAssert.AreEqual(7, Longs(Run(replicaServer, "GT.CNT.GET", "{t}c"))[0]);

            // What the commands propagated
            ClassicAssert.AreEqual("a2", (string)Run(replicaServer, "GET", "{r}1"));
            ClassicAssert.AreEqual("b", (string)Run(replicaServer, "GET", "{r}2"));
            ClassicAssert.AreEqual("c", (string)Run(replicaServer, "GET", "{r}3"));
            ClassicAssert.AreEqual("x2", (string)Run(replicaServer, "GET", "{t}1"));
            ClassicAssert.AreEqual("y", (string)Run(replicaServer, "GET", "{t}2"));
            ClassicAssert.AreEqual("z", (string)Run(replicaServer, "GET", "{t}3"));
            ClassicAssert.AreEqual("3", (string)Run(replicaServer, "GET", "{k}counter"));

            // The module's own state on the replica: rebuilt by re-running its commands, or carried by the full sync
            ClassicAssert.AreEqual(primaryTotal, Longs(Run(replicaServer, "GT.STATS"))[0]);

            // The second module heard, on the replica, about keys the replica applied; all on its own thread
            var replicaEvents = Strings(Run(replicaServer, "GTX.EVENTS"));
            CollectionAssert.Contains(replicaEvents, "set");
            ClassicAssert.AreEqual(0, Longs(Run(replicaServer, "GTX.STATE"))[2]);

            // A replica refuses module commands that write, and serves read-only ones
            var ex = Assert.Throws<RedisServerException>(() => Run(replicaServer, "GT.CNT.INCR", "{a}c", "1"));
            ClassicAssert.IsTrue(ex.Message.Contains("MOVED") || ex.Message.Contains("read only replica"), ex.Message);
            CollectionAssert.Contains(Strings(Run(replicaServer, "GTX.FLAGS")), "replica");

            long Event(IServer server, string name)
            {
                var events = Strings(Run(server, "GTX.SRVEVENTS"));
                return long.Parse(events[Array.IndexOf(events, name) + 1]);
            }

            // The modules heard the replica come online (on the primary) and the link to the primary come up (on the
            // replica), and nothing of the reverse
            WaitFor(() => Event(primaryServer, "replica_online") >= 1, "the replica online event on the primary");
            WaitFor(() => Event(replicaServer, "link_up") >= 1, "the link up event on the replica");
            ClassicAssert.AreEqual(0, Event(primaryServer, "link_up"));
            ClassicAssert.AreEqual(0, Event(replicaServer, "replica_online"));
            ClassicAssert.GreaterOrEqual(Event(replicaServer, "role"), 1);

            // A flush on the primary empties the replica as it is replayed there, and the modules on the replica hear
            // of it as those on the primary do
            var primaryFlushes = Event(primaryServer, "flush_end");
            var replicaFlushes = Event(replicaServer, "flush_end");
            _ = Run(primaryServer, "FLUSHALL");
            ClassicAssert.AreEqual(primaryFlushes + 1, Event(primaryServer, "flush_end"));
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);
            WaitFor(() => Event(replicaServer, "flush_end") == replicaFlushes + 1, "the flush event on the replica");
            ClassicAssert.IsTrue(Run(replicaServer, "GET", "{r}1").IsNull);
        }

        [Test, Order(2), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterNativeModuleMessaging()
        {
            CreateNodes(2, diskless: false, "gtxmodule");

            _ = context.clusterTestUtils.AddDelSlotsRange(0, [(0, 8191)], addslot: true, logger: context.logger);
            _ = context.clusterTestUtils.AddDelSlotsRange(1, [(8192, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(0, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(1, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0, logger: context.logger);

            var node0 = context.clusterTestUtils.GetServer(0);
            var node1 = context.clusterTestUtils.GetServer(1);

            // Topology as the module sees it: [size, my id, count, (id, port, flags, primary id) ...]
            var info0 = (RedisResult[])Run(node0, "GTX.CLUSTER", "INFO");
            var info1 = (RedisResult[])Run(node1, "GTX.CLUSTER", "INFO");
            ClassicAssert.AreEqual(2, (int)info0[0]);
            ClassicAssert.AreEqual(2, (int)info0[2]);
            var id0 = info0[1].ToString();
            var id1 = info1[1].ToString();
            ClassicAssert.AreEqual(40, id0.Length);
            ClassicAssert.AreNotEqual(id0, id1);

            // The first node listed is the node itself: flags myself (1) and primary (2)
            ClassicAssert.AreEqual(id0, info0[3].ToString());
            ClassicAssert.AreEqual(3, (int)info0[5]);
            ClassicAssert.AreEqual(id1, info0[7].ToString());
            ClassicAssert.AreEqual(2, (int)info0[9]);
            ClassicAssert.AreEqual(((System.Net.IPEndPoint)node1.EndPoint).Port, (int)info0[8]);

            // To every other node
            ClassicAssert.AreEqual(1, (int)Run(node0, "GTX.CLUSTER", "SEND", "*", "7", "hello"));
            WaitFor(() => (long)((RedisResult[])Run(node1, "GTX.CLUSTER", "LAST"))[0] == 1, "the broadcast message");
            var last = Strings(Run(node1, "GTX.CLUSTER", "LAST"));
            ClassicAssert.AreEqual(id0, last[1]);
            ClassicAssert.AreEqual("7:hello", last[2]);

            // To one node, both ways
            ClassicAssert.AreEqual(1, (int)Run(node0, "GTX.CLUSTER", "SEND", id1, "7", "direct"));
            WaitFor(() => (long)((RedisResult[])Run(node1, "GTX.CLUSTER", "LAST"))[0] == 2, "the direct message");
            ClassicAssert.AreEqual("7:direct", Strings(Run(node1, "GTX.CLUSTER", "LAST"))[2]);

            ClassicAssert.AreEqual(1, (int)Run(node1, "GTX.CLUSTER", "SEND", id0, "7", "back"));
            WaitFor(() => (long)((RedisResult[])Run(node0, "GTX.CLUSTER", "LAST"))[0] == 1, "the reply message");
            last = Strings(Run(node0, "GTX.CLUSTER", "LAST"));
            ClassicAssert.AreEqual(id1, last[1]);
            ClassicAssert.AreEqual("7:back", last[2]);

            // A type nobody registered for is dropped; a node that does not exist cannot be addressed
            ClassicAssert.AreEqual(1, (int)Run(node0, "GTX.CLUSTER", "SEND", id1, "9", "ignored"));
            ClassicAssert.AreEqual(0, (int)Run(node0, "GTX.CLUSTER", "SEND", new string('f', 40), "7", "nobody"));

            // Order is kept between two nodes
            for (var i = 0; i < 50; i++)
                ClassicAssert.AreEqual(1, (int)Run(node0, "GTX.CLUSTER", "SEND", id1, "7", $"seq{i}"));
            WaitFor(() => (long)((RedisResult[])Run(node1, "GTX.CLUSTER", "LAST"))[0] == 52, "the sequence of messages");
            ClassicAssert.AreEqual("7:seq49", Strings(Run(node1, "GTX.CLUSTER", "LAST"))[2]);

            // A key name for a slot
            var slot = Longs(Run(node0, "GTX.CLUSTER", "SLOT", "somekey"));
            ClassicAssert.AreEqual(1, slot[1]);

            ClassicAssert.AreEqual(0, Longs(Run(node0, "GTX.STATE"))[2]);
            ClassicAssert.AreEqual(0, Longs(Run(node1, "GTX.STATE"))[2]);
        }

        /// <summary>
        /// The keys a module names beyond those its command line declared follow Valkey's rules. The key API is not
        /// checked against the slots of the node: a module reads the keys the node holds, whatever their slots, on a
        /// replica too. A command the module calls is checked by itself: its keys hash to one slot that the node
        /// serves to the client the module runs for, or the call fails with EPERM and the module carries on.
        /// </summary>
        [Test, Order(3), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterNativeModuleKeysNotDeclared()
        {
            const int primary = 0;
            const int other = 1;
            const int replica = 2;

            CreateTwoShardsAndReplica(replicaOf: primary);
            var node = context.clusterTestUtils.GetServer(primary);
            var otherNode = context.clusterTestUtils.GetServer(other);
            var replicaNode = context.clusterTestUtils.GetServer(replica);

            // Two keys of this primary in different slots, and a key of the other primary
            var local1 = KeyInSlot("a", slot => slot <= 8191);
            var slot1 = ClusterTestUtils.HashSlot(System.Text.Encoding.ASCII.GetBytes(local1));
            var local2 = KeyInSlot("b", slot => slot <= 8191 && slot != slot1);
            var remote = KeyInSlot("c", slot => slot > 8191);
            var tagged = KeyInSlot("t", slot => slot <= 8191);
            _ = Run(node, "SET", local1, "one");
            _ = Run(node, "SET", local2, "two");
            _ = Run(node, "SET", $"{{{tagged}}}x", "1");
            _ = Run(node, "SET", $"{{{tagged}}}y", "1");
            _ = Run(otherNode, "SET", remote, "far");

            // The key API, on keys of two slots in one command; a key the node does not hold reads as missing
            CollectionAssert.AreEqual(new[] { "one", "two", null }, Strings(Run(node, "GTX.LATE", "READ", local1, local2, remote)));

            // A command the module calls: a local key, and two keys of one slot
            ClassicAssert.AreEqual("one", (string)Run(node, "GTX.LATE", "CALL", local1));
            ClassicAssert.AreEqual(2, (int)Run(node, "GTX.LATE", "CALL", $"{{{tagged}}}x", $"{{{tagged}}}y"));

            // ... a key of another node, keys of two slots: EPERM (1), or the error as a reply when the module asks
            // for one. The command that made the call goes on and replies as it sees fit.
            var ex = Assert.Throws<RedisServerException>(() => Run(node, "GTX.LATE", "CALL", remote));
            StringAssert.Contains("errno 1", ex.Message);
            ex = Assert.Throws<RedisServerException>(() => Run(node, "GTX.LATE", "CALL", local1, local2));
            StringAssert.Contains("errno 1", ex.Message);
            ex = Assert.Throws<RedisServerException>(() => Run(node, "GTX.LATE", "CALLE", remote));
            StringAssert.Contains("Attempted to access a non local key in a cluster node", ex.Message);
            ex = Assert.Throws<RedisServerException>(() => Run(node, "GTX.LATEW", "CALLSET", remote, "changed"));
            StringAssert.Contains("errno 1", ex.Message);
            ClassicAssert.AreEqual("far", (string)Run(otherNode, "GET", remote));
            ClassicAssert.AreEqual("OK", (string)Run(node, "GTX.LATEW", "CALLSET", local1, "uno"));

            // Outside any command (a timer): the same on a primary
            ClassicAssert.AreEqual("OK", (string)Run(node, "GTX.LATE", "TIMER", local1));
            WaitFor(() => (string)Run(node, "GTX.LATE", "LAST") == "uno|called", "the timer on the primary");

            // On the replica the key API reads what the replica holds, for a client that did not send READONLY and
            // for the module's own timer. A command the module calls is served as it would be to that client: not at
            // all without READONLY, and never for a timer, which runs for no client. (The client library may have
            // sent READONLY on its own: READWRITE undoes it.)
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);
            ClassicAssert.AreEqual("OK", (string)Run(replicaNode, "READWRITE"));
            CollectionAssert.AreEqual(new[] { "uno", "two", null }, Strings(Run(replicaNode, "GTX.LATE", "READ", local1, local2, remote)));
            ex = Assert.Throws<RedisServerException>(() => Run(replicaNode, "GTX.LATE", "CALL", local1));
            StringAssert.Contains("errno 1", ex.Message);
            ClassicAssert.AreEqual("OK", (string)Run(replicaNode, "GTX.LATE", "TIMER", local1));
            WaitFor(() => (string)Run(replicaNode, "GTX.LATE", "LAST") == "uno|errno 1", "the timer on the replica");
            context.clusterTestUtils.ReadOnly(replica, context.logger);
            ClassicAssert.AreEqual("uno", (string)Run(replicaNode, "GTX.LATE", "CALL", local1));

            // A hash that is renamed reaches the replica as a whole value under its new name; the module there hears
            // of it, as it does of a change made field by field
            ClassicAssert.AreEqual("OK", (string)Run(replicaNode, "GTX.EVENTS", "RESET"));
            _ = Run(node, "HSET", $"{{{tagged}}}h", "f", "v");
            _ = Run(node, "RENAME", $"{{{tagged}}}h", $"{{{tagged}}}renamed");
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);
            WaitFor(() => KeyEvents(replicaNode, "restore") == 1 && KeyEvents(replicaNode, "del") == 1, "the rename to be reported on the replica");
            ClassicAssert.AreEqual(1, KeyEvents(replicaNode, "hset"));

            // A change replayed on the replica is reported under the name it has on the primary
            ClassicAssert.AreEqual("OK", (string)Run(replicaNode, "GTX.EVENTS", "RESET"));
            ClassicAssert.AreEqual("OK", (string)Run(node, "GTX.EVENTS", "RESET"));
            _ = Run(node, "RPUSH", $"{{{tagged}}}list", "a");
            _ = Run(node, "LPUSH", $"{{{tagged}}}list", "b");
            _ = Run(node, "HSET", $"{{{tagged}}}renamed", "g", "w");
            _ = Run(node, "HDEL", $"{{{tagged}}}renamed", "g");
            _ = Run(node, "INCR", $"{{{tagged}}}n");
            _ = Run(node, "APPEND", $"{{{tagged}}}str", "abc");
            _ = Run(node, "EXPIRE", $"{{{tagged}}}str", "1000");
            _ = Run(node, "DEL", $"{{{tagged}}}n");
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);
            var primaryEvents = Strings(Run(node, "GTX.EVENTS"))[..^1];
            WaitFor(() => Strings(Run(replicaNode, "GTX.EVENTS")).Length == primaryEvents.Length + 1, "the events on the replica");
            CollectionAssert.AreEqual(primaryEvents, Strings(Run(replicaNode, "GTX.EVENTS"))[..^1]);
            CollectionAssert.AreEqual(new[] { "rpush", "1", "lpush", "1", "hset", "1", "hdel", "1", "incrby", "1", "append", "1", "expire", "1", "del", "1" }, primaryEvents);

            // A key whose time has come is removed by the primary, which tells its modules that the key expired; the
            // removal reaches the replica as a delete, and the modules there hear of that
            _ = Run(node, "SET", $"{{{tagged}}}short", "v");
            _ = Run(node, "HSET", $"{{{tagged}}}shorthash", "f", "v");
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);
            ClassicAssert.AreEqual("OK", (string)Run(replicaNode, "GTX.EVENTS", "RESET"));
            ClassicAssert.AreEqual("OK", (string)Run(node, "GTX.EVENTS", "RESET"));
            ClassicAssert.AreEqual(1, (int)Run(node, "PEXPIRE", $"{{{tagged}}}short", "50"));
            ClassicAssert.AreEqual(1, (int)Run(node, "PEXPIRE", $"{{{tagged}}}shorthash", "50"));
            WaitFor(() => (int)Run(node, "EXISTS", $"{{{tagged}}}short", $"{{{tagged}}}shorthash") == 0, "the keys to expire");
            _ = Run(node, "EXPDELSCAN");
            WaitFor(() => KeyEvents(node, "expired") == 2, "the expirations to be reported on the primary");
            ClassicAssert.AreEqual(0, KeyEvents(node, "del"));
            WaitFor(() => KeyEvents(replicaNode, "del") == 2, "the removals to be reported on the replica");
            ClassicAssert.AreEqual(0, KeyEvents(replicaNode, "expired"));
            ClassicAssert.AreEqual(2, KeyEvents(replicaNode, "expire"));

            // Configuration parameters every Valkey server has, which modules read through CONFIG GET
            var port = ((System.Net.IPEndPoint)node.EndPoint).Port.ToString();
            CollectionAssert.AreEqual(new[] { "port", port }, Strings(Run(node, "GTX.LATE", "CONFIG", "port")));
            CollectionAssert.AreEqual(new[] { "tls-port", "0" }, Strings(Run(node, "GTX.LATE", "CONFIG", "tls-port")));
            ClassicAssert.AreEqual(2, ((RedisResult[])Run(node, "GTX.LATE", "CONFIG", "loglevel")).Length);
            ClassicAssert.AreEqual(2, ((RedisResult[])Run(node, "GTX.LATE", "CONFIG", "bind")).Length);
            ClassicAssert.AreEqual(0, ((RedisResult[])Run(node, "GTX.LATE", "CONFIG", "no-such-parameter")).Length);

            // The address of a node is written as a string and no further (GTX.CLUSTER INFO checks)
            ClassicAssert.AreEqual(3, (int)((RedisResult[])Run(node, "GTX.CLUSTER", "INFO"))[2]);

            foreach (var server in new[] { node, otherNode, replicaNode })
                ClassicAssert.AreEqual(0, Longs(Run(server, "GTX.STATE"))[2]);
        }

        /// <summary>
        /// A module that follows the keyspace follows a slot migration: it hears of each key as it arrives on the
        /// target ("restore"), as it leaves the source ("del"), and on the target's replica as the replica applies it.
        /// </summary>
        [Test, Order(4), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterNativeModuleSlotMigration()
        {
            const int source = 0;
            const int target = 1;
            const int targetReplica = 2;

            CreateTwoShardsAndReplica(replicaOf: target);
            var sourceNode = context.clusterTestUtils.GetServer(source);
            var targetNode = context.clusterTestUtils.GetServer(target);
            var replicaNode = context.clusterTestUtils.GetServer(targetReplica);

            // A string, a hash and a list in one slot of the source
            var tag = KeyInSlot("mig", slot => slot <= 8191);
            var slot = ClusterTestUtils.HashSlot(System.Text.Encoding.ASCII.GetBytes(tag));
            _ = Run(sourceNode, "SET", $"{{{tag}}}s", "string");
            _ = Run(sourceNode, "HSET", $"{{{tag}}}h", "f", "v");
            _ = Run(sourceNode, "RPUSH", $"{{{tag}}}l", "a", "b");
            foreach (var server in new[] { sourceNode, targetNode, replicaNode })
                ClassicAssert.AreEqual("OK", (string)Run(server, "GTX.EVENTS", "RESET"));

            context.clusterTestUtils.MigrateSlotsIndex(source, target, [slot], logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(source, logger: context.logger);

            WaitFor(() => KeyEvents(targetNode, "restore") == 3, "the keys to be reported on the target");
            WaitFor(() => KeyEvents(sourceNode, "del") == 3, "the keys to be reported gone on the source");
            ClassicAssert.AreEqual(0, KeyEvents(sourceNode, "restore"));
            ClassicAssert.AreEqual(0, KeyEvents(targetNode, "del"));

            // The values are on the target
            WaitFor(() =>
            {
                try
                {
                    return (string)Run(targetNode, "GET", $"{{{tag}}}s") == "string";
                }
                catch (RedisServerException)
                {
                    // the slot is still changing hands
                    return false;
                }
            }, "the target to serve the migrated slot");
            ClassicAssert.AreEqual("v", (string)Run(targetNode, "HGET", $"{{{tag}}}h", "f"));
            ClassicAssert.AreEqual(2, (int)Run(targetNode, "LLEN", $"{{{tag}}}l"));

            // The target's replica applies the same keys: the string as a write of a string, the hash and the list as
            // whole values
            context.clusterTestUtils.WaitForReplicaAofSync(target, targetReplica, context.logger);
            WaitFor(() => KeyEvents(replicaNode, "restore") == 2 && KeyEvents(replicaNode, "set") == 1, "the keys to be reported on the target's replica");

            foreach (var server in new[] { sourceNode, targetNode, replicaNode })
                ClassicAssert.AreEqual(0, Longs(Run(server, "GTX.STATE"))[2]);
        }
    }
}