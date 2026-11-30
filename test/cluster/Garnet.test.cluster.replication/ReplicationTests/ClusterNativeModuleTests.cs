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
    /// diskless), keyspace notifications on a replica, and messages between the module's instances on two nodes.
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
    }
}