// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Text.Json;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;
using Tsavorite.core;

namespace Garnet.test.cluster
{
    /// <summary>
    /// CRINCR router: increments the key whose name the string key "router" holds. The router is declared; the target
    /// is found at run time (a late key). Keyed, replicated by its effects.
    /// </summary>
    sealed class ClusterRoutedIncr : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "CRINCR",
            Arity = 2,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RO | KeySpecificationFlags.Access,
                }
            ],
        };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var router = GetNextArg(ref input, ref idx);
            if (api.GET(router, out var target) != GarnetStatus.OK)
                return false;
            _ = api.Increment(target, out var value, out _);
            WriteSimpleString(ref output, value.ToString());
            return true;
        }
    }

    /// <summary>State of group "ccnt": a running total per key.</summary>
    sealed class ClusterCounterState : IDynamicGroupState
    {
        public Dictionary<string, long> Totals = [];
        public int LoadCount;

        public void Save(Stream stream) => JsonSerializer.Serialize(stream, Totals);

        public void Load(Stream stream)
        {
            LoadCount++;
            Totals = JsonSerializer.Deserialize<Dictionary<string, long>>(stream);
        }
    }

    /// <summary>
    /// CCNT.ADD key delta: adds to the key's total in group state and stores the new total in the key. Affine,
    /// replicated verbatim (the replica re-runs it, which is what keeps its group state in step).
    /// </summary>
    sealed class ClusterCounterAdd(ClusterCounterState state) : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "CCNT.ADD",
            Arity = 3,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RW | KeySpecificationFlags.Update,
                }
            ],
        };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var key = GetNextArg(ref input, ref idx);
            var delta = long.Parse(GetNextArg(ref input, ref idx).ReadOnlySpan);
            var name = Encoding.UTF8.GetString(key.ReadOnlySpan);
            _ = state.Totals.TryGetValue(name, out var total);
            total += delta;
            state.Totals[name] = total;

            var text = Encoding.ASCII.GetBytes(total.ToString());
            unsafe
            {
                fixed (byte* ptr = text)
                    _ = api.SET(key, PinnedSpanByte.FromPinnedPointer(ptr, text.Length));
            }
            WriteSimpleString(ref output, total.ToString());
            return true;
        }
    }

    /// <summary>CCNT.GET key: the key's total in group state. Read-only, so a replica serves it.</summary>
    sealed class ClusterCounterGet(ClusterCounterState state) : CustomDynamicProcedure
    {
        public static readonly RespCommandsInfo Info = new()
        {
            Name = "CCNT.GET",
            Arity = 2,
            Flags = RespCommandFlags.ReadOnly,
            KeySpecifications =
            [
                new RespCommandKeySpecification
                {
                    BeginSearch = new BeginSearchIndex(1),
                    FindKeys = new FindKeysRange(0, 1, 0),
                    Flags = KeySpecificationFlags.RO | KeySpecificationFlags.Access,
                }
            ],
        };

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var idx = 0;
            var name = Encoding.UTF8.GetString(GetNextArg(ref input, ref idx).ReadOnlySpan);
            _ = state.Totals.TryGetValue(name, out var total);
            WriteSimpleString(ref output, total.ToString());
            return true;
        }
    }

    /// <summary>
    /// Dynamic procedures in cluster mode: replication of their effects and of verbatim invocations, group state on a
    /// replica, and slot verification of declared and late keys.
    /// </summary>
    [TestFixture]
    [NonParallelizable]
    public class ClusterDynamicProcedureTests : TestBase
    {
        ClusterTestContext context;

        const int TestTimeout = 120_000;
        const string Group = "ccnt";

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
        /// Registers the test procedures on a node (before it starts: group state cannot be registered later) and
        /// returns that node's group state.
        /// </summary>
        static ClusterCounterState RegisterProcedures(GarnetServer node)
        {
            var state = new ClusterCounterState();
            var register = node.Register;
            _ = register.NewDynamicProcedure(ClusterRoutedIncr.Info.Name, () => new ClusterRoutedIncr(),
                new DynamicProcedureOptions { Mode = DynamicMode.Keyed }, ClusterRoutedIncr.Info);
            register.NewDynamicGroupState(Group, state);
            _ = register.NewDynamicProcedure(ClusterCounterAdd.Info.Name, () => new ClusterCounterAdd(state),
                new DynamicProcedureOptions { Mode = DynamicMode.Affine, AffinityGroup = Group, Propagation = DynamicPropagation.Verbatim }, ClusterCounterAdd.Info);
            _ = register.NewDynamicProcedure(ClusterCounterGet.Info.Name, () => new ClusterCounterGet(state),
                new DynamicProcedureOptions { Mode = DynamicMode.Affine, AffinityGroup = Group }, ClusterCounterGet.Info);
            return state;
        }

        static string Run(IServer server, string command, params object[] args)
            => (string)server.Execute(0, command, args, CommandFlags.NoRedirect);

        /// <summary>The error a command fails with (the client rewords redirections it was told not to follow).</summary>
        static string RunExpectingError(IServer server, string command, params object[] args)
        {
            var ex = Assert.Throws<RedisServerException>(() => server.Execute(0, command, args, CommandFlags.NoRedirect));
            return ex.Message;
        }

        /// <summary>When the replica attaches, relative to the workload.</summary>
        public enum AttachPoint
        {
            /// <summary>Before the workload: everything arrives on the replication stream.</summary>
            BeforeWorkload,
            /// <summary>After the workload.</summary>
            AfterWorkload,
            /// <summary>After the workload and a checkpoint of the primary: the checkpoint carries the group state.</summary>
            AfterCheckpoint,
        }

        /// <summary>
        /// A replica follows a primary that runs dynamic procedures: effects of a keyed procedure, and verbatim
        /// invocations of a stateful affine procedure, wherever the replica attaches relative to the workload.
        /// </summary>
        [Test, Order(1), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterDynamicProcedureReplication([Values] AttachPoint attachPoint)
        {
            var attachFirst = attachPoint == AttachPoint.BeforeWorkload;
            const int primary = 0;
            const int replica = 1;

            var states = new ClusterCounterState[2];
            context.CreateInstances(2, disableObjects: false, enableAOF: true, beforeStart: (i, node) => states[i] = RegisterProcedures(node));
            context.CreateConnection();
            var replicaState = states[replica];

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

            if (attachFirst)
                Attach();

            // Keyed procedure with a late key, replicated by its effects
            ClassicAssert.AreEqual("OK", Run(primaryServer, "SET", "{a}router", "{a}target"));
            for (var i = 1; i <= 5; i++)
                ClassicAssert.AreEqual(i.ToString(), Run(primaryServer, "CRINCR", "{a}router"));

            // Stateful affine procedure, replicated verbatim
            ClassicAssert.AreEqual("3", Run(primaryServer, "CCNT.ADD", "{b}total", "3"));
            ClassicAssert.AreEqual("7", Run(primaryServer, "CCNT.ADD", "{b}total", "4"));
            ClassicAssert.AreEqual("10", Run(primaryServer, "CCNT.ADD", "{c}total", "10"));

            if (attachPoint == AttachPoint.AfterCheckpoint)
            {
                var lastSave = context.clusterTestUtils.LastSave(primary, context.logger);
                context.clusterTestUtils.Checkpoint(primary, context.logger);
                context.clusterTestUtils.WaitCheckpoint(primary, lastSave, context.logger);
            }

            if (!attachFirst)
                Attach();

            // More of both after the replica is attached
            ClassicAssert.AreEqual("6", Run(primaryServer, "CRINCR", "{a}router"));
            ClassicAssert.AreEqual("12", Run(primaryServer, "CCNT.ADD", "{b}total", "5"));

            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger);

            var replicaServer = context.clusterTestUtils.GetServer(replica);
            context.clusterTestUtils.ReadOnly(replica, context.logger);

            // Store contents
            ClassicAssert.AreEqual("6", Run(replicaServer, "GET", "{a}target"));
            ClassicAssert.AreEqual("12", Run(replicaServer, "GET", "{b}total"));
            ClassicAssert.AreEqual("10", Run(replicaServer, "GET", "{c}total"));

            // Group state on the replica, read through a read-only procedure the replica serves
            ClassicAssert.AreEqual("12", Run(replicaServer, "CCNT.GET", "{b}total"));
            ClassicAssert.AreEqual("10", Run(replicaServer, "CCNT.GET", "{c}total"));
            ClassicAssert.AreEqual(2, replicaState.Totals.Count);
            if (attachPoint == AttachPoint.AfterCheckpoint)
                ClassicAssert.AreEqual(1, replicaState.LoadCount, "group state should have arrived with the checkpoint");

            // A replica refuses procedures that write: redirected when a declared key is written, refused outright
            // when the declared keys are only read (the procedure is not flagged read-only)
            var error = RunExpectingError(replicaServer, "CCNT.ADD", "{b}total", "1");
            ClassicAssert.IsTrue(error.Contains("MOVED"), error);
            error = RunExpectingError(replicaServer, "CRINCR", "{a}router");
            ClassicAssert.IsTrue(error.Contains("read only replica"), error);

            ClassicAssert.AreEqual("6", Run(replicaServer, "GET", "{a}target"));
            ClassicAssert.AreEqual("12", Run(replicaServer, "CCNT.GET", "{b}total"));
        }

        /// <summary>
        /// Slot verification: a declared key the node does not own redirects before the procedure runs; a late key in
        /// another slot ends the invocation with CROSSSLOT, with nothing written.
        /// </summary>
        [Test, Order(2), CancelAfter(TestTimeout)]
        [Category("REPLICATION")]
        public void ClusterDynamicProcedureSlotVerification()
        {
            context.CreateInstances(2, disableObjects: false, enableAOF: true, beforeStart: (_, node) => RegisterProcedures(node));
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(0, [(0, 8191)], addslot: true, logger: context.logger);
            _ = context.clusterTestUtils.AddDelSlotsRange(1, [(8192, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(0, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(1, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0, logger: context.logger);

            // Two tags in different slots of node 0, and one in a slot of node 1
            string low = null, low2 = null, high = null;
            for (var i = 0; low == null || low2 == null || high == null; i++)
            {
                var tag = $"{{t{i}}}";
                var slot = ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(tag + "x"));
                if (slot >= 8192)
                    high ??= tag;
                else if (low == null)
                    low = tag;
                else if (slot != ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(low + "x")))
                    low2 ??= tag;
            }

            var node0 = context.clusterTestUtils.GetServer(0);
            var node1 = context.clusterTestUtils.GetServer(1);

            // Same slot: runs
            ClassicAssert.AreEqual("OK", Run(node0, "SET", low + "router", low + "target"));
            ClassicAssert.AreEqual("1", Run(node0, "CRINCR", low + "router"));
            ClassicAssert.AreEqual("5", Run(node0, "CCNT.ADD", low + "total", "5"));
            ClassicAssert.AreEqual("9", Run(node1, "CCNT.ADD", high + "total", "9"));

            // Declared key owned by the other node: redirected at dispatch
            var error = RunExpectingError(node1, "CRINCR", low + "router");
            ClassicAssert.IsTrue(error.Contains("MOVED"), error);
            error = RunExpectingError(node0, "CCNT.ADD", high + "total", "1");
            ClassicAssert.IsTrue(error.Contains("MOVED"), error);
            error = RunExpectingError(node0, "CCNT.GET", high + "total");
            ClassicAssert.IsTrue(error.Contains("MOVED"), error);

            // Late key in another slot of the same node: CROSSSLOT, and nothing is written
            ClassicAssert.AreEqual("OK", Run(node0, "SET", low + "router2", low2 + "target"));
            error = RunExpectingError(node0, "CRINCR", low + "router2");
            ClassicAssert.IsTrue(error.Contains("CROSSSLOT"), error);
            ClassicAssert.IsNull(Run(node0, "GET", low2 + "target"));

            // Late key in a slot of the other node: also refused
            ClassicAssert.AreEqual("OK", Run(node0, "SET", low + "router3", high + "target"));
            error = RunExpectingError(node0, "CRINCR", low + "router3");
            ClassicAssert.IsTrue(error.Contains("CROSSSLOT") || error.Contains("MOVED"), error);
            ClassicAssert.IsNull(Run(node1, "GET", high + "target"));

            // The session is still usable and state is intact
            ClassicAssert.AreEqual("2", Run(node0, "CRINCR", low + "router"));
            ClassicAssert.AreEqual("5", Run(node0, "CCNT.GET", low + "total"));
        }
    }
}