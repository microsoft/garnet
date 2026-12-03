// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Garnet.test.cluster
{
    /// <summary>
    /// Two-node reproduction of issue #2443: a replica is killed and restarted, promoted by a default CLUSTER FAILOVER,
    /// and the old primary attaches to it as a replica. Both nodes then hold the same replicated history, so their AOF
    /// files must hold the same bytes at every address that both have committed.
    /// </summary>
    [TestFixture, NonParallelizable]
    public class ReplicaRestartFailoverRecoveryTests : TestBase
    {
        const int KeyLength = 16;
        const int KeyCount = 100;

        ClusterTestContext context;
        readonly List<string> aofTrace = [];

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup([]);
        }

        [TearDown]
        public void TearDown() => context.TearDown();

        [Test, CancelAfter(240_000)]
        public void FailoverAttachKeepsOldPrimaryAofIdenticalToNewPrimary([Values] bool diskless)
        {
            // Configuration of the issue: AOF with commit wait, --recover, no periodic checkpoints, FileStream device
            context.CreateInstances(
                2,
                tryRecover: true,
                enableDisklessSync: diskless,
                enableAOF: true,
                lowMemory: true,
                memorySize: "64m",
                pageSize: "1m",
                AofMemorySize: "8m",
                AofPageSize: "2m",
                CommitFrequencyMs: 0,
                deviceType: DeviceType.FileStream,
                clusterReplicationReestablishmentTimeout: 5);

            // CreateInstances has no aof-commit-wait parameter, so restart the fresh nodes with it enabled
            for (var i = 0; i < 2; i++)
            {
                context.ShutdownNode(i);
                context.nodeOptions[i].WaitForCommit = true;
                context.RestartNode(i);
            }

            context.CreateConnection();
            context.SimplePrimaryReplicaSetup();

            // Start primary, attach replica, write to the primary and wait for the replica to sync
            const int primary = 0, replica = 1;
            var primaryId = context.clusterTestUtils.GetNodeIdFromNode(primary, context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.ClusterReplicate(replica, primaryId, async: false, logger: context.logger));
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger, context.cts.Token);

            var beforeFailover = new Dictionary<string, int>();
            context.PopulatePrimary(ref beforeFailover, KeyLength, KeyCount, primary, randomSeed: 1);
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger, context.cts.Token);
            ClassicAssert.AreEqual(KeyCount, CountMatching(replica, beforeFailover), "Replica must hold the writes before it is killed");
            Record("primary written and replica synced", primary, replica);

            // Kill the replica and start it again; with --recover it synchronizes with its primary before serving
            context.ShutdownNode(replica);
            context.RestartNode(replica);
            context.CreateConnection();
            Assert.That(() => CountMatching(replica, beforeFailover), Is.EqualTo(KeyCount).After(60_000, 250),
                "Restarted replica must receive the primary's data");
            context.clusterTestUtils.WaitForReplicaAofSync(primary, replica, context.logger, context.cts.Token);

            // A checkpoint on the primary gives both nodes the same checkpoint history and version. After the failover the
            // old primary then keeps its checkpoint, replays its own AOF and resumes it at the new primary's tail.
            // A diskless attach never replays the local AOF, so the checkpoint is only taken for the disk-based sync.
            if (!diskless)
                context.clusterTestUtils.Checkpoint(primary, context.logger);
            Record("restarted replica synced", primary, replica);

            // Promote the replica with a default CLUSTER FAILOVER; the old primary attaches to it as a replica
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.ClusterFailover(replica, logger: context.logger));
            context.clusterTestUtils.WaitForFailoverCompleted(replica, context.logger);
            context.clusterTestUtils.WaitForPrimaryRole(replica, context.logger);
            Assert.That(() => (string)context.clusterTestUtils.RoleCommand((IPEndPoint)context.endpoints[primary]).Value,
                Is.EqualTo("slave").After(30_000, 250));
            context.clusterTestUtils.WaitForReplicaRecovery(primary, context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(replica, primary, context.logger, context.cts.Token);
            Record("failover completed", replica, primary);

            // Writes to the new primary stream into the old primary's AOF
            var afterFailover = new Dictionary<string, int>();
            // Distinct seeds keep the two key sets disjoint; the test context otherwise restarts the generator on reconnect
            context.PopulatePrimary(ref afterFailover, KeyLength, KeyCount, replica, randomSeed: 2);
            context.clusterTestUtils.WaitForReplicaAofSync(replica, primary, context.logger, context.cts.Token);
            ClassicAssert.AreEqual(KeyCount, CountMatching(primary, afterFailover), "Old primary must apply the new primary's writes");

            // Wait until every record both nodes hold is committed to their AOF files
            Assert.That(() => AllCommitted(replica) && AllCommitted(primary), Is.True.After(30_000, 250));
            Record("post-failover writes committed", replica, primary);

            // Both AOFs hold the same replicated history, so their files must agree over the committed range both cover
            var newPrimaryInfo = context.clusterTestUtils.GetPersistenceInfo(replica, context.logger);
            var oldPrimaryInfo = context.clusterTestUtils.GetPersistenceInfo(primary, context.logger);
            var from = Math.Max(newPrimaryInfo.BeginAddress[0], oldPrimaryInfo.BeginAddress[0]);
            var until = Math.Min(newPrimaryInfo.CommittedUntilAddress[0], oldPrimaryInfo.CommittedUntilAddress[0]);
            ClassicAssert.Greater(until, from, "There must be a committed range common to both AOFs");

            var newPrimaryBytes = ReadAof(replica, from, until);
            var oldPrimaryBytes = ReadAof(primary, from, until);
            var differing = Enumerable.Range(0, newPrimaryBytes.Length).Where(i => newPrimaryBytes[i] != oldPrimaryBytes[i]).ToArray();
            var diagnostics = differing.Length == 0
                ? string.Empty
                : $"AOF files differ in {differing.Length} bytes between addresses {from + differing[0]} and {from + differing[^1]} of the common range [{from}, {until}){Environment.NewLine}{string.Join(Environment.NewLine, aofTrace)}";
            ClassicAssert.IsEmpty(differing, diagnostics);
        }

        bool AllCommitted(int node)
        {
            var info = context.clusterTestUtils.GetPersistenceInfo(node, context.logger);
            return info.CommittedUntilAddress[0] >= info.TailAddress[0];
        }

        // Reads the AOF file bytes for the logical address range [from, until); the log's first segment starts at address 0
        byte[] ReadAof(int node, long from, long until)
        {
            var aofDirectory = Path.Combine(context.nodeOptions[node].AppendOnlyFileBaseDirectory, GarnetServerOptions.GetAppendOnlyFileDirectoryName(0));
            var file = Directory.GetFiles(aofDirectory, "aof.log*").Single();
            using var stream = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            var bytes = new byte[until - from];
            stream.Seek(from, SeekOrigin.Begin);
            stream.ReadExactly(bytes);
            return bytes;
        }

        // Records the role, replication offset, and AOF addresses of the given nodes at a point of the workflow
        void Record(string stage, params int[] nodes)
        {
            foreach (var node in nodes)
            {
                string state;
                try
                {
                    var items = context.clusterTestUtils.GetReplicationInfo(node,
                        [ReplicationInfoItem.ROLE, ReplicationInfoItem.REPLICATION_OFFSET, ReplicationInfoItem.PRIMARY_REPLID],
                        context.logger);
                    state = string.Join(' ', items.Select(i => $"{i.Item1}={i.Item2}"));
                    var p = context.clusterTestUtils.GetPersistenceInfo(node, context.logger);
                    state += $" AofBegin={p.BeginAddress} AofTail={p.TailAddress} CommittedBegin={p.CommittedBeginAddress} CommittedUntil={p.CommittedUntilAddress} FlushedUntil={p.FlushedUntilAddress}";
                }
                catch (Exception e)
                {
                    state = $"unavailable ({e.GetType().Name})";
                }

                var line = $"[{stage}] node{node}: {state}";
                aofTrace.Add(line);
                TestContext.Progress.WriteLine(line);
            }
        }

        // Counts the keys whose value on the node matches the expected value; a node that cannot serve reads yet counts as zero
        int CountMatching(int nodeIndex, Dictionary<string, int> expected)
        {
            var endpoint = (IPEndPoint)context.endpoints[nodeIndex];
            try
            {
                var isReplica = (string)context.clusterTestUtils.RoleCommand(endpoint).Value == "slave";
                if (isReplica)
                    context.clusterTestUtils.Execute(endpoint, "READONLY", []);

                return expected.Count(kv => (string)context.clusterTestUtils.Execute(endpoint, "GET", [kv.Key]) == kv.Value.ToString());
            }
            catch (Exception)
            {
                return 0;
            }
        }
    }
}