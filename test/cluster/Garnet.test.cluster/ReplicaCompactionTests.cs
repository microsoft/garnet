// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using Garnet.server;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Garnet.test.cluster
{
    /// <summary>
    /// Compaction on a replica, which runs at the checkpoint that the replica takes when it replays its primary's checkpoint.
    /// </summary>
    [TestFixture, NonParallelizable]
    public class ReplicaCompactionTests : TestBase
    {
        ClusterTestContext context;

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup([]);
        }

        [TearDown]
        public void TearDown() => context?.TearDown();

        /// <summary>
        /// A primary's compaction drops keys whose expiration has passed. A replica's compaction copies them, because a replica expires a key only
        /// as its primary's log directs, except a Vector Set, which it drops as its primary does.
        /// </summary>
        [Test]
        [Category("REPLICATION")]
        public void ReplicaCompactionKeepsExpiredKeysOtherThanVectorSets()
        {
            const int PrimaryIndex = 0;
            const int ReplicaIndex = 1;

            // One segment of 64 KB: a checkpoint compacts once the log exceeds it, and then compacts all of it below ReadOnlyAddress
            context.CreateInstances(2, enableAOF: true, lowMemory: true, memorySize: "1m", pageSize: "4k", segmentSize: "64k",
                compactionType: LogCompactionType.Lookup);
            context.CreateConnection();
            _ = context.clusterTestUtils.SimpleSetupCluster(1, 1, logger: context.logger);
            foreach (var nodeIndex in new[] { PrimaryIndex, ReplicaIndex })
                ClassicAssert.AreEqual("OK", (string)context.clusterTestUtils.GetServer(nodeIndex).Execute("CONFIG", "SET", "compaction-max-segments", "1"));

            string[] liveKeys = ["live:string", "live:string:ttl"];
            string[] expiredKeys = ["expired:string", "expired:hash"];
            const string ExpiredVectorSet = "expired:vectorset";

            var primary = context.clusterTestUtils.GetServer(PrimaryIndex);
            ClassicAssert.AreEqual("OK", (string)primary.Execute("SET", "live:string", "value"));
            ClassicAssert.AreEqual("OK", (string)primary.Execute("SET", "live:string:ttl", "value", "EX", "3600"));

            // Fill more than the one segment that compaction keeps
            var filler = new string('x', 256);
            for (var i = 0; i < 400; i++)
                ClassicAssert.AreEqual("OK", (string)primary.Execute("SET", $"filler:{i}", filler));

            ClassicAssert.AreEqual("OK", (string)primary.Execute("SET", "expired:string", "value", "PX", "200"));
            ClassicAssert.AreEqual(1, (int)primary.Execute("HSET", "expired:hash", "field", "value"));
            ClassicAssert.AreEqual(1, (int)primary.Execute("PEXPIRE", "expired:hash", "200"));
            ClassicAssert.AreEqual(1, (int)primary.Execute("VADD", ExpiredVectorSet, "VALUES", "3", "1", "2", "3", "member", "NOQUANT"));
            ClassicAssert.AreEqual(1, (int)primary.Execute("PEXPIRE", ExpiredVectorSet, "200"));
            var expiresAt = DateTime.UtcNow + TimeSpan.FromMilliseconds(200);

            context.clusterTestUtils.WaitForReplicaAofSync(PrimaryIndex, ReplicaIndex, context.logger);
            context.nodes[ReplicaIndex].Provider.StoreWrapper.DefaultDatabase.VectorManager.WaitForQuiescence();

            // Put every record on disk, below ReadOnlyAddress, on both nodes, and then let the short expirations pass
            var primaryLog = context.nodes[PrimaryIndex].Provider.StoreWrapper.store.Log;
            var replicaLog = context.nodes[ReplicaIndex].Provider.StoreWrapper.store.Log;
            primaryLog.FlushAndEvict(wait: true);
            replicaLog.FlushAndEvict(wait: true);
            var primaryTail = primaryLog.TailAddress;
            var replicaTail = replicaLog.TailAddress;
            var untilExpired = expiresAt + TimeSpan.FromMilliseconds(100) - DateTime.UtcNow;
            if (untilExpired > TimeSpan.Zero)
                Thread.Sleep(untilExpired);

            var replicaLastSave = context.clusterTestUtils.LastSave(ReplicaIndex, context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(ReplicaIndex, replicaLastSave);
            context.clusterTestUtils.Checkpoint(PrimaryIndex, context.logger);
            context.clusterTestUtils.WaitCheckpoint(ReplicaIndex, replicaLastSave, context.logger);

            // Each node compacted its whole log, so all that is left of it is its compaction's copies
            Assert.That(primaryLog.BeginAddress, Is.GreaterThanOrEqualTo(primaryTail), "The primary did not compact its log");
            Assert.That(replicaLog.BeginAddress, Is.GreaterThanOrEqualTo(replicaTail), "The replica did not compact its log");
            Assert.That(CopiedKeys(PrimaryIndex), Is.EquivalentTo(liveKeys), "The primary's compaction copied the wrong keys");
            Assert.That(CopiedKeys(ReplicaIndex), Is.EquivalentTo(liveKeys.Concat(expiredKeys)), "The replica's compaction copied the wrong keys");

            List<string> CopiedKeys(int nodeIndex)
            {
                var log = context.nodes[nodeIndex].Provider.StoreWrapper.store.Log;
                var keys = new List<string>();
                using var iter = log.Scan(log.BeginAddress, log.TailAddress);
                while (iter.GetNext())
                {
                    var key = Encoding.UTF8.GetString(iter.Key);
                    if (!iter.Info.Tombstone && (key.StartsWith("live:", StringComparison.Ordinal) || key.StartsWith("expired:", StringComparison.Ordinal)))
                        keys.Add(key);
                }
                return keys;
            }
        }

        /// <summary>
        /// A replica replays a Vector Set's rename by copying its own index record to the new key. Renaming a Vector Set whose index record is on disk
        /// sets the flag that suppresses cleanup on a copy of that record at the tail, and leaves the record on disk unflagged. The replica's
        /// compaction of that record under the old key must not release the context, which the Vector Set keeps under its new key.
        /// </summary>
        [Test]
        [Category("REPLICATION")]
        public void ReplicaCompactionKeepsRenamedVectorSet()
        {
            const int PrimaryIndex = 0;
            const int ReplicaIndex = 1;
            const string OldKey = "{vectorset}before";
            const string NewKey = "{vectorset}after";

            // One segment of 64 KB: a checkpoint compacts once the log exceeds it, and then compacts all of it below ReadOnlyAddress
            context.CreateInstances(2, enableAOF: true, lowMemory: true, memorySize: "1m", pageSize: "4k", segmentSize: "64k",
                compactionType: LogCompactionType.Lookup);
            context.CreateConnection();
            _ = context.clusterTestUtils.SimpleSetupCluster(1, 1, logger: context.logger);
            foreach (var nodeIndex in new[] { PrimaryIndex, ReplicaIndex })
                ClassicAssert.AreEqual("OK", (string)context.clusterTestUtils.GetServer(nodeIndex).Execute("CONFIG", "SET", "compaction-max-segments", "1"));

            var primary = context.clusterTestUtils.GetServer(PrimaryIndex);
            ClassicAssert.AreEqual(1, (int)primary.Execute("VADD", OldKey, "VALUES", "3", "1", "2", "3", "member", "NOQUANT"));

            // Fill more than the one segment that compaction keeps
            var filler = new string('x', 256);
            for (var i = 0; i < 400; i++)
                ClassicAssert.AreEqual("OK", (string)primary.Execute("SET", $"filler:{i}", filler));

            context.clusterTestUtils.WaitForReplicaAofSync(PrimaryIndex, ReplicaIndex, context.logger);
            var replicaVectorManager = context.nodes[ReplicaIndex].Provider.StoreWrapper.DefaultDatabase.VectorManager;
            replicaVectorManager.WaitForQuiescence();

            // Put every record on disk, below ReadOnlyAddress, on both nodes; the rename then writes above it
            context.nodes[PrimaryIndex].Provider.StoreWrapper.store.Log.FlushAndEvict(wait: true);
            var replicaLog = context.nodes[ReplicaIndex].Provider.StoreWrapper.store.Log;
            replicaLog.FlushAndEvict(wait: true);
            var replicaTail = replicaLog.TailAddress;

            ClassicAssert.AreEqual("OK", (string)primary.Execute("RENAME", OldKey, NewKey));
            context.clusterTestUtils.WaitForReplicaAofSync(PrimaryIndex, ReplicaIndex, context.logger);
            var replicaContext = GetVectorSetContext(ReplicaIndex, NewKey);

            var replicaLastSave = context.clusterTestUtils.LastSave(ReplicaIndex, context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(ReplicaIndex, replicaLastSave);
            context.clusterTestUtils.Checkpoint(PrimaryIndex, context.logger);
            context.clusterTestUtils.WaitCheckpoint(ReplicaIndex, replicaLastSave, context.logger);
            replicaVectorManager.WaitForQuiescence();

            Assert.That(replicaLog.BeginAddress, Is.GreaterThanOrEqualTo(replicaTail), "The replica did not compact its log");
            replicaVectorManager.GetContextState(replicaContext, out var inUse, out var cleaningUp, out _);
            Assert.That(inUse && !cleaningUp, Is.True, "The replica released the renamed Vector Set's context");

            var replicaEndPoint = context.clusterTestUtils.GetEndPoint(ReplicaIndex);
            ClassicAssert.AreEqual("OK", (string)context.clusterTestUtils.Execute(replicaEndPoint, "READONLY", []));
            var embedding = (string[])context.clusterTestUtils.Execute(replicaEndPoint, "VEMB", [NewKey, "member"]);
            CollectionAssert.AreEqual(new[] { 1f, 2f, 3f }, embedding.Select(float.Parse).ToArray());
        }

        /// <summary>
        /// The first context of the Vector Set at <paramref name="key"/> on node <paramref name="nodeIndex"/>.
        /// </summary>
        private unsafe ulong GetVectorSetContext(int nodeIndex, string key)
        {
            var storeWrapper = context.nodes[nodeIndex].Provider.StoreWrapper;
            var keyBytes = Encoding.ASCII.GetBytes(key);
            fixed (byte* keyPtr = keyBytes)
                return storeWrapper.DefaultDatabase.VectorManager.GetNamespacesForKeys(storeWrapper, [PinnedSpanByte.FromPinnedPointer(keyPtr, keyBytes.Length)], []).Min();
        }
    }
}