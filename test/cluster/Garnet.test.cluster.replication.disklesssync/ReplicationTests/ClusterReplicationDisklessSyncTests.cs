// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Garnet.common;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.cluster
{
    [TestFixture]
    [NonParallelizable]
    public class ClusterReplicationDisklessSyncTests : TestBase
    {
        ClusterTestContext context;
        readonly int keyCount = 256;

        protected bool useTLS = false;
        protected bool asyncReplay = false;
        protected int sublogCount = 1;

        int timeout = (int)TimeSpan.FromSeconds(15).TotalSeconds;
        int testTimeout = (int)TimeSpan.FromSeconds(120).TotalSeconds;

        public Dictionary<string, LogLevel> monitorTests = new(){
            { "ClusterDisklessSyncFailover", LogLevel.Trace },
            { "ClusterDisklessSyncResetSyncManagerCts", LogLevel.Trace }
        };

        [SetUp]
        public virtual void Setup()
        {
            context = new ClusterTestContext();
            context.Setup(monitorTests, testTimeoutSeconds: testTimeout);
        }

        [TearDown]
        public virtual void TearDown()
        {
            context?.TearDown();
        }

        void PopulatePrimary(int primaryIndex, bool disableObjects, bool performRMW)
        {
            context.kvPairs = context.kvPairs ?? ([]);
            context.kvPairsObj = context.kvPairsObj ?? ([]);
            var addCount = 5;
            var keyLength = 16;
            var kvpairCount = keyCount;
            // New insert
            if (!performRMW)
                context.PopulatePrimary(ref context.kvPairs, keyLength, kvpairCount, primaryIndex: primaryIndex);
            else
                context.PopulatePrimaryRMW(ref context.kvPairs, keyLength, kvpairCount, primaryIndex: 0, addCount);

            if (!disableObjects)
                context.PopulatePrimaryWithObjects(ref context.kvPairsObj, keyLength, kvpairCount, primaryIndex: primaryIndex);
        }

        void Validate(int primaryIndex, int replicaIndex, bool disableObjects)
        {
            // Validate replica data
            context.ValidateKVCollectionAgainstReplica(ref context.kvPairs, replicaIndex: replicaIndex, primaryIndex: primaryIndex);
            if (disableObjects)
                context.ValidateNodeObjects(ref context.kvPairsObj, replicaIndex);
        }

        void ResetAndReAttach(int replicaIndex, int primaryIndex, bool soft)
        {
            // Soft reset replica
            _ = context.clusterTestUtils.ClusterReset(replicaIndex, soft: soft, expiry: 1, logger: context.logger);
            context.clusterTestUtils.BumpEpoch(replicaIndex, logger: context.logger);
            // Re-introduce node after reset
            while (!context.clusterTestUtils.IsKnown(replicaIndex, primaryIndex, logger: context.logger))
            {
                ClusterTestUtils.BackOff(cancellationToken: context.cts.Token);
                context.clusterTestUtils.Meet(replicaIndex, primaryIndex, logger: context.logger);
            }
        }

        void Failover(int replicaIndex, string option = null)
        {
            _ = context.clusterTestUtils.ClusterFailover(replicaIndex, option, logger: context.logger);

            // The primary role is visible before recovery finishes and slots can serve writes.
            context.clusterTestUtils.WaitForFailoverCompleted(replicaIndex, context.logger);
            context.clusterTestUtils.WaitForPrimaryRole(replicaIndex, context.logger);
        }

        // Deterministic field value so a huge hash can be verified without holding every value in memory.
        static byte[] MakeHashFieldBytes(int fieldIndex, int size)
        {
            var v = new byte[size];
            var seed = (byte)(fieldIndex * 131 + 7);
            for (var j = 0; j < size; j++)
                v[j] = (byte)(seed + j);
            return v;
        }

        [Test, Order(101)]
        [Category("REPLICATION")]
        [Explicit("Heavy: builds up to a >6 GB hash object (needs ~20 GB RAM); run on demand. Exercises diskless-sync object streaming past the 2 GB (int-overflow) boundary.")]
        public void ClusterDisklessSyncHugeObjectChunked(
            [Values(1024L * 1024 * 1024, 6L * 1024 * 1024 * 1024)] long targetBytes)
        {
            const int fieldSize = 16 * 1024 * 1024;              // 16 MB per field
            var fieldCount = (int)(targetBytes / fieldSize);
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaIndex = 1;
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, useTLS: useTLS, enableDisklessSync: true,
                timeout: timeout, sublogCount: sublogCount, memorySize: "16g", AofPageSize: "64m", AofMemorySize: "256m");
            context.CreateConnection(useTLS: useTLS);

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Build a large hash on the primary (a single object far larger than the send buffer, and at 6 GB past int.MaxValue).
            var key = "hugehash";
            var db = context.clusterTestUtils.GetDatabase();
            for (var i = 0; i < fieldCount; i++)
                db.HashSet(key, "f" + i, MakeHashFieldBytes(i, fieldSize));
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));

            // Full diskless sync streams the object to the replica as chunks.
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);

            // Promote the replica so routed reads hit it, then verify it received the whole object.
            Failover(replicaIndex);
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));
            for (var i = 0; i < fieldCount; i++)
                ClassicAssert.AreEqual(MakeHashFieldBytes(i, fieldSize), (byte[])db.HashGet(key, "f" + i), $"field f{i}");
        }

        /// <summary>
        /// Attach empty replica after primary has been populated with some data
        /// </summary>
        /// <param name="disableObjects"></param>
        /// <param name="performRMW"></param>
        [Test, Order(1)]
        [Category("REPLICATION")]
        public void ClusterEmptyReplicaDisklessSync([Values] bool disableObjects, [Values] bool performRMW, [Values] bool prePopulate)
        {
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaIndex = 1;
            context.CreateInstances(nodes_count, disableObjects: disableObjects, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to future replica
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            // Ensure node is known
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Populate Primary
            if (prePopulate) PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Attach sync session
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Populate Primary
            if (!prePopulate) PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Wait for replica to catch up
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);

            // Validate replica data
            Validate(primaryIndex, replicaIndex, disableObjects);
        }

        [Test]
        [Category("REPLICATION")]
        public void ClusterDisklessSnapshotPreservesEtag([Values] bool expiry, [Values(32, 8192)] int valueLength)
        {
            const int primaryIndex = 0;
            const int replicaIndex = 1;
            context.CreateInstances(2, enableAOF: true, useTLS: useTLS, enableDisklessSync: true,
                timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);
            context.clusterTestUtils.MeetAndAssignSlots(primaryIndex, 2, context.logger);
            IServer primary = context.clusterTestUtils.GetServer(primaryIndex);
            const string key = "{etag-snapshot}key";
            string value = new('v', valueLength);
            primary.Execute(0, "SETWITHETAG", [key, "first"]);
            primary.Execute(0, "SETWITHETAG", [key, "second"]);
            primary.Execute(0, "SETWITHETAG", expiry ? [key, value, "EX", 300] : [key, value]);
            long expiration = (long)primary.Execute(0, "PEXPIRETIME", [key]);

            _ = context.clusterTestUtils.ClusterReplicate(replicaIndex, primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
            IServer replica = context.clusterTestUtils.GetServer(replicaIndex);
            RedisResult[] imported = (RedisResult[])replica.Execute(0, "GETWITHETAG", [key], CommandFlags.NoRedirect);
            Assert.That((long)imported[0], Is.EqualTo(3));
            Assert.That((string)imported[1], Is.EqualTo(value));
            Assert.That((long)replica.Execute(0, "PEXPIRETIME", [key], CommandFlags.NoRedirect), Is.EqualTo(expiration));

            Failover(replicaIndex);
            RedisResult[] stale = (RedisResult[])replica.Execute(0, "SETIFMATCH", [key, "stale", 2]);
            Assert.That((long)stale[0], Is.EqualTo(3));
            Assert.That((string)stale[1], Is.EqualTo(value));
            RedisResult[] matching = (RedisResult[])replica.Execute(0, "SETIFMATCH", [key, "updated", 3]);
            Assert.That((long)matching[0], Is.EqualTo(4));
            Assert.That(matching[1].IsNull, Is.True);
        }

        [Test]
        [Category("REPLICATION")]
        public void ClusterDisklessCheckpointDoesNotWriteToAof()
        {
            ClusterTestUtils.IgnoreIfExceptionInjectionDisabled();
            const int primaryIndex = 0;
            const int replicaIndex = 1;
            const ExceptionInjectionType pause = ExceptionInjectionType.Replication_Pause_Before_Diskless_Snapshot_Recovery;
            context.CreateInstances(2, disableObjects: true, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);
            context.clusterTestUtils.MeetAndAssignSlots(primaryIndex, 2, context.logger);
            PopulatePrimary(primaryIndex, disableObjects: true, performRMW: false);

            var initialTail = context.GetAofTailAddress(replicaIndex);
            using (ExceptionInjectionHelper.EnabledScope(pause))
            {
                _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, async: true, logger: context.logger);
                ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(TimeSpan.FromSeconds(timeout)).GetAwaiter().GetResult();
                ClassicAssert.AreEqual(initialTail, context.GetAofTailAddress(replicaIndex), "The entire checkpoint must arrive without appending to the replica AOF");

                // ResetAndWait clears the flag on arrival; re-enabling it releases recovery.
                ExceptionInjectionHelper.EnableException(pause);
                context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
                Validate(primaryIndex, replicaIndex, disableObjects: true);
            }
        }

        /// <summary>
        /// Full diskless sync of records larger than the replication send buffer (2 &lt;&lt; AofPageSizeBits), which exercises the
        /// chunked (MigrationRecordSpanType.ChunkedLogRecord) streaming path: DiskLogRecord.Serialize streams each large record
        /// as chunks and the replica reassembles and deserializes them.
        /// </summary>
        [Test, Order(20)]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncLargeValuesChunked()
        {
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaIndex = 1;
            // Small AOF page size => small replication send buffer (2 << AofPageSizeBits => 64 KB here). A single command's AOF
            // entry must fit the AOF page, so we build one large set incrementally (small SADD batches); the resulting object is
            // far larger than the send buffer and is streamed via the chunked path during the full diskless sync.
            context.CreateInstances(nodes_count, disableObjects: false, enableAOF: true, useTLS: useTLS, enableDisklessSync: true,
                timeout: timeout, sublogCount: sublogCount, pageSize: "16k", AofPageSize: "32k", memorySize: "1m", lowMemory: true);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to the future replica.
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Build a large set with a few larger SADD batches (each batch's AOF entry still fits the 32 KB AOF page). 30000
            // members => a ~100 KB object, well beyond the 64 KB send buffer.
            var setKey = "largeset";
            var allMembers = new HashSet<int>();
            for (var batch = 0; batch < 15; batch++)
            {
                var b = new List<int>();
                for (var j = 0; j < 2000; j++)
                {
                    var v = batch * 2000 + j;
                    b.Add(v);
                    _ = allMembers.Add(v);
                }
                context.clusterTestUtils.Sadd(primaryIndex, setKey, b, context.logger);
            }

            // Attach the replica => full diskless sync streams the snapshot, chunking the large set object.
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);

            // Validate the replica received the large set through the chunked path.
            var result = context.clusterTestUtils.Smembers(replicaIndex, setKey, context.logger);
            while (result.Count != allMembers.Count)
            {
                ClusterTestUtils.BackOff(cancellationToken: context.cts.Token);
                result = context.clusterTestUtils.Smembers(replicaIndex, setKey, context.logger);
            }
            ClassicAssert.IsTrue(result.ToHashSet().SetEquals(allMembers));
        }
        /// <summary>
        /// Re-attach replica on disconnect after it has received some amount of data.
        /// The replica should replay only the portion it missed without doing a full sync,
        /// unless force full sync by setting the full sync AOF threshold to a very low value (1k).
        /// </summary>
        /// <param name="disableObjects"></param>
        /// <param name="performRMW"></param>
        [Test, Order(2)]
        [Category("REPLICATION")]
        public void ClusterAofReplayDisklessSync([Values] bool disableObjects, [Values] bool performRMW, [Values] bool forceFullSync)
        {
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaIndex = 1;
            context.CreateInstances(nodes_count, disableObjects: disableObjects, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, replicaDisklessSyncFullSyncAofThreshold: forceFullSync ? "1k" : string.Empty, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to future replica
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            // Ensure node is known
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            // Attach sync session
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Wait for replica to catch up
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);

            // Populate Primary
            PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Validate replica data
            Validate(primaryIndex, replicaIndex, disableObjects);

            // Reset and re-attach replica as primary
            ResetAndReAttach(replicaIndex, primaryIndex, soft: true);

            // Populate Primary (ahead of replica)
            PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Re-attach sync session
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Validate replica data
            Validate(primaryIndex, replicaIndex, disableObjects);

            // Wait for replica to catch up
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
        }

        /// <summary>
        /// Attach one replica and populate it with data through primary.
        /// Disconnect replica and attach a new empty replica.
        /// Populate new replica with more data
        /// Re-attach disconnected replica.
        /// This should perform a full sync when the old replica is attach because primary will be in version v
        /// (because of syncing with new empty replica) and old replica will be in version v - 1.
        /// </summary>
        /// <param name="disableObjects"></param>
        /// <param name="performRMW"></param>
        [Test, Order(3)]
        [Category("REPLICATION")]
        public void ClusterDBVersionAlignmentDisklessSync([Values] bool disableObjects, [Values] bool performRMW)
        {
            var nodes_count = 3;
            var primaryIndex = 0;
            var replicaOneIndex = 1;
            var replicaTwoIndex = 2;
            context.CreateInstances(nodes_count, disableObjects: disableObjects, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to future replica
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaOneIndex, replicaOneIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaTwoIndex, replicaTwoIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaOneIndex, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaTwoIndex, logger: context.logger);

            // Ensure node everybody knowns everybody
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaOneIndex, primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaTwoIndex, primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaTwoIndex, replicaOneIndex, logger: context.logger);

            // Populate Primary
            PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Attach first replica
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaOneIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Wait for replica to catch up
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaOneIndex, logger: context.logger);

            // Validate first replica data
            Validate(primaryIndex, replicaOneIndex, disableObjects);

            // Validate db version
            var primaryVersion = context.clusterTestUtils.GetStoreCurrentVersion(primaryIndex, logger: context.logger);
            var replicaOneVersion = context.clusterTestUtils.GetStoreCurrentVersion(replicaOneIndex, logger: context.logger);

            // Versions increase per scan and we have only a single store which takes a single scan regardless of 'disableObjects' setting
            var expectedVersion1 = 2;
            ClassicAssert.AreEqual(expectedVersion1, primaryVersion);
            ClassicAssert.AreEqual(primaryVersion, replicaOneVersion);

            // Reset and re-attach replica as primary
            ResetAndReAttach(replicaOneIndex, primaryIndex, soft: true);

            // Attach second replica
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaTwoIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Populate primary with more data
            PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Wait for replica to catch up
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaTwoIndex, logger: context.logger);

            // Validate second replica data
            Validate(primaryIndex, replicaTwoIndex, disableObjects);

            // Validate db version
            primaryVersion = context.clusterTestUtils.GetStoreCurrentVersion(primaryIndex, logger: context.logger);
            replicaOneVersion = context.clusterTestUtils.GetStoreCurrentVersion(replicaOneIndex, logger: context.logger);
            var replicaTwoVersion = context.clusterTestUtils.GetStoreCurrentVersion(replicaTwoIndex, logger: context.logger);

            // With unified store we have only a single scan so a single increment regardless of 'disableObjects' setting
            var expectedVersion2 = 3;
            ClassicAssert.AreEqual(expectedVersion2, primaryVersion);
            ClassicAssert.AreEqual(primaryVersion, replicaTwoVersion);
            ClassicAssert.AreEqual(expectedVersion1, replicaOneVersion);

            // Re-attach first replica
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaOneIndex, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Validate second replica data
            Validate(primaryIndex, replicaOneIndex, disableObjects);

            primaryVersion = context.clusterTestUtils.GetStoreCurrentVersion(primaryIndex, logger: context.logger);
            replicaOneVersion = context.clusterTestUtils.GetStoreCurrentVersion(replicaOneIndex, logger: context.logger);
            replicaTwoVersion = context.clusterTestUtils.GetStoreCurrentVersion(replicaTwoIndex, logger: context.logger);

            // With unified store we have only a single scan so a single increment regardless of 'disableObjects' setting
            var expectedVersion3 = 4;
            ClassicAssert.AreEqual(expectedVersion3, primaryVersion);
            ClassicAssert.AreEqual(primaryVersion, replicaOneVersion);
            ClassicAssert.AreEqual(primaryVersion, replicaTwoVersion);
        }

        [Test, Order(4)]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncParallelAttach([Values] bool disableObjects, [Values] bool performRMW)
        {
            var nodes_count = 4;
            var primaryIndex = 0;
            var replicaOneIndex = 1;
            var replicaTwoIndex = 2;
            var replicaThreeIndex = 3;
            context.CreateInstances(nodes_count, disableObjects: disableObjects, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to future replica
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaOneIndex, replicaOneIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaTwoIndex, replicaTwoIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaThreeIndex, replicaThreeIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaOneIndex, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaTwoIndex, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaThreeIndex, logger: context.logger);

            // Ensure node everybody knowns everybody
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaOneIndex, primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaTwoIndex, primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaThreeIndex, primaryIndex, logger: context.logger);

            // Populate Primary
            for (var i = 0; i < 5; i++)
                PopulatePrimary(primaryIndex, disableObjects, performRMW);

            // Attach all replicas
            for (var replica = 1; replica < nodes_count; replica++)
                _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replica, primaryNodeIndex: primaryIndex, logger: context.logger);

            // Validate all replicas
            for (var replica = 1; replica < nodes_count; replica++)
                Validate(primaryIndex, replica, disableObjects);
        }

        [Test, Order(5)]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncFailover([Values] bool disableObjects, [Values] bool performRMW)
        {
            var nodes_count = 3;
            var primary = 0;
            var replicaOne = 1;
            var replicaTwo = 2;
            var populateIter = 1;

            int[] nOffsets = [primary, replicaOne, replicaTwo];

            context.CreateInstances(nodes_count, disableObjects: disableObjects, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            // Setup primary and introduce it to future replica
            _ = context.clusterTestUtils.AddDelSlotsRange(nOffsets[primary], [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(nOffsets[primary], nOffsets[primary] + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(nOffsets[replicaOne], nOffsets[replicaOne] + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(nOffsets[replicaTwo], nOffsets[replicaTwo] + 1, logger: context.logger);
            context.clusterTestUtils.Meet(nOffsets[primary], nOffsets[replicaOne], logger: context.logger);
            context.clusterTestUtils.Meet(nOffsets[primary], nOffsets[replicaTwo], logger: context.logger);

            context.clusterTestUtils.WaitUntilNodeIsKnown(nOffsets[primary], nOffsets[replicaOne], logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(nOffsets[replicaOne], nOffsets[replicaTwo], logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(nOffsets[replicaTwo], nOffsets[primary], logger: context.logger);

            // Populate Primary
            for (var i = 0; i < populateIter; i++)
                PopulatePrimary(nOffsets[primary], disableObjects, performRMW);

            // Attach replicas
            for (var replica = 1; replica < nodes_count; replica++)
                _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replica, primaryNodeIndex: nOffsets[primary], logger: context.logger);

            // Wait for replica to catch up
            for (var replica = 1; replica < nodes_count; replica++)
                context.clusterTestUtils.WaitForReplicaAofSync(nOffsets[primary], nOffsets[replica], logger: context.logger);

            // Validate all replicas
            for (var replica = 1; replica < nodes_count; replica++)
                Validate(nOffsets[primary], nOffsets[replica], disableObjects);

            // Perform failover and promote replica one
            Failover(nOffsets[replicaOne]);
            (nOffsets[replicaOne], nOffsets[primary]) = (nOffsets[primary], nOffsets[replicaOne]);

            // Wait for replica to catch up
            for (var replica = 1; replica < nodes_count; replica++)
                context.clusterTestUtils.WaitForReplicaAofSync(nOffsets[primary], nOffsets[replica], logger: context.logger);

            // Populate Primary
            for (var i = 0; i < populateIter; i++)
                PopulatePrimary(nOffsets[primary], disableObjects, performRMW);

            // Wait for replica to catch up
            for (var replica = 1; replica < nodes_count; replica++)
                context.clusterTestUtils.WaitForReplicaAofSync(nOffsets[primary], nOffsets[replica], logger: context.logger);

            // Validate all replicas
            for (var replica = 1; replica < nodes_count; replica++)
                Validate(nOffsets[primary], nOffsets[replica], disableObjects);
        }

        [Test]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncTakeoverRebuildsStoreAddresses()
        {
            const int primaryIndex = 0;
            const int replicaIndex = 1;
            const int newReplicaIndex = 2;
            const int oldKeyCount = 64;
            const int liveKeyCount = 16;
            var oldValue = new string('a', 512);
            var liveValue = new string('b', 64);
            context.CreateInstances(3, enableAOF: true, useTLS: useTLS, enableDisklessSync: true,
                timeout: timeout, sublogCount: sublogCount, asyncReplay: asyncReplay);
            context.CreateConnection(useTLS: useTLS);
            context.clusterTestUtils.MeetAndAssignSlots(primaryIndex, [replicaIndex], context.logger);
            context.clusterTestUtils.AttachReplicaToPrimary(replicaIndex, primaryIndex, logger: context.logger);
            var primary = context.clusterTestUtils.GetServer(primaryIndex);
            var initialHead = StoreAddress(newReplicaIndex, "HeadAddress");
            var initialTail = StoreAddress(newReplicaIndex, "TailAddress");
            Assert.That(initialHead, Is.EqualTo(64), "A fresh replica must start at the first valid store address.");

            for (var i = 0; i < oldKeyCount; i++)
                _ = primary.Execute(0, "SET", [$"old:{i}", oldValue], CommandFlags.NoRedirect);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
            ValidateKeys(replicaIndex, "old", oldKeyCount, oldValue);

            var tailBeforeFlush = StoreAddress(primaryIndex, "TailAddress");
            Assert.That(tailBeforeFlush, Is.GreaterThan(16384));
            Assert.That(StoreAddress(primaryIndex, "HeadAddress"), Is.EqualTo(initialHead));
            Assert.That((string)primary.Execute(0, "FLUSHDB", ["SYNC"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            var headAfterFlush = StoreAddress(primaryIndex, "HeadAddress");
            Assert.That(headAfterFlush, Is.EqualTo(tailBeforeFlush));
            Assert.That(headAfterFlush, Is.GreaterThan(16384), "FLUSHDB must advance the original primary's store head.");
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
            ValidateKeys(primaryIndex, "old", oldKeyCount, null);
            ValidateKeys(replicaIndex, "old", oldKeyCount, null);

            for (var i = 0; i < liveKeyCount; i++)
                _ = primary.Execute(0, "SET", [$"live:{i}", liveValue], CommandFlags.NoRedirect);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
            ValidateKeys(replicaIndex, "live", liveKeyCount, liveValue);

            // Keep the new node empty and unjoined until the primary has advanced its address space.
            context.clusterTestUtils.SetConfigEpoch(newReplicaIndex, newReplicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, newReplicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, newReplicaIndex, logger: context.logger);
            context.clusterTestUtils.AttachReplicaToPrimary(newReplicaIndex, primaryIndex, logger: context.logger);
            ValidateKeys(newReplicaIndex, "old", oldKeyCount, null);
            ValidateKeys(newReplicaIndex, "live", liveKeyCount, liveValue);
            Assert.That(StoreAddress(newReplicaIndex, "BeginAddress"), Is.EqualTo(initialHead));
            Assert.That(StoreAddress(newReplicaIndex, "HeadAddress"), Is.EqualTo(initialHead));
            var rebuiltTail = StoreAddress(newReplicaIndex, "TailAddress");
            Assert.That(rebuiltTail, Is.GreaterThan(initialTail).And.LessThan(headAfterFlush),
                "Diskless sync must allocate live records in the fresh replica's local address space.");

            Failover(newReplicaIndex, "TAKEOVER");
            var newPrimaryId = context.clusterTestUtils.GetNodeIdFromNode(newReplicaIndex, context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(newReplicaIndex, newPrimaryId, [0, 16383], context.logger);
            context.ShutdownNode(primaryIndex);

            Assert.That(StoreAddress(newReplicaIndex, "HeadAddress"), Is.EqualTo(initialHead));
            Assert.That(StoreAddress(newReplicaIndex, "TailAddress"), Is.EqualTo(rebuiltTail), "Takeover must preserve the rebuilt store addresses.");
            ValidateKeys(newReplicaIndex, "old", oldKeyCount, null);
            ValidateKeys(newReplicaIndex, "live", liveKeyCount, liveValue);
            var newPrimary = context.clusterTestUtils.GetServer(newReplicaIndex);
            Assert.That((string)newPrimary.Execute(0, "SET", ["after-takeover:0", "new-value"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            Assert.That(StoreAddress(newReplicaIndex, "TailAddress"), Is.GreaterThan(rebuiltTail).And.LessThan(headAfterFlush));
            context.clusterTestUtils.WaitForSlotOwnership(replicaIndex, newPrimaryId, [0, 16383], context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(newReplicaIndex, replicaIndex, logger: context.logger);
            ValidateKeys(newReplicaIndex, "after-takeover", 1, "new-value");
            ValidateKeys(replicaIndex, "after-takeover", 1, "new-value");
            ValidateKeys(replicaIndex, "old", oldKeyCount, null);
            ValidateKeys(replicaIndex, "live", liveKeyCount, liveValue);

            long StoreAddress(int nodeIndex, string address)
                => long.Parse(context.clusterTestUtils.GetInfo(nodeIndex, "STORE", $"Log.{address}", context.logger));

            void ValidateKeys(int nodeIndex, string prefix, int count, string expectedValue)
            {
                var server = context.clusterTestUtils.GetServer(nodeIndex);
                for (var i = 0; i < count; i++)
                {
                    var key = $"{prefix}:{i}";
                    Assert.That((string)server.Execute(0, "GET", [key], CommandFlags.NoRedirect), Is.EqualTo(expectedValue),
                        $"Unexpected value for {key} on node {nodeIndex}.");
                }
            }
        }

        /// <summary>
        /// A replica keeps its AOF files until a sync moves its AOF tail, and diskless sync does not recover them first. The
        /// sync must then remove or empty the AOF segment files above the new tail's segment, which a history it replaces can
        /// leave.
        /// </summary>
        [Test, Order(7)]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncRemovesAofSegmentsAboveTail()
        {
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaIndex = 1;

            // A primary that owns every slot, and a replica attached to it with its AOF in sync
            context.CreateInstances(nodes_count, disableObjects: true, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, replicaIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);

            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            PopulatePrimary(primaryIndex, disableObjects: true, performRMW: false);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);

            // Detach the replica, and plant a segment file in each of its sublogs far above the AOF tail
            ResetAndReAttach(replicaIndex, primaryIndex, soft: true);
            var aofDir = context.nodeOptions[replicaIndex].GetAppendOnlyFileDirectory(0);
            var staleSegments = Enumerable.Range(0, sublogCount).Select(i => Path.Combine(aofDir, sublogCount == 1 ? "aof.log.7" : $"aof.{i}.log.7")).ToArray();
            foreach (var staleSegment in staleSegments)
                File.WriteAllBytes(staleSegment, Enumerable.Repeat((byte)0x5A, 4096).ToArray());

            // Write more on the primary while the replica is detached, then reattach it: a diskless sync moves its AOF tail
            PopulatePrimary(primaryIndex, disableObjects: true, performRMW: false);
            _ = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, logger: context.logger);
            Validate(primaryIndex, replicaIndex, disableObjects: true);

            // Clearing deletes a segment file above the tail, or empties it if the device holds it open, as NativeStorageDevice can
            foreach (var staleSegment in staleSegments)
                ClassicAssert.IsFalse(File.Exists(staleSegment) && new FileInfo(staleSegment).Length > 0, $"{staleSegment} must be removed or emptied when the sync moves the AOF tail");
        }

#if DEBUG
        [Test, Order(6)]
        [Category("REPLICATION")]
        public void ClusterDisklessSyncResetSyncManagerCts()
        {
            var nodes_count = 2;
            var primaryIndex = 0;
            var replicaOneIndex = 1;
            context.CreateInstances(nodes_count, enableAOF: true, useTLS: useTLS, enableDisklessSync: true, timeout: timeout, sublogCount: sublogCount);
            context.CreateConnection(useTLS: useTLS);

            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, primaryIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaOneIndex, replicaOneIndex + 1, logger: context.logger);

            context.clusterTestUtils.Meet(primaryIndex, replicaOneIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(replicaOneIndex, primaryIndex, logger: context.logger);

            try
            {
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Replication_Diskless_Sync_Reset_Cts);
                var _resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaOneIndex, primaryNodeIndex: primaryIndex, failEx: false, logger: context.logger);
                ClassicAssert.AreEqual($"Exception injection triggered {ExceptionInjectionType.Replication_Diskless_Sync_Reset_Cts}", _resp);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Diskless_Sync_Reset_Cts);
            }

            var resp = context.clusterTestUtils.ClusterReplicate(replicaNodeIndex: replicaOneIndex, primaryNodeIndex: primaryIndex, logger: context.logger);
            ClassicAssert.AreEqual("OK", resp);

            // Ensure that replicas have connected before completing the test
            context.clusterTestUtils.WaitForReplicasConnected(primaryIndex, 1, logger: context.logger);
        }
#endif
    }
}