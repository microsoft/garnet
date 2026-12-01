// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
#if DEBUG
using Garnet.server;
#endif
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.cluster
{
    [TestFixture(false), NonParallelizable]
    public class ClusterMigrateTests(bool UseTLS) : TestBase
    {
        const int testTimeout = 100000;

        public (Action, string)[] GetUnitTests()
        {
            (Action, string)[] x =
            [
                //1
                new(ClusterSimpleInitialize, "ClusterSimpleInitialize()"),
                //2
                new(ClusterSimpleSlotInfo, "ClusterSimpleSlotInfo()"),
                //3
                new(ClusterAddDelSlots, "ClusterAddDelSlots()"),
                //4
                new(ClusterSlotChangeStatus, "ClusterSlotChangeStatus()"),
                //5
                new(ClusterRedirectMessage, "ClusterRedirectMessage()"),
                //6
                new(ClusterSimpleMigrateSlots, "ClusterSimpleMigrateSlots()"),
                //7
                new(ClusterSimpleMigrateSlotsExpiry, "ClusterSimpleMigrateSlotsExpiry()"),
                //8
                new(ClusterSimpleMigrateSlotsWithObjects, "ClusterSimpleMigrateSlotsWithObjects()"),
                //9
                new(ClusterSimpleMigrateKeys, "ClusterSimpleMigrateKeys()"),
                //10
                new(ClusterSimpleMigrateKeysWithObjects, "ClusterSimpleMigrateKeysWithObjects()")
            ];
            return x;
        }

        private void RandomBytes(ref byte[] data, int startOffset = -1, int endOffset = -1)
        {
            context.clusterTestUtils.RandomBytes(ref data, startOffset, endOffset);
        }

        private byte[] RandomBytes(byte[] data, int startOffset = -1, int endOffset = -1)
        {
            return context.clusterTestUtils.RandomBytes(data, startOffset, endOffset);
        }

        ClusterTestContext context;
        readonly string authPassword = null;
        readonly int defaultShards = 3;

        readonly Dictionary<string, LogLevel> monitorTests = new()
        {
            {"ClusterTLSSlotChangeStatus", LogLevel.Error },
            {"ClusterMigrateSlotWalk", LogLevel.Warning },
            {"ClusterMigrateDataSlotsRange", LogLevel.Warning },
            {"ClusterMigrateSlotsAcrossScanBoundaries", LogLevel.Warning }
        };

        public TextWriter logTextWriter = TestContext.Progress;

        [SetUp]
        public virtual void Setup()
        {
            context = new ClusterTestContext();
            context.Setup(monitorTests);
        }

        [TearDown]
        public virtual void TearDown()
        {
            context?.TearDown();
        }

        public class ByteArrayComparer : IEqualityComparer<byte[]>
        {
            public bool Equals(byte[] a, byte[] b)
            {
                if (a == null || b == null)
                    return a == b;
                return a.SequenceEqual(b);
            }
            public int GetHashCode(byte[] key)
            {
                if (key == null)
                    throw new ArgumentNullException(nameof(key));
                return key.Sum(i => i);
            }
        }

        private int CreateSingleSlotData(
            int keyLen,
            int valueLen,
            int keyTagEnd,
            int keyCount,
            out Dictionary<byte[], byte[]> data,
            long expiration = -1,
            HashSet<int> restrictedToSlots = null)
        {
            var key = new byte[keyLen];
            var value = new byte[valueLen];

            ClassicAssert.IsTrue(keyTagEnd < valueLen);
            ushort slot;
            do
            {
                RandomBytes(ref key);
                key[0] = (byte)'{';
                key[keyTagEnd] = (byte)'}';
                data = new(new ByteArrayComparer());
                slot = ClusterTestUtils.HashSlot(key);
                if (restrictedToSlots == null) break;
            } while (!restrictedToSlots.Contains(slot));

            var db = context.clusterTestUtils.GetMultiplexer().GetDatabase(0);
            for (int i = 0; i < keyCount; i++)
            {
                RandomBytes(ref key, keyTagEnd + 1);
                RandomBytes(ref value);

                var ss = ClusterTestUtils.HashSlot(key);
                ClassicAssert.AreEqual(slot, ss);
                if (!data.ContainsKey(key))
                    data.Add(key, value);
                data[key] = value;
                bool status;
                if (expiration == -1)
                    status = db.StringSet(key, value);
                else
                {
                    // Odd positioned keys set with expiration data
                    // Even positioned keys set without expiration.
                    if ((i & 0x1) > 0)
                    {
                        status = db.StringSet(key, value, TimeSpan.FromSeconds(expiration));
                    }
                    else
                    {
                        status = db.StringSet(key, value);
                    }
                }

                ClassicAssert.IsTrue(status);

                var _v = (byte[])db.StringGet(key);
                ClassicAssert.AreEqual(value, _v);
            }
            return slot;
        }

        [Test, Order(1)]
        [Category("CLUSTER")]
        public void ClusterSimpleInitialize()
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            context.logger.LogDebug("0. ClusterSimpleInitialize started");

            context.logger.LogDebug("1. InitSimpleCluster started");
            var (_, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            context.logger.LogDebug("2. InitSimpleCluster done");

            var slots2 = context.clusterTestUtils.GetOwnedSlotsFromNode(0, context.logger);
            slots2.AddRange(context.clusterTestUtils.GetOwnedSlotsFromNode(1, context.logger));
            slots2.AddRange(context.clusterTestUtils.GetOwnedSlotsFromNode(2, context.logger));

            ClassicAssert.AreEqual(slots, slots2);
            context.logger.LogDebug("3. ClusterSimpleInitialize done");
        }

        [Test, Order(2)]
        [Category("CLUSTER")]
        public void ClusterSimpleSlotInfo()
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            context.logger.LogDebug("0. ClusterSimpleSlotInfoTest started");
            context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyCount = 100;
            context.logger.LogDebug("1. Creating slot data {keyCount} started", keyCount);
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out _);
            context.logger.LogDebug("2. Creating slot data {keyCount} done", keyCount);

            var sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            var actualKeyCount = context.clusterTestUtils.CountKeysInSlot(slot, context.logger);
            ClassicAssert.AreEqual(keyCount, actualKeyCount);
            _ = context.clusterTestUtils.CountKeysInSlot(-1, context.logger);
            _ = context.clusterTestUtils.CountKeysInSlot(ushort.MaxValue, context.logger);

            var result = context.clusterTestUtils.GetKeysInSlot(sourceIndex, slot, actualKeyCount, context.logger);
            ClassicAssert.AreEqual(keyCount, result.Count);
            _ = context.clusterTestUtils.GetKeysInSlot(-1, actualKeyCount);
            _ = context.clusterTestUtils.GetKeysInSlot(ushort.MaxValue, actualKeyCount);

            context.logger.LogDebug("3. ClusterSimpleSlotInfoTest done");
        }

        [Test, Order(3)]
        [Category("CLUSTER")]
        public void ClusterAddDelSlots()
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            context.logger.LogDebug("0. ClusterAddDelSlotsTest started");

            #region AddSlots
            string resp;
            resp = context.clusterTestUtils.AddDelSlots(0, [1, 2, 3, 4, 4, 5, 6], addslot: true);
            ClassicAssert.AreEqual("ERR Slot 4 specified multiple times", resp);

            resp = context.clusterTestUtils.AddDelSlots(0, [-1, 2, 3, 4, 4, 5, 6], addslot: true);
            ClassicAssert.AreEqual("ERR Slot out of range", resp);

            resp = context.clusterTestUtils.AddDelSlots(0, [16384, 2, 3, 4, 4, 5, 6], addslot: true);
            ClassicAssert.AreEqual("ERR Slot out of range", resp);

            resp = context.clusterTestUtils.AddDelSlots(0, [1, 2, 3, 4, 5, 6], addslot: true);
            ClassicAssert.AreEqual("OK", resp);

            resp = context.clusterTestUtils.AddDelSlots(0, [1, 2, 3, 4, 5, 6], addslot: true);
            ClassicAssert.AreEqual("ERR Slot 1 is already busy", resp);

            resp = context.clusterTestUtils.AddDelSlotsRange(0, [new(1, 6)], addslot: true);
            ClassicAssert.AreEqual("ERR Slot 1 is already busy", resp);

            resp = context.clusterTestUtils.AddDelSlotsRange(0, [new(10, 30), new(20, 40)], addslot: true);
            ClassicAssert.AreEqual("ERR Slot 20 specified multiple times", resp);

            resp = context.clusterTestUtils.AddDelSlotsRange(0, [new(10, 30), new(40, 80)], true);
            ClassicAssert.AreEqual("OK", resp);

            HashSet<int> slots = new(context.clusterTestUtils.GetOwnedSlotsFromNode(0, context.logger));

            foreach (var _slot in new List<int>() { 1, 2, 3, 4, 5, 6 })
                ClassicAssert.IsTrue(slots.Contains(_slot));

            foreach (var _slot in Enumerable.Range(10, 21).ToList())
                ClassicAssert.IsTrue(slots.Contains(_slot));

            foreach (var _slot in Enumerable.Range(40, 41).ToList())
                ClassicAssert.IsTrue(slots.Contains(_slot));
            #endregion

            #region DelSlots
            byte[] key = Encoding.ASCII.GetBytes("{abc}0");
            byte[] val = Encoding.ASCII.GetBytes("1234");
            var slot = HashSlotUtils.HashSlot(key);
            resp = context.clusterTestUtils.AddDelSlots(0, [slot], true);
            ClassicAssert.AreEqual(resp, "OK");


            var respState = context.clusterTestUtils.SetKey(0, key, val, out var _, out var _, logger: context.logger);
            ClassicAssert.AreEqual(respState, ResponseState.OK);

            resp = context.clusterTestUtils.AddDelSlots(0, [slot], false);
            ClassicAssert.AreEqual(resp, "OK");

            respState = context.clusterTestUtils.SetKey(0, key, val, out var _, out var _, logger: context.logger);
            ClassicAssert.AreEqual(respState, ResponseState.CLUSTERDOWN);

            resp = context.clusterTestUtils.GetKey(0, key, out var _, out var _, out var _, logger: context.logger);
            ClassicAssert.AreEqual(resp, "CLUSTERDOWN");

            resp = context.clusterTestUtils.AddDelSlots(0, [slot], true);
            ClassicAssert.AreEqual(resp, "OK");

            resp = context.clusterTestUtils.GetKey(0, key, out var _, out var _, out var _, logger: context.logger);
            ClassicAssert.AreEqual(resp, val);

            #endregion

            context.logger.LogDebug("1. ClusterAddDelSlotsTest done");
        }

        [Test, Order(4)]
        [Category("CLUSTER")]
        public void ClusterSlotChangeStatus()
        {
            context.logger.LogDebug("0. ClusterSlotChangeStatusTest started");
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            var sourcePortIndex = 1;
            var targetPortIndex = 2;
            var otherNodeIndex = 0;

            var key = Encoding.ASCII.GetBytes("{abc}0");
            var val = Encoding.ASCII.GetBytes("1234");
            var respState = context.clusterTestUtils.SetKey(sourcePortIndex, key, val, out _, out _, logger: context.logger);
            ClassicAssert.AreEqual(respState, ResponseState.OK);
            var slot = (int)HashSlotUtils.HashSlot(key);
            var expectedSlot = 7638;
            ClassicAssert.AreEqual(expectedSlot, slot);

            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourcePortIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetPortIndex, context.logger);

            #region SETSLOT_IMPORTING
            //Set Importing Tests
            //1. don't know node error
            var resp = context.clusterTestUtils.SetSlot(targetPortIndex, slot, "IMPORTING", sourceNodeId[..10], context.logger);
            ClassicAssert.AreEqual(resp, $"ERR I don't know about node {sourceNodeId[..10]}");

            //2. cannot import slot already owned by node
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, slot, "IMPORTING", targetNodeId, context.logger);
            ClassicAssert.AreEqual(resp, $"ERR This is a local hash slot {slot} and is already imported");

            //3. out of range import error
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, -1, "IMPORTING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "ERR Slot out of range");

            //4. out of range import error
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, 16384, "IMPORTING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "ERR Slot out of range");

            //5. import OK
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, slot, "IMPORTING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "OK");

            //6. cannot import multiple times
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, slot, "IMPORTING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, $"ERR Slot already scheduled for import from {sourceNodeId}");

            //7. cannot import slot not owned by given source
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, 7, "IMPORTING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, $"ERR Slot {7} is not owned by {sourceNodeId}");
            #endregion

            #region SETSLOT_MIGRATING
            //Set Migrating Tests
            //1. out of range error
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, -1, "MIGRATING", targetNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "ERR Slot out of range");

            //2. out of range error
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, 16384, "MIGRATING", targetNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "ERR Slot out of range");

            //3. cannot migrate to self
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, slot, "MIGRATING", sourceNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "ERR Can't MIGRATE to myself");

            //4. don't know about node
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, slot, "MIGRATING", targetNodeId[..10], context.logger);
            ClassicAssert.AreEqual(resp, $"ERR I don't know about node {targetNodeId[..10]}");

            //5. do not own slot
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, 7, "MIGRATING", targetNodeId, context.logger);
            ClassicAssert.AreEqual(resp, $"ERR I'm not the owner of hash slot {7}");

            //6. migration OK
            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, slot, "MIGRATING", targetNodeId, context.logger);
            ClassicAssert.AreEqual(resp, "OK");
            #endregion

            #region TEST_REDIRECTION
            //0. other node alway redirect to source node            
            resp = context.clusterTestUtils.GetKey(otherNodeIndex, key, out slot, out var endpoint, out var responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.MOVED, responseState);
            ClassicAssert.AreEqual(resp, "MOVED");
            ClassicAssert.AreEqual(expectedSlot, slot);
            ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(sourcePortIndex));

            //1. Can read source migrating
            resp = context.clusterTestUtils.GetKey(sourcePortIndex, key, out _, out _, out responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.OK, responseState);
            ClassicAssert.AreEqual(resp, val);

            //2. Request on source node redirect with asking for new keys to target node
            resp = context.clusterTestUtils.GetKey(sourcePortIndex, Encoding.ASCII.GetBytes("{abc}1"), out slot, out endpoint, out responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.ASK, responseState);
            ClassicAssert.AreEqual(resp, "ASK");
            ClassicAssert.AreEqual(expectedSlot, slot);
            ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(targetPortIndex));

            //3. request on target node without asking redirect to source node.
            resp = context.clusterTestUtils.GetKey(targetPortIndex, Encoding.ASCII.GetBytes("{abc}1"), out slot, out endpoint, out responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.MOVED, responseState);
            ClassicAssert.AreEqual(resp, "MOVED");
            ClassicAssert.AreEqual(expectedSlot, slot);
            ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(sourcePortIndex));

            //4. request write on source node to existing key try-again migrating
            respState = context.clusterTestUtils.SetKey(sourcePortIndex, Encoding.ASCII.GetBytes("{abc}0"), Encoding.ASCII.GetBytes("5678"), out _, out _, logger: context.logger);
            ClassicAssert.AreEqual(respState, ResponseState.OK);

            //5. request write on source node to new key redirect.
            respState = context.clusterTestUtils.SetKey(sourcePortIndex, Encoding.ASCII.GetBytes("{abc}1"), Encoding.ASCII.GetBytes("5678"), out slot, out endpoint, logger: context.logger);
            ClassicAssert.AreEqual(respState, ResponseState.ASK);
            ClassicAssert.AreEqual(expectedSlot, slot);
            ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(targetPortIndex));

            //6. request on target after asking response empty for new key
            resp = context.clusterTestUtils.GetKey(targetPortIndex, Encoding.ASCII.GetBytes("{abc}1"), out _, out _, out responseState, true, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.OK, responseState);
            ClassicAssert.AreEqual(null, resp);

            #endregion

            #region RESET_SLOT_STATE
            resp = context.clusterTestUtils.SetSlot(targetPortIndex, expectedSlot, "STABLE", "", logger: context.logger);
            ClassicAssert.AreEqual(resp, "OK");
            resp = context.clusterTestUtils.GetKey(targetPortIndex, Encoding.ASCII.GetBytes("{abc}1"), out slot, out endpoint, out responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.MOVED, responseState);
            ClassicAssert.AreEqual(resp, "MOVED");
            ClassicAssert.AreEqual(expectedSlot, slot);
            ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(sourcePortIndex));

            resp = context.clusterTestUtils.SetSlot(sourcePortIndex, expectedSlot, "STABLE", "", logger: context.logger);
            ClassicAssert.AreEqual(resp, "OK");
            resp = context.clusterTestUtils.GetKey(sourcePortIndex, Encoding.ASCII.GetBytes("{abc}1"), out _, out _, out responseState, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.OK, responseState);
            #endregion

            context.logger.LogDebug("1. ClusterSlotChangeStatusTest done");
        }

        [Test, Order(5)]
        [Category("CLUSTER")]
        public void ClusterRedirectMessage()
        {
            context.logger.LogDebug("0. ClusterRedirectMessageTest started");
            var Shards = 2;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            var key = Encoding.ASCII.GetBytes("{abc}0");
            var slot = ClusterTestUtils.HashSlot(key);

            List<byte[]> keys = [];
            List<byte[]> vals = [];

            for (var i = 0; i < 5; i++)
            {
                var newKey = new byte[key.Length];
                Array.Copy(key, 0, newKey, 0, key.Length);
                newKey[^1] = (byte)(newKey[^1] + i);
                keys.Add(newKey);
                vals.Add(newKey);
            }

            var sourceNodeIndex = 0;
            var otherNodeIndex = 1;

            var resp = context.clusterTestUtils.SetMultiKey(sourceNodeIndex, keys, vals, out var _, out var _, out var _);
            ClassicAssert.AreEqual(resp, "OK");

            _ = context.clusterTestUtils.GetMultiKey(sourceNodeIndex, keys, out var valuesGet, out _, out _, out _);
            ClassicAssert.AreEqual(valuesGet, vals);

            keys[0][1] = (byte)('w');
            resp = context.clusterTestUtils.GetMultiKey(sourceNodeIndex, keys, out _, out _, out _, out _);
            ClassicAssert.AreEqual(resp, "CROSSSLOT");

            resp = context.clusterTestUtils.SetMultiKey(sourceNodeIndex, keys, vals, out _, out _, out _);
            ClassicAssert.AreEqual(resp, "CROSSSLOT");

            keys[0][1] = (byte)('a');
            ClassicAssert.AreEqual(ClusterTestUtils.HashSlot(keys[0]), ClusterTestUtils.HashSlot(keys[1]));
            resp = context.clusterTestUtils.GetMultiKey(otherNodeIndex, keys, out _, out var _slot, out var _address, out var _port);
            ClassicAssert.AreEqual(resp, "MOVED");
            ClassicAssert.AreEqual(_slot, slot);
            ClassicAssert.AreEqual(_address, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Address.ToString());
            ClassicAssert.AreEqual(_port, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);

            resp = context.clusterTestUtils.SetMultiKey(otherNodeIndex, keys, vals, out _slot, out _address, out _port);
            ClassicAssert.AreEqual(resp, "MOVED");
            ClassicAssert.AreEqual(_slot, slot);
            ClassicAssert.AreEqual(_address, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Address.ToString());
            ClassicAssert.AreEqual(_port, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);

            context.logger.LogDebug("1. ClusterRedirectMessageTest done");
        }

        [TestCase(1, 262144, 64)]
        [TestCase(8, 557056, 1024)]
        [TestCase(16, 557056, 1024)]
        [CancelAfter(testTimeout)]
        [Category("CLUSTER")]
        public async Task ClusterMigrateSlotsAcrossScanBoundaries(int workers, int keyCount, int valueLength, CancellationToken cancellationToken)
            => await VerifySlotMigrationAsync(workers, keyCount, valueLength, 1, "32m", cancellationToken);

        [TestCase(1, (1 << 18) + 2, "1m", 262143)]
        [TestCase(1, 8195, "1m", 4096)]
        [TestCase(8, 4099, "4k", 1024)]
        [TestCase(64, 4099, "4k", 1024)]
        [CancelAfter(testTimeout)]
        [Category("CLUSTER")]
        public async Task ClusterMigrateSlotsPreservesKeysAcrossRepeatedScans(int parallelTasks, int keyCount, string pageSize, int batchSize, CancellationToken cancellationToken)
        {
            context.CreateInstances(2, useTLS: UseTLS, pageSize: pageSize, lowMemory: true, memorySize: "256m");
            foreach (var options in context.nodeOptions)
            {
                options.ParallelMigrateTaskCount = parallelTasks;
                options.MigrateKeySendBatchSize = batchSize;
            }
            context.CreateConnection(useTLS: UseTLS);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], addslot: true, logger: context.logger));
            context.clusterTestUtils.SetConfigEpoch(0, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(1, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0, logger: context.logger);

            var sourceIndex = 0;
            var targetIndex = 1;
            var source = context.clusterTestUtils.GetGarnetClientSession(sourceIndex, useTLS: UseTLS);
            const string prefix = "{migration-batch}key";
            const string value = "12345678";
            for (var start = 0; start < keyCount; start += 512)
            {
                var writes = new Task<string>[Math.Min(512, keyCount - start)];
                for (var i = 0; i < writes.Length; i++)
                    writes[i] = source.ExecuteAsync("SET", prefix + (start + i), value);
                Assert.That(await Task.WhenAll(writes).WaitAsync(cancellationToken), Is.All.EqualTo("OK"));
            }

            for (var iteration = 0; iteration < 3; iteration++)
            {
                var slot = ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(prefix));
                context.clusterTestUtils.MigrateSlots(context.clusterTestUtils.GetEndPoint(sourceIndex),
                    context.clusterTestUtils.GetEndPoint(targetIndex), [slot], logger: context.logger);
                context.clusterTestUtils.WaitForMigrationCleanup(sourceIndex, cancellationToken, logger: context.logger);
                context.clusterTestUtils.WaitForSlotOwnership(targetIndex,
                    context.clusterTestUtils.GetLocalNodeId(targetIndex), [slot, slot], logger: context.logger);

                var target = context.clusterTestUtils.GetGarnetClientSession(targetIndex, useTLS: UseTLS);
                Assert.That(await target.ExecuteAsync("DBSIZE").WaitAsync(cancellationToken), Is.EqualTo(keyCount.ToString()));
                for (var start = 0; start < keyCount; start += 512)
                {
                    var reads = new Task<string>[Math.Min(512, keyCount - start)];
                    for (var i = 0; i < reads.Length; i++)
                        reads[i] = target.ExecuteAsync("GET", prefix + (start + i));
                    Assert.That(await Task.WhenAll(reads).WaitAsync(cancellationToken), Is.All.EqualTo(value));
                }
                (sourceIndex, targetIndex) = (targetIndex, sourceIndex);
            }
        }

        [TestCase(1, 4)]
        [TestCase(8, 3)]
        [TestCase(8, 4)]
        [TestCase(16, 4)]
        [CancelAfter(testTimeout)]
        [Category("CLUSTER")]
        public async Task ClusterMigrateSlotsPipelined(int workers, int depth, CancellationToken cancellationToken)
            => await VerifySlotMigrationAsync(workers, 557056, 8, depth, "64k", cancellationToken);

        private async Task VerifySlotMigrationAsync(int workers, int keyCount, int valueLength, int depth, string pageSize, CancellationToken cancellationToken)
        {
            context.CreateInstances(2, useTLS: UseTLS, memorySize: "1g", pageSize: pageSize, lowMemory: true, migrationPipelineDepth: depth);
            foreach (var options in context.nodeOptions)
                options.ParallelMigrateTaskCount = workers;
            context.CreateConnection(useTLS: UseTLS);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], addslot: true, logger: context.logger));
            context.clusterTestUtils.SetConfigEpoch(0, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(1, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0, logger: context.logger);

            var source = context.clusterTestUtils.GetGarnetClientSession(0, useTLS: UseTLS);
            var target = context.clusterTestUtils.GetGarnetClientSession(1, useTLS: UseTLS);
            var value = new string('x', valueLength);
            var pending = new Task<string>[512];
            for (var start = 0; start < keyCount; start += pending.Length)
            {
                for (var i = 0; i < pending.Length; i++)
                    pending[i] = source.ExecuteAsync("SET", (start + i).ToString().PadLeft(8, 'X'), value);
                var responses = await Task.WhenAll(pending).WaitAsync(cancellationToken).ConfigureAwait(false);
                foreach (var response in responses)
                    ClassicAssert.AreEqual("OK", response);
            }
            ClassicAssert.AreEqual(keyCount.ToString(), await source.ExecuteAsync("DBSIZE").WaitAsync(cancellationToken).ConfigureAwait(false));

            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [0, 16383], range: true, logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken, logger: context.logger);

            ClassicAssert.AreEqual("0", await source.ExecuteAsync("DBSIZE").WaitAsync(cancellationToken).ConfigureAwait(false));
            ClassicAssert.AreEqual(keyCount.ToString(), await target.ExecuteAsync("DBSIZE").WaitAsync(cancellationToken).ConfigureAwait(false));
            for (var start = 0; start < keyCount; start += pending.Length)
            {
                for (var i = 0; i < pending.Length; i++)
                    pending[i] = target.ExecuteAsync("GET", (start + i).ToString().PadLeft(8, 'X'));
                var responses = await Task.WhenAll(pending).WaitAsync(cancellationToken).ConfigureAwait(false);
                for (var i = 0; i < responses.Length; i++)
                    ClassicAssert.AreEqual(value, responses[i], $"Key {start + i} was not migrated intact");
            }
        }

        [TestCase("ERR syntax error", "KEYS")]
        [TestCase("ERR syntax error", "SLOTS")]
        [TestCase("ERR incomplete slotrange", "SLOTSRANGE")]
        [TestCase("ERR incomplete slotrange", "SLOTSRANGE", "0")]
        [TestCase("ERR incomplete slotrange", "SLOTSRANGE", "0", "0", "1")]
        [TestCase("ERR syntax error", "SLOTSRANGE", "1", "0")]
        [TestCase("ERR syntax error", "SLOTSRANGE", "0", "0", "2", "1")]
        [Category("CLUSTER")]
        public void ClusterMigrateRejectsInvalidTransfer(string expectedError, params string[] transferArguments)
        {
            context.CreateInstances(2, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            var source = context.clusterTestUtils.GetServer(0);
            var target = (IPEndPoint)context.clusterTestUtils.GetEndPoint(1);
            Assert.That((int)source.Execute("CLUSTER", "MTASKS"), Is.Zero);
            var args = new List<object> { target.Address.ToString(), target.Port, "", 0, 10000 };
            args.AddRange(transferArguments);

            var error = Assert.Throws<RedisServerException>(() =>
                source.Execute(0, "MIGRATE", args));

            Assert.That(error.Message, Is.EqualTo(expectedError));
            Assert.That((int)source.Execute("CLUSTER", "MTASKS"), Is.Zero);
        }

        [Test]
        [Category("CLUSTER")]
        public void ClusterMigrateRejectsMalformedBatch()
        {
            context.CreateInstances(2, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var server = context.clusterTestUtils.GetServer(1);
            var sourceId = context.clusterTestUtils.GetLocalNodeId(0);
            foreach (var payload in new byte[][] { [], [0, 0, 0], [255, 255, 255, 255], [1, 0, 0, 0] })
            {
                var error = Assert.Throws<RedisServerException>(() =>
                    server.Execute("CLUSTER", "MIGRATE", sourceId, "T", "F", payload));
                Assert.That(error.Message, Does.Contain("Failed to apply migration batch"));
            }
            Assert.That((string)server.Execute("CLUSTER", "MIGRATE", sourceId, "T", "F", new byte[4]), Is.EqualTo("OK"));
        }

        [Test]
        [Category("CLUSTER")]
        public void ClusterMigrateRejectsExtraArgument()
        {
            context.CreateInstances(2, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var server = context.clusterTestUtils.GetServer(1);
            var sourceId = context.clusterTestUtils.GetLocalNodeId(0);
            var error = Assert.Throws<RedisServerException>(() =>
                server.Execute("CLUSTER", "MIGRATE", sourceId, "T", "F", "EXTRA", new byte[4]));
            Assert.That(error.Message, Does.Contain("wrong number of arguments"));
        }

        [Test, Order(6)]
        [Category("CLUSTER")]
        public void ClusterMigratePreservesEtag([Values] bool expiry, [Values(32, 8192)] int valueLength)
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            const string key = "{etag-import}key";
            int slot = ClusterTestUtils.HashSlot(Encoding.UTF8.GetBytes(key));
            int sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            int targetIndex = (sourceIndex + 1) % defaultShards;
            IServer source = context.clusterTestUtils.GetServer(sourceIndex);
            IServer target = context.clusterTestUtils.GetServer(targetIndex);
            string value = new('v', valueLength);
            source.Execute(0, "SETWITHETAG", [key, "first"]);
            source.Execute(0, "SETWITHETAG", [key, "second"]);
            source.Execute(0, "SETWITHETAG", expiry ? [key, value, "EX", 300] : [key, value]);
            long expiration = (long)source.Execute(0, "PEXPIRETIME", [key]);

            context.clusterTestUtils.MigrateSlots(context.clusterTestUtils.GetEndPoint(sourceIndex),
                context.clusterTestUtils.GetEndPoint(targetIndex), [slot], logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceIndex, logger: context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(targetIndex,
                context.clusterTestUtils.GetLocalNodeId(targetIndex), [slot, slot], logger: context.logger);

            RedisResult[] imported = (RedisResult[])target.Execute(0, "GETWITHETAG", [key]);
            Assert.That((long)imported[0], Is.EqualTo(3));
            Assert.That((string)imported[1], Is.EqualTo(value));
            Assert.That((long)target.Execute(0, "PEXPIRETIME", [key]), Is.EqualTo(expiration));
            RedisResult[] stale = (RedisResult[])target.Execute(0, "SETIFMATCH", [key, "stale", 2]);
            Assert.That((long)stale[0], Is.EqualTo(3));
            Assert.That((string)stale[1], Is.EqualTo(value));
            RedisResult[] matching = (RedisResult[])target.Execute(0, "SETIFMATCH", [key, "updated", 3]);
            Assert.That((long)matching[0], Is.EqualTo(4));
            Assert.That(matching[1].IsNull, Is.True);
        }

        [Test, Order(6)]
        [Category("CLUSTER")]
        public void MigratedEtagSurvivesReplicaReplayAndRecovery([Values(1, 2)] int sublogCount,
            [Values] bool expiry, [Values(32, 2097152)] int valueLength)
        {
            context.CreateInstances(4, useTLS: UseTLS, enableAOF: true, tryRecover: true,
                sublogCount: sublogCount, AofPageSize: "32m", AofMemorySize: "64m");
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(primary_count: 2, replica_count: 1, logger: context.logger);
            const string key = "{etag-replay}key";
            int slot = ClusterTestUtils.HashSlot(Encoding.UTF8.GetBytes(key));
            int sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            int targetIndex = 1 - sourceIndex;
            int replicaIndex = targetIndex + 2;
            IServer source = context.clusterTestUtils.GetServer(sourceIndex);
            IServer target = context.clusterTestUtils.GetServer(targetIndex);
            IServer replica = context.clusterTestUtils.GetServer(replicaIndex);
            string value = new('v', valueLength);
            source.Execute(0, "SETWITHETAG", [key, "first"]);
            source.Execute(0, "SETWITHETAG", [key, "second"]);
            source.Execute(0, "SETWITHETAG", expiry ? [key, value, "EX", 300] : [key, value]);
            long expiration = (long)source.Execute(0, "PEXPIRETIME", [key]);

            context.clusterTestUtils.MigrateSlots(context.clusterTestUtils.GetEndPoint(sourceIndex),
                context.clusterTestUtils.GetEndPoint(targetIndex), [slot], logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceIndex, logger: context.logger);
            string targetId = context.clusterTestUtils.GetLocalNodeId(targetIndex);
            context.clusterTestUtils.WaitForSlotOwnership(targetIndex, targetId, [slot, slot], logger: context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(replicaIndex, targetId, [slot, slot], logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(targetIndex, replicaIndex, logger: context.logger);
            RedisResult[] replicated = (RedisResult[])replica.Execute(0, "GETWITHETAG", [key], CommandFlags.NoRedirect);
            Assert.That((long)replicated[0], Is.EqualTo(3));
            Assert.That((string)replicated[1], Is.EqualTo(value));
            Assert.That((long)replica.Execute(0, "PEXPIRETIME", [key], CommandFlags.NoRedirect), Is.EqualTo(expiration));

            context.RestartNode(targetIndex, ensureAofFlush: true);
            context.clusterTestUtils.WaitForSlotOwnership(targetIndex, targetId, [slot, slot], logger: context.logger);
            RedisResult[] recovered = (RedisResult[])target.Execute(0, "GETWITHETAG", [key]);
            Assert.That((long)recovered[0], Is.EqualTo(3));
            Assert.That((string)recovered[1], Is.EqualTo(value));
            Assert.That((long)target.Execute(0, "PEXPIRETIME", [key]), Is.EqualTo(expiration));
            RedisResult[] stale = (RedisResult[])target.Execute(0, "SETIFMATCH", [key, "stale", 2]);
            Assert.That((long)stale[0], Is.EqualTo(3));
            Assert.That((string)stale[1], Is.EqualTo(value));
            RedisResult[] matching = (RedisResult[])target.Execute(0, "SETIFMATCH", [key, "updated", 3]);
            Assert.That((long)matching[0], Is.EqualTo(4));
            Assert.That(matching[1].IsNull, Is.True);
            recovered = (RedisResult[])target.Execute(0, "GETWITHETAG", [key]);
            Assert.That((long)recovered[0], Is.EqualTo(4));
            Assert.That((string)recovered[1], Is.EqualTo("updated"));
        }

        [Test, Order(6)]
        [Category("CLUSTER")]
        public void ClusterSimpleMigrateSlots()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateSlotsTest started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            var (_, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var msp = context.clusterTestUtils.GetSlotPortMapFromNode(0, context.logger);
            for (var i = 1; i < Shards; i++)
                msp = ClusterTestUtils.MergeSlotPortMap(msp, context.clusterTestUtils.GetSlotPortMapFromNode(i, context.logger));
            ClassicAssert.AreEqual(msp.Count, 16384);

            context.logger.LogDebug("1. Creating data");
            var keyCount = 100;
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out var data);
            var sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            var expectedKeyCount = context.clusterTestUtils.CountKeysInSlot(slot);
            ClassicAssert.AreEqual(expectedKeyCount, keyCount);
            context.logger.LogDebug("2. Data created {keyCount}", keyCount);

            var sourcePort = msp[(ushort)slot];
            var targetPort = msp[(ushort)context.r.Next(0, 16384)];
            while (sourcePort == targetPort)
                targetPort = msp[(ushort)context.r.Next(0, 16384)];

            // Check data are inserted correctly
            foreach (var entry in data)
            {
                var value = context.clusterTestUtils.GetKey(context.clusterTestUtils.GetEndPointFromPort(sourcePort), entry.Key, out var _slot, out var endpoint, out var responseState);
                ClassicAssert.AreEqual(ResponseState.OK, responseState);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(entry.Value), value, $"data not inserted correctly => expected: {Encoding.ASCII.GetString(entry.Value)}, actual: {value}");
                ClassicAssert.AreEqual(sourcePort, endpoint.Port);
                ClassicAssert.AreEqual((ushort)slot, _slot);
            }

            context.logger.LogDebug("3. Initiating async migration");
            // Initiate Migration            
            context.clusterTestUtils.MigrateSlots(sourcePort, targetPort, new List<int>() { slot }, logger: context.logger);

            context.logger.LogDebug("4. Checking keys starting");
            // Wait for keys to become available for reading
            var keysList = data.Keys.ToList();
            for (var i = 0; i < keysList.Count; i++)
            {
                var value = context.clusterTestUtils.GetKey(context.clusterTestUtils.GetEndPointFromPort(targetPort), keysList[i], out var _slot, out var endPoint, out var responseState);
                while (responseState != ResponseState.OK || value == null)
                {
                    _ = Thread.Yield();
                    value = context.clusterTestUtils.GetKey(context.clusterTestUtils.GetEndPointFromPort(targetPort), keysList[i], out _slot, out endPoint, out responseState);
                }

                ClassicAssert.AreEqual(targetPort, endPoint.Port, $"[{sourcePort}] => [{targetPort}] == {endPoint.Port} | expected: {targetPort}, actual: {endPoint.Port}");
                ClassicAssert.IsNotNull(value, $"src:[{sourcePort}] => tgt:[{targetPort}] == respFrom: {endPoint.Port} | expected: {Encoding.ASCII.GetString(data[keysList[i]])}, actual: {value}");
                ClassicAssert.AreEqual(data[keysList[i]], Encoding.ASCII.GetBytes(value), $"src:[{sourcePort}] => tgt:[{targetPort}] == respFrom: {endPoint.Port} | expected: {Encoding.ASCII.GetString(data[keysList[i]])}, actual: {value}");
            }
            context.logger.LogDebug("5. Checking keys done");

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("6. Checking configuration update starting");
            // Check if configuration has updated by
            var otherPorts = context.clusterTestUtils.GetEndPoints().Select(x => ((IPEndPoint)x).Port).Where(x => x != sourcePort || x != targetPort);
            while (true)
            {
                var targetSlotPortMap = context.clusterTestUtils.GetSlotPortMapFromServer(targetPort, context.logger);
                var sourceSlotPortMap = context.clusterTestUtils.GetSlotPortMapFromServer(sourcePort, context.logger);

                var moved = false;
                foreach (var p in otherPorts)
                {
                    var movedPort = context.clusterTestUtils.GetMovedAddress(p, (ushort)slot, context.logger);
                    moved |= movedPort == targetPort;
                }

                // Check if slot is accessible only from target and not source,
                // and other nodes have been informed.
                if (moved && targetSlotPortMap.ContainsKey((ushort)slot) &&
                    !sourceSlotPortMap.ContainsKey((ushort)slot))
                    break;
            }

            context.logger.LogDebug("7. Checking configuration update done");
            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("8. ClusterSimpleMigrateSlotsTest done");
        }

        [Test, Order(7)]
        [Category("CLUSTER")]
        public void ClusterSimpleMigrateSlotsExpiry()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateSlotsExpiryTest started");
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyExpiryCount = 10;
            context.logger.LogDebug("1. Creating expired key data {keyExpiryCount}", keyExpiryCount);
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyExpiryCount, out var data, 1);
            Thread.Sleep(5000);

            var keyCountRet = context.clusterTestUtils.CountKeysInSlot(slot);
            ClassicAssert.AreEqual(keyCountRet, keyExpiryCount / 2);
            context.logger.LogDebug("2. Count keys in slot after expiry");

            keyCountRet = 100;
            context.logger.LogDebug("3. Creating slot data {keyCountRet} with expiry started", keyCountRet);

            var _slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyExpiryCount, out data, 20, new HashSet<int> { 7638 });
            var sourceNodeIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)_slot, context.logger);
            var targetNodeIndex = 2;
            ClassicAssert.AreNotEqual(_slot, slot);
            ClassicAssert.AreEqual(_slot, 7638);

            context.logger.LogDebug("4. Creating slot data {keyCountRet} with expiry done", keyCountRet);

            context.logger.LogDebug("5. Initiating migration");
            context.clusterTestUtils.MigrateSlots(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), new List<int>() { _slot }, logger: context.logger);
            context.logger.LogDebug("6. Finished migration");

            context.logger.LogDebug("7. Checking migrating keys started");
            do
            {
                _ = Thread.Yield();
                keyCountRet = context.clusterTestUtils.CountKeysInSlot(targetNodeIndex, slot, context.logger);
            } while (keyCountRet == -1 || keyCountRet > keyExpiryCount / 2);
            ClassicAssert.AreEqual(keyExpiryCount / 2, keyCountRet);
            context.logger.LogDebug("8. Checking migrating keys done");

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("9. ClusterSimpleMigrateSlotsExpiryTest done");
        }

        private (string, List<Tuple<int, byte[]>>) DoZADD(int nodeIndex, byte[] key, int memberCount, int memberSize = 8, int scoreMin = int.MinValue, int scoreMax = int.MaxValue)
        {
            var server = context.clusterTestUtils.GetServer(nodeIndex);
            List<Tuple<int, byte[]>> data = [];
            HashSet<int> scores = [];
            ICollection<object> args = [key];
            for (var i = 0; i < memberCount; i++)
            {
                var score = context.r.Next(scoreMin, scoreMax);
                while (scores.Contains(score))
                    score = context.r.Next(scoreMin, scoreMax);
                var member = new byte[memberSize];
                RandomBytes(ref member);

                data.Add(new(score, member));
                args.Add(score);
                args.Add(Encoding.ASCII.GetString(member));
            }

            try
            {
                var result = (string)server.Execute(0, "zadd", args);
                data.Sort((x, y) => x.Item1.CompareTo(y.Item1));
                return (result, data);
            }
            catch (Exception ex)
            {
                context.logger?.LogError(ex, "An error occured at ZADD");
                Assert.Fail();
                return ("ZADD error", data);
            }
        }

        private string DoZCOUNT(int nodeIndex, byte[] key, out int count, out string address, out int port, out int slot, int scoreMin = int.MinValue, int scoreMax = int.MaxValue, ILogger logger = null)
        {
            count = -1;
            var server = context.clusterTestUtils.GetServer(nodeIndex);
            ICollection<object> args =
            [
                Encoding.ASCII.GetString(key),
                scoreMin,
                scoreMax
            ];

            try
            {
                var result = server.Execute(0, "zcount", args, CommandFlags.NoRedirect);
                count = int.Parse((string)result);
                address = ((IPEndPoint)server.EndPoint).Address.ToString();
                port = ((IPEndPoint)server.EndPoint).Port;
                slot = ClusterTestUtils.HashSlot(key);
                return "OK";
            }
            catch (Exception e)
            {
                var tokens = e.Message.Split(' ');
                if (tokens.Length > 10 && tokens[2].Equals("MOVED"))
                {
                    address = tokens[5].Split(':')[0];
                    port = int.Parse(tokens[5].Split(':')[1]);
                    slot = int.Parse(tokens[8]);
                    logger?.LogDebug("MOVED: {address} {port} {slot}", address, port, slot);
                    return "MOVED";
                }
                else if (tokens.Length > 10 && tokens[0].Equals("Endpoint"))
                {
                    address = tokens[1].Split(':')[0];
                    port = int.Parse(tokens[1].Split(':')[1]);
                    slot = int.Parse(tokens[4]);
                    logger?.LogDebug("ASK: {address} {port} {slot}", address, port, slot);
                    return "ASK";
                }
                else if (e.Message.StartsWith("CLUSTERDOWN"))
                {
                    address = null;
                    port = -1;
                    slot = -1;
                    logger?.LogDebug("CLUSTERDOWN: {address} {port} {slot}", address, port, slot);
                    return "CLUSTERDOWN";
                }
                logger?.LogError(e, "An error occured at DoZCOUNT");
                address = null;
                port = -1;
                slot = -1;
                return e.Message;
            }
        }

        private (string, List<string>) DoZRANGE(int nodeIndex, byte[] key, out string address, out int port, out int slot, ILogger logger = null, int scoreMin = 0, int scoreMax = 100)
        {
            var server = context.clusterTestUtils.GetServer(nodeIndex);
            ICollection<object> args =
            [
                Encoding.ASCII.GetString(key),
                scoreMin,
                scoreMax
            ];
            try
            {
                var result = server.Execute(0, "zrange", args, CommandFlags.NoRedirect);
                address = ((IPEndPoint)server.EndPoint).Address.ToString();
                port = ((IPEndPoint)server.EndPoint).Port;
                slot = ClusterTestUtils.HashSlot(key);
                return ("OK", [.. ((RedisResult[])result).Select(x => (string)x)]);
            }
            catch (Exception e)
            {
                var tokens = e.Message.Split(' ');
                if (tokens.Length > 10 && tokens[2].Equals("MOVED"))
                {
                    address = tokens[5].Split(':')[0];
                    port = int.Parse(tokens[5].Split(':')[1]);
                    slot = int.Parse(tokens[8]);
                    logger?.LogWarning("MOVED: {address} {port} {slot}", address, port, slot);
                    return ("MOVED", null);
                }
                else if (tokens.Length > 10 && tokens[0].Equals("Endpoint"))
                {
                    address = tokens[1].Split(':')[0];
                    port = int.Parse(tokens[1].Split(':')[1]);
                    slot = int.Parse(tokens[4]);
                    logger?.LogWarning("ASK: {address} {port} {slot}", address, port, slot);
                    return ("ASK", null);
                }
                else if (e.Message.StartsWith("CLUSTERDOWN"))
                {
                    address = null;
                    port = -1;
                    slot = -1;
                    logger?.LogWarning("CLUSTERDOWN: {address} {port} {slot}", address, port, slot);
                    return ("CLUSTERDOWN", null);
                }
                logger?.LogError(e, "An error occured DoZRANGE");
                address = null;
                port = -1;
                slot = -1;
                return (e.Message, null);
            }
        }

        [Test, Order(8)]
        [Category("CLUSTER")]
        public void ClusterSimpleMigrateSlotsWithObjects()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateSlotsWithObjectsTest started");
            var Shards = defaultShards;
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var (_, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var key = Encoding.ASCII.GetBytes("{abc}0");
            var slot = ClusterTestUtils.HashSlot(key);
            var memberCount = 10;
            ClassicAssert.AreEqual(7638, slot);

            context.logger.LogDebug("1. Loading object keys data started");
            List<Tuple<int, byte[]>> memberPair;
            (_, memberPair) = DoZADD(sourceNodeIndex, key, memberCount);
            var resp = DoZCOUNT(sourceNodeIndex, key, out var count, out var _Address, out var _Port, out var _Slot, logger: context.logger);
            ClassicAssert.AreEqual(resp, "OK");
            ClassicAssert.AreEqual(count, memberCount);
            List<string> members;
            (resp, members) = DoZRANGE(sourceNodeIndex, key, out _Address, out _Port, out _Slot, context.logger);
            ClassicAssert.AreEqual(memberPair.Select(x => x.Item2).ToList(), members);

            context.logger.LogDebug("2. Loading object keys data done");
            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(sourceNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(targetNodeIndex);
            context.logger.LogDebug("3. Migrating slot {slot} started {sourceEndPoint.Port} to {targetEndPoint.Port} started", slot, sourceEndPoint.Port, targetEndPoint.Port);
            context.clusterTestUtils.MigrateSlots(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), new List<int>() { slot }, logger: context.logger);
            context.logger.LogDebug("4. Migrating slot {slot} started {sourceEndPoint.Port} to {targetEndPoint.Port} done", slot, sourceEndPoint.Port, targetEndPoint.Port);

            context.logger.LogDebug("5. Checking migrated keys started");
            count = 0;
            do
            {
                resp = DoZCOUNT(targetNodeIndex, key, out count, out _Address, out _Port, out _Slot, logger: context.logger);
            }
            while (!resp.Equals("OK"));
            ClassicAssert.AreEqual(count, memberCount);

            context.logger.LogDebug("6. Checking migrated keys done");

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            (resp, members) = DoZRANGE(targetNodeIndex, key, out _Address, out _Port, out _Slot);
            ClassicAssert.AreEqual(memberPair.Select(x => Encoding.ASCII.GetString(x.Item2)).ToList(), members, $"MESSAGE: {resp} {count}");
            context.logger.LogDebug("7. ClusterSimpleMigrateSlotsWithObjectsTest done");
        }

        [Test, Order(9)]
        [Category("CLUSTER")]
        public void ClusterSimpleMigrateKeys()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateKeysTest started");
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var otherNodeIndex = 0;
            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var keyCount = 10;
            var key = Encoding.ASCII.GetBytes("{abc}a");
            List<byte[]> keys = [];
            var _workingSlot = ClusterTestUtils.HashSlot(key);
            ClassicAssert.AreEqual(7638, _workingSlot);

            context.logger.LogDebug("1. Loading test keys {keyCount}", keyCount);
            for (var i = 0; i < keyCount; i++)
            {
                var newKey = new byte[key.Length];
                Array.Copy(key, 0, newKey, 0, key.Length);
                newKey[^1] = (byte)(newKey[^1] + i);
                keys.Add(newKey);
                ClassicAssert.AreEqual(_workingSlot, ClusterTestUtils.HashSlot(newKey));

                var resp = context.clusterTestUtils.SetKey(sourceNodeIndex, newKey, newKey, out _, out var endpoint, logger: context.logger);
                ClassicAssert.AreEqual(resp, ResponseState.OK);
                ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(sourceNodeIndex));
            }
            context.logger.LogDebug("2. Test keys loaded");

            // Start migration
            var respImport = context.clusterTestUtils.SetSlot(targetNodeIndex, _workingSlot, "IMPORTING", sourceNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respImport, "OK");
            context.logger.LogDebug("3. Set slot {_slot} to IMPORTING state on node {port}", _workingSlot, context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port);

            var respMigrate = context.clusterTestUtils.SetSlot(sourceNodeIndex, _workingSlot, "MIGRATING", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respMigrate, "OK");
            context.logger.LogDebug("4. Set slot {_slot} to MIGRATING state on node {port}", _workingSlot, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);

            var countKeys = context.clusterTestUtils.CountKeysInSlot(sourceNodeIndex, _workingSlot, context.logger);
            ClassicAssert.AreEqual(keyCount, countKeys);
            context.logger.LogDebug("5. CountKeysInSlot {countKeys}", countKeys);

            var keysInSlot = context.clusterTestUtils.GetKeysInSlot(sourceNodeIndex, _workingSlot, countKeys, context.logger);
            ClassicAssert.AreEqual(keys, keysInSlot);
            context.logger.LogDebug("6. GetKeysInSlot {keysInSlot.Count}", keysInSlot.Count);

            context.logger.LogDebug("7. MigrateKeys starting");
            context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), keysInSlot, context.logger);
            context.logger.LogDebug("8. MigrateKeys done");

            var respNodeTarget = context.clusterTestUtils.SetSlot(targetNodeIndex, _workingSlot, "NODE", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeTarget, "OK");
            context.logger.LogDebug("9a. SetSlot {_slot} to target NODE {port}", _workingSlot, context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port);
            context.clusterTestUtils.BumpEpoch(targetNodeIndex, waitForSync: true, logger: context.logger);

            var respNodeSource = context.clusterTestUtils.SetSlot(sourceNodeIndex, _workingSlot, "NODE", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeSource, "OK");
            context.logger.LogDebug("9b. SetSlot {_slot} to source NODE {port}", _workingSlot, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);
            context.clusterTestUtils.BumpEpoch(sourceNodeIndex, waitForSync: true, logger: context.logger);
            // End Migration

            context.logger.LogDebug("10. Checking config epoch");
            var targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);

            while (targetConfigEpochFromOther != targetConfigEpochFromTarget || targetConfigEpochFromSource != targetConfigEpochFromTarget)
            {
                _ = Thread.Yield();
                targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);
            }
            ClassicAssert.AreEqual(targetConfigEpochFromTarget, targetConfigEpochFromOther);
            ClassicAssert.AreEqual(targetConfigEpochFromTarget, targetConfigEpochFromSource);
            context.logger.LogDebug("11. Success config epoch");

            context.logger.LogDebug("13. Checking migrate keys starting");
            foreach (var _key in keys)
            {
                var resp = context.clusterTestUtils.GetKey(otherNodeIndex, _key, out var slot, out var endpoint, out var responseState, logger: context.logger);
                while (endpoint.Port != context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port && responseState != ResponseState.OK)
                {
                    resp = context.clusterTestUtils.GetKey(otherNodeIndex, _key, out slot, out endpoint, out responseState, logger: context.logger);
                }
                Assert.That(resp, Is.EqualTo("MOVED"));
                Assert.That(slot, Is.EqualTo(_workingSlot));
                Assert.That(endpoint, Is.EqualTo(context.clusterTestUtils.GetEndPoint(targetNodeIndex)));

                resp = context.clusterTestUtils.GetKey(targetNodeIndex, _key, out _, out _, out responseState, logger: context.logger);
                Assert.That(responseState, Is.EqualTo(ResponseState.OK));
                Assert.That(resp, Is.EqualTo(_key));
            }
            context.logger.LogDebug("14. Checking migrate keys done");

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("15. ClusterSimpleMigrateKeysTest done");
        }

        [TestCase(1, "16k", null)]
        [TestCase(4, "16k", null)]
        [TestCase(1, "1m", "16k")]
        [TestCase(1, "4k", "64k")]
        [TestCase(4, "1m", "16k")]
        [TestCase(4, "4k", "64k")]
        [Order(100)]
        [Category("CLUSTER")]
        public void ClusterMigrateLargeValueChunked(int pipelineDepth, string pageSize, string sendBufferSize)
        {
            context.logger.LogDebug("0. ClusterMigrateLargeValueChunked started");
            context.CreateInstances(defaultShards, useTLS: UseTLS, pageSize: pageSize, memorySize: "16m", lowMemory: true,
                migrationSendBufferSize: sendBufferSize, migrationPipelineDepth: pipelineDepth);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var otherNodeIndex = 0;
            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var keyCount = 4;
            var key = Encoding.ASCII.GetBytes("{abc}a");
            var _workingSlot = ClusterTestUtils.HashSlot(key);
            ClassicAssert.AreEqual(7638, _workingSlot);

            var keys = new List<byte[]>();
            var values = new Dictionary<byte[], byte[]>(new ByteArrayComparer());
            for (var i = 0; i < keyCount; i++)
            {
                var newKey = new byte[key.Length];
                Array.Copy(key, 0, newKey, 0, key.Length);
                newKey[^1] = (byte)(newKey[^1] + i);
                keys.Add(newKey);
                ClassicAssert.AreEqual(_workingSlot, ClusterTestUtils.HashSlot(newKey));

                // 96 KB exceeds every tested send buffer. ASCII so GetKey's string round-trips.
                var value = new byte[96 * 1024];
                for (var j = 0; j < value.Length; j++)
                    value[j] = (byte)('a' + ((i + j) % 26));
                values[newKey] = value;

                var resp = context.clusterTestUtils.SetKey(sourceNodeIndex, newKey, value, out _, out _, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, resp);
            }

            // Start migration
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, _workingSlot, "IMPORTING", sourceNodeId, logger: context.logger));
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, _workingSlot, "MIGRATING", targetNodeId, logger: context.logger));

            var keysInSlot = context.clusterTestUtils.GetKeysInSlot(sourceNodeIndex, _workingSlot, keyCount, context.logger);
            context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), keysInSlot, context.logger);

            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, _workingSlot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(targetNodeIndex, waitForSync: true, logger: context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, _workingSlot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(sourceNodeIndex, waitForSync: true, logger: context.logger);
            // End migration

            // Wait for config epoch to converge across nodes.
            var targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);
            while (targetConfigEpochFromOther != targetConfigEpochFromTarget || targetConfigEpochFromSource != targetConfigEpochFromTarget)
            {
                _ = Thread.Yield();
                targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);
            }

            // Verify each large value round-tripped to the target through the chunked path.
            foreach (var _key in keys)
            {
                var resp = context.clusterTestUtils.GetKey(otherNodeIndex, _key, out var slot, out var endpoint, out var responseState, logger: context.logger);
                while (endpoint.Port != context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port && responseState != ResponseState.OK)
                    resp = context.clusterTestUtils.GetKey(otherNodeIndex, _key, out slot, out endpoint, out responseState, logger: context.logger);
                Assert.That(resp, Is.EqualTo("MOVED"));
                Assert.That(slot, Is.EqualTo(_workingSlot));
                Assert.That(endpoint, Is.EqualTo(context.clusterTestUtils.GetEndPoint(targetNodeIndex)));

                resp = context.clusterTestUtils.GetKey(targetNodeIndex, _key, out _, out _, out responseState, logger: context.logger);
                Assert.That(responseState, Is.EqualTo(ResponseState.OK));
                Assert.That(resp, Is.EqualTo(Encoding.ASCII.GetString(values[_key])));
            }

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("Done ClusterMigrateLargeValueChunked");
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
        [Category("CLUSTER")]
        [Explicit("Heavy: builds up to a >6 GB hash object (needs ~20 GB RAM); run on demand. Exercises migration object chunking past the 2 GB (int-overflow) boundary via the in-epoch segmented serialize.")]
        public void ClusterMigrateHugeObjectChunked(
            [Values(1024L * 1024 * 1024, 6L * 1024 * 1024 * 1024)] long targetBytes)
        {
            // Migrate a single large hash whose serialized form exceeds the send buffer (and, at 6 GB, int.MaxValue). The object
            // value is serialized in-epoch into segments and sent as ChunkedLogRecord chunks; the target reassembles the object
            // via a ReadOnlySequence.
            const int fieldSize = 16 * 1024 * 1024;              // 16 MB per field
            var fieldCount = (int)(targetBytes / fieldSize);

            context.CreateInstances(defaultShards, useTLS: UseTLS, memorySize: "16g");
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var key = "{abc}hugehash";
            var slot = ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            ClassicAssert.AreEqual(7638, slot);

            // Build the hash on the source (cluster routes by key slot).
            var db = context.clusterTestUtils.GetDatabase();
            for (var i = 0; i < fieldCount; i++)
                db.HashSet(key, "f" + i, MakeHashFieldBytes(i, fieldSize));
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));

            // Migrate the slot source -> target.
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "IMPORTING", sourceNodeId, logger: context.logger));
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "MIGRATING", targetNodeId, logger: context.logger));

            var keysInSlot = context.clusterTestUtils.GetKeysInSlot(sourceNodeIndex, slot, 1, context.logger);
            context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), keysInSlot, context.logger);

            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(targetNodeIndex, waitForSync: true, logger: context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(sourceNodeIndex, waitForSync: true, logger: context.logger);

            // Verify each field on the target (reads route to the new slot owner).
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));
            for (var i = 0; i < fieldCount; i++)
                ClassicAssert.AreEqual(MakeHashFieldBytes(i, fieldSize), (byte[])db.HashGet(key, "f" + i), $"field f{i}");

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
        }

        [Test, Order(102)]
        [Category("CLUSTER")]
        public void ClusterMigrateLargeObjectMultiLogAofReplay()
        {
            // Migrate a large hash into a target whose AOF is split across multiple physical sublogs (sublogCount: 2).
            // On the target the migrated object is logged to its multiLog AOF via the chunked object path
            // (GarnetLog.EnqueueObjectChunked selects a physical sublog by key hash and streams the value as
            // AofShardedChunkHeader chunk records, rather than the single-log AofBasicChunkHeader path). Restarting the
            // target with recovery replays that multiLog AOF, so the migrated object must be reconstructed from the
            // sharded chunk records - exercising both the sharded chunked-object write and the multiLog chunked recovery.
            context.logger.LogDebug("0. ClusterMigrateLargeObjectMultiLogAofReplay started");

            // Small main-store page => small migration send buffer (1 << PageSizeBits), so the object migrates over the
            // wire via the chunked path. Small AOF page => the target streams the object as several AOF chunk records.
            // enableAOF + tryRecover let the target replay its AOF on restart; sublogCount: 2 forces the sharded
            // (multi physical sublog) chunk write + recovery path.
            context.CreateInstances(defaultShards, useTLS: UseTLS, enableAOF: true, tryRecover: true, sublogCount: 2,
                pageSize: "16k", AofPageSize: "32k", memorySize: "1m", lowMemory: true);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var key = "{abc}mlhash";
            var slot = ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            ClassicAssert.AreEqual(7638, slot);

            // Build a hash far larger than the AOF page: 200 * 4 KB => ~800 KB object streamed as many AOF chunk
            // records on the target's selected sublog. Each individual HSET is a small AOF entry that fits the page.
            const int fieldCount = 200;
            const int fieldSize = 4 * 1024;
            var db = context.clusterTestUtils.GetDatabase();
            for (var i = 0; i < fieldCount; i++)
                db.HashSet(key, "f" + i, MakeHashFieldBytes(i, fieldSize));
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));

            // Migrate the single-key slot source -> target.
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "IMPORTING", sourceNodeId, logger: context.logger));
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "MIGRATING", targetNodeId, logger: context.logger));

            var keysInSlot = context.clusterTestUtils.GetKeysInSlot(sourceNodeIndex, slot, 1, context.logger);
            context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), keysInSlot, context.logger);

            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(targetNodeIndex, waitForSync: true, logger: context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "NODE", targetNodeId, logger: context.logger));
            context.clusterTestUtils.BumpEpoch(sourceNodeIndex, waitForSync: true, logger: context.logger);

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);

            // The target owns the slot now; verify the migrated object round-tripped (reads route to the target).
            ClassicAssert.AreEqual(fieldCount, db.HashLength(key));
            for (var i = 0; i < fieldCount; i++)
                ClassicAssert.AreEqual(MakeHashFieldBytes(i, fieldSize), (byte[])db.HashGet(key, "f" + i), $"field f{i} (pre-restart)");

            // Restart the target with recovery: ensureAofFlush commits the multiLog AOF before shutdown, then startup
            // replays it and must reconstruct the migrated object from the sharded chunk records.
            context.RestartNode(targetNodeIndex, ensureAofFlush: true);
            context.CreateConnection(useTLS: UseTLS);
            db = context.clusterTestUtils.GetDatabase();

            // Wait for the recovered target to finish loading (it may transiently report LOADING/MOVED/CLUSTERDOWN),
            // then verify every field survived the multiLog AOF replay.
            while (true)
            {
                try
                {
                    if (db.HashLength(key) == fieldCount)
                        break;
                }
                catch (RedisException) { /* target still loading/redirecting right after restart; retry */ }
                ClusterTestUtils.BackOff(cancellationToken: context.cts.Token);
            }
            for (var i = 0; i < fieldCount; i++)
                ClassicAssert.AreEqual(MakeHashFieldBytes(i, fieldSize), (byte[])db.HashGet(key, "f" + i), $"field f{i} (post-restart AOF replay)");

            context.logger.LogDebug("Done ClusterMigrateLargeObjectMultiLogAofReplay");
        }

        [Test, Order(103)]
        [Category("CLUSTER")]
        public void ClusterScriptWritingAKeyBeingMigratedDoesNotStallTheMigration([Values("SET", "APPEND")] string command)
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS, enableLua: true);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            const string key = "{abc}a";
            var keyBytes = Encoding.ASCII.GetBytes(key);
            var slot = ClusterTestUtils.HashSlot(keyBytes);
            ClassicAssert.AreEqual(7638, slot);
            ClassicAssert.AreEqual(ResponseState.OK, context.clusterTestUtils.SetKey(sourceNodeIndex, keyBytes, "v"u8.ToArray(), out _, out _, logger: context.logger));

            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "IMPORTING", sourceNodeId, logger: context.logger));
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "MIGRATING", targetNodeId, logger: context.logger));

            // The script is still running when the migration starts, and writes the key only afterwards. The migration
            // waits for every session, this one included, to move past the configuration it changes, while the script's
            // write waits for the migration to release the key; each must be able to proceed. SET is served by the script
            // fast path, APPEND by RESP dispatch.
            var script = $"local start = os.clock() while os.clock() - start < 2 do end return redis.call('{command}', KEYS[1], 'script')";
            using var scriptClient = context.clusterTestUtils.CreateGarnetClientSession(sourceNodeIndex, useTLS: UseTLS);
            scriptClient.Connect();
            var eval = scriptClient.ExecuteAsync("EVAL", script, "1", key);

            Thread.Sleep(500);
            var migrate = Task.Run(() => context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), [keyBytes], context.logger));

            var evalFinished = eval.ContinueWith(static _ => { }, TaskScheduler.Default);
            ClassicAssert.IsTrue(Task.WaitAll([evalFinished, migrate], TimeSpan.FromSeconds(30)), "The script and the migration of the key it writes deadlocked");

            // The key moved while the script waited, so the write is redirected to the node that now holds it
            var exception = Assert.Throws<Exception>(() => eval.GetAwaiter().GetResult());
            StringAssert.Contains("ASK", exception.Message);
        }

        [Test, Order(104)]
        [Category("CLUSTER")]
        public void ClusterMigrateSlotsDoesNotCopyReadsToTail()
        {
            const int sourceNodeIndex = 0;
            const int targetNodeIndex = 1;
            const int keyCount = 4000;
            const int valueLength = 1024;
            const long totalValueBytes = (long)keyCount * valueLength;

            // The source copies reads of immutable records to the tail, and its log holds far less than the data, so most
            // migrated records are read from disk or the read-only region.
            context.CreateInstances(2, useTLS: UseTLS, pageSize: "16k", memorySize: "1m", lowMemory: true);
            context.nodeOptions[sourceNodeIndex].CopyReadsToTail = true;
            context.RestartNode(sourceNodeIndex);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keys = new List<byte[]>(keyCount);
            var value = new byte[valueLength];
            for (var i = 0; i < keyCount; i++)
            {
                var key = Encoding.ASCII.GetBytes($"{{abc}}{i}");
                for (var j = 0; j < value.Length; j++)
                    value[j] = (byte)('a' + ((i + j) % 26));
                ClassicAssert.AreEqual(ResponseState.OK, context.clusterTestUtils.SetKey(sourceNodeIndex, key, value, out _, out _, logger: context.logger));
                keys.Add(key);
            }
            var slot = ClusterTestUtils.HashSlot(keys[0]);

            var sourceLog = context.nodes[sourceNodeIndex].Provider.StoreWrapper.store.Log;
            ClassicAssert.Greater(sourceLog.ReadOnlyAddress - sourceLog.BeginAddress, totalValueBytes / 2, "Most records must be immutable before migration");
            var tailBefore = sourceLog.TailAddress;

            context.clusterTestUtils.MigrateSlotsIndex(sourceNodeIndex, targetNodeIndex, [slot], logger: context.logger);

            // Migration runs asynchronously: wait until the target serves every key and the source has finished cleanup
            for (var i = 0; i < keyCount; i++)
            {
                for (var j = 0; j < value.Length; j++)
                    value[j] = (byte)('a' + ((i + j) % 26));
                var resp = context.clusterTestUtils.GetKey(targetNodeIndex, keys[i], out _, out _, out var responseState, logger: context.logger);
                while (responseState != ResponseState.OK)
                {
                    ClusterTestUtils.BackOff(cancellationToken: context.cts.Token, msg: $"Target did not serve migrated key {i} ({responseState})");
                    resp = context.clusterTestUtils.GetKey(targetNodeIndex, keys[i], out _, out _, out responseState, logger: context.logger);
                }
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(value), resp);
            }
            context.clusterTestUtils.WaitForSlotOwnership(sourceNodeIndex, context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger), [slot, slot], context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceNodeIndex, logger: context.logger);
            ClassicAssert.AreEqual(keyCount, context.clusterTestUtils.CountKeysInSlot(targetNodeIndex, slot, context.logger));

            // Migration itself appends little to the source log; copying the migrated records to the tail would append about
            // the size of the immutable data.
            var tailGrowth = sourceLog.TailAddress - tailBefore;
            ClassicAssert.Less(tailGrowth, totalValueBytes / 8, $"Migration grew the source log by {tailGrowth} bytes");
        }

        [Test, Order(10)]
        [Category("CLUSTER")]
        public void ClusterSimpleMigrateKeysWithObjects()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateKeysWithObjectsTest started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var (_, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var otherNodeIndex = 0;
            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var memberCount = 10;
            var keyCount = 10;
            var key = Encoding.ASCII.GetBytes("{abc}a");
            List<byte[]> keys = [];
            var _slot = ClusterTestUtils.HashSlot(key);
            ClassicAssert.AreEqual(7638, _slot);

            context.logger.LogDebug("1. Creating data started {keyCount}", keyCount);
            Dictionary<byte[], List<Tuple<int, byte[]>>> data = new(new ByteArrayComparer());
            for (var i = 0; i < keyCount; i++)
            {
                var newKey = new byte[key.Length];
                Array.Copy(key, 0, newKey, 0, key.Length);
                newKey[^1] = (byte)(newKey[^1] + i);
                keys.Add(newKey);
                ClassicAssert.AreEqual(_slot, ClusterTestUtils.HashSlot(newKey));

                var (_, memberPair) = DoZADD(sourceNodeIndex, newKey, memberCount);
                data.Add(newKey, memberPair);
            }

            context.logger.LogDebug("2. Creating data done {keyCount}", keyCount);

            string _Address;
            int _Port;
            int _Slot;
            context.logger.LogDebug("3. Checking keys before migration started");
            foreach (var _key in data.Keys)
            {
                var resp = DoZCOUNT(sourceNodeIndex, key, out var count, out _Address, out _Port, out _Slot, logger: context.logger);
                ClassicAssert.AreEqual("OK", resp);
                ClassicAssert.AreEqual(data[_key].Count, count);

                List<string> members;
                (resp, members) = DoZRANGE(sourceNodeIndex, _key, out _Address, out _Port, out _Slot);
                var expectedMembers = data[_key].Select(x => Encoding.ASCII.GetString(x.Item2)).ToList();
                ClassicAssert.AreEqual(expectedMembers, members);
                context.logger.LogDebug("2. Loading object keys data done");
            }
            context.logger.LogDebug("4. Checking keys before migration done");

            // Start Migration
            var respImport = context.clusterTestUtils.SetSlot(targetNodeIndex, _slot, "IMPORTING", sourceNodeId, logger: context.logger);
            ClassicAssert.AreEqual("OK", respImport, "IMPORTING");
            context.logger.LogDebug("5. Set slot {_slot} to IMPORTING state on node {port}", _slot, context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port);

            var respMigrate = context.clusterTestUtils.SetSlot(sourceNodeIndex, _slot, "MIGRATING", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual("OK", respMigrate, "MIGRATING");
            context.logger.LogDebug("6. Set slot {_slot} to MIGRATING state on node {port}", _slot, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);

            var countKeys = context.clusterTestUtils.CountKeysInSlot(sourceNodeIndex, _slot, context.logger);
            ClassicAssert.AreEqual(keyCount, countKeys);
            context.logger.LogDebug("7. CountKeysInSlot {countKeys}", countKeys);

            var keysInSlot = context.clusterTestUtils.GetKeysInSlot(sourceNodeIndex, _slot, countKeys, context.logger);
            ClassicAssert.AreEqual(keys, keysInSlot);
            context.logger.LogDebug("8. GetKeysInSlot {keysInSlot.Count}", keysInSlot.Count);

            context.logger.LogDebug("9. MigrateKeys starting");
            context.clusterTestUtils.MigrateKeys(context.clusterTestUtils.GetEndPoint(sourceNodeIndex), context.clusterTestUtils.GetEndPoint(targetNodeIndex), keysInSlot, context.logger);
            context.logger.LogDebug("10. MigrateKeys done");

            var respNodeTarget = context.clusterTestUtils.SetSlot(targetNodeIndex, _slot, "NODE", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeTarget, "OK");
            context.logger.LogDebug("9a. SetSlot {_slot} to target NODE {port}", _slot, context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port);
            var respNodeSource = context.clusterTestUtils.SetSlot(sourceNodeIndex, _slot, "NODE", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeSource, "OK");
            context.logger.LogDebug("9b. SetSlot {_slot} to source NODE {port}", _slot, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);
            // End Migration

            context.logger.LogDebug("10. Checking config epoch");
            var targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
            var targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);

            while (targetConfigEpochFromOther != targetConfigEpochFromTarget || targetConfigEpochFromSource != targetConfigEpochFromTarget)
            {
                _ = Thread.Yield();
                targetConfigEpochFromTarget = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(targetNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromSource = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(sourceNodeIndex, targetNodeId, context.logger);
                targetConfigEpochFromOther = context.clusterTestUtils.GetConfigEpochOfNodeFromNodeIndex(otherNodeIndex, targetNodeId, context.logger);
            }
            ClassicAssert.AreEqual(targetConfigEpochFromTarget, targetConfigEpochFromOther);
            ClassicAssert.AreEqual(targetConfigEpochFromTarget, targetConfigEpochFromSource);
            context.logger.LogDebug("11. Success config epoch");

            context.logger.LogDebug("14. Checking migrate keys starting");
            foreach (var _key in data.Keys)
            {
                var resp = DoZCOUNT(targetNodeIndex, key, out var count, out _Address, out _Port, out _Slot, logger: context.logger);
                ClassicAssert.AreEqual(resp, "OK");
                ClassicAssert.AreEqual(data[_key].Count, count, $"key: {Encoding.UTF8.GetString(_key)}");

                List<string> members;
                (resp, members) = DoZRANGE(targetNodeIndex, _key, out _Address, out _Port, out _Slot, context.logger);
                var expectedMembers = data[_key].Select(x => Encoding.ASCII.GetString(x.Item2)).ToList();
                ClassicAssert.AreEqual(expectedMembers, members);
                context.logger.LogDebug("2. Loading object keys data done");
            }
            context.logger.LogDebug("15. Checking migrate keys done");
            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
            context.logger.LogDebug("16. ClusterSimpleMigrateKeysWithObjectsTest done");
        }

        int setsExecuted = 0;
        private async Task<(string, string, int)> OperateOnSlotTask(int slot, int srcNodeIndex, int dstNodeIndex)
        {
            using var c = context.clusterTestUtils.CreateGarnetClientSession(srcNodeIndex, useTLS: UseTLS);
            var port = context.clusterTestUtils.GetEndPoint(dstNodeIndex).Port;

            var r = new Random(slot);
            var buffer = new byte[16];
            context.clusterTestUtils.RandomBytesRestrictedToSlot(ref r, ref buffer, slot);
            var key = Encoding.ASCII.GetString(buffer);
            string value = null;
            ClassicAssert.AreEqual(slot, ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(key)));

            string[] GET = ["GET", key];
            string[] SET = ["SET", key, value];

            c.Connect();
            while (true)
            {
                try
                {
                    var set = r.Next(0, 100) < 50;

                    if (set)
                    {
                        ClusterTestUtils.RandomBytes(ref r, ref buffer);
                        SET[2] = Encoding.ASCII.GetString(buffer);
                        var resp = await c.ExecuteAsync(SET).ConfigureAwait(false);
                        ClassicAssert.AreEqual("OK", resp);
                        value = SET[2];
                        Interlocked.Increment(ref setsExecuted);
                    }
                    else
                    {
                        var resp = await c.ExecuteAsync(GET).ConfigureAwait(false);
                        ClassicAssert.AreEqual(SET[2], resp);
                    }
                }
                catch (Exception ex)
                {
                    var msg = ex.Message;
                    if (msg.StartsWith("MOVED"))
                    {
                        AssertMOVEDorASK(msg);
                        break;
                    }
                    else if (msg.StartsWith("CLUSTERDOWN"))
                    {
                        ClassicAssert.Fail($"{slot}: {msg}");
                    }
                    else if (msg.StartsWith("TRYAGAIN"))
                    {
                        // We will try until MOVED
                    }
                    else if (msg.StartsWith("ASK"))
                    {
                        AssertMOVEDorASK(msg);
                    }
                    else
                    {
                        ClassicAssert.Fail($"{slot}: {msg}");
                    }
                }

                void AssertMOVEDorASK(string msg)
                {
                    var data = msg.Split(" ");
                    var _slot = data[1];
                    var _port = data[2].Split(":")[1];
                    ClassicAssert.AreEqual(slot, int.Parse(_slot));
                    ClassicAssert.AreEqual(port, int.Parse(_port));
                }
            }
            return (key, value, slot);
        }

        [Test, Order(11), CancelAfter(testTimeout)]
        [Category("CLUSTER")]
        public async Task ClusterSimpleMigrateContinuousReadWrite(CancellationToken cancellationToken)
        {
            var shards = 2;
            var srcNodeIndex = 0;
            var dstNodeIndex = 1;
            context.CreateInstances(shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            //_ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(srcNodeIndex, [(0, 16383)], addslot: true, logger: context.logger));

            context.clusterTestUtils.SetConfigEpoch(srcNodeIndex, srcNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(dstNodeIndex, dstNodeIndex + 2, logger: context.logger);
            context.clusterTestUtils.Meet(srcNodeIndex, dstNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(dstNodeIndex, srcNodeIndex, logger: context.logger);
            // MIGRATE is issued against the source, so the source has to know the target endpoint
            context.clusterTestUtils.WaitUntilNodeIsKnown(srcNodeIndex, dstNodeIndex, logger: context.logger);
            var migrateSlots = new List<int> { 0, 10 };

            // Start operations
            List<Task<(string, string, int)>> tasks = [];
            for (var slot = migrateSlots[0]; slot < migrateSlots[1]; slot++)
            {
                var task = OperateOnSlotTask(slot: slot, srcNodeIndex: srcNodeIndex, dstNodeIndex);
                tasks.Add(task);
            }

            // Wait until few sets have executed
            while (setsExecuted < 100)
                await Task.Delay(100, cancellationToken).ConfigureAwait(false);

            // Initiate migration
            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(srcNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(dstNodeIndex);
            context.clusterTestUtils.MigrateSlots(sourceEndPoint, targetEndPoint, migrateSlots, range: true, logger: context.logger);

            // Wait until all operations are done
            _ = await Task.WhenAll(tasks).WaitAsync(cancellationToken).ConfigureAwait(false);

            // Validate data on target node
            foreach (var task in tasks)
            {
                var (key, value, slot) = await task.ConfigureAwait(false);
                ClassicAssert.AreEqual(slot, ClusterTestUtils.HashSlot(Encoding.ASCII.GetBytes(key)));

                var retry = true;
                while (retry)
                {
                    try
                    {
                        var c = context.clusterTestUtils.GetGarnetClientSession(dstNodeIndex, useTLS: UseTLS);
                        var result = await c.ExecuteAsync(["GET", key]).WaitAsync(cancellationToken).ConfigureAwait(false);
                        ClassicAssert.AreEqual(value, result);
                        retry = false;
                    }
                    catch (Exception)
                    {
                        retry = true;
                        ClusterTestUtils.BackOff();
                    }
                }
            }
        }

        [Test, Order(12)]
        [Category("CLUSTER")]
        public void ClusterSimpleTxn()
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            List<(string, ICollection<object>)> commands = [];
            var keyA = new RedisKey("{wxz}A");
            var keyB = new RedisKey("{wxz}B");

            commands.Add(("set", new List<object>() { keyA, "1" }));
            commands.Add(("set", new List<object>() { keyB, "2" }));
            commands.Add(("get", new List<object>() { keyA }));
            commands.Add(("get", new List<object>() { keyB }));

            var resp = context.clusterTestUtils.ExecuteTxnForShard(0, commands);
            ClassicAssert.AreEqual(ResponseState.CLUSTERDOWN, resp.state);

            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            var config = context.clusterTestUtils.ClusterNodes(0);

            var nodeForKeyA = config.GetBySlot(keyA);
            var nodeForKeyB = config.GetBySlot(keyB);
            ClassicAssert.AreEqual(nodeForKeyA, nodeForKeyB);

            resp = context.clusterTestUtils.ExecuteTxnForShard(0, commands);
            ClassicAssert.AreEqual(ResponseState.OK, resp.state);

            var arrResult = (RedisResult[])resp.result;
            ClassicAssert.AreEqual("OK", (string)arrResult[0]);
            ClassicAssert.AreEqual("OK", (string)arrResult[1]);
            ClassicAssert.AreEqual("1", (string)arrResult[2]);
            ClassicAssert.AreEqual("2", (string)arrResult[3]);

            resp = context.clusterTestUtils.ExecuteTxnForShard(1, commands);
            ClassicAssert.AreEqual(ResponseState.MOVED, resp.state);
        }

        private static readonly object[] _slotranges =
        [
            new object[] { new List<int>() { 5500, 5510 } },
            new object[] { new List<int>() { 6000, 6015, 9020, 9050 } }
        ];

        [Test, Order(13)]
        [Category("CLUSTER")]
        [TestCaseSource("_slotranges")]
        public void ClusterSimpleMigrateSlotsRanges(List<int> migrateRange)
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateSlotsRanges started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var config = context.clusterTestUtils.ClusterNodes(sourceNodeIndex, context.logger).Nodes.First();
            ClassicAssert.IsTrue(config.IsMyself);

            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(sourceNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(targetNodeIndex);
            context.clusterTestUtils.MigrateSlots(
                sourceEndPoint,
                targetEndPoint,
                migrateRange,
                range: true,
                logger: context.logger);

            while (true)
            {
                var _config = context.clusterTestUtils.ClusterNodes(targetNodeIndex, context.logger);
                var success = true;
                for (var i = 0; i < migrateRange.Count; i += 2)
                {
                    var start = migrateRange[i];
                    var end = migrateRange[i + 1];

                    for (var j = start; j <= end; j++)
                    {
                        var node = _config.GetBySlot(j);
                        if (!node.NodeId.Equals(targetNodeId))
                            success = false;
                    }
                }
                if (success)
                    break;

                _ = Thread.Yield();
            }

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
        }

        [Test, Order(14)]
        [Category("CLUSTER")]
        [TestCaseSource("_slotranges")]
        public void ClusterSimpleMigrateWithAuth(List<int> migrateRange)
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateWithAuth started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 1;
            var targetNodeIndex = 2;
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var config = context.clusterTestUtils.ClusterNodes(sourceNodeIndex, context.logger).Nodes.First();
            ClassicAssert.IsTrue(config.IsMyself);

            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(sourceNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(targetNodeIndex);
            context.clusterTestUtils.MigrateSlots(
                sourceEndPoint,
                targetEndPoint,
                migrateRange,
                range: true,
                authPassword: authPassword,
                logger: context.logger);

            while (true)
            {
                var _config = context.clusterTestUtils.ClusterNodes(targetNodeIndex, context.logger);
                var success = true;
                for (var i = 0; i < migrateRange.Count; i += 2)
                {
                    var start = migrateRange[i];
                    var end = migrateRange[i + 1];

                    for (int j = start; j <= end; j++)
                    {
                        var node = _config.GetBySlot(j);
                        if (!node.NodeId.Equals(targetNodeId))
                            success = false;
                    }
                }
                if (success)
                    break;

                _ = Thread.Yield();
            }

            context.clusterTestUtils.WaitForMigrationCleanup(logger: context.logger);
        }

        [Test, Order(15)]
        [Category("CLUSTER")]
        public async Task ClusterAllowWritesDuringMigrateTestAsync()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateTestWithReadWrite started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyExists = Encoding.ASCII.GetBytes("{abc}01");
            var keyNotExists = Encoding.ASCII.GetBytes("{abc}02");
            var oldValue = Encoding.ASCII.GetBytes("initialValue");
            var newValue = Encoding.ASCII.GetBytes("newValue");

            var config = context.clusterTestUtils.ClusterNodes(0, logger: context.logger);
            var srcNode = config.GetBySlot(keyExists);
            var _srcNode = config.GetBySlot(keyNotExists);
            ClassicAssert.AreEqual(srcNode.NodeId, _srcNode.NodeId);

            // Create key before migration
            var status = context.clusterTestUtils.SetKey(srcNode.EndPoint.ToIPEndPoint(), keyExists, oldValue, out _, out _, logger: context.logger);
            ClassicAssert.AreEqual(ResponseState.OK, status);

            // Get slot mapping
            var slot = context.clusterTestUtils.ClusterKeySlot(srcNode.EndPoint.ToIPEndPoint(), Encoding.ASCII.GetString(keyExists));
            var tgtNode = await context.clusterTestUtils.GetAnyOtherNodeAsync(srcNode.EndPoint.ToIPEndPoint(), logger: context.logger).ConfigureAwait(false);

            // Set slot to IMPORTING state
            var resp = context.clusterTestUtils.SetSlot(tgtNode.EndPoint.ToIPEndPoint(), slot, "IMPORTING", srcNode.NodeId);
            ClassicAssert.AreEqual("OK", resp);

            // Set slot to MIGRATING state
            resp = context.clusterTestUtils.SetSlot(srcNode.EndPoint.ToIPEndPoint(), slot, "MIGRATING", tgtNode.NodeId);
            ClassicAssert.AreEqual("OK", resp);

            // Operate on existing key during migration
            OperateOnExistingKey(srcNode.EndPoint, keyExists, oldValue, newValue);

            // Operate on non-existing key during migration
            OperateOnNonExistentKey(srcNode.EndPoint, keyNotExists, oldValue);

            // Run background write workload
            var task = Task.Run(() => WriteWorkload(srcNode.EndPoint.ToIPEndPoint(), keyExists));

            Thread.Sleep(TimeSpan.FromSeconds(2));

            // Migrate key to target node
            context.clusterTestUtils.MigrateKeys(srcNode.EndPoint.ToIPEndPoint(), tgtNode.EndPoint.ToIPEndPoint(), [keyExists], context.logger);

            // Wait for write workload to finish
            // Should finish when ResponseState != OK which means migration has completed
            oldValue = task.Result;
            oldValue ??= newValue;

            // Operate on migrated key that should not exist so the expected response will be redirect ASK
            OperateOnNonExistentKey(srcNode.EndPoint, keyExists, newValue);

            // Assign slot to target node
            var respNodeTarget = context.clusterTestUtils.SetSlot(tgtNode.EndPoint.ToIPEndPoint(), slot, "NODE", tgtNode.NodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeTarget, "OK");
            context.clusterTestUtils.BumpEpoch(tgtNode.EndPoint.ToIPEndPoint(), waitForSync: true, logger: context.logger);

            // Relinquish slot ownership from source node
            var respNodeSource = context.clusterTestUtils.SetSlot(srcNode.EndPoint.ToIPEndPoint(), slot, "NODE", tgtNode.NodeId, logger: context.logger);
            ClassicAssert.AreEqual(respNodeSource, "OK");
            context.clusterTestUtils.BumpEpoch(srcNode.EndPoint.ToIPEndPoint(), waitForSync: true, logger: context.logger);

            // Operate on existing key after migration
            OperateOnExistingKey(tgtNode.EndPoint, keyExists, oldValue, newValue);

            // Operate on non existent when slot is in MIGRATING state
            void OperateOnNonExistentKey(EndPoint endPoint, byte[] key, byte[] value)
            {
                // Perform write => expected response ASK
                status = context.clusterTestUtils.SetKey(endPoint.ToIPEndPoint(), key, value, out var _slot, out var actualEndpoint, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.ASK, status);
                ClassicAssert.AreEqual(slot, _slot);
                ClassicAssert.AreEqual(tgtNode.EndPoint.ToIPEndPoint(), actualEndpoint);

                // Perform read => expected response ASK
                _ = context.clusterTestUtils.GetKey(endPoint.ToIPEndPoint(), key, out _slot, out actualEndpoint, out status, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.ASK, status);
                ClassicAssert.AreEqual(slot, _slot);
                ClassicAssert.AreEqual(tgtNode.EndPoint.ToIPEndPoint(), actualEndpoint);
            }

            // Operate on existing key when slot is in MIGRATING state
            void OperateOnExistingKey(EndPoint endPoint, byte[] key, byte[] oldValue, byte[] newValue)
            {
                // Perform read => expected response OK
                var _value = context.clusterTestUtils.GetKey(endPoint.ToIPEndPoint(), keyExists, out _, out _, out status, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, status);
                ClassicAssert.AreEqual(oldValue, _value);

                //  Perform write => expected response OK
                status = context.clusterTestUtils.SetKey(endPoint.ToIPEndPoint(), key, newValue, out _, out _, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, status);

                // Perform read => expected response OK
                _value = context.clusterTestUtils.GetKey(endPoint.ToIPEndPoint(), keyExists, out _, out _, out status, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, status);
                ClassicAssert.AreEqual(newValue, _value);
            }

            Task<byte[]> WriteWorkload(IPEndPoint endPoint, byte[] key, int keyLen = 16)
            {
                var value = new byte[keyLen];
                byte[] setValue = null;
                while (true)
                {
                    context.clusterTestUtils.RandomBytes(ref value);
                    var status = context.clusterTestUtils.SetKey(endPoint, key, value, out _, out _, logger: context.logger);

                    if (status == ResponseState.OK)
                    {
                        setValue ??= new byte[keyLen];
                        // If succeeded keep track of setValue
                        value.AsSpan().CopyTo(setValue.AsSpan());
                    }
                    else
                        // If failed then return last setValue
                        return Task.FromResult(setValue);
                }
            }
        }

        [Test, Order(16)]
        [Category("CLUSTER")]
        public void ClusterMigrateForgetTest()
        {
            context.logger.LogDebug("0. ClusterSimpleMigrateSlotsRanges started");
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var sourceNodeIndex = 0;
            var targetNodeIndex = 1;
            var sourceNodeId = context.clusterTestUtils.ClusterMyId(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.ClusterMyId(targetNodeIndex, context.logger);

            var numSlots = 3;
            for (var slot = 0; slot < numSlots; slot++)
            {
                var migresp = context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "MIGRATING", targetNodeId, context.logger);
                ClassicAssert.AreEqual("OK", migresp);

                var slotState = context.clusterTestUtils.SlotState(sourceNodeIndex, slot, context.logger);
                ClassicAssert.AreEqual(3, slotState.Length);
                ClassicAssert.AreEqual(slot.ToString(), slotState[0]);
                ClassicAssert.AreEqual(">", slotState[1]);
                ClassicAssert.AreEqual(targetNodeId, slotState[2]);
            }

            var resp = context.clusterTestUtils.ClusterForget(sourceNodeIndex, targetNodeId, 100, context.logger);
            ClassicAssert.AreEqual("OK", resp);

            for (var slot = 0; slot < numSlots; slot++)
            {
                var slotState = context.clusterTestUtils.SlotState(sourceNodeIndex, slot, context.logger);
                ClassicAssert.AreEqual(3, slotState.Length);
                ClassicAssert.AreEqual(slot.ToString(), slotState[0]);
                ClassicAssert.AreEqual("=", slotState[1]);
                ClassicAssert.AreEqual(sourceNodeId, slotState[2]);
            }
        }

        [Test]
        [Category("CLUSTER")]
        public void ClusterMigrateAllSlotsRebuildsStoreAddresses()
        {
            const int sourceIndex = 0;
            const int targetIndex = 1;
            const int oldKeyCount = 64;
            const int liveKeyCount = 16;
            var oldValue = new string('a', 512);
            var liveValue = new string('b', 64);
            context.CreateInstances(2, useTLS: UseTLS, enableAOF: true);
            context.CreateConnection(useTLS: UseTLS);
            context.clusterTestUtils.MeetAndAssignSlots(sourceIndex, 2, context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(targetIndex, sourceIndex, logger: context.logger);
            var source = context.clusterTestUtils.GetServer(sourceIndex);
            var target = context.clusterTestUtils.GetServer(targetIndex);
            var initialHead = StoreAddress(targetIndex, "HeadAddress");
            var initialTail = StoreAddress(targetIndex, "TailAddress");
            Assert.That(initialHead, Is.EqualTo(64), "A fresh destination must start at the first valid store address.");

            for (var i = 0; i < oldKeyCount; i++)
                Assert.That((string)source.Execute(0, "SET", [$"old:{i}", oldValue], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            ValidateKeys(sourceIndex, "old", oldKeyCount, oldValue);

            var tailBeforeFlush = StoreAddress(sourceIndex, "TailAddress");
            Assert.That(tailBeforeFlush, Is.GreaterThan(16384));
            Assert.That(StoreAddress(sourceIndex, "HeadAddress"), Is.EqualTo(initialHead));
            Assert.That((string)source.Execute(0, "FLUSHDB", ["SYNC"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            var headAfterFlush = StoreAddress(sourceIndex, "HeadAddress");
            Assert.That(headAfterFlush, Is.EqualTo(tailBeforeFlush));
            Assert.That(headAfterFlush, Is.GreaterThan(16384), "FLUSHDB must advance the source store's head.");
            ValidateKeys(sourceIndex, "old", oldKeyCount, null);

            for (var i = 0; i < liveKeyCount; i++)
                Assert.That((string)source.Execute(0, "SET", [$"live:{i}", liveValue], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            ValidateKeys(sourceIndex, "live", liveKeyCount, liveValue);
            Assert.That(context.clusterTestUtils.DBSize(targetIndex, context.logger), Is.Zero);
            Assert.That(StoreAddress(targetIndex, "TailAddress"), Is.EqualTo(initialTail));

            context.clusterTestUtils.MigrateSlotsIndex(sourceIndex, targetIndex, [0, 16383], range: true, logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceIndex, logger: context.logger);
            var targetId = context.clusterTestUtils.GetNodeIdFromNode(targetIndex, context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(sourceIndex, targetId, [0, 16383], context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(targetIndex, targetId, [0, 16383], context.logger);
            Assert.That(context.clusterTestUtils.DBSize(sourceIndex, context.logger), Is.Zero);
            Assert.That(context.clusterTestUtils.DBSize(targetIndex, context.logger), Is.EqualTo(liveKeyCount));
            Assert.That(StoreAddress(sourceIndex, "HeadAddress"), Is.GreaterThanOrEqualTo(headAfterFlush),
                "Migration replaces the source; it does not rewind the source's store.");
            Assert.That(StoreAddress(targetIndex, "BeginAddress"), Is.EqualTo(initialHead));
            Assert.That(StoreAddress(targetIndex, "HeadAddress"), Is.EqualTo(initialHead));
            var rebuiltTail = StoreAddress(targetIndex, "TailAddress");
            Assert.That(rebuiltTail, Is.GreaterThan(initialTail).And.LessThan(headAfterFlush),
                "Migration must allocate live records in the fresh destination's local address space.");
            ValidateKeys(targetIndex, "old", oldKeyCount, null);
            ValidateKeys(targetIndex, "live", liveKeyCount, liveValue);

            context.ShutdownNode(sourceIndex);
            Assert.That(StoreAddress(targetIndex, "HeadAddress"), Is.EqualTo(initialHead));
            Assert.That(StoreAddress(targetIndex, "TailAddress"), Is.EqualTo(rebuiltTail));
            ValidateKeys(targetIndex, "old", oldKeyCount, null);
            ValidateKeys(targetIndex, "live", liveKeyCount, liveValue);
            Assert.That((string)target.Execute(0, "SET", ["after-migration:0", "new-value"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            Assert.That(StoreAddress(targetIndex, "TailAddress"), Is.GreaterThan(rebuiltTail).And.LessThan(headAfterFlush));
            ValidateKeys(targetIndex, "after-migration", 1, "new-value");
        }

        [Test]
        [Category("CLUSTER")]
        public void ClusterMigrateAllSlotsRebuildsPrimaryAndReplicaStoreAddresses()
        {
            const int sourceIndex = 0;
            const int sourceReplicaIndex = 1;
            const int targetIndex = 2;
            const int targetReplicaIndex = 3;
            const int oldKeyCount = 64;
            const int liveKeyCount = 16;
            int[] sourcePair = [sourceIndex, sourceReplicaIndex];
            int[] targetPair = [targetIndex, targetReplicaIndex];
            var oldValue = new string('a', 512);
            var liveValue = new string('b', 64);
            context.CreateInstances(4, useTLS: UseTLS, enableAOF: true, enableDisklessSync: true);
            context.CreateConnection(useTLS: UseTLS);
            context.clusterTestUtils.MeetAndAssignSlots(sourceIndex, [sourceReplicaIndex], context.logger);
            context.clusterTestUtils.AttachReplicaToPrimary(sourceReplicaIndex, sourceIndex, logger: context.logger);
            var source = context.clusterTestUtils.GetServer(sourceIndex);

            for (var i = 0; i < oldKeyCount; i++)
                Assert.That((string)source.Execute(0, "SET", [$"old:{i}", oldValue], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(sourceIndex, sourceReplicaIndex, logger: context.logger);
            var tailsBeforeFlush = sourcePair.Select(node => StoreAddress(node, "TailAddress")).ToArray();
            foreach (var node in sourcePair)
            {
                ValidateKeys(node, "old", oldKeyCount, oldValue);
                Assert.That(StoreAddress(node, "HeadAddress"), Is.EqualTo(64));
            }

            Assert.That((string)source.Execute(0, "FLUSHDB", ["SYNC"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(sourceIndex, sourceReplicaIndex, logger: context.logger);
            for (var i = 0; i < sourcePair.Length; i++)
            {
                var head = StoreAddress(sourcePair[i], "HeadAddress");
                Assert.That(head, Is.EqualTo(tailsBeforeFlush[i]).And.GreaterThan(16384),
                    $"FLUSHDB must advance the store head of source node {sourcePair[i]}.");
                ValidateKeys(sourcePair[i], "old", oldKeyCount, null);
            }
            var minSourceHead = sourcePair.Min(node => StoreAddress(node, "HeadAddress"));

            for (var i = 0; i < liveKeyCount; i++)
                Assert.That((string)source.Execute(0, "SET", [$"live:{i}", liveValue], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(sourceIndex, sourceReplicaIndex, logger: context.logger);
            foreach (var node in sourcePair)
                ValidateKeys(node, "live", liveKeyCount, liveValue);

            // Form the fresh pair separately, then join the topologies for slot migration.
            foreach (var node in targetPair)
                context.clusterTestUtils.SetConfigEpoch(node, node + 1, logger: context.logger);
            context.clusterTestUtils.Meet(targetIndex, targetReplicaIndex, logger: context.logger);
            context.clusterTestUtils.AttachReplicaToPrimary(targetReplicaIndex, targetIndex, logger: context.logger);
            foreach (var node in targetPair)
            {
                Assert.That(context.clusterTestUtils.DBSize(node, context.logger), Is.Zero);
                Assert.That(StoreAddress(node, "BeginAddress"), Is.EqualTo(64));
                Assert.That(StoreAddress(node, "HeadAddress"), Is.EqualTo(64));
                Assert.That(StoreAddress(node, "TailAddress"), Is.EqualTo(64));
            }
            context.clusterTestUtils.Meet(sourceIndex, targetIndex, logger: context.logger);
            for (var node = 0; node < 4; node++)
                for (var other = 0; other < 4; other++)
                    if (node != other)
                        context.clusterTestUtils.WaitUntilNodeIsKnown(node, other, logger: context.logger);
            context.clusterTestUtils.WaitForSlotOwnership(targetIndex,
                context.clusterTestUtils.GetNodeIdFromNode(sourceIndex, context.logger), [0, 16383], context.logger);

            context.clusterTestUtils.MigrateSlotsIndex(sourceIndex, targetIndex, [0, 16383], range: true, logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceIndex, logger: context.logger);
            var targetId = context.clusterTestUtils.GetNodeIdFromNode(targetIndex, context.logger);
            foreach (var node in targetPair)
                context.clusterTestUtils.WaitForSlotOwnership(node, targetId, [0, 16383], context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(targetIndex, targetReplicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitForReplicaAofSync(sourceIndex, sourceReplicaIndex, logger: context.logger);
            foreach (var node in sourcePair)
            {
                Assert.That(context.clusterTestUtils.DBSize(node, context.logger), Is.Zero);
                Assert.That(StoreAddress(node, "HeadAddress"), Is.GreaterThanOrEqualTo(minSourceHead));
            }
            var rebuiltTails = targetPair.Select(node => StoreAddress(node, "TailAddress")).ToArray();
            for (var i = 0; i < targetPair.Length; i++)
            {
                Assert.That(context.clusterTestUtils.DBSize(targetPair[i], context.logger), Is.EqualTo(liveKeyCount));
                Assert.That(StoreAddress(targetPair[i], "BeginAddress"), Is.EqualTo(64));
                Assert.That(StoreAddress(targetPair[i], "HeadAddress"), Is.EqualTo(64));
                Assert.That(rebuiltTails[i], Is.GreaterThan(64).And.LessThan(minSourceHead));
                ValidateKeys(targetPair[i], "old", oldKeyCount, null);
                ValidateKeys(targetPair[i], "live", liveKeyCount, liveValue);
            }

            context.ShutdownNode(sourceReplicaIndex);
            context.ShutdownNode(sourceIndex);
            for (var i = 0; i < targetPair.Length; i++)
                Assert.That(StoreAddress(targetPair[i], "TailAddress"), Is.EqualTo(rebuiltTails[i]));
            Assert.That((string)context.clusterTestUtils.GetServer(targetIndex).Execute(
                0, "SET", ["after-migration:0", "new-value"], CommandFlags.NoRedirect), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(targetIndex, targetReplicaIndex, logger: context.logger);
            for (var i = 0; i < targetPair.Length; i++)
            {
                Assert.That(StoreAddress(targetPair[i], "HeadAddress"), Is.EqualTo(64));
                Assert.That(StoreAddress(targetPair[i], "TailAddress"), Is.GreaterThan(rebuiltTails[i]).And.LessThan(minSourceHead));
                ValidateKeys(targetPair[i], "old", oldKeyCount, null);
                ValidateKeys(targetPair[i], "live", liveKeyCount, liveValue);
                ValidateKeys(targetPair[i], "after-migration", 1, "new-value");
            }
        }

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

        [Test, Order(17)]
        [Category("CLUSTER")]
        public void ClusterMigrateDataSlotsRange()
        {
            var Shards = 2;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            var srcNodeIndex = 0;
            var dstNodeIndex = 1;
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(srcNodeIndex, [(0, 16383)], addslot: true, logger: context.logger));

            context.clusterTestUtils.SetConfigEpoch(srcNodeIndex, srcNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(dstNodeIndex, dstNodeIndex + 2, logger: context.logger);
            context.clusterTestUtils.Meet(srcNodeIndex, dstNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(dstNodeIndex, srcNodeIndex, logger: context.logger);
            // MIGRATE is issued against the source, so the source has to know the target endpoint
            context.clusterTestUtils.WaitUntilNodeIsKnown(srcNodeIndex, dstNodeIndex, logger: context.logger);

            var keySize = 16;
            var keyCount = 1024;
            List<byte[]> keys = [];

            context.logger.LogDebug("1. Loading test keys {keyCount}", keyCount);
            for (var i = 0; i < keyCount; i++)
            {
                var key = new byte[keySize];
                context.clusterTestUtils.RandomBytes(ref key);

                var resp = context.clusterTestUtils.SetKey(srcNodeIndex, key, key, out _, out var endpoint, logger: context.logger);
                ClassicAssert.AreEqual(resp, ResponseState.OK);
                ClassicAssert.AreEqual(endpoint, context.clusterTestUtils.GetEndPoint(srcNodeIndex));
                keys.Add(key);
            }

            var srcDBsize = context.clusterTestUtils.DBSize(srcNodeIndex, context.logger);
            var dstDBsize = context.clusterTestUtils.DBSize(dstNodeIndex, context.logger);
            ClassicAssert.AreEqual(keyCount, srcDBsize);
            ClassicAssert.AreEqual(0, dstDBsize);

            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(srcNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(dstNodeIndex);
            context.clusterTestUtils.MigrateSlots(
                sourceEndPoint,
                targetEndPoint,
                [0, 16383],
                range: true,
                logger: context.logger);

            context.clusterTestUtils.WaitForMigrationCleanup(srcNodeIndex, logger: context.logger);
            srcDBsize = context.clusterTestUtils.DBSize(srcNodeIndex, context.logger);
            dstDBsize = context.clusterTestUtils.DBSize(dstNodeIndex, context.logger);
            ClassicAssert.AreEqual(0, srcDBsize, $"{srcDBsize} > {dstDBsize}");
            ClassicAssert.AreEqual(keyCount, dstDBsize, $"{srcDBsize} > {dstDBsize}");

            foreach (var key in keys)
            {
                var resp = context.clusterTestUtils.GetKey(dstNodeIndex, key, out _, out _, out var responseState, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, responseState);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(key), resp);
            }
        }

        [Test, Order(18)]
        [Category("CLUSTER")]
        public void ClusterMigrateLargePayload([Values] bool expiration, [Values] bool largePayload)
        {
            var r = new Random(674386);
            var key = new byte[12];
            ClusterTestUtils.RandomBytes(ref r, ref key);
            var value = new byte[largePayload ? 6789 : 123];
            ClusterTestUtils.RandomBytes(ref r, ref value);

            List<(byte[], byte[])> data = [(key, value)];
            ClusterMigrateExpirationWithVaryingPayload(expiration, data);
        }

        [Test, Order(19)]
        [Category("CLUSTER")]
        public void ClusterMigrateIncreasingPayload([Values] bool expiration, [Values] bool largeSameSize)
        {
            var r = new Random(674386);
            List<(byte[], byte[])> data = [];
            var valueSize = largeSameSize ? 1234 : 12;

            for (var i = 0; i < 8; i++)
            {
                var key = new byte[12];
                ClusterTestUtils.RandomBytes(ref r, ref key);
                var value = new byte[valueSize];
                ClusterTestUtils.RandomBytes(ref r, ref value);

                data.Add((key, value));
                if (!largeSameSize) valueSize += valueSize * 2;
            }

            ClusterMigrateExpirationWithVaryingPayload(expiration, data);
        }

        private void ClusterMigrateExpirationWithVaryingPayload(bool expiration, List<(byte[], byte[])> data)
        {
            var Shards = 2;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            var srcNodeIndex = 0;
            var dstNodeIndex = 1;
            ClassicAssert.AreEqual("OK", context.clusterTestUtils.AddDelSlotsRange(srcNodeIndex, [(0, 16383)], addslot: true, logger: context.logger));

            context.clusterTestUtils.SetConfigEpoch(srcNodeIndex, srcNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(dstNodeIndex, dstNodeIndex + 2, logger: context.logger);
            context.clusterTestUtils.Meet(srcNodeIndex, dstNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(dstNodeIndex, srcNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(srcNodeIndex, dstNodeIndex, logger: context.logger);
            var config1 = context.clusterTestUtils.ClusterNodes(srcNodeIndex, logger: context.logger);
            var config2 = context.clusterTestUtils.ClusterNodes(dstNodeIndex, logger: context.logger);
            ClassicAssert.AreEqual(config1.GetBySlot(0).NodeId, config2.GetBySlot(0).NodeId);
            ClassicAssert.AreEqual(Shards, config1.Nodes.Count);
            ClassicAssert.AreEqual(Shards, config2.Nodes.Count);
            ClassicAssert.AreEqual(config1.Nodes.Last().NodeId, config2.Nodes.First().NodeId);
            ClassicAssert.AreEqual(config2.Nodes.Last().NodeId, config1.Nodes.First().NodeId);

            var db = context.clusterTestUtils.GetDatabase();
            foreach (var pair in data)
                ClassicAssert.IsTrue(db.StringSet(pair.Item1, pair.Item2));

            foreach (var pair in data)
            {
                var returnedValue = (string)db.StringGet(pair.Item1);
                ClassicAssert.AreEqual(pair.Item2, returnedValue);
            }

            if (expiration)
            {
                foreach (var pair in data)
                {
                    ClassicAssert.IsNull(db.KeyTimeToLive(pair.Item1), "set key should not have an existing expiry");
                    ClassicAssert.AreEqual(true, db.KeyExpire(pair.Item1, TimeSpan.FromSeconds(10000)));
                    ClassicAssert.IsNotNull(db.KeyTimeToLive(pair.Item1));
                }
            }

            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(srcNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(dstNodeIndex);
            context.clusterTestUtils.MigrateSlots(
                sourceEndPoint,
                targetEndPoint,
                [0, 16383],
                range: true,
                logger: context.logger);

            context.clusterTestUtils.WaitForMigrationCleanup(srcNodeIndex, logger: context.logger);

            foreach (var pair in data)
            {
                var returnedValue = (string)db.StringGet(pair.Item1);
                ClassicAssert.AreEqual(pair.Item2, returnedValue, "returned value mismatch after migration");
            }


            if (expiration)
            {
                foreach (var pair in data)
                    ClassicAssert.IsNotNull(db.KeyTimeToLive(pair.Item1), "key does not have expiry after migration");
            }
        }

        [Order(20), CancelAfter(testTimeout)]
        [TestCase(true)]
        [TestCase(false)]
        public void ClusterMigrateSlotWalk(bool slots, CancellationToken cancellationToken)
        {
            var sourceNode = 0;
            var shards = 5;
            var targetNode = shards - 1;
            var slotCount = 10;

            SetupInstances(sourceNode, out var nodeIds, out var nodeEndpoints);

            for (var slot = 0; slot < slotCount; slot++)
            {
                var _src = sourceNode;
                var _tgt = _src + 1;

                while (_tgt < shards)
                {
                    if (slots)
                        MigrateSlots();
                    else
                        MigrateKeys();

                    _src++;
                    _tgt++;
                }

                void MigrateKeys()
                {
                    // Issue IMPORTING and spinWait until it succeeds
                    var status = context.clusterTestUtils.SetSlot(_tgt, slot, "IMPORTING", nodeIds[_src], logger: context.logger);
                    while (string.IsNullOrEmpty(status) || !status.Equals("OK"))
                    {
                        SetSlot(_src, slot);
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: $"{nodeIds[_src]}({nodeEndpoints[_src].Port}) > {slot} > {nodeIds[_tgt]}({nodeEndpoints[_tgt].Port})");
                        status = context.clusterTestUtils.SetSlot(_tgt, slot, "IMPORTING", nodeIds[_src], logger: context.logger);
                    }

                    // Issue MIGRATING and spinWait until it succeeds
                    status = context.clusterTestUtils.SetSlot(_src, slot, "MIGRATING", nodeIds[_tgt], logger: context.logger);
                    while (string.IsNullOrEmpty(status) || !status.Equals("OK"))
                    {
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: $"{nodeIds[_src]}({nodeEndpoints[_src].Port}) > {slot} > {nodeIds[_tgt]}({nodeEndpoints[_tgt].Port})");
                        status = context.clusterTestUtils.SetSlot(_src, slot, "MIGRATING", nodeIds[_tgt], logger: context.logger);
                    }

                    // Transfer keys if any
                    var countKeys = context.clusterTestUtils.CountKeysInSlot(_src, slot, context.logger);
                    if (countKeys > 0)
                    {
                        var keysInSlot = context.clusterTestUtils.GetKeysInSlot(_src, slot, countKeys, context.logger);
                        context.logger.LogDebug("6. GetKeysInSlot {keysInSlot.Count}", keysInSlot.Count);

                        context.logger.LogDebug("7. MigrateKeys starting");
                        context.clusterTestUtils.MigrateKeys(nodeEndpoints[_src], nodeEndpoints[_tgt], keysInSlot, context.logger);
                        context.logger.LogDebug("8. MigrateKeys done");
                    }

                    // Set slot to stable state
                    _ = context.clusterTestUtils.SetSlot(_tgt, slot, "NODE", nodeIds[_tgt], logger: context.logger);
                    _ = context.clusterTestUtils.SetSlot(_src, slot, "NODE", nodeIds[_tgt], logger: context.logger);
                }

                void MigrateSlots()
                {
                    // Check src node owns slots
                    while (true)
                    {
                        var config = context.clusterTestUtils.ClusterNodes(_src, logger: context.logger);
                        var node = config.GetBySlot(slot);
                        if (node != null && node.NodeId.Equals(nodeIds[_src]))
                            break;
                        // Force set slot to src node
                        SetSlot(_src, slot);
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken);
                    }

                    // Check tgt node knows that src owns slot
                    while (true)
                    {
                        var config = context.clusterTestUtils.ClusterNodes(_tgt, logger: context.logger);
                        var node = config.GetBySlot(slot);
                        if (node != null && node.NodeId.Equals(nodeIds[_src]))
                            break;
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken);
                    }

                    var sourceEndPoint = context.clusterTestUtils.GetEndPoint(_src);
                    var targetEndPoint = context.clusterTestUtils.GetEndPoint(_tgt);
                    context.clusterTestUtils.MigrateSlots(
                        sourceEndPoint,
                        targetEndPoint,
                        [slot],
                        range: false,
                        logger: context.logger);

                    while (true)
                    {
                        var config = context.clusterTestUtils.ClusterNodes(_tgt, logger: context.logger);
                        var node = config.GetBySlot(slot);
                        if (node != null && node.NodeId.Equals(nodeIds[_tgt]))
                            break;
                        ClusterTestUtils.BackOff(cancellationToken: cancellationToken);
                    }
                }
            }

            ValidateConfig();

            void SetupInstances(int sourceNode, out string[] nodeIds, out IPEndPoint[] nodeEndpoints)
            {
                context.CreateInstances(shards, useTLS: UseTLS);
                context.CreateConnection(useTLS: UseTLS);

                // Assign all slots to first node
                _ = context.clusterTestUtils.AddSlotsRange(sourceNode, [(0, 16383)], logger: context.logger);

                // Set config epoch
                for (var i = 0; i < shards; i++)
                    context.clusterTestUtils.SetConfigEpoch(i, i + 1, logger: context.logger);

                // Introduce nodes to each other
                for (var i = 1; i < shards; i++)
                    context.clusterTestUtils.Meet(0, i, logger: context.logger);

                context.clusterTestUtils.WaitUntilNodeIsKnownByAllNodes(0, logger: context.logger);
                for (var i = 0; i < shards; i++)
                    context.clusterTestUtils.WaitUntilNodeIsKnownByAllNodes(i, logger: context.logger);

                // Acquire node ids
                nodeIds = new string[shards];
                for (var i = 0; i < shards; i++)
                    nodeIds[i] = context.clusterTestUtils.ClusterMyId(i, logger: context.logger);

                nodeEndpoints = new IPEndPoint[shards];
                for (var i = 0; i < shards; i++)
                    nodeEndpoints[i] = context.clusterTestUtils.GetEndPoint(i);
            }

            void ValidateConfig()
            {
                for (var i = 0; i < shards; i++)
                {
                    var config = context.clusterTestUtils.ClusterNodes(i, logger: context.logger);
                    for (var slot = 0; slot < slotCount; slot++)
                    {
                        var node = config.GetBySlot(slot);

                        if (node == null || nodeIds[shards - 1] != node.NodeId)
                        {
                            // If failed to converge start from the beginning and backOff to give time to converge
                            i = 0;
                            SetSlot(shards - 1, slot);
                            ClusterTestUtils.BackOff(cancellationToken: cancellationToken);
                            continue;
                        }
                        ClassicAssert.AreEqual(nodeIds[shards - 1], node.NodeId);
                    }
                }
            }

            void SetSlot(int nodeIndex, int slot)
            {
                for (var i = 0; i < shards; i++)
                {
                    var resp = context.clusterTestUtils.SetSlot(i, slot, "NODE", nodeIds[nodeIndex], logger: context.logger);
                    ClassicAssert.AreEqual("OK", resp);
                }
            }
        }

        [Test, Order(21)]
        public void ClusterMigrateWrite()
        {
            var sourceNodeIndex = 0;
            var targetNodeIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: true);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(sourceNodeIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(sourceNodeIndex, sourceNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(targetNodeIndex, targetNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(sourceNodeIndex, targetNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(targetNodeIndex, sourceNodeIndex, logger: context.logger);
            // Slot state transitions are issued against the source, so the source has to know the target node id
            context.clusterTestUtils.WaitUntilNodeIsKnown(sourceNodeIndex, targetNodeIndex, logger: context.logger);

            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var keyCount = 10;
            var keyPrefix = "myKey";
            var valuePrefix = "myValue";
            var keys = context.GenerateKeysWithPrefix(keyPrefix, keyCount, suffixLength: 12);
            var values = context.GenerateKeysWithPrefix(valuePrefix, keyCount, suffixLength: 8);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(keyPrefix));
            void AssertSlotState(string[] slotState, string expectedDirection, string expectedNodeId, string stateName)
            {
                ClassicAssert.AreEqual(3, slotState.Length, $"{stateName} slot state should have 3 elements: [{string.Join(' ', slotState)}]");
                ClassicAssert.AreEqual(slot.ToString(), slotState[0], $"{stateName} slot mismatch: [{string.Join(' ', slotState)}]");
                ClassicAssert.AreEqual(expectedDirection, slotState[1], $"{stateName} direction mismatch: [{string.Join(' ', slotState)}]");
                ClassicAssert.AreEqual(expectedNodeId, slotState[2], $"{stateName} nodeId mismatch: [{string.Join(' ', slotState)}]");
            }

            for (var i = 0; i < keyCount; i++)
            {
                var _slot = HashSlotUtils.HashSlot(keys[i]);
                ClassicAssert.AreEqual(slot, _slot);
                var resp = context.clusterTestUtils.SetKey(sourceNodeIndex, keys[i], values[i], out _, out _);
                ClassicAssert.AreEqual(ResponseState.OK, resp);
            }

            var respImport = context.clusterTestUtils.SetSlot(targetNodeIndex, slot, "IMPORTING", sourceNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respImport, "OK");
            context.logger.LogDebug("3. Set slot {_slot} to IMPORTING state on node {port}", slot, context.clusterTestUtils.GetEndPoint(targetNodeIndex).Port);
            var migrateInfo = context.clusterTestUtils.SlotState(targetNodeIndex, slot, logger: context.logger);
            AssertSlotState(migrateInfo, "<", sourceNodeId, "IMPORTING");

            var respMigrate = context.clusterTestUtils.SetSlot(sourceNodeIndex, slot, "MIGRATING", targetNodeId, logger: context.logger);
            ClassicAssert.AreEqual(respMigrate, "OK");
            context.logger.LogDebug("4. Set slot {_slot} to MIGRATING state on node {port}", slot, context.clusterTestUtils.GetEndPoint(sourceNodeIndex).Port);
            migrateInfo = context.clusterTestUtils.SlotState(sourceNodeIndex, slot, logger: context.logger);
            AssertSlotState(migrateInfo, ">", targetNodeId, "MIGRATING");

            // Ensure we can read
            for (var i = 0; i < keyCount; i++)
            {
                var val = context.clusterTestUtils.GetKey(sourceNodeIndex, keys[i], out _, out _, out var resp);
                ClassicAssert.AreEqual(ResponseState.OK, resp);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(values[i]), val);
            }

            // Ensure we can write
            values = context.GenerateKeysWithPrefix(valuePrefix, keyCount, suffixLength: 16);
            for (var i = 0; i < keyCount; i++)
            {
                var resp = context.clusterTestUtils.SetKey(sourceNodeIndex, keys[i], values[i], out _, out _);
                ClassicAssert.AreEqual(ResponseState.OK, resp);
            }

            var newKeys = context.GenerateKeysWithPrefix(keyPrefix, keyCount, suffixLength: 32);
            using var gcs = context.clusterTestUtils.CreateGarnetClientSession(sourceNodeIndex, useTLS: UseTLS);
            gcs.Connect();
            // Ensure we are redirected for non-existent keys
            var expectedException = $"ASK {slot} 127.0.0.1:{context.clusterTestUtils.GetPortFromNodeIndex(targetNodeIndex)}";
            for (var i = 0; i < keyCount; i++)
            {
                var key = Encoding.ASCII.GetString(newKeys[i]);
                var value = Encoding.ASCII.GetString(values[i]);
                var ex = Assert.Throws<Exception>(() => gcs.ExecuteAsync("GET", key).GetAwaiter().GetResult());
                ClassicAssert.AreEqual(expectedException, ex.Message);

                ex = Assert.Throws<Exception>(() => gcs.ExecuteAsync("SET", key, value).GetAwaiter().GetResult());
                ClassicAssert.AreEqual(expectedException, ex.Message);
            }
        }

#if DEBUG
        [Test, Order(22), CancelAfter(testTimeout)]
        public void ClusterMigrateSetCopyUpdate(CancellationToken cancellationToken)
        {
            var sourceNodeIndex = 0;
            var targetNodeIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: true);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(sourceNodeIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(sourceNodeIndex, sourceNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(targetNodeIndex, targetNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(sourceNodeIndex, targetNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(targetNodeIndex, sourceNodeIndex, logger: context.logger);
            // Slot state transitions are issued against the source, so the source has to know the target node id
            context.clusterTestUtils.WaitUntilNodeIsKnown(sourceNodeIndex, targetNodeIndex, logger: context.logger);

            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            var prefix = "abc";
            var key = context.GenerateKeysWithPrefix(prefix, 1, 10)[0];
            var slot = HashSlotUtils.HashSlot(key);
            var values = context.GenerateIncreasingSizeValues(4, 5);

            var sourceServer = context.clusterTestUtils.GetServer(sourceNodeIndex);
            var targetServer = context.clusterTestUtils.GetServer(targetNodeIndex);

            foreach (var value in values)
            {
                var result = (string)sourceServer.Execute(0, "set", [key, value]);
                ClassicAssert.AreEqual("OK", result);
                result = (string)sourceServer.Execute(0, "get", [key]);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(value), result);
            }

            try
            {
                // Set wait condition
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);

                context.clusterTestUtils.MigrateSlotsIndex(sourceNodeIndex, targetNodeIndex, [slot], logger: context.logger);
                // Wait for migration to reach the point where the end scan address is acquired
                while (ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition))
                {
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for exception reset signal");
                }

                values = context.GenerateIncreasingSizeValues(6, 7);
                foreach (var value in values)
                {
                    var result = (string)sourceServer.Execute(0, "set", [key, value]);
                    ClassicAssert.AreEqual("OK", result);
                    result = (string)sourceServer.Execute(0, "get", [key]);
                    ClassicAssert.AreEqual(Encoding.ASCII.GetString(value), result);
                }

                // Re-enable to signal migration to continue
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);

                // Wait for migration to complete
                context.clusterTestUtils.WaitForMigrationCleanup(sourceNodeIndex, logger: context.logger);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);
            }

            foreach (var value in values)
            {
                var result = (string)targetServer.Execute(0, "get", [key]);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(value), result);
            }
        }

        [Test, Order(23), CancelAfter(testTimeout)]
        public void ClusterMigrateCustomProcDelRMW(CancellationToken cancellationToken)
        {
            var sourceNodeIndex = 0;
            var targetNodeIndex = 1;
            var nodes_count = 2;
            context.CreateInstances(nodes_count, disableObjects: true);
            context.CreateConnection();

            _ = context.clusterTestUtils.AddDelSlotsRange(sourceNodeIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(sourceNodeIndex, sourceNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(targetNodeIndex, targetNodeIndex + 1, logger: context.logger);
            context.clusterTestUtils.Meet(sourceNodeIndex, targetNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(targetNodeIndex, sourceNodeIndex, logger: context.logger);
            // Slot state transitions are issued against the source, so the source has to know the target node id
            context.clusterTestUtils.WaitUntilNodeIsKnown(sourceNodeIndex, targetNodeIndex, logger: context.logger);

            var sourceNodeId = context.clusterTestUtils.GetNodeIdFromNode(sourceNodeIndex, context.logger);
            var targetNodeId = context.clusterTestUtils.GetNodeIdFromNode(targetNodeIndex, context.logger);

            _ = context.nodes[sourceNodeIndex].Register.NewTransactionProc("DELRMW", () => new ClusterDelRmw(), new RespCommandsInfo { Arity = 3 });

            var sourceServer = context.clusterTestUtils.GetServer(sourceNodeIndex);
            var targetServer = context.clusterTestUtils.GetServer(targetNodeIndex);

            var key = "abc";
            var value = "12345";
            var value2 = "67890";
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            var resp = sourceServer.Execute(0, "set", [key, value]);
            ClassicAssert.AreEqual("OK", (string)resp);
            resp = sourceServer.Execute(0, "get", [key]);
            ClassicAssert.AreEqual(value, (string)resp);

            try
            {
                // Set wait condition
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);

                context.clusterTestUtils.MigrateSlotsIndex(sourceNodeIndex, targetNodeIndex, [slot], logger: context.logger);
                // Wait for migration to reach the point where the end scan address is acquired
                while (ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition))
                {
                    ClusterTestUtils.BackOff(cancellationToken: cancellationToken, msg: "Waiting for exception reset signal");
                }

                // At this point we should have switched to MIGRATING state but not yet started migration, hence we can still operate on the key
                _ = sourceServer.Execute(0, "DELRMW", [key, value2]);

                // Re-enable to signal migration to continue
                ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);

                // Wait for migration to complete
                context.clusterTestUtils.WaitForMigrationCleanup(sourceNodeIndex, logger: context.logger);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Migration_Slot_End_Scan_Range_Acquisition);
            }

            resp = targetServer.Execute(0, "get", [key]);
            ClassicAssert.AreEqual(value2, (string)resp);
        }
#endif

        [Test, Order(24)]
        [Category("CLUSTER")]
        public void ClusterMigrateSlotsWithHostname()
        {
            var Shards = defaultShards;
            // Create standard instances (not using useClusterAnnounceHostname since that causes test infrastructure issues)
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyCount = 50;
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out var data);
            var sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            var expectedKeyCount = context.clusterTestUtils.CountKeysInSlot(slot);
            ClassicAssert.AreEqual(expectedKeyCount, keyCount);

            var msp = context.clusterTestUtils.GetSlotPortMapFromNode(0, context.logger);
            for (var i = 1; i < Shards; i++)
                msp = ClusterTestUtils.MergeSlotPortMap(msp, context.clusterTestUtils.GetSlotPortMapFromNode(i, context.logger));

            var sourcePort = msp[(ushort)slot];
            var targetPort = msp[(ushort)context.r.Next(0, 16384)];
            while (sourcePort == targetPort)
                targetPort = msp[(ushort)context.r.Next(0, 16384)];

            var sourceEndPoint = context.clusterTestUtils.GetEndPointFromPort(sourcePort);
            var targetEndPoint = context.clusterTestUtils.GetEndPointFromPort(targetPort);

            // Get server and execute migrate command with hostname instead of IP
            // Since the nodes are configured with 127.0.0.1, using "localhost" should resolve to 127.0.0.1
            var server = context.clusterTestUtils.GetMultiplexer().GetServer(sourceEndPoint);
            ICollection<object> args =
            [
                "localhost", // Use hostname instead of IP address
                targetPort,
                "",
                0,
                -1,
                "SLOTSRANGE",
                slot,
                slot
            ];

            try
            {
                var resp = server.Execute(0, "migrate", args);
                ClassicAssert.AreEqual("OK", (string)resp);
            }
            catch (Exception ex)
            {
                context.logger.LogError(ex, "Migration with hostname failed");
                Assert.Fail($"Migration with hostname should succeed: {ex.Message}");
            }

            // Wait for keys to become available for reading
            var keysList = data.Keys.ToList();
            for (var i = 0; i < keysList.Count; i++)
            {
                var value = context.clusterTestUtils.GetKey(targetEndPoint, keysList[i], out var _slot, out var endPoint, out var responseState);
                while (responseState != ResponseState.OK)
                {
                    _ = Thread.Yield();
                    value = context.clusterTestUtils.GetKey(targetEndPoint, keysList[i], out _slot, out endPoint, out responseState);
                }

                ClassicAssert.AreEqual(targetPort, endPoint.Port, $"[{sourcePort}] => [{targetPort}] == {endPoint.Port} | expected: {targetPort}, actual: {endPoint.Port}");
                ClassicAssert.AreEqual(data[keysList[i]], Encoding.ASCII.GetBytes(value), $"[{sourcePort}] => [{targetPort}] == {endPoint.Port} | expected: {Encoding.ASCII.GetString(data[keysList[i]])}, actual: {value}");
            }
        }

        [Test, Order(25)]
        [Category("CLUSTER")]
        public void ClusterMigrateWithInvalidHostname()
        {
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            var (_, _) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);
            var keyCount = 10;
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out _);

            var msp = context.clusterTestUtils.GetSlotPortMapFromNode(0, context.logger);
            for (var i = 1; i < Shards; i++)
                msp = ClusterTestUtils.MergeSlotPortMap(msp, context.clusterTestUtils.GetSlotPortMapFromNode(i, context.logger));

            var sourcePort = msp[(ushort)slot];
            var targetPort = msp[(ushort)context.r.Next(0, 16384)];
            while (sourcePort == targetPort)
                targetPort = msp[(ushort)context.r.Next(0, 16384)];

            var sourceEndPoint = context.clusterTestUtils.GetEndPointFromPort(sourcePort);

            // Get server and execute migrate command with an invalid hostname that should not resolve
            var server = context.clusterTestUtils.GetMultiplexer().GetServer(sourceEndPoint);

            // Use a hostname that is guaranteed to fail DNS lookup - using the .invalid TLD
            // which is reserved by RFC 6761 specifically for this purpose
            var invalidHostname = "this-hostname-will-never-resolve.invalid";
            ICollection<object> args =
            [
                invalidHostname,
                targetPort,
                "",
                0,
                -1,
                "SLOTSRANGE",
                slot,
                slot
            ];

            try
            {
                var resp = server.Execute(0, "migrate", args);
                Assert.Fail($"Migration with invalid hostname '{invalidHostname}' should fail");
            }
            catch (RedisServerException ex)
            {
                // Should get either hostname resolution failed or unknown endpoint error
                ClassicAssert.IsTrue(ex.Message.Contains("ERR hostname resolution failed") || ex.Message.Contains("ERR Unknown endpoint"),
                    $"Expected hostname resolution error or unknown endpoint error, got: {ex.Message}");
            }
        }

        [Test, Order(26)]
        [Category("CLUSTER")]
        [CancelAfter(30_000)]
        public async Task ClusterMigrateSlotWithTombstones(CancellationToken cancellationToken)
        {
            var shards = defaultShards;
            context.CreateInstances(shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyCount = 100;
            var keys = context.GenerateKeysWithPrefix("abc", keyCount, suffixLength: 16).ToArray();
            var slot = ClusterTestUtils.HashSlot(keys[0]);
            foreach (var key in keys)
                ClassicAssert.AreEqual(slot, ClusterTestUtils.HashSlot(key));

            var sourceNodeIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            var targetNodeIndex = (sourceNodeIndex + 1) % shards;

            var sourceEndPoint = context.clusterTestUtils.GetEndPoint(sourceNodeIndex);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(targetNodeIndex);

            foreach (var key in keys)
            {
                var resp = context.clusterTestUtils.SetKey(sourceNodeIndex, key, key, out var _, out var _, logger: context.logger);
                ClassicAssert.AreEqual(ResponseState.OK, resp);
            }

            var deletedCount = keys.Length / 2;
            var db = context.clusterTestUtils.GetMultiplexer().GetDatabase(0);
            var deletedKeys = keys.AsSpan().Slice(0, deletedCount).ToArray();
            var liveKeys = keys.AsSpan().Slice(deletedCount).ToArray();

            foreach (var key in deletedKeys)
                _ = db.KeyDelete(key);

            foreach (var key in deletedKeys)
                ClassicAssert.IsTrue(db.StringGet(key).IsNull, "Deleted key should be absent before migration");

            ClassicAssert.Greater(deletedKeys.Length, 0, "Expected at least one deleted key to create tombstones");
            ClassicAssert.Greater(liveKeys.Length, 0, "Expected at least one live key to remain for migration");

            context.clusterTestUtils.MigrateSlots(sourceEndPoint, targetEndPoint, [slot], logger: context.logger);
            context.clusterTestUtils.WaitForMigrationCleanup(sourceNodeIndex, logger: context.logger);

            foreach (var probeLiveKey in liveKeys)
            {
                var value = context.clusterTestUtils.GetKey(targetEndPoint, probeLiveKey, out var migratedSlot, out var migratedEndPoint, out var responseState);
                while (responseState != ResponseState.OK || value == null)
                {
                    await Task.Delay(100, cancellationToken);
                    value = context.clusterTestUtils.GetKey(targetEndPoint, probeLiveKey, out migratedSlot, out migratedEndPoint, out responseState);
                }

                ClassicAssert.AreEqual(ResponseState.OK, responseState);
                ClassicAssert.AreEqual(slot, migratedSlot);
                ClassicAssert.AreEqual(targetEndPoint.Port, migratedEndPoint.Port);
                ClassicAssert.IsNotNull(value, "Existing key should be migrated with a non-null value");
            }

            var deletedSampleCount = Math.Min(32, deletedKeys.Length);
            for (var i = 0; i < deletedSampleCount; i++)
            {
                var key = deletedKeys[i];
                var value = context.clusterTestUtils.GetKey(targetEndPoint, key, out var migratedSlot, out var migratedEndPoint, out var responseState);
                while (responseState != ResponseState.OK)
                {
                    await Task.Delay(100, cancellationToken);
                    value = context.clusterTestUtils.GetKey(targetEndPoint, key, out migratedSlot, out migratedEndPoint, out responseState);
                }

                ClassicAssert.AreEqual(ResponseState.OK, responseState);
                ClassicAssert.AreEqual(slot, migratedSlot);
                ClassicAssert.AreEqual(targetEndPoint.Port, migratedEndPoint.Port);
                ClassicAssert.IsNull(value, "Deleted key should not be transmitted during migration");
            }
        }

        [Test, Order(27)]
        [Category("CLUSTER")]
        public void ClusterMigrateSetSlotRangeResilience()
        {
            context.logger?.LogDebug("0. ClusterMigrateSetSlotRangeResilience started");
            var shards = 2;
            var sourceNodeIndex = 0;
            var targetNodeIndex = 1;
            context.CreateInstances(shards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);

            // Setup: node 0 owns all slots, node 1 owns none
            _ = context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(sourceNodeIndex, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(targetNodeIndex, 2, logger: context.logger);
            context.clusterTestUtils.Meet(sourceNodeIndex, targetNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(targetNodeIndex, sourceNodeIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(sourceNodeIndex, targetNodeIndex, logger: context.logger);

            // Create data in a single slot using the standard helper
            var keyCount = 50;
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out var data);

            context.logger?.LogDebug("1. Verifying data insertion into slot {slot}", slot);
            var actualKeyCount = context.clusterTestUtils.CountKeysInSlot(sourceNodeIndex, slot, logger: context.logger);
            ClassicAssert.AreEqual(keyCount, actualKeyCount, "Keys should be present in source slot before migration");

            context.logger?.LogDebug("2. Initiating migration of slot {slot}", slot);
            context.clusterTestUtils.MigrateSlotsIndex(sourceNodeIndex, targetNodeIndex, [slot], logger: context.logger);

            context.logger?.LogDebug("3. Waiting for migration completion");
            context.clusterTestUtils.WaitForMigrationCleanup(sourceNodeIndex, logger: context.logger);

            context.logger?.LogDebug("4. Verifying migrated data on target");
            var migratedKeyCount = context.clusterTestUtils.CountKeysInSlot(targetNodeIndex, slot, logger: context.logger);
            ClassicAssert.AreEqual(keyCount, migratedKeyCount, "All keys should be present on target after migration");

            // Verify each key's value on the target
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(targetNodeIndex);
            foreach (var entry in data)
            {
                string value = null;
                ResponseState responseState = default;
                IPEndPoint endPoint = null;

                var success = SpinWait.SpinUntil(() =>
                {
                    value = context.clusterTestUtils.GetKey(targetEndPoint, entry.Key, out _, out endPoint, out responseState);
                    return responseState == ResponseState.OK && value != null;
                }, TimeSpan.FromSeconds(30));

                ClassicAssert.IsTrue(success, $"Timed out waiting for key {Encoding.ASCII.GetString(entry.Key)} to become available on target");
                ClassicAssert.AreEqual(ResponseState.OK, responseState);
                ClassicAssert.AreEqual(Encoding.ASCII.GetString(entry.Value), value);
            }

            context.logger?.LogDebug("5. Verifying slot ownership transfer");
            var targetSlotMap = context.clusterTestUtils.GetSlotPortMapFromNode(targetNodeIndex, context.logger);
            var sourceSlotMap = context.clusterTestUtils.GetSlotPortMapFromNode(sourceNodeIndex, context.logger);

            ClassicAssert.IsTrue(targetSlotMap.ContainsKey((ushort)slot), "Target should own the migrated slot");
            ClassicAssert.IsFalse(sourceSlotMap.ContainsKey((ushort)slot), "Source should no longer own the migrated slot");

            context.logger?.LogDebug("6. ClusterMigrateSetSlotRangeResilience completed");
        }

        /// <summary>
        /// Regression test for the lookup-based DeleteSlotKeys conversion (Task 4 of the
        /// "tempKv elimination" change): verifies that CLUSTER DELKEYSINSLOT removes both
        /// raw-string keys and collection-object keys from the targeted slot via a single
        /// IterateLookup pass (no parallel tempKv), AND that keys in a different slot are
        /// not collateral-deleted (the slot-set filter inside the scan callback works).
        /// </summary>
        [Test, Order(28)]
        [Category("CLUSTER")]
        public void ClusterDelKeysInSlotRemovesStringAndObjectKeys()
        {
            context.CreateInstances(defaultShards, useTLS: UseTLS);
            context.CreateConnection(useTLS: UseTLS);
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            // Pick two distinct slots owned by node 0:
            //   delSlot  - target of CLUSTER DELKEYSINSLOT (keys here should be deleted)
            //   keepSlot - control (keys here must survive)
            var ownedSlots = context.clusterTestUtils.GetOwnedSlotsFromNode(0, context.logger);
            ClassicAssert.IsTrue(ownedSlots.Count >= 2, "Need at least two slots on node 0 for this test");
            var delSlot = ownedSlots[0];
            var keepSlot = ownedSlots[1];
            ClassicAssert.AreNotEqual(delSlot, keepSlot, "delSlot and keepSlot must differ");

            // Populate one raw-string key and one collection-object key in EACH slot.
            var delStringKey = new byte[16];
            var delObjectKey = new byte[16];
            var keepStringKey = new byte[16];
            var keepObjectKey = new byte[16];
            context.clusterTestUtils.RandomBytesRestrictedToSlot(ref delStringKey, delSlot);
            context.clusterTestUtils.RandomBytesRestrictedToSlot(ref delObjectKey, delSlot);
            context.clusterTestUtils.RandomBytesRestrictedToSlot(ref keepStringKey, keepSlot);
            context.clusterTestUtils.RandomBytesRestrictedToSlot(ref keepObjectKey, keepSlot);

            var server = context.clusterTestUtils.GetServer(0);
            _ = server.Execute(0, "SET", [delStringKey, "raw-del"]);
            _ = server.Execute(0, "SADD", [delObjectKey, "del-m1", "del-m2", "del-m3"]);
            _ = server.Execute(0, "SET", [keepStringKey, "raw-keep"]);
            _ = server.Execute(0, "SADD", [keepObjectKey, "keep-m1", "keep-m2", "keep-m3"]);

            // Both slots should each contain their two keys before deletion.
            ClassicAssert.AreEqual(2, context.clusterTestUtils.CountKeysInSlot(0, delSlot, context.logger),
                "delSlot should contain both string and object keys before DELKEYSINSLOT");
            ClassicAssert.AreEqual(2, context.clusterTestUtils.CountKeysInSlot(0, keepSlot, context.logger),
                "keepSlot should contain both string and object keys before DELKEYSINSLOT");

            // Run CLUSTER DELKEYSINSLOT on delSlot — exercises StorageSession.DeleteSlotKeys via
            // the unified IterateLookup path. Verifies that the unified scan covers both record
            // types AND that the slot-set filter inside DeleteSlotKeysScan.Reader correctly
            // skips records belonging to other slots.
            var resp = (string)server.Execute("CLUSTER", "DELKEYSINSLOT", delSlot.ToString());
            ClassicAssert.AreEqual("OK", resp);

            // delSlot should be empty; keepSlot must be untouched.
            ClassicAssert.AreEqual(0, context.clusterTestUtils.CountKeysInSlot(0, delSlot, context.logger),
                "Both string and object keys in delSlot should be deleted by DELKEYSINSLOT");
            ClassicAssert.AreEqual(2, context.clusterTestUtils.CountKeysInSlot(0, keepSlot, context.logger),
                "Keys in keepSlot must NOT be collateral-deleted by DELKEYSINSLOT on delSlot");

            // Direct GET / EXISTS confirm the delSlot keys are gone.
            var delStringRes = server.Execute(0, "GET", [delStringKey]);
            ClassicAssert.IsTrue(delStringRes.IsNull, "delSlot string key should no longer exist after DELKEYSINSLOT");
            var delObjectRes = (long)server.Execute(0, "EXISTS", [delObjectKey]);
            ClassicAssert.AreEqual(0, delObjectRes, "delSlot object key should no longer exist after DELKEYSINSLOT");

            // Direct GET / EXISTS confirm the keepSlot keys still exist with their original payloads.
            var keepStringRes = (string)server.Execute(0, "GET", [keepStringKey]);
            ClassicAssert.AreEqual("raw-keep", keepStringRes, "keepSlot string key value should be unchanged");
            var keepObjectExists = (long)server.Execute(0, "EXISTS", [keepObjectKey]);
            ClassicAssert.AreEqual(1, keepObjectExists, "keepSlot object key should still exist after DELKEYSINSLOT");
            var keepObjectCard = (long)server.Execute(0, "SCARD", [keepObjectKey]);
            ClassicAssert.AreEqual(3, keepObjectCard, "keepSlot object key should still contain all 3 members");
        }


        [Test, Order(29)]
        [Category("CLUSTER")]
        public void ClusterMigrateSlotsVectorSetsDisabled()
        {
            var Shards = defaultShards;
            context.CreateInstances(Shards, useTLS: UseTLS, enableVectorSetPreview: false);
            context.CreateConnection(useTLS: UseTLS);

            var (_, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var keyCount = 100;
            var slot = CreateSingleSlotData(keyLen: 16, valueLen: 16, keyTagEnd: 6, keyCount, out var data);
            var sourceIndex = context.clusterTestUtils.GetSourceNodeIndexFromSlot((ushort)slot, context.logger);
            var expectedKeyCount = context.clusterTestUtils.CountKeysInSlot(slot);
            ClassicAssert.AreEqual(expectedKeyCount, keyCount);

            var sourceEndpoint = (IPEndPoint)context.endpoints[sourceIndex];
            var targetEndpoint = (IPEndPoint)context.endpoints[(sourceIndex + 1) % context.endpoints.Count];

            // Initiate Migration            
            context.clusterTestUtils.MigrateSlots(sourceEndpoint, targetEndpoint, new List<int>() { slot }, logger: context.logger);

            // Wait for keys to become available for reading
            var keysList = data.Keys.ToList();
            for (var i = 0; i < keysList.Count; i++)
            {
                var value = context.clusterTestUtils.GetKey(targetEndpoint, keysList[i], out var _slot, out var endPoint, out var responseState);
                while (responseState != ResponseState.OK || value == null)
                {
                    _ = Thread.Yield();
                    value = context.clusterTestUtils.GetKey(targetEndpoint, keysList[i], out _slot, out endPoint, out responseState);
                }

                ClassicAssert.AreEqual(data[keysList[i]], Encoding.ASCII.GetBytes(value));
            }
        }
    }
}