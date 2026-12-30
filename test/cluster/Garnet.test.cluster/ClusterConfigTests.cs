// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading;
using Garnet.cluster;
using Garnet.common;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using StackExchange.Redis;

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    internal class ClusterConfigTests : TestBase
    {
        ClusterTestContext context;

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
            context.TearDown();
        }

        [TestCase(false)]
        [TestCase(true)]
        [Category("CLUSTER-CONFIG"), CancelAfter(10_000)]
        public void ConfigPropagationRefreshesSourceSnapshot(bool membershipChanged)
        {
            context.CreateInstances(2);
            context.CreateConnection();
            var utils = context.clusterTestUtils;
            var initial = utils.ClusterNodes(0);
            utils.Meet(0, 1);
            utils.WaitUntilNodeIsKnown(0, 1);
            utils.WaitUntilNodeIsKnown(1, 0);

            if (!membershipChanged)
            {
                initial = utils.ClusterNodes(0);
                utils.AddSlotsRange(0, [(0, 16383)], context.logger);
                utils.WaitForSlotOwnership(1, utils.GetNodeIdFromNode(0, context.logger), [0, 16383]);
            }

            var current = utils.ClusterNodes(0);
            var peer = utils.ClusterNodes(1);
            var sourceReads = 0;
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(1));

            // Replay a transient source snapshot after the live cluster has already converged.
            ClusterTestUtils.WaitForConfigPropagation(0, [1],
                node => node == 0 ? (sourceReads++ == 0 ? initial : current) : peer, timeout.Token);

            Assert.That(sourceReads, Is.GreaterThan(1),
                "A source snapshot with incomplete membership must not count as convergence.");
        }

        [Test]
        [Category("CLUSTER-CONFIG"), CancelAfter(10_000)]
        public void ConfigPropagationReportsMismatchOnCancellation()
        {
            context.CreateInstances(2);
            context.CreateConnection();
            var source = context.clusterTestUtils.ClusterNodes(0);
            var peer = context.clusterTestUtils.ClusterNodes(1);
            using var timeout = new CancellationTokenSource();
            timeout.Cancel();

            var exception = Assert.Throws<AssertionException>(() =>
                ClusterTestUtils.WaitForConfigPropagation(0, [0, 1],
                    node => node == 0 ? source : peer, timeout.Token));

            Assert.That(exception.Message, Does.Contain("from node 0 to node 1")
                .And.Contain(source.Nodes.Single().NodeId).And.Contain(peer.Nodes.Single().NodeId));
        }

        [Test, Order(1)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigInitializesUnassignedWorkerTest()
        {
            var config = new ClusterConfig().InitializeLocalWorker(
                Generator.CreateHexId(),
                "127.0.0.1",
                ClusterTestContext.Port + 1,
                configEpoch: 0,
                Garnet.cluster.NodeRole.PRIMARY,
                null,
                "");

            (string address, int port) = config.GetWorkerAddress(0);
            Assert.That(address == "unassigned");
            Assert.That(port == 0);
            Assert.That(Garnet.cluster.NodeRole.UNASSIGNED == config.GetNodeRoleFromNodeId("asdasdqwe"));

            var configBytes = config.ToByteArray();
            var restoredConfig = ClusterConfig.FromByteArray(configBytes);

            (address, port) = restoredConfig.GetWorkerAddress(0);
            Assert.That(address == "unassigned");
            Assert.That(port == 0);
            Assert.That(Garnet.cluster.NodeRole.UNASSIGNED == restoredConfig.GetNodeRoleFromNodeId("asdasdqwe"));
        }

        [Test, Order(2)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterForgetAfterNodeRestartTest()
        {
            int nbInstances = 4;
            context.CreateInstances(nbInstances);
            context.CreateConnection();
            var (shards, slots) = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            // Restart node with new ACL file
            context.nodes[0].Dispose(false);
            context.nodes[0] = context.CreateInstance(context.clusterTestUtils.GetEndPoint(0), useAcl: true, cleanClusterConfig: false);
            context.nodes[0].Start();
            context.CreateConnection();

            var firstNode = context.nodes[0];
            var nodesResult = context.clusterTestUtils.ClusterNodes(0);
            Assert.That(nodesResult.Nodes.Count == nbInstances);

            var server = context.clusterTestUtils.GetServer(context.endpoints[0].ToIPEndPoint());
            var args = new List<object>() {
                    "forget",
                    Encoding.ASCII.GetBytes("1ip23j89123no"),
                    Encoding.ASCII.GetBytes("0")
                };
            var ex = Assert.Throws<RedisServerException>(() => server.Execute("cluster", args),
                "Cluster forget call shouldn't have succeeded for an invalid node id.");

            Assert.That(ex.Message, Is.EqualTo("ERR I don't know about node 1ip23j89123no."));

            nodesResult = context.clusterTestUtils.ClusterNodes(0);
            Assert.That(nodesResult.Nodes.Count == nbInstances, "No node should've been removed from the cluster after an invalid id was passed.");
            Assert.That(nodesResult.Nodes.ElementAt(0).IsMyself);
            Assert.That(nodesResult.Nodes.ElementAt(0).EndPoint.ToIPEndPoint().Port == ClusterTestContext.Port, $"Expected the node to be replying to be the one with ClusterTestContext.Port {ClusterTestContext.Port} pt 1.");

            context.clusterTestUtils.ClusterForget(0, nodesResult.Nodes.Last().NodeId, 0);
            nodesResult = context.clusterTestUtils.ClusterNodes(0);
            Assert.That(nodesResult.Nodes.Count == nbInstances - 1, "A node should've been removed from the cluster.");
            Assert.That(nodesResult.Nodes.ElementAt(0).IsMyself);
            Assert.That(nodesResult.Nodes.ElementAt(0).EndPoint.ToIPEndPoint().Port == ClusterTestContext.Port, $"Expected the node to be replying to be the one with ClusterTestContext.Port {ClusterTestContext.Port} pt 2.");
        }

        [Test, Order(2)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterAnnounceRecoverTest()
        {
            context.CreateInstances(1);
            context.CreateConnection();

            var config = context.clusterTestUtils.ClusterNodes(0, logger: context.logger);
            var origin = config.Origin;

            var clusterNodesEndpoint = origin.ToIPEndPoint();
            ClassicAssert.AreEqual("127.0.0.1", clusterNodesEndpoint.Address.ToString());
            ClassicAssert.AreEqual(ClusterTestContext.Port, clusterNodesEndpoint.Port);

            ClassicAssert.IsTrue(IPAddress.TryParse("127.0.0.2", out var ipAddress));
            var announcePort = clusterNodesEndpoint.Port + 10000;
            var clusterAnnounceEndpoint = new IPEndPoint(ipAddress, announcePort);
            context.nodes[0].Dispose(false);
            context.nodes[0] = context.CreateInstance(context.clusterTestUtils.GetEndPoint(0), cleanClusterConfig: false, tryRecover: true, clusterAnnounceEndpoint: clusterAnnounceEndpoint);
            context.nodes[0].Start();
            context.CreateConnection();

            config = context.clusterTestUtils.ClusterNodes(0, logger: context.logger);
            origin = config.Origin;
            clusterNodesEndpoint = origin.ToIPEndPoint();
            ClassicAssert.AreEqual(clusterAnnounceEndpoint.Address.ToString(), clusterNodesEndpoint.Address.ToString());
            ClassicAssert.AreEqual(clusterAnnounceEndpoint.Port, clusterNodesEndpoint.Port);
        }

        [Test, Order(3)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterAnyIPAnnounce()
        {
            context.nodes = new GarnetServer[1];
            context.nodes[0] = context.CreateInstance(new IPEndPoint(IPAddress.Any, ClusterTestContext.Port));
            context.nodes[0].Start();

            context.endpoints = TestUtils.GetShardEndPoints(1, IPAddress.Loopback, ClusterTestContext.Port);
            context.CreateConnection();

            var config = context.clusterTestUtils.ClusterNodes(0, logger: context.logger);
            var origin = config.Origin;

            var endpoint = origin.ToIPEndPoint();
            ClassicAssert.AreEqual(ClusterTestContext.Port, endpoint.Port);

            using var client = TestUtils.GetGarnetClient(config.Origin);
            client.Connect();
            var resp = client.PingAsync().GetAwaiter().GetResult();
            ClassicAssert.AreEqual("PONG", resp);
            resp = client.QuitAsync().GetAwaiter().GetResult();
            ClassicAssert.AreEqual("OK", resp);
        }

        [Test, Order(4)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigVersionRoundTripTest()
        {
            var config = new ClusterConfig().InitializeLocalWorker(
                Generator.CreateHexId(),
                "127.0.0.1",
                ClusterTestContext.Port + 1,
                configEpoch: 1,
                Garnet.cluster.NodeRole.PRIMARY,
                null,
                "");

            var configBytes = config.ToByteArray();

            // Verify version byte at start of payload
            Assert.That(ClusterConfig.TryPeekVersion(configBytes, out var version), Is.True);
            Assert.That(version, Is.EqualTo(2));

            // Round-trip should succeed
            var restored = ClusterConfig.FromByteArray(configBytes);
            Assert.That(restored.LocalNodeId, Is.EqualTo(config.LocalNodeId));
        }

        [TestCase(1)]
        [TestCase(2)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigWorkerFormatTest(byte version)
        {
            var workers = CreateFormatWorkers();
            var expected = SerializeFormatFixture(version, workers);
            var config = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], workers);

            Assert.That(config.ToByteArray(version), Is.EqualTo(expected));
            Assert.That(config.ToByteArray(), Is.EqualTo(SerializeFormatFixture(2, workers)));

            var restored = ClusterConfig.FromByteArray(expected);
            if (version == 1)
            {
                for (var i = 1; i < workers.Length; i++)
                {
                    workers[i].ClusterAddress = null;
                    workers[i].ClusterPort = 0;
                }
            }

            Assert.That(restored.ToByteArray(2), Is.EqualTo(SerializeFormatFixture(2, workers)));
            Assert.That(restored.Copy().ToByteArray(2), Is.EqualTo(restored.ToByteArray(2)));
            Assert.That(restored.ToByteArray(), Is.EqualTo(SerializeFormatFixture(2, workers)));

            var initialized = restored.InitializeLocalWorker(workers[1].Nodeid, workers[1].Address,
                workers[1].Port, workers[1].ConfigEpoch, workers[1].Role, null, workers[1].hostname);
            workers[1].ReplicationOffset = 0;
            workers[1].ClusterAddress = workers[1].Address;
            workers[1].ClusterPort = workers[1].Port;
            Assert.That(initialized.ToByteArray(2), Is.EqualTo(SerializeFormatFixture(2, workers)));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigRoutesPeersSeparatelyFromClientsTest()
        {
            var config = ClusterConfig.FromByteArray(SerializeFormatFixture(2, CreateFormatWorkers()));
            config = config.AssignSlots([0], ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);

            Assert.That(config.GetWorkerAddress(1), Is.EqualTo(("127.0.0.1", 7001)));
            Assert.That(config.GetWorkerAddressFromNodeId(new string('b', 40)), Is.EqualTo(("127.0.0.2", 7002)));
            Assert.That(config.GetEndpointFromNodeId(new string('b', 40)), Is.EqualTo(new IPEndPoint(IPAddress.Parse("127.0.0.2"), 7002)));
            Assert.That(config.GetLocalNodeReplicaEndpoints().Single(), Is.EqualTo(new IPEndPoint(IPAddress.Parse("127.0.0.2"), 7002)));
            Assert.That(config.GetEndpointFromSlot(0, Garnet.server.ClusterPreferredEndpointType.Ip), Is.EqualTo(("203.0.113.1", 17001)));
            Assert.That(config.AskEndpointFromSlot(0, Garnet.server.ClusterPreferredEndpointType.Ip), Is.EqualTo(("203.0.113.1", 17001)));
            Assert.That(config.GetEndpointFromSlot(0, Garnet.server.ClusterPreferredEndpointType.Hostname), Is.EqualTo(("node.example.com", 17001)));
            Assert.That(config.GetReplicaEndpoints(config.LocalNodeId).Single(), Is.EqualTo(("127.0.0.2", 7002)));
            Assert.That(config.GetWorkerInfoForGossip().Single(), Is.EqualTo((new string('b', 40), "127.0.0.2", 7002)));
            Assert.That(config.GetEndpointFromNodeId(config.LocalNodeId), Is.EqualTo(new IPEndPoint(IPAddress.Loopback, 7001)));
            config.GetAllNodeIds(out var allNodes);
            config.GetNodeIdsForShard(out var shardNodes);
            Assert.That(allNodes.Single().EndPoint.Port, Is.EqualTo(7002));
            Assert.That(shardNodes.Single().EndPoint.Port, Is.EqualTo(7002));
            Assert.That(config.GetWorkerNodeIdFromAddress("127.0.0.2", 7002), Is.EqualTo(new string('b', 40)));
            Assert.That(config.GetWorkerNodeIdFromAddressOrHostname("203.0.113.2", 17002), Is.EqualTo(new string('b', 40)));
            Assert.That(config.GetWorkerNodeIdFromAddressOrHostname("127.0.0.2", 7002), Is.EqualTo(new string('b', 40)));
            Assert.That(config.GetClusterInfo(null), Does.Contain("203.0.113.1:17001@27001,node.example.com"));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigLegacyRelayPreservesKnownEndpointsTest()
        {
            var workers = CreateFormatWorkers();
            var owner = ClusterConfig.FromByteArray(SerializeFormatFixture(2, [default, workers[1]]));
            var receiver = new ClusterConfig().InitializeLocalWorker(new string('c', 40), "127.0.0.3", 7003,
                3, Garnet.cluster.NodeRole.PRIMARY, null, "");
            receiver = receiver.Merge(owner, []);
            var snapshot = receiver;

            workers[1].ConfigEpoch++;
            var legacyRelay = ClusterConfig.FromByteArray(SerializeFormatFixture(1, [default, workers[2], workers[1]]));
            var upgradedRelay = ClusterConfig.FromByteArray(legacyRelay.ToByteArray());
            Assert.That(upgradedRelay.GetWorkerFromNodeId(owner.LocalNodeId).ClusterAddress, Is.Null);
            Assert.That(upgradedRelay.GetWorkerAddressFromNodeId(owner.LocalNodeId), Is.EqualTo(("203.0.113.1", 17001)));

            receiver = receiver.Merge(upgradedRelay, []);
            Assert.That(receiver.GetWorkerAddressFromNodeId(owner.LocalNodeId), Is.EqualTo(("127.0.0.1", 7001)));
            Assert.That(receiver.GetWorkerFromNodeId(owner.LocalNodeId).ConfigEpoch, Is.EqualTo(2));
            Assert.That(snapshot.GetWorkerFromNodeId(owner.LocalNodeId).ConfigEpoch, Is.EqualTo(1));

            receiver = ClusterConfig.FromByteArray(receiver.ToByteArray());
            Assert.That(receiver.GetWorkerAddressFromNodeId(owner.LocalNodeId), Is.EqualTo(("127.0.0.1", 7001)));
            workers[1].ClusterPort = 7004;
            var changedOwner = ClusterConfig.FromByteArray(SerializeFormatFixture(2, [default, workers[1]]));
            receiver = receiver.Merge(changedOwner, []);
            receiver = receiver.Merge(upgradedRelay, []);
            receiver = receiver.Merge(owner, []);
            Assert.That(receiver.GetWorkerAddressFromNodeId(owner.LocalNodeId), Is.EqualTo(("127.0.0.1", 7004)));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigFillsMissingRelayedEndpointAtSameEpochTest()
        {
            var workers = CreateFormatWorkers();
            var staleRelay = ClusterConfig.FromByteArray(SerializeFormatFixture(1, [default, workers[2], workers[1]]));
            var receiver = new ClusterConfig().InitializeLocalWorker(new string('c', 40), "127.0.0.3", 7003,
                3, Garnet.cluster.NodeRole.PRIMARY, null, "").Merge(staleRelay, []);
            receiver = ClusterConfig.FromByteArray(receiver.ToByteArray());
            Assert.That(receiver.GetWorkerFromNodeId(workers[1].Nodeid).ClusterAddress, Is.Null);

            var relay = ClusterConfig.FromByteArray(SerializeFormatFixture(2, [default, workers[2], workers[1]]));
            receiver = receiver.Merge(relay, []);
            Assert.That(receiver.GetWorkerAddressFromNodeId(workers[1].Nodeid), Is.EqualTo(("127.0.0.1", 7001)));

            workers[1].ClusterPort = 7004;
            var owner = ClusterConfig.FromByteArray(SerializeFormatFixture(2, [default, workers[1]]));
            receiver = receiver.Merge(owner, []).Merge(relay, []).Merge(staleRelay, []);
            Assert.That(receiver.GetWorkerAddressFromNodeId(workers[1].Nodeid), Is.EqualTo(("127.0.0.1", 7004)));

            var legacyOwner = ClusterConfig.FromByteArray(owner.ToByteArray(1));
            receiver = receiver.Merge(legacyOwner, []);
            Assert.That(receiver.GetWorkerAddressFromNodeId(workers[1].Nodeid), Is.EqualTo(("127.0.0.1", 7004)));

            workers[1].ConfigEpoch++;
            legacyOwner = ClusterConfig.FromByteArray(SerializeFormatFixture(1, [default, workers[1]]));
            receiver = ClusterConfig.FromByteArray(receiver.Merge(legacyOwner, []).ToByteArray());
            Assert.That(receiver.GetWorkerAddressFromNodeId(workers[1].Nodeid), Is.EqualTo(("127.0.0.1", 7004)));
            Assert.That(receiver.GetWorkerFromNodeId(workers[1].Nodeid).ConfigEpoch, Is.EqualTo(workers[1].ConfigEpoch));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigReconnectsChangedPeerEndpointTest()
        {
            context.CreateInstances(2);
            context.CreateConnection();
            context.clusterTestUtils.Meet(0, 1, context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0, context.logger);

            using var ownerClient = TestUtils.GetGarnetClient(context.endpoints[1]);
            ownerClient.Connect();
            using var ownerResponse = ownerClient.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
            var ownerConfig = ClusterConfig.FromByteArray(ownerResponse.Span.ToArray());
            var owner = ownerConfig.GetWorkerFromNodeId(ownerConfig.LocalNodeId);
            var originalPeerAddress = owner.PeerAddress;
            var originalPeerPort = owner.PeerPort;

            var replacementEndpoint = new IPEndPoint(IPAddress.Loopback, context.endpoints[1].ToIPEndPoint().Port + 20);
            var replacementServer = context.CreateInstance(replacementEndpoint);
            try
            {
                replacementServer.Start();
                using var sourceIdentityClient = TestUtils.GetGarnetClient(context.endpoints[0]);
                sourceIdentityClient.Connect();
                using var sourceIdentityResponse = sourceIdentityClient.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
                var sourceIdentity = ClusterConfig.FromByteArray(sourceIdentityResponse.Span.ToArray());

                using var replacementSeedClient = TestUtils.GetGarnetClient(replacementEndpoint);
                replacementSeedClient.Connect();
                using var seedResponse = replacementSeedClient.GossipWithMeetAsync(sourceIdentity.ToByteArray(1)).GetAwaiter().GetResult();

                EndPointCollection replacementEndpoints = [replacementEndpoint];
                using var replacementClient = ConnectionMultiplexer.Connect(TestUtils.GetConfig(replacementEndpoints, allowAdmin: true));
                var replacementRedisServer = replacementClient.GetServer(replacementEndpoint);
                var baselineClients = ConnectedClients();

                owner.ClusterAddress = replacementEndpoint.Address.ToString();
                owner.ClusterPort = replacementEndpoint.Port;
                var endpointUpdate = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], [default, owner]);

                using var updater = TestUtils.GetGarnetClient(context.endpoints[0]);
                updater.Connect();
                using var updateResponse = updater.GossipAsync(endpointUpdate.ToByteArray(2)).GetAwaiter().GetResult();
                using var observedResponse = updater.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
                var observedConfig = ClusterConfig.FromByteArray(observedResponse.Span.ToArray());
                Assert.That(observedConfig.GetWorkerAddressFromNodeId(owner.Nodeid),
                    Is.EqualTo((replacementEndpoint.Address.ToString(), replacementEndpoint.Port)));
                Assert.That(SpinWait.SpinUntil(() => ConnectedClients() > baselineClients, TimeSpan.FromSeconds(10)), Is.True);

                owner.ClusterAddress = originalPeerAddress;
                owner.ClusterPort = originalPeerPort;
                endpointUpdate = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], [default, owner]);
                using var restoreResponse = updater.GossipAsync(endpointUpdate.ToByteArray(2)).GetAwaiter().GetResult();
                Assert.That(SpinWait.SpinUntil(() => ConnectedClients() == baselineClients, TimeSpan.FromSeconds(10)), Is.True);

                int ConnectedClients() => replacementRedisServer.ClientList().Length;
            }
            finally
            {
                replacementServer.Dispose();
            }
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigGossipMatchesRequestVersionPerConnectionTest()
        {
            context.CreateInstances(1);
            context.CreateConnection();
            var server = context.clusterTestUtils.GetServer(context.endpoints[0].ToIPEndPoint());
            RedisServerException error = Assert.Throws<RedisServerException>(() => server.Execute("CLUSTER", "GOSSIP"));
            Assert.That(error.Message, Does.StartWith("ERR wrong number of arguments"));

            using var client = TestUtils.GetGarnetClient(context.endpoints[0]);
            client.Connect();
            using var response = client.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
            Assert.That(response.Span[0], Is.EqualTo(1));
            ClusterConfig config = ClusterConfig.FromByteArray(response.Span.ToArray());

            foreach (byte version in new byte[] { 2, 1, 2, 1 })
            {
                using var matched = client.GossipAsync(config.ToByteArray(version)).GetAwaiter().GetResult();
                Assert.That(matched.Span[0], Is.EqualTo(version));
                using var unchanged = client.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
                Assert.That(unchanged.Length, Is.Zero);

                Assert.That(server.Execute("CLUSTER", "BUMPEPOCH").ToString(), Is.EqualTo("OK"));
                using var heartbeat = client.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
                Assert.That(heartbeat.Span[0], Is.EqualTo(version));
            }

            using var newClient = TestUtils.GetGarnetClient(context.endpoints[0]);
            newClient.Connect();
            using var initial = newClient.GossipAsync(Array.Empty<byte>()).GetAwaiter().GetResult();
            Assert.That(initial.Span[0], Is.EqualTo(1));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigUntrustedGossipDoesNotChangeReplyVersionTest()
        {
            context.CreateInstances(1);
            context.CreateConnection();
            using var client = TestUtils.GetGarnetClient(context.endpoints[0]);
            client.Connect();
            byte[] unknown = SerializeFormatFixture(2, CreateFormatWorkers());
            using var rejected = client.GossipAsync(unknown).GetAwaiter().GetResult();
            Assert.That(rejected.Span[0], Is.EqualTo(1));
            using var accepted = client.GossipWithMeetAsync(unknown).GetAwaiter().GetResult();
            Assert.That(accepted.Span[0], Is.EqualTo(2));

            Worker[] workers = CreateFormatWorkers();
            workers[1].Nodeid = new string('c', 40);
            using var stillVersionTwo = client.GossipAsync(SerializeFormatFixture(1, workers)).GetAwaiter().GetResult();
            Assert.That(stillVersionTwo.Span[0], Is.EqualTo(2));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigMergePreservesClusterFieldsTest()
        {
            var workers = CreateFormatWorkers();
            var receiver = new ClusterConfig().InitializeLocalWorker(workers[1].Nodeid, workers[1].Address,
                workers[1].Port, workers[1].ConfigEpoch, workers[1].Role, null, workers[1].hostname);
            var senderWorkers = new Worker[] { default, workers[2] };
            var sender = ClusterConfig.FromByteArray(SerializeFormatFixture(2, senderWorkers));

            receiver = receiver.Merge(sender, []);
            workers[1].ClusterAddress = workers[1].Address;
            workers[1].ClusterPort = workers[1].Port;
            workers[1].ReplicationOffset = 0;
            workers[2].ReplicationOffset = 0;
            Assert.That(receiver.ToByteArray(2), Is.EqualTo(SerializeFormatFixture(2, workers)));

            workers[2].ConfigEpoch++;
            workers[2].ClusterAddress = "127.0.0.3";
            workers[2].ClusterPort = 7003;
            senderWorkers[1] = workers[2];
            sender = ClusterConfig.FromByteArray(SerializeFormatFixture(2, senderWorkers));
            receiver = receiver.Merge(sender, []);
            Assert.That(receiver.ToByteArray(2), Is.EqualTo(SerializeFormatFixture(2, workers)));
        }

        [TestCase(0)]
        [TestCase(3)]
        [TestCase(255)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigUnsupportedVersionTest(byte version)
        {
            var config = new ClusterConfig();
            Assert.That(ClusterConfig.IsSupportedVersion(version), Is.False);
            Assert.Throws<ArgumentOutOfRangeException>(() => config.ToByteArray(version));
            Assert.Throws<InvalidDataException>(() => ClusterConfig.FromByteArray([version]));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigTruncatedVersion2WorkerTest()
        {
            var bytes = SerializeFormatFixture(2, CreateFormatWorkers());
            Assert.Throws<EndOfStreamException>(() => ClusterConfig.FromByteArray(bytes[..^1]));
        }

        [TestCase((byte)1, int.MaxValue)]
        [TestCase((byte)2, int.MaxValue)]
        [TestCase((byte)2, -1)]
        [TestCase((byte)2, 0)]
        [TestCase((byte)2, ushort.MaxValue + 2)]
        [TestCase((byte)2, 1000)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigRejectsWorkerCountThePayloadCannotHoldTest(byte version, int numWorkers)
        {
            var bytes = CreateWorkerCountPayload(version, numWorkers);
            var before = GC.GetAllocatedBytesForCurrentThread();
            Assert.Throws<InvalidDataException>(() => ClusterConfig.FromByteArray(bytes));
            Assert.That(GC.GetAllocatedBytesForCurrentThread() - before, Is.LessThan(1 << 20));
        }

        [Test]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigRejectsSlotSegmentsBeyondTheSlotRangeTest()
        {
            var ms = new MemoryStream();
            var writer = new BinaryWriter(ms);
            writer.Write((byte)2);
            writer.Write((ushort)2);
            for (var i = 0; i < 2; i++)
            {
                writer.Write((ushort)ClusterConfig.MAX_HASH_SLOT_VALUE);
                writer.Write((ushort)0);
                writer.Write((byte)0);
            }
            writer.Write(1);
            writer.Flush();

            Assert.Throws<InvalidDataException>(() => ClusterConfig.FromByteArray(ms.ToArray()));
        }

        private static byte[] CreateWorkerCountPayload(byte version, int numWorkers)
        {
            var ms = new MemoryStream();
            var writer = new BinaryWriter(ms);
            writer.Write(version);
            writer.Write((ushort)1);
            writer.Write((ushort)ClusterConfig.MAX_HASH_SLOT_VALUE);
            writer.Write((ushort)0);
            writer.Write((byte)0);
            writer.Write(numWorkers);
            writer.Flush();
            return ms.ToArray();
        }

        [TestCase(1, true)]
        [TestCase(2, true)]
        [TestCase(0, false)]
        [TestCase(3, false)]
        [TestCase(255, false)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigGossipVersionTest(byte version, bool supported)
        {
            context.CreateInstances(1);
            context.CreateConnection();
            var workers = CreateFormatWorkers();
            var server = context.clusterTestUtils.GetServer(context.endpoints[0].ToIPEndPoint());
            var response = (byte[])server.Execute("CLUSTER", "GOSSIP", "WITHMEET", SerializeFormatFixture(version, workers));

            Assert.That(ClusterConfig.IsSupportedVersion(version), Is.EqualTo(supported));
            Assert.That(response[0], Is.EqualTo(supported ? version : ClusterConfig.MaximumSupportedClusterConfigVersion));
            var nodes = context.clusterTestUtils.ClusterNodes(0);
            Assert.That(nodes.Nodes.Any(node => node.NodeId == workers[1].Nodeid), Is.EqualTo(supported));
        }

        [TestCase(1)]
        [TestCase(2)]
        [Category("CLUSTER-CONFIG")]
        public void ClusterConfigDiskVersionTest(byte version)
        {
            context.CreateInstances(1);
            context.CreateConnection();
            var nodeId = context.clusterTestUtils.ClusterNodes(0).Nodes.Single(node => node.IsMyself).NodeId;
            context.nodes[0].Dispose(false);
            context.nodes[0] = null;

            var workers = CreateFormatWorkers();
            workers[1].Nodeid = nodeId;
            workers[1].Address = "127.0.0.1";
            workers[1].Port = ClusterTestContext.Port;
            var bytes = SerializeFormatFixture(version, [default, workers[1]]);
            var configPath = Directory.GetFiles(context.TestFolder, "nodes.conf*", SearchOption.AllDirectories).Single();
            using (var stream = new FileStream(configPath, FileMode.Open, FileAccess.Write))
            using (var writer = new BinaryWriter(stream))
            {
                writer.Write(bytes.Length);
                writer.Write(bytes);
            }

            context.nodes[0] = context.CreateInstance(context.clusterTestUtils.GetEndPoint(0), cleanClusterConfig: false);
            context.nodes[0].Start();
            context.CreateConnection();
            Assert.That(context.clusterTestUtils.ClusterNodes(0).Nodes.Single(node => node.IsMyself).NodeId, Is.EqualTo(nodeId));

            var server = context.clusterTestUtils.GetServer(context.endpoints[0].ToIPEndPoint());
            var response = (byte[])server.Execute("CLUSTER", "GOSSIP", Array.Empty<byte>());
            Assert.That(response[0], Is.EqualTo(1));
            Assert.That(server.Execute("CLUSTER", "BUMPEPOCH").ToString(), Is.EqualTo("OK"));
            context.nodes[0].Dispose(false);
            context.nodes[0] = null;
            Assert.That(File.ReadAllBytes(configPath)[sizeof(int)], Is.EqualTo(2));
        }

        [Test]
        public void ClusterConfigOwnerRefreshesEndpointsAtSameEpochTest()
        {
            var workers = CreateFormatWorkers();
            var receiver = ClusterConfig.FromByteArray(SerializeFormatFixture(2, workers));
            var original = receiver.ToByteArray();
            var owner = workers[2];
            owner.Address = "203.0.113.3";
            owner.Port = 18003;
            owner.ClusterAddress = "127.0.0.3";
            owner.ClusterPort = 7003;
            owner.hostname = "changed.example.com";
            owner.Role = Garnet.cluster.NodeRole.PRIMARY;
            owner.ReplicaOfNodeId = null;
            var sender = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], [default, owner]);

            var refreshed = receiver.Merge(sender, []);
            var actual = refreshed.GetWorkerFromNodeId(owner.Nodeid);
            Assert.That(actual.ClusterAddress, Is.EqualTo(owner.ClusterAddress));
            Assert.That(actual.ClusterPort, Is.EqualTo(owner.ClusterPort));
            Assert.That(actual.Address, Is.EqualTo(owner.Address));
            Assert.That(actual.Port, Is.EqualTo(owner.Port));
            Assert.That(actual.hostname, Is.EqualTo(owner.hostname));
            Assert.That(actual.Role, Is.EqualTo(workers[2].Role));
            Assert.That(actual.ReplicaOfNodeId, Is.EqualTo(workers[2].ReplicaOfNodeId));
            Assert.That(receiver.ToByteArray(), Is.EqualTo(original));

            var intermediary = workers[1];
            intermediary.Nodeid = new string('c', 40);
            var staleGossip = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], [default, intermediary, workers[2]]);
            refreshed = refreshed.Merge(staleGossip, []);
            Assert.That(refreshed.GetWorkerAddressFromNodeId(owner.Nodeid), Is.EqualTo((owner.ClusterAddress, owner.ClusterPort)));
            owner.ConfigEpoch--;
            sender = new ClusterConfig(new HashSlot[ClusterConfig.MAX_HASH_SLOT_VALUE], [default, owner]);
            Assert.That(refreshed.Merge(sender, []).GetWorkerAddressFromNodeId(owner.Nodeid), Is.EqualTo((actual.ClusterAddress, actual.ClusterPort)));
        }

        [TestCase(1)]
        [TestCase(2)]
        public void ClusterEndpointRecoveryOverridesTest(byte version)
        {
            context.CreateInstances(1);
            context.CreateConnection();
            var config = ReadLiveConfig(0);
            var nodeId = config.LocalNodeId;
            context.ShutdownNode(0);
            var bytes = config.ToByteArray(version);
            var path = Directory.GetFiles(context.TestFolder, "nodes.conf*", SearchOption.AllDirectories).Single();
            using (var stream = new FileStream(path, FileMode.Open, FileAccess.Write))
            using (var writer = new BinaryWriter(stream))
            {
                writer.Write(bytes.Length);
                writer.Write(bytes);
            }
            context.nodeOptions[0].ClusterAnnounceEndpoint = new IPEndPoint(IPAddress.Parse("203.0.113.10"), 17001);
            context.nodeOptions[0].ClusterAnnounceHostname = "public.example.com";
            context.nodeOptions[0].ClusterAddress = "127.0.0.2";
            context.nodeOptions[0].ClusterPort = 7001;
            context.RestartNode(0);
            context.CreateConnection();
            var recovered = ReadLiveConfig(0);
            var worker = recovered.GetWorkerFromNodeId(nodeId);
            Assert.That(recovered.LocalNodeId, Is.EqualTo(nodeId));
            Assert.That(worker.Address, Is.EqualTo("203.0.113.10"));
            Assert.That(worker.Port, Is.EqualTo(17001));
            Assert.That(worker.hostname, Is.EqualTo("public.example.com"));
            Assert.That(worker.ClusterAddress, Is.EqualTo("127.0.0.2"));
            Assert.That(worker.ClusterPort, Is.EqualTo(7001));

            context.nodeOptions[0].ClusterAddress = null;
            context.nodeOptions[0].ClusterPort = null;
            context.RestartNode(0);
            context.CreateConnection();
            worker = ReadLiveConfig(0).GetWorkerFromNodeId(nodeId);
            Assert.That(worker.ClusterAddress, Is.EqualTo(worker.Address));
            Assert.That(worker.ClusterPort, Is.EqualTo(worker.Port));
            context.ShutdownNode(0);
            Assert.That(File.ReadAllBytes(path)[sizeof(int)], Is.EqualTo(2));
        }

        [TestCase("203.0.113.1", "203.0.113.1:17001")]
        [TestCase("2001:db8::1", "[2001:db8::1]:17001")]
        public void ClusterEndpointReturnsClientEndpointTest(string address, string expectedEndpoint)
        {
            CreateSeparateEndpointCluster(2);
            context.nodeOptions[0].ClusterAnnounceEndpoint = new IPEndPoint(IPAddress.Parse(address), 17001);
            context.RestartNode(0);
            context.CreateConnection();
            string nodeId = ReadLiveConfig(0).LocalNodeId;
            WaitForConfig(1, config => config.GetWorkerFromNodeId(nodeId).Address == address);

            Assert.That(ExecuteNode(0, "CLUSTER", "ENDPOINT", nodeId).ToString(), Is.EqualTo(expectedEndpoint));
            Assert.That(ExecuteNode(1, "CLUSTER", "ENDPOINT", nodeId).ToString(), Is.EqualTo(expectedEndpoint));
            Assert.That(ExecuteNode(0, "CLUSTER", "ENDPOINT", "unknown-node").ToString(), Is.EqualTo("unassigned:0"));
        }

        [TestCase(false, false)]
        [TestCase(false, true)]
        [TestCase(true, false)]
        public void SeparateEndpointsReplicaOfAndFailoverTargetTest(bool usePeerEndpoint, bool useHostname)
        {
            CreateSeparateEndpointCluster(2, useHostname);
            ClusterConfig primaryConfig = ReadLiveConfig(0);
            ClusterConfig replicaConfig = ReadLiveConfig(1);
            Worker primary = primaryConfig.GetWorkerFromNodeId(primaryConfig.LocalNodeId);
            Worker replica = replicaConfig.GetWorkerFromNodeId(replicaConfig.LocalNodeId);
            string primaryAddress = usePeerEndpoint ? primary.PeerAddress : useHostname ? primary.hostname : primary.Address;
            int primaryPort = usePeerEndpoint ? primary.PeerPort : primary.Port;
            string replicaAddress = usePeerEndpoint ? replica.PeerAddress : useHostname ? replica.hostname : replica.Address;
            int replicaPort = usePeerEndpoint ? replica.PeerPort : replica.Port;

            const string key = "{peer}key";
            ushort slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            Assert.That(ExecuteNode(0, "CLUSTER", "ADDSLOTS", (int)slot).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(0, "SET", key, "value").ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(1, "REPLICAOF", primaryAddress, primaryPort).ToString(), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: context.cts.Token);
            WaitForConfig(0, config => config.GetWorkerFromNodeId(replica.Nodeid).ReplicaOfNodeId == primary.Nodeid);
            Assert.That(ExecuteNode(1, "READONLY").ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(1, "GET", key).ToString(), Is.EqualTo("value"));

            Assert.That(ExecuteNode(0, "FAILOVER", "TO", replicaAddress, replicaPort, "TIMEOUT", 30000).ToString(), Is.EqualTo("OK"));
        }

        [TestCase(-1)]
        [TestCase(0)]
        [TestCase(65536)]
        public void ClusterPeerPortRuntimeValidationTest(int port)
        {
            context.CreateInstances(1);
            context.nodeOptions[0].ClusterPort = port;
            GarnetException exception = Assert.Throws<GarnetException>(() => context.nodes[0].Provider.StoreWrapper.GetClusterPeerEndpoint());
            Assert.That(exception.Message, Is.EqualTo("Cluster peer port must be between 1 and 65535."));
        }

        [Test]
        public void SeparateEndpointsMeetReplicationAndFailoverTest()
        {
            CreateSeparateEndpointCluster(3);
            var primaryId = ReadLiveConfig(0).LocalNodeId;
            const string key = "{peer}key";
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            Assert.That(ExecuteNode(0, "CLUSTER", "ADDSLOTS", (int)slot).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(0, "SET", key, "value").ToString(), Is.EqualTo("OK"));
            Assert.That(context.clusterTestUtils.ClusterReplicate(1, primaryId), Is.EqualTo("OK"));
            Assert.That(context.clusterTestUtils.ClusterReplicate(2, primaryId), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: context.cts.Token);
            context.clusterTestUtils.WaitForReplicaAofSync(0, 2, cancellation: context.cts.Token);
            WaitForConfig(0, config => config.GetReplicaIds(primaryId).Count == 2);
            WaitForConfig(1, config => config.GetReplicaIds(primaryId).Count == 2);

            var slots = context.clusterTestUtils.ClusterSlots(0, context.logger);
            Assert.That(slots.Single().nnInfo.Select(info => info.port), Is.EquivalentTo([17001, 17002, 17003]));
            Assert.That(context.clusterTestUtils.ClusterFailover(1), Is.EqualTo("OK"));
            WaitForConfig(1, config => config.IsPrimary);
            var newPrimaryId = ReadLiveConfig(1).LocalNodeId;
            WaitForConfig(2, config => config.LocalNodePrimaryId == newPrimaryId);
            context.clusterTestUtils.WaitForReplicaAofSync(1, 2, cancellation: context.cts.Token);
            Assert.That(ExecuteNode(1, "GET", key).ToString(), Is.EqualTo("value"));
        }

        [TestCase(false)]
        [TestCase(true)]
        public void SeparateEndpointsRedirectAndMigrationTest(bool useHostname)
        {
            CreateSeparateEndpointCluster(2, useHostname);
            const string key = "{peer}key";
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(key));
            var sourceId = ReadLiveConfig(0).LocalNodeId;
            var targetId = ReadLiveConfig(1).LocalNodeId;
            Assert.That(ExecuteNode(0, "CLUSTER", "ADDSLOTS", (int)slot).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(0, "SET", key, "value").ToString(), Is.EqualTo("OK"));
            WaitForConfig(1, config => config.GetNodeIdFromSlot(slot) == sourceId);
            RedisServerException moved = Assert.Throws<RedisServerException>(() => ExecuteNode(1, "GET", key));
            Assert.That(moved.Message, Does.StartWith("Key has MOVED").And.Contain($"{(useHostname ? "node0.example.com" : "203.0.113.1")}:17001").And.Contain($"hashslot {slot}"));
            Assert.That(ExecuteNode(1, "CLUSTER", "SETSLOT", (int)slot, "IMPORTING", sourceId).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(0, "CLUSTER", "SETSLOT", (int)slot, "MIGRATING", targetId).ToString(), Is.EqualTo("OK"));
            RedisConnectionException ask = Assert.Throws<RedisConnectionException>(() => ExecuteNode(0, "GET", "{peer}missing"));
            Assert.That(ask.Message, Does.StartWith("Endpoint").And.Contain($"{(useHostname ? "node1.example.com" : "203.0.113.2")}:17002").And.Contain($"hashslot {slot} "));
            Assert.That(ExecuteNode(0, "MIGRATE", useHostname ? "node1.example.com" : "203.0.113.2", 17002, "", 0, 10000, "KEYS", key).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(1, "CLUSTER", "SETSLOT", (int)slot, "NODE", targetId).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(0, "CLUSTER", "SETSLOT", (int)slot, "NODE", targetId).ToString(), Is.EqualTo("OK"));
            Assert.That(ExecuteNode(1, "GET", key).ToString(), Is.EqualTo("value"));
            var shards = context.clusterTestUtils.ClusterShards(1, context.logger);
            Assert.That(shards.SelectMany(shard => shard.nodes).Select(node => node.ip),
                Is.EquivalentTo(["203.0.113.1", "203.0.113.2"]));
        }

        [Test]
        public void SeparateEndpointsRefreshAfterOwnerRestartTest()
        {
            CreateSeparateEndpointCluster(2);
            var original = ReadLiveConfig(1);
            var peerEndpoint = new IPEndPoint(IPAddress.Parse("127.0.0.2"), context.endpoints[1].ToIPEndPoint().Port + 20);
            context.nodeOptions[1].EndPoints = [peerEndpoint];
            context.nodeOptions[1].ClusterAddress = peerEndpoint.Address.ToString();
            context.nodeOptions[1].ClusterPort = peerEndpoint.Port;
            context.nodeOptions[1].ClusterAnnounceEndpoint = new IPEndPoint(IPAddress.Parse("203.0.113.20"), 18020);
            context.nodeOptions[1].ClusterAnnounceHostname = "restarted.example.com";
            context.RestartNode(1);
            WaitForConfig(0, config => config.GetWorkerAddressFromNodeId(original.LocalNodeId) == ("127.0.0.2", peerEndpoint.Port));
            var worker = ReadLiveConfig(0).GetWorkerFromNodeId(original.LocalNodeId);
            Assert.That(worker.ConfigEpoch, Is.EqualTo(original.LocalNodeConfigEpoch));
            Assert.That(worker.Address, Is.EqualTo("203.0.113.20"));
            Assert.That(worker.Port, Is.EqualTo(18020));
            Assert.That(worker.hostname, Is.EqualTo("restarted.example.com"));

            while (true)
            {
                context.cts.Token.ThrowIfCancellationRequested();
                var nodes = ExecuteNode(0, "CLUSTER", "NODES").ToString();
                var remote = nodes.Split('\n').Single(line => line.StartsWith(original.LocalNodeId, StringComparison.Ordinal));
                if (remote.Split(' ')[7] == "connected")
                    break;
                Thread.Sleep(20);
            }
        }

        [TestCase(null, null, "203.0.113.1", 17001)]
        [TestCase("127.0.0.2", null, "127.0.0.2", 17001)]
        [TestCase(null, 7001, "203.0.113.1", 7001)]
        [TestCase(null, 1, "203.0.113.1", 1)]
        [TestCase(null, 65535, "203.0.113.1", 65535)]
        public void ClusterPeerOverridesDefaultIndependentlyTest(string address, int? port, string expectedAddress, int expectedPort)
        {
            context.CreateInstances(1);
            context.nodeOptions[0].ClusterAnnounceEndpoint = new IPEndPoint(IPAddress.Parse("203.0.113.1"), 17001);
            context.nodeOptions[0].ClusterAddress = address;
            context.nodeOptions[0].ClusterPort = port;
            context.RestartNode(0);
            context.CreateConnection();
            Assert.That(ReadLiveConfig(0).GetWorkerAddress(1), Is.EqualTo((expectedAddress, expectedPort)));
            Assert.That(ExecuteNode(0, "CLUSTER", "RESET", "HARD").ToString(), Is.EqualTo("OK"));
            context.CreateConnection();
            Assert.That(ReadLiveConfig(0).GetWorkerAddress(1), Is.EqualTo((expectedAddress, expectedPort)));
        }

        private void CreateSeparateEndpointCluster(int count, bool useHostname = false)
        {
            context.CreateInstances(count, enableAOF: true);
            for (var i = 0; i < count; i++)
            {
                context.nodeOptions[i].ClusterAnnounceEndpoint = new IPEndPoint(IPAddress.Parse($"203.0.113.{i + 1}"), 17001 + i);
                context.nodeOptions[i].ClusterAnnounceHostname = $"node{i}.example.com";
                context.nodeOptions[i].ClusterPreferredEndpointType = useHostname
                    ? Garnet.server.ClusterPreferredEndpointType.Hostname : Garnet.server.ClusterPreferredEndpointType.Ip;
                context.nodeOptions[i].ClusterAddress = "127.0.0.1";
                context.nodeOptions[i].ClusterPort = context.endpoints[i].ToIPEndPoint().Port;
                context.RestartNode(i);
            }
            context.CreateConnection();
            for (int i = 0; i < count; i++)
                Assert.That(ExecuteNode(i, "CLUSTER", "SET-CONFIG-EPOCH", i + 1).ToString(), Is.EqualTo("OK"));
            for (var i = 1; i < count; i++)
                Assert.That(ExecuteNode(0, "CLUSTER", "MEET", "127.0.0.1", context.endpoints[i].ToIPEndPoint().Port).ToString(), Is.EqualTo("OK"));
            for (var i = 0; i < count; i++)
                WaitForConfig(i, config => config.NumWorkers == count);
        }

        private RedisResult ExecuteNode(int index, string command, params object[] args)
            => context.clusterTestUtils.GetServer(context.endpoints[index].ToIPEndPoint()).Execute(0, command, args, CommandFlags.NoRedirect);

        private ClusterConfig ReadLiveConfig(int index)
        {
            ClusterProvider provider = (ClusterProvider)context.nodes[index].Provider.StoreWrapper.clusterProvider;
            ClusterConfig config = provider.clusterManager.CurrentConfig;
            return ClusterConfig.FromByteArray((byte[])ExecuteNode(index, "CLUSTER", "GOSSIP", "WITHMEET", config.ToGossipByteArray(2)));
        }

        private void WaitForConfig(int index, Func<ClusterConfig, bool> predicate)
        {
            while (!predicate(ReadLiveConfig(index)))
            {
                context.cts.Token.ThrowIfCancellationRequested();
                Thread.Sleep(20);
            }
        }

        private static Worker[] CreateFormatWorkers()
        {
            var primaryId = new string('a', 40);
            return
            [
                default,
                new Worker
                {
                    Nodeid = primaryId,
                    Address = "203.0.113.1",
                    Port = 17001,
                    ClusterAddress = "127.0.0.1",
                    ClusterPort = 7001,
                    ConfigEpoch = 1,
                    Role = Garnet.cluster.NodeRole.PRIMARY,
                    ReplicationOffset = 100,
                    hostname = "node.example.com"
                },
                new Worker
                {
                    Nodeid = new string('b', 40),
                    Address = "203.0.113.2",
                    Port = 17002,
                    ClusterAddress = "127.0.0.2",
                    ClusterPort = 7002,
                    ConfigEpoch = 2,
                    Role = Garnet.cluster.NodeRole.REPLICA,
                    ReplicaOfNodeId = primaryId,
                    ReplicationOffset = 90
                }
            ];
        }

        private static byte[] SerializeFormatFixture(byte version, Worker[] workers)
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream);
            writer.Write(version);
            writer.Write((ushort)1);
            writer.Write((ushort)ClusterConfig.MAX_HASH_SLOT_VALUE);
            writer.Write((ushort)0);
            writer.Write((byte)SlotState.OFFLINE);
            writer.Write(workers.Length);
            foreach (var worker in workers.Skip(1))
            {
                writer.Write(worker.Nodeid);
                writer.Write(worker.Address);
                writer.Write(worker.Port);
                writer.Write(worker.ConfigEpoch);
                writer.Write((byte)worker.Role);
                writer.Write(worker.ReplicaOfNodeId != null);
                if (worker.ReplicaOfNodeId != null)
                    writer.Write(worker.ReplicaOfNodeId);
                writer.Write(worker.ReplicationOffset);
                writer.Write(worker.hostname != null);
                if (worker.hostname != null)
                    writer.Write(worker.hostname);
                if (version == 2)
                {
                    writer.Write(worker.ClusterAddress ?? "");
                    writer.Write(worker.ClusterPort);
                }
            }
            return stream.ToArray();
        }

        [Test, Order(5)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigVersionMismatchThrowsTest()
        {
            var config = new ClusterConfig().InitializeLocalWorker(
                Generator.CreateHexId(),
                "127.0.0.1",
                ClusterTestContext.Port + 1,
                configEpoch: 1,
                Garnet.cluster.NodeRole.PRIMARY,
                null,
                "");

            var configBytes = config.ToByteArray();

            // Corrupt the version byte (at index 0)
            configBytes[0] = (byte)(ClusterConfig.MaximumSupportedClusterConfigVersion + 1);

            // Deserialization should throw
            Assert.Throws<System.IO.InvalidDataException>(() => ClusterConfig.FromByteArray(configBytes));
        }

        [Test, Order(6)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigTryPeekVersionEmptyDataTest()
        {
            Assert.That(ClusterConfig.TryPeekVersion([], out _), Is.False);
        }

        [Test, Order(7)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ReplicationHistoryVersionRoundTripTest()
        {
            var history = new ReplicationHistory(1);
            var bytes = history.ToByteArray();

            // Verify version byte at start of payload
            Assert.That(bytes[0], Is.EqualTo(ReplicationHistory.ReplicationHistoryVersion));

            // Round-trip should succeed and preserve fields
            var restored = ReplicationHistory.FromByteArray(bytes);
            Assert.That(restored.PrimaryReplId, Is.EqualTo(history.PrimaryReplId));
            Assert.That(restored.PrimaryReplId2, Is.EqualTo(history.PrimaryReplId2));
        }

        [Test, Order(9)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ReplicationHistoryVersionMismatchThrowsTest()
        {
            var history = new ReplicationHistory(1);
            var bytes = history.ToByteArray();

            // Corrupt the version byte (at index 0)
            bytes[0] = (byte)(ReplicationHistory.ReplicationHistoryVersion + 1);

            // Deserialization should throw
            Assert.Throws<System.IO.InvalidDataException>(() => ReplicationHistory.FromByteArray(bytes));
        }

        /// <summary>
        /// Verifies that a merge whose only effect is resetting stale slot attributions is retained.
        /// When a sender no longer claims a slot the receiver attributes to it, MergeSlotMap resets
        /// that slot to OFFLINE so the real owner can reclaim it.
        /// </summary>
        [Test, Order(10)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapRetainsStaleOwnershipResetTest()
        {
            const int StaleSlot = 100;   // receiver wrongly thinks sender owns this
            const int SenderSlot = 200;  // sender genuinely owns this, receiver agrees

            var senderId = Generator.CreateHexId();
            var thirdPartyId = Generator.CreateHexId();

            var thirdParty = new ClusterConfig().InitializeLocalWorker(
                thirdPartyId, "127.0.0.1", ClusterTestContext.Port + 3,
                configEpoch: 5, Garnet.cluster.NodeRole.PRIMARY, null, "");

            // Sender knows the third party, owns SenderSlot, and attributes StaleSlot to the
            // third party — i.e. it does NOT claim StaleSlot.
            var sender = new ClusterConfig()
                .InitializeLocalWorker(
                    senderId, "127.0.0.1", ClusterTestContext.Port + 1,
                    configEpoch: 20, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .Merge(thirdParty, []);
            sender = sender
                .UpdateSlotState(SenderSlot, ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE)
                .UpdateSlotState(StaleSlot, sender.GetWorkerIdFromNodeId(thirdPartyId), SlotState.STABLE);

            // Receiver believes the sender owns BOTH slots (StaleSlot is the stale belief).
            var receiver = new ClusterConfig()
                .InitializeLocalWorker(
                    Generator.CreateHexId(), "127.0.0.1", ClusterTestContext.Port + 2,
                    configEpoch: 1, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .Merge(sender, []);
            var senderWorkerId = receiver.GetWorkerIdFromNodeId(senderId);
            Assert.That(senderWorkerId, Is.Not.Zero);
            receiver = receiver
                .UpdateSlotState(StaleSlot, senderWorkerId, SlotState.STABLE)
                .UpdateSlotState(SenderSlot, senderWorkerId, SlotState.STABLE);

            Assert.That(receiver.GetNodeIdFromSlot(StaleSlot), Is.EqualTo(senderId),
                "precondition: receiver starts out wrongly attributing StaleSlot to the sender");

            // Gossip from the sender. Its only effect is the stale-ownership reset, since the
            // sender's genuine slot is already correct on the receiver.
            var merged = receiver.Merge(sender, []);

            Assert.That(merged.GetNodeIdFromSlot(StaleSlot), Is.Not.EqualTo(senderId),
                "stale attribution should be cleared");
            Assert.That(merged.GetState((ushort)StaleSlot), Is.EqualTo(SlotState.OFFLINE),
                "cleared slot should be OFFLINE so the true owner can claim it");
            Assert.That(merged.GetNodeIdFromSlot(SenderSlot), Is.EqualTo(senderId),
                "the sender's genuine slot must be unaffected");
        }

        /// <summary>
        /// Verifies that MergeSlotMap accumulates its updated flag across slots, so a later slot that
        /// assigns no change cannot discard an earlier stale-ownership reset.
        /// </summary>
        /// <remarks>
        /// The sender's config epoch is zero, which is what lets the slot it genuinely owns bypass the
        /// epoch guard and reach the ownership-assignment path. The receiver already agrees about that
        /// slot, so the assignment produces no change; because it sits at a higher slot index than the
        /// reset, a plain assignment there would clear the flag and the whole merge would be discarded.
        /// </remarks>
        [Test, Order(11)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapAccumulatesUpdatedAcrossSlotsTest()
        {
            const int StaleSlot = 100;   // reset happens here, visited first
            const int SenderSlot = 200;  // no-change assignment, visited after the reset

            var senderId = Generator.CreateHexId();
            var thirdPartyId = Generator.CreateHexId();

            var thirdParty = new ClusterConfig().InitializeLocalWorker(
                thirdPartyId, "127.0.0.1", ClusterTestContext.Port + 3,
                configEpoch: 5, Garnet.cluster.NodeRole.PRIMARY, null, "");

            // Config epoch zero keeps SenderSlot from being short-circuited by the epoch guard,
            // so it reaches the ownership-assignment path with nothing to change.
            var sender = new ClusterConfig()
                .InitializeLocalWorker(
                    senderId, "127.0.0.1", ClusterTestContext.Port + 1,
                    configEpoch: 0, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .Merge(thirdParty, []);
            sender = sender
                .UpdateSlotState(SenderSlot, ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE)
                .UpdateSlotState(StaleSlot, sender.GetWorkerIdFromNodeId(thirdPartyId), SlotState.STABLE);

            var receiver = new ClusterConfig()
                .InitializeLocalWorker(
                    Generator.CreateHexId(), "127.0.0.1", ClusterTestContext.Port + 2,
                    configEpoch: 1, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .Merge(sender, []);
            var senderWorkerId = receiver.GetWorkerIdFromNodeId(senderId);
            Assert.That(senderWorkerId, Is.Not.Zero);
            receiver = receiver
                .UpdateSlotState(StaleSlot, senderWorkerId, SlotState.STABLE)
                .UpdateSlotState(SenderSlot, senderWorkerId, SlotState.STABLE);

            Assert.That(receiver.GetNodeIdFromSlot(StaleSlot), Is.EqualTo(senderId),
                "precondition: receiver starts out wrongly attributing StaleSlot to the sender");
            Assert.That(receiver.GetNodeIdFromSlot(SenderSlot), Is.EqualTo(senderId),
                "precondition: SenderSlot already matches the sender, so its assignment changes nothing");

            var merged = receiver.Merge(sender, []);

            Assert.That(merged.GetState((ushort)StaleSlot), Is.EqualTo(SlotState.OFFLINE),
                "the reset must survive the no-change assignment at the higher slot index");
            Assert.That(merged.GetNodeIdFromSlot(StaleSlot), Is.Not.EqualTo(senderId),
                "stale attribution should be cleared");
        }

        /// <summary>
        /// Builds a replica whose slot map credits its own primary with <paramref name="slots"/>, which is what a
        /// replica gossips in a healthy cluster, and returns it alongside the two node-ids involved.
        /// </summary>
        private static (ClusterConfig replica, string replicaId, string primaryId) CreateReplicaSender(
            long primaryEpoch, long replicaEpoch, params int[] slots)
        {
            var primaryId = Generator.CreateHexId();
            var replicaId = Generator.CreateHexId();

            var primary = new ClusterConfig().InitializeLocalWorker(
                primaryId, "127.0.0.1", ClusterTestContext.Port + 1,
                primaryEpoch, Garnet.cluster.NodeRole.PRIMARY, null, "");
            foreach (var slot in slots)
                primary = primary.UpdateSlotState(slot, ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);

            // The replica learns the slots from its primary, so its own map has them STABLE under the primary.
            var replica = new ClusterConfig()
                .InitializeLocalWorker(
                    replicaId, "127.0.0.1", ClusterTestContext.Port + 2,
                    replicaEpoch, Garnet.cluster.NodeRole.REPLICA, primaryId, "")
                .Merge(primary, []);

            Assert.That(replica.GetNodeIdFromSlot((ushort)slots[0]), Is.EqualTo(primaryId),
                "precondition: the replica's map should credit its primary with the slot");

            return (replica, replicaId, primaryId);
        }

        /// <summary>
        /// Creates a primary that knows the replica and its primary, with every supplied slot left unowned.
        /// </summary>
        private static ClusterConfig CreateReceiverAwareOf(ClusterConfig other, params int[] unownedSlots)
        {
            var receiver = new ClusterConfig()
                .InitializeLocalWorker(
                    Generator.CreateHexId(), "127.0.0.1", ClusterTestContext.Port + 3,
                    configEpoch: 1, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .Merge(other, []);

            // A node that just started with CleanClusterConfig, or one whose stale attribution was reset by
            // MergeSlotMap, knows the other workers but holds the slot unowned.
            foreach (var slot in unownedSlots)
                receiver = receiver.UpdateSlotState(slot, ClusterConfig.RESERVED_WORKER_ID, SlotState.OFFLINE);

            return receiver;
        }

        /// <summary>
        /// A replica sender must not be credited with a slot the receiver holds unowned. Doing so blocks the
        /// true owner, whose claim loses the config epoch comparison against the bogus owner until gossip
        /// from that owner resets the slot back to unowned.
        /// Also guards the null dereference of workers[RESERVED_WORKER_ID].Nodeid fixed by #1435.
        /// </summary>
        [Test, Order(12)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapReplicaSenderCannotClaimUnownedSlotTest()
        {
            const int UnownedSlot = 300;

            // The replica's epoch exceeds its primary's, which is what makes a wrong assignment unrecoverable.
            var (replica, replicaId, primaryId) = CreateReplicaSender(primaryEpoch: 10, replicaEpoch: 30, UnownedSlot);
            var receiver = CreateReceiverAwareOf(replica, UnownedSlot);

            Assert.That(receiver.GetWorkerIdFromSlot(UnownedSlot), Is.EqualTo(ClusterConfig.RESERVED_WORKER_ID),
                "precondition: the receiver holds the slot unowned");

            ClusterConfig merged = null;
            Assert.DoesNotThrow(() => merged = receiver.Merge(replica, []),
                "workers[RESERVED_WORKER_ID].Nodeid is null, and dereferencing it was the failure fixed by #1435");

            Assert.That(merged.GetNodeIdFromSlot(UnownedSlot), Is.Not.EqualTo(replicaId),
                "a replica must never be recorded as the owner of a slot");
            Assert.That(merged.GetWorkerIdFromSlot(UnownedSlot), Is.EqualTo(ClusterConfig.RESERVED_WORKER_ID),
                "the slot must stay unowned so its real primary can still claim it");
            Assert.That(merged.GetNodeIdFromSlot(UnownedSlot), Is.Not.EqualTo(primaryId),
                "the replica's primary has no claim to the slot through a replica's gossip either");
        }

        /// <summary>
        /// A replica sender must not take a slot away from a node the receiver already credits with it.
        /// </summary>
        [Test, Order(13)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapReplicaSenderCannotStealOwnedSlotTest()
        {
            const int OwnedSlot = 400;

            var (replica, replicaId, primaryId) = CreateReplicaSender(primaryEpoch: 10, replicaEpoch: 30, OwnedSlot);
            var receiver = CreateReceiverAwareOf(replica, OwnedSlot);

            // The receiver correctly credits the real primary with the slot.
            receiver = receiver.UpdateSlotState(OwnedSlot, receiver.GetWorkerIdFromNodeId(primaryId), SlotState.STABLE);

            var merged = receiver.Merge(replica, []);

            Assert.That(merged.GetNodeIdFromSlot(OwnedSlot), Is.EqualTo(primaryId),
                "ownership by the real primary must be left untouched by a replica's gossip");
            Assert.That(merged.GetNodeIdFromSlot(OwnedSlot), Is.Not.EqualTo(replicaId));
        }

        /// <summary>
        /// The planned-failover hand-off must keep working: when the receiver still credits the sender with a slot
        /// and the sender has since been demoted to a replica, the slot moves to the sender's new primary.
        /// </summary>
        [Test, Order(14)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapReplicaSenderHandsOffOwnedSlotToPrimaryTest()
        {
            const int HandoffSlot = 500;

            var (replica, replicaId, primaryId) = CreateReplicaSender(primaryEpoch: 10, replicaEpoch: 30, HandoffSlot);
            var receiver = CreateReceiverAwareOf(replica, HandoffSlot);

            // The receiver still believes the demoted sender owns the slot.
            receiver = receiver.UpdateSlotState(HandoffSlot, receiver.GetWorkerIdFromNodeId(replicaId), SlotState.STABLE);

            var merged = receiver.Merge(replica, []);

            Assert.That(merged.GetNodeIdFromSlot(HandoffSlot), Is.EqualTo(primaryId),
                "the slot should be handed off to the node that took over from the sender");
            Assert.That(merged.GetState((ushort)HandoffSlot), Is.EqualTo(SlotState.STABLE));
        }

        /// <summary>
        /// The hand-off correction applies to the slot that earned it and must not carry over to later slots in
        /// the same merge.
        /// </summary>
        [Test, Order(15)]
        [Category("CLUSTER-CONFIG"), CancelAfter(1000)]
        public void ClusterConfigMergeSlotMapReplicaHandoffDoesNotLeakToLaterSlotsTest()
        {
            const int HandoffSlot = 600;  // visited first, takes the hand-off correction
            const int UnownedSlot = 700;  // visited later, must be left alone

            var (replica, replicaId, primaryId) =
                CreateReplicaSender(primaryEpoch: 10, replicaEpoch: 30, HandoffSlot, UnownedSlot);
            var receiver = CreateReceiverAwareOf(replica, HandoffSlot, UnownedSlot);

            receiver = receiver.UpdateSlotState(HandoffSlot, receiver.GetWorkerIdFromNodeId(replicaId), SlotState.STABLE);

            var merged = receiver.Merge(replica, []);

            Assert.That(merged.GetNodeIdFromSlot(HandoffSlot), Is.EqualTo(primaryId),
                "precondition: the earlier slot takes the hand-off correction");
            Assert.That(merged.GetWorkerIdFromSlot(UnownedSlot), Is.EqualTo(ClusterConfig.RESERVED_WORKER_ID),
                "the later unowned slot must not inherit the correction computed for the earlier slot");
        }

        [Test, CancelAfter(1000)]
        public void ReplicaHandoffDoesNotReversePendingPromotion()
        {
            const int Slot = 800;
            var (staleReplica, promotedId, demotedId) = CreateReplicaSender(10, 30, Slot);
            var demoted = new ClusterConfig().InitializeLocalWorker(
                demotedId, "127.0.0.1", ClusterTestContext.Port + 1,
                31, Garnet.cluster.NodeRole.REPLICA, promotedId, "").Merge(staleReplica, []);
            demoted = demoted.UpdateSlotState(Slot, demoted.GetWorkerIdFromNodeId(promotedId), SlotState.STABLE);

            var merged = demoted.Merge(staleReplica, []);

            Assert.That(merged.GetNodeIdFromSlot(Slot), Is.EqualTo(promotedId),
                "Stale gossip from the promoting replica must not hand its slots back to the demoted primary.");
        }

        [TestCase(true), TestCase(false), CancelAfter(1000)]
        public void PrimarySlotClaimRequiresReplicaHandoffAuthorization(bool authorized)
        {
            const int Slot = 900;
            var (demoted, demotedId, promotedId) = CreateReplicaSender(10, 30, Slot);
            if (!authorized)
                demoted = demoted.MakeReplicaOf(Generator.CreateHexId());
            var receiver = CreateReceiverAwareOf(demoted, Slot);
            receiver = receiver.UpdateSlotState(Slot, receiver.GetWorkerIdFromNodeId(demotedId), SlotState.STABLE);
            var promoted = new ClusterConfig().InitializeLocalWorker(
                promotedId, "127.0.0.1", ClusterTestContext.Port + 1,
                10, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .UpdateSlotState(Slot, ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);

            var merged = receiver.Merge(promoted, []);

            Assert.That(merged.GetNodeIdFromSlot(Slot), Is.EqualTo(authorized ? promotedId : demotedId),
                "Only the old owner's new primary can claim its slots without a higher epoch.");
        }

        [Test, CancelAfter(1000)]
        public void SupersededPrimaryCannotReverseSlotHandoff()
        {
            const int Slot = 1000;
            var (promotingReplica, promotedId, demotedId) = CreateReplicaSender(10, 30, Slot);
            var receiver = CreateReceiverAwareOf(promotingReplica, Slot);
            receiver = receiver.UpdateSlotState(Slot, receiver.GetWorkerIdFromNodeId(promotedId), SlotState.STABLE);
            var demoted = new ClusterConfig().InitializeLocalWorker(
                demotedId, "127.0.0.1", ClusterTestContext.Port + 1,
                40, Garnet.cluster.NodeRole.REPLICA, promotedId, "").Merge(promotingReplica, []);
            receiver = receiver.Merge(demoted, []);
            var stalePrimary = new ClusterConfig().InitializeLocalWorker(
                demotedId, "127.0.0.1", ClusterTestContext.Port + 1,
                10, Garnet.cluster.NodeRole.PRIMARY, null, "")
                .UpdateSlotState(Slot, ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);

            var merged = receiver.Merge(stalePrimary, []);

            Assert.That(merged.GetNodeIdFromSlot(Slot), Is.EqualTo(promotedId),
                "The old primary's superseded role must not authorize it to reclaim the handed-off slots.");
        }

        /// <summary>
        /// Models one node of a gossiping cluster: its published configuration plus the two caches that
        /// decide whether a configuration is actually put on the wire.
        /// </summary>
        private sealed class GossipNode
        {
            public string NodeId;

            /// <summary>
            /// ClusterManager.currentConfig.
            /// </summary>
            public ClusterConfig Config;

            /// <summary>
            /// GarnetServerNode.lastConfig, one per outgoing gossip connection.
            /// </summary>
            public readonly Dictionary<string, ClusterConfig> LastConfigSentTo = [];

            /// <summary>
            /// ClusterCommands.lastSentConfig, one per inbound gossip session.
            /// </summary>
            public readonly Dictionary<string, ClusterConfig> LastConfigRepliedTo = [];
        }

        private static readonly ConcurrentDictionary<string, long> EmptyBanList = new();

        /// <summary>
        /// Models ClusterManager.TryMerge.
        /// </summary>
        private static void GossipTryMerge(GossipNode node, ClusterConfig senderConfig)
        {
            var currentCopy = node.Config.Copy();
            var next = currentCopy.Merge(senderConfig, EmptyBanList).HandleConfigEpochCollision(senderConfig);
            if (currentCopy != next)
                node.Config = next;
        }

        /// <summary>
        /// Models one gossip exchange: GarnetServerNode.TryGossip sends a configuration only when the local
        /// configuration object changed since the last send on that connection, the receiver merges it and
        /// replies with its own pre-merge configuration under the same rule, and the sender merges the reply.
        /// </summary>
        private static void GossipExchange(GossipNode from, GossipNode to, bool withMeet = false)
        {
            byte[] request;
            if (!from.LastConfigSentTo.TryGetValue(to.NodeId, out var lastSent) || lastSent != from.Config)
            {
                from.LastConfigSentTo[to.NodeId] = from.Config;
                request = from.Config.ToByteArray();
            }
            else
            {
                request = [];
            }

            var receiverConfig = to.Config;
            if (request.Length > 0)
            {
                var senderConfig = ClusterConfig.FromByteArray(request);
                if (withMeet || receiverConfig.IsKnown(senderConfig.LocalNodeId))
                    GossipTryMerge(to, senderConfig);
            }

            byte[] reply;
            if (withMeet || !to.LastConfigRepliedTo.TryGetValue(from.NodeId, out var lastReplied) || lastReplied != receiverConfig)
            {
                to.LastConfigRepliedTo[from.NodeId] = receiverConfig;
                reply = receiverConfig.ToByteArray();
            }
            else
            {
                reply = [];
            }

            if (reply.Length > 0)
            {
                var replyConfig = ClusterConfig.FromByteArray(reply);

                // A MEET response is merged unconditionally, the peer is trusted because an admin issued the meet.
                if (withMeet || from.Config.IsKnown(replyConfig.LocalNodeId))
                    GossipTryMerge(from, replyConfig);
            }
        }

        /// <summary>
        /// Replays what SimpleSetupCluster does: assign slots to the two primaries, set config epochs, then
        /// issue every CLUSTER MEET from the first node.
        /// </summary>
        private static List<GossipNode> BuildGossipCluster(bool deterministicIds = false)
        {
            var nodes = new List<GossipNode>();
            for (var i = 0; i < 4; i++)
            {
                var nodeId = deterministicIds ? (i + 1).ToString("x40") : Generator.CreateHexId();
                nodes.Add(new GossipNode
                {
                    NodeId = nodeId,
                    Config = new ClusterConfig().InitializeLocalWorker(
                        nodeId, "127.0.0.1", ClusterTestContext.Port + i, configEpoch: 0,
                        Garnet.cluster.NodeRole.PRIMARY, null, "")
                });
            }

            nodes[0].Config = nodes[0].Config.AssignSlots([.. Enumerable.Range(0, 8192)], ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);
            nodes[1].Config = nodes[1].Config.AssignSlots([.. Enumerable.Range(8192, 8192)], ClusterConfig.LOCAL_WORKER_ID, SlotState.STABLE);

            for (var i = 0; i < nodes.Count; i++)
                nodes[i].Config = nodes[i].Config.SetLocalWorkerConfigEpoch(i + 1);

            for (var i = 1; i < nodes.Count; i++)
                GossipExchange(nodes[0], nodes[i], withMeet: true);

            return nodes;
        }

        /// <summary>
        /// The state WaitForSyncAsync waits for: every node agrees that the two primaries own their halves of
        /// the slot space and that the two replicas own nothing and are flagged as replicas.
        /// </summary>
        private static bool GossipClusterConverged(List<GossipNode> nodes)
        {
            foreach (var node in nodes)
            {
                for (var slot = 0; slot < 8192; slot++)
                    if (node.Config.GetNodeIdFromSlot((ushort)slot) != nodes[0].NodeId) return false;

                for (var slot = 8192; slot < 16384; slot++)
                    if (node.Config.GetNodeIdFromSlot((ushort)slot) != nodes[1].NodeId) return false;

                if (node.Config.GetNodeRoleFromNodeId(nodes[2].NodeId) != Garnet.cluster.NodeRole.REPLICA) return false;
                if (node.Config.GetNodeRoleFromNodeId(nodes[3].NodeId) != Garnet.cluster.NodeRole.REPLICA) return false;
            }
            return true;
        }

        private static string DescribeGossipCluster(List<GossipNode> nodes)
        {
            var sb = new StringBuilder();
            foreach (var node in nodes)
            {
                var info = node.Config.GetClusterInfo(null);
                for (var i = 0; i < nodes.Count; i++)
                    info = info.Replace(nodes[i].NodeId, $"n{i}");
                sb.Append(info).Append('\n');
            }
            return sb.ToString();
        }

        /// <summary>
        /// Drives the real merge code through the cluster layout SimpleSetupCluster builds, over many gossip
        /// orderings. A configuration is only put on the wire when the sender's configuration object changed
        /// since its last send on that connection, so a view that a merge refuses to take is never offered
        /// again and any divergence the merge rules allow is permanent rather than transient.
        /// </summary>
        [Test, Order(13)]
        [Category("CLUSTER-CONFIG"), CancelAfter(60_000)]
        public void ClusterConfigGossipConvergesForEveryOrderingTest()
        {
            const int Trials = 200;
            const int RoundsPerTrial = 60;

            var pairs = new List<(int From, int To)>();
            for (var from = 0; from < 4; from++)
                for (var to = 0; to < 4; to++)
                    if (from != to) pairs.Add((from, to));

            var random = new Random(12345);
            for (var trial = 0; trial < Trials; trial++)
            {
                var nodes = BuildGossipCluster();

                // CLUSTER REPLICATE bumps the local config epoch so the role change can propagate. Gossip runs
                // between the two calls because the test waits for the first primary to see its replica.
                nodes[2].Config = nodes[2].Config.MakeReplicaOf(nodes[0].NodeId).BumpLocalNodeConfigEpoch();
                var interleaved = random.Next(0, 8);
                for (var i = 0; i < interleaved; i++)
                {
                    var (from, to) = pairs[random.Next(pairs.Count)];
                    GossipExchange(nodes[from], nodes[to]);
                }
                nodes[3].Config = nodes[3].Config.MakeReplicaOf(nodes[1].NodeId).BumpLocalNodeConfigEpoch();

                for (var round = 0; round < RoundsPerTrial && !GossipClusterConverged(nodes); round++)
                {
                    foreach (var (from, to) in pairs.OrderBy(_ => random.Next()))
                        GossipExchange(nodes[from], nodes[to]);
                }

                Assert.That(GossipClusterConverged(nodes), Is.True,
                    $"cluster did not converge after {RoundsPerTrial} gossip rounds in trial {trial}:\n{DescribeGossipCluster(nodes)}");
            }
        }

        [Test, CancelAfter(60_000)]
        public void ClusterConfigGossipConvergesAfterParallelFailover()
        {
            var pairs = (from source in Enumerable.Range(0, 4)
                         from target in Enumerable.Range(0, 4)
                         where source != target
                         select (From: source, To: target)).ToArray();
            var random = new Random(54321);
            for (var trial = 0; trial < 50; trial++)
            {
                var nodes = BuildGossipCluster(deterministicIds: true);
                nodes[2].Config = nodes[2].Config.MakeReplicaOf(nodes[0].NodeId).BumpLocalNodeConfigEpoch();
                nodes[3].Config = nodes[3].Config.MakeReplicaOf(nodes[1].NodeId).BumpLocalNodeConfigEpoch();
                for (var round = 0; round < 10 && !GossipClusterConverged(nodes); round++)
                    foreach (var (from, to) in pairs)
                        GossipExchange(nodes[from], nodes[to]);
                Assert.That(GossipClusterConverged(nodes), Is.True);

                for (var primary = 0; primary < 2; primary++)
                {
                    var config = nodes[primary].Config;
                    nodes[primary].Config = config.MakeReplicaOf(nodes[primary + 2].NodeId)
                        .AssignSlots(config.GetSlotList(ClusterConfig.LOCAL_WORKER_ID),
                            config.GetWorkerIdFromNodeId(nodes[primary + 2].NodeId), SlotState.STABLE)
                        .BumpLocalNodeConfigEpoch();
                    var interleaved = random.Next(0, 8);
                    for (var i = 0; i < interleaved; i++)
                    {
                        var (from, to) = pairs[random.Next(pairs.Length)];
                        GossipExchange(nodes[from], nodes[to]);
                    }
                    nodes[primary + 2].Config = nodes[primary + 2].Config.TakeOverFromPrimary().BumpLocalNodeConfigEpoch();
                }

                List<GossipNode> promoted = [nodes[2], nodes[3], nodes[0], nodes[1]];
                for (var round = 0; round < 30 && !GossipClusterConverged(promoted); round++)
                    foreach (var (from, to) in pairs.OrderBy(_ => random.Next()))
                        GossipExchange(nodes[from], nodes[to]);

                Assert.That(GossipClusterConverged(promoted), Is.True,
                    $"Failover gossip did not converge in trial {trial}:\n{DescribeGossipCluster(nodes)}");
            }
        }

        [Test, CancelAfter(120_000)]
        [Category("CLUSTER-CONFIG")]
        public void GossipClientSwapRetiresThroughTaskManager([Values] bool shutdownDuringGrace)
        {
            context.CreateInstances(2);
            context.CreateConnection();
            _ = context.clusterTestUtils.SimpleSetupCluster(logger: context.logger);

            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            var taskManager = provider.storeWrapper.TaskManager;
            Assert.That(() => provider.clusterManager.clusterConnectionStore.Count, Is.GreaterThan(0).After(10_000, 10));

            var endpoint = context.clusterTestUtils.GetEndPoint(0);
            var grace = shutdownDuringGrace ? "3600" : "0";
            Assert.That((string)context.clusterTestUtils.Execute(endpoint, "CONFIG", ["SET", "gossip-client-swap-grace", grace]), Is.EqualTo("OK"));
            var pageCount = int.Parse((string)((RedisResult[])context.clusterTestUtils.Execute(endpoint, "CONFIG", ["GET", "gossip-request-page-count"]))[1]);
            Assert.That((string)context.clusterTestUtils.Execute(endpoint, "CONFIG", ["SET", "gossip-request-page-count", (pageCount * 2).ToString()]), Is.EqualTo("OK"));

            if (!shutdownDuringGrace)
            {
                // The retire task drains the previous clients and unregisters itself.
                Assert.That(() => taskManager.IsRegistered(Garnet.server.TaskType.GossipClientRetireTask), Is.False.After(30_000, 10));
                return;
            }

            // The swap registers the retire task synchronously; it is parked in the grace window.
            Assert.That(taskManager.IsRegistered(Garnet.server.TaskType.GossipClientRetireTask), Is.True);

            // Shutdown cancels the grace window and forces the drain instead of waiting an hour.
            var shutdown = System.Diagnostics.Stopwatch.StartNew();
            context.ShutdownNode(0);
            Assert.That(shutdown.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)));
            Assert.That(taskManager.IsRegistered(Garnet.server.TaskType.GossipClientRetireTask), Is.False);
        }
    }
}