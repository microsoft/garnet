// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.cluster;
using Garnet.server;
using NUnit.Framework;

#if DEBUG
using Garnet.common;
using StackExchange.Redis;
#endif

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    public class ReplicationStateTests : TestBase
    {
        ClusterTestContext context;

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup([]);
        }

        [TearDown]
        public void TearDown() => context.TearDown();

        [Test, CancelAfter(30_000)]
        public void SafeTruncateReturnsPublishedFrontier([Values(1, 2, 4)] int sublogCount)
        {
            context.CreateInstances(1, enableAOF: false, sublogCount: sublogCount);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            var store = provider.replicationManager.AofSyncDriverStore;
            var published = AofAddress.Create(sublogCount, 100);
            var requested = AofAddress.Create(sublogCount, 50);
            for (var i = 0; i < sublogCount; i++)
            {
                published[i] += i;
                if (i % 2 != 0)
                    requested[i] = 200 + i;
            }
            store.UpdateTruncatedUntil(published);

            provider.SafeTruncateAOF(requested, out var truncatedUntil);

            Assert.That(truncatedUntil.Length, Is.EqualTo(sublogCount));
            for (var i = 0; i < sublogCount; i++)
                Assert.That(truncatedUntil[i], Is.EqualTo(Math.Max(published[i], requested[i])));

            store.UpdateTruncatedUntil(AofAddress.Create(sublogCount, 300));
            for (var i = 0; i < sublogCount; i++)
                Assert.That(truncatedUntil[i], Is.EqualTo(Math.Max(published[i], requested[i])),
                    "The returned frontier remains a per-call snapshot.");
        }

        [Test, CancelAfter(30_000)]
        public async Task SafeTruncateReturnsConsistentConcurrentSnapshot([Values(2, 4)] int sublogCount)
        {
            context.CreateInstances(1, enableAOF: false, sublogCount: sublogCount);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            var store = provider.replicationManager.AofSyncDriverStore;
            var initial = AofAddress.Create(sublogCount, 100);
            for (var i = 0; i < sublogCount; i++)
                initial[i] += i;
            store.UpdateTruncatedUntil(initial);

            using var start = new Barrier(2);
            var writer = Task.Run(() =>
            {
                start.SignalAndWait();
                for (var generation = 2; generation <= 10_000; generation++)
                {
                    var frontier = AofAddress.Create(sublogCount, generation * 100);
                    for (var i = 0; i < sublogCount; i++)
                        frontier[i] += i;
                    store.UpdateTruncatedUntil(frontier);
                }
            });
            var reader = Task.Run(() =>
            {
                var requested = AofAddress.Create(sublogCount, 0);
                start.SignalAndWait();
                for (var iteration = 0; iteration < 10_000; iteration++)
                {
                    provider.SafeTruncateAOF(requested, out var truncatedUntil);
                    for (var i = 1; i < sublogCount; i++)
                        Assert.That(truncatedUntil[i] - truncatedUntil[0], Is.EqualTo(i),
                            "All sublog addresses must come from the same published frontier.");
                }
            });

            await Task.WhenAll(writer, reader);
        }

        [Test, CancelAfter(30_000)]
        public void SafeTruncateRejectsDisposedStore()
        {
            context.CreateInstances(1, enableAOF: false);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            using var store = new AofSyncDriverStore(provider);
            store.Dispose();
            var requested = AofAddress.Create(1, 0);

            Assert.Throws<ObjectDisposedException>(() => store.SafeTruncateAof(Garnet.cluster.NodeRole.PRIMARY, requested, out _));
            Assert.Throws<ObjectDisposedException>(() => store.SafeTruncateAof(Garnet.cluster.NodeRole.PRIMARY, requested, out _));
        }

        [Test, CancelAfter(30_000)]
        public void SafeTruncateReturnsFrontierWithAofEnabled([Values] bool sharded, [Values] bool fastAofTruncate)
        {
            context.CreateInstances(1, enableAOF: true, sublogCount: sharded ? 2 : 1,
                FastAofTruncate: fastAofTruncate, CommitFrequencyMs: -1);
            var wrapper = context.nodes[0].Provider.StoreWrapper;
            var requested = wrapper.appendOnlyFile.Log.TailAddress;

            wrapper.clusterProvider.SafeTruncateAOF(requested, out var first);
            wrapper.clusterProvider.SafeTruncateAOF(AofAddress.Create(requested.Length, 0), out var second);

            Assert.That(first.Equals(requested), Is.True);
            Assert.That(second.Equals(first), Is.True, "An older request cannot rewind the published frontier.");
        }

        [Test, CancelAfter(30_000)]
        public void SafeTruncateWithFrontierRejectsReplica()
        {
            context.CreateInstances(2, enableAOF: true);
            context.MeetAndAssignSlotsAllNodes(2);
            var provider = (ClusterProvider)context.nodes[1].Provider.StoreWrapper.clusterProvider;
            provider.clusterManager.TryStopWrites(context.clusterTestUtils.GetNodeIdFromNode(0, context.logger));
            var requested = AofAddress.Create(1, 0);

            Assert.Throws<InvalidOperationException>(() => provider.SafeTruncateAOF(requested, out _));
        }

#if DEBUG
        [Test, CancelAfter(30_000)]
        public async Task RoleResponseKeepsItsReplicaSnapshotDuringPromotion([Values] bool sharded)
        {
            context.CreateInstances(2, enableAOF: true, sublogCount: sharded ? 2 : 1);
            context.MeetAndAssignSlotsAllNodes(2);
            var provider = (ClusterProvider)context.nodes[1].Provider.StoreWrapper.clusterProvider;
            // Role snapshots need replica metadata, not replay workers requiring the full failover protocol.
            provider.clusterManager.TryStopWrites(context.clusterTestUtils.GetNodeIdFromNode(0, context.logger));
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[1]], allowAdmin: true));
            var server = client.GetServer(context.endpoints[1]);
            RedisResult[] response;
            using (ExceptionInjectionHelper.EnabledScope(ExceptionInjectionType.Role_Pause_After_Role_Check))
            {
                var pending = server.ExecuteAsync("ROLE");
                try
                {
                    await ExceptionInjectionHelper.WaitOnClearAsync(ExceptionInjectionType.Role_Pause_After_Role_Check)
                        .WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.That(provider.clusterManager.TryTakeOverForPrimary(), Is.True);
                }
                finally
                {
                    ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Role_Pause_After_Role_Check);
                }
                response = (RedisResult[])await pending.WaitAsync(TimeSpan.FromSeconds(5));
            }

            Assert.That(response, Has.Length.EqualTo(sharded ? 6 : 5));
            Assert.That(response[0].ToString(), Is.EqualTo("slave"));
            Assert.That(response[1].ToString(), Is.EqualTo(context.endpoints[0].ToIPEndPoint().Address.ToString()));
            Assert.That((int)response[2], Is.EqualTo(context.endpoints[0].ToIPEndPoint().Port));
            var current = (RedisResult[])await server.ExecuteAsync("ROLE");
            Assert.That(current[0].ToString(), Is.EqualTo("master"));
        }
#endif

        [Test, CancelAfter(30_000)]
        public async Task AofStreamingDoesNotRejectCompletedRecovery([Values] bool downgrade)
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            using var start = new Barrier(2);
            var writer = Task.Factory.StartNew(() =>
            {
                start.SignalAndWait();
                for (var i = 0; i < 1_000_000; i++)
                {
                    manager.currentRecoveryStatus = RecoveryStatus.CheckpointRecoveredAtReplica;
                    Thread.MemoryBarrier();
                    manager.currentRecoveryStatus = downgrade ? RecoveryStatus.ReadRole : RecoveryStatus.NoRecovery;
                    Thread.MemoryBarrier();
                }
                manager.currentRecoveryStatus = RecoveryStatus.NoRecovery;
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            var reader = Task.Factory.StartNew(() =>
            {
                start.SignalAndWait();
                var rejected = 0;
                for (var i = 0; i < 1_000_000; i++)
                {
                    if (manager.CannotStreamAOF)
                        rejected++;
                    Thread.MemoryBarrier();
                }
                return rejected;
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            await Task.WhenAll(writer, reader);
            Assert.That(await reader, Is.Zero, "Both sides of recovery completion allow the primary's AOF stream.");
        }
    }
}