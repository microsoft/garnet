// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.cluster;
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
        public async Task ReplayLifecycleWaitsForActiveGeneration([Values] bool disconnectFirst, [Values] bool shutdown)
        {
            context.CreateInstances(1, enableAOF: true, replayTaskCount: 2);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.ResetReplicaReplayDriverStore();
            var generation = manager.ReplicaReplayDriverStore;
            var processor = manager.AofProcessor;
            Assert.That(manager.InitializeReplicaReplayDriver(0, null), Is.True);
            var driver = generation.GetReplayDriver(0);
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = generation.ReplayCancellationToken.Register(() => cancelled.SetResult());
            Assert.That(driver.ResumeReplay(), Is.True);

            void RetireGeneration()
            {
                if (shutdown)
                    context.ShutdownNode(0);
                else
                    manager.ResetReplicaReplayDriverStore();
            }

            var first = Task.Run(() =>
            {
                if (disconnectFirst)
                    manager.DisposeReplicaReplayDriverStore(generation);
                else
                    RetireGeneration();
            });
            Task second = null;
            try
            {
                await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                second = Task.Run(() =>
                {
                    started.SetResult();
                    if (disconnectFirst)
                        RetireGeneration();
                    else
                        manager.DisposeReplicaReplayDriverStore(generation);
                });
                await started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.That(await Task.WhenAny(second, Task.Delay(200)), Is.Not.SameAs(second),
                    "A competing lifecycle operation must wait for the owner to finish draining replay.");
                Assert.That(first.IsCompleted, Is.False);
                Assert.That(manager.AofProcessor, Is.SameAs(processor),
                    "The processor must remain alive while the old generation has an active replay lease.");
            }
            finally
            {
                driver.SuspendReplay();
                await Task.WhenAll(first, second ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
            }

            if (shutdown)
            {
                Assert.Throws<ObjectDisposedException>(manager.ResetReplicaReplayDriverStore);
            }
            else
            {
                Assert.That(manager.AofProcessor, Is.Not.SameAs(processor));
                var replacement = manager.ReplicaReplayDriverStore;
                Assert.That(replacement, Is.Not.SameAs(generation));
                manager.DisposeReplicaReplayDriverStore(generation);
                Assert.That(replacement.ReplayCancellationToken.IsCancellationRequested, Is.False,
                    "A late disconnect must retire only its cached generation.");
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplayDisconnectCleanupCanReenterWithoutReconnect()
        {
            context.CreateInstances(1, enableAOF: true, replayTaskCount: 2);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.ResetReplicaReplayDriverStore();
            var generation = manager.ReplicaReplayDriverStore;
            Assert.That(manager.InitializeReplicaReplayDriver(0, null), Is.True);
            using var registration = generation.ReplayCancellationToken.Register(
                () => manager.DisposeReplicaReplayDriverStore(generation));

            await Task.Run(() => manager.DisposeReplicaReplayDriverStore(generation)).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Throws<ObjectDisposedException>(() => _ = generation.ReplayCancellationToken,
                "Disconnect must finish cleanup without waiting for another reset or reconnect.");
            Assert.DoesNotThrow(() => manager.DisposeReplicaReplayDriverStore(generation));
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplayShutdownRetiresGenerationPublishedByAnInFlightReset()
        {
            context.CreateInstances(1, enableAOF: true, replayTaskCount: 2);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.ResetReplicaReplayDriverStore();
            var generation = manager.ReplicaReplayDriverStore;
            Assert.That(manager.InitializeReplicaReplayDriver(0, null), Is.True);
            var driver = generation.GetReplayDriver(0);
            var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = generation.ReplayCancellationToken.Register(() => cancelled.SetResult());
            Assert.That(driver.ResumeReplay(), Is.True);

            var reset = Task.Run(manager.ResetReplicaReplayDriverStore);
            Task shutdown = null;
            try
            {
                await cancelled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                shutdown = Task.Run(() =>
                {
                    started.SetResult();
                    context.ShutdownNode(0);
                });
                await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.That(await Task.WhenAny(shutdown, Task.Delay(200)), Is.Not.SameAs(shutdown));
            }
            finally
            {
                driver.SuspendReplay();
                await Task.WhenAll(reset, shutdown ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
            }

            Assert.That(manager.ReplicaReplayDriverStore, Is.Not.SameAs(generation));
            Assert.Throws<ObjectDisposedException>(() => _ = manager.ReplicaReplayDriverStore.ReplayCancellationToken,
                "Shutdown must retire the generation current after it joins the in-flight reset.");
        }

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