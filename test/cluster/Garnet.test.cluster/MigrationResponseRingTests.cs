// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;
using Tsavorite.core;

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    internal class MigrationResponseRingTests : TestBase
    {
        ClusterTestContext context;
        ClusterProvider provider;
        MigrateSession session;
        MigrateSession.MigrateOperation<CollectionBasedBatchProtection<KeysMigrationFilter>> operation;
        MigrateSessionTaskStore taskStore;

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup([]);
            context.CreateInstances(1, lowMemory: true, memorySize: "16m", pageSize: "16k");
            provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
        }

        [TearDown]
        public void TearDown()
        {
            taskStore?.Dispose();
            operation?.Dispose();
            session?.Dispose();
            context.TearDown();
        }

        void CreateOperation(int depth, bool copy = false, int keySendBatchSize = 1024, int deleteBatchSize = 256, HashSet<int> slots = null)
        {
            provider.serverOptions.ParallelMigrateTaskCount = 1;
            provider.serverOptions.MigrationPipelineDepth = depth;
            provider.serverOptions.MigrationDeleteBatchSize = deleteBatchSize;
            provider.serverOptions.MigrateKeySendBatchSize = keySendBatchSize;
            var nodeId = provider.clusterManager.CurrentConfig.LocalNodeId;
            session = new MigrateSession(null, provider, "127.0.0.1", ClusterTestContext.Port,
                nodeId, null, null, nodeId, copy, false, 10000, slots ?? [0], null, TransferOption.KEYS);
            operation = GetOperations(session)[0];
        }

        MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[] CreateSlotOperations()
        {
            provider.serverOptions.ParallelMigrateTaskCount = 2;
            var nodeId = provider.clusterManager.CurrentConfig.LocalNodeId;
            session = new MigrateSession(null, provider, "127.0.0.1", ClusterTestContext.Port,
                nodeId, null, null, nodeId, false, false, 10000, [0], null, TransferOption.SLOTS);
            var operations = GetSlotOperations(session);
            for (var i = 0; i < operations.Length; i++)
            {
                operations[i].Dispose();
                provider.serverOptions.MigrateKeySendBatchSize = 1 << (10 + (i * 4));
                var batchSize = provider.serverOptions.MigrateKeySendBatchSize;
                operations[i] = new(session, new(new BucketedBloomFilter(batchSize)), maxBatchSize: batchSize + 1);
            }
            return operations;
        }

        static MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[] GetSlotOperations(MigrateSession migration)
            => (MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[])typeof(MigrateSession)
                .GetField("slotsParallelMigrateOperations", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(migration);

        static MigrateSession.MigrateOperation<CollectionBasedBatchProtection<KeysMigrationFilter>>[] GetOperations(MigrateSession migration)
            => (MigrateSession.MigrateOperation<CollectionBasedBatchProtection<KeysMigrationFilter>>[])typeof(MigrateSession)
                .GetField("keysMigrateOperations", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(migration);

        static class BatchProtectionAccess<TFilter>
            where TFilter : struct, IBloomFilter
        {
            [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "state")]
            public static extern ref BatchState State(ref CollectionBasedBatchProtection<TFilter> batchProtection);

            [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "membershipFilter")]
            public static extern ref TFilter MembershipFilter(ref CollectionBasedBatchProtection<TFilter> batchProtection);
        }

        /// <summary>
        /// Set a published state directly, bypassing transition checks, to set up access checks.
        /// </summary>
        static void ForceState<TFilter>(ref CollectionBasedBatchProtection<TFilter> batchProtection, BatchState state)
            where TFilter : struct, IBloomFilter
            => BatchProtectionAccess<TFilter>.State(ref batchProtection) = state;

        /// <summary>
        /// Rebuild a worker's protection from its keys (explicit keys, or the gathered batch), keeping its published state.
        /// </summary>
        static void Reprotect<TFilter>(MigrateSession.MigrateOperation<CollectionBasedBatchProtection<TFilter>> worker, bool explicitKeys)
            where TFilter : struct, IBloomFilter
        {
            var state = worker.State;
            ForceState(ref worker.BatchProtection, BatchState.Idle);
            if (explicitKeys)
                worker.PrepareKeys();
            else
                worker.PrepareBatch();
            ForceState(ref worker.BatchProtection, state);
        }

        /// <summary>
        /// Add an explicit key to a worker and protect it.
        /// </summary>
        static void ProtectKey<TFilter>(MigrateSession.MigrateOperation<CollectionBasedBatchProtection<TFilter>> worker, PinnedSpanByte key)
            where TFilter : struct, IBloomFilter
        {
            worker.Keys.Add((key, false));
            Reprotect(worker, explicitKeys: true);
        }

        /// <summary>
        /// Add a key to a worker's gathered batch and protect the batch.
        /// </summary>
        static bool TryProtectBatchKey<TFilter>(MigrateSession.MigrateOperation<CollectionBasedBatchProtection<TFilter>> worker, ReadOnlySpan<byte> key)
            where TFilter : struct, IBloomFilter
        {
            if (!worker.BatchKeys.TryAddItem(key))
                return false;
            Reprotect(worker, explicitKeys: false);
            return true;
        }

        /// <summary>
        /// Drop a worker's keys and protection and publish Idle.
        /// </summary>
        static void ClearProtection<TFilter>(MigrateSession.MigrateOperation<CollectionBasedBatchProtection<TFilter>> worker)
            where TFilter : struct, IBloomFilter
        {
            worker.Keys.Clear();
            worker.BatchKeys.Clear();
            ForceState(ref worker.BatchProtection, BatchState.Idle);
            worker.PrepareBatch();
        }

        static CancellationToken GetCancellationToken(MigrateSession migration)
            => GetCancellationSource(migration).Token;

        static CancellationTokenSource GetCancellationSource(MigrateSession migration)
            => (CancellationTokenSource)typeof(MigrateSession)
                .GetField("migrationCancellationSource", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(migration);

        async Task<ClusterSession> CreateClusterSessionAsync(TcpClient connection, CancellationToken token, ClusterSession excluded = null)
        {
            await connection.ConnectAsync(IPAddress.Loopback, ClusterTestContext.Port, token);
            var stream = connection.GetStream();
            await stream.WriteAsync("*1\r\n$4\r\nPING\r\n"u8.ToArray(), token);
            await stream.ReadExactlyAsync(new byte[7], token);
            var server = (GarnetServerTcp)provider.storeWrapper.Servers[0];
            var caller = server.ActiveClusterSessions().OfType<ClusterSession>().Single(candidate => candidate != excluded);
            Assert.That(() => caller.LocalCurrentEpoch, Is.Zero.After(5_000, 10));
            return caller;
        }

        void CreateKeysMigration(ClusterSession caller)
        {
            var nodeId = provider.clusterManager.CurrentConfig.LocalNodeId;
            List<(PinnedSpanByte, bool)> keys = [(PinnedSpanByte.FromPinnedSpan("cancelled-migration-key"u8), false)];
            session = new MigrateSession(caller, provider, "127.0.0.1", ClusterTestContext.Port,
                nodeId, null, null, nodeId, false, false, 10000, [0], keys, TransferOption.KEYS);
            operation = GetOperations(session)[0];
            operation.PrepareKeys();
        }

        bool RegisterTask(out MigrateSession migration, BatchState state = BatchState.Deleting,
            HashSet<int> slots = null, string targetNodeId = null, TransferOption transferOption = TransferOption.KEYS)
        {
            List<(PinnedSpanByte, bool)> keys = [(PinnedSpanByte.FromPinnedSpan("task-store-access"u8), false)];
            var nodeId = provider.clusterManager.CurrentConfig.LocalNodeId;
            var added = taskStore.TryAddMigrateSession(null, provider, nodeId, "127.0.0.1", ClusterTestContext.Port,
                targetNodeId ?? nodeId, null, null, false, false, 10000, slots ?? [0], keys, transferOption, out migration);
            if (migration != null && transferOption == TransferOption.KEYS)
            {
                var worker = GetOperations(migration)[0];
                worker.PrepareKeys();
                ForceState(ref worker.BatchProtection, state);
            }
            return added;
        }

        [TestCase(false)]
        [TestCase(true)]
        public void SlotMembershipMatchesSnapshotAcrossAllSlots(bool dense)
        {
            HashSet<int> slots = dense
                ? new HashSet<int>(Enumerable.Range(0, ClusterConfig.MAX_HASH_SLOT_VALUE))
                : [0, 63, 64, 127, 128, ClusterConfig.MAX_HASH_SLOT_VALUE - 1];
            var expected = slots.ToArray();
            CreateOperation(1, slots: slots);
            slots.Clear();
            slots.Add(65);

            Assert.That(session.GetSlots, Is.EquivalentTo(expected));
            Assert.That(Enumerable.Range(0, ClusterConfig.MAX_HASH_SLOT_VALUE).Where(operation.Contains),
                Is.EquivalentTo(expected));
            Assert.That(operation.Contains(-1), Is.False);
            Assert.That(operation.Contains(ClusterConfig.MAX_HASH_SLOT_VALUE), Is.False);
        }

        [Test]
        public void SlotMembershipGatesProtectedKeysWithoutSlotAliasing()
        {
            CreateOperation(1, slots: [0, 64, ClusterConfig.MAX_HASH_SLOT_VALUE - 1]);
            var key = PinnedSpanByte.FromPinnedSpan("slot-membership"u8);
            ProtectKey(GetOperations(session)[0], key);
            ForceState(ref GetOperations(session)[0].BatchProtection, BatchState.Deleting);

            foreach (var slot in new[] { 0, 64, ClusterConfig.MAX_HASH_SLOT_VALUE - 1 })
            {
                Assert.That(session.CanAccessKey(key, slot, readOnly: false), Is.False);
                Assert.That(session.CanAccessKey(key, slot, readOnly: true), Is.False);
            }
            foreach (var slot in new[] { 1, 63, 65, 127, 128, ClusterConfig.MAX_HASH_SLOT_VALUE - 2 })
            {
                Assert.That(session.CanAccessKey(key, slot, readOnly: false), Is.True);
                Assert.That(session.CanAccessKey(key, slot, readOnly: true), Is.True);
            }
        }

        [TestCase(TransferOption.KEYS)]
        [TestCase(TransferOption.SLOTS)]
        public void TaskStoreRejectsEmptySlots(TransferOption transferOption)
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session, slots: [], transferOption: transferOption), Is.False);
            Assert.That(session, Is.Null);
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
            Assert.That(RegisterTask(out session), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(1));
            Assert.That(taskStore.TryRemove(session), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
        }

        [TestCase(TransferOption.KEYS, 1, false)]
        [TestCase(TransferOption.KEYS, 1, true)]
        [TestCase(TransferOption.SLOTS, 1, false)]
        [TestCase(TransferOption.SLOTS, 8, false)]
        [TestCase(TransferOption.SLOTS, 16, false)]
        [Explicit("Diagnostic allocation and latency measurements; run in an isolated process.")]
        public void MeasureTaskStoreAdmission(TransferOption transferOption, int workers, bool promoteKeysFilter)
        {
            const int Iterations = 1_000_000;
            provider.serverOptions.ParallelMigrateTaskCount = workers;
            provider.serverOptions.MigrateKeySendBatchSize = 4096;
            taskStore = new MigrateSessionTaskStore();
            var key = PinnedSpanByte.FromPinnedSpan("task-store-access"u8);
            var otherKey = PinnedSpanByte.FromPinnedSpan("allocation-probe-other-key"u8);

            Measure("no-session", key, readOnly: false, expected: true);
            Assert.That(RegisterTask(out session, transferOption: transferOption), Is.True);
            if (transferOption == TransferOption.SLOTS)
            {
                var operations = GetSlotOperations(session);
                Span<byte> filler = stackalloc byte[16];
                filler.Clear();
                for (var worker = 0; worker < operations.Length; worker++)
                {
                    for (var i = 0; i < 4095; i++)
                    {
                        BinaryPrimitives.WriteInt32LittleEndian(filler, worker * 4096 + i);
                        if (!operations[worker].BatchKeys.TryAddItem(filler))
                            Assert.Fail("Could not fill the admission probe's batch");
                    }
                    Reprotect(operations[worker], explicitKeys: false);
                    ForceState(ref operations[worker].BatchProtection, BatchState.Deleting);
                }
                Assert.That(TryProtectBatchKey(operations[^1], key.ReadOnlySpan), Is.True);
            }
            else if (promoteKeysFilter)
                ProtectKey(GetOperations(session)[0], otherKey);

            Measure("deleting", key, readOnly: false, expected: false);
            Measure("other-key", otherKey, readOnly: false, expected: taskStore.CanAccessKey(otherKey, 0, readOnly: false));
            SetState(BatchState.Transmitting);
            Measure("transmitting-read", key, readOnly: true, expected: true);
            Measure("transmitting-write", key, readOnly: false, expected: false);
            SetState(BatchState.Committed);
            Measure("migrated", key, readOnly: false, expected: true);

            var (countAllocations, sessionTotal) = Task.Factory.StartNew(() =>
            {
                _ = taskStore.GetNumSessions();
                var beforeCount = GC.GetAllocatedBytesForCurrentThread();
                var total = 0;
                for (var i = 0; i < Iterations; i++)
                    total += taskStore.GetNumSessions();
                return (GC.GetAllocatedBytesForCurrentThread() - beforeCount, total);
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).GetAwaiter().GetResult();
            Assert.That(sessionTotal, Is.EqualTo(Iterations));
            TestContext.Out.WriteLine($"Session count: {countAllocations} allocated bytes/{Iterations} calls");

            void SetState(BatchState state)
            {
                if (transferOption == TransferOption.SLOTS)
                {
                    foreach (var worker in GetSlotOperations(session))
                        ForceState(ref worker.BatchProtection, state);
                }
                else
                    ForceState(ref GetOperations(session)[0].BatchProtection, state);
            }

            void Measure(string scenario, PinnedSpanByte probe, bool readOnly, bool expected)
            {
                // Isolate the measured loop from test-runner bookkeeping.
                var (allocated, ticks, allowed) = Task.Factory.StartNew(() =>
                {
                    _ = MeasureAdmission(taskStore, probe, readOnly, 10_000);
                    return MeasureAdmission(taskStore, probe, readOnly, Iterations);
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).GetAwaiter().GetResult();
                Assert.That(allowed, Is.EqualTo(expected ? Iterations : 0), scenario);
                TestContext.Out.WriteLine($"{transferOption}, workers={workers}, promoted={promoteKeysFilter}, {scenario}: " +
                    $"{(double)ticks * 1_000_000_000 / Stopwatch.Frequency / Iterations:F2} ns/op, {allocated} allocated bytes/{Iterations} calls");
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        static (long Allocated, long Ticks, int Allowed) MeasureAdmission(
            MigrateSessionTaskStore store, PinnedSpanByte key, bool readOnly, int iterations)
        {
            var allowed = 0;
            var before = GC.GetAllocatedBytesForCurrentThread();
            var start = Stopwatch.GetTimestamp();
            for (var i = 0; i < iterations; i++)
                allowed += store.CanAccessKey(key, 0, readOnly) ? 1 : 0;
            var ticks = Stopwatch.GetTimestamp() - start;
            return (GC.GetAllocatedBytesForCurrentThread() - before, ticks, allowed);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void TaskStoreCountsSessionsRatherThanSlots(bool byTarget)
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
            Assert.That(RegisterTask(out session, slots: [0, 1, 2]), Is.True);
            var first = session;
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(1));
            Assert.That(RegisterTask(out var second, slots: [3, 4]), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(2));
            Assert.That(RegisterTask(out var otherTarget, slots: [5, 6], targetNodeId: "other-target"), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(3));
            Assert.That(RegisterTask(out _, slots: [2, 7]), Is.False);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(3));

            for (var i = 0; i < 2; i++)
            {
                Assert.That(byTarget ? taskStore.TryRemove(first.GetTargetNodeId) : taskStore.TryRemove(first), Is.True);
                Assert.That(taskStore.GetNumSessions(), Is.EqualTo(byTarget ? 1 : 2));
            }

            Assert.That(taskStore.TryRemove(first), Is.True);
            Assert.That(taskStore.TryRemove(second), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(1));
            Assert.That(taskStore.TryRemove(otherTarget), Is.True);
            Assert.That(taskStore.TryRemove(otherTarget), Is.True);
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task TaskStoreAccessDoesNotWaitForRemoval(bool byTarget)
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session), Is.True);
            var captured = session;
            var key = PinnedSpanByte.FromPinnedSpan("task-store-access"u8);
            using var disposing = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            using var registration = GetCancellationToken(session).Register(() =>
            {
                disposing.Set();
                release.Wait();
            });
            var removal = Task.Factory.StartNew(() => byTarget
                ? taskStore.TryRemove(captured.GetTargetNodeId)
                : taskStore.TryRemove(captured), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Task<bool> access = null;
            Task<int> count = null;
            try
            {
                Assert.That(disposing.Wait(TimeSpan.FromSeconds(5)), Is.True);
                access = Task.Run(() => taskStore.CanAccessKey(key, 0, readOnly: false));
                Assert.That(await access.WaitAsync(TimeSpan.FromSeconds(5)), Is.False,
                    "Admission must remain protected without waiting for the writer's disposal callback.");
                count = Task.Run(taskStore.GetNumSessions);
                Assert.That(await count.WaitAsync(TimeSpan.FromSeconds(5)), Is.EqualTo(1),
                    "Counting must not wait for the writer's disposal callback.");
            }
            finally
            {
                release.Set();
                Assert.That(await removal.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
                if (access != null)
                    await access.WaitAsync(TimeSpan.FromSeconds(10));
                if (count != null)
                    await count.WaitAsync(TimeSpan.FromSeconds(10));
            }
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
            Assert.That(taskStore.CanAccessKey(key, 0, readOnly: false), Is.True);
            Assert.That(captured.CanAccessKey(key, 0, readOnly: false), Is.False,
                "A captured session must retain usable admission metadata after disposal.");
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task TaskStoreCancellationCanReenterRemovalWithoutDroppingProtection(bool byTarget)
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session), Is.True);
            var captured = session;
            var key = PinnedSpanByte.FromPinnedSpan("task-store-access"u8);
            var nestedRemoval = false;
            var protectedDuringCancellation = false;
            var countDuringCancellation = -1;
            using var registration = GetCancellationToken(captured).Register(() =>
            {
                nestedRemoval = taskStore.TryRemove(captured);
                protectedDuringCancellation = !taskStore.CanAccessKey(key, 0, readOnly: false);
                countDuringCancellation = taskStore.GetNumSessions();
            });

            var removal = Task.Factory.StartNew(() => byTarget
                ? taskStore.TryRemove(captured.GetTargetNodeId)
                : taskStore.TryRemove(captured), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            Assert.That(await removal.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(nestedRemoval, Is.True);
            Assert.That(protectedDuringCancellation, Is.True);
            Assert.That(countDuringCancellation, Is.EqualTo(1));
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
            Assert.That(taskStore.CanAccessKey(key, 0, readOnly: false), Is.True);
        }

        [Test]
        public async Task TaskStoreShutdownDuringRemovalPreservesZeroCount()
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session), Is.True);
            var captured = session;
            using var disposing = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            using var registration = GetCancellationToken(captured).Register(() =>
            {
                disposing.Set();
                release.Wait();
            });
            var removal = Task.Factory.StartNew(() => taskStore.TryRemove(captured), CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
            try
            {
                Assert.That(disposing.Wait(TimeSpan.FromSeconds(5)), Is.True);
                taskStore.Dispose();
                Assert.That(taskStore.GetNumSessions(), Is.Zero);
            }
            finally
            {
                release.Set();
                Assert.That(await removal.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            }
            Assert.That(taskStore.GetNumSessions(), Is.Zero);
        }

        [Test]
        public void TaskStoreRetiredRemovalPreservesReplacement()
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session), Is.True);
            var retired = session;
            Assert.That(taskStore.TryRemove(retired.GetTargetNodeId), Is.True);
            Assert.That(RegisterTask(out session, BatchState.Transmitting), Is.True);

            Assert.That(taskStore.TryRemove(retired), Is.True);
            var key = PinnedSpanByte.FromPinnedSpan("task-store-access"u8);
            Assert.That(taskStore.GetNumSessions(), Is.EqualTo(1));
            Assert.That(taskStore.CanAccessKey(key, 0, readOnly: false), Is.False);
            Assert.That(taskStore.CanAccessKey(key, 0, readOnly: true), Is.True);
        }

        [Test]
        public async Task TaskStoreConcurrentDisposeHasOneCleanupOwner()
        {
            taskStore = new MigrateSessionTaskStore();
            Assert.That(RegisterTask(out session), Is.True);
            var captured = session;
            var slots = (MigrateSession[])typeof(MigrateSessionTaskStore)
                .GetField("sessions", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(taskStore);
            var cleanupCount = 0;
            using var disposing = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            using var registration = GetCancellationToken(captured).Register(() =>
            {
                Interlocked.Increment(ref cleanupCount);
                disposing.Set();
                release.Wait();
            });
            var winner = Task.Factory.StartNew(taskStore.Dispose, CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Task[] others = [];
            try
            {
                Assert.That(disposing.Wait(TimeSpan.FromSeconds(5)), Is.True);
                others = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(taskStore.Dispose,
                    CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
                await Task.WhenAll(others).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.That(winner.IsCompleted, Is.False);
                Assert.That(taskStore.GetNumSessions(), Is.Zero);
                Assert.That(Volatile.Read(ref slots[0]), Is.SameAs(captured),
                    "Later disposers must return without running the winner's table cleanup.");
            }
            finally
            {
                release.Set();
                await winner.WaitAsync(TimeSpan.FromSeconds(10));
                await Task.WhenAll(others).WaitAsync(TimeSpan.FromSeconds(10));
            }
            Assert.That(cleanupCount, Is.EqualTo(1));
            Assert.That(Volatile.Read(ref slots[0]), Is.Null);
        }

        [Test]
        public async Task TaskStoreConcurrentLookupSurvivesReplacementAndShutdown()
        {
            taskStore = new MigrateSessionTaskStore();
            var key = PinnedSpanByte.FromPinnedSpan("task-store-access"u8);
            using var stop = new CancellationTokenSource();
            using var ready = new CountdownEvent(4);
            var readers = new Task[4];
            for (var i = 0; i < readers.Length; i++)
            {
                readers[i] = Task.Factory.StartNew(() =>
                {
                    ready.Signal();
                    while (!stop.IsCancellationRequested)
                    {
                        _ = taskStore.CanAccessKey(key, 0, readOnly: false);
                        _ = taskStore.CanAccessKey(key, 0, readOnly: true);
                        Assert.That(taskStore.GetNumSessions(), Is.InRange(0, 1));
                    }
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            }
            try
            {
                Assert.That(ready.Wait(TimeSpan.FromSeconds(5)), Is.True);
                for (var i = 0; i < 32; i++)
                {
                    Assert.That(RegisterTask(out session), Is.True);
                    Assert.That(taskStore.CanAccessKey(key, 0, readOnly: false), Is.False);
                    Assert.That(i % 2 == 0 ? taskStore.TryRemove(session) : taskStore.TryRemove(session.GetTargetNodeId), Is.True);
                }
                Assert.That(RegisterTask(out session), Is.True);
                taskStore.Dispose();
                Assert.That(taskStore.GetNumSessions(), Is.Zero);
                Assert.That(taskStore.CanAccessKey(key, 0, readOnly: false), Is.True);
                Assert.That(RegisterTask(out session), Is.False);
                Assert.That(taskStore.GetNumSessions(), Is.Zero);
                Assert.That(() => GetOperations(session)[0].EnterWorker(), Throws.TypeOf<ObjectDisposedException>());
            }
            finally
            {
                stop.Cancel();
                await Task.WhenAll(readers).WaitAsync(TimeSpan.FromSeconds(10));
            }
        }

        [Test]
        public void KeysSketchKeepsSingleHashInlineAndBoundsBitmapAfterPromotion()
        {
            CreateOperation(1);
            var bitmapField = typeof(KeysMigrationFilter).GetField("bitmap", BindingFlags.Instance | BindingFlags.NonPublic);
            byte[] GetBitmap() => (byte[])bitmapField.GetValue(BatchProtectionAccess<KeysMigrationFilter>.MembershipFilter(ref operation.BatchProtection));
            var key = PinnedSpanByte.FromPinnedSpan("migration-filter-key"u8);
            var hash = HashUtils.MurmurHash2x64A(key.ReadOnlySpan);
            ProtectKey(operation, key);
            ProtectKey(operation, key);
            Assert.That(GetBitmap(), Is.Null, "A single distinct key must not allocate a bitmap.");
            Assert.That(operation.BatchProtection.Contains(hash), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << 20)), Is.False);

            var secondKey = PinnedSpanByte.FromPinnedSpan("another-filter-key"u8);
            var secondHash = HashUtils.MurmurHash2x64A(secondKey.ReadOnlySpan);
            ProtectKey(operation, secondKey);
            var bitmap = GetBitmap();
            Assert.That(bitmap, Has.Length.EqualTo(128 * 1024));
            Assert.That(operation.BatchProtection.Contains(hash), Is.True);
            Assert.That(operation.BatchProtection.Contains(secondHash), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << 20)), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << 52)), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << 19)), Is.False);
            Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << 51)), Is.False);

            ClearProtection(operation);
            Assert.That(operation.BatchProtection.Contains(hash), Is.False);
            Assert.That(operation.BatchProtection.Contains(secondHash), Is.False);
            ProtectKey(operation, key);
            Assert.That(operation.BatchProtection.Contains(hash), Is.True);
            Assert.That(operation.BatchProtection.Contains(secondHash), Is.False);
            Assert.That(GetBitmap(), Is.SameAs(bitmap));
        }

        [Test]
        public void KeysFilterRetainsZeroHashAcrossPromotionAndClear()
        {
            var filter = new KeysMigrationFilter();
            Assert.That(filter.Contains(0), Is.False);
            filter.Add([]);
            Assert.That(filter.Contains(0), Is.True);
            filter.Add("second-key"u8);
            Assert.That(filter.Contains(0), Is.True);
            Assert.That(filter.Contains(HashUtils.MurmurHash2x64A("second-key"u8)), Is.True);
            filter.Clear();
            Assert.That(filter.Contains(0), Is.False);
            filter.Add([]);
            Assert.That(filter.Contains(0), Is.True);
            Assert.That(filter.Contains(HashUtils.MurmurHash2x64A("second-key"u8)), Is.False);
        }

        [Test]
        public void KeysSketchPreservesNamespaceCapacityAndSeededMembership()
        {
            var batchProtection = new CollectionBasedBatchProtection<KeysMigrationFilter>(new());
            var batch = new ArgSliceVector();
            var key = PinnedSpanByte.FromPinnedSpan("vector-index-key"u8);
            Assert.That(batch.TryAddItem(key.ReadOnlySpan), Is.True);
            for (var i = 0; i < 1025; i++)
                Assert.That(batch.TryAddItem([7], BitConverter.GetBytes(i)), Is.True);
            batchProtection.Prepare(new CollectedBatch(batch));
            var seededHash = HashUtils.MurmurHash2x64A(BitConverter.GetBytes(1024), seed: 7);
            Assert.That(batchProtection.Contains(seededHash), Is.True);
            Assert.That(batchProtection.Contains(HashUtils.MurmurHash2x64A(key.ReadOnlySpan)), Is.True);
            Assert.That(batch.Count, Is.EqualTo(1026));

            batch.Clear();
            batchProtection.Prepare(new CollectedBatch(batch));
            Assert.That(batchProtection.Contains(seededHash), Is.False);
            Assert.That(batch.TryAddItem([7], "new-namespaced-key"u8), Is.True);
            batchProtection.Prepare(new CollectedBatch(batch));
            Assert.That(batchProtection.Contains(HashUtils.MurmurHash2x64A("new-namespaced-key"u8, seed: 7)), Is.True);
            Assert.That(batchProtection.Contains(seededHash), Is.False);
        }

        [TestCase(1024, 16)]
        [TestCase(1025, 32)]
        [TestCase(4096, 64)]
        [TestCase(4097, 128)]
        [TestCase(8192, 128)]
        [TestCase(16384, 256)]
        [TestCase(32768, 512)]
        [TestCase(65536, 1024)]
        [TestCase(131072, 2048)]
        [TestCase(262143, 4096)]
        public void ConfiguredBatchSizeTargets64KeysPerBloomBucket(int keySendBatchSize, int bucketCount)
        {
            provider.serverOptions.ParallelMigrateTaskCount = 1;
            provider.serverOptions.MigrateKeySendBatchSize = keySendBatchSize;
            var nodeId = provider.clusterManager.CurrentConfig.LocalNodeId;
            session = new MigrateSession(null, provider, "127.0.0.1", ClusterTestContext.Port,
                nodeId, null, null, nodeId, false, false, 10000, [0], null, TransferOption.SLOTS);
            var operation = GetSlotOperations(session)[0];
            ReadOnlySpan<byte> key = "migration-filter-key"u8;
            Assert.That(TryProtectBatchKey(operation, key), Is.True);
            var hash = HashUtils.MurmurHash2x64A(key);
            Assert.That(operation.BatchProtection.Contains(hash), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (uint)bucketCount), Is.True);
            Assert.That(operation.BatchProtection.Contains(hash ^ (uint)(bucketCount >> 1)), Is.False);
            for (var i = 0; i < 3; i++)
            {
                var shift = 16 + i * 16;
                Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << (shift + 14))), Is.True);
                Assert.That(operation.BatchProtection.Contains(hash ^ (1UL << (shift + 13))), Is.False);
            }
            ClearProtection(operation);
            Assert.That(operation.BatchProtection.Contains(hash), Is.False);
        }

        [Test]
        public void BucketedFilterRequiresEveryPosition([Values(1, 16, 65536)] int bucketCount, [Values(1, 2, 3, 4)] int hashCount)
        {
            var filter = new BucketedBloomFilter(bucketCount, bfSize: 64, hashCount: hashCount);
            var hash = BucketedFilterHash(bucketCount, hashCount);
            Assert.That(filter.Contains(hash), Is.False);
            filter.Clear();
            filter.Add(hash);
            Assert.That(filter.Contains(hash), Is.True);
            for (var i = 0; i < hashCount; i++)
                Assert.That(filter.Contains(BucketedFilterHash(bucketCount, hashCount, i)), Is.False);
            if (bucketCount > 1)
                Assert.That(filter.Contains(hash ^ 1), Is.False);
            if (bucketCount < BucketedBloomFilter.MaxBucketCount)
                Assert.That(filter.Contains(hash ^ (uint)bucketCount), Is.True);

            filter.Clear();
            Assert.That(filter.Contains(hash), Is.False);
            filter.Add(hash);
            Assert.That(filter.Contains(hash), Is.True);
        }

        [Test]
        public void BucketedFilterClearsLogicallyAndZerosBucketsOnFirstInsertion()
        {
            var filter = new BucketedBloomFilter(bucketCount: 2, bfSize: 64, hashCount: 3);
            const ulong newHash = (1UL << 16) | (1UL << 32) | (1UL << 48);
            filter.Add(0);
            filter.Add(1);
            var bitmap = (byte[])typeof(BucketedBloomFilter)
                .GetField("bitmap", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(filter);
            var previousBitmap = bitmap.ToArray();

            filter.Clear();

            Assert.That(bitmap, Is.EqualTo(previousBitmap), "Logical clearing must not zero bitmap bytes.");
            Assert.That(filter.Contains(0), Is.False);
            Assert.That(filter.Contains(1), Is.False);

            filter.Add(newHash);
            Assert.That(filter.Contains(newHash), Is.True);
            Assert.That(filter.Contains(0), Is.False, "The touched bucket must not retain old bits.");
            Assert.That(filter.Contains(1), Is.False, "Untouched stale buckets remain logically empty.");
            Assert.That(bitmap[8], Is.EqualTo(previousBitmap[8]), "Other buckets must not be physically cleared.");

            filter.Add(1);
            Assert.That(filter.Contains(1), Is.True);
            filter.Add(0);
            Assert.That(filter.Contains(newHash), Is.True, "Subsequent insertions must not reset a current bucket.");
            Assert.That(filter.Contains(0), Is.True);
            filter.Clear();
            filter.Clear();
            filter.Add(0);
            Assert.That(filter.Contains(0), Is.True);
            Assert.That(filter.Contains(newHash), Is.False);
            Assert.That(filter.Contains(1), Is.False);
        }

        [Test]
        public void BucketedFilterGenerationWrapDoesNotResurrectOldMembership()
        {
            var filter = new BucketedBloomFilter(bucketCount: 2, bfSize: 64, hashCount: 3);
            filter.Add(0);
            filter.Clear();
            filter.Add(0);
            object boxedFilter = filter;
            typeof(BucketedBloomFilter)
                .GetField("currentGeneration", BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(boxedFilter, uint.MaxValue);
            filter = (BucketedBloomFilter)boxedFilter;
            filter.Add(1);

            filter.Clear();

            Assert.That(filter.Contains(0), Is.False, "Restarting at generation one must invalidate its old tags.");
            Assert.That(filter.Contains(1), Is.False);
            const ulong newHash = (1UL << 16) | (1UL << 32) | (1UL << 48);
            filter.Add(newHash);
            Assert.That(filter.Contains(newHash), Is.True);
            Assert.That(filter.Contains(0), Is.False, "Reusing a bucket after wraparound must clear its old bits.");
            filter.Clear();
            filter.Add(0);
            Assert.That(filter.Contains(newHash), Is.False);
            Assert.That(filter.Contains(0), Is.True);
        }

        [TestCase(0u)]
        [TestCase(7u)]
        [TestCase(uint.MaxValue)]
        public void BucketedFilterKeyAndHashOverloadsShareMembership(uint seed)
        {
            var filter = new BucketedBloomFilter(batchSize: 1024);
            ReadOnlySpan<byte> key = "migration-filter-key"u8;
            var hash = HashUtils.MurmurHash2x64A(key, seed);
            Assert.That(filter.Contains(key, seed), Is.False);

            filter.Add(key, seed);
            Assert.That(filter.Contains(key, seed), Is.True);
            Assert.That(filter.Contains(hash), Is.True);
            Assert.That(filter.Contains(key, seed ^ 1), Is.False);

            filter.Clear();
            filter.Add(hash);
            Assert.That(filter.Contains(key, seed), Is.True);
        }

        [TestCase(0)]
        [TestCase(-1)]
        [TestCase(4194305)]
        [TestCase(int.MaxValue)]
        public void BucketedFilterRejectsUnsupportedBatchSize(int batchSize)
        {
            Assert.That(() => new BucketedBloomFilter(batchSize),
                Throws.TypeOf<ArgumentOutOfRangeException>());
        }

        static ulong BucketedFilterHash(int bucketCount, int hashCount, int changedHash = -1)
        {
            var hashBits = 48 / hashCount;
            var hash = (ulong)(bucketCount - 1);
            for (var i = 0; i < hashCount; i++)
                hash |= (ulong)(i == changedHash ? i + 1 : 63 - i) << (16 + i * hashBits);
            return hash;
        }

        [TestCase(0, 64, 2)]
        [TestCase(-64, 64, 2)]
        [TestCase(3, 64, 2)]
        [TestCase(131072, 64, 2)]
        [TestCase(1, 0, 2)]
        [TestCase(1, -64, 2)]
        [TestCase(1, 3, 2)]
        [TestCase(1, 131072, 2)]
        [TestCase(1, 64, 0)]
        [TestCase(1, 64, 49)]
        [TestCase(65536, 65536, 4)]
        public void BucketedFilterRejectsInvalidConfiguration(int bucketCount, int bfSize, int hashCount)
        {
            Assert.That(() => new BucketedBloomFilter(bucketCount, bfSize, hashCount),
                Throws.InstanceOf<ArgumentException>());
        }

        [TestCase(1, 1, 48)]
        [TestCase(4, 4, 3)]
        public void BucketedFilterSupportsSubByteBitmaps(int bucketCount, int bfSize, int hashCount)
        {
            var filter = new BucketedBloomFilter(bucketCount, bfSize, hashCount);
            filter.Add(ulong.MaxValue);
            Assert.That(filter.Contains(ulong.MaxValue), Is.True);
            filter.Clear();
            Assert.That(filter.Contains(ulong.MaxValue), Is.False);
        }

        [Test]
        public void BucketedFilterRetainsAllInsertedHashes()
        {
            var filter = new BucketedBloomFilter(bucketCount: 1 << 16, bfSize: 16, hashCount: 3);
            var hashes = new ulong[4096];
            var random = new Random(42);
            Span<byte> bytes = stackalloc byte[sizeof(ulong)];
            for (var i = 0; i < hashes.Length; i++)
            {
                random.NextBytes(bytes);
                hashes[i] = i switch { 0 => 0, 1 => ulong.MaxValue, _ => BinaryPrimitives.ReadUInt64LittleEndian(bytes) };
                filter.Add(hashes[i]);
            }
            Assert.That(hashes.All(filter.Contains), Is.True);
            filter.Clear();
            Assert.That(hashes.All(hash => !filter.Contains(hash)), Is.True);
        }

        [Test]
        public void BucketedFilterSupportsMaximumDimensions()
        {
            var filter = new BucketedBloomFilter(bucketCount: 1 << 16, bfSize: 1 << 16, hashCount: 3);
            filter.Add(0);
            filter.Add(ulong.MaxValue);
            Assert.That(filter.Contains(0), Is.True);
            Assert.That(filter.Contains(ulong.MaxValue), Is.True);
            Assert.That(filter.Contains(0xffff000000000001), Is.False);
            filter.Clear();
            Assert.That(filter.Contains(0), Is.False);
            Assert.That(filter.Contains(ulong.MaxValue), Is.False);
        }

        [TestCase(0, 1, 2)]
        [TestCase(1, 1, 2)]
        [TestCase(4, 1, 2)]
        [TestCase(0, 65536, 3)]
        [TestCase(1, 65536, 3)]
        [TestCase(4, 65536, 3)]
        public void SketchMembershipRequiresEveryPosition(int namespaceLength, int bucketCount, int hashCount)
        {
            var batchProtection = new CollectionBasedBatchProtection<BucketedBloomFilter>(new(bucketCount: bucketCount, bfSize: 64, hashCount: hashCount));
            var batch = new ArgSliceVector();
            ReadOnlySpan<byte> key = "migration-filter-key"u8;
            ulong hash;
            if (namespaceLength == 0)
            {
                Assert.That(batch.TryAddItem(key), Is.True);
                hash = HashUtils.MurmurHash2x64A(key);
            }
            else
            {
                var ns = new byte[namespaceLength];
                ns[0] = 7;
                Assert.That(batch.TryAddItem(ns, key), Is.True);
                hash = HashUtils.MurmurHash2x64A(key, seed: (uint)VectorManager.ExtractContextFromNamespaces(ns));
            }
            batchProtection.Prepare(new CollectedBatch(batch));
            AssertMembership(ref batchProtection, hash, hashCount);
        }

        [TestCase(1, 2)]
        [TestCase(65536, 3)]
        public void ExplicitKeysSketchRequiresEveryPosition(int bucketCount, int hashCount)
        {
            var batchProtection = new CollectionBasedBatchProtection<BucketedBloomFilter>(new(bucketCount: bucketCount, bfSize: 64, hashCount: hashCount));
            var key = PinnedSpanByte.FromPinnedSpan("migration-filter-key"u8);
            var keys = new ArgSliceVector();
            Assert.That(keys.TryAddItem(key.ReadOnlySpan), Is.True);
            batchProtection.Prepare(new CollectedBatch(keys));
            AssertMembership(ref batchProtection, HashUtils.MurmurHash2x64A(key.ReadOnlySpan), hashCount);
        }

        [Test]
        public void CollectedBatchRebuildsProtection([Values(0, 1, 4)] int namespaceLength, [Values] bool bucketed)
        {
            var bucketCount = bucketed ? 1 << 16 : 1;
            var hashCount = bucketed ? 3 : 2;
            var batchProtection = new CollectionBasedBatchProtection<BucketedBloomFilter>(new(bucketCount: bucketCount, bfSize: 64, hashCount: hashCount));
            var batch = new ArgSliceVector();
            Assert.That(batch.TryAddItem("previous-filter-key"u8), Is.True);
            batchProtection.Prepare(new CollectedBatch(batch));
            var previousHash = HashUtils.MurmurHash2x64A("previous-filter-key"u8);
            batchProtection.PublishStateTransition(BatchState.Transmitting);
            batchProtection.PublishStateTransition(BatchState.Deleting);
            batchProtection.PublishStateTransition(BatchState.Committed);
            batch.Clear();

            ReadOnlySpan<byte> key = "migration-filter-key"u8;
            ulong hash;
            if (namespaceLength == 0)
            {
                Assert.That(batch.TryAddItem(key), Is.True);
                hash = HashUtils.MurmurHash2x64A(key);
            }
            else
            {
                var ns = new byte[namespaceLength];
                ns[0] = 7;
                Assert.That(batch.TryAddItem(ns, key), Is.True);
                hash = HashUtils.MurmurHash2x64A(key, seed: (uint)VectorManager.ExtractContextFromNamespaces(ns));
            }

            batchProtection.Prepare(new CollectedBatch(batch));
            Assert.That(batchProtection.State, Is.EqualTo(BatchState.Idle));
            Assert.That(batch.Count, Is.EqualTo(1));
            Assert.That(batchProtection.Contains(previousHash), Is.False);
            AssertMembership(ref batchProtection, hash, hashCount);
        }

        [Test]
        public void RetiredBatchAllowsAccessAndClearsMembershipBeforeReuse()
        {
            var operations = CreateSlotOperations();
            var worker = operations[0];
            var key = PinnedSpanByte.FromPinnedSpan("migration-access-key"u8);
            var hash = HashUtils.MurmurHash2x64A(key.ReadOnlySpan);
            Assert.That(worker.BatchKeys.TryAddItem(key.ReadOnlySpan), Is.True);
            worker.PrepareBatch();
            worker.PublishStateTransition(BatchState.Transmitting);
            worker.PublishStateTransition(BatchState.Deleting);
            Assert.That(session.CanAccessKey(key, 0, readOnly: false), Is.False);

            // Retire the batch as a worker does after its last batch.
            worker.BatchKeys.Clear();
            worker.PublishStateTransition(BatchState.Idle);

            Assert.That(worker.BatchKeys.IsEmpty, Is.True);
            Assert.That(worker.BatchProtection.Contains(hash), Is.True, "Retirement retains the physical bitmap.");
            Assert.That(worker.State, Is.EqualTo(BatchState.Idle));
            Assert.That(session.CanAccessKey(key, 0, readOnly: false), Is.True);
            Assert.That(session.CanAccessKey(key, 0, readOnly: true), Is.True);

            Assert.That(worker.BatchKeys.TryAddItem("next-filter-key"u8), Is.True);
            worker.PrepareBatch();
            worker.PublishStateTransition(BatchState.Transmitting);
            worker.PublishStateTransition(BatchState.Deleting);
            Assert.That(worker.BatchProtection.Contains(hash), Is.False, "Rebuilding removes retired membership.");
            var nextHash = HashUtils.MurmurHash2x64A("next-filter-key"u8);
            Assert.That(worker.BatchProtection.Contains(nextHash), Is.True);
            Assert.That(worker.State, Is.EqualTo(BatchState.Deleting));
        }

        static void AssertMembership(ref CollectionBasedBatchProtection<BucketedBloomFilter> batchProtection, ulong hash, int hashCount = 2)
        {
            var hashBits = 48 / hashCount;
            var positions = Enumerable.Range(0, hashCount)
                .Select(i => (int)(hash >> (16 + i * hashBits)) & 63).ToArray();
            var missing = Enumerable.Range(0, 64).First(bit => !positions.Contains(bit));

            ForceState(ref batchProtection, BatchState.Deleting);
            Assert.That(batchProtection.Contains(hash), Is.True);
            Assert.That(batchProtection.State, Is.EqualTo(BatchState.Deleting));
            for (var i = 0; i < hashCount; i++)
            {
                var shift = 16 + i * hashBits;
                var absent = (hash & ~(63UL << shift)) | ((ulong)missing << shift);
                Assert.That(batchProtection.Contains(absent), Is.False);
            }

            ForceState(ref batchProtection, BatchState.Idle);
            batchProtection.Prepare(new CollectedBatch(new ArgSliceVector()));
            Assert.That(batchProtection.Contains(hash), Is.False);
            Assert.That(batchProtection.State, Is.EqualTo(BatchState.Idle));
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task KeysEpochBarrierReleasesAndRestoresCaller(bool cancel)
        {
            using var callerConnection = new TcpClient();
            using var readerConnection = new TcpClient();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            using var cancellation = new CancellationTokenSource();
            var caller = await CreateClusterSessionAsync(callerConnection, deadline.Token);
            var reader = await CreateClusterSessionAsync(readerConnection, deadline.Token, caller);
            Task<bool> barrier = null;
            try
            {
                caller.AcquireCurrentEpoch();
                reader.AcquireCurrentEpoch();
                barrier = caller.UnsafeBumpAndWaitForEpochTransitionAsync(cancellation.Token).AsTask();
                Assert.That(caller.LocalCurrentEpoch, Is.Zero);
                Assert.That(barrier.IsCompleted, Is.False);
                if (cancel)
                    cancellation.Cancel();
                else
                    reader.ReleaseCurrentEpoch();

                Assert.That(await barrier.WaitAsync(deadline.Token), Is.EqualTo(!cancel));
                Assert.That(caller.LocalCurrentEpoch, Is.EqualTo(provider.garnetEpoch.GetCurrentEpoch()));
            }
            finally
            {
                cancellation.Cancel();
                reader.ReleaseCurrentEpoch();
                try
                {
                    if (barrier != null)
                        await barrier.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    caller.ReleaseCurrentEpoch();
                }
            }
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task KeysMigrationAbortsWhenBarrierCancelled(bool deleting)
        {
            using var connection = new TcpClient();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var reader = await CreateClusterSessionAsync(connection, deadline.Token);
            var caller = new ClusterSession(provider, null, null, null, null, default, default, default, null);
            CreateKeysMigration(caller);
            var key = operation.Keys[0].Item1;
            Assert.That(operation.LocalSession.BasicGarnetApi.SET(key, PinnedSpanByte.FromPinnedSpan("value"u8)), Is.EqualTo(GarnetStatus.OK));
            operation.Keys[0] = (key, true);
            if (deleting)
                operation.PublishStateTransition(BatchState.Transmitting);
            var cancellation = GetCancellationSource(session);
            Task<bool> migrate = null;
            try
            {
                caller.AcquireCurrentEpoch();
                reader.AcquireCurrentEpoch();
                migrate = deleting
                    ? (Task<bool>)typeof(MigrateSession).GetMethod("DeleteKeysAsync", BindingFlags.Instance | BindingFlags.NonPublic).Invoke(session, null)
                    : session.MigrateKeysAsync();
                Assert.That(() => operation.State,
                    Is.EqualTo(deleting ? BatchState.Deleting : BatchState.Transmitting).After(5_000, 10));
                Assert.That(() => provider.garnetEpoch.GetCurrentEpoch(),
                    Is.GreaterThan(reader.LocalCurrentEpoch).After(5_000, 10));
                Assert.That(migrate.IsCompleted, Is.False);
                cancellation.Cancel();

                Assert.That(await migrate.WaitAsync(deadline.Token), Is.False);
                Assert.That(reader.LocalCurrentEpoch, Is.Not.Zero, "Cancellation must not wait for the other reader to drain.");
                Assert.That(caller.LocalCurrentEpoch, Is.Not.Zero, "The command session must reacquire its epoch.");
                Assert.That(operation.LocalSession.BasicGarnetApi.EXISTS(key), Is.EqualTo(GarnetStatus.OK));
            }
            finally
            {
                cancellation.Cancel();
                reader.ReleaseCurrentEpoch();
                try
                {
                    if (migrate != null)
                        await migrate.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    caller.ReleaseCurrentEpoch();
                }
            }
        }

        [Test]
        public void KeysDeletionHonorsCancellationWhenBarrierIsAlreadyQuiesced()
        {
            var caller = new ClusterSession(provider, null, null, null, null, default, default, default, null);
            CreateKeysMigration(caller);
            var key = operation.Keys[0].Item1;
            Assert.That(operation.LocalSession.BasicGarnetApi.SET(key, PinnedSpanByte.FromPinnedSpan("value"u8)), Is.EqualTo(GarnetStatus.OK));
            operation.Keys[0] = (key, true);
            operation.PublishStateTransition(BatchState.Transmitting);
            GetCancellationSource(session).Cancel();
            try
            {
                Assert.ThrowsAsync<OperationCanceledException>(() => (Task<bool>)typeof(MigrateSession)
                    .GetMethod("DeleteKeysAsync", BindingFlags.Instance | BindingFlags.NonPublic).Invoke(session, null));
                Assert.That(operation.LocalSession.BasicGarnetApi.EXISTS(key), Is.EqualTo(GarnetStatus.OK));
                Assert.That(caller.LocalCurrentEpoch, Is.Not.Zero);
            }
            finally
            {
                caller.ReleaseCurrentEpoch();
            }
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task KeysMigrationReportsCancellationOrDisposalAsFailure(bool dispose)
        {
            CreateOperation(1);
            if (dispose)
                session.Dispose();
            else
                GetCancellationSource(session).Cancel();

            Assert.That(await session.MigrateKeysAsync().WaitAsync(TimeSpan.FromSeconds(5)), Is.False);
        }

#if DEBUG
        [TestCase(false)]
        [TestCase(true)]
        public async Task RangeIndexBatchAbortsWhenBarrierFails(bool deleting)
        {
            var operations = CreateSlotOperations();
            using var connection = new TcpClient();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var reader = await CreateClusterSessionAsync(connection, deadline.Token);
            var cancellation = GetCancellationSource(session);
            const ExceptionInjectionType pause = ExceptionInjectionType.RangeIndex_Migration_After_Transmitting;
            Task<bool> migrate = null;
            try
            {
                if (deleting)
                    ExceptionInjectionHelper.EnableException(pause);
                else
                    reader.AcquireCurrentEpoch();

                // An empty batch isolates the two barriers without snapshot or network transfer work.
                migrate = (Task<bool>)typeof(MigrateSession)
                    .GetMethod("MigrateRangeIndexKeysAsync", BindingFlags.Instance | BindingFlags.NonPublic)
                    .Invoke(session, [operations[0], Array.Empty<byte[]>(), cancellation.Token]);
                if (deleting)
                {
                    Assert.That(() => ExceptionInjectionHelper.IsEnabled(pause), Is.False.After(5_000, 10));
                    reader.AcquireCurrentEpoch();
                    ExceptionInjectionHelper.EnableException(pause);
                }

                Assert.That(() => operations[0].State,
                    Is.EqualTo(deleting ? BatchState.Deleting : BatchState.Transmitting).After(5_000, 10));
                Assert.That(() => provider.garnetEpoch.GetCurrentEpoch(),
                    Is.GreaterThan(reader.LocalCurrentEpoch).After(5_000, 10));
                Assert.That(migrate.IsCompleted, Is.False);
                cancellation.Cancel();

                Assert.That(await migrate.WaitAsync(deadline.Token), Is.False);
                Assert.That(reader.LocalCurrentEpoch, Is.Not.Zero, "The reader has not drained.");
                Assert.That(operations[0].BatchKeys.IsEmpty, Is.True);
            }
            finally
            {
                ExceptionInjectionHelper.SuspendParking();
                ExceptionInjectionHelper.DisableException(pause);
                cancellation.Cancel();
                reader.ReleaseCurrentEpoch();
                try
                {
                    if (migrate != null)
                        await migrate.WaitAsync(deadline.Token);
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }
        }

        [Test]
        public async Task RangeIndexBatchRejectsIncompleteProtection()
        {
            var operations = CreateSlotOperations();
            var keys = Enumerable.Range(0, 1124)
                .Select(index => Encoding.ASCII.GetBytes($"range-index-{index}"))
                .ToHashSet(ByteArrayComparer.Instance);
            using var injection = ExceptionInjectionHelper.EnabledScope(ExceptionInjectionType.RangeIndex_Migration_Before_Transmitting);
            var migrate = (Task<bool>)typeof(MigrateSession)
                .GetMethod("MigrateRangeIndexKeysAsync", BindingFlags.Instance | BindingFlags.NonPublic)
                .Invoke(session, [operations[0], keys, CancellationToken.None]);

            Assert.That(await migrate.WaitAsync(TimeSpan.FromSeconds(5)), Is.False);
            Assert.That(operations[0].BatchKeys.IsEmpty, Is.True);
            Assert.That(operations[0].State, Is.EqualTo(BatchState.Idle));
        }
#endif

        [TestCase(BatchState.Idle, BatchState.Deleting, true, false)]
        [TestCase(BatchState.Committed, BatchState.Transmitting, false, false)]
        [TestCase(BatchState.Transmitting, BatchState.Deleting, true, false)]
        [TestCase(BatchState.Transmitting, BatchState.Committed, true, true)]
        public void AccessChecksPreserveProtectionAcrossSketchSizes(BatchState first, BatchState second, bool readOnly, bool expected)
        {
            var operations = CreateSlotOperations();
            var key = PinnedSpanByte.FromPinnedSpan("migration-access-key"u8);
            ProtectKey(operations[0], key);
            ForceState(ref operations[0].BatchProtection, first);
            ProtectKey(operations[1], key);
            ForceState(ref operations[1].BatchProtection, second);

            Assert.That(session.CanAccessKey(key, 0, readOnly), Is.EqualTo(expected));
        }

        [TestCase(BatchState.Transmitting)]
        [TestCase(BatchState.Deleting)]
        public void WriteDenialStopsBeforeLaterWorkers(BatchState state)
        {
            var operations = CreateSlotOperations();
            var key = PinnedSpanByte.FromPinnedSpan("migration-access-key"u8);
            ProtectKey(operations[0], key);
            ForceState(ref operations[0].BatchProtection, state);
            ProtectKey(operations[1], key);
            // An invalid trailing state makes an unnecessary probe observable.
            ForceState(ref operations[1].BatchProtection, (BatchState)byte.MaxValue);

            Assert.That(session.CanAccessKey(key, 0, readOnly: false), Is.False);
        }

        [TestCase(BatchState.Idle, false, true, KeyAccess.Ok)]
        [TestCase(BatchState.Idle, false, false, KeyAccess.Ask)]
        [TestCase(BatchState.Transmitting, true, true, KeyAccess.Ok)]
        [TestCase(BatchState.Transmitting, true, false, KeyAccess.Ask)]
        [TestCase(BatchState.Transmitting, false, true, KeyAccess.Wait)]
        [TestCase(BatchState.Transmitting, false, false, KeyAccess.Wait)]
        [TestCase(BatchState.Deleting, true, true, KeyAccess.Wait)]
        [TestCase(BatchState.Deleting, true, false, KeyAccess.Wait)]
        [TestCase(BatchState.Deleting, false, true, KeyAccess.Wait)]
        [TestCase(BatchState.Committed, false, true, KeyAccess.Ok)]
        [TestCase(BatchState.Committed, false, false, KeyAccess.Ask)]
        public unsafe void CollectionBasedPolicyChecksProtectionBeforeExistence(BatchState state, bool readOnly, bool exists, KeyAccess expected)
        {
            CreateOperation(1);
            using var local = new LocalServerSession(provider.storeWrapper);
            var protectedKey = PinnedSpanByte.FromPinnedSpan("policy-protected-key"u8);
            var otherKey = PinnedSpanByte.FromPinnedSpan("policy-other-key"u8);
            if (exists)
            {
                fixed (byte* value = "value"u8)
                {
                    Assert.That(local.BasicGarnetApi.SET(protectedKey, PinnedSpanByte.FromPinnedPointer(value, 5)), Is.EqualTo(GarnetStatus.OK));
                    Assert.That(local.BasicGarnetApi.SET(otherKey, PinnedSpanByte.FromPinnedPointer(value, 5)), Is.EqualTo(GarnetStatus.OK));
                }
            }
            ProtectKey(operation, protectedKey);
            ForceState(ref operation.BatchProtection, state);

            var policy = new CollectionBasedKeyProtectionPolicy(ref local.BasicGarnetApi);
            var byExistence = exists ? KeyAccess.Ok : KeyAccess.Ask;
            Assert.That(policy.CanOperateOnKey(session, protectedKey, 0, readOnly), Is.EqualTo(expected));
            // Keys outside the published batch, or outside the migrating slots, fall through to the existence check.
            Assert.That(policy.CanOperateOnKey(session, otherKey, 0, readOnly), Is.EqualTo(byExistence));
            Assert.That(policy.CanOperateOnKey(session, protectedKey, 1, readOnly), Is.EqualTo(byExistence));
            // Without a migration the policy decides by existence alone.
            Assert.That(policy.CanOperateOnKey(null, protectedKey, 0, readOnly), Is.EqualTo(byExistence));
        }

        [TestCase(-1, false)]
        [TestCase(0, false)]
        [TestCase(1, false)]
        [TestCase(-1, true)]
        [TestCase(0, true)]
        [TestCase(1, true)]
        public void InlineSerializationUsesBorrowedBuffer(int capacityDelta, bool evict)
        {
            CreateOperation(3);
            var api = operation.LocalSession.BasicGarnetApi;
            var key = PinnedSpanByte.FromPinnedSpan("inline-serialization"u8);
            var initialValue = GC.AllocateArray<byte>(512, pinned: true);
            initialValue.AsSpan().Fill((byte)'a');
            Assert.That(api.SET(key, PinnedSpanByte.FromPinnedSpan(initialValue)), Is.EqualTo(GarnetStatus.OK));
            Assert.That(api.SET(key, PinnedSpanByte.FromPinnedSpan("short-value"u8)), Is.EqualTo(GarnetStatus.OK));
            if (evict)
            {
                var log = provider.storeWrapper.store.Log;
                log.FlushAndEvict(wait: true);
                Assert.That(log.HeadAddress, Is.EqualTo(log.TailAddress));
            }

            var input = new UnifiedInput(RespCommand.MIGRATE);
            var output = new UnifiedOutput();
            try
            {
                Assert.That(api.Read_UnifiedStore(key, ref input, ref output), Is.EqualTo(GarnetStatus.OK));
                var length = output.Accumulator.InlineLength;
                var expected = output.SpanByteAndMemory.Memory.Memory.Span[..length].ToArray();
                var owner = output.SpanByteAndMemory.Memory;
                var capacity = sizeof(int) + length + capacityDelta;
                var destination = GC.AllocateArray<byte>(capacity + 2, pinned: true);
                destination.AsSpan().Fill(0xCC);
                output.SpanByteAndMemory.SpanByte = PinnedSpanByte.FromPinnedSpan(destination.AsSpan(1, capacity));

                Assert.That(api.Read_UnifiedStore(key, ref input, ref output), Is.EqualTo(GarnetStatus.OK));
                Assert.That(output.Accumulator.IsEmpty, Is.True);
                Assert.That(output.SpanByteAndMemory.Memory, Is.SameAs(owner), "Borrowing must retain the reusable heap owner.");
                Assert.That(output.SpanByteAndMemory.IsSpanByte, Is.EqualTo(capacityDelta >= 0));
                if (capacityDelta >= 0)
                {
                    Assert.That(BinaryPrimitives.ReadInt32LittleEndian(destination.AsSpan(1)), Is.EqualTo(length));
                    Assert.That(destination.AsSpan(1 + sizeof(int), length).ToArray(), Is.EqualTo(expected));
                }
                else
                {
                    Assert.That(destination, Is.All.EqualTo(0xCC));
                    Assert.That(output.SpanByteAndMemory.Memory.Memory.Span[..length].ToArray(), Is.EqualTo(expected));
                }
                Assert.That(destination[0], Is.EqualTo(0xCC));
                Assert.That(destination[^1], Is.EqualTo(0xCC));
            }
            finally
            {
                output.Dispose();
                GC.KeepAlive(initialValue);
            }
        }

        [Test]
        public void BorrowedSerializationFallsBackForOverflowThenReturnsInline()
        {
            CreateOperation(3);
            var api = operation.LocalSession.BasicGarnetApi;
            var key = PinnedSpanByte.FromPinnedSpan("serialization-transition"u8);
            var destination = GC.AllocateArray<byte>(1024, pinned: true);
            var overflow = GC.AllocateArray<byte>(32768, pinned: true);
            overflow.AsSpan().Fill((byte)'v');
            var input = new UnifiedInput(RespCommand.MIGRATE);
            var output = new UnifiedOutput();
            try
            {
                for (var i = 0; i < 3; i++)
                {
                    var value = i == 1 ? PinnedSpanByte.FromPinnedSpan(overflow) : PinnedSpanByte.FromPinnedSpan("inline"u8);
                    Assert.That(api.SET(key, value), Is.EqualTo(GarnetStatus.OK));
                    var owner = output.SpanByteAndMemory.Memory;
                    output.SpanByteAndMemory.SpanByte = PinnedSpanByte.FromPinnedSpan(destination);
                    Assert.That(api.Read_UnifiedStore(key, ref input, ref output), Is.EqualTo(GarnetStatus.OK));
                    Assert.That(output.SpanByteAndMemory.IsSpanByte, Is.EqualTo(i != 1));
                    Assert.That(output.Accumulator.IsEmpty, Is.EqualTo(i != 1));
                    if (i == 0)
                        Assert.That(output.SpanByteAndMemory.Memory, Is.Null, "The inline fast path needs no staging allocation.");
                    if (i == 2)
                        Assert.That(output.SpanByteAndMemory.Memory, Is.SameAs(owner));
                }
            }
            finally
            {
                output.Dispose();
                GC.KeepAlive(overflow);
                GC.KeepAlive(destination);
            }
        }

        [TestCase(8)]
        [TestCase(64)]
        [TestCase(256)]
        [TestCase(1024)]
        [Explicit("Diagnostic allocation measurements; excludes per-read epoch entry, exit, and draining.")]
        public void MeasureResidentInlineSerialization(int valueLength)
        {
            const int Iterations = 100_000;
            CreateOperation(3);
            var api = operation.LocalSession.BasicGarnetApi;
            var key = PinnedSpanByte.FromPinnedSpan("allocation-serialization"u8);
            var value = GC.AllocateArray<byte>(valueLength, pinned: true);
            value.AsSpan().Fill((byte)'v');
            Assert.That(api.SET(key, PinnedSpanByte.FromPinnedSpan(value)), Is.EqualTo(GarnetStatus.OK));
            var destination = GC.AllocateArray<byte>(valueLength + 512, pinned: true);
            var destinationSlice = PinnedSpanByte.FromPinnedSpan(destination);
            var input = new UnifiedInput(RespCommand.MIGRATE);
            var output = new UnifiedOutput();
            try
            {
                var (allocated, successful) = Task.Factory.StartNew(() =>
                {
                    var storageSession = operation.LocalSession.storageSession;
                    var unsafeContext = storageSession.unifiedBasicContext.Session.UnsafeContext;
                    // Isolate resident serialization from epoch entry, exit, and drain-list work.
                    unsafeContext.BeginUnsafe();
                    try
                    {
                        for (var i = 0; i < 10_000; i++)
                        {
                            output.SpanByteAndMemory.SpanByte = destinationSlice;
                            _ = storageSession.Read_UnifiedStore(key.ReadOnlySpan, ref input, ref output, ref unsafeContext);
                        }

                        var completed = 0;
                        var before = GC.GetAllocatedBytesForCurrentThread();
                        for (var i = 0; i < Iterations; i++)
                        {
                            output.SpanByteAndMemory.SpanByte = destinationSlice;
                            if (storageSession.Read_UnifiedStore(key.ReadOnlySpan, ref input, ref output, ref unsafeContext) == GarnetStatus.OK)
                                completed++;
                        }
                        return (GC.GetAllocatedBytesForCurrentThread() - before, completed);
                    }
                    finally
                    {
                        unsafeContext.EndUnsafe();
                    }
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).GetAwaiter().GetResult();
                Assert.That(successful, Is.EqualTo(Iterations));
                Assert.That(output.SpanByteAndMemory.IsSpanByte, Is.True);
                Assert.That(output.SpanByteAndMemory.Memory, Is.Null);
                TestContext.Out.WriteLine($"{valueLength}-byte resident values: {allocated} allocated bytes/{Iterations} serializations");
            }
            finally
            {
                output.Dispose();
                GC.KeepAlive(value);
                GC.KeepAlive(destination);
            }
        }

        [Test]
        public void CancellationCallbackFailureStillDisposesMigrationResources()
        {
            CreateOperation(3);
            var client = operation.Client;
            using var registration = GetCancellationToken(session).Register(() => throw new InvalidOperationException("Cancellation callback failure"));

            Assert.Throws<AggregateException>(() => session.Dispose());
            Assert.That(client.Disposed, Is.True);
            Assert.Throws<ObjectDisposedException>(() => operation.EnterWorker());
            Assert.DoesNotThrow(() => session.Dispose());
        }

        [Test]
        public async Task DisposalDuringTransmitRetainsBorrowedBufferUntilWorkerExits()
        {
            CreateOperation(3);
            var client = operation.Client;
            operation.EnterWorker();
            try
            {
                Assert.That(await operation.InitializeAsync(), Is.True);
                client.SetClusterMigrateHeader(provider.clusterManager.CurrentConfig.LocalNodeId, false, false);
                ProtectKey(operation, PinnedSpanByte.FromPinnedSpan("disposal-key"u8));

                Assert.ThrowsAsync<OperationCanceledException>(() => operation.TransmitKeysAsync(_ =>
                {
                    operation.Dispose();
                    operation.Dispose();
                    Assert.That(client.Disposed, Is.False, "An active worker still owns the send buffer.");
                    throw new OperationCanceledException();
                }));

                Assert.That(client.Disposed, Is.False, "Returning from a batch must not end the worker's lifetime.");
                Assert.That(client.GetRecordSerializationBuffer().IsValid, Is.True);
            }
            finally
            {
                operation.ExitWorker();
            }

            Assert.That(client.Disposed, Is.True, "The exiting worker must release the client.");
        }

        [Test]
        public void DisposedOperationRejectsWorkerEntry()
        {
            CreateOperation(3);
            operation.Dispose();
            Assert.Throws<ObjectDisposedException>(() => operation.EnterWorker());
            operation.Dispose();
            Assert.That(operation.Client.Disposed, Is.True);
        }

        [Test]
        public async Task BorrowedRecordCommitPreservesFramingAndRejectsStaleDestinations()
        {
            CreateOperation(3);
            Assert.That(await operation.InitializeAsync(), Is.True);
            var client = operation.Client;
            client.SetClusterMigrateHeader(provider.clusterManager.CurrentConfig.LocalNodeId, false, false);
            unsafe
            {
                const int length = 16;
                var available = client.GetAvailableNetworkBufferSpan();
                var paddingLength = available.Length - (1 + sizeof(int) + length + 2) - (1 + sizeof(int));
                Assert.That(client.TryWriteRecordSpan(new byte[paddingLength], MigrationRecordSpanType.LogRecord, out var response), Is.True);
                Assert.That(response, Is.Null);
                var frame = client.GetAvailableNetworkBufferSpan();
                var destination = client.GetRecordSerializationBuffer();
                Assert.That(destination.Length, Is.EqualTo(sizeof(int) + length));
                Assert.That(client.GetAvailableNetworkBufferSpan().Length, Is.EqualTo(frame.Length));

                Assert.Throws<ArgumentOutOfRangeException>(() => client.CommitRecordSpan(destination, length + 1, MigrationRecordSpanType.LogRecord));
                *(int*)destination.ToPointer() = length - 1;
                Assert.Throws<InvalidOperationException>(() => client.CommitRecordSpan(destination, length, MigrationRecordSpanType.LogRecord));
                *(int*)destination.ToPointer() = length;
                new Span<byte>(destination.ToPointer() + sizeof(int), length).Fill(0xAB);
                client.CommitRecordSpan(destination, length, MigrationRecordSpanType.LogRecord);

                Assert.That(frame.ReadOnlySpan[0], Is.EqualTo((byte)MigrationRecordSpanType.LogRecord));
                Assert.That(BinaryPrimitives.ReadInt32LittleEndian(frame.ReadOnlySpan[1..]), Is.EqualTo(length));
                Assert.That(frame.ReadOnlySpan.Slice(1 + sizeof(int), length).ToArray(), Is.All.EqualTo(0xAB));
                Assert.That(client.GetAvailableNetworkBufferSpan().Length, Is.EqualTo(2), "The batch trailer must still fit.");
                Assert.That(client.GetRecordSerializationBuffer().IsValid, Is.False);
                Assert.Throws<InvalidOperationException>(() => client.CommitRecordSpan(destination, length, MigrationRecordSpanType.LogRecord));
            }
        }

        [Test]
        public async Task MissingRecordDoesNotCommitOrSendBorrowedSpace()
        {
            CreateOperation(3);
            Assert.That(await operation.InitializeAsync(), Is.True);
            var client = operation.Client;
            client.SetClusterMigrateHeader(provider.clusterManager.CurrentConfig.LocalNodeId, false, false);
            var available = client.GetAvailableNetworkBufferSpan().Length;
            var output = new UnifiedOutput();
            try
            {
                output.SpanByteAndMemory.SpanByte = client.GetRecordSerializationBuffer();
                var input = new UnifiedInput(RespCommand.MIGRATE);
                Assert.That(operation.LocalSession.BasicGarnetApi.Read_UnifiedStore(PinnedSpanByte.FromPinnedSpan("missing"u8), ref input, ref output),
                    Is.EqualTo(GarnetStatus.NOTFOUND));
                Assert.That(client.GetAvailableNetworkBufferSpan().Length, Is.EqualTo(available));
                Assert.That(client.SendAndResetIterationBuffer(), Is.Null);
            }
            finally
            {
                output.Dispose();
            }
        }

        [TestCase(false, 256)]
        [TestCase(true, 256)]
        [TestCase(false, 300)]
        public void DeleteKeysOnlyRemovesTransmittedEntriesAcrossBatches(bool copy, int deleteBatchSize)
        {
            CreateOperation(3, copy, deleteBatchSize: deleteBatchSize);
            for (var i = 0; i < 513; i++)
                Assert.That(operation.BatchKeys.TryAddItem(Encoding.ASCII.GetBytes($"delete-key-{i}")), Is.True);

            var index = 0;
            foreach (var (_, key, _) in operation.BatchKeys)
            {
                Assert.That(operation.LocalSession.BasicGarnetApi.SET(key, PinnedSpanByte.FromPinnedSpan("value"u8)), Is.EqualTo(GarnetStatus.OK));
                operation.Keys.Add((key, index % 3 != 0));
                index++;
            }
            operation.PrepareKeys();

            operation.DeleteKeys();

            foreach (var (key, transmitted) in operation.Keys)
                Assert.That(operation.LocalSession.BasicGarnetApi.EXISTS(key), Is.EqualTo(copy || !transmitted ? GarnetStatus.OK : GarnetStatus.NOTFOUND));
        }

        static TaskCompletionSource<string>[] CreateResponses(int count)
            => Enumerable.Range(0, count).Select(_ => new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();

        [TestCase(1)]
        [TestCase(3)]
        [TestCase(64)]
        public async Task WindowUsesDepthCapturedAtConstruction(int depth)
        {
            CreateOperation(depth);
            provider.serverOptions.MigrationPipelineDepth = depth == 1 ? 3 : 1;
            var responses = CreateResponses(depth);
            Task<bool> send = null;
            for (var i = 0; i < responses.Length; i++)
            {
                send = operation.HandleMigrateTaskResponseAsync(responses[i].Task);
                if (i < responses.Length - 1)
                    Assert.That(await send, Is.True);
            }

            Assert.That(send.IsCompleted, Is.False);
            for (var i = 1; i < responses.Length; i++)
                responses[i].SetResult("OK");
            Assert.That(send.IsCompleted, Is.False);
            responses[0].SetResult("OK");
            Assert.That(await send.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(await operation.HandleMigrateTaskResponseAsync(null, drain: true), Is.True);
        }

        [Test]
        public async Task ResponsesRemainOrderedAcrossWraparoundAndDrain()
        {
            CreateOperation(3);
            var responses = CreateResponses(5);
            Assert.That(await operation.HandleMigrateTaskResponseAsync(responses[0].Task), Is.True);
            Assert.That(await operation.HandleMigrateTaskResponseAsync(responses[1].Task), Is.True);
            var firstWindow = operation.HandleMigrateTaskResponseAsync(responses[2].Task);
            responses[1].SetResult("OK");
            Assert.That(firstWindow.IsCompleted, Is.False);
            responses[0].SetResult("OK");
            Assert.That(await firstWindow.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);

            Assert.That(await operation.HandleMigrateTaskResponseAsync(responses[3].Task), Is.True);
            var wrappedWindow = operation.HandleMigrateTaskResponseAsync(responses[4].Task);
            responses[4].SetResult("OK");
            Assert.That(wrappedWindow.IsCompleted, Is.False);
            responses[2].SetResult("OK");
            Assert.That(await wrappedWindow.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);

            var drain = operation.HandleMigrateTaskResponseAsync(null, drain: true);
            Assert.That(drain.IsCompleted, Is.False);
            responses[3].SetResult("OK");
            Assert.That(await drain.WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task RejectedOrFaultedResponseFailsMigration(bool fault)
        {
            CreateOperation(3);
            var response = fault
                ? Task.FromException<string>(new InvalidOperationException("Rejected batch"))
                : Task.FromResult("ERR rejected batch");
            Assert.That(await operation.HandleMigrateTaskResponseAsync(response, drain: true), Is.False);
            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
        }

        [Test]
        public async Task DisposalRejectsLateResponsesWithPendingBatches()
        {
            CreateOperation(3);
            var responses = CreateResponses(2);
            foreach (var response in responses)
                Assert.That(await operation.HandleMigrateTaskResponseAsync(response.Task), Is.True);

            operation.Dispose();
            var lateResponse = Task.FromException<string>(new InvalidOperationException("Disconnected"));
            Assert.That(await operation.HandleMigrateTaskResponseAsync(lateResponse), Is.False);
            foreach (var response in responses)
                response.SetException(new InvalidOperationException("Disconnected"));
            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
        }

        [Test]
        public async Task SessionCancellationInterruptsPendingResponse()
        {
            CreateOperation(1);
            var response = CreateResponses(1)[0];
            var send = operation.HandleMigrateTaskResponseAsync(response.Task);
            Assert.That(send.IsCompleted, Is.False);

            session.Dispose();
            Assert.That(await send.WaitAsync(TimeSpan.FromSeconds(10)), Is.False);
            operation.Dispose();
            response.SetException(new InvalidOperationException("Disconnected"));
            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
        }
    }
}