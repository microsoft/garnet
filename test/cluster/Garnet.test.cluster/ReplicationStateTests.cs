// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using NUnit.Framework;
using StackExchange.Redis;
using Tsavorite.core;
using RecoveryStatus = Garnet.cluster.RecoveryStatus;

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
            context.Setup(new()
            {
                [nameof(ReplicaRecoveryDrainWithoutActiveHandlerCompletesSilently)] = LogLevel.Warning,
                [nameof(ReplicaRecoveryDrainLogsUntilActiveRecoveryCompletes)] = LogLevel.Warning,
                [nameof(ReplicaAttachDrainLogsUntilActiveTransferCompletes)] = LogLevel.Warning
            });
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
        public unsafe void LiveFlushRecordsReaderClampedBoundary([Values] bool sharded, [Values] bool fastAofTruncate)
        {
            context.CreateInstances(2, enableAOF: true, sublogCount: sharded ? 2 : 1,
                FastAofTruncate: fastAofTruncate, CommitFrequencyMs: -1);
            context.MeetAndAssignSlotsAllNodes(2);
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]]));
            var db = client.GetDatabase();
            for (var i = 0; i < 8; i++)
                db.StringSet($"before:{{2}}:{i}", "value");
            var wrapper = context.nodes[0].Provider.StoreWrapper;
            var provider = (ClusterProvider)wrapper.clusterProvider;
            var log = wrapper.appendOnlyFile.Log;
            var boundary = log.TailAddress;
            var start = boundary;
            var remoteNodeId = context.clusterTestUtils.GetNodeIdFromNode(1, context.logger);
            Assert.That(provider.replicationManager.AofSyncDriverStore.TryAddReplicationDriver(remoteNodeId, ref start, out _),
                Is.True);
            for (var i = 0; i < 8; i++)
                db.StringSet($"later:{{2}}:{i}", "value");
            var markerStart = log.TailAddress;
            Assert.That(boundary.AnyLesser(markerStart), Is.True);

            wrapper.FlushAllDatabases(unsafeTruncateLog: false);
            log.Commit(spinWait: true);

            Assert.That(log.BeginAddress.Equals(boundary), Is.True);
            Assert.That(provider.replicationManager.AofSyncDriverStore.TruncatedUntil.Equals(boundary), Is.True);
            for (var i = 0; i < log.Size; i++)
            {
                using var scan = log.Scan(i, markerStart[i], log.GetTailAddress(i));
                Assert.That(scan.GetNext(out var record, out _, out _), Is.True);
                fixed (byte* ptr = record)
                {
                    Assert.That(((AofHeader*)ptr)->aofHeaderVersion, Is.EqualTo(AofHeader.FlushTruncationAddressVersion));
                    Assert.That(((AofHeader*)ptr)->opType, Is.EqualTo(AofEntryType.FlushAll));
                    var payload = AofHeader.SkipHeader(ptr);
                    Assert.That(*(int*)payload, Is.EqualTo(boundary.Length * sizeof(long)));
                    var addresses = new ReadOnlySpan<long>(payload + sizeof(int), boundary.Length);
                    for (var j = 0; j < addresses.Length; j++)
                        Assert.That(addresses[j], Is.EqualTo(boundary[j]), "The marker must use the reader-clamped frontier, not the tail.");
                }
                Assert.That(log.GetSubLog(i).CommittedUntilAddress,
                    Is.GreaterThanOrEqualTo(markerStart[i] + log.HeaderSize + record.Length));
            }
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

        [TestCase(false, false)]
        [TestCase(false, true)]
        [TestCase(true, false)]
        [TestCase(true, true)]
        public void DirectReplicaFlushDoesNotChangeDataOrAof(bool enableAof, bool flushAll)
        {
            context.CreateInstances(2, enableAOF: enableAof, sublogCount: 2, CommitFrequencyMs: enableAof ? -1 : 0);
            context.MeetAndAssignSlotsAllNodes(2, primaryIndex: 1);
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[1]], allowAdmin: true));
            const string key = "keep:{1}";
            client.GetDatabase().StringSet(key, "value");
            var replica = client.GetServer(context.endpoints[1]);
            Assert.That(replica.Execute("GET", [key], CommandFlags.NoRedirect).ToString(), Is.EqualTo("value"));
            var wrapper = context.nodes[1].Provider.StoreWrapper;
            var provider = (ClusterProvider)wrapper.clusterProvider;
            var storeBegin = wrapper.store.Log.BeginAddress;
            var aofBegin = enableAof ? wrapper.appendOnlyFile.Log.BeginAddress : default;
            var aofTail = enableAof ? wrapper.appendOnlyFile.Log.TailAddress : default;
            provider.clusterManager.TryStopWrites(context.clusterTestUtils.GetNodeIdFromNode(0, context.logger));
            Assert.That(provider.IsReplica(), Is.True);
            Assert.That(context.nodes[1].Store.FlushDB(unsafeTruncateLog: true), Is.False);

            Assert.Throws<InvalidOperationException>(() =>
            {
                if (flushAll)
                    wrapper.FlushAllDatabases(unsafeTruncateLog: true);
                else
                    wrapper.FlushDatabase(unsafeTruncateLog: true);
            });

            Assert.That(wrapper.store.Log.BeginAddress, Is.EqualTo(storeBegin));
            if (enableAof)
            {
                Assert.That(wrapper.appendOnlyFile.Log.BeginAddress.Equals(aofBegin), Is.True);
                Assert.That(wrapper.appendOnlyFile.Log.TailAddress.Equals(aofTail), Is.True);
            }
            replica.Execute("READONLY");
            Assert.That(replica.Execute("GET", [key], CommandFlags.NoRedirect).ToString(), Is.EqualTo("value"));
            foreach (var mode in new[] { "SYNC", "ASYNC" })
            {
                var error = Assert.Throws<RedisServerException>(() =>
                    replica.Execute(flushAll ? "FLUSHALL" : "FLUSHDB", [mode]));
                Assert.That(error.Message, Is.EqualTo("ERR You can't write against a read only replica."));
            }
        }

        [TestCase(1)]
        [TestCase(2)]
        public void FullSyncResetClearsReplicaWithoutAppendingMarker(int sublogCount)
        {
            context.CreateInstances(2, enableAOF: true, sublogCount: sublogCount, CommitFrequencyMs: -1);
            context.MeetAndAssignSlotsAllNodes(2, primaryIndex: 1);
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[1]], allowAdmin: true));
            const string key = "discard:{1}";
            client.GetDatabase().StringSet(key, "value");
            var replica = client.GetServer(context.endpoints[1]);
            Assert.That(replica.Execute("GET", [key], CommandFlags.NoRedirect).ToString(), Is.EqualTo("value"));
            var wrapper = context.nodes[1].Provider.StoreWrapper;
            var provider = (ClusterProvider)wrapper.clusterProvider;
            var storeTail = wrapper.store.Log.TailAddress;
            var aofTail = wrapper.appendOnlyFile.Log.TailAddress;
            provider.clusterManager.TryStopWrites(context.clusterTestUtils.GetNodeIdFromNode(0, context.logger));
            Assert.That(provider.IsReplica(), Is.True);

            Assert.That(replica.Execute("CLUSTER", "FLUSHALL").ToString(), Is.EqualTo("OK"));

            Assert.That(wrapper.store.Log.BeginAddress, Is.EqualTo(storeTail));
            Assert.That(wrapper.appendOnlyFile.Log.BeginAddress.Equals(aofTail), Is.True);
            Assert.That(wrapper.appendOnlyFile.Log.TailAddress.Equals(aofTail), Is.True);
            replica.Execute("READONLY");
            Assert.That(replica.Execute("GET", [key], CommandFlags.NoRedirect).IsNull, Is.True);
            Assert.Throws<InvalidOperationException>(() => wrapper.FlushAllDatabases(unsafeTruncateLog: false));
        }

        [Test, CancelAfter(30_000)]
        public async Task RecoveredFlushPublishesRetainedFrontier([Values] bool sharded)
        {
            context.CreateInstances(1, enableAOF: true, tryRecover: true, sublogCount: sharded ? 2 : 1, CommitFrequencyMs: -1);
            context.MeetAndAssignSlotsAllNodes(1);
            AofAddress boundary;
            using (var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]])))
            {
                var db = client.GetDatabase();
                db.StringSet("before", "old");
                var log = context.nodes[0].Provider.StoreWrapper.appendOnlyFile.Log;
                boundary = log.TailAddress;
                log.EnqueueSafeFlushAOF(AofEntryType.FlushDb, unsafeTruncateLog: false, dbId: 0, boundary);
                db.StringSet("after", "new");
                _ = await context.nodes[0].Store.CommitAOFAsync(default);
            }

            context.RestartNode(0);

            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            Assert.That(provider.replicationManager.AofSyncDriverStore.TruncatedUntil.Equals(boundary), Is.True,
                "Replication must reject requests for the prefix discarded by flush replay.");
            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]]));
            Assert.That(recovered.GetDatabase().KeyExists("before"), Is.False);
            Assert.That(recovered.GetDatabase().StringGet("after").ToString(), Is.EqualTo("new"));
        }

        [TestCase(1, 1, false)]
        [TestCase(1, 2, true)]
        [TestCase(2, 1, true)]
        [TestCase(2, 2, false)]
        [TestCase(4, 1, true)]
        public async Task LiveFlushReplicatesAndRecoversLaterWrites(int sublogCount, int replayTaskCount, bool flushAll)
        {
            context.CreateInstances(2, enableAOF: true, tryRecover: true, sublogCount: sublogCount,
                replayTaskCount: replayTaskCount, CommitFrequencyMs: -1,
                OnDemandCheckpoint: true, clusterReplicaResumeWithData: true);
            foreach (var node in context.nodes)
                node.Provider.StoreWrapper.serverOptions.FailOnRecoveryError = true;
            context.CreateConnection();
            _ = context.clusterTestUtils.SimpleSetupCluster(primary_count: 1, replica_count: 1, logger: context.logger);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            AofAddress boundary;
            using (var client = ConnectionMultiplexer.Connect(
                TestUtils.GetConfig([context.endpoints[0], context.endpoints[1]], allowAdmin: true)))
            {
                var db = client.GetDatabase();
                for (var i = 0; i < 16; i++)
                    db.StringSet($"before:{i}", "old");
                db.HashSet("before:hash", "field", "old");
                context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: timeout.Token);
                context.clusterTestUtils.Checkpoint(0);
                context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: timeout.Token);

                Assert.That(db.Execute(flushAll ? "FLUSHALL" : "FLUSHDB", "SYNC").ToString(), Is.EqualTo("OK"));

                var wrapper = context.nodes[0].Provider.StoreWrapper;
                boundary = wrapper.appendOnlyFile.Log.BeginAddress;
                Assert.That(((ClusterProvider)wrapper.clusterProvider).replicationManager.AofSyncDriverStore.TruncatedUntil.Equals(boundary),
                    Is.True);
                context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: timeout.Token);
                var replica = client.GetServer(context.endpoints[1]);
                replica.Execute("READONLY");
                Assert.That(replica.Execute("GET", ["before:0"], CommandFlags.NoRedirect).IsNull, Is.True);
                Assert.That(replica.Execute("HGET", ["before:hash", "field"], CommandFlags.NoRedirect).IsNull, Is.True);
                Assert.That(context.nodes[1].Provider.StoreWrapper.appendOnlyFile.Log.TailAddress.Equals(wrapper.appendOnlyFile.Log.TailAddress),
                    Is.True, "Applying the primary's marker must not append a replica-local flush marker.");

                for (var i = 0; i < 16; i++)
                    db.StringSet($"after:{i}", $"new:{i}");
                db.HashSet("after:hash", "field", "new");
                _ = await context.nodes[0].Store.CommitAOFAsync(timeout.Token);
                context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: timeout.Token);
                await context.nodes[1].Provider.StoreWrapper.appendOnlyFile.Log.CommitAsync(token: timeout.Token);
            }

            for (var restart = 0; restart < 2; restart++)
            {
                context.ShutdownNode(1);
                context.ShutdownNode(0);
                context.RestartNode(0);
                context.RestartNode(1);
                context.CreateConnection();
                context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: timeout.Token);
                using var recovered = ConnectionMultiplexer.Connect(
                    TestUtils.GetConfig([context.endpoints[0], context.endpoints[1]], allowAdmin: true));
                for (var node = 0; node < 2; node++)
                {
                    var endpoint = recovered.GetServer(context.endpoints[node]);
                    if (node == 1)
                        endpoint.Execute("READONLY");
                    for (var i = 0; i < 16; i++)
                    {
                        Assert.That(endpoint.Execute("GET", [$"before:{i}"], CommandFlags.NoRedirect).IsNull, Is.True);
                        Assert.That(endpoint.Execute("GET", [$"after:{i}"], CommandFlags.NoRedirect).ToString(), Is.EqualTo($"new:{i}"));
                    }
                    Assert.That(endpoint.Execute("HGET", ["before:hash", "field"], CommandFlags.NoRedirect).IsNull, Is.True);
                    Assert.That(endpoint.Execute("HGET", ["after:hash", "field"], CommandFlags.NoRedirect).ToString(), Is.EqualTo("new"));
                    Assert.That(context.nodes[node].Provider.StoreWrapper.appendOnlyFile.Log.BeginAddress.AnyLesser(boundary), Is.False,
                        "A checkpoint taken for reattachment may retire more AOF, but cannot restore the flushed prefix.");
                }
            }
        }

        [TestCase(AofEntryType.FlushDb, false)]
        [TestCase(AofEntryType.FlushDb, true)]
        [TestCase(AofEntryType.FlushAll, false)]
        [TestCase(AofEntryType.FlushAll, true)]
        [CancelAfter(60_000)]
        public async Task FlushReplayKeepsUnreadResidentInput(AofEntryType entryType, bool fastAofTruncate,
            CancellationToken cancellationToken)
        {
            context.CreateInstances(2, enableAOF: true, tryRecover: true, lowMemory: true,
                FastAofTruncate: fastAofTruncate, AofMemorySize: "256k", AofPageSize: "32k",
                CommitFrequencyMs: -1, OnDemandCheckpoint: true, asyncReplay: true, replayTaskCount: 1);
            context.MeetAndAssignSlotsAllNodes(2);
            var wrapper = context.nodes[0].Provider.StoreWrapper;
            var provider = (ClusterProvider)wrapper.clusterProvider;
            var log = wrapper.appendOnlyFile.Log.SingleLog;
            var allocator = GetAofAllocator(log);
            long retainedBoundary;
            using (var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]])))
            {
                var db = client.GetDatabase();
                var startAddress = log.TailAddress;
                var shippingStart = AofAddress.Create(1, startAddress);
                var remoteNodeId = context.clusterTestUtils.GetNodeIdFromNode(1, context.logger);
                Assert.That(provider.replicationManager.AofSyncDriverStore.TryAddReplicationDriver(
                    remoteNodeId, ref shippingStart, out _), Is.True);
                db.StringSet("before", "old");
                var boundary = wrapper.appendOnlyFile.Log.TailAddress;
                retainedBoundary = boundary[0];
                wrapper.appendOnlyFile.Log.EnqueueSafeFlushAOF(entryType, unsafeTruncateLog: false, dbId: 0, boundary);
                var afterAddress = log.TailAddress;
                db.StringIncrement("after");
                var untilAddress = log.TailAddress;
                var pageSize = allocator.GetPageSize();
                var pageEnd = ((startAddress / pageSize) + 1) * pageSize;
                Assert.That(untilAddress, Is.LessThan(pageEnd), "The prefix, flush and increment must share one input page.");

                var padding = new string('x', 512);
                while (log.TailAddress < pageEnd)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    db.StringSet("padding", padding);
                }
                allocator.ShiftAddressesWithWait(log.TailAddress, allocator.HeadAddress, waitForEviction: false);
                db.StringSet("padding", padding);
                var tailAddress = log.TailAddress;
                Assert.That(allocator.HeadAddress, Is.LessThanOrEqualTo(startAddress),
                    "The paused shipping cursor must keep the input resident until replay acquires its epoch.");
                Assert.That(log.RefreshSafeTailAddress(), Is.GreaterThanOrEqualTo(untilAddress));

                using (var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
                using (var driver = new ReplicaReplayDriver(0, provider, null, cancellation))
                using (var consumer = new FlushReplayConsumer(driver, log, boundary[0], afterAddress, pageEnd, cancellation))
                using (var iterator = log.ScanSingle(startAddress, untilAddress, scanUncommitted: true))
                {
                    var scan = Task.Run(async () =>
                    {
                        try
                        {
                            await iterator.BulkConsumeAllAsync(consumer, token: cancellation.Token);
                        }
                        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
                        { }
                    });
                    try
                    {
                        if (await Task.WhenAny(consumer.Paused, scan).WaitAsync(TimeSpan.FromSeconds(10), cancellationToken) == scan)
                            await scan;
                        Assert.That(consumer.Paused.IsCompleted, Is.True);

                        allocator.ShiftAddressesWithWait(pageEnd, pageEnd, waitForEviction: false);
                        Assert.That(allocator.HeadAddress, Is.EqualTo(pageEnd));
                        Assert.That(allocator.ClosedUntilAddress, Is.LessThan(pageEnd),
                            "The replay thread must still protect the borrowed input page before the flush.");
                        consumer.Release();
                        await scan.WaitAsync(cancellationToken);
                        Assert.That(consumer.Finished, Is.True);
                    }
                    finally
                    {
                        cancellation.Cancel();
                        consumer.Release();
                        await scan.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }

                Assert.That(allocator.ClosedUntilAddress, Is.GreaterThanOrEqualTo(pageEnd),
                    "The queued eviction must finish after replay releases its input.");
                Assert.That(db.KeyExists("before"), Is.False);
                Assert.That((long)db.StringGet("after"), Is.EqualTo(1), "The suffix must be applied exactly once.");
                Assert.That(log.BeginAddress, Is.EqualTo(boundary[0]));
                Assert.That(log.TailAddress, Is.EqualTo(tailAddress), "Replay must not append another flush marker.");
                Assert.That(provider.replicationManager.GetSublogReplicationOffset(0), Is.EqualTo(untilAddress));
                await wrapper.appendOnlyFile.Log.CommitAsync(token: cancellationToken);
                Assert.That(log.CommittedBeginAddress, Is.EqualTo(boundary[0]));
                // Fast truncation does not promise AOF-only recovery, so persist the replayed store as well.
                if (fastAofTruncate)
                    Assert.That(await wrapper.TakeCheckpointAsync(background: false), Is.EqualTo(CheckpointStatus.Success));
            }

            context.RestartNode(0);
            using var recovered = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]]));
            Assert.That(recovered.GetDatabase().KeyExists("before"), Is.False);
            Assert.That((long)recovered.GetDatabase().StringGet("after"), Is.EqualTo(1));
            Assert.That(context.nodes[0].Provider.StoreWrapper.appendOnlyFile.Log.BeginAddress[0],
                fastAofTruncate ? Is.GreaterThanOrEqualTo(retainedBoundary) : Is.EqualTo(retainedBoundary));
        }

        [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "allocator")]
        static extern ref TsavoriteLogAllocatorImpl GetAofAllocator(TsavoriteLog log);

        sealed class FlushReplayConsumer(ReplicaReplayDriver driver, TsavoriteLog log, long flushAddress,
            long afterAddress, long pageEnd, CancellationTokenSource cancellation) : IBulkLogEntryConsumer, IDisposable
        {
            readonly TaskCompletionSource<bool> paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
            readonly ManualResetEventSlim resume = new();

            internal Task Paused => paused.Task;
            internal bool Finished { get; private set; }

            public unsafe void Consume(byte* record, int recordLength, long currentAddress, long nextAddress, bool isProtected)
            {
                Assert.That(isProtected, Is.True, "Replay must borrow resident log memory, not a disk frame.");
                Assert.That(currentAddress, Is.LessThan(flushAddress));
                Assert.That(nextAddress, Is.GreaterThan(afterAddress), "The suffix must share the flush's borrowed chunk.");
                var prefixLength = checked((int)(flushAddress - currentAddress));
                var flushLength = checked((int)(afterAddress - flushAddress));
                driver.Consume(record, prefixLength, currentAddress, flushAddress, isProtected);
                paused.SetResult(true);
                resume.Wait(cancellation.Token);

                // Keep the original pointer and epoch across dispatches, but check lifetime before reading the suffix.
                driver.Consume(record + prefixLength, flushLength, flushAddress, afterAddress, isProtected);
                Assert.That(GetAofAllocator(log).ClosedUntilAddress, Is.LessThan(pageEnd),
                    "Flush replay must not release the input page while the chunk still has unread records.");
                driver.Consume(record + prefixLength + flushLength, recordLength - prefixLength - flushLength,
                    afterAddress, nextAddress, isProtected);
                Finished = true;
                cancellation.Cancel();
            }

            public void Throttle() { }
            internal void Release() => resume.Set();
            public void Dispose() => resume.Dispose();
        }

#if DEBUG
        [TestCase(false, 1)]
        [TestCase(true, 1)]
        [TestCase(false, 2)]
        [TestCase(true, 2)]
        [CancelAfter(60_000)]
        public async Task DisklessSyncExcludesFlushBeforeShippingStarts(bool flushAll, int sublogCount)
        {
            context.CreateInstances(2, enableAOF: true, enableDisklessSync: true, sublogCount: sublogCount);
            context.CreateConnection();
            context.clusterTestUtils.MeetAndAssignSlots(0, 2, context.logger);
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]], allowAdmin: true));
            var db = client.GetDatabase();
            db.StringSet("before", new string('v', 4096));
            var wrapper = context.nodes[0].Provider.StoreWrapper;
            var backpressure = wrapper.appendOnlyFile.backpressure;
            backpressure.SetBudget(1);
            const ExceptionInjectionType pause = ExceptionInjectionType.Replication_Pause_After_Diskless_Driver_Registration;
            using var started = new ManualResetEventSlim();
            Task flush = Task.CompletedTask;
            using (ExceptionInjectionHelper.EnabledScope(pause))
            {
                try
                {
                    context.clusterTestUtils.ClusterReplicate(1, 0, async: true, logger: context.logger);
                    await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.That(backpressure.AnyStalled(), Is.True,
                        "The provisional driver must retain more AOF than the shipping budget.");
                    flush = Task.Run(() =>
                    {
                        started.Set();
                        if (flushAll)
                            wrapper.FlushAllDatabases(unsafeTruncateLog: false);
                        else
                            wrapper.FlushDatabase(unsafeTruncateLog: false);
                    });
                    Assert.That(started.Wait(TimeSpan.FromSeconds(10)), Is.True);
                    Assert.That(flush.Wait(TimeSpan.FromMilliseconds(100)), Is.False);
                    ExceptionInjectionHelper.EnableException(pause);
                    await flush.WaitAsync(TimeSpan.FromSeconds(20));
                    context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: context.cts.Token);
                    Assert.That(db.KeyExists("before"), Is.False);
                    var replica = client.GetServer(context.endpoints[1]);
                    replica.Execute("READONLY");
                    Assert.That(replica.Execute("GET", ["before"], CommandFlags.NoRedirect).IsNull, Is.True);
                    db.StringSet("after", "value");
                    context.clusterTestUtils.WaitForReplicaAofSync(0, 1, cancellation: context.cts.Token);
                    Assert.That(replica.Execute("GET", ["after"], CommandFlags.NoRedirect).ToString(), Is.EqualTo("value"));
                }
                finally
                {
                    ExceptionInjectionHelper.EnableException(pause);
                    backpressure.SetBudget(-1);
                    await flush.WaitAsync(TimeSpan.FromSeconds(10));
                }
            }
        }

        [Test, CancelAfter(60_000)]
        public async Task TimedOutDiskbasedRecoveryExcludesAnotherAttachReset(CancellationToken cancellationToken)
        {
            const int primaryIndex = 0, replicaIndex = 1;
            const ExceptionInjectionType replay = ExceptionInjectionType.Replication_Pause_Before_Diskbased_Aof_Replay;
            const ExceptionInjectionType cleanup = ExceptionInjectionType.Replication_Pause_Diskbased_Attach_Cleanup;

            context.CreateInstances(2, enableAOF: true, replicaSyncTimeout: 2, timeout: 30);
            context.CreateConnection();
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, 2, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);

            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            var lastSave = context.clusterTestUtils.LastSave(primaryIndex, context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, lastSave);
            context.clusterTestUtils.Checkpoint(primaryIndex, context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, lastSave, context.logger);

            Assert.That(context.clusterTestUtils.ClusterReplicate(replicaIndex, primaryIndex, logger: context.logger), Is.EqualTo("OK"));
            context.clusterTestUtils.WaitForReplicaRecovery(replicaIndex, context.logger);
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger);
            await context.nodes[replicaIndex].Store.CommitAOFAsync(cancellationToken);
            ((ClusterProvider)context.nodes[primaryIndex].Provider.StoreWrapper.clusterProvider).replicationManager.AofSyncDriverStore.Reset();

            var endpoint = context.endpoints[replicaIndex].ToIPEndPoint();
            var primaryEndpoint = context.endpoints[primaryIndex].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var replica = client.GetServer(endpoint);
            var store = context.nodes[replicaIndex].Provider.StoreWrapper.store;
            var manager = ((ClusterProvider)context.nodes[replicaIndex].Provider.StoreWrapper.clusterProvider).replicationManager;
            Task<string> firstAttach = null;
            var retryEntered = false;
            ExceptionInjectionHelper.EnableException(replay);
            ExceptionInjectionHelper.EnableException(cleanup);
            try
            {
                firstAttach = ReattachAsync();
                await ExceptionInjectionHelper.WaitOnClearAsync(replay).WaitAsync(cancellationToken);
                var recoveredTail = store.Log.TailAddress;
                Assert.That(recoveredTail, Is.GreaterThan(64), "The checkpoint must be materialized before replay is held.");

                // The primary's recovery-response timeout completes the attach request while replay is still held.
                await ExceptionInjectionHelper.WaitOnClearAsync(cleanup).WaitAsync(cancellationToken);
                retryEntered = manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false);
                if (retryEntered)
                    context.nodes[replicaIndex].Provider.StoreWrapper.Reset();

                Assert.That(store.Log.TailAddress, Is.EqualTo(recoveredTail),
                    "A retry must not reset the store while the timed-out BEGIN_RECOVERY is still using it.");
                Assert.That(retryEntered, Is.False, "The in-flight recovery must retain attach exclusion after timeout.");
            }
            finally
            {
                ExceptionInjectionHelper.SuspendParking();
                try
                {
                    if (retryEntered)
                        manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
                    ExceptionInjectionHelper.DisableException(replay);
                    ExceptionInjectionHelper.DisableException(cleanup);
                    if (firstAttach != null)
                        await firstAttach.WaitAsync(TimeSpan.FromSeconds(15));
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }

            async Task<string> ReattachAsync()
            {
                try
                {
                    return (string)await replica.ExecuteAsync("REPLICAOF", primaryEndpoint.Address.ToString(), primaryEndpoint.Port);
                }
                catch (RedisServerException ex)
                {
                    return ex.Message;
                }
            }
        }

        [TestCase(false)]
        [TestCase(true)]
        public async Task AsyncFlushFailureAfterDemotionIsLogged(bool flushAll)
        {
            context.CreateInstances(2, enableAOF: true, sublogCount: 2, CommitFrequencyMs: -1);
            context.MeetAndAssignSlotsAllNodes(2, primaryIndex: 1);
            var capture = context.CaptureNodeLogs();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[1]], allowAdmin: true));
            const string key = "keep:{1}";
            client.GetDatabase().StringSet(key, "value");
            var endpoint = client.GetServer(context.endpoints[1]);
            var wrapper = context.nodes[1].Provider.StoreWrapper;
            var provider = (ClusterProvider)wrapper.clusterProvider;
            var begin = wrapper.appendOnlyFile.Log.BeginAddress;
            var tail = wrapper.appendOnlyFile.Log.TailAddress;
            var command = flushAll ? "FLUSHALL" : "FLUSHDB";
            const ExceptionInjectionType pause = ExceptionInjectionType.Flush_Pause_Before_Async_Execution;
            using (ExceptionInjectionHelper.EnabledScope(pause))
            {
                try
                {
                    Assert.That((await endpoint.ExecuteAsync(command, "ASYNC")).ToString(), Is.EqualTo("OK"));
                    await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(TimeSpan.FromSeconds(10));
                    provider.clusterManager.TryStopWrites(context.clusterTestUtils.GetNodeIdFromNode(0, context.logger));
                    Assert.That(provider.IsReplica(), Is.True);
                }
                finally
                {
                    ExceptionInjectionHelper.EnableException(pause);
                }
                Assert.That(() => capture.EntriesWithField("command", command).Count, Is.EqualTo(1).After(10_000, 10));
            }

            var error = capture.EntriesWithField("command", command)[0];
            Assert.That(error.Level, Is.EqualTo(Microsoft.Extensions.Logging.LogLevel.Error));
            Assert.That(error.Exception, Is.TypeOf<InvalidOperationException>());
            Assert.That(error.Field("databaseId"), Is.EqualTo("0"));
            Assert.That(wrapper.appendOnlyFile.Log.BeginAddress.Equals(begin), Is.True);
            Assert.That(wrapper.appendOnlyFile.Log.TailAddress.Equals(tail), Is.True);
            endpoint.Execute("READONLY");
            Assert.That(endpoint.Execute("GET", [key], CommandFlags.NoRedirect).ToString(), Is.EqualTo("value"));
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplicaAttachTimeoutWaitsForEntireBeginRecovery(
            [Values] bool diskless, [Values] bool restorePrimary, CancellationToken cancellationToken)
        {
            TestUtils.IgnoreIfExceptionInjectionDisabled();
            const int primaryIndex = 0, replicaIndex = 1;
            const ExceptionInjectionType begin = ExceptionInjectionType.Replication_Pause_At_Begin_Recovery;
            const ExceptionInjectionType timedOut = ExceptionInjectionType.Replication_Signal_Replica_Attach_Timeout;
            const ExceptionInjectionType finished = ExceptionInjectionType.Replication_Signal_After_Begin_Recovery;
            const ExceptionInjectionType draining = ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining;
            const ExceptionInjectionType primaryFinished = ExceptionInjectionType.Replication_Signal_After_Primary_Sync;
            const ExceptionInjectionType streamStarting = ExceptionInjectionType.Replication_Signal_Before_Aof_Stream_Start;
            const ExceptionInjectionType endedReply = ExceptionInjectionType.Replication_Signal_Ended_Attach_Reply;
            var cleanup = diskless
                ? ExceptionInjectionType.Replication_Pause_Diskless_Attach_Cleanup
                : ExceptionInjectionType.Replication_Pause_Diskbased_Attach_Cleanup;

            context.CreateInstances(2, enableAOF: true, enableDisklessSync: diskless, replicaSyncTimeout: 60, timeout: 30);
            context.CreateConnection();
            _ = context.clusterTestUtils.AddDelSlotsRange(primaryIndex, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(primaryIndex, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(replicaIndex, 2, logger: context.logger);
            context.clusterTestUtils.Meet(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(primaryIndex, replicaIndex, logger: context.logger);
            context.clusterTestUtils.ConfigSet(replicaIndex, "repl-attach-timeout", "3", context.logger);

            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, primaryIndex);
            var lastSave = context.clusterTestUtils.LastSave(primaryIndex, context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(primaryIndex, lastSave);
            context.clusterTestUtils.Checkpoint(primaryIndex, context.logger);
            context.clusterTestUtils.WaitCheckpoint(primaryIndex, lastSave, context.logger);

            var endpoint = context.endpoints[replicaIndex].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var replica = client.GetServer(endpoint);
            var primaryNodeId = context.clusterTestUtils.GetNodeIdFromNode(primaryIndex, context.logger);
            var manager = ((ClusterProvider)context.nodes[replicaIndex].Provider.StoreWrapper.clusterProvider).replicationManager;
            var primaryManager = ((ClusterProvider)context.nodes[primaryIndex].Provider.StoreWrapper.clusterProvider).replicationManager;
            Task<string> attachTask = null;
            var beginStarted = false;
            var streamAttempted = false;
            var replyRejected = false;
            ExceptionInjectionHelper.EnableException(begin);
            ExceptionInjectionHelper.EnableException(timedOut);
            ExceptionInjectionHelper.EnableException(finished);
            ExceptionInjectionHelper.EnableException(cleanup);
            ExceptionInjectionHelper.EnableException(draining);
            ExceptionInjectionHelper.EnableException(primaryFinished);
            ExceptionInjectionHelper.EnableException(streamStarting);
            ExceptionInjectionHelper.EnableException(endedReply);
            try
            {
                attachTask = AttachAsync();
                await ExceptionInjectionHelper.WaitOnClearAsync(begin).WaitAsync(cancellationToken);
                beginStarted = true;
                Assert.That(ExceptionInjectionHelper.IsEnabled(timedOut), Is.True,
                    "BEGIN_RECOVERY must start before the replica's attach timeout expires.");
                await ExceptionInjectionHelper.WaitOnClearAsync(timedOut).WaitAsync(cancellationToken);
                await ExceptionInjectionHelper.WaitOnClearAsync(cleanup).WaitAsync(cancellationToken);

                // Once BEGIN_RECOVERY starts, any attach error must wait for the entire handler to finish.
                Assert.That(manager.currentRecoveryStatus, Is.EqualTo(RecoveryStatus.ClusterReplicate),
                    "The replica's own attach timeout must not release recovery exclusion while BEGIN_RECOVERY is executing.");
                Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.False);
                Assert.That(manager.TryBeginReplicaRecovery(Guid.Empty, out _), Is.False, "Additional recovery must fail without waiting.");
                ExceptionInjectionHelper.EnableException(cleanup);
                await ExceptionInjectionHelper.WaitOnClearAsync(draining).WaitAsync(cancellationToken);
                Assert.That(attachTask.IsCompleted, Is.False, "A synchronous attach must wait for the recovery handler.");
                Assert.That(manager.currentRecoveryStatus, Is.EqualTo(RecoveryStatus.ClusterReplicate));
            }
            finally
            {
                // Restore ownership only to let a failing baseline finish the paused handler safely.
                var recoveryReacquired = beginStarted && manager.currentRecoveryStatus == RecoveryStatus.NoRecovery &&
                    manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false);
                ExceptionInjectionHelper.SuspendParking();
                try
                {
                    ExceptionInjectionHelper.DisableException(begin);
                    ExceptionInjectionHelper.DisableException(cleanup);
                    if (beginStarted)
                        await ExceptionInjectionHelper.WaitOnClearAsync(finished).WaitAsync(TimeSpan.FromSeconds(15));
                    if (recoveryReacquired)
                        manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
                    if (attachTask != null)
                        await attachTask.WaitAsync(TimeSpan.FromSeconds(15));
                    if (beginStarted)
                        await ExceptionInjectionHelper.WaitOnClearAsync(primaryFinished).WaitAsync(TimeSpan.FromSeconds(15));
                    streamAttempted = !ExceptionInjectionHelper.IsEnabled(streamStarting);
                    replyRejected = !ExceptionInjectionHelper.IsEnabled(endedReply);
                }
                finally
                {
                    ExceptionInjectionHelper.DisableException(timedOut);
                    ExceptionInjectionHelper.DisableException(finished);
                    ExceptionInjectionHelper.DisableException(draining);
                    ExceptionInjectionHelper.DisableException(primaryFinished);
                    ExceptionInjectionHelper.DisableException(streamStarting);
                    ExceptionInjectionHelper.DisableException(endedReply);
                    ExceptionInjectionHelper.ResumeParking();
                }
            }

            Assert.That(await attachTask, Does.Contain("timed out"));
            Assert.That(manager.currentRecoveryStatus, Is.EqualTo(RecoveryStatus.NoRecovery));
            Assert.That(manager.TryBeginReplicaRecovery(Guid.Empty, out _), Is.False, "Cleanup must reject late recovery.");
            Assert.That(replyRejected, Is.True, "Storage recovery must succeed and then explicitly reject the ended attach's reply.");
            Assert.That(streamAttempted, Is.False,
                "The primary must receive an error instead of an offset and must not start AOF streaming.");
            Assert.That(primaryManager.AofSyncDriverStore.AofSyncDriverCount, Is.Zero,
                "The primary must remove the failed sync's provisional AOF driver.");
            var config = ((ClusterProvider)context.nodes[replicaIndex].Provider.StoreWrapper.clusterProvider).clusterManager.CurrentConfig;
            Assert.That(config.LocalNodeRole, Is.EqualTo(restorePrimary ? Garnet.cluster.NodeRole.PRIMARY : Garnet.cluster.NodeRole.REPLICA));

            async Task<string> AttachAsync()
            {
                if (!restorePrimary)
                {
                    // Resync failures retain the replica role, so role checks cannot reject a stale stream.
                    Garnet.cluster.Server.Replication.ReplicateSyncOptions options = new(primaryNodeId, Background: false, Force: false,
                        TryAddReplica: true, AllowReplicaResetOnFailure: false, UpgradeLock: false);
                    var (_, error) = await (diskless
                        ? manager.TryReplicateDisklessSyncAsync(null, options)
                        : manager.TryReplicateDiskbasedSyncAsync(null, options));
                    return global::System.Text.Encoding.ASCII.GetString(error.Span);
                }

                try
                {
                    return (string)await replica.ExecuteAsync("CLUSTER", "REPLICATE", primaryNodeId, "SYNC");
                }
                catch (RedisServerException ex)
                {
                    return ex.Message;
                }
            }
        }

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

        [Test, CancelAfter(60_000)]
        public async Task DiskbasedReattachReplacesUnremovedAofSyncDriver(CancellationToken cancellationToken)
        {
            const int primaryIndex = 0, replicaIndex = 1;
            const ExceptionInjectionType hold = ExceptionInjectionType.Replication_Hold_Before_AofSyncDriver_Removal;
            const ExceptionInjectionType beforeRemoval = ExceptionInjectionType.Replication_Signal_Before_AofSyncDriver_Removal;
            const ExceptionInjectionType afterRemoval = ExceptionInjectionType.Replication_Signal_After_AofSyncDriver_Removal;

            context.CreateInstances(2, enableAOF: true);
            context.CreateConnection();
            _ = context.clusterTestUtils.SimpleSetupCluster(1, 1, logger: context.logger);

            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[primaryIndex]], allowAdmin: true));
            var db = client.GetDatabase();
            Assert.That(db.StringSet("before-reattach", "v1"), Is.True);
            context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger, cancellationToken);

            var store = ((ClusterProvider)context.nodes[primaryIndex].Provider.StoreWrapper.clusterProvider).replicationManager.AofSyncDriverStore;
            var replicaId = context.clusterTestUtils.ClusterMyId(replicaIndex, context.logger);
            var oldDriver = store.TryGetDriver(replicaId);
            Assert.That(oldDriver, Is.Not.Null);
            Assert.That(store.AofSyncDriverCount, Is.EqualTo(1));

            ExceptionInjectionHelper.EnableException(hold);
            ExceptionInjectionHelper.EnableException(beforeRemoval);
            ExceptionInjectionHelper.EnableException(afterRemoval);
            try
            {
                context.nodes[replicaIndex].Dispose(false);
                context.nodes[replicaIndex] = null;
                await ExceptionInjectionHelper.WaitOnClearAsync(beforeRemoval).WaitAsync(cancellationToken);

                Assert.That(store.AofSyncDriverCount, Is.EqualTo(1),
                    "The old driver must still be registered when reattach begins.");
                Assert.That(store.TryGetDriver(replicaId), Is.SameAs(oldDriver));

                context.nodes[replicaIndex] = context.CreateInstance(
                    context.clusterTestUtils.GetEndPoint(replicaIndex),
                    tryRecover: true,
                    enableAOF: true,
                    cleanClusterConfig: false);
                context.nodes[replicaIndex].Start();

                await context.clusterTestUtils.WaitForConnectedReplicaCountAsync(primaryIndex, 1, context.logger).WaitAsync(cancellationToken);
                context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger, cancellationToken);

                Assert.That(store.AofSyncDriverCount, Is.EqualTo(1),
                    "Reattach must replace the old driver rather than registering a duplicate.");
                var replacementDriver = store.TryGetDriver(replicaId);
                Assert.That(replacementDriver, Is.Not.Null.And.Not.SameAs(oldDriver));

                ExceptionInjectionHelper.DisableException(hold);
                await ExceptionInjectionHelper.WaitOnClearAsync(afterRemoval).WaitAsync(cancellationToken);

                Assert.That(store.AofSyncDriverCount, Is.EqualTo(1),
                    "Late cleanup of the old driver must not remove the replacement driver.");
                Assert.That(store.TryGetDriver(replicaId), Is.SameAs(replacementDriver));

                Assert.That(db.StringSet("after-reattach", "v2"), Is.True);
                context.clusterTestUtils.WaitForReplicaAofSync(primaryIndex, replicaIndex, context.logger, cancellationToken);

                using var replicaClient = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[replicaIndex]], allowAdmin: true));
                var replica = replicaClient.GetServer(context.endpoints[replicaIndex]);
                replica.Execute("READONLY");
                Assert.That(replica.Execute("GET", ["after-reattach"], CommandFlags.NoRedirect).ToString(), Is.EqualTo("v2"));
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(hold);
                ExceptionInjectionHelper.DisableException(beforeRemoval);
                ExceptionInjectionHelper.DisableException(afterRemoval);
            }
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
            Assert.That(manager.InitializeReplicaReplayDriver(0, null, out _), Is.True);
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
        public async Task StaleRecoveryDoesNotConsumeNewAttachAdmission([Values] bool diskless, CancellationToken cancellationToken)
        {
            context.CreateInstances(1, enableAOF: true, enableDisklessSync: diskless);
            var provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            var manager = provider.replicationManager;
            var address = AofAddress.Create(1, 64);
            try
            {
                Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
                var previousAttachId = manager.OpenReplicaRecovery();
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);

                Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
                var currentAttachId = manager.OpenReplicaRecovery();
                Assert.That(currentAttachId, Is.Not.EqualTo(previousAttachId));

                var malformed = Assert.CatchAsync(async () => await RecoverAsync(currentAttachId, invalidVersion: true).WaitAsync(cancellationToken));
                Assert.That(malformed.Message, Does.Contain("Invalid replication metadata"));

                // A delayed request from the previous attach must not consume the current attach's admission.
                var stale = Assert.CatchAsync(async () => await RecoverAsync(previousAttachId).WaitAsync(cancellationToken));
                Assert.That(stale.Message, Does.Contain("Replica recovery rejected"));
                Assert.That(manager.TryBeginReplicaRecovery(currentAttachId, out var guard), Is.True);
                using (guard)
                {
                    Assert.That(manager.TryBeginReplicaRecovery(currentAttachId, out _), Is.False);
                    Assert.That(guard.TryAuthorizeReply(), Is.True, "A new attach must reset reply authorization after the previous attach ended.");
                }

                var duplicate = Assert.CatchAsync(async () => await RecoverAsync(currentAttachId).WaitAsync(cancellationToken));
                Assert.That(duplicate.Message, Does.Contain("Replica recovery rejected"));
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                if (manager.currentRecoveryStatus != RecoveryStatus.NoRecovery)
                    manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }

            async Task<string> RecoverAsync(Guid attachId, bool invalidVersion = false)
            {
                // The attach identity is bound to the connection name
                using var bound = new GarnetClientSession(context.endpoints[0], new NetworkBufferSettings(1 << 20, 1 << 17),
                    clientName: ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, attachId));
                await bound.ConnectAsync(token: cancellationToken);

                if (diskless)
                {
                    var payload = new SyncMetadata(
                        fullSync: false,
                        originNodeRole: Garnet.cluster.NodeRole.PRIMARY,
                        originNodeId: provider.clusterManager.CurrentConfig.LocalNodeId,
                        currentPrimaryReplId: manager.PrimaryReplId,
                        currentStoreVersion: 0,
                        currentAofBeginAddress: address,
                        currentAofTailAddress: address,
                        currentReplicationOffset: address,
                        checkpointEntry: null).ToByteArray();
                    if (invalidVersion)
                        payload = payload[..5];
                    return await bound.ExecuteClusterAttachSync(payload);
                }

                var diskPayload = new CheckpointEntry(1).ToByteArray();
                if (invalidVersion)
                    diskPayload = diskPayload[..5];
                return await bound.ExecuteClusterBeginReplicaRecover(false, 0, manager.PrimaryReplId, diskPayload, address.Span, address.Span);
            }
        }

        [TestCase("not-a-bool", "0")]
        [TestCase("0", "not-a-number")]
        [CancelAfter(30_000)]
        public async Task MalformedRecoveryArgumentsDoNotConsumeAdmission(string recoverStore, string replayMap, CancellationToken cancellationToken)
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            var attachId = manager.OpenReplicaRecovery();
            try
            {
                using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([context.endpoints[0]], allowAdmin: true));
                var server = client.GetServer(context.endpoints[0]);
                var name = ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, attachId);
                await server.ExecuteAsync("CLIENT", "SETNAME", name).WaitAsync(cancellationToken);

                var address = AofAddress.Create(1, 64).Span.ToArray();
                var checkpoint = new CheckpointEntry(1).ToByteArray();
                var error = Assert.ThrowsAsync<RedisServerException>(async () =>
                    await server.ExecuteAsync("CLUSTER", "BEGIN_REPLICA_RECOVER", recoverStore, replayMap,
                        manager.PrimaryReplId, checkpoint, address, address).WaitAsync(cancellationToken));
                Assert.That(error.Message, Does.Contain("value is not a boolean"));

                var result = await server.ExecuteAsync("CLUSTER", "BEGIN_REPLICA_RECOVER", "0", "0",
                    manager.PrimaryReplId, checkpoint, address, address).WaitAsync(cancellationToken);
                Assert.That(result.ToString(), Is.EqualTo("64"));

                var duplicate = Assert.ThrowsAsync<RedisServerException>(async () =>
                    await server.ExecuteAsync("CLUSTER", "BEGIN_REPLICA_RECOVER", "0", "0",
                        manager.PrimaryReplId, checkpoint, address, address).WaitAsync(cancellationToken));
                Assert.That(duplicate.Message, Does.Contain("Replica recovery rejected"));
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync(attachId);
                manager.CompleteReplicaAttach(attachId);
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test]
        public void CheckpointEntryRoundTrips()
        {
            var entry = new CheckpointEntry(1);
            entry.metadata.storeVersion = 42;
            entry.metadata.storeHlogToken = Guid.NewGuid();
            entry.metadata.storePrimaryReplId = "primary";

            var read = CheckpointEntry.FromByteArray(entry.ToByteArray());
            Assert.That(read.metadata.storeVersion, Is.EqualTo(entry.metadata.storeVersion));
            Assert.That(read.metadata.storeHlogToken, Is.EqualTo(entry.metadata.storeHlogToken));
            Assert.That(read.metadata.storePrimaryReplId, Is.EqualTo(entry.metadata.storePrimaryReplId));
        }

        [Test]
        public void ConnectionNameCarriesAttachIdentity()
        {
            var id = Guid.NewGuid();
            foreach (var role in new[] { ReplicaAttachConnectionName.ReplicaAttach, ReplicaAttachConnectionName.CheckpointTransfer })
            {
                Assert.That(ReplicaAttachConnectionName.TryParse(ReplicaAttachConnectionName.Create(role, id), out var parsed), Is.True);
                Assert.That(parsed, Is.EqualTo(id));
                Assert.That(ReplicaAttachConnectionName.TryParse(ReplicaAttachConnectionName.Create(role, null), out _), Is.False);
            }
            Assert.That(ReplicaAttachConnectionName.TryParse("role:nonsense", out _), Is.False);
        }

#if DEBUG
        [Test, CancelAfter(60_000)]
        public async Task ReplicaAttachTimeoutWaitsForAdmittedTransfer([Values] bool diskless, CancellationToken cancellationToken)
        {
            TestUtils.IgnoreIfExceptionInjectionDisabled();
            const ExceptionInjectionType pause = ExceptionInjectionType.Replication_Pause_Attach_Transfer;
            const ExceptionInjectionType timedOut = ExceptionInjectionType.Replication_Signal_Replica_Attach_Timeout;
            const ExceptionInjectionType draining = ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining;
            context.CreateInstances(2, enableAOF: true, enableDisklessSync: diskless, replicaSyncTimeout: 60, timeout: 30);
            context.CreateConnection();
            _ = context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], addslot: true, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(0, 1, logger: context.logger);
            context.clusterTestUtils.SetConfigEpoch(1, 2, logger: context.logger);
            context.clusterTestUtils.Meet(0, 1, logger: context.logger);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1, logger: context.logger);
            context.clusterTestUtils.ConfigSet(1, "repl-attach-timeout", "3", context.logger);
            context.kvPairs = [];
            context.PopulatePrimary(ref context.kvPairs, keyLength: 32, kvpairCount: 16, 0);
            var lastSave = context.clusterTestUtils.LastSave(0, context.logger);
            context.clusterTestUtils.WaitUntilNextSecond(0, lastSave);
            context.clusterTestUtils.Checkpoint(0, context.logger);
            context.clusterTestUtils.WaitCheckpoint(0, lastSave, context.logger);

            var endpoint = context.endpoints[1].ToIPEndPoint();
            using var client = ConnectionMultiplexer.Connect(TestUtils.GetConfig([endpoint], allowAdmin: true));
            var replica = client.GetServer(endpoint);
            var primaryId = context.clusterTestUtils.GetNodeIdFromNode(0, context.logger);
            var manager = ((ClusterProvider)context.nodes[1].Provider.StoreWrapper.clusterProvider).replicationManager;
            Task<string> attach = null;
            ExceptionInjectionHelper.EnableException(pause);
            ExceptionInjectionHelper.EnableException(timedOut);
            ExceptionInjectionHelper.EnableException(draining);
            try
            {
                attach = AttachAsync();
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(cancellationToken);
                await ExceptionInjectionHelper.WaitOnClearAsync(timedOut).WaitAsync(cancellationToken);
                await ExceptionInjectionHelper.WaitOnClearAsync(draining).WaitAsync(cancellationToken);
                Assert.That(attach.IsCompleted, Is.False);
                Assert.That(manager.currentRecoveryStatus, Is.EqualTo(RecoveryStatus.ClusterReplicate));
            }
            finally
            {
                ExceptionInjectionHelper.SuspendParking();
                try
                {
                    ExceptionInjectionHelper.DisableException(pause);
                    ExceptionInjectionHelper.DisableException(timedOut);
                    ExceptionInjectionHelper.DisableException(draining);
                    if (attach != null)
                        await attach.WaitAsync(TimeSpan.FromSeconds(20));
                }
                finally
                {
                    ExceptionInjectionHelper.ResumeParking();
                }
            }

            Assert.That(await attach, Does.Contain("timed out"));
            Assert.That(manager.currentRecoveryStatus, Is.EqualTo(RecoveryStatus.NoRecovery));

            async Task<string> AttachAsync()
            {
                try
                {
                    return (string)await replica.ExecuteAsync("CLUSTER", "REPLICATE", primaryId, "SYNC");
                }
                catch (RedisServerException ex)
                {
                    return ex.Message;
                }
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task AttachCleanupDrainsAdmittedTransfer([Values("SNAPSHOT_DATA", "SYNC", "FLUSHALL")] string command, CancellationToken cancellationToken)
        {
            TestUtils.IgnoreIfExceptionInjectionDisabled();
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.recvCheckpointHandler = new ReceiveCheckpointHandler((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider);
            var attachId = manager.OpenReplicaRecovery();
            Assert.That(manager.TryEnterReplicaAttach(null, out var legacyGuard), Is.True);
            legacyGuard.Dispose();
            Assert.That(manager.TryEnterReplicaAttach(Guid.NewGuid(), out _), Is.False);
            var clientName = ReplicaAttachConnectionName.Create(ReplicaAttachConnectionName.CheckpointTransfer, attachId);
            using var client = new GarnetClientSession(context.endpoints[0], new NetworkBufferSettings(1 << 20, 1 << 17), clientName: clientName);
            using var lateClient = new GarnetClientSession(context.endpoints[0], new NetworkBufferSettings(1 << 20, 1 << 17), clientName: clientName);
            await client.ConnectAsync(token: cancellationToken);
            await lateClient.ConnectAsync(token: cancellationToken);

            const ExceptionInjectionType pause = ExceptionInjectionType.Replication_Pause_Attach_Transfer;
            Task<string> operation = null;
            Task drain = null;
            ExceptionInjectionHelper.EnableException(pause);
            try
            {
                operation = SendAsync(client);
                await ExceptionInjectionHelper.WaitOnClearAsync(pause).WaitAsync(cancellationToken);
                drain = manager.DrainReplicaRecoveryAsync(attachId, new TimeoutException("Attach timed out")).AsTask();
                Assert.That(drain.IsCompleted, Is.False, "Cleanup must wait for the admitted transfer.");
                Assert.That(manager.TryEnterReplicaAttach(attachId, out _), Is.False);
                Assert.That(manager.TryEnterReplicaAttach(null, out _), Is.False);
                var error = Assert.CatchAsync(async () => await SendAsync(lateClient).WaitAsync(cancellationToken));
                Assert.That(error.Message, Does.Contain(command == "SNAPSHOT_DATA" ? "No active checkpoint transfer" : "Replica recovery rejected"));
            }
            finally
            {
                ExceptionInjectionHelper.EnableException(pause);
                if (operation != null)
                    await operation.WaitAsync(TimeSpan.FromSeconds(10));
                if (drain != null)
                    await drain.WaitAsync(TimeSpan.FromSeconds(10));
                else
                    await manager.DrainReplicaRecoveryAsync(attachId);
                manager.recvCheckpointHandler?.Dispose();
                manager.recvCheckpointHandler = null;
                manager.CompleteReplicaAttach(attachId);
                ExceptionInjectionHelper.DisableException(pause);
            }
            Assert.That(manager.TryEnterReplicaAttach(null, out var noAttachGuard), Is.True);
            Assert.That(noAttachGuard.IsActive, Is.False);
            Assert.DoesNotThrow(noAttachGuard.Dispose);
            Assert.That(manager.TryEnterReplicaAttach(attachId, out _), Is.False);

            Task<string> SendAsync(GarnetClientSession session) => command switch
            {
                "SNAPSHOT_DATA" => session.ExecuteClusterSnapshotData(Guid.Empty.ToByteArray(), (int)CheckpointFileType.STORE_SNAPSHOT, 0, []),
                "SYNC" => session.ExecuteAsync("CLUSTER", "SYNC", "primary", "\0\0\0\0"),
                _ => session.ExecuteAsync("CLUSTER", "FLUSHALL")
            };
        }
#endif

        [Test, CancelAfter(30_000)]
        public async Task CompletedRecoveryKeepsOneShotAdmissionConsumed()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            var attachId = manager.OpenReplicaRecovery();
            try
            {
                Assert.That(manager.TryBeginReplicaRecovery(Guid.NewGuid(), out _), Is.False);
                Assert.That(manager.TryBeginReplicaRecovery(attachId, out var recovery), Is.True);
                recovery.Dispose();

                Assert.That(manager.TryBeginReplicaRecovery(attachId, out _), Is.False);
                Assert.That(manager.TryEnterReplicaAttach(attachId, out _), Is.False);
                Assert.That(manager.TryEnterReplicaAttach(null, out var legacy), Is.True);
                using (legacy)
                    Assert.That(legacy.IsActive, Is.True);
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync(attachId);
                manager.CompleteReplicaAttach(attachId);
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task RecoveryAndTransfersShareAttachDrain(CancellationToken cancellationToken)
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            var attachId = manager.OpenReplicaRecovery();
            Task drain = null;
            try
            {
                Assert.That(manager.TryEnterReplicaAttach(Guid.NewGuid(), out _), Is.False);
                Assert.That(manager.TryEnterReplicaAttach(attachId, out var transfer), Is.True);
                using (transfer)
                {
                    Assert.That(manager.TryBeginReplicaRecovery(attachId, out var recovery), Is.True);
                    using (recovery)
                    {
                        Assert.That(manager.TryBeginReplicaRecovery(attachId, out _), Is.False);
                        Assert.That(manager.TryEnterReplicaAttach(attachId, out _), Is.False);
                        Assert.That(manager.TryEnterReplicaAttach(null, out var legacy), Is.True);
                        using (legacy)
                        {
                            drain = manager.DrainReplicaRecoveryAsync(attachId, new TimeoutException()).AsTask();
                            Assert.That(drain.IsCompleted, Is.False);
                            Assert.That(manager.TryEnterReplicaAttach(null, out _), Is.False);
                        }
                        Assert.That(drain.IsCompleted, Is.False, "Recovery and the tagged transfer are still active.");
                    }
                    Assert.That(manager.TryBeginReplicaRecovery(attachId, out _), Is.False);
                    Assert.That(drain.IsCompleted, Is.False, "The tagged transfer is still active.");
                }
                await drain.WaitAsync(cancellationToken);
            }
            finally
            {
                if (drain != null)
                    await drain.WaitAsync(cancellationToken);
                else
                    await manager.DrainReplicaRecoveryAsync(attachId);
                manager.CompleteReplicaAttach(attachId);
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplicaRecoveryReplyRequiresLiveAttach([Values] bool attachEnded)
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            try
            {
                var attachId = manager.OpenReplicaRecovery();
                Assert.That(manager.TryBeginReplicaRecovery(attachId, out var guard), Is.True);
                ValueTask drain = default;
                using (guard)
                {
                    if (attachEnded)
                    {
                        drain = manager.DrainReplicaRecoveryAsync(attachId, new TimeoutException("Attach timed out"));
                        Assert.That(drain.IsCompleted, Is.False);
                    }
                    Assert.That(guard.TryAuthorizeReply(), Is.EqualTo(!attachEnded));
                    Assert.That(guard.TryAuthorizeReply(), Is.False, "Success can be authorized at most once per attach.");
                }
                await drain;
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplicaRecoveryDrainWithoutActiveHandlerCompletesSilently()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            var capture = context.CaptureNodeLogs();
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            try
            {
                var attachId = manager.OpenReplicaRecovery();
                var drain = manager.DrainReplicaRecoveryAsync(attachId, new TimeoutException("Attach timed out"));
                Assert.That(drain.IsCompletedSuccessfully, Is.True);
                await drain;
                Assert.That(capture.EntriesWithField("attachId", attachId), Is.Empty);
                Assert.That(manager.TryBeginReplicaRecovery(attachId, out _), Is.False);
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplicaStreamAttachIsCurrentUntilReplacedOrFailed()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            try
            {
                var first = manager.OpenReplicaRecovery();
                await manager.DrainReplicaRecoveryAsync(first);

                // A completed attach keeps accepting its AOF stream
                Assert.That(manager.IsCurrentReplicaAttach(first), Is.True);

                // A new attach fences the previous stream
                var second = manager.OpenReplicaRecovery();
                Assert.That(manager.IsCurrentReplicaAttach(first), Is.False);
                Assert.That(manager.IsCurrentReplicaAttach(second), Is.True);

                // A failed attach fences its own stream
                await manager.DrainReplicaRecoveryAsync(second, new TimeoutException("Attach timed out"));
                Assert.That(manager.IsCurrentReplicaAttach(second), Is.False);
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(60_000)]
        public async Task ReplicaRecoveryDrainLogsUntilActiveRecoveryCompletes()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            var capture = context.CaptureNodeLogs();
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            try
            {
                var attachId = manager.OpenReplicaRecovery();
                Assert.That(manager.TryBeginReplicaRecovery(attachId, out var guard), Is.True);
                ValueTask drain;
                using (guard)
                {
                    var failure = new TimeoutException("Attach timed out");
                    drain = manager.DrainReplicaRecoveryAsync(attachId, failure);
                    Assert.That(drain.IsCompleted, Is.False);
                    var initial = capture.EntriesWithField("attachId", attachId);
                    Assert.That(initial, Has.Count.EqualTo(1));
                    Assert.That(initial[0].Level, Is.EqualTo(LogLevel.Warning));
                    Assert.That(initial[0].Field("reason"), Is.EqualTo("timeout"));
                    Assert.That(initial[0].Exception, Is.SameAs(failure));

                    Assert.That(() => capture.EntriesWithField("attachId", attachId).Count,
                        Is.GreaterThanOrEqualTo(2).After(45_000, 100));
                    var periodic = capture.EntriesWithField("attachId", attachId)[1];
                    Assert.That(periodic.Level, Is.EqualTo(LogLevel.Warning));
                    Assert.That(periodic.Field("reason"), Is.EqualTo("timeout"));
                    Assert.That(periodic.State["elapsedSeconds"], Is.GreaterThan(0d));
                    Assert.That(drain.IsCompleted, Is.False, "A diagnostic interval must not abandon active recovery.");
                }
                await drain;
                Assert.That(manager.IsRecovering, Is.True, "Draining must leave recovery exclusion owned by attach cleanup.");
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test, CancelAfter(60_000)]
        public async Task ReplicaAttachDrainLogsUntilActiveTransferCompletes()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            var capture = context.CaptureNodeLogs();
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            var attachId = manager.OpenReplicaRecovery();
            Task drain = null;
            try
            {
                Assert.That(manager.TryEnterReplicaAttach(attachId, out var guard), Is.True);
                using (guard)
                {
                    drain = manager.DrainReplicaRecoveryAsync(attachId).AsTask();
                    Assert.That(drain.IsCompleted, Is.False);
                    var initial = capture.EntriesWithField("attachId", attachId);
                    Assert.That(initial, Has.Count.EqualTo(1));
                    Assert.That(initial[0].Level, Is.EqualTo(LogLevel.Warning));
                    Assert.That(initial[0].Field("activeOperations"), Is.EqualTo("1"));

                    Assert.That(() => capture.EntriesWithField("attachId", attachId).Count,
                        Is.GreaterThanOrEqualTo(2).After(45_000, 100));
                    var periodic = capture.EntriesWithField("attachId", attachId)[1];
                    Assert.That(periodic.Level, Is.EqualTo(LogLevel.Warning));
                    Assert.That(periodic.Field("activeOperations"), Is.EqualTo("1"));
                    Assert.That(periodic.State["elapsedSeconds"], Is.GreaterThan(0d));
                    Assert.That(drain.IsCompleted, Is.False, "A diagnostic interval must not abandon an active transfer.");
                }
                await drain;
            }
            finally
            {
                if (drain != null)
                    await drain;
                else
                    await manager.DrainReplicaRecoveryAsync(attachId);
                manager.CompleteReplicaAttach(attachId);
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [Test]
        public void UntaggedOperationOutsideAttachHasNoOpGuard()
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.TryEnterReplicaAttach(null, out var guard), Is.True);
            Assert.That(guard.IsActive, Is.False);
            Assert.DoesNotThrow(guard.Dispose);
            Assert.That(manager.TryBeginReplicaRecovery(null, out _), Is.False);
        }

        [Test, CancelAfter(30_000)]
        public async Task LegacyRecoveryStillUsesRecoveryGuard(CancellationToken cancellationToken)
        {
            context.CreateInstances(1, enableAOF: true);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            Assert.That(manager.BeginRecovery(RecoveryStatus.ClusterReplicate, upgradeLock: false), Is.True);
            try
            {
                manager.OpenReplicaRecovery();
                Assert.That(manager.TryBeginReplicaRecovery(null, out var guard), Is.True);
                ValueTask drain;
                using (guard)
                {
                    Assert.That(manager.TryBeginReplicaRecovery(null, out _), Is.False);
                    drain = manager.DrainReplicaRecoveryAsync();
                    Assert.That(drain.IsCompleted, Is.False, "Legacy recovery must still be joined before cleanup.");
                    Assert.That(guard.TryAuthorizeReply(), Is.False, "Legacy recovery must not return success after its attach ends.");
                }
                await drain;
                cancellationToken.ThrowIfCancellationRequested();
                Assert.That(manager.TryBeginReplicaRecovery(null, out _), Is.False);
            }
            finally
            {
                await manager.DrainReplicaRecoveryAsync();
                manager.EndRecovery(RecoveryStatus.NoRecovery, downgradeLock: false);
            }
        }

        [TestCase(0)]
        [TestCase(60)]
        [CancelAfter(30_000)]
        public async Task ReplayDisconnectCancelsIncompleteStreamInitialization(int replicaSyncTimeout)
        {
            context.CreateInstances(1, enableAOF: true, sublogCount: 2, replayTaskCount: 2, replicaSyncTimeout: replicaSyncTimeout);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.ResetReplicaReplayDriverStore();
            var generation = manager.ReplicaReplayDriverStore;
            var cancellation = generation.ReplayCancellationToken;
            var initialize = Task.Factory.StartNew(() =>
            {
                try
                {
                    manager.InitializeReplicaReplayDriver(0, null, out _);
                    return null;
                }
                catch (Exception ex)
                {
                    return ex;
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Task dispose = null;

            try
            {
                Assert.That(() => generation.GetReplayDriver(0), Is.Not.Null.After(5_000, 10),
                    "The first stream must hold its initialization lock before disposal starts.");
                dispose = Task.Factory.StartNew(() => manager.DisposeReplicaReplayDriverStore(generation),
                    CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

                await dispose.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.That(cancellation.IsCancellationRequested, Is.True);
                Assert.That(await initialize.WaitAsync(TimeSpan.FromSeconds(5)), Is.InstanceOf<OperationCanceledException>());
            }
            finally
            {
                // Supply the missing stream so cleanup also completes when cancellation is not delivered.
                if (!initialize.IsCompleted)
                    generation.AddReplicaReplayDriver(1, null);
                await initialize.WaitAsync(TimeSpan.FromSeconds(5));
                if (dispose != null)
                    await dispose.WaitAsync(TimeSpan.FromSeconds(5));
                else
                    manager.DisposeReplicaReplayDriverStore(generation);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task ReplayDisconnectCleanupCanReenterWithoutReconnect()
        {
            context.CreateInstances(1, enableAOF: true, replayTaskCount: 2);
            var manager = ((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).replicationManager;
            manager.ResetReplicaReplayDriverStore();
            var generation = manager.ReplicaReplayDriverStore;
            Assert.That(manager.InitializeReplicaReplayDriver(0, null, out _), Is.True);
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
            Assert.That(manager.InitializeReplicaReplayDriver(0, null, out _), Is.True);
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