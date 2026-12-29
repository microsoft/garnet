// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.cluster;
using Garnet.common;
using Garnet.server;
using NUnit.Framework;

#if DEBUG
using System.Linq;
using Microsoft.Extensions.Logging.Abstractions;
using Tsavorite.core;
#endif

namespace Garnet.test.cluster
{
    [TestFixture, NonParallelizable]
    internal class MigrationSlotsBatchTests : TestBase
    {
        const int KeySendBatchSize = 1024;
        const int KeyCount = KeySendBatchSize + 7;

        ClusterTestContext context;
        ClusterProvider provider;
        MigrateSession session;
        MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>> operation;
        GarnetClientSession source;
        GarnetClientSession target;
        Task<bool> migration;

        [SetUp]
        public void Setup()
        {
            context = new ClusterTestContext();
            context.Setup([]);
        }

        [TearDown]
        public async Task TearDown()
        {
            operation?.Dispose();
            session?.Dispose();
#if DEBUG
            // Release anything still parked without re-arming, so nothing parks again while the migration winds down
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting);
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting);
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.RangeIndex_Migration_After_Deleting);
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Compaction_Hold_After_Enter);
#endif
            try
            {
                if (migration != null)
                {
                    try
                    {
                        await migration.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    catch (OperationCanceledException)
                    {
                        // A cancelled migration completes by throwing.
                    }
                }
            }
            finally
            {
                context.TearDown();
            }
        }

        static string Key(int index) => $"{{slot-batch}}{index:D2}";

        async Task CreateOperationAsync(int depth, bool copy = false, int keyCount = KeyCount, bool prepare = true, int keySendBatchSize = KeySendBatchSize, int deleteBatchSize = 256, bool enableRangeIndexPreview = false, string segmentSize = "1g")
        {
            context.CreateInstances(2, lowMemory: true, memorySize: "32m", pageSize: "16k", segmentSize: segmentSize,
                migrationSendBufferSize: "16k", migrationPipelineDepth: depth, enableRangeIndexPreview: enableRangeIndexPreview);
            context.CreateConnection();
            foreach (var options in context.nodeOptions)
            {
                options.ParallelMigrateTaskCount = 1;
                options.MigrationDeleteBatchSize = deleteBatchSize;
                options.MigrateKeySendBatchSize = keySendBatchSize;
            }
            Assert.That(context.clusterTestUtils.AddDelSlotsRange(0, [(0, 16383)], addslot: true), Is.EqualTo("OK"));
            context.clusterTestUtils.SetConfigEpoch(0, 1);
            context.clusterTestUtils.SetConfigEpoch(1, 2);
            context.clusterTestUtils.Meet(0, 1);
            context.clusterTestUtils.WaitUntilNodeIsKnown(0, 1);
            context.clusterTestUtils.WaitUntilNodeIsKnown(1, 0);

            source = context.clusterTestUtils.GetGarnetClientSession(0);
            target = context.clusterTestUtils.GetGarnetClientSession(1);
            for (var start = 0; start < keyCount; start += 512)
            {
                var writes = new Task<string>[Math.Min(512, keyCount - start)];
                for (var i = 0; i < writes.Length; i++)
                    writes[i] = source.ExecuteAsync("SET", Key(start + i), $"value-{start + i}");
                Assert.That(await Task.WhenAll(writes).WaitAsync(TimeSpan.FromSeconds(10)), Is.All.EqualTo("OK"));
            }

            provider = (ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider;
            if (!prepare)
                return;
            var sourceId = context.clusterTestUtils.GetLocalNodeId(0);
            var targetId = context.clusterTestUtils.GetLocalNodeId(1);
            var endpoint = context.clusterTestUtils.GetEndPoint(1);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            session = new MigrateSession(null, provider, endpoint.Address.ToString(), endpoint.Port, targetId,
                null, null, sourceId, copy, false, 10000, [slot], null, TransferOption.SLOTS);
            Assert.That(await session.TrySetSlotRangesAsync(sourceId, MigrateState.IMPORT), Is.True);
            Assert.That(session.TryPrepareLocalForMigration(), Is.True);
            operation = ((MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[])typeof(MigrateSession)
                .GetField("slotsParallelMigrateOperations", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(session))[0];
            Assert.That(await operation.InitializeAsync(), Is.True);
        }

        Task<bool> StartMigration()
        {
            return migration = RunWorkerAsync();

            async Task<bool> RunWorkerAsync()
            {
                operation.EnterWorker();
                try
                {
                    var log = provider.storeWrapper.store.Log;
                    return await operation.MigrateSlotsAsync(log.BeginAddress, log.TailAddress, log.TailAddress);
                }
                finally
                {
                    operation.ExitWorker();
                }
            }
        }

        async Task<string> TargetAsync(params string[] command)
        {
            Assert.That(await target.ExecuteAsync("ASKING"), Is.EqualTo("OK"));
            return await target.ExecuteAsync(command);
        }

        [Test]
        [CancelAfter(120000)]
        public async Task RangeIndexesRemainProtectedAcrossConfiguredBatches(CancellationToken cancellationToken)
        {
            const int batchSize = 4;
            const int keyCount = batchSize + 3;
            await CreateOperationAsync(3, keyCount: 0, prepare: false, enableRangeIndexPreview: true);
            for (var i = 0; i < keyCount; i++)
            {
                Assert.That(await source.ExecuteAsync("RI.CREATE", Key(i), "DISK", "CACHESIZE", "65536", "MINRECORD", "8")
                    .WaitAsync(cancellationToken), Is.EqualTo("OK"));
                Assert.That(await source.ExecuteAsync("RI.SET", Key(i), "field", $"value-{i}")
                    .WaitAsync(cancellationToken), Is.EqualTo("OK"));
            }

            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            var endpoint = context.clusterTestUtils.GetEndPoint(1);
            Assert.That(provider.migrationManager.TryAddMigrationTask(null, context.clusterTestUtils.GetLocalNodeId(0),
                endpoint.Address.ToString(), endpoint.Port, context.clusterTestUtils.GetLocalNodeId(1),
                null, null, false, false, 10000, [slot], null, TransferOption.SLOTS, out session), Is.True);

            // Replace the worker before starting: a small internal capacity avoids hundreds of native snapshots.
            var operations = (MigrateSession.MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[])typeof(MigrateSession)
                .GetField("slotsParallelMigrateOperations", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(session);
            operations[0].Dispose();
            provider.serverOptions.MigrateKeySendBatchSize = batchSize;
            operations[0] = new(session, new(new BucketedBloomFilter(batchSize)), maxBatchSize: batchSize + 1);
            provider.serverOptions.MigrateKeySendBatchSize = KeySendBatchSize;

            var updatedKey = -1;
#if DEBUG
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Deleting);
#endif
            Assert.That((await session.TryStartMigrationTaskAsync()).Success, Is.True);
#if DEBUG
            Assert.That(() => ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting),
                Is.False.After(15000).PollEvery(10));
            updatedKey = Enumerable.Range(0, keyCount).First(index => CanAccessKey(index, readOnly: false));
            Assert.That(await source.ExecuteAsync("RI.SET", Key(updatedKey), "field", "updated")
                .WaitAsync(cancellationToken), Is.EqualTo("OK"));
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting);
            Assert.That(() => ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.RangeIndex_Migration_After_Deleting),
                Is.False.After(30000).PollEvery(10));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(batchSize.ToString()),
                "Only the protected batch may be transmitted before its deletion barrier.");

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Deleting);
            Assert.That(() => ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting),
                Is.False.After(15000).PollEvery(10));
            var pendingKeys = Enumerable.Range(0, keyCount).Where(KeyExists).ToArray();
            Assert.That(pendingKeys, Has.Length.EqualTo(keyCount - batchSize));
            foreach (var index in pendingKeys)
            {
                Assert.That(CanAccessKey(index, readOnly: false), Is.False);
                Assert.That(CanAccessKey(index, readOnly: true), Is.True);
            }
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Transmitting);
            Assert.That(() => ExceptionInjectionHelper.IsEnabled(ExceptionInjectionType.RangeIndex_Migration_After_Deleting),
                Is.False.After(30000).PollEvery(10));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            foreach (var index in pendingKeys)
            {
                Assert.That(CanAccessKey(index, readOnly: false), Is.False);
                Assert.That(CanAccessKey(index, readOnly: true), Is.False);
            }
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.RangeIndex_Migration_After_Deleting);
#endif
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            context.clusterTestUtils.WaitForSlotOwnership(1, context.clusterTestUtils.GetLocalNodeId(1), [slot, slot]);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            for (var i = 0; i < keyCount; i++)
            {
                Assert.That(await target.ExecuteAsync("RI.GET", Key(i), "field").WaitAsync(cancellationToken),
                    Is.EqualTo(i == updatedKey ? "updated" : $"value-{i}"));
            }
        }

        [Test]
        public async Task TransfersAcrossSmallBatches([Values(1, 3)] int depth, [Values] bool copy)
        {
            await CreateOperationAsync(depth, copy);
            Assert.That(await StartMigration().WaitAsync(TimeSpan.FromSeconds(20)), Is.True);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(copy ? KeyCount.ToString() : "0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(KeyCount.ToString()));
            for (var i = 0; i < KeyCount; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo($"value-{i}"));
        }

        [Test]
        public async Task TransfersMixedInlineAndChunkedRecords([Values(1, 3)] int depth, [Values] bool evict)
        {
            const int count = 48;
            await CreateOperationAsync(depth, keyCount: count);
            var expected = new string[count];
            for (var i = 0; i < count; i++)
            {
                var length = (i % 4) switch { 0 => 32, 1 => 1024, 2 => 4096, _ => 32768 };
                expected[i] = new string((char)('a' + i % 26), length);
                Assert.That(await source.ExecuteAsync("SET", Key(i), expected[i]), Is.EqualTo("OK"));
            }
            if (evict)
                provider.storeWrapper.store.Log.FlushAndEvict(wait: true);

            Assert.That(await StartMigration().WaitAsync(TimeSpan.FromSeconds(30)), Is.True);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(count.ToString()));
            for (var i = 0; i < count; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo(expected[i]));
        }

        [TestCase(255, false, 256)]
        [TestCase(256, false, 256)]
        [TestCase(257, false, 256)]
        [TestCase(513, false, 256)]
        [TestCase(513, true, 512)]
        [TestCase(513, false, 1)]
        [TestCase(513, false, 64)]
        [TestCase(513, false, 512)]
        [TestCase(513, false, int.MaxValue)]
        public async Task TransfersAcrossDeletionBatchBoundaries(int keyCount, bool copy, int deleteBatchSize)
        {
            await CreateOperationAsync(3, copy, keyCount: keyCount, deleteBatchSize: deleteBatchSize);
            Assert.That(await StartMigration().WaitAsync(TimeSpan.FromSeconds(20)), Is.True);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(copy ? keyCount.ToString() : "0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            for (var i = 0; i < keyCount; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo($"value-{i}"));
        }

        [TestCase(256)]
        [TestCase(512)]
        public async Task DeleteSlotsSkipsNamespacedAndDeferredKeysAcrossBatches(int deleteBatchSize)
        {
            const int keyCount = 260;
            await CreateOperationAsync(3, keyCount: keyCount, deleteBatchSize: deleteBatchSize);
            var vectorKey = Encoding.ASCII.GetBytes(Key(127));
            var rangeKey = Encoding.ASCII.GetBytes(Key(258));
            operation.EncounteredVectorSet(vectorKey, [], null);
            operation.AddRangeIndexKey(rangeKey);
            for (var i = 0; i < keyCount; i++)
            {
                var key = Encoding.ASCII.GetBytes(Key(i));
                Assert.That(i == 1
                    ? operation.BatchKeys.TryAddItem([1], key)
                    : operation.BatchKeys.TryAddItem(key), Is.True);
            }

            operation.DeleteKeys();

            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("3"));
            foreach (var (_, key, hasNamespace) in operation.BatchKeys)
            {
                var retained = hasNamespace || key.ReadOnlySpan.SequenceEqual(vectorKey) || key.ReadOnlySpan.SequenceEqual(rangeKey);
                Assert.That(operation.LocalSession.BasicGarnetApi.EXISTS(key), Is.EqualTo(retained ? GarnetStatus.OK : GarnetStatus.NOTFOUND));
            }
        }

        [Test]
        public async Task EmptyScanCompletesWithoutShipping()
        {
            await CreateOperationAsync(3, keyCount: 0);
            Assert.That(await StartMigration().WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
        }

        [Test]
        public async Task CompletedScanRetiresBatchWithoutClearingMembership()
        {
            await CreateOperationAsync(3, keyCount: 1);
            Assert.That(await StartMigration().WaitAsync(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await TargetAsync("GET", Key(0)), Is.EqualTo("value-0"));
            Assert.That(operation.BatchKeys.IsEmpty, Is.True);
            var hash = HashUtils.MurmurHash2x64A(Encoding.ASCII.GetBytes(Key(0)));
            Assert.That(operation.BatchProtection.Contains(hash), Is.True,
                "Completion must not physically clear the final batch's bitmap.");
            Assert.That(operation.State, Is.EqualTo(BatchState.Idle));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task MigrationFailsWhenRevivificationPauseIsNotObserved(CancellationToken cancellationToken)
        {
            await CreateOperationAsync(1, prepare: false, keyCount: 1);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));

            // A thread that holds the store epoch without refreshing it keeps the revivification pause from being observed.
            var epoch = provider.storeWrapper.DefaultDatabase.Epoch;
            using var held = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            var holder = new Thread(() =>
            {
                epoch.Resume();
                try
                {
                    held.Set();
                    release.Wait();
                }
                finally
                {
                    epoch.Suspend();
                }
            });
            holder.Start();
            held.Wait(cancellationToken);
            try
            {
                var endpoint = context.clusterTestUtils.GetEndPoint(1);
                Assert.That(provider.migrationManager.TryAddMigrationTask(null, context.clusterTestUtils.GetLocalNodeId(0),
                    endpoint.Address.ToString(), endpoint.Port, context.clusterTestUtils.GetLocalNodeId(1),
                    null, null, false, false, 200, [slot], null, TransferOption.SLOTS, out session), Is.True);
                Assert.That((await session.TryStartMigrationTaskAsync()).Success, Is.True);
                Assert.That(() => session.Status, Is.EqualTo(MigrateState.FAIL).After(10000).PollEvery(10));
            }
            finally
            {
                release.Set();
                holder.Join();
            }

            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(SlotState(0, slot), Is.EqualTo(Garnet.cluster.SlotState.STABLE));
            Assert.That(SlotState(1, slot), Is.EqualTo(Garnet.cluster.SlotState.STABLE));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("1"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));

            // The failed pause was undone: a later migration of the slot completes.
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo("1"));
        }

        Garnet.cluster.SlotState SlotState(int node, int slot)
            => ((ClusterProvider)context.nodes[node].Provider.StoreWrapper.clusterProvider).clusterManager.CurrentConfig.GetState((ushort)slot);

#if DEBUG
        [TestCase(1024)]
        [TestCase(1025)]
        [TestCase(4096)]
        [CancelAfter(30000)]
        public async Task ConfiguredCollectionLimitAppliesToCollectedBatches(int collectionBatchSize, CancellationToken cancellationToken)
        {
            var keyCount = collectionBatchSize + 7;
            await CreateOperationAsync(3, keyCount: keyCount, keySendBatchSize: collectionBatchSize);
            for (var i = 0; i < collectionBatchSize; i++)
                Assert.That(operation.BatchKeys.TryAddItem(Encoding.ASCII.GetBytes(Key(i))), Is.True);
            Assert.That(operation.BatchKeys.TryAddItem(Encoding.ASCII.GetBytes(Key(collectionBatchSize))), Is.False);
            operation.BatchKeys.Clear();
            var collection = operation.BatchKeys;

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            _ = StartMigration();
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, cancellationToken);
            Assert.That(operation.BatchKeys, Is.SameAs(collection));
            Assert.That(operation.BatchKeys.Count, Is.EqualTo(collectionBatchSize));
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            Assert.That(await migration.WaitAsync(cancellationToken), Is.True);
            Assert.That(operation.BatchKeys, Is.SameAs(collection));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            for (var i = 0; i < keyCount; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo($"value-{i}"));
        }

        [Test]
        [CancelAfter(30000)]
        public async Task RetainsUnacknowledgedKeysOnCancellationOrDisconnect([Values] bool cancel, CancellationToken cancellationToken)
        {
            await CreateOperationAsync(3);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            _ = StartMigration();
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, cancellationToken);
            if (cancel)
                session.Dispose();
            else
                operation.Dispose();
            Assert.That(await migration.WaitAsync(cancellationToken), Is.False);
            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(KeyCount.ToString()));
        }

        static async Task WaitForPauseAsync(ExceptionInjectionType injection, CancellationToken token)
        {
            while (ExceptionInjectionHelper.IsEnabled(injection))
                await Task.Delay(10, token);
        }

        async Task PauseFirstBatchBeforeAcknowledgmentAsync(int depth, CancellationToken token)
        {
            await CreateOperationAsync(depth);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            _ = StartMigration();
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, token);
            Assert.That(migration.IsCompleted, Is.False);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(KeyCount.ToString()), "Unacknowledged keys must not be deleted");
            Assert.That(operation.State, Is.EqualTo(BatchState.Transmitting));
            Assert.That(operation.BatchKeys.Count, Is.EqualTo(KeySendBatchSize));
        }

        unsafe void RecreateKey(int index, string value, bool hash = false)
        {
            using var mutations = new LocalServerSession(provider.storeWrapper);
            var keyBytes = Encoding.ASCII.GetBytes(Key(index));
            var valueBytes = Encoding.ASCII.GetBytes(value);
            fixed (byte* keyPtr = keyBytes, valuePtr = valueBytes, fieldPtr = "field"u8)
            {
                var key = PinnedSpanByte.FromPinnedPointer(keyPtr, keyBytes.Length);
                var data = PinnedSpanByte.FromPinnedPointer(valuePtr, valueBytes.Length);
                // Model an already-admitted mutation; new network creates redirect while the slot is migrating.
                var status = hash
                    ? mutations.BasicGarnetApi.HashSet(key, PinnedSpanByte.FromPinnedPointer(fieldPtr, 5), data, out _)
                    : mutations.BasicGarnetApi.SET(key, data);
                Assert.That(status, Is.EqualTo(GarnetStatus.OK));
            }
        }

        unsafe bool KeyExists(int index)
        {
            using var reads = new LocalServerSession(provider.storeWrapper);
            var bytes = Encoding.ASCII.GetBytes(Key(index));
            fixed (byte* ptr = bytes)
                return reads.BasicGarnetApi.EXISTS(PinnedSpanByte.FromPinnedPointer(ptr, bytes.Length)) == GarnetStatus.OK;
        }

        unsafe bool CanAccessKey(int index, bool readOnly)
        {
            var bytes = Encoding.ASCII.GetBytes(Key(index));
            fixed (byte* ptr = bytes)
                return provider.migrationManager.CanAccessKey(PinnedSpanByte.FromPinnedPointer(ptr, bytes.Length),
                    HashSlotUtils.HashSlot(bytes), readOnly);
        }

        [Test]
        [CancelAfter(60000)]
        public async Task RegisteredMigrationProtectsOnlyActiveBatch(CancellationToken cancellationToken)
        {
            const int batchSize = (1 << 18) - 1;
            const int keyCount = batchSize + 7;
            await CreateOperationAsync(3, keyCount: keyCount, prepare: false, keySendBatchSize: batchSize);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, cancellationToken);

            Assert.That(CanAccessKey(0, readOnly: false), Is.False);
            Assert.That(CanAccessKey(0, readOnly: true), Is.True);
            // Bloom-filter false positives may conservatively protect some keys of the next, not yet scanned, batch.
            var pendingKey = Enumerable.Range(batchSize, 7).First(index => CanAccessKey(index, readOnly: false));
            Assert.That(await source.ExecuteAsync("SET", Key(pendingKey), "updated-before-scan")
                .WaitAsync(cancellationToken), Is.EqualTo("OK"));

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            Assert.That(await target.ExecuteAsync("GET", Key(pendingKey)), Is.EqualTo("updated-before-scan"));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task ProtectedWriteWaitsForBatchThenRedirects(CancellationToken cancellationToken)
        {
            const int keyCount = 8;
            await CreateOperationAsync(3, keyCount: keyCount, prepare: false);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, cancellationToken);

            // The only batch is transmitting: reads of its keys are served, writes wait for it.
            Assert.That(await source.ExecuteAsync("GET", Key(0)).WaitAsync(cancellationToken), Is.EqualTo("value-0"));
            using var writer = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            writer.Connect();
            var write = writer.ExecuteAsync("SET", Key(0), "updated-while-transmitting");
            Assert.That(await Task.WhenAny(write, Task.Delay(500, cancellationToken)), Is.Not.SameAs(write));

            // The waiting writer must release its epoch, or the barrier before deleting the batch never completes.
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            var redirect = Assert.ThrowsAsync<Exception>(async () => await write.WaitAsync(cancellationToken));
            Assert.That(redirect.Message, Does.StartWith("ASK").Or.StartWith("MOVED"));

            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            Assert.That(await target.ExecuteAsync("GET", Key(0)), Is.EqualTo("value-0"));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task ProtectedWriteFailsWithTryAgainAfterWaitTimeout(CancellationToken cancellationToken)
        {
            const int keyCount = 8;
            await CreateOperationAsync(3, keyCount: keyCount, prepare: false);
            // Read on the first wait, so it applies to the running server.
            provider.serverOptions.MigrationKeyOperationWaitTimeout = TimeSpan.FromMilliseconds(200);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Before_Batch_Response);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Before_Batch_Response, cancellationToken);

            // The batch stays protected past the timeout, so the write gives up instead of waiting for it.
            using var writer = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            writer.Connect();
            var tryAgain = Assert.ThrowsAsync<Exception>(async () =>
                await writer.ExecuteAsync("SET", Key(0), "updated-while-transmitting").WaitAsync(cancellationToken));
            Assert.That(tryAgain.Message, Is.EqualTo("TRYAGAIN Key is being migrated, retry later"));
            // Reads of a transmitting batch are still served.
            Assert.That(await source.ExecuteAsync("GET", Key(0)).WaitAsync(cancellationToken), Is.EqualTo("value-0"));

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(keyCount.ToString()));
            Assert.That(await target.ExecuteAsync("GET", Key(0)), Is.EqualTo("value-0"));
        }

        [TestCase("DEL")]
        [TestCase("PEXPIRE")]
        [CancelAfter(60000)]
        public async Task DeferredVectorSetKeysStayProtectedUntilDeleted(string command, CancellationToken cancellationToken)
        {
            const string vectorSet = "{slot-batch}vector-set";
            // The vector set is scanned in the first batch, but its key is transmitted and deleted only after the last batch.
            await CreateOperationAsync(1, prepare: false, keyCount: 0);
            Assert.That(await source.ExecuteAsync("VADD", vectorSet, "VALUES", "3", "1", "2", "3", "element")
                .WaitAsync(cancellationToken), Is.EqualTo("1"));
            for (var i = 0; i < KeyCount; i++)
                Assert.That(await source.ExecuteAsync("SET", Key(i), $"value-{i}"), Is.EqualTo("OK"));

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Slot_Keys_Transmitting, cancellationToken);
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Slot_Keys_Transmitting, cancellationToken);

            // The first batch is committed; generic writes to its deferred vector set key must wait for its deletion.
            using var writer = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            writer.Connect();
            var write = command == "DEL"
                ? writer.ExecuteAsync("DEL", vectorSet)
                : writer.ExecuteAsync("PEXPIRE", vectorSet, "1");
            Assert.That(await Task.WhenAny(write, Task.Delay(500, cancellationToken)), Is.Not.SameAs(write));

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            var redirect = Assert.ThrowsAsync<Exception>(async () => await write.WaitAsync(cancellationToken));
            Assert.That(redirect.Message, Does.StartWith("ASK").Or.StartWith("MOVED"));
            Assert.That(await target.ExecuteAsync("VCARD", vectorSet), Is.EqualTo("1"));
            Assert.That(await target.ExecuteAsync("PTTL", vectorSet), Is.EqualTo("-1"));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task CompactionDuringSlotMigrationDoesNotSkipUnscannedKeys(CancellationToken cancellationToken)
        {
            // Small segments, so that one compaction pass covers every record in the scan range.
            await CreateOperationAsync(1, prepare: false, segmentSize: "32k");
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-type", "Scan"), Is.EqualTo("OK"));
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-max-segments", "1"), Is.EqualTo("OK"));
            var log = provider.storeWrapper.store.Log;
            log.FlushAndEvict(wait: true);

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Slot_Keys_Transmitting, cancellationToken);

            // The first batch is gathered; the remaining keys of the slot are below the scan bound but not scanned yet.
            // Compacting them now would copy them past the scan bound and truncate their scanned copies.
            var beginAddress = log.BeginAddress;
            await CompactAsync();
            var beginAddressDuringMigration = log.BeginAddress;

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Slot_Keys_Transmitting);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo(KeyCount.ToString()));
            for (var i = 0; i < KeyCount; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo($"value-{i}"));
            Assert.That(beginAddressDuringMigration, Is.EqualTo(beginAddress), "Compaction must not run while a slot migration scans the log");

            // Compaction runs again once the migration is over.
            log.FlushAndEvict(wait: true);
            await CompactAsync();
            Assert.That(log.BeginAddress, Is.GreaterThan(beginAddress));

        }

        [Test]
        [CancelAfter(60000)]
        public async Task CompactionIsPausedDuringKeysNamespacePass(CancellationToken cancellationToken)
        {
            const string vectorSet = "{slot-batch}vector-set";
            const int elementCount = 16;
            // The other keys are not migrated; they fill the log so that compaction has work to do.
            await CreateOperationAsync(1, prepare: false, segmentSize: "32k");
            for (var i = 0; i < elementCount; i++)
            {
                Assert.That(await source.ExecuteAsync("VADD", vectorSet, "VALUES", "3", $"{i}", $"{i % 7}", $"{i % 11}", $"element-{i}")
                    .WaitAsync(cancellationToken), Is.EqualTo("1"));
            }
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-type", "Scan"), Is.EqualTo("OK"));
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-max-segments", "1"), Is.EqualTo("OK"));
            var log = provider.storeWrapper.store.Log;
            log.FlushAndEvict(wait: true);

            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(vectorSet));
            var sourceId = context.clusterTestUtils.GetNodeIdFromNode(0, NullLogger.Instance);
            var targetId = context.clusterTestUtils.GetNodeIdFromNode(1, NullLogger.Instance);
            Assert.That(context.clusterTestUtils.SetSlot(1, slot, "IMPORTING", sourceId), Is.EqualTo("OK"));
            Assert.That(context.clusterTestUtils.SetSlot(0, slot, "MIGRATING", targetId), Is.EqualTo("OK"));

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(1);
            using var migrator = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            migrator.Connect();
            var migrate = migrator.ExecuteAsync("MIGRATE", targetEndPoint.Address.ToString(), targetEndPoint.Port.ToString(),
                "", "0", "-1", "KEYS", vectorSet);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting, cancellationToken);

            // The pass scans a fixed log range for element records; compaction would move unscanned ones past it.
            var beginAddress = log.BeginAddress;
            await CompactAsync();
            var beginAddressDuringMigration = log.BeginAddress;

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting);
            Assert.That(await migrate.WaitAsync(cancellationToken), Is.EqualTo("OK"));
            Assert.That(await TargetAsync("VCARD", vectorSet), Is.EqualTo(elementCount.ToString()));
            Assert.That(beginAddressDuringMigration, Is.EqualTo(beginAddress), "Compaction must not run while the namespace pass scans the log");
        }

        [Test]
        [CancelAfter(60000)]
        public async Task MigrationFailsWhenCompactionCannotBePaused(CancellationToken cancellationToken)
        {
            await CreateOperationAsync(1, prepare: false, segmentSize: "32k");
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-type", "Scan"), Is.EqualTo("OK"));
            Assert.That(await source.ExecuteAsync("CONFIG", "SET", "compaction-max-segments", "1"), Is.EqualTo("OK"));
            var log = provider.storeWrapper.store.Log;
            log.FlushAndEvict(wait: true);

            // Hold a compaction pass after it has entered, so the migration cannot pause compaction.
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Compaction_Hold_After_Enter);
            var compaction = CompactAsync();
            await WaitForPauseAsync(ExceptionInjectionType.Compaction_Hold_After_Enter, cancellationToken);

            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            var endpoint = context.clusterTestUtils.GetEndPoint(1);
            Assert.That(provider.migrationManager.TryAddMigrationTask(null, context.clusterTestUtils.GetLocalNodeId(0),
                endpoint.Address.ToString(), endpoint.Port, context.clusterTestUtils.GetLocalNodeId(1),
                null, null, false, false, 200, [slot], null, TransferOption.SLOTS, out session), Is.True);
            Assert.That((await session.TryStartMigrationTaskAsync()).Success, Is.True);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);

            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo(KeyCount.ToString()));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));

            // The held compaction finishes, and the failed pause left compaction resumable.
            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Compaction_Hold_After_Enter);
            await compaction.WaitAsync(cancellationToken);
            var beginAddress = log.BeginAddress;
            Assert.That(beginAddress, Is.GreaterThan(0L));
            for (var i = 0; i < KeyCount; i++)
                Assert.That(await source.ExecuteAsync("SET", Key(i), $"value-{i}-again"), Is.EqualTo("OK"));
            log.FlushAndEvict(wait: true);
            await CompactAsync().WaitAsync(cancellationToken);
            Assert.That(log.BeginAddress, Is.GreaterThan(beginAddress));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task UnexpectedExceptionRestoresSlotStates(CancellationToken cancellationToken)
        {
            await CreateOperationAsync(1, prepare: false, keyCount: 1);
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            var sourceId = context.clusterTestUtils.GetLocalNodeId(0);

            // Throw once the target is importing and the source is migrating the slot.
            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Throw_After_Slots_Prepared);
            try
            {
                var endpoint = context.clusterTestUtils.GetEndPoint(1);
                Assert.That(provider.migrationManager.TryAddMigrationTask(null, sourceId,
                    endpoint.Address.ToString(), endpoint.Port, context.clusterTestUtils.GetLocalNodeId(1),
                    null, null, false, false, 10000, [slot], null, TransferOption.SLOTS, out session), Is.True);
                Assert.That((await session.TryStartMigrationTaskAsync()).Success, Is.True);
                context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            }
            finally
            {
                ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Migration_Throw_After_Slots_Prepared);
            }

            Assert.That(session.Status, Is.EqualTo(MigrateState.FAIL));
            Assert.That(SlotState(0, slot), Is.EqualTo(Garnet.cluster.SlotState.STABLE), "The source must stop migrating the slot");
            Assert.That(SlotState(1, slot), Is.EqualTo(Garnet.cluster.SlotState.STABLE), "The target must stop importing the slot");
            Assert.That(((ClusterProvider)context.nodes[0].Provider.StoreWrapper.clusterProvider).clusterManager.CurrentConfig
                .GetNodeIdFromSlot((ushort)slot), Is.EqualTo(sourceId));
            Assert.That(await source.ExecuteAsync("GET", Key(0)), Is.EqualTo("value-0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));

            // The slot can be migrated again.
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [slot]);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            Assert.That(await TargetAsync("GET", Key(0)), Is.EqualTo("value-0"));
        }

        [Test]
        [CancelAfter(60000)]
        public async Task TargetAppliesMigratedVectorSetsAfterItsReplicationRecordLeavesMemory(CancellationToken cancellationToken)
        {
            const string firstSet = "{vector-a}set", secondSet = "{vector-b}set";
            await CreateOperationAsync(1, keyCount: 0, prepare: false);
            foreach (var vectorSet in new[] { firstSet, secondSet })
            {
                for (var i = 0; i < 4; i++)
                {
                    Assert.That(await source.ExecuteAsync("VADD", vectorSet, "VALUES", "3", $"{i}", "1", "2", $"element-{i}")
                        .WaitAsync(cancellationToken), Is.EqualTo("1"));
                }
            }
            var targetId = context.clusterTestUtils.GetLocalNodeId(1);
            var targetLog = ((ClusterProvider)context.nodes[1].Provider.StoreWrapper.clusterProvider).storeWrapper.store.Log;

            // The target logs each migrated element as a write to one synthetic record, created by the first migration.
            var firstSlot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(firstSet));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [firstSlot]);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            context.clusterTestUtils.WaitForSlotOwnership(1, targetId, [firstSlot, firstSlot]);

            // Move that record out of the mutable region, so the next migration copy-updates it.
            targetLog.FlushAndEvict(wait: true);

            var secondSlot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(secondSet));
            context.clusterTestUtils.MigrateSlotsIndex(0, 1, [secondSlot]);
            context.clusterTestUtils.WaitForMigrationCleanup(0, cancellationToken);
            context.clusterTestUtils.WaitForSlotOwnership(1, targetId, [secondSlot, secondSlot]);

            Assert.That(await target.ExecuteAsync("VCARD", firstSet), Is.EqualTo("4"));
            Assert.That(await target.ExecuteAsync("VCARD", secondSet), Is.EqualTo("4"));
            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
        }

        Task CompactAsync()
        {
            var databaseManager = (IDatabaseManager)typeof(StoreWrapper)
                .GetField("databaseManager", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(provider.storeWrapper);
            return databaseManager.DoCompactionAsync().AsTask();
        }

        [Test]
        [CancelAfter(60000)]
        public async Task KeysMigrationProtectsUserKeysDuringNamespacePass(CancellationToken cancellationToken)
        {
            const string vectorSet = "{slot-batch}vector-set";
            await CreateOperationAsync(1, keyCount: 1, prepare: false);
            Assert.That(await source.ExecuteAsync("VADD", vectorSet, "VALUES", "3", "1", "2", "3", "element")
                .WaitAsync(cancellationToken), Is.EqualTo("1"));
            var slot = HashSlotUtils.HashSlot(Encoding.ASCII.GetBytes(Key(0)));
            var sourceId = context.clusterTestUtils.GetNodeIdFromNode(0, NullLogger.Instance);
            var targetId = context.clusterTestUtils.GetNodeIdFromNode(1, NullLogger.Instance);
            Assert.That(context.clusterTestUtils.SetSlot(1, slot, "IMPORTING", sourceId), Is.EqualTo("OK"));
            Assert.That(context.clusterTestUtils.SetSlot(0, slot, "MIGRATING", targetId), Is.EqualTo("OK"));

            ExceptionInjectionHelper.EnableException(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting);
            var targetEndPoint = context.clusterTestUtils.GetEndPoint(1);
            using var migrator = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            migrator.Connect();
            var migrate = migrator.ExecuteAsync("MIGRATE", targetEndPoint.Address.ToString(), targetEndPoint.Port.ToString(),
                "", "0", "-1", "KEYS", Key(0), vectorSet);
            await WaitForPauseAsync(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting, cancellationToken);

            // The user keys are already on the target but deleted only after the namespace pass, so writes to them must wait.
            using var writer = new GarnetClientSession(context.clusterTestUtils.GetEndPoint(0), new());
            writer.Connect();
            var write = writer.ExecuteAsync("SET", Key(0), "updated-during-namespace-pass");
            Assert.That(await Task.WhenAny(write, Task.Delay(500, cancellationToken)), Is.Not.SameAs(write));

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Keys_Namespaces_Transmitting);
            Assert.That(await migrate.WaitAsync(cancellationToken), Is.EqualTo("OK"));
            var redirect = Assert.ThrowsAsync<Exception>(async () => await write.WaitAsync(cancellationToken));
            Assert.That(redirect.Message, Does.StartWith("ASK"));
            Assert.That(await TargetAsync("GET", Key(0)), Is.EqualTo("value-0"));
            Assert.That(await TargetAsync("VCARD", vectorSet), Is.EqualTo("1"));
        }

        [TestCase(1)]
        [TestCase(3)]
        [CancelAfter(30000)]
        public async Task KeysChangedBeforeTheirBatchIsScannedShipCurrentValues(int depth, CancellationToken cancellationToken)
        {
            await PauseFirstBatchBeforeAcknowledgmentAsync(depth, cancellationToken);
            var grownValue = new string('x', 128 * 1024);
            RecreateKey(KeySendBatchSize, grownValue);
            Assert.That(await source.ExecuteAsync("DEL", Key(KeySendBatchSize + 1)), Is.EqualTo("1"));
            Assert.That(await source.ExecuteAsync("DEL", Key(KeySendBatchSize + 2)), Is.EqualTo("1"));
            RecreateKey(KeySendBatchSize + 2, "recreated");
            Assert.That(await source.ExecuteAsync("DEL", Key(KeySendBatchSize + 3)), Is.EqualTo("1"));
            RecreateKey(KeySendBatchSize + 3, "hash-value", hash: true);
            Assert.That(await source.ExecuteAsync("PEXPIRE", Key(KeySendBatchSize + 4), "1"), Is.EqualTo("1"));
            Assert.That(() => KeyExists(KeySendBatchSize + 4), Is.False.After(5000).PollEvery(10));
            Assert.That(await source.ExecuteAsync("PEXPIRE", Key(KeySendBatchSize + 5), "300000"), Is.EqualTo("1"));
            Assert.That(await source.ExecuteAsync("PERSIST", Key(KeySendBatchSize + 5)), Is.EqualTo("1"));
            Assert.That(await source.ExecuteAsync("SET", Key(KeySendBatchSize + 6), "updated"), Is.EqualTo("OK"));

            ExceptionInjectionHelper.ReleaseWaiters(ExceptionInjectionType.Migration_Before_Batch_Response);
            Assert.That(await migration.WaitAsync(cancellationToken), Is.True);

            Assert.That(await source.ExecuteAsync("DBSIZE"), Is.EqualTo("0"));
            Assert.That(await target.ExecuteAsync("DBSIZE"), Is.EqualTo((KeyCount - 2).ToString()));
            for (var i = 0; i < KeySendBatchSize; i++)
                Assert.That(await TargetAsync("GET", Key(i)), Is.EqualTo($"value-{i}"));
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize)), Is.EqualTo(grownValue));
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize + 1)), Is.Null);
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize + 2)), Is.EqualTo("recreated"));
            Assert.That(await TargetAsync("HGET", Key(KeySendBatchSize + 3), "field"), Is.EqualTo("hash-value"));
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize + 4)), Is.Null);
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize + 5)), Is.EqualTo($"value-{KeySendBatchSize + 5}"));
            Assert.That(await TargetAsync("PTTL", Key(KeySendBatchSize + 5)), Is.EqualTo("-1"));
            Assert.That(await TargetAsync("GET", Key(KeySendBatchSize + 6)), Is.EqualTo("updated"));
        }

#endif
    }
}