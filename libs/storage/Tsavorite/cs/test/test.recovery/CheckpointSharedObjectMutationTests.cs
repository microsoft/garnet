// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// End-to-end regression test for #2101, driving the real paths: an RMW that performs a CopyUpdate while a
    /// checkpoint is active, the post-checkpoint cleanup that releases the cached bytes, and a later flush that
    /// serializes the superseded record while the surviving record mutates the collection they share.
    /// </summary>
    [TestFixture]
    internal class CheckpointSharedObjectMutationTests : TestBase
    {
        private TsavoriteKV<ClassStoreFunctions, ClassAllocator> store;
        private IDevice log, objlog;

        /// <summary>
        /// Models a Garnet collection object: <see cref="Clone"/> is a SHALLOW copy, so the (v+1) record created by
        /// a CopyUpdate shares this instance's list. <see cref="DoSerialize"/> enumerates that shared list, and can
        /// be paused mid-enumeration so a test can mutate it and reproduce "Collection was modified".
        /// </summary>
        internal sealed class SharedListHeapObject : HeapObjectBase
        {
            internal readonly List<int> Items;

            /// <summary>Set to pause inside the enumeration so the caller can mutate <see cref="Items"/>.</summary>
            internal ManualResetEventSlim PauseDuringSerialize;
            internal readonly ManualResetEventSlim ReachedSerialize = new(false);

            internal int DoSerializeCount;

            internal SharedListHeapObject(List<int> items)
            {
                Items = items;
                HeapMemorySize = 64;
            }

            // Shallow copy: this is the crux of #2101 - the clone shares Items with the record it supersedes.
            public override IHeapObject Clone() => new SharedListHeapObject(Items);

            public override void Dispose() { }

            public override void DoSerialize(BinaryWriter writer)
            {
                _ = Interlocked.Increment(ref DoSerializeCount);
                writer.Write(Items.Count);

                // foreach over the shared list: throws InvalidOperationException if another thread mutates it.
                var first = true;
                foreach (var item in Items)
                {
                    if (first && PauseDuringSerialize is not null)
                    {
                        first = false;
                        ReachedSerialize.Set();
                        PauseDuringSerialize.Wait(TimeSpan.FromSeconds(10));
                    }
                    writer.Write(item);
                }
            }

            public override void WriteType(BinaryWriter writer, bool isNull) => writer.Write(isNull);
        }

        internal sealed class SharedListSerializer : BinaryObjectSerializer<IHeapObject>
        {
            public override void Deserialize(out IHeapObject obj)
            {
                var count = reader.ReadInt32();
                var items = new List<int>(count);
                for (var i = 0; i < count; i++)
                    items.Add(reader.ReadInt32());
                obj = new SharedListHeapObject(items);
            }

            public override void Serialize(IHeapObject obj) => ((SharedListHeapObject)obj).DoSerialize(writer);
        }

        /// <summary>Serializes through <see cref="HeapObjectBase.Serialize"/>, as Garnet does, so a released superseded object is written as a null object.</summary>
        internal sealed class NullableSharedListSerializer : BinaryObjectSerializer<IHeapObject>
        {
            public override void Deserialize(out IHeapObject obj)
            {
                if (reader.ReadBoolean())
                {
                    obj = null;
                    return;
                }
                var count = reader.ReadInt32();
                var items = new List<int>(count);
                for (var i = 0; i < count; i++)
                    items.Add(reader.ReadInt32());
                obj = new SharedListHeapObject(items);
            }

            public override void Serialize(IHeapObject obj) => ((SharedListHeapObject)obj).Serialize(writer);
        }

        /// <summary>Pauses the checkpoint state machine on entry to a chosen phase so the test can act in that window.</summary>
        private sealed class PauseAtPhase(Phase pauseAt) : IStateMachineCallback
        {
            internal readonly ManualResetEventSlim Reached = new(false);
            internal readonly ManualResetEventSlim Release = new(false);

            public void BeforeEnteringState(SystemState next)
            {
                if (next.Phase != pauseAt)
                    return;
                Reached.Set();
                _ = Release.Wait(TimeSpan.FromSeconds(30));
            }
        }

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "SharedObj.log"), deleteOnClose: true);
            objlog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "SharedObj.obj.log"), deleteOnClose: true);
            CreateStore(() => new SharedListSerializer());
        }

        private void CreateStore(Func<IObjectSerializer<IHeapObject>> valueSerializerCreator, long pageSize = 1L << 13, double mutableFraction = 0.1)
            => store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = mutableFraction,
                LogMemorySize = 1L << 16,
                PageSize = pageSize,
                CheckpointDir = MethodTestDir
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), valueSerializerCreator)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            objlog?.Dispose();
            objlog = null;
            OnTearDown();
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task SupersededObjectIsNotSerializedFromLiveStateAfterCleanup()
        {
            var key = new TestObjectKey { key = 1 };
            var shared = new List<int> { 1, 2, 3, 4, 5, 6, 7, 8 };
            var original = new SharedListHeapObject(shared);

            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
                _ = session.BasicContext.Upsert(key, original, Empty.Default);

            var sourceAddress = store.Log.TailAddress - 1;

            // Checkpoint C1: pause on entry to WAIT_FLUSH, which is after IN_PROGRESS has been published and the
            // fuzzy region has opened, so an RMW in this window is (v+1) against a (v) source and must RCU.
            var pause = new PauseAtPhase(Phase.WAIT_FLUSH);
            store.stateMachineDriver.UnsafeRegisterCallback(pause);

            Assert.That(store.TryInitiateFullCheckpoint(out _, CheckpointType.Snapshot), Is.True);
            Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "Checkpoint did not reach WAIT_FLUSH");

            // Real RMW -> CreateNewRecordRMW -> CacheSerializedObjectData on the superseded (v) object.
            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
            {
                TestObjectInput input = new() { value = 99 };
                TestObjectOutput output = new();
                var status = session.BasicContext.RMW(key, ref input, ref output);
                if (status.IsPending)
                    _ = session.BasicContext.CompletePending(wait: true);
            }

            pause.Release.Set();
            await store.CompleteCheckpointAsync().ConfigureAwait(false);

            // The RMW must actually have gone through the CopyUpdate-during-checkpoint path.
            Assert.That(original.DoSerializeCount, Is.GreaterThanOrEqualTo(1),
                "The RMW did not cache the superseded object's (v) bytes; the test is not exercising the #2101 path");
            var afterCheckpoint = original.DoSerializeCount;

            // Post-checkpoint cleanup, exactly as Garnet's RunPostCheckpointCleanup does.
            store.Log.ClearSerializedObjectData(store.Log.BeginAddress, store.Log.TailAddress);

            // The surviving (v+1) record shares this list and keeps mutating it.
            shared.Add(1000);

            // Serialize the superseded record again, pausing mid-enumeration so we can mutate concurrently.
            // Pre-fix the phase was reset to REST, so this takes the direct path and enumerates the live list.
            original.PauseDuringSerialize = new ManualResetEventSlim(false);
            Exception serializeFailure = null;
            var serializeTask = Task.Run(() =>
            {
                try
                {
                    using var ms = new MemoryStream();
                    using var writer = new BinaryWriter(ms);
                    original.Serialize(writer);
                }
                catch (Exception ex)
                {
                    serializeFailure = ex;
                }
            });

            if (original.ReachedSerialize.Wait(TimeSpan.FromSeconds(2)))
            {
                // Only reachable if Serialize took the direct path: mutate while the enumerator is live.
                shared.Add(2000);
                original.PauseDuringSerialize.Set();
            }
            await serializeTask.ConfigureAwait(false);

            Assert.Multiple(() =>
            {
                Assert.That(original.DoSerializeCount, Is.EqualTo(afterCheckpoint),
                    "#2101: the superseded object was re-serialized from its live, shared collection after cleanup");
                Assert.That(serializeFailure, Is.Null,
                    $"#2101: serializing the superseded object threw {serializeFailure?.GetType().Name}: {serializeFailure?.Message}");
            });

            _ = sourceAddress;
        }

        /// <summary>
        /// A record superseded during a checkpoint keeps its object for the checkpoint, which caches its serialized form; the cleanup after the checkpoint
        /// releases that cache, so a later flush writes the record with a null object (<see cref="HeapObjectBase.Serialize"/>), and recovering that flush
        /// gives the record a null value object. When a flush then writes the record again it has no object bytes, so it must be written with none and read
        /// back as a null object, or the objects of the records after it on the page are read from the wrong place; read alone, it has nothing to read.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task RecoveredNullObjectIsFlushedWithoutObjectBytes()
        {
            store.Dispose();
            CreateStore(() => new NullableSharedListSerializer());

            var firstKey = new TestObjectKey { key = 1 };
            var supersededKey = new TestObjectKey { key = 2 };
            var lastKey = new TestObjectKey { key = 3 };
            long supersededAddress;
            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
            {
                _ = session.BasicContext.Upsert(firstKey, new SharedListHeapObject([1, 2, 3]), Empty.Default);
                supersededAddress = store.Log.TailAddress;
                _ = session.BasicContext.Upsert(supersededKey, new SharedListHeapObject([5]), Empty.Default);
                _ = session.BasicContext.Upsert(lastKey, new SharedListHeapObject([7, 8]), Empty.Default);
            }

            await RecoverSupersededRecordWithNullObjectAsync(supersededKey, () => CreateStore(() => new NullableSharedListSerializer())).ConfigureAwait(false);

            // Flush the records to the main log and recover them from it.
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            Assert.That(store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.FoldOver), Is.True);
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            store.Dispose();
            CreateStore(() => new NullableSharedListSerializer());
            _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, ListCountFunctions>(new ListCountFunctions()))
            {
                Assert.That(ReadListCount(session, firstKey), Is.EqualTo(3), "The first record's object was not recovered");
                Assert.That(ReadListCount(session, supersededKey), Is.EqualTo(2), "The copy-updated record's object was not recovered");
                Assert.That(ReadListCount(session, lastKey), Is.EqualTo(2), "The last record's object was not recovered");
            }

            // Disposing a session waits for its pending reads, which a failed completion leaves outstanding, so this session is disposed only on success.
            store.Log.FlushAndEvict(wait: true);
            var readSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, ListCountFunctions>(new ListCountFunctions());
            var bContext = readSession.BasicContext;
            TestObjectInput readInput = new();
            TestObjectOutput readOutput = new();
            ReadOptions readOptions = default;
            var readStatus = bContext.ReadAtAddress(supersededAddress, supersededKey, ref readInput, ref readOutput, ref readOptions, out _);
            Assert.That(readStatus.IsPending, Is.True, $"The superseded record was not read from disk: {readStatus}");
            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
            (readStatus, readOutput) = GetSinglePendingResult(completedOutputs);
            Assert.That(readStatus.Found, Is.True, $"The superseded record was not read back: {readStatus}");
            Assert.That(readOutput.value.value, Is.EqualTo(-1), "The superseded record did not read back as a null object");
            readSession.Dispose();

            static int ReadListCount(ClientSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, ListCountFunctions, ClassStoreFunctions, ClassAllocator> session,
                TestObjectKey key)
            {
                TestObjectInput input = new();
                TestObjectOutput output = new();
                var status = session.BasicContext.Read(key, ref input, ref output);
                Assert.That(status.Found, Is.True, $"Key {key.key} not found: {status}");
                return output.value.value;
            }
        }

        /// <summary>
        /// A record with a null value object is flushed with no object-log bytes, at the position where the objects of the record before it end, which need
        /// not be on a sector boundary. Reading it alone has nothing to read from the object log, so it must issue no object-log read: nothing waits for one,
        /// and the read releases its buffers as soon as it returns the record.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task NullObjectReadIssuesNoObjectLogRead()
        {
            store.Dispose();
            var gatedObjlog = new GatedCompletionDevice(objlog);
            objlog = gatedObjlog;
            CreateStore(() => new NullableSharedListSerializer());

            var firstKey = new TestObjectKey { key = 1 };
            var supersededKey = new TestObjectKey { key = 2 };
            long supersededAddress;
            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
            {
                _ = session.BasicContext.Upsert(firstKey, new SharedListHeapObject([1, 2, 3]), Empty.Default);
                supersededAddress = store.Log.TailAddress;
                _ = session.BasicContext.Upsert(supersededKey, new SharedListHeapObject([5]), Empty.Default);
            }
            await RecoverSupersededRecordWithNullObjectAsync(supersededKey, () => CreateStore(() => new NullableSharedListSerializer())).ConfigureAwait(false);

            // The first record's objects end mid-sector, so the superseded record is flushed there.
            store.Log.FlushAndEvict(wait: true);

            // Capture object-log reads rather than issue them. Disposing a session waits for its pending reads, so this session is disposed only on success.
            gatedObjlog.Gate = true;
            var readSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, ListCountFunctions>(new ListCountFunctions());
            var bContext = readSession.BasicContext;
            TestObjectInput readInput = new();
            TestObjectOutput readOutput = new();
            ReadOptions readOptions = default;
            var readStatus = bContext.ReadAtAddress(supersededAddress, supersededKey, ref readInput, ref readOutput, ref readOptions, out _);
            Assert.That(readStatus.IsPending, Is.True, $"The superseded record was not read from disk: {readStatus}");
            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
            (readStatus, readOutput) = GetSinglePendingResult(completedOutputs);
            Assert.That(readStatus.Found, Is.True, $"The superseded record was not read back: {readStatus}");
            Assert.That(readOutput.value.value, Is.EqualTo(-1), "The superseded record did not read back as a null object");
            Assert.That(gatedObjlog.PendingCount, Is.Zero, "Reading a record with no object-log bytes issued an object-log read");
            readSession.Dispose();
        }

        /// <summary>
        /// Recovering a snapshot under a small memory budget flushes each snapshot page it evicts to the main log, copying the page's objects from the
        /// snapshot object log. A record whose value object was null when the snapshot was written has no object bytes, so there is nothing to copy for it,
        /// even when no record with object bytes follows it on its page.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task SnapshotRecoveryFlushesPageWhoseOnlyObjectIsNull()
        {
            const int NumInlineRecordsAfter = 150;
            var inlineValue = new byte[200];
            void CreateRecoveryStore() => CreateStore(() => new NullableSharedListSerializer(), pageSize: MinKvLogPageSize, mutableFraction: 0.9);
            store.Dispose();
            CreateRecoveryStore();

            // The superseded record is the only record with objects on its page; the next page starts with a record with objects.
            var supersededKey = new TestObjectKey { key = 0 };
            var nextPageKey = new TestObjectKey { key = 1 };
            var inlineKey = 2;
            long supersededAddress;
            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
            {
                var writeContext = session.BasicContext;
                supersededAddress = store.Log.TailAddress;
                _ = writeContext.Upsert(supersededKey, new SharedListHeapObject([5]), Empty.Default);
                while (store.Log.TailAddress / MinKvLogPageSize == supersededAddress / MinKvLogPageSize)
                    _ = writeContext.Upsert(new TestObjectKey { key = inlineKey++ }, inlineValue, Empty.Default);
                _ = writeContext.Upsert(nextPageKey, new SharedListHeapObject([7, 8]), Empty.Default);
                for (var ii = 0; ii < NumInlineRecordsAfter; ii++)
                    _ = writeContext.Upsert(new TestObjectKey { key = inlineKey++ }, inlineValue, Empty.Default);
            }
            await RecoverSupersededRecordWithNullObjectAsync(supersededKey, CreateRecoveryStore).ConfigureAwait(false);

            // This snapshot writes the superseded record with no object bytes. Recover it into a budget that evicts the superseded record's page.
            Assert.That(store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot), Is.True);
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            store.Dispose();
            CreateRecoveryStore();
            var targetSize = 4L * MinKvLogPageSize;
            store.Log.SetLogSizeTracker(new LogSizeTracker<ClassStoreFunctions, ClassAllocator>(store.Log, targetSize, targetSize / 8, targetSize / 16, logger: null));
            _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
            Assert.That(store.Log.HeadAddress, Is.GreaterThan(supersededAddress), "Recovery did not evict the superseded record's page");

            // Disposing a session waits for its pending reads, which a failed completion leaves outstanding, so this session is disposed only on success.
            var readSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, ListCountFunctions>(new ListCountFunctions());
            var bContext = readSession.BasicContext;
            Assert.That(ReadListCount(supersededKey), Is.EqualTo(2), "The copy-updated record's object was not recovered");
            Assert.That(ReadListCount(nextPageKey), Is.EqualTo(2), "The object on the next page was not recovered");

            TestObjectInput readInput = new();
            TestObjectOutput readOutput = new();
            ReadOptions readOptions = default;
            var readStatus = bContext.ReadAtAddress(supersededAddress, supersededKey, ref readInput, ref readOutput, ref readOptions, out _);
            Assert.That(readStatus.IsPending, Is.True, $"The superseded record was not read from disk: {readStatus}");
            Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
            (readStatus, readOutput) = GetSinglePendingResult(completedOutputs);
            Assert.That(readStatus.Found, Is.True, $"The superseded record was not read back: {readStatus}");
            Assert.That(readOutput.value.value, Is.EqualTo(-1), "The superseded record did not read back as a null object");
            readSession.Dispose();

            int ReadListCount(TestObjectKey key)
            {
                TestObjectInput input = new();
                TestObjectOutput output = new();
                var status = bContext.Read(key, ref input, ref output);
                if (status.IsPending)
                {
                    Assert.That(bContext.CompletePendingWithOutputs(out var outputs, wait: true), Is.True);
                    (status, output) = GetSinglePendingResult(outputs);
                }
                Assert.That(status.Found, Is.True, $"Key {key.key} not found: {status}");
                return output.value.value;
            }
        }

        /// <summary>
        /// Supersedes <paramref name="key"/>'s record during a checkpoint, then releases the serialized form the checkpoint cached, as Garnet's post-checkpoint
        /// cleanup does. The next checkpoint's snapshot writes the superseded record with a null object. Recovering it reads the records from the snapshot, so
        /// they are resident and not yet flushed to the main log, and the superseded record has a null value object.
        /// </summary>
        /// <param name="key">The key whose record is superseded; the RMW appends 6 to its list.</param>
        /// <param name="createStore">Creates the store to recover into.</param>
        private async Task RecoverSupersededRecordWithNullObjectAsync(TestObjectKey key, Action createStore)
        {
            var pause = new PauseAtPhase(Phase.WAIT_FLUSH);
            store.stateMachineDriver.UnsafeRegisterCallback(pause);
            Assert.That(store.TryInitiateHybridLogCheckpoint(out _, CheckpointType.Snapshot), Is.True);
            Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "Checkpoint did not reach WAIT_FLUSH");
            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, SharedListFunctions>(new SharedListFunctions()))
            {
                TestObjectInput input = new() { value = 6 };
                TestObjectOutput output = new();
                var status = session.BasicContext.RMW(key, ref input, ref output);
                Assert.That(status.Record.CopyUpdated, Is.True, $"The RMW did not copy-update the record: {status}");
            }
            pause.Release.Set();
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            store.Log.ClearSerializedObjectData(store.Log.BeginAddress, store.Log.TailAddress);

            Assert.That(store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot), Is.True);
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            store.Dispose();
            createStore();
            _ = await store.RecoverAsync(default, token).ConfigureAwait(false);
        }

        /// <summary>Reads the number of items in a <see cref="SharedListHeapObject"/>, or -1 for a null object.</summary>
        internal sealed class ListCountFunctions : SessionFunctionsBase<TestObjectInput, TestObjectOutput, Empty>
        {
            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref TestObjectInput input, ref TestObjectOutput output, ref ReadInfo readInfo)
            {
                output.value = new() { value = srcLogRecord.ValueObject is SharedListHeapObject list ? list.Items.Count : -1 };
                return true;
            }
        }

        internal class SharedListFunctions : SessionFunctionsBase<TestObjectInput, TestObjectOutput, Empty>
        {
            public override bool InitialUpdater(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
                => dstLogRecord.TrySetValueObject(new SharedListHeapObject([input.value]));

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
            {
                ((SharedListHeapObject)logRecord.ValueObject).Items.Add(input.value);
                return true;
            }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
                => true;

            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
            {
                ((SharedListHeapObject)dstLogRecord.ValueObject).Items.Add(input.value);
                return true;
            }

            public override RecordFieldInfo GetRMWModifiedFieldInfo<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref TestObjectInput input)
                => new() { KeySize = srcLogRecord.Key.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true };

            public override RecordFieldInfo GetRMWInitialFieldInfo<TKey>(TKey key, ref TestObjectInput input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true };

            public override RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, IHeapObject value, ref TestObjectInput input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true };
        }
    }
}