// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;
    using ListObject = CheckpointSharedObjectMutationTests.SharedListHeapObject;

    /// <summary>
    /// A CopyUpdate during a checkpoint leaves a superseded record whose object, after post-checkpoint cleanup, serializes as a null indicator. Recovery
    /// loads that record with a null object, and every later checkpoint flushes it again. Those checkpoints must remain recoverable.
    /// </summary>
    [TestFixture]
    internal class ObjectRecoverySupersededObjectTests : TestBase
    {
        /// <summary>Kept as it is</summary>
        const int UntouchedKey = 1;

        /// <summary>Superseded by a record holding an appended list</summary>
        const int AppendedKey = 2;

        /// <summary>Superseded by a tombstone, because the update empties its list</summary>
        const int EmptiedKey = 3;

        /// <summary>Written after the others, so that its object follows theirs in the object log</summary>
        const int LastKey = 4;

        const int EmptyTheList = -1;

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        /// <summary>
        /// Snapshot only: it writes all resident records each time, whereas FoldOver does not write a record again once it is in the main log.
        /// </summary>
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public void CheckpointOfRecoveredSupersededObjectIsRecoverable()
        {
            const CheckpointType checkpointType = CheckpointType.Snapshot;
            Guid token;

            Prepare(out var log, out var objlog, out var store);
            try
            {
                using (var session = NewSession(store))
                {
                    foreach (var key in new[] { UntouchedKey, AppendedKey, EmptiedKey, LastKey })
                        _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, new ListObject([key]), Empty.Default);
                }

                // Update two keys while the first checkpoint is in progress, so their old objects are cached for it and then superseded.
                var pause = new PauseAtPhase(Phase.WAIT_FLUSH);
                store.stateMachineDriver.UnsafeRegisterCallback(pause);
                Assert.That(store.TryInitiateFullCheckpoint(out _, checkpointType), Is.True);
                Assert.That(pause.Reached.Wait(TimeSpan.FromSeconds(30)), Is.True, "the checkpoint did not reach WAIT_FLUSH");
                using (var session = NewSession(store))
                {
                    Update(session, AppendedKey, 99);
                    Update(session, EmptiedKey, EmptyTheList);
                }
                pause.Release.Set();
                CompleteCheckpoint(store);

                // As Garnet does after a checkpoint; the superseded objects now serialize as a null indicator.
                store.Log.ClearSerializedObjectData(store.Log.BeginAddress, store.Log.TailAddress);

                Assert.That(store.TryInitiateFullCheckpoint(out token, checkpointType), Is.True);
                CompleteCheckpoint(store);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            // The first recovery loads the superseded records with null objects. Each pass recovers the previous pass's checkpoint and takes another.
            for (var recovery = 1; recovery <= 3; recovery++)
            {
                Prepare(out log, out objlog, out store);
                try
                {
                    _ = store.RecoverAsync(token, token).AsTask().GetAwaiter().GetResult();
                    Verify(store, $"recovery {recovery}");

                    Assert.That(store.TryInitiateFullCheckpoint(out token, checkpointType), Is.True);
                    CompleteCheckpoint(store);
                }
                finally
                {
                    Destroy(log, objlog, store);
                }
            }
        }

        private static ClientSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, Functions, ClassStoreFunctions, ClassAllocator> NewSession(
                TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
            => store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, Functions>(new Functions());

        private static void Update(ClientSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, Functions, ClassStoreFunctions, ClassAllocator> session,
            int key, int value)
        {
            TestObjectInput input = new() { value = value };
            TestObjectOutput output = new();
            if (session.BasicContext.RMW(new TestObjectKey { key = key }, ref input, ref output).IsPending)
                _ = session.BasicContext.CompletePending(wait: true);
        }

        private static void Verify(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, string where)
        {
            using var session = NewSession(store);
            foreach (var (key, expected) in new (int, int?)[] { (UntouchedKey, 1), (AppendedKey, 299), (EmptiedKey, null), (LastKey, 4) })
            {
                TestObjectInput input = new();
                TestObjectOutput output = new();
                var status = session.BasicContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                if (status.IsPending)
                {
                    Assert.That(session.BasicContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }

                Assert.That(status.Found, Is.EqualTo(expected.HasValue), $"key {key} ({where})");
                if (expected.HasValue)
                    Assert.That(output.value.value, Is.EqualTo(expected.Value), $"key {key} value ({where})");
            }
        }

        private static void CompleteCheckpoint(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            store.CompleteCheckpointAsync(timeout.Token).AsTask().GetAwaiter().GetResult();
        }

        private static void Prepare(out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "superseded.log"));
            objlog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "superseded.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 1L << 16,
                PageSize = 1L << 13,
                CheckpointDir = Path.Join(MethodTestDir, "check-points")
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new Serializer(), DefaultRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        private static void Destroy(IDevice log, IDevice objlog, TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            store.Dispose();
            log.Dispose();
            objlog.Dispose();
        }

        /// <summary>Serializes as Garnet does: through the object, which writes the null indicator once it is superseded and cleaned up.</summary>
        private sealed class Serializer : BinaryObjectSerializer<IHeapObject>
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
                obj = new ListObject(items);
            }

            public override void Serialize(IHeapObject obj)
            {
                // The same indicator HeapObjectBase writes for a null object
                if (obj is null)
                    writer.Write(true);
                else
                    ((HeapObjectBase)obj).Serialize(writer);
            }
        }

        private sealed class PauseAtPhase(Phase pauseAt) : IStateMachineCallback
        {
            internal readonly ManualResetEventSlim Reached = new(false);
            internal readonly ManualResetEventSlim Release = new(false);

            public void BeforeEnteringState(SystemState next)
            {
                // Only the first checkpoint is held
                if (next.Phase != pauseAt || Reached.IsSet)
                    return;
                Reached.Set();
                _ = Release.Wait(TimeSpan.FromSeconds(30));
            }
        }

        internal sealed class Functions : SessionFunctionsBase<TestObjectInput, TestObjectOutput, Empty>
        {
            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref TestObjectInput input, ref TestObjectOutput output, ref ReadInfo readInfo)
            {
                // The list's items as digits, e.g. [2, 99] is 299
                output.value = new() { value = int.Parse(string.Concat(((ListObject)srcLogRecord.ValueObject).Items)) };
                return true;
            }

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
                => false;

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
                => true;

            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
            {
                var items = ((ListObject)dstLogRecord.ValueObject).Items;
                if (input.value == EmptyTheList)
                {
                    rmwInfo.Action = RMWAction.ExpireAndStop;
                    return false;
                }

                // The clone is shallow, which is harmless here: the old list is already cached for the checkpoint
                ((ListObject)dstLogRecord.ValueObject).Items.Add(input.value);
                return true;
            }

            public override RecordFieldInfo GetRMWModifiedFieldInfo<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref TestObjectInput input)
                => new() { KeySize = srcLogRecord.Key.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true };

            public override RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, IHeapObject value, ref TestObjectInput input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true };
        }
    }
}
