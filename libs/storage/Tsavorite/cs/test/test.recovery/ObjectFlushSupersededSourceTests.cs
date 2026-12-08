// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery.objects
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;
    using CountingAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, ObjectFlushSupersededSourceTests.DeleteCountingTriggers>>;
    using CountingStoreFunctions = StoreFunctions<TestObjectKey.Comparer, ObjectFlushSupersededSourceTests.DeleteCountingTriggers>;

    /// <summary>
    /// A read-only flush copies a page's records and then serializes each record's object, which it looks up in the live object map by the id in its
    /// copy. An update or delete of a read-only record supersedes it with a new record at the tail; if it then released the superseded record's object
    /// while the flush was between those two steps, the flush would find no object for a record its copy still says has one. It would write no object
    /// bytes for the record, yet record a length and position for them, and reading the page back would return the wrong object for that record and
    /// misplace the objects of the records after it.
    /// </summary>
    [TestFixture]
    public class ObjectFlushSupersededSourceTests : TestBase
    {
        const int FirstKey = 1, SupersededKey = 2;
        const int FirstValue = 101, SupersededValue = 102;

        public enum SupersedingOperation { RMW, Delete }

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void FlushWritesObjectOfRecordSupersededDuringFlush([Values] SupersedingOperation operation)
        {
            HookingSerializer.Reset();
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "supersede.log"), deleteOnClose: true);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "supersede.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ClassStoreFunctions, ClassAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new HookingSerializer(), DefaultRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            _ = bContext.Upsert(new TestObjectKey { key = FirstKey }, new TestObjectValue { value = FirstValue }, Empty.Default);
            var supersededAddress = store.Log.TailAddress;
            _ = bContext.Upsert(new TestObjectKey { key = SupersededKey }, new TestObjectValue { value = SupersededValue }, Empty.Default);

            // While the flush serializes the first record it has already copied the second, so supersede the second then, on another thread
            // (the flush does not hold the epoch while it serializes). Nothing here may throw, as the flush would fail.
            Status supersedeStatus = default;
            HookingSerializer.OnSerialize = value =>
            {
                if (value != FirstValue)
                    return;
                supersedeStatus = Task.Run(() =>
                {
                    using var otherSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                    var key = new TestObjectKey { key = SupersededKey };
                    var input = new TestObjectInput { value = 1 };
                    return operation == SupersedingOperation.RMW
                        ? otherSession.BasicContext.RMW(key, ref input)
                        : otherSession.BasicContext.Delete(key);
                }).GetAwaiter().GetResult();
                HookingSerializer.Superseded = true;
            };

            store.Log.Flush(wait: true);
            HookingSerializer.OnSerialize = null;
            Assert.That(HookingSerializer.Superseded, Is.True, "The record was not superseded during the flush");
            Assert.That(supersedeStatus.IsCompletedSuccessfully, Is.True, $"Superseding the record returned {supersedeStatus}");

            // Read the flushed page back from disk; the superseded record must carry its own object.
            store.Log.FlushAndEvict(wait: true);
            var found = new Dictionary<long, (int key, int value)>();
            using (var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress))
            {
                while (iter.GetNext())
                {
                    if (!iter.Info.Tombstone)
                        found[iter.CurrentAddress] = (iter.Key.AsRef<TestObjectKey>().key, ((TestObjectValue)iter.ValueObject).value);
                }
            }

            Assert.That(found.TryGetValue(supersededAddress, out var superseded), Is.True, "The superseded record was not scanned");
            Assert.That(superseded, Is.EqualTo((SupersededKey, SupersededValue)));
            Assert.That(found.ContainsValue((FirstKey, FirstValue)), Is.True);
            if (operation == SupersedingOperation.RMW)
                Assert.That(found.ContainsValue((SupersededKey, SupersededValue + 1)), Is.True);
        }

        /// <summary>
        /// A flush reads nothing of a record without heap fields but its page copy, so deleting such a record while a flush is serializing its page
        /// must still dispose it as deleted; applications release resources kept outside the record (such as files named by its value) on that disposal.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void DeleteDuringFlushDisposesInlineRecord([Values] bool elidable)
        {
            HookingSerializer.Reset();
            var deletedCount = new StrongBox<int>();
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "inline.log"), deleteOnClose: true);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "inline.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<CountingStoreFunctions, CountingAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new HookingSerializer(), new DeleteCountingTriggers(SupersededKey, deletedCount))
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            var inlineValue = BitConverter.GetBytes(SupersededValue);
            if (!elidable)
            {
                // A read-only earlier record for the key keeps the deleted record from being elided from its tag chain
                _ = bContext.Upsert(new TestObjectKey { key = SupersededKey }, inlineValue, Empty.Default);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            }
            _ = bContext.Upsert(new TestObjectKey { key = FirstKey }, new TestObjectValue { value = FirstValue }, Empty.Default);
            _ = bContext.Upsert(new TestObjectKey { key = SupersededKey }, inlineValue, Empty.Default);

            HookingSerializer.OnSerialize = value =>
            {
                if (value != FirstValue)
                    return;
                _ = Task.Run(() =>
                {
                    using var otherSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                    return otherSession.BasicContext.Delete(new TestObjectKey { key = SupersededKey });
                }).GetAwaiter().GetResult();
                HookingSerializer.Superseded = true;
            };

            store.Log.Flush(wait: true);
            HookingSerializer.OnSerialize = null;
            Assert.That(HookingSerializer.Superseded, Is.True, "The record was not deleted during the flush");
            Assert.That(Volatile.Read(ref deletedCount.Value), Is.EqualTo(1), "The deleted record was not disposed as deleted");

            var output = new TestObjectOutput();
            var input = new TestObjectInput();
            Assert.That(bContext.Read(new TestObjectKey { key = SupersededKey }, ref input, ref output).NotFound, Is.True);

            store.Log.FlushAndEvict(wait: true);
            var found = false;
            using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
            while (iter.GetNext())
            {
                if (iter.Key.AsRef<TestObjectKey>().key == FirstKey)
                {
                    Assert.That(((TestObjectValue)iter.ValueObject).value, Is.EqualTo(FirstValue));
                    found = true;
                }
            }
            Assert.That(found, Is.True, "The flushed record was not scanned");
        }

        /// <summary>Counts <see cref="DisposeReason.Deleted"/> disposals of the records of one key.</summary>
        internal readonly struct DeleteCountingTriggers : IRecordTriggers
        {
            readonly int key;
            readonly StrongBox<int> deletedCount;

            public DeleteCountingTriggers(int key, StrongBox<int> deletedCount)
            {
                this.key = key;
                this.deletedCount = deletedCount;
            }

            public bool CallOnFlush => false;
            public bool CallOnEvict => false;
            public bool CallOnDiskRead => false;
            public bool CallPostCopyToTail => false;
            public bool CallOnTruncate => false;

            public void OnDispose(ref LogRecord logRecord, DisposeReason reason)
            {
                if (reason == DisposeReason.Deleted && logRecord.Key.AsRef<TestObjectKey>().key == key)
                    _ = Interlocked.Increment(ref deletedCount.Value);
            }

            // Explicit no-ops (rather than relying on the IRecordTriggers defaults) so calls through the
            // TRecordTriggers generic constraint resolve here instead of boxing to dispatch the DIMs.
            public void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason) { }
            public void OnFlush(ref LogRecord logRecord, long logicalAddress) { }
            public void OnEvict(ref LogRecord logRecord, EvictionSource source) { }
            public void OnDiskRead(ref LogRecord logRecord) { }
            public void OnRecovery(Guid checkpointToken) { }
            public void OnRecoverySnapshotRead(ref LogRecord logRecord) { }
            public void OnCheckpoint(CheckpointTrigger trigger, Guid checkpointToken) { }
            public void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress, ref LogRecord dstLogRecord, long dstLogicalAddress)
                where TSourceLogRecord : ISourceLogRecord, allows ref struct
            { }
            public void OnTruncate(long newBeginAddress) { }
        }

        /// <summary>Serializes <see cref="TestObjectValue"/>, calling <see cref="OnSerialize"/> before writing each value.</summary>
        sealed class HookingSerializer : BinaryObjectSerializer<IHeapObject>
        {
            internal static Action<int> OnSerialize;
            static int superseded;

            internal static bool Superseded
            {
                get => Volatile.Read(ref superseded) != 0;
                set => Volatile.Write(ref superseded, value ? 1 : 0);
            }

            internal static void Reset()
            {
                OnSerialize = null;
                Superseded = false;
            }

            public override void Deserialize(out IHeapObject obj) => obj = new TestObjectValue { value = reader.ReadInt32() };

            public override void Serialize(IHeapObject obj)
            {
                var value = ((TestObjectValue)obj).value;
                OnSerialize?.Invoke(value);
                writer.Write(value);
            }
        }
    }
}