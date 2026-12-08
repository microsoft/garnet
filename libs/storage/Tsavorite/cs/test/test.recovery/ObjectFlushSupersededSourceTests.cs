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
    using CountingAllocator = ObjectAllocator<StoreFunctions<SpanByteComparer, ObjectFlushSupersededSourceTests.DeleteCountingTriggers>>;
    using CountingStoreFunctions = StoreFunctions<SpanByteComparer, ObjectFlushSupersededSourceTests.DeleteCountingTriggers>;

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
        const int NoValue = -1;

        // Longer than the default maximum inline key size, so the key is held in an overflow allocation
        const int OverflowKeyLength = 2048;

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
        /// An update or delete of the only record of a key that cannot change the record in place writes a new record and elides the source
        /// from its tag chain, releasing the source's object. Allocating the new record may turn the page, which moves ReadOnlyAddress past
        /// the source and refreshes the epoch, so another thread may start flushing the source's page before this operation elides the source.
        /// The source must keep its object until that flush has written it.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void FlushWritesObjectOfRecordElidedAfterPageTurn([Values] ElidingOperation operation)
        {
            HookingSerializer.Reset();
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "elide.log"), deleteOnClose: true);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "elide.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ClassStoreFunctions, ClassAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
                MutableFraction = 0.1,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new HookingSerializer(), DefaultRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            // Put the source on the first page, then fill the second page so the operation's new record turns to the third page,
            // which makes the first page read-only.
            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            _ = bContext.Upsert(new TestObjectKey { key = FirstKey }, new TestObjectValue { value = FirstValue }, Empty.Default);
            var supersededAddress = store.Log.TailAddress;
            _ = bContext.Upsert(new TestObjectKey { key = SupersededKey }, new TestObjectValue { value = SupersededValue }, Empty.Default);
            var recordSize = store.Log.TailAddress - supersededAddress;
            for (var key = SupersededKey + 1; store.Log.TailAddress + recordSize <= 2 * MinKvLogPageSize; key++)
                _ = bContext.Upsert(new TestObjectKey { key = key }, new TestObjectValue { value = key }, Empty.Default);
            Assert.That(store.Log.TailAddress, Is.GreaterThan(MinKvLogPageSize));
            Assert.That(store.Log.ReadOnlyAddress, Is.LessThanOrEqualTo(supersededAddress));

            // Another thread holds the epoch, so the flush of the first page waits for it rather than running on the page-turning thread. Once the
            // new record is allocated, that thread flushes the page; its flush pauses while writing the first record's object, after copying the page.
            using var drain = new ManualResetEventSlim();
            using var flushPaused = new ManualResetEventSlim();
            using var resumeFlush = new ManualResetEventSlim();
            using var epochHeld = new ManualResetEventSlim();
            HookingSerializer.OnSerialize = value =>
            {
                if (value != FirstValue)
                    return;
                flushPaused.Set();
                _ = resumeFlush.Wait(TimeSpan.FromSeconds(30));
            };
            var flusher = Task.Factory.StartNew(() =>
            {
                store.epoch.Resume();
                try
                {
                    epochHeld.Set();
                    _ = drain.Wait(TimeSpan.FromSeconds(30));
                    store.epoch.ProtectAndDrain();
                }
                finally
                {
                    store.epoch.Suspend();
                }
            }, TaskCreationOptions.LongRunning);
            Assert.That(epochHeld.Wait(TimeSpan.FromSeconds(30)), Is.True);

            var functions = new NoInPlaceUpdateFunctions
            {
                OnNewRecord = () =>
                {
                    drain.Set();
                    HookingSerializer.Superseded = flushPaused.Wait(TimeSpan.FromSeconds(30));
                }
            };
            Status status;
            using (var updateSession = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, NoInPlaceUpdateFunctions>(functions))
            {
                var key = new TestObjectKey { key = SupersededKey };
                var input = new TestObjectInput { value = 1 };
                status = operation switch
                {
                    ElidingOperation.Upsert => updateSession.BasicContext.Upsert(key, new TestObjectValue { value = SupersededValue + 1 }, Empty.Default),
                    ElidingOperation.RMW => updateSession.BasicContext.RMW(key, ref input),
                    _ => updateSession.BasicContext.Delete(key),
                };
            }
            resumeFlush.Set();
            drain.Set();
            flusher.GetAwaiter().GetResult();
            HookingSerializer.OnSerialize = null;
            Assert.That(HookingSerializer.Superseded, Is.True, "The source's page was not being flushed when the operation completed");
            Assert.That(status.IsCompletedSuccessfully, Is.True, $"The operation returned {status}");
            Assert.That(store.Log.ReadOnlyAddress, Is.GreaterThan(supersededAddress));

            // Read the flushed page back from disk; the source must carry its own object.
            store.Log.FlushAndEvict(wait: true);
            var found = new Dictionary<long, (int key, int value)>();
            using (var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress))
            {
                while (iter.GetNext())
                {
                    if (!iter.Info.Tombstone)
                        found[iter.CurrentAddress] = (iter.Key.AsRef<TestObjectKey>().key, (iter.ValueObject as TestObjectValue)?.value ?? NoValue);
                }
            }

            Assert.That(found.TryGetValue(supersededAddress, out var superseded), Is.True, "The source record was not scanned");
            Assert.That(superseded, Is.EqualTo((SupersededKey, SupersededValue)));
            Assert.That(found.ContainsValue((FirstKey, FirstValue)), Is.True);
            if (operation != ElidingOperation.Delete)
                Assert.That(found.ContainsValue((SupersededKey, SupersededValue + 1)), Is.True);
        }

        public enum ElidingOperation { Upsert, RMW, Delete }

        /// <summary>Declines every in-place update, so each update writes a new record, and calls <see cref="OnNewRecord"/> before writing it.</summary>
        sealed class NoInPlaceUpdateFunctions : TestObjectFunctions
        {
            internal Action OnNewRecord;

            public override bool InPlaceWriter(ref LogRecord logRecord, ref TestObjectInput input, IHeapObject srcValue, ref TestObjectOutput output, ref UpsertInfo upsertInfo) => false;

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo) => false;

            public override bool InPlaceDeleter(ref LogRecord logRecord, ref DeleteInfo deleteInfo) => false;

            public override bool InitialWriter(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, IHeapObject srcValue, ref TestObjectOutput output, ref UpsertInfo upsertInfo)
            {
                OnNewRecord?.Invoke();
                return base.InitialWriter(ref logRecord, in sizeInfo, ref input, srcValue, ref output, ref upsertInfo);
            }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref TestObjectInput input, ref TestObjectOutput output, ref RMWInfo rmwInfo)
            {
                OnNewRecord?.Invoke();
                return base.CopyUpdater(in srcLogRecord, ref dstLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
            }

            public override bool InitialDeleter(ref LogRecord logRecord, ref DeleteInfo deleteInfo)
            {
                OnNewRecord?.Invoke();
                return base.InitialDeleter(ref logRecord, ref deleteInfo);
            }
        }

        /// <summary>
        /// Deleting a record disposes it as deleted, which releases only its value; applications release resources kept outside the record (such as
        /// files named by its value) on that disposal. A flush reads a record's value only if it is held out of line, so deleting a record with an
        /// inline value while a flush is serializing its page must still dispose it as deleted, and must leave an overflow key for the flush to write.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void DeleteDuringFlushDisposesRecordWithInlineValue([Values] bool elidable, [Values] bool overflowKey)
        {
            HookingSerializer.Reset();
            var firstKey = MakeKey(FirstKey, sizeof(int));
            var deletedKey = MakeKey(SupersededKey, overflowKey ? OverflowKeyLength : sizeof(int));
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
            }, StoreFunctions.Create(SpanByteComparer.Instance, () => new HookingSerializer(), new DeleteCountingTriggers(deletedKey, deletedCount))
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            using var session = store.NewSession<TestSpanByteKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            var inlineValue = BitConverter.GetBytes(SupersededValue);
            if (!elidable)
            {
                // A read-only earlier record for the key keeps the deleted record from being elided from its tag chain
                _ = bContext.Upsert(TestSpanByteKey.FromArray(deletedKey), inlineValue, Empty.Default);
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            }
            _ = bContext.Upsert(TestSpanByteKey.FromArray(firstKey), new TestObjectValue { value = FirstValue }, Empty.Default);
            _ = bContext.Upsert(TestSpanByteKey.FromArray(deletedKey), inlineValue, Empty.Default);

            HookingSerializer.OnSerialize = value =>
            {
                if (value != FirstValue)
                    return;
                _ = Task.Run(() =>
                {
                    using var otherSession = store.NewSession<TestSpanByteKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
                    return otherSession.BasicContext.Delete(TestSpanByteKey.FromArray(deletedKey));
                }).GetAwaiter().GetResult();
                HookingSerializer.Superseded = true;
            };

            store.Log.Flush(wait: true);
            HookingSerializer.OnSerialize = null;
            Assert.That(HookingSerializer.Superseded, Is.True, "The record was not deleted during the flush");
            Assert.That(Volatile.Read(ref deletedCount.Value), Is.EqualTo(1), "The deleted record was not disposed as deleted");

            var output = new TestObjectOutput();
            var input = new TestObjectInput();
            Assert.That(bContext.Read(TestSpanByteKey.FromArray(deletedKey), ref input, ref output).NotFound, Is.True);

            // Read the flushed page back from disk; the deleted record must carry its key, and the first record its object.
            store.Log.FlushAndEvict(wait: true);
            int firstFound = 0, deletedFound = 0;
            using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
            while (iter.GetNext())
            {
                if (iter.Key.SequenceEqual(firstKey))
                {
                    Assert.That(((TestObjectValue)iter.ValueObject).value, Is.EqualTo(FirstValue));
                    firstFound++;
                }
                else if (!iter.Info.Tombstone && iter.Key.SequenceEqual(deletedKey))
                    deletedFound++;
            }
            Assert.That(firstFound, Is.EqualTo(1), "The flushed record was not scanned");
            Assert.That(deletedFound, Is.EqualTo(elidable ? 1 : 2), "The deleted key's flushed records were not scanned");
        }

        static byte[] MakeKey(int key, int length)
        {
            var bytes = new byte[length];
            _ = BitConverter.TryWriteBytes(bytes, key);
            return bytes;
        }

        /// <summary>Counts <see cref="DisposeReason.Deleted"/> disposals of the records of one key.</summary>
        internal readonly struct DeleteCountingTriggers : IRecordTriggers
        {
            readonly byte[] key;
            readonly StrongBox<int> deletedCount;

            public DeleteCountingTriggers(byte[] key, StrongBox<int> deletedCount)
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
                if (reason == DisposeReason.Deleted && logRecord.Key.SequenceEqual(key))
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