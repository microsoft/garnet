// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery.objects
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// A page read from disk deserializes the page's objects in the device's completion callback. A failure there must reach whoever waits for the
    /// page, as a failed read does, rather than leave the wait unsignaled. Pending reads of single records deserialize their objects too; neither
    /// reports a failure, whether to deserialize an object or to submit an object-log read, while a read into the buffers it releases is in flight.
    /// </summary>
    [TestFixture]
    public class ObjectPageDeserializationFailureTests : TestBase
    {
        const int NumRecords = 10;
        const int UnreadableValue = -1;
        const int UnreadableSize = 7;
        const int NumLargeObjects = 2;
        const int LargeObjectSize = 3 << 20;
        const int MultiBufferObjectSize = 6 << 20;

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ScanReportsPageObjectDeserializationFailure()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.log"), deleteOnClose: true);
            using var objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.obj.log"), deleteOnClose: true);
            using var store = new TsavoriteKV<ClassStoreFunctions, ClassAllocator>(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new FailingSerializer(), DefaultRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            using (var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions()))
            {
                var bContext = session.BasicContext;
                for (var key = 0; key < NumRecords; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestObjectValue { value = key == NumRecords / 2 ? UnreadableValue : key }, Empty.Default);
            }
            store.Log.FlushAndEvict(wait: true);

            var scan = Task.Run(() =>
            {
                using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
                while (iter.GetNext())
                {
                }
            });

            // A failed page read ends the scan, which reports it as a cancellation of the page's load.
            var ex = Assert.Catch<AggregateException>(() => scan.Wait(TimeSpan.FromSeconds(30)),
                "The scan did not finish after the page's objects failed to deserialize");
            Assert.That(ex.InnerException, Is.InstanceOf<OperationCanceledException>());
        }

        /// <summary>
        /// A page's objects are read ahead into several buffers. When an object fails to deserialize, reads issued ahead of it can still be in flight,
        /// and whoever waits for the page releases or reuses the buffers once the failure is reported, so the failure is reported only when they complete.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ScanReportsPageObjectDeserializationFailureAfterReadAhead()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.log"), deleteOnClose: true);
            using var objlog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.obj.log"), deleteOnClose: true));
            using var deserializationFailed = new ManualResetEventSlim(false);
            using var store = CreateLargeObjectStore(log, objlog, () => new FailingLargeObjectSerializer(UnreadableSize, deserializationFailed));

            // The unreadable object is first, and the objects after it on the page fill more than the first read buffer.
            using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
            {
                var bContext = session.BasicContext;
                _ = bContext.Upsert(new TestObjectKey { key = 0 }, new TestLargeObjectValue(UnreadableSize), Empty.Default);
                for (var key = 1; key <= NumLargeObjects; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(LargeObjectSize), Empty.Default);
            }
            store.Log.FlushAndEvict(wait: true);
            Assert.That((store.Log.TailAddress - 1) / MinKvLogPageSize, Is.EqualTo(store.Log.BeginAddress / MinKvLogPageSize), "The records must be on one page");

            // Hold the scan's object-log reads: the first fills the buffer holding the unreadable object, the second is read ahead into the next buffer.
            objlog.Gate = true;
            var scan = Task.Run(() =>
            {
                using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
                while (iter.GetNext())
                {
                }
            });
            objlog.WaitForPending(2, TimeSpan.FromSeconds(30));
            objlog.Release(0);

            // The deserialization fails while the read ahead is held, and its page read must not be reported failed until that read completes.
            Assert.That(deserializationFailed.Wait(TimeSpan.FromSeconds(30)), Is.True, "The unreadable object was not deserialized");
            Assert.That(Task.WaitAny([scan], TimeSpan.FromSeconds(1)), Is.EqualTo(-1),
                "The page read failure was reported while a read into the page's object buffers was in flight");
            objlog.Release(1);

            // A failed page read ends the scan, which reports it as a cancellation of the page's load.
            var ex = Assert.Catch<AggregateException>(() => scan.Wait(TimeSpan.FromSeconds(30)),
                "The scan did not finish after the page's objects failed to deserialize");
            Assert.That(ex.InnerException, Is.InstanceOf<OperationCanceledException>());
        }

        /// <summary>
        /// A pending read of a record reads its object-log bytes ahead into several buffers when its object fills more than one. When the object fails to
        /// deserialize, reads issued ahead for the rest of it can still be in flight, so the read must not fail, which releases the buffers they read into,
        /// until those complete.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void PendingReadReportsObjectDeserializationFailureAfterReadAhead()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.log"), deleteOnClose: true);
            using var objlog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Combine(MethodTestDir, "deserialize.obj.log"), deleteOnClose: true));
            using var deserializationFailed = new ManualResetEventSlim(false);
            using var store = CreateLargeObjectStore(log, objlog, () => new FailingLargeObjectSerializer(MultiBufferObjectSize, deserializationFailed));

            var key = new TestObjectKey { key = 0 };
            using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
            var bContext = session.BasicContext;
            _ = bContext.Upsert(key, new TestLargeObjectValue(MultiBufferObjectSize), Empty.Default);
            store.Log.FlushAndEvict(wait: true);

            // Hold the read's object-log reads: the first fills the buffer holding the start of the object, the second is read ahead into the next buffer.
            objlog.Gate = true;
            var read = Task.Run(() => ReadPending(bContext, key));
            objlog.WaitForPending(2, TimeSpan.FromSeconds(30));
            objlog.Release(0);

            // The deserialization fails while the read ahead is held, and the read must not fail until that read completes.
            Assert.That(deserializationFailed.Wait(TimeSpan.FromSeconds(30)), Is.True, "The unreadable object was not deserialized");
            Assert.That(Task.WaitAny([read], TimeSpan.FromSeconds(1)), Is.EqualTo(-1),
                "The read failed while a read into its object buffers was in flight");
            objlog.Release(1);

            var ex = Assert.Catch<AggregateException>(() => read.Wait(TimeSpan.FromSeconds(30)), "The read did not fail");
            Assert.That(ex.InnerException, Is.InstanceOf<InvalidDataException>());
        }

        /// <summary>
        /// A page's objects are read ahead into several buffers. When the device rejects the submission of a read after accepting an earlier one, the
        /// page read fails, and is reported only once the accepted read completes; the rejected read must not leave the buffers waiting for it forever.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ScanReportsObjectLogReadSubmissionFailureAfterReadAhead()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.log"), deleteOnClose: true);
            var gatedObjlog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.obj.log"), deleteOnClose: true));
            using var objlog = new ThrowOnNthReadDevice(gatedObjlog);
            using var store = CreateLargeObjectStore(log, objlog, () => new TestLargeObjectValue.Serializer());

            using (var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions()))
            {
                var bContext = session.BasicContext;
                for (var key = 0; key < NumLargeObjects; key++)
                    _ = bContext.Upsert(new TestObjectKey { key = key }, new TestLargeObjectValue(LargeObjectSize), Empty.Default);
            }
            store.Log.FlushAndEvict(wait: true);

            // Hold the scan's first object-log read, and fail the submission of the second, which is read ahead into the next buffer.
            gatedObjlog.Gate = true;
            objlog.ThrowReadsAfter = objlog.ForwardedReadCount + 1;
            var scan = Task.Run(() =>
            {
                using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
                while (iter.GetNext())
                {
                }
            });
            gatedObjlog.WaitForPending(1, TimeSpan.FromSeconds(30));
            Assert.That(Task.WaitAny([scan], TimeSpan.FromSeconds(1)), Is.EqualTo(-1),
                "The page read failure was reported while a read into the page's object buffers was in flight");
            gatedObjlog.Release(0);

            // A failed page read ends the scan, which reports it as a cancellation of the page's load.
            var ex = Assert.Catch<AggregateException>(() => scan.Wait(TimeSpan.FromSeconds(30)),
                "The scan did not finish after an object-log read failed to submit");
            Assert.That(ex.InnerException, Is.InstanceOf<OperationCanceledException>());
        }

        /// <summary>
        /// A pending read of a record whose object fills more than one buffer reads it ahead into several. When the device rejects the submission of a
        /// read after accepting an earlier one, the read fails, but only once the accepted read completes; the rejected read must not leave the buffers
        /// waiting for it forever.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void PendingReadReportsObjectLogReadSubmissionFailureAfterReadAhead()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.log"), deleteOnClose: true);
            var gatedObjlog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.obj.log"), deleteOnClose: true));
            using var objlog = new ThrowOnNthReadDevice(gatedObjlog);
            using var store = CreateLargeObjectStore(log, objlog, () => new TestLargeObjectValue.Serializer());
            using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
            var bContext = session.BasicContext;
            var key = new TestObjectKey { key = 0 };
            _ = bContext.Upsert(key, new TestLargeObjectValue(MultiBufferObjectSize), Empty.Default);
            store.Log.FlushAndEvict(wait: true);

            // Hold the read's first object-log read, and fail the submission of the second, which is read ahead into the next buffer.
            gatedObjlog.Gate = true;
            objlog.ThrowReadsAfter = objlog.ForwardedReadCount + 1;
            var read = Task.Run(() => ReadPending(bContext, key));
            gatedObjlog.WaitForPending(1, TimeSpan.FromSeconds(30));
            Assert.That(Task.WaitAny([read], TimeSpan.FromSeconds(1)), Is.EqualTo(-1),
                "The read failed while a read into its object buffers was in flight");
            gatedObjlog.Release(0);

            var ex = Assert.Catch<AggregateException>(() => read.Wait(TimeSpan.FromSeconds(30)), "The read did not fail");
            Assert.That(ex.InnerException, Is.InstanceOf<IOException>());
        }

        /// <summary>
        /// A device may complete a read and then throw out of its submission. The read is retired from its buffer once, by its completion, so the
        /// pending read fails with the submission failure.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void PendingReadRetiresReadCompletedBeforeSubmissionFailureOnce()
        {
            using var log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.log"), deleteOnClose: true);
            using var objlog = new CallbackThenThrowDevice(Devices.CreateLogDevice(Path.Combine(MethodTestDir, "submit.obj.log"), deleteOnClose: true))
            {
                DeferReadsBefore = 1
            };
            using var store = CreateLargeObjectStore(log, objlog, () => new TestLargeObjectValue.Serializer());
            using var session = store.NewSession<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions>(new TestLargeObjectFunctions());
            var bContext = session.BasicContext;
            var key = new TestObjectKey { key = 0 };
            _ = bContext.Upsert(key, new TestLargeObjectValue(MultiBufferObjectSize), Empty.Default);
            store.Log.FlushAndEvict(wait: true);

            // The first object-log read is held; the second completes and then fails to submit.
            var read = Task.Run(() => ReadPending(bContext, key));
            var spinWait = new SpinWait();
            while (objlog.DeferredCount == 0 && !read.IsCompleted)
                spinWait.SpinOnce();
            objlog.CompleteDeferred();

            var ex = Assert.Catch<AggregateException>(() => read.Wait(TimeSpan.FromSeconds(30)), "The read did not fail");
            Assert.That(ex.InnerException, Is.InstanceOf<IOException>());
        }

        /// <summary>Reads <paramref name="key"/>, which must go pending, to completion.</summary>
        static void ReadPending(BasicContext<TestObjectKey, TestLargeObjectInput, TestLargeObjectOutput, Empty, TestLargeObjectFunctions, ClassStoreFunctions, ClassAllocator> bContext,
            TestObjectKey key)
        {
            TestLargeObjectInput input = new() { wantValueStyle = TestValueStyle.Object };
            TestLargeObjectOutput output = new();
            var status = bContext.Read(key, ref input, ref output, Empty.Default);
            Assert.That(status.IsPending, Is.True, $"The record was not read from disk: {status}");
            _ = bContext.CompletePending(wait: true);
        }

        static TsavoriteKV<ClassStoreFunctions, ClassAllocator> CreateLargeObjectStore(IDevice log, IDevice objlog, Func<IObjectSerializer<IHeapObject>> valueSerializerCreator)
            => new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), valueSerializerCreator, DefaultRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

        /// <summary>Serializes <see cref="TestObjectValue"/>, and fails to deserialize <see cref="UnreadableValue"/>.</summary>
        sealed class FailingSerializer : BinaryObjectSerializer<IHeapObject>
        {
            public override void Deserialize(out IHeapObject obj)
            {
                var value = reader.ReadInt32();
                if (value == UnreadableValue)
                    throw new InvalidDataException("Injected object deserialization failure");
                obj = new TestObjectValue { value = value };
            }

            public override void Serialize(IHeapObject obj) => writer.Write(((TestObjectValue)obj).value);
        }

        /// <summary>Serializes <see cref="TestLargeObjectValue"/>, and fails to deserialize one of <paramref name="unreadableSize"/> bytes.</summary>
        sealed class FailingLargeObjectSerializer(int unreadableSize, ManualResetEventSlim failed) : BinaryObjectSerializer<IHeapObject>
        {
            public override void Deserialize(out IHeapObject obj)
            {
                var size = reader.ReadInt32();
                if (size == unreadableSize)
                {
                    failed.Set();
                    throw new InvalidDataException("Injected object deserialization failure");
                }
                obj = new TestLargeObjectValue { value = reader.ReadBytes(size) };
            }

            public override void Serialize(IHeapObject obj)
            {
                var value = ((TestLargeObjectValue)obj).value;
                writer.Write(value.Length);
                writer.Write(value);
            }
        }
    }
}