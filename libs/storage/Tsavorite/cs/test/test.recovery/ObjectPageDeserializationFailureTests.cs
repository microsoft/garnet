// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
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
    /// page, as a failed read does, rather than leave the wait unsignaled.
    /// </summary>
    [TestFixture]
    public class ObjectPageDeserializationFailureTests : TestBase
    {
        const int NumRecords = 10;
        const int UnreadableValue = -1;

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
    }
}