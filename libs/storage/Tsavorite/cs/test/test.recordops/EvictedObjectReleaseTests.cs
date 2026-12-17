// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.CompilerServices;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Tsavorite.test.Objects
{
    using static TestUtils;

    using ObjAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ObjStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// A record evicted from memory must not keep its heap object alive. The size tracker evicts by moving the head address, which
    /// can stop part-way through a page; the page itself is released only once the head passes its end. Until then the evicted
    /// records' objects must already be released, or the memory the tracker has stopped counting stays in use.
    /// </summary>
    [TestFixture]
    internal class EvictedObjectReleaseTests : TestBase
    {
        const int PageSize = 1 << MinKvLogPageSizeBits;             // 4 KB
        const long LogMemorySize = PageSize << 4;
        const long TargetSize = LogMemorySize;
        const int ObjectHeapSize = 8;                               // small, so the heap stays within the budget
        const int RecordsAfterTheObject = 300;                      // several pages' worth, so the head can move part-way through the first

        TsavoriteKV<ObjStoreFunctions, ObjAllocator> store;
        LogSizeTracker<ObjStoreFunctions, ObjAllocator> tracker;
        IDevice log, objlog;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "EvictedObject.log"), deleteOnClose: true);
            objlog = Devices.CreateLogDevice(Path.Join(MethodTestDir, "EvictedObject.obj.log"), deleteOnClose: true);

            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                ObjectLogDevice = objlog,
                MutableFraction = 0.9,
                LogMemorySize = LogMemorySize,
                PageSize = PageSize
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new SizedHeapObject.Serializer(), DefaultRecordTriggers.Instance)
             , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));

            // The tracker is not started, so the test alone decides when records are evicted
            tracker = new LogSizeTracker<ObjStoreFunctions, ObjAllocator>(store.Log, TargetSize, TargetSize / 8, TargetSize / 16, logger: null);
            store.Log.SetLogSizeTracker(tracker);
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            tracker = null;
            log?.Dispose();
            log = null;
            objlog?.Dispose();
            objlog = null;
            OnTearDown();
        }

        /// <summary>Upsert the first record, so that the caller keeps no reference to its object, and return where the record ends</summary>
        [MethodImpl(MethodImplOptions.NoInlining)]
        private long UpsertFirstObject(out WeakReference weakObject)
        {
            using var session = store.NewSession<TestObjectKey, Empty, Empty, Empty, SizedHeapObjectFunctions>(new SizedHeapObjectFunctions());
            var heapObject = new SizedHeapObject(ObjectHeapSize);
            weakObject = new WeakReference(heapObject);
            _ = session.BasicContext.Upsert(new TestObjectKey { key = 0 }, heapObject);
            return store.Log.TailAddress;
        }

        /// <summary>The control: evicting whole pages releases the objects, so nothing else holds on to them</summary>
        [Test, Category(TsavoriteKVTestCategory), Category(ObjectIdMapCategory)]
        public void EvictingWholePagesReleasesTheObjectsOfTheEvictedRecords()
        {
            _ = UpsertFirstObject(out var weakObject);

            using (var session = store.NewSession<TestObjectKey, Empty, Empty, Empty, SizedHeapObjectFunctions>(new SizedHeapObjectFunctions()))
            {
                for (var key = 1; key <= RecordsAfterTheObject; key++)
                    _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, new SizedHeapObject(ObjectHeapSize));
            }

            store.Log.FlushAndEvict(wait: true);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.That(weakObject.IsAlive, Is.False, "the evicted record's object is still referenced");
        }

        [Test, Category(TsavoriteKVTestCategory), Category(ObjectIdMapCategory)]
        public void EvictingPartOfAPageReleasesTheObjectsOfTheEvictedRecords()
        {
            var endOfFirstRecord = UpsertFirstObject(out var weakObject);

            using (var session = store.NewSession<TestObjectKey, Empty, Empty, Empty, SizedHeapObjectFunctions>(new SizedHeapObjectFunctions()))
            {
                for (var key = 1; key <= RecordsAfterTheObject; key++)
                    _ = session.BasicContext.Upsert(new TestObjectKey { key = key }, new SizedHeapObject(ObjectHeapSize));
            }

            // The head stops right after the first record, so only that record is evicted and its page is not released
            store.Log.Flush(wait: true);
            store.Log.ShiftHeadAddress(endOfFirstRecord, wait: true);
            ClassicAssert.AreEqual(endOfFirstRecord, store.Log.HeadAddress);
            ClassicAssert.Less(endOfFirstRecord, store.Log.TailAddress - PageSize, "the first page must not be the tail page");

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.That(weakObject.IsAlive, Is.False, "the evicted record's object is still referenced");
        }
    }
}
