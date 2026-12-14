// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using IntAllocator = SpanByteAllocator<StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>>;
    using IntStoreFunctions = StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>;
    [TestFixture]
    internal class PostOperationsTests : TestBase
    {
        class PostFunctions : SimpleIntSimpleFunctions
        {
            internal long pswAddress;
            internal long piuAddress;
            internal long pcuAddress;
            internal long psdAddress;
            internal bool returnFalseFromPCU;
            internal bool deleteOnRmw;
            internal bool deleteInCopyUpdater;
            internal Action beforeCopyDelete;
            internal readonly List<bool> tombstonePublications = [];

            internal void Clear()
            {
                pswAddress = LogAddress.kInvalidAddress;
                piuAddress = LogAddress.kInvalidAddress;
                pcuAddress = LogAddress.kInvalidAddress;
                psdAddress = LogAddress.kInvalidAddress;
            }

            internal PostFunctions() : base() { }

            public override void PostInitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref int input, ReadOnlySpan<byte> src, ref int output, ref UpsertInfo upsertInfo)
                => pswAddress = upsertInfo.Address;

            public override bool InitialUpdater(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                dstLogRecord.ValueSpan.AsRef<int>() = input;
                return true;
            }

            /// <inheritdoc/>
            public override void PostInitialUpdater(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref int value, ref int output, ref RMWInfo rmwInfo)
                => piuAddress = rmwInfo.Address;

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                if (deleteOnRmw)
                    rmwInfo.Action = RMWAction.ExpireAndStop;
                return false;
            }

            public override bool NeedCopyUpdate<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                if (!deleteOnRmw)
                    return true;
                beforeCopyDelete?.Invoke();
                if (deleteInCopyUpdater)
                    return true;
                rmwInfo.Action = RMWAction.ExpireAndStop;
                return false;
            }

            public override void PostRMWOperation<TKey, TEpochAccessor>(TKey key, ref int input, ref RMWInfo rmwInfo, TEpochAccessor epochAccessor)
            {
                if (deleteOnRmw)
                    tombstonePublications.Add(rmwInfo.TombstonePublished);
            }

            /// <inheritdoc/>
            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                if (deleteOnRmw)
                {
                    rmwInfo.Action = RMWAction.ExpireAndStop;
                    return false;
                }
                dstLogRecord.ValueSpan.AsRef<int>() = srcLogRecord.ValueSpan.AsRef<int>();
                return true;
            }

            /// <inheritdoc/>
            public override bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                pcuAddress = rmwInfo.Address;
                if (returnFalseFromPCU)
                    rmwInfo.Action = RMWAction.ExpireAndStop;
                return !returnFalseFromPCU;
            }

            public override void PostInitialDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
                => psdAddress = deleteInfo.Address;

            public override bool InPlaceDeleter(ref LogRecord dstLogRecord, ref DeleteInfo deleteInfo)
                => false;
        }

        private TsavoriteKV<IntStoreFunctions, IntAllocator> store;
        private ClientSession<TestSpanByteKey, int, int, Empty, PostFunctions, IntStoreFunctions, IntAllocator> session;
        private BasicContext<TestSpanByteKey, int, int, Empty, PostFunctions, IntStoreFunctions, IntAllocator, BasicSessionLocker<IntStoreFunctions, IntAllocator>> bContext;
        private IDevice log;

        const int NumRecords = 100;
        const int TargetKey = 42;
        long expectedAddress;

        [SetUp]
        public void Setup()
        {
            // Clean up log files from previous test runs in case they weren't cleaned up
            DeleteDirectory(MethodTestDir, wait: true);

            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "PostOperations.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 26,
                LogDevice = log,
                LogMemorySize = 1L << 15,
                PageSize = MinKvLogPageSize
            }, StoreFunctions.Create(IntKeyComparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
            session = store.NewSession<TestSpanByteKey, int, int, Empty, PostFunctions>(new PostFunctions());
            bContext = session.BasicContext;
            Populate();
        }

        [TearDown]
        public void TearDown()
        {
            session?.Dispose();
            session = null;
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        void Populate()
        {
            for (var key = 0; key < NumRecords; ++key)
            {
                expectedAddress = store.Log.TailAddress;
                if ((expectedAddress % store.hlogBase.PageSize) == 0)
                    expectedAddress += PageHeader.Size;
                var value = key * 100;
                _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
                ClassicAssert.AreEqual(expectedAddress, session.functions.pswAddress);
            }

            session.functions.Clear();
            expectedAddress = store.Log.TailAddress;
        }

        internal void CompletePendingAndVerifyInsertedAddress()
        {
            // Note: Only Read and RMW have Pending results.
            _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
            _ = GetSinglePendingResult(completedOutputs, out var recordMetadata);
            ClassicAssert.AreEqual(expectedAddress, recordMetadata.Address);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void PostInitialWriterTest()
        {
            // Populate has already executed the not-found test (InternalInsert) as part of its normal insert.

            // Execute the ReadOnly (InternalInsert) test
            store.Log.FlushAndEvict(wait: true);
            int key = TargetKey, value = TargetKey * 100;
            _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
            _ = bContext.CompletePending(wait: true);
            ClassicAssert.AreEqual(expectedAddress, session.functions.pswAddress);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void PostInitialUpdaterTest()
        {
            // Execute the not-found test (InternalRMW).
            int key = NumRecords + 1, value = (NumRecords + 1) * 1000;
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
            ClassicAssert.AreEqual(expectedAddress, session.functions.piuAddress);
            session.functions.Clear();

            // Now cause an attempt at InPlaceUpdater, which we've set to fail, so CopyUpdater is done (InternalInsert).
            expectedAddress = store.Log.TailAddress;
            key = TargetKey;
            value = TargetKey * 1000;

            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
            ClassicAssert.AreEqual(expectedAddress, session.functions.pcuAddress);

            // Execute the not-in-memory test (InternalContinuePendingRMW). First delete the record so it has a tombstone; this will go to InitialUpdater.
            _ = bContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            store.Log.FlushAndEvict(wait: true);
            expectedAddress = store.Log.TailAddress;

            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
            CompletePendingAndVerifyInsertedAddress();
            ClassicAssert.AreEqual(expectedAddress, session.functions.piuAddress);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void PostCopyUpdaterTest()
        {
            // First try to modify in-memory, readonly (InternalRMW).
            var key = TargetKey;
            var value = TargetKey * 1000;
            store.Log.ShiftReadOnlyAddress(store.Log.ReadOnlyAddress, wait: true);
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
            ClassicAssert.AreEqual(expectedAddress, session.functions.pcuAddress);

            // Execute the not-in-memory test (InternalContinuePendingRMW).
            store.Log.FlushAndEvict(wait: true);
            expectedAddress = store.Log.TailAddress;
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
            CompletePendingAndVerifyInsertedAddress();
            ClassicAssert.AreEqual(expectedAddress, session.functions.pcuAddress);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void PostCopyUpdaterFalseTest([Values(FlushMode.ReadOnly, FlushMode.OnDisk)] FlushMode flushMode)
        {
            // Verify the key exists
            var key = TargetKey;
            var value = TargetKey * 1000;
            var (status, _ /*output*/) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.IsTrue(status.Found, "Expected the record to exist");
            session.functions.returnFalseFromPCU = true;

            // Make the record read-only
            if (flushMode == FlushMode.OnDisk)
                store.Log.ShiftReadOnlyAddress(store.Log.ReadOnlyAddress, wait: true);
            else
                store.Log.FlushAndEvict(wait: true);

            // Call RMW
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);

            // Verify the key no longer exists.
            (status, _ /*output*/) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.IsFalse(status.Found, "Expected the record to no longer exist");
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void RmwTombstonePublicationTest([Values(0, 1, 2)] int storageRegion, [Values] bool copyUpdater)
        {
            var functions = session.functions;
            functions.deleteOnRmw = true;
            functions.deleteInCopyUpdater = copyUpdater;
            if (storageRegion == 1)
                store.Log.Flush(wait: true);
            else if (storageRegion == 2)
                store.Log.FlushAndEvict(wait: true);

            int key = TargetKey, input = 0;
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input);
            _ = bContext.CompletePending(wait: true);
            ClassicAssert.AreEqual(1, functions.tombstonePublications.FindAll(published => published).Count);
            var (status, _) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            if (status.IsPending)
            {
                _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, _) = GetSinglePendingResult(outputs);
            }
            ClassicAssert.IsTrue(status.NotFound);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void RmwAllocationRetryDoesNotPublishTombstone()
        {
            store.Log.Flush(wait: true);
            var functions = session.functions;
            functions.deleteOnRmw = true;
            functions.deleteInCopyUpdater = true;
            functions.beforeCopyDelete = () =>
            {
                functions.beforeCopyDelete = null;
                store.Log.ShiftHeadAddress(store.Log.TailAddress, wait: false);
            };

            int key = TargetKey, input = 0;
            _ = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input);
            _ = bContext.CompletePending(wait: true);
            ClassicAssert.GreaterOrEqual(functions.tombstonePublications.Count, 2);
            ClassicAssert.IsFalse(functions.tombstonePublications[0], "Source eviction during allocation must retry without publishing a deletion.");
            ClassicAssert.AreEqual(1, functions.tombstonePublications.FindAll(published => published).Count);
            ClassicAssert.IsTrue(functions.tombstonePublications[^1]);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Smoke")]
        public void PostInitialDeleterTest()
        {
            // Execute the not-in-memory test (InternalDelete); InPlaceDeleter returns false to force a new record to be added.
            var key = TargetKey;
            _ = bContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.AreEqual(expectedAddress, session.functions.psdAddress);

            // Execute the not-in-memory test (InternalDelete).
            store.Log.FlushAndEvict(wait: true);
            expectedAddress = store.Log.TailAddress;
            key++;
            _ = bContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.AreEqual(expectedAddress, session.functions.psdAddress);
        }
    }
}