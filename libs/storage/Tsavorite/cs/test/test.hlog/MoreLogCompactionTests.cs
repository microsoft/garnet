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
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;
    [TestFixture]
    internal class MoreLogCompactionTests : TestBase
    {
        private TsavoriteKV<LongStoreFunctions, LongAllocator> store;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(TestUtils.MethodTestDir, "MoreLogCompactionTests.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 26,
                LogDevice = log,
                LogMemorySize = 1L << 15,
                PageSize = MinKvLogPageSize,
            }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            TestUtils.OnTearDown();
        }

        /// <summary>Writes each record with an ETag, an expiration and a record type.</summary>
        internal sealed class OptionalFieldsFunctions : SimpleLongSimpleFunctions
        {
            internal const long ETag = 42;
            internal const long Expiration = 0x0123456789ABCDEL;
            internal const byte RecordType = 7;

            public override RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, System.ReadOnlySpan<byte> value, ref long input)
            {
                var fieldInfo = base.GetUpsertFieldInfo(key, value, ref input);
                fieldInfo.HasETag = true;
                fieldInfo.HasExpiration = true;
                fieldInfo.RecordType = RecordType;
                return fieldInfo;
            }

            public override bool InitialWriter(ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input, System.ReadOnlySpan<byte> srcValue, ref long output, ref UpsertInfo upsertInfo)
                => base.InitialWriter(ref dstLogRecord, in sizeInfo, ref input, srcValue, ref output, ref upsertInfo)
                    && dstLogRecord.TrySetETag(ETag) && dstLogRecord.TrySetExpiration(Expiration);
        }

        /// <summary>Compaction copies each live record to the tail with its ETag, expiration and record type.</summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        public void CompactionKeepsETagExpirationAndRecordType([Values] CompactionType compactionType)
        {
            const int totalRecords = 500;
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, OptionalFieldsFunctions>(new OptionalFieldsFunctions());
            var bContext = session.BasicContext;
            for (long key = 0; key < totalRecords; key++)
                _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref key));

            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            var compactUntil = session.Compact(store.Log.TailAddress, compactionType);
            ClassicAssert.AreEqual(compactUntil, store.Log.BeginAddress);

            var copies = 0;
            using var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress);
            while (iter.GetNext())
            {
                copies++;
                var key = iter.Key.AsRef<long>();
                ClassicAssert.AreEqual(OptionalFieldsFunctions.ETag, iter.ETag, $"ETag of key {key}");
                ClassicAssert.AreEqual(OptionalFieldsFunctions.Expiration, iter.Expiration, $"Expiration of key {key}");
                ClassicAssert.AreEqual(OptionalFieldsFunctions.RecordType, iter.RecordType, $"RecordType of key {key}");
            }
            ClassicAssert.AreEqual(totalRecords, copies);
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        [Category("Smoke")]

        public void DeleteCompactLookup([Values] CompactionType compactionType)
        {
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var bContext = session.BasicContext;

            const int totalRecords = 2000;
            var start = store.Log.TailAddress;
            long compactUntil = 0;

            for (long key = 0; key < totalRecords; key++)
            {
                if (key == 1010)
                    compactUntil = store.Log.TailAddress;
                _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref key));
            }

            for (long key = 0; key < totalRecords / 2; key++)
                _ = bContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));

            compactUntil = session.Compact(compactUntil, compactionType);

            ClassicAssert.AreEqual(compactUntil, store.Log.BeginAddress);

            using var session2 = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var bContext2 = session2.BasicContext;

            // Verify records by reading
            for (long key = 0; key < totalRecords; key++)
            {
                (var status, var output) = bContext2.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                if (status.IsPending)
                {
                    _ = bContext2.CompletePendingWithOutputs(out var completedOutputs, true);
                    ClassicAssert.IsTrue(completedOutputs.Next());
                    (status, output) = (completedOutputs.Current.Status, completedOutputs.Current.Output);
                    ClassicAssert.IsFalse(completedOutputs.Next());
                }

                if (key < totalRecords / 2)
                {
                    ClassicAssert.IsTrue(status.NotFound);
                }
                else
                {
                    ClassicAssert.IsTrue(status.Found);
                    ClassicAssert.AreEqual(key, output);
                }
            }
        }

        /// <summary>Reads the first 8 bytes of a value of any length.</summary>
        sealed class FirstLongFunctions : SessionFunctionsBase<long, long, Empty>
        {
            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref long input, ref long output, ref ReadInfo readInfo)
            {
                output = BitConverter.ToInt64(srcLogRecord.ValueSpan);
                return true;
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        public void CompactToAddressInsideClosedRecordEndsAtRecordBoundary([Values] CompactionType compactionType)
        {
            const int numKeys = 100;
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, FirstLongFunctions>(new FirstLongFunctions());
            var bContext = session.BasicContext;

            var firstBatchStart = store.Log.TailAddress;
            for (long key = 0; key < numKeys; key++)
                ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref key)).IsFaulted);
            var firstBatchEnd = store.Log.TailAddress;

            // A larger value does not fit in place, so each Upsert copies its record to the tail and seals the original, which is still mutable.
            var largeValue = GC.AllocateArray<byte>(64, pinned: true);
            for (long key = 0; key < numKeys; key++)
            {
                _ = BitConverter.TryWriteBytes(largeValue, key);
                ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), largeValue).IsFaulted);
            }
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);

            var firstBatchAddresses = new List<long>();
            using (var iter = store.Log.Scan(firstBatchStart, firstBatchEnd, includeClosedRecords: true))
            {
                while (iter.GetNext())
                {
                    ClassicAssert.IsTrue(iter.Info.IsSealed, $"The first batch's record at {iter.CurrentAddress} should be sealed");
                    firstBatchAddresses.Add(iter.CurrentAddress);
                }
            }
            ClassicAssert.AreEqual(numKeys, firstBatchAddresses.Count);

            // The scan returns no record below an address within the second record, because both records are sealed. Compaction still ends at
            // the second record's end, which is the third record's address, rather than within the second record.
            var compactedUntil = session.Compact(firstBatchAddresses[1] + 8, compactionType);
            ClassicAssert.AreEqual(firstBatchAddresses[2], compactedUntil);
            ClassicAssert.AreEqual(firstBatchAddresses[2], store.Log.BeginAddress);

            // A scan from BeginAddress returns every record of the second batch.
            var numScanned = 0;
            using (var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress))
            {
                while (iter.GetNext())
                {
                    ClassicAssert.AreEqual(largeValue.Length, iter.ValueSpan.Length, $"Record at {iter.CurrentAddress}");
                    numScanned++;
                }
            }
            ClassicAssert.AreEqual(numKeys, numScanned);

            // A second compaction keeps every key.
            _ = session.Compact(store.Log.SafeReadOnlyAddress, compactionType);
            for (long key = 0; key < numKeys; key++)
            {
                var (status, output) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                if (status.IsPending)
                {
                    _ = bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                    using (completedOutputs)
                    {
                        ClassicAssert.IsTrue(completedOutputs.Next());
                        (status, output) = (completedOutputs.Current.Status, completedOutputs.Current.Output);
                    }
                }
                ClassicAssert.IsTrue(status.Found, $"Key {key} should be found");
                ClassicAssert.AreEqual(key, output);
            }
        }

        [Test]
        [Category("TsavoriteKV")]
        [Category("Compaction")]
        public void CompactionFromAnEpochProtectedThreadThrows([Values] CompactionType compactionType)
        {
            // Each copy to the tail acquires the epoch, which is not reentrant, so compaction refuses at once on a thread that holds it, before it
            // copies anything or moves BeginAddress.
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var bContext = session.BasicContext;
            for (long key = 0; key < 1000; key++)
                _ = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref key));
            store.Log.FlushAndEvict(wait: true);

            var beginAddress = store.Log.BeginAddress;
            var tailAddress = store.Log.TailAddress;
            var compactUntil = store.Log.SafeReadOnlyAddress;
            store.epoch.Resume();
            try
            {
                _ = Assert.Throws<TsavoriteException>(() => session.Compact(compactUntil, compactionType));
            }
            finally
            {
                store.epoch.Suspend();
            }
            ClassicAssert.AreEqual(beginAddress, store.Log.BeginAddress);
            ClassicAssert.AreEqual(tailAddress, store.Log.TailAddress);

            // From an unprotected thread the same compaction runs.
            var compactedUntil = session.Compact(compactUntil, compactionType);
            ClassicAssert.Greater(compactedUntil, beginAddress);
            ClassicAssert.AreEqual(compactedUntil, store.Log.BeginAddress);
        }
    }
}