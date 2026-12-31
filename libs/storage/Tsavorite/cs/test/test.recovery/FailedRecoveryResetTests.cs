// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery.objects
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<TestObjectKey.Comparer, DefaultRecordTriggers>;

    /// <summary>
    /// Recovery restores the index and reads the checkpoint's pages before it sets the log's addresses, so a recovery that throws part-way must not leave
    /// that half-recovered state behind: a caller that carries on after the failure (Garnet does unless FailOnRecoveryError is set) would get an index
    /// pointing at records in a log that still looks empty, allocate new records over them, and lose them at the next checkpoint. The store must be empty
    /// and consistent instead.
    /// </summary>
    [TestFixture]
    public class FailedRecoveryResetTests : TestBase
    {
        const int NumRecords = 1000;
        const int FirstNewKey = 5000;
        const int NumNewKeys = 100;

        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task FailedSnapshotRecoveryLeavesEmptyConsistentStore()
        {
            Prepare(out var log, out var objlog, out var store);
            Guid token;
            try
            {
                Upsert(store, 0, NumRecords);
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            // Damage the snapshot's object file so that loading the objects fails after the index and pages have been read.
            var objectSnapshot = Directory.EnumerateFiles(Path.Combine(MethodTestDir, "check-points"), "snapshot.obj.dat*", SearchOption.AllDirectories).Single();
            using (var stream = new FileStream(objectSnapshot, FileMode.Open))
                stream.SetLength(stream.Length / 2);

            Guid token2;
            Prepare(out log, out objlog, out store);
            try
            {
                var beginAddress = store.Log.BeginAddress;
                var tailAddress = store.Log.TailAddress;
                _ = Assert.ThrowsAsync(Is.InstanceOf<Exception>(), async () => await store.RecoverAsync(default, token).ConfigureAwait(false));

                ClassicAssert.AreEqual(beginAddress, store.Log.BeginAddress, "BeginAddress after the failed recovery");
                ClassicAssert.AreEqual(tailAddress, store.Log.TailAddress, "TailAddress after the failed recovery");
                VerifyKeys(store, 0, NumRecords, expectFound: false, "after the failed recovery");

                Upsert(store, FirstNewKey, NumNewKeys);
                VerifyKeys(store, FirstNewKey, NumNewKeys, expectFound: true, "after writing to the reset store");
                ClassicAssert.IsTrue(store.TryInitiateHybridLogCheckpoint(out token2, CheckpointType.Snapshot));
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
            }
            finally
            {
                Destroy(log, objlog, store);
            }

            // What the store held after the failed recovery is exactly what the next checkpoint recovers.
            Prepare(out log, out objlog, out store);
            try
            {
                _ = await store.RecoverAsync(default, token2).ConfigureAwait(false);
                VerifyKeys(store, 0, NumRecords, expectFound: false, "after recovering the next checkpoint");
                VerifyKeys(store, FirstNewKey, NumNewKeys, expectFound: true, "after recovering the next checkpoint");
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        private static void Upsert(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, int firstKey, int count)
        {
            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            for (var key = firstKey; key < firstKey + count; key++)
                _ = bContext.Upsert(new TestObjectKey { key = key }, new TestObjectValue { value = key });
        }

        // Each key in the range must be found with its own value, or, with expectFound false, not found.
        private static void VerifyKeys(TsavoriteKV<ClassStoreFunctions, ClassAllocator> store, int firstKey, int count, bool expectFound, string where)
        {
            using var session = store.NewSession<TestObjectKey, TestObjectInput, TestObjectOutput, Empty, TestObjectFunctions>(new TestObjectFunctions());
            var bContext = session.BasicContext;
            for (var key = firstKey; key < firstKey + count; key++)
            {
                TestObjectInput input = default;
                TestObjectOutput output = new();
                var status = bContext.Read(new TestObjectKey { key = key }, ref input, ref output);
                if (status.IsPending)
                {
                    Assert.That(bContext.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }

                if (expectFound)
                {
                    ClassicAssert.IsTrue(status.Found, $"key {key} not found ({where})");
                    ClassicAssert.AreEqual(key, output.value.value, $"key {key} wrong value ({where})");
                }
                else
                    ClassicAssert.IsFalse(status.Found, $"key {key} found ({where})");
            }
        }

        private static void Prepare(out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "failedrecovery.log"));
            objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "failedrecovery.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 22,
                LogDevice = log,
                ObjectLogDevice = objlog,
                SegmentSize = 1L << 20,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
                CheckpointDir = Path.Combine(MethodTestDir, "check-points")
            }, StoreFunctions.Create(new TestObjectKey.Comparer(), () => new TestObjectValue.Serializer())
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
        }

        private static void Destroy(IDevice log, IDevice objlog, TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            store.Dispose();
            log.Dispose();
            objlog.Dispose();
        }
    }
}