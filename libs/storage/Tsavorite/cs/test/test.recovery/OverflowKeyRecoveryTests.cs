// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery.objects
{
    using ClassAllocator = ObjectAllocator<StoreFunctions<OverflowKeyRecoveryTests.KeyComparer, DefaultRecordTriggers>>;
    using ClassStoreFunctions = StoreFunctions<OverflowKeyRecoveryTests.KeyComparer, DefaultRecordTriggers>;

    /// <summary>
    /// An overflow key is a key longer than the store's <c>MaxInlineKeySize</c> (1,022 bytes by default); the record holds an object ID in place of
    /// the key, and the key bytes are in the object log. Recovery rebuilds the hash index from the hybrid log before any object is loaded, so such a
    /// key cannot be read from its record while the index is rebuilt. It must still recover, with its value.
    /// </summary>
    [TestFixture]
    public class OverflowKeyRecoveryTests : TestBase
    {
        [SetUp]
        public void Setup() => RecreateDirectory(MethodTestDir);

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        public readonly struct OverflowKey : IKey
        {
            static readonly byte[] Namespace = [1, 2, 3, 4, 5, 6, 7, 8];

            readonly byte[] bytes;
            readonly bool hasNamespace;

            public OverflowKey(int key, int length, bool hasNamespace)
            {
                bytes = new byte[length];
                _ = BitConverter.TryWriteBytes(bytes, key);
                this.hasNamespace = hasNamespace;
            }

            public bool IsPinned => false;
            public bool IsEmpty => false;
            public ReadOnlySpan<byte> KeyBytes => bytes;
            public bool HasNamespace => hasNamespace;
            public ReadOnlySpan<byte> NamespaceBytes => hasNamespace ? Namespace : [];
        }

        // The record must be sized for the key's namespace.
        sealed class OverflowKeyFunctions : TestObjectFunctions
        {
            public override RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, IHeapObject value, ref TestObjectInput input)
                => new() { KeySize = key.KeyBytes.Length, ValueSize = ObjectIdMap.ObjectIdSize, ValueIsObject = true, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key) };
        }

        // Hashes every key byte and the namespace, as Garnet's vector element keys do, so the hash cannot be taken from the first few bytes only
        // and a recovered key must be hashed with its namespace to be found again.
        public struct KeyComparer : IKeyComparer
        {
            public readonly long GetHashCode64<TKey>(TKey key)
                where TKey : IKey, allows ref struct
                => key.HasNamespace ? Utility.HashBytes(key.KeyBytes) ^ Utility.HashBytes(key.NamespaceBytes) : Utility.HashBytes(key.KeyBytes);

            public readonly bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => k1.KeyBytes.SequenceEqual(k2.KeyBytes) && k1.HasNamespace == k2.HasNamespace
                    && (!k1.HasNamespace || k1.NamespaceBytes.SequenceEqual(k2.NamespaceBytes));
        }

        // 1,022 bytes stays inline and 1,023 is the shortest key stored in the object log; the others are controls on each side of it.
        // 3,000 records span many pages, so some are flushed to the main log before the checkpoint and the rest are in the snapshot.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverCheckpointWithOverflowKeys(
            [Values(16, 1022, 1023, 2048)] int keyLength,
            [Values(CheckpointType.Snapshot, CheckpointType.FoldOver)] CheckpointType checkpointType,
            [Values(20, 3000)] int numRecords,
            [Values] bool withNamespace)
        {
            Prepare(out var log, out var objlog, out var store);
            try
            {
                using (var session = store.NewSession<OverflowKey, TestObjectInput, TestObjectOutput, Empty, OverflowKeyFunctions>(new OverflowKeyFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < numRecords; i++)
                        _ = bContext.Upsert(new OverflowKey(i, keyLength, withNamespace), new TestObjectValue { value = i });
                }

                _ = store.TryInitiateHybridLogCheckpoint(out var token, checkpointType);
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                Destroy(log, objlog, store);

                Prepare(out log, out objlog, out store);
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                using var session2 = store.NewSession<OverflowKey, TestObjectInput, TestObjectOutput, Empty, OverflowKeyFunctions>(new OverflowKeyFunctions());
                var bContext2 = session2.BasicContext;
                for (var i = 0; i < numRecords; i++)
                {
                    TestObjectInput input = default;
                    TestObjectOutput output = new();
                    var status = bContext2.Read(new OverflowKey(i, keyLength, withNamespace), ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(bContext2.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    ClassicAssert.IsTrue(status.Found, $"key {i} not found (key length {keyLength}, namespace {withNamespace})");
                    ClassicAssert.AreEqual(i, output.value.value, $"key {i} wrong value");
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        // Flushing part-way through a page puts the snapshot's start in the middle of that page, which then holds records of the main log (below it)
        // and records of the snapshot (above it). Each record's key must be read from the object log its record was written to. With 4,000 records
        // before the flush, the main records' object-log positions lie beyond the end of the much shorter snapshot object log.
        [Test]
        [Category("TsavoriteKV"), Category("CheckpointRestore")]
        public async Task RecoverSnapshotCheckpointWithOverflowKeysOnTheBoundaryPage([Values(1023, 2048)] int keyLength, [Values(3, 40, 211, 4000)] int recordsBeforeFlush)
        {
            const int recordsAfterFlush = 300;
            const bool withNamespace = false;
            Prepare(out var log, out var objlog, out var store);
            try
            {
                using (var session = store.NewSession<OverflowKey, TestObjectInput, TestObjectOutput, Empty, OverflowKeyFunctions>(new OverflowKeyFunctions()))
                {
                    var bContext = session.BasicContext;
                    for (var i = 0; i < recordsBeforeFlush; i++)
                        _ = bContext.Upsert(new OverflowKey(i, keyLength, withNamespace), new TestObjectValue { value = i });

                    store.Log.Flush(wait: true);

                    for (var i = recordsBeforeFlush; i < recordsBeforeFlush + recordsAfterFlush; i++)
                        _ = bContext.Upsert(new OverflowKey(i, keyLength, withNamespace), new TestObjectValue { value = i });
                }

                _ = store.TryInitiateHybridLogCheckpoint(out var token, CheckpointType.Snapshot);
                await store.CompleteCheckpointAsync().AsTask().ConfigureAwait(false);
                Destroy(log, objlog, store);

                Prepare(out log, out objlog, out store);
                _ = await store.RecoverAsync(default, token).ConfigureAwait(false);

                using var session2 = store.NewSession<OverflowKey, TestObjectInput, TestObjectOutput, Empty, OverflowKeyFunctions>(new OverflowKeyFunctions());
                var bContext2 = session2.BasicContext;
                for (var i = 0; i < recordsBeforeFlush + recordsAfterFlush; i++)
                {
                    TestObjectInput input = default;
                    TestObjectOutput output = new();
                    var status = bContext2.Read(new OverflowKey(i, keyLength, withNamespace), ref input, ref output);
                    if (status.IsPending)
                    {
                        Assert.That(bContext2.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                        (status, output) = GetSinglePendingResult(completedOutputs);
                    }

                    ClassicAssert.IsTrue(status.Found, $"key {i} not found (key length {keyLength}, records before flush {recordsBeforeFlush})");
                    ClassicAssert.AreEqual(i, output.value.value, $"key {i} wrong value");
                }
            }
            finally
            {
                Destroy(log, objlog, store);
            }
        }

        private static void Prepare(out IDevice log, out IDevice objlog, out TsavoriteKV<ClassStoreFunctions, ClassAllocator> store)
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "overflowkey.log"));
            objlog = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "overflowkey.obj.log"));
            store = new(new()
            {
                IndexSize = 1L << 22,
                LogDevice = log,
                ObjectLogDevice = objlog,
                SegmentSize = 1L << 20,
                LogMemorySize = 32L * MinKvLogPageSize,
                PageSize = MinKvLogPageSize,
                CheckpointDir = Path.Combine(MethodTestDir, "check-points")
            }, StoreFunctions.Create(new KeyComparer(), () => new TestObjectValue.Serializer())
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
