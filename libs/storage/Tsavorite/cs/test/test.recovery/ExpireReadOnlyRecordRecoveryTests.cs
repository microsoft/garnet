// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// An RMW that expires a key and writes no new value deletes the key. Changing a read-only record in memory does not change its copy on
    /// disk, so deleting such a record must append a tombstone; otherwise the key's live copy on disk is found again after recovery.
    /// </summary>
    [TestFixture]
    public class ExpireReadOnlyRecordRecoveryTests : TestBase
    {
        public enum Expiration
        {
            /// <summary>NeedCopyUpdate expires the record and stops.</summary>
            ExpireAndStop,

            /// <summary>NeedCopyUpdate expires the record and resumes, and NeedInitialUpdate declines to create a new one.</summary>
            ExpireAndDeclineInitialUpdate,
        }

        const long Key = 1, Value = 10;

        IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            RecreateDirectory(MethodTestDir);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "ExpireReadOnlyRecord.log"), deleteOnClose: false);
        }

        [TearDown]
        public void TearDown()
        {
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        TsavoriteKV<LongStoreFunctions, LongAllocator> CreateStore() => new(new()
        {
            IndexSize = 1L << 13,
            LogDevice = log,
            PageSize = MinKvLogPageSize,
            LogMemorySize = 1L << 20,
            CheckpointDir = MethodTestDir,
        }, StoreFunctions.Create(LongKeyComparer.Instance, SpanByteRecordTriggers.Instance)
            , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
        );

        static async Task TakeCheckpointAsync(TsavoriteKV<LongStoreFunctions, LongAllocator> store, bool full)
        {
            while (!(full ? store.TryInitiateFullCheckpoint(out _, CheckpointType.FoldOver) : store.TryInitiateHybridLogCheckpoint(out _, CheckpointType.FoldOver)))
                await Task.Yield();
            await store.CompleteCheckpointAsync();
        }

        /// <summary>
        /// The key's only record is read-only and on disk, and the index checkpoint that a later hybrid-log checkpoint pairs with points to it.
        /// Expiring the key must leave it deleted after recovering that hybrid-log checkpoint.
        /// </summary>
        [Test]
        [Category("TsavoriteKV")]
        [Category("CheckpointRestore")]
        public async Task ExpiredReadOnlyKeyStaysDeletedAfterRecovery([Values] Expiration expiration)
        {
            using (var store = CreateStore())
            {
                using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
                Assert.That(session.BasicContext.Upsert(TestSpanByteKey.FromArray(BitConverter.GetBytes(Key)), BitConverter.GetBytes(Value)).IsCompletedSuccessfully, Is.True);

                // A fold-over checkpoint writes the record to disk and makes it read-only.
                await TakeCheckpointAsync(store, full: true);
                Assert.That(store.Log.ReadOnlyAddress, Is.EqualTo(store.Log.TailAddress));

                using (var expiringSession = store.NewSession<TestSpanByteKey, long, long, Empty, ExpiringFunctions>(new ExpiringFunctions(expiration)))
                {
                    var input = 0L;
                    var status = expiringSession.BasicContext.RMW(TestSpanByteKey.FromArray(BitConverter.GetBytes(Key)), ref input);
                    Assert.That(status.IsExpired, Is.True, status.ToString());
                }
                Assert.That(Read(store, Key).found, Is.False, "the expired key was found before recovery");

                await TakeCheckpointAsync(store, full: false);
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync();
                Assert.That(Read(store, Key).found, Is.False, "the expired key was resurrected by recovery");
            }
        }

        static (bool found, long value) Read(TsavoriteKV<LongStoreFunctions, LongAllocator> store, long key)
        {
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());
            var context = session.BasicContext;
            long output = default;
            var status = context.Read(TestSpanByteKey.FromArray(BitConverter.GetBytes(key)), ref output);
            if (status.IsPending)
            {
                Assert.That(context.CompletePendingWithOutputs(out var completedOutputs, wait: true), Is.True);
                (status, output) = GetSinglePendingResult(completedOutputs);
            }
            return (status.Found, output);
        }

        /// <summary>Expires every existing record and creates no new one.</summary>
        sealed class ExpiringFunctions(Expiration expiration) : SimpleLongSimpleFunctions
        {
            public override bool NeedCopyUpdate<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref long input, ref long output, ref RMWInfo rmwInfo)
            {
                rmwInfo.Action = expiration == Expiration.ExpireAndStop ? RMWAction.ExpireAndStop : RMWAction.ExpireAndResume;
                return false;
            }

            public override bool NeedInitialUpdate<TKey>(TKey key, ref long input, ref long output, ref RMWInfo rmwInfo) => false;
        }
    }
}