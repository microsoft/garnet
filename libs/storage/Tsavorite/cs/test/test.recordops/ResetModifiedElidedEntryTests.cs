// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.ModifiedBit
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<ResetModifiedElidedEntryTests.SameBucketComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<ResetModifiedElidedEntryTests.SameBucketComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// ResetModified looks up the key's tag before it locks the bucket. These tests elide the hash entry between the two steps and leave its slot empty.
    /// </summary>
    [TestFixture]
    public class ResetModifiedElidedEntryTests : TestBase
    {
        /// <summary>Puts every key in bucket 0, with the key itself as the tag.</summary>
        public sealed class SameBucketComparer : IKeyComparer
        {
            public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
                where TFirstKey : IKey, allows ref struct
                where TSecondKey : IKey, allows ref struct
                => k1.KeyBytes.AsSliceRef<long>() == k2.KeyBytes.AsSliceRef<long>();

            public long GetHashCode64<TKey>(TKey key)
                where TKey : IKey, allows ref struct
                => Hash(key.KeyBytes.AsSliceRef<long>());

            internal static long Hash(long key) => key << HashBucketEntry.kHashTagShift;
        }

        sealed class Functions : SimpleLongSimpleFunctions { }

        /// <summary>The normal ephemeral locking, except that it pauses once before taking the shared lock.</summary>
        struct PausingSessionLocker : ISessionLocker<LongStoreFunctions, LongAllocator>
        {
            internal static ManualResetEventSlim reached, resume;

            BasicSessionLocker<LongStoreFunctions, LongAllocator> locker;

            public readonly bool IsTransactionalLocking => false;

            public bool TryLockEphemeralExclusive(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
                => locker.TryLockEphemeralExclusive(store, ref stackCtx);

            public bool TryLockEphemeralShared(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
            {
                if (!reached.IsSet)
                {
                    reached.Set();
                    _ = resume.Wait(TimeSpan.FromSeconds(30));
                }
                return locker.TryLockEphemeralShared(store, ref stackCtx);
            }

            public void UnlockEphemeralExclusive(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
                => locker.UnlockEphemeralExclusive(store, ref stackCtx);

            public void UnlockEphemeralShared(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
                => locker.UnlockEphemeralShared(store, ref stackCtx);
        }

        TsavoriteKV<LongStoreFunctions, LongAllocator> store;
        IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "test.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 16
            }, StoreFunctions.Create(new SameBucketComparer(), SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
            PausingSessionLocker.reached = new();
            PausingSessionLocker.resume = new();
        }

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        /// <summary>The slot of the key's hash entry, or -1 if it has none.</summary>
        int FindSlot(long key)
        {
            HashEntryInfo hei = new(SameBucketComparer.Hash(key));
            return store.FindTag(ref hei) ? hei.slot : -1;
        }

        // An empty slot reads as tag 0, so tag 0 is the one that could be mistaken for a live entry.
        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ResetModifiedFindsItsTagAgainWhenSlotIsEmptied([Values(0, 1)] long key, [Values] bool readd)
        {
            const long fillerKey = 2;

            using var resetSession = store.NewSession<TestSpanByteKey, long, long, Empty, Functions>(new Functions());
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, Functions>(new Functions());
            var context = session.BasicContext;

            Upsert(fillerKey);
            Upsert(key);
            var originalSlot = FindSlot(key);
            Assert.That(FindSlot(fillerKey), Is.LessThan(originalSlot));

            var reset = Task.Factory.StartNew(() =>
            {
                var resetKey = key;
                new BasicContext<TestSpanByteKey, long, long, Empty, Functions, LongStoreFunctions, LongAllocator, PausingSessionLocker>(resetSession)
                    .ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref resetKey)));
            }, TaskCreationOptions.LongRunning);

            try
            {
                Assert.That(PausingSessionLocker.reached.Wait(TimeSpan.FromSeconds(30)), "The reset did not reach its bucket lock");

                // Free both slots. Adding the key again then takes the filler's slot and leaves the original one empty.
                Delete(fillerKey);
                Delete(key);
                Assert.That(FindSlot(key), Is.EqualTo(-1));
                if (readd)
                {
                    Upsert(key);
                    Assert.That(FindSlot(key), Is.Not.EqualTo(-1).And.Not.EqualTo(originalSlot));
                    Assert.That(IsModified(), "A new record must start out modified");
                }
            }
            finally
            {
                PausingSessionLocker.resume.Set();
            }

            Assert.That(reset.Wait(TimeSpan.FromSeconds(30)), "The reset did not finish");
            Assert.That(IsModified(), Is.False);

            void Upsert(long k)
            {
                long value = 1;
                Assert.That(context.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref k)), SpanByte.FromPinnedVariable(ref value)).IsCompletedSuccessfully);
            }

            void Delete(long k) => Assert.That(context.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref k))).IsCompletedSuccessfully);

            bool IsModified()
            {
                var k = key;
                return session.TransactionalContext.IsModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref k)));
            }
        }
    }
}