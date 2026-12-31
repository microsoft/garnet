// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using Tsavorite.test.LockTable;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.ModifiedBit
{
    using IntAllocator = SpanByteAllocator<StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>>;
    using IntStoreFunctions = StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>;
    using LongModuloAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>>;
    using LongModuloStoreFunctions = StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>;

    [TestFixture]
    class ModifiedBitTests : TestBase
    {
        const int NumRecords = 1000;
        const int ValueMult = 1_000_000;

        IntKeyComparer comparer;

        private TsavoriteKV<IntStoreFunctions, IntAllocator> store;
        private ClientSession<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions, IntStoreFunctions, IntAllocator> session;
        private BasicContext<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions, IntStoreFunctions, IntAllocator, BasicSessionLocker<IntStoreFunctions, IntAllocator>> bContext;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "test.log"), deleteOnClose: false);
            comparer = IntKeyComparer.Instance;
            store = new(new()
            {
                IndexSize = 1L << 26,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 22
            }, StoreFunctions.Create(comparer, SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
            session = store.NewSession<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions>(new SimpleIntSimpleFunctions());
            bContext = session.BasicContext;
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
            for (int key = 0; key < NumRecords; key++)
            {
                var value = key * ValueMult;
                ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value)).IsPending);
            }
        }

        void AssertLockandModified(TransactionalUnsafeContext<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions, IntStoreFunctions, IntAllocator> luContext, int key, bool xlock, bool slock, bool modified = false)
        {
            OverflowBucketLockTableTests.AssertLockCounts(store, SpanByte.FromPinnedVariable(ref key), xlock, slock);
            var isM = luContext.IsModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.AreEqual(modified, isM, "modified mismatch");
        }

        void AssertLockandModified(TransactionalContext<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions, IntStoreFunctions, IntAllocator> luContext, int key, bool xlock, bool slock, bool modified = false)
        {
            OverflowBucketLockTableTests.AssertLockCounts(store, SpanByte.FromPinnedVariable(ref key), xlock, slock);
            var isM = luContext.IsModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.AreEqual(modified, isM, "modified mismatch");
        }

        void AssertLockandModified(ClientSession<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions, IntStoreFunctions, IntAllocator> intSession, int key, bool xlock, bool slock, bool modified = false)
        {
            var luContext = intSession.TransactionalUnsafeContext;
            luContext.BeginUnsafe();

            OverflowBucketLockTableTests.AssertLockCounts(store, SpanByte.FromPinnedVariable(ref key), xlock, slock);
            var isM = luContext.IsModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.AreEqual(modified, isM, "Modified mismatch");

            luContext.EndUnsafe();
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void LockAndNotModify()
        {
            Populate();
            Random r = new(100);
            int key = r.Next(NumRecords);
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));

            var lContext = session.TransactionalContext;
            lContext.BeginTransaction();
            AssertLockandModified(lContext, key, xlock: false, slock: false, modified: false);

            var keyVec = new[] { new FixedLengthTransactionalKeyStruct(SpanByte.FromPinnedVariable(ref key), LockType.Exclusive, lContext) };

            lContext.Lock(keyVec);
            AssertLockandModified(lContext, key, xlock: true, slock: false, modified: false);

            lContext.Unlock(keyVec);
            AssertLockandModified(lContext, key, xlock: false, slock: false, modified: false);

            keyVec[0].LockType = LockType.Shared;

            lContext.Lock(keyVec);
            AssertLockandModified(lContext, key, xlock: false, slock: true, modified: false);

            lContext.Unlock(keyVec);
            AssertLockandModified(lContext, key, xlock: false, slock: false, modified: false);
            lContext.EndTransaction();
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ResetModifyForNonExistingKey()
        {
            Populate();
            int key = NumRecords + 100;
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            AssertLockandModified(session, key, xlock: false, slock: false, modified: false);
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ModifyClientSession([Values(true, false)] bool flushToDisk, [Values] UpdateOp updateOp)
        {
            Populate();

            int key = NumRecords - 500;
            int value = 14;
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            AssertLockandModified(session, key, xlock: false, slock: false, modified: false);

            if (flushToDisk)
                store.Log.FlushAndEvict(wait: true);

            Status status = default;
            switch (updateOp)
            {
                case UpdateOp.Upsert:
                    status = bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
                    break;
                case UpdateOp.RMW:
                    status = bContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
                    break;
                case UpdateOp.Delete:
                    status = bContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                    break;
                default:
                    break;
            }
            if (flushToDisk)
            {
                switch (updateOp)
                {
                    case UpdateOp.RMW:
                        ClassicAssert.IsTrue(status.IsPending, status.ToString());
                        _ = bContext.CompletePending(wait: true);
                        break;
                    default:
                        ClassicAssert.IsTrue(status.NotFound);
                        break;
                }
                (status, _) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                ClassicAssert.IsTrue(status.Found || updateOp == UpdateOp.Delete);
            }

            if (updateOp == UpdateOp.Delete)
                AssertLockandModified(session, key, xlock: false, slock: false, modified: false);
            else
                AssertLockandModified(session, key, xlock: false, slock: false, modified: true);
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ModifyLUC([Values(true, false)] bool flushToDisk, [Values] UpdateOp updateOp)
        {
            Populate();

            int key = NumRecords - 500;
            int value = 14;
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            var luContext = session.TransactionalUnsafeContext;
            luContext.BeginUnsafe();
            luContext.BeginTransaction();
            AssertLockandModified(luContext, key, xlock: false, slock: false, modified: false);
            luContext.EndTransaction();
            luContext.EndUnsafe();

            if (flushToDisk)
                store.Log.FlushAndEvict(wait: true);

            Status status = default;

            luContext.BeginUnsafe();
            luContext.BeginTransaction();

            var keyVec = new[] { new FixedLengthTransactionalKeyStruct(SpanByte.FromPinnedVariable(ref key), LockType.Exclusive, luContext) };

            luContext.Lock(keyVec);

            switch (updateOp)
            {
                case UpdateOp.Upsert:
                    status = luContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
                    break;
                case UpdateOp.RMW:
                    status = luContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
                    break;
                case UpdateOp.Delete:
                    status = luContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                    break;
                default:
                    break;
            }

            if (flushToDisk)
            {
                switch (updateOp)
                {
                    case UpdateOp.RMW:
                        ClassicAssert.IsTrue(status.IsPending, status.ToString());
                        _ = luContext.CompletePending(wait: true);
                        break;
                    default:
                        ClassicAssert.IsTrue(status.NotFound);
                        break;
                }
            }

            luContext.Unlock(keyVec);

            if (flushToDisk)
            {
                keyVec[0].LockType = LockType.Shared;
                luContext.Lock(keyVec);
                (status, _) = luContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                ClassicAssert.AreEqual(updateOp != UpdateOp.Delete, status.Found, status.ToString());
                luContext.Unlock(keyVec);
            }

            AssertLockandModified(luContext, key, xlock: false, slock: false, modified: updateOp != UpdateOp.Delete);

            luContext.EndTransaction();
            luContext.EndUnsafe();
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ModifyUC([Values(true, false)] bool flushToDisk, [Values] UpdateOp updateOp)
        {
            Populate();

            int key = NumRecords - 500;
            int value = 14;
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            AssertLockandModified(session, key, xlock: false, slock: false, modified: false);

            if (flushToDisk)
                store.Log.FlushAndEvict(wait: true);

            Status status = default;
            var unsafeContext = session.UnsafeContext;

            unsafeContext.BeginUnsafe();
            switch (updateOp)
            {
                case UpdateOp.Upsert:
                    status = unsafeContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
                    break;
                case UpdateOp.RMW:
                    status = unsafeContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
                    break;
                case UpdateOp.Delete:
                    status = unsafeContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                    break;
                default:
                    break;
            }
            if (flushToDisk)
            {
                switch (updateOp)
                {
                    case UpdateOp.RMW:
                        ClassicAssert.IsTrue(status.IsPending, status.ToString());
                        _ = unsafeContext.CompletePending(wait: true);
                        break;
                    default:
                        ClassicAssert.IsTrue(status.NotFound);
                        break;
                }
                (status, _) = unsafeContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                ClassicAssert.IsTrue(status.Found || updateOp == UpdateOp.Delete);
            }
            unsafeContext.EndUnsafe();

            AssertLockandModified(session, key, xlock: false, slock: false, modified: updateOp != UpdateOp.Delete);
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ModifyLC([Values(true, false)] bool flushToDisk, [Values] UpdateOp updateOp)
        {
            Populate();

            int key = NumRecords - 500;
            int value = 14;
            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            var lContext = session.TransactionalContext;
            lContext.BeginTransaction();
            AssertLockandModified(lContext, key, xlock: false, slock: false, modified: false);

            var keyVec = new[] { new FixedLengthTransactionalKeyStruct(SpanByte.FromPinnedVariable(ref key), LockType.Exclusive, lContext) };

            lContext.Lock(keyVec);

            if (flushToDisk)
                store.Log.FlushAndEvict(wait: true);

            Status status = default;

            switch (updateOp)
            {
                case UpdateOp.Upsert:
                    status = lContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));
                    break;
                case UpdateOp.RMW:
                    status = lContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref value);
                    break;
                case UpdateOp.Delete:
                    status = lContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                    break;
                default:
                    break;
            }

            if (flushToDisk)
            {
                switch (updateOp)
                {
                    case UpdateOp.RMW:
                        ClassicAssert.IsTrue(status.IsPending, status.ToString());
                        _ = lContext.CompletePending(wait: true);
                        break;
                    default:
                        ClassicAssert.IsTrue(status.NotFound);
                        break;
                }
            }

            lContext.Unlock(keyVec);

            if (flushToDisk)
            {
                keyVec[0].LockType = LockType.Shared;
                lContext.Lock(keyVec);
                (status, _) = lContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                ClassicAssert.AreEqual(updateOp != UpdateOp.Delete, status.Found, status.ToString());
                lContext.Unlock(keyVec);
            }

            AssertLockandModified(lContext, key, xlock: false, slock: false, modified: updateOp != UpdateOp.Delete);
            lContext.EndTransaction();
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void CopyToTailAndVerifyResetTest()
        {
            Populate();
            store.Log.FlushAndEvict(wait: true);

            var luContext = session.TransactionalUnsafeContext;

            int input = 0, output = 0, key = 200;
            ReadOptions readOptions = new() { CopyOptions = new(ReadCopyFrom.AllImmutable, ReadCopyTo.MainLog) };

            luContext.BeginUnsafe();
            luContext.BeginTransaction();
            AssertLockandModified(luContext, key, xlock: false, slock: false, modified: true);

            var keyVec = new[] { new FixedLengthTransactionalKeyStruct(SpanByte.FromPinnedVariable(ref key), LockType.Shared, luContext) };

            luContext.Lock(keyVec);
            AssertLockandModified(luContext, key, xlock: false, slock: true, modified: true);

            // Check Read Copy to Tail resets the modified
            var status = luContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input, ref output, ref readOptions, out _);
            ClassicAssert.IsTrue(status.IsPending, status.ToString());
            _ = luContext.CompletePending(wait: true);

            luContext.Unlock(keyVec);
            AssertLockandModified(luContext, key, xlock: false, slock: false, modified: false);

            // Check Read Copy to Tail resets the modified on locked key
            key += 10;
            keyVec[0] = new(SpanByte.FromPinnedVariable(ref key), LockType.Exclusive, luContext);
            luContext.Lock(keyVec);
            status = luContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input, ref output, ref readOptions, out _);
            ClassicAssert.IsTrue(status.IsPending, status.ToString());
            _ = luContext.CompletePending(wait: true);
            AssertLockandModified(luContext, key, xlock: true, slock: false, modified: false);
            luContext.Unlock(keyVec);
            AssertLockandModified(luContext, key, xlock: false, slock: false, modified: false);

            luContext.EndTransaction();
            luContext.EndUnsafe();
        }
    }

    [TestFixture]
    class ModifiedBitReadCacheTests : TestBase
    {
        // Keys k and k + HashModulo share a hash chain.
        const long HashModulo = 100;
        const long NumRecords = 2000;

        private TsavoriteKV<LongModuloStoreFunctions, LongModuloAllocator> store;
        private ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongModuloStoreFunctions, LongModuloAllocator> session;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Combine(MethodTestDir, "test.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 15,
                ReadCacheEnabled = true,
                ReadCachePageSize = 1L << 12,
                ReadCacheMemorySize = 1L << 15
            }, StoreFunctions.Create(new LongKeyComparerModulo(HashModulo), SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );
            session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions());

            var bContext = session.BasicContext;
            for (long key = 0; key < NumRecords; key++)
            {
                var value = key;
                ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value)).IsPending);
            }
            store.Log.FlushAndEvict(wait: true);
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

        /// <summary>Reads a key from disk, which puts its read-cache copy at the head of its hash chain.</summary>
        void ReadIntoReadCache(long key)
        {
            var bContext = session.BasicContext;
            var (status, _) = bContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.IsTrue(status.IsPending, status.ToString());
            _ = bContext.CompletePending(wait: true);
            ClassicAssert.IsTrue(store.FindHashBucketEntryForKey(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), out var entry));
            ClassicAssert.IsTrue(entry.IsReadCache, "Expected a read-cache record at the head of the key's hash chain");
        }

        bool IsModified(long key)
        {
            var luContext = session.TransactionalUnsafeContext;
            luContext.BeginUnsafe();
            try
            {
                return luContext.IsModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            }
            finally
            {
                luContext.EndUnsafe();
            }
        }

        /// <summary>The Modified bit of the key's latest main-log record in memory, read by a scan rather than by the modified-bit operation.</summary>
        bool InMemoryRecordIsModified(long key)
        {
            bool? modified = null;
            using (var iter = store.Log.Scan(store.Log.HeadAddress, store.Log.TailAddress))
            {
                while (iter.GetNext())
                {
                    if (iter.Key.AsRef<long>() == key)
                        modified = iter.Info.Modified;
                }
            }
            ClassicAssert.IsTrue(modified.HasValue, $"Key {key} has no main-log record in memory");
            return modified.Value;
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(ReadCacheTestCategory)]
        public void ResetModifiedBehindReadCacheRecord()
        {
            // Update the key, so that its record is in memory with its Modified bit set, then put another key of its chain in the read cache.
            long key = 42, value = 4242;
            var bContext = session.BasicContext;
            ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value)).IsPending);
            ReadIntoReadCache(key + HashModulo);
            ClassicAssert.IsTrue(InMemoryRecordIsModified(key), "Expected the updated record to be modified");
            ClassicAssert.IsTrue(IsModified(key), "IsModified of the updated record");

            bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.IsFalse(InMemoryRecordIsModified(key), "ResetModified did not clear the Modified bit of the key's in-memory record");
            ClassicAssert.IsFalse(IsModified(key), "IsModified after ResetModified");
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(ReadCacheTestCategory)]
        public void IsModifiedWhenReadCacheCopyHeadsTheChain()
        {
            // The key's only main-log record is on disk, which the modified-bit operations report as modified.
            long key = 42;
            ReadIntoReadCache(key);
            ClassicAssert.IsTrue(IsModified(key), "IsModified of a key whose main-log record is on disk");

            session.BasicContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            ClassicAssert.IsTrue(IsModified(key), "IsModified after ResetModified of a key whose main-log record is on disk");
        }
    }
}