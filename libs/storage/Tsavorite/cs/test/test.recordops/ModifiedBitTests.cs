// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using Tsavorite.test.LockTable;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.ModifiedBit
{
    using IntAllocator = SpanByteAllocator<StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>>;
    using IntStoreFunctions = StoreFunctions<IntKeyComparer, SpanByteRecordTriggers>;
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

        /// <summary>Pauses in the in-place update callbacks, which run before Tsavorite sets the record's modified bit.</summary>
        sealed class PausingInPlaceFunctions : SimpleIntSimpleFunctions
        {
            internal readonly ManualResetEventSlim reached = new();
            internal readonly ManualResetEventSlim resume = new();

            void Pause()
            {
                reached.Set();
                _ = resume.Wait(TimeSpan.FromSeconds(30));
            }

            public override bool InPlaceWriter(ref LogRecord logRecord, ref int input, ReadOnlySpan<byte> srcValue, ref int output, ref UpsertInfo upsertInfo)
            {
                Pause();
                return base.InPlaceWriter(ref logRecord, ref input, srcValue, ref output, ref upsertInfo);
            }

            public override bool InPlaceUpdater(ref LogRecord logRecord, ref int input, ref int output, ref RMWInfo rmwInfo)
            {
                Pause();
                return base.InPlaceUpdater(ref logRecord, ref input, ref output, ref rmwInfo);
            }
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ResetModifiedWaitsForInPlaceUpdate([Values(UpdateOp.Upsert, UpdateOp.RMW)] UpdateOp updateOp)
        {
            Populate();
            const int key = NumRecords - 500;

            var functions = new PausingInPlaceFunctions();
            using var writerSession = store.NewSession<TestSpanByteKey, int, int, Empty, PausingInPlaceFunctions>(functions);

            var writer = Task.Factory.StartNew(() =>
            {
                int writerKey = key, value = 14;
                var writerContext = writerSession.BasicContext;
                var spanByteKey = TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref writerKey));
                _ = updateOp == UpdateOp.Upsert
                    ? writerContext.Upsert(spanByteKey, SpanByte.FromPinnedVariable(ref value))
                    : writerContext.RMW(spanByteKey, ref value);
            }, TaskCreationOptions.LongRunning);

            Task reset;
            try
            {
                ClassicAssert.IsTrue(functions.reached.Wait(TimeSpan.FromSeconds(30)), "The writer did not reach its in-place update");
                reset = Task.Factory.StartNew(() => ResetModified(key), TaskCreationOptions.LongRunning);
                ClassicAssert.IsFalse(reset.Wait(TimeSpan.FromMilliseconds(250)), "The reset did not wait for the in-place update");
            }
            finally
            {
                functions.resume.Set();
            }

            ClassicAssert.IsTrue(Task.WaitAll([writer, reset], TimeSpan.FromSeconds(30)));
            AssertLockandModified(session, key, xlock: false, slock: false, modified: false);
        }

        [Test]
        [Category(ModifiedBitTestCategory), Category(SmokeTestCategory)]
        public void ResetModifiedWhileAnotherSessionHoldsLock([Values(LockType.Shared, LockType.Exclusive)] LockType lockType)
        {
            Populate();
            int key = NumRecords - 500;

            using var lockSession = store.NewSession<TestSpanByteKey, int, int, Empty, SimpleIntSimpleFunctions>(new SimpleIntSimpleFunctions());
            var lContext = lockSession.TransactionalContext;
            lContext.BeginTransaction();
            var keyVec = new[] { new FixedLengthTransactionalKeyStruct(SpanByte.FromPinnedVariable(ref key), lockType, lContext) };
            lContext.Lock(keyVec);

            Task reset;
            try
            {
                reset = Task.Factory.StartNew(() => ResetModified(NumRecords - 500), TaskCreationOptions.LongRunning);

                // A shared lock does not block the reset; an exclusive one does, until it is released.
                if (lockType == LockType.Shared)
                    ClassicAssert.IsTrue(reset.Wait(TimeSpan.FromSeconds(30)));
                else
                    ClassicAssert.IsFalse(reset.Wait(TimeSpan.FromMilliseconds(250)), "The reset did not wait for the exclusive lock");
            }
            finally
            {
                lContext.Unlock(keyVec);
                lContext.EndTransaction();
            }

            ClassicAssert.IsTrue(reset.Wait(TimeSpan.FromSeconds(30)));
            AssertLockandModified(session, key, xlock: false, slock: false, modified: false);
        }

        void ResetModified(int key) => bContext.ResetModified(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));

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
}