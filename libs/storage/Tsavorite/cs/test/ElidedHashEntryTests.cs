// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<ElidedHashEntryTests.SameBucketComparer, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<ElidedHashEntryTests.SameBucketComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// An operation looks up its tag before it locks the bucket. These tests delete that tag's only record, which elides its hash entry, between the
    /// two steps, and optionally let a key with another tag take the freed slot.
    /// </summary>
    [TestFixture]
    public class ElidedHashEntryTests : TestBase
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
                => key.KeyBytes.AsSliceRef<long>() << HashBucketEntry.kHashTagShift;
        }

        /// <summary>Set by the test on the thread whose next bucket lock must wait.</summary>
        sealed class Pause
        {
            internal readonly ManualResetEventSlim reached = new();
            internal readonly ManualResetEventSlim resume = new();
        }

        [ThreadStatic]
        static Pause pauseBeforeLock;

        /// <summary>The normal ephemeral locking, except that it can pause before taking the lock.</summary>
        struct PausingSessionLocker : ISessionLocker<LongStoreFunctions, LongAllocator>
        {
            BasicSessionLocker<LongStoreFunctions, LongAllocator> locker;

            public readonly bool IsTransactionalLocking => false;

            static void PauseIfRequested()
            {
                var pause = pauseBeforeLock;
                if (pause is null)
                    return;
                pauseBeforeLock = null;
                pause.reached.Set();
                _ = pause.resume.Wait(TimeSpan.FromSeconds(30));
            }

            public bool TryLockEphemeralExclusive(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
            {
                PauseIfRequested();
                return locker.TryLockEphemeralExclusive(store, ref stackCtx);
            }

            public bool TryLockEphemeralShared(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
            {
                PauseIfRequested();
                return locker.TryLockEphemeralShared(store, ref stackCtx);
            }

            public void UnlockEphemeralExclusive(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
                => locker.UnlockEphemeralExclusive(store, ref stackCtx);

            public void UnlockEphemeralShared(TsavoriteKV<LongStoreFunctions, LongAllocator> store, ref OperationStackContext<LongStoreFunctions, LongAllocator> stackCtx)
                => locker.UnlockEphemeralShared(store, ref stackCtx);
        }

        sealed class AddFunctions : SimpleLongSimpleFunctions
        {
            public AddFunctions() : base((input, oldValue) => input + oldValue) { }
        }

        public enum Operation { RMW, Upsert, Delete, Read }

        /// <summary>What happens to the paused key's hash slot before the operation resumes.</summary>
        public enum Slot
        {
            /// <summary>Control: the entry stays.</summary>
            Kept,
            /// <summary>The entry is elided and the slot stays empty.</summary>
            Freed,
            /// <summary>The entry is elided and a key with another tag takes the slot.</summary>
            Reused,
            /// <summary>As Reused, and then the paused key is added again, in another slot.</summary>
            ReusedAndKeyReadded
        }

        TsavoriteKV<LongStoreFunctions, LongAllocator> store;
        IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "elided.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                PageSize = 1L << 12,
                LogMemorySize = 1L << 16
            }, StoreFunctions.Create(new SameBucketComparer(), SpanByteRecordTriggers.Instance)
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
            OnTearDown();
        }

        static Status Run<TTsavoriteContext>(TTsavoriteContext context, Operation operation, long key, long value, out long output)
            where TTsavoriteContext : ITsavoriteContext<TestSpanByteKey, long, long, Empty, AddFunctions, LongStoreFunctions, LongAllocator>
        {
            output = 0;
            var spanByteKey = TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key));
            return operation switch
            {
                Operation.RMW => context.RMW(spanByteKey, ref value, ref output),
                Operation.Upsert => context.Upsert(spanByteKey, SpanByte.FromPinnedVariable(ref value)),
                Operation.Delete => context.Delete(spanByteKey),
                _ => context.Read(spanByteKey, ref output)
            };
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category(SmokeTestCategory)]
        public void OperationFindsItsTagAgainWhenHashEntryIsElidedBeforeLock([Values] Operation operation, [Values] Slot slot)
        {
            const long pausedKey = 1, otherKey = 2;
            const long initialValue = 10, readdedValue = 20, otherValue = 30, operationValue = 5;

            using var pausingSession = store.NewSession<TestSpanByteKey, long, long, Empty, AddFunctions>(new AddFunctions());
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, AddFunctions>(new AddFunctions());
            var context = session.BasicContext;

            Assert.That(Run(context, Operation.Upsert, pausedKey, initialValue, out _).IsCompletedSuccessfully);

            var pause = new Pause();
            var pausedOperation = Task.Factory.StartNew(() =>
            {
                var pausingContext = new BasicContext<TestSpanByteKey, long, long, Empty, AddFunctions, LongStoreFunctions, LongAllocator, PausingSessionLocker>(pausingSession);
                pauseBeforeLock = pause;
                var status = Run(pausingContext, operation, pausedKey, operationValue, out var output);
                return (status, output);
            }, TaskCreationOptions.LongRunning);

            try
            {
                Assert.That(pause.reached.Wait(TimeSpan.FromSeconds(30)), "The operation did not reach its bucket lock");

                if (slot != Slot.Kept)
                    Assert.That(Run(context, Operation.Delete, pausedKey, 0, out _).IsCompletedSuccessfully);
                if (slot is Slot.Reused or Slot.ReusedAndKeyReadded)
                    Assert.That(Run(context, Operation.Upsert, otherKey, otherValue, out _).IsCompletedSuccessfully);
                if (slot == Slot.ReusedAndKeyReadded)
                    Assert.That(Run(context, Operation.Upsert, pausedKey, readdedValue, out _).IsCompletedSuccessfully);
            }
            finally
            {
                pause.resume.Set();
            }

            Assert.That(pausedOperation.Wait(TimeSpan.FromSeconds(30)), "The operation did not finish");
            var (status, output) = pausedOperation.Result;

            // The paused operation takes effect after everything that ran while it was paused.
            long? valueBefore = slot switch
            {
                Slot.Kept => initialValue,
                Slot.ReusedAndKeyReadded => readdedValue,
                _ => null
            };
            long? valueAfter = operation switch
            {
                Operation.RMW => (valueBefore ?? 0) + operationValue,
                Operation.Upsert => operationValue,
                Operation.Delete => null,
                _ => valueBefore
            };

            if (operation == Operation.Read)
            {
                Assert.That(status.Found, Is.EqualTo(valueBefore.HasValue));
                Assert.That(output, Is.EqualTo(valueBefore ?? 0));
            }

            AssertValue(pausedKey, valueAfter);
            AssertValue(otherKey, slot is Slot.Reused or Slot.ReusedAndKeyReadded ? otherValue : null);

            void AssertValue(long key, long? expected)
            {
                var readStatus = Run(context, Operation.Read, key, 0, out var value);
                Assert.That(readStatus.Found, Is.EqualTo(expected.HasValue), $"key {key}: {readStatus}");
                if (expected.HasValue)
                    Assert.That(value, Is.EqualTo(expected.Value), $"key {key}");
            }
        }
    }
}