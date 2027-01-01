// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    /// <summary>Full-key equality with a constant hash, so every key shares one hash chain. Runs an action once, at the next hash or comparison on the same thread.</summary>
    internal sealed class HookedCollidingKeyComparer : IKeyComparer
    {
        [ThreadStatic] internal static Action onNextHash;
        [ThreadStatic] internal static Action onNextEquals;

        static void RunOnce(ref Action hook)
        {
            var action = hook;
            hook = null;
            action?.Invoke();
        }

        public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
        {
            RunOnce(ref onNextEquals);
            return SpanByteComparer.StaticEquals(k1.KeyBytes, k2.KeyBytes);
        }

        public long GetHashCode64<TKey>(TKey key)
            where TKey : IKey, allows ref struct
        {
            RunOnce(ref onNextHash);
            return 42;
        }
    }
}

namespace Tsavorite.test
{
    using CompactionAllocator = SpanByteAllocator<StoreFunctions<HookedCollidingKeyComparer, SpanByteRecordTriggers>>;
    using CompactionStoreFunctions = StoreFunctions<HookedCollidingKeyComparer, SpanByteRecordTriggers>;

    /// <summary>
    /// A Read() that obtained its address from the hash index before compaction copied the record to the tail and shifted BeginAddress must still find the key.
    /// </summary>
    [TestFixture(CompactionType.Lookup, false)]
    [TestFixture(CompactionType.Lookup, true)]
    [TestFixture(CompactionType.Scan, false)]
    [TestFixture(CompactionType.Scan, true)]
    internal class ReadDuringCompactionTests(CompactionType compactionType, bool useReadCache) : TestBase
    {
        const long Key = 1, OtherKey = 2, NewerKey = 3, AbsentKey = 4, CachedKey = 5;
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        sealed class Functions : SessionFunctionsBase<PinnedSpanByte, long, Empty>
        {
            internal int completionCount;
            internal long? completionRecordKey, completionRecordValue;

            public override void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref PinnedSpanByte input, ref long output, Empty ctx, Status status, RecordMetadata recordMetadata)
            {
                completionCount++;
                completionRecordKey = diskLogRecord.IsSet ? MemoryMarshal.Read<long>(diskLogRecord.Key) : null;
                completionRecordValue = diskLogRecord.IsSet ? MemoryMarshal.Read<long>(diskLogRecord.ValueSpan) : null;
            }

            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref PinnedSpanByte input, ref long output, ref ReadInfo readInfo)
            {
                output = MemoryMarshal.Read<long>(srcLogRecord.ValueSpan);
                return true;
            }
        }

        IDevice log;
        TsavoriteKV<CompactionStoreFunctions, CompactionAllocator> store;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "ReadDuringCompactionTests.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = 1L << 13,
                LogDevice = log,
                LogMemorySize = 1L << 17,
                PageSize = 1L << 14,
                ReadCacheEnabled = useReadCache,
                ReadCacheMemorySize = 1L << 17,
                ReadCachePageSize = 1L << 14
            }, StoreFunctions.Create(new HookedCollidingKeyComparer(), SpanByteRecordTriggers.Instance)
                , (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions)
            );

            // Put the keys on disk, in one hash chain: OtherKey, Key, CachedKey. If there is a readcache, the chain starts with a readcache record for CachedKey.
            using var session = NewSession();
            Upsert(session, CachedKey);
            Upsert(session, Key);
            Upsert(session, OtherKey);
            store.Log.FlushAndEvict(wait: true);
            AssertRead(session, CachedKey, found: true);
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

        ClientSession<TestSpanByteKey, PinnedSpanByte, long, Empty, Functions, CompactionStoreFunctions, CompactionAllocator> NewSession()
            => store.NewSession<TestSpanByteKey, PinnedSpanByte, long, Empty, Functions>(new Functions());

        static TestSpanByteKey ToKey(long key) => TestSpanByteKey.FromArray(BitConverter.GetBytes(key));

        static void Upsert(ClientSession<TestSpanByteKey, PinnedSpanByte, long, Empty, Functions, CompactionStoreFunctions, CompactionAllocator> session, long key)
            => _ = session.BasicContext.Upsert(ToKey(key), BitConverter.GetBytes(key * 100));

        void Compact(long untilAddress)
        {
            using var session = NewSession();
            _ = session.Compact(untilAddress, compactionType);
            Assert.That(store.Log.BeginAddress, Is.EqualTo(untilAddress), "Compaction should have shifted BeginAddress");
        }

        /// <summary>Read the key, running <paramref name="beforeRead"/> on the same thread before the read, and <paramref name="whilePending"/> while its IO is pending. Fails, rather than hangs, if the operation does not complete.</summary>
        static void AssertRead(ClientSession<TestSpanByteKey, PinnedSpanByte, long, Empty, Functions, CompactionStoreFunctions, CompactionAllocator> session,
                long key, bool found, Action whilePending = null, Action beforeRead = null)
        {
            var functions = session.functions;
            functions.completionCount = 0;
            var task = Task.Run(() =>
            {
                long output = 0;
                beforeRead?.Invoke();
                var status = session.BasicContext.Read(ToKey(key), ref output);
                if (whilePending is not null)
                {
                    Assert.That(status.IsPending, Is.True, "The read should have gone pending");
                    whilePending();
                }
                if (status.IsPending)
                {
                    _ = session.BasicContext.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                    (status, output) = GetSinglePendingResult(completedOutputs);
                }
                return (status, output, pending: functions.completionCount > 0);
            });

            Assert.That(task.Wait(Timeout), Is.True, "The read did not complete");
            Assert.That(task.Result.status.Found, Is.EqualTo(found), $"key {key}");
            if (found)
                Assert.That(task.Result.output, Is.EqualTo(key * 100));
            if (task.Result.pending)
            {
                Assert.That(functions.completionCount, Is.EqualTo(1), "ReadCompletionCallback count");
                if (found)
                {
                    Assert.That(functions.completionRecordKey, Is.EqualTo(key), "Key of the record passed to ReadCompletionCallback");
                    Assert.That(functions.completionRecordValue, Is.EqualTo(key * 100), "Value of the record passed to ReadCompletionCallback");
                }
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void CompactWhileReadIsPending([Values(Key, OtherKey, AbsentKey)] long key)
        {
            using var session = NewSession();
            AssertRead(session, key, found: key != AbsentKey, whilePending: () => Compact(store.Log.TailAddress));
            AssertRead(session, key, found: key != AbsentKey);
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void CompactAndEvictWhileReadIsPending([Values(Key, OtherKey)] long key)
        {
            // The compacted copy is on disk again when the first IO completes, so the reissued read needs a second IO.
            using var session = NewSession();
            AssertRead(session, key, found: true, whilePending: () =>
            {
                Compact(store.Log.TailAddress);
                store.Log.FlushAndEvict(wait: true);
            });
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void DeleteAndCompactWhileReadIsPending()
        {
            using var session = NewSession();
            AssertRead(session, Key, found: false, whilePending: () =>
            {
                using var deleteSession = NewSession();
                var untilAddress = store.Log.TailAddress;
                _ = deleteSession.BasicContext.Delete(ToKey(Key));
                Compact(untilAddress);
            });
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void TruncateWhileReadIsPending()
        {
            // Nothing is copied to the tail, so the key is gone.
            using var session = NewSession();
            AssertRead(session, Key, found: false, whilePending: () => store.Log.ShiftBeginAddress(store.Log.TailAddress));
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void ReadAbsentKeyWithoutCompaction()
        {
            // The search goes pending because of the colliding keys, and ends at the start of the hash chain.
            using var session = NewSession();
            AssertRead(session, AbsentKey, found: false);
        }

        [Test]
        [Category(TsavoriteKVTestCategory), Category("Compaction"), Category(SmokeTestCategory)]
        public void CompactWhileReadIsTracingTheHashChain([Values(Key, AbsentKey)] long key)
        {
            if (compactionType == CompactionType.Scan)
                Assert.Ignore("Scan compaction issues more disk reads after its first record, and these wait for the epoch that the read holds");

            // Add an in-memory record to the chain, so the read compares keys after it reads the hash entry and before it checks BeginAddress.
            using var session = NewSession();
            var untilAddress = store.Log.TailAddress;
            Upsert(session, NewerKey);

            // Start the compaction, and pause it when it has loaded the page to compact and is about to copy the first record.
            using var pageLoaded = new ManualResetEventSlim();
            using var resume = new ManualResetEventSlim();
            var compaction = Task.Run(() =>
            {
                HookedCollidingKeyComparer.onNextHash = () =>
                {
                    pageLoaded.Set();
                    _ = resume.Wait(Timeout);
                };
                Compact(untilAddress);
            });
            Assert.That(pageLoaded.Wait(Timeout), Is.True, "Compaction did not load the page");

            // Let the compaction finish while the read is tracing the chain.
            var compacted = false;
            AssertRead(session, key, found: key == Key, beforeRead: () => HookedCollidingKeyComparer.onNextEquals = () =>
            {
                resume.Set();
                compacted = compaction.Wait(Timeout);
            });
            Assert.That(compacted, Is.True, "Compaction should have completed during the read");
        }
    }
}