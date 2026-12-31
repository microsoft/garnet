// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>;

    /// <summary>
    /// Read-cache eviction racing index checkpoints and index growth.
    /// </summary>
    /// <remarks>Keys hash to themselves (<see cref="LongKeyComparerModulo"/> with no modulus), so a key's low bits choose its bucket and its top
    /// bits its tag. The read cache is a few pages, so reads that promote keys into the read cache continually evict the read cache's oldest page.</remarks>
    [TestFixture]
    internal class ReadCacheEvictionTests : TestBase
    {
        /// <summary>Bound on waits that a regression would turn into hangs, so it fails rather than stalling the test run.</summary>
        private static readonly TimeSpan HangTimeout = TimeSpan.FromMinutes(1);

        private TsavoriteKV<LongStoreFunctions, LongAllocator> store;
        private IDevice log;

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "ReadCacheEviction.log"), deleteOnClose: true);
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

        private void CreateStore(long indexSize, long logMemorySize = 1L << 15) => store = new(new()
        {
            IndexSize = indexSize,
            LogDevice = log,
            LogMemorySize = logMemorySize,
            PageSize = MinKvLogPageSize,
            ReadCacheEnabled = true,
            ReadCacheMemorySize = 1L << 15,
            ReadCachePageSize = MinKvLogPageSize,
            CheckpointDir = MethodTestDir
        }, StoreFunctions.Create(new LongKeyComparerModulo(0), SpanByteRecordTriggers.Instance), (settings, functions) => new(settings, functions));

        private static long ValueOf(long key) => ~key;

        private ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongStoreFunctions, LongAllocator> NewSession(ReadCopyOptions readCopyOptions = default)
            => store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions(), readCopyOptions: readCopyOptions);

        /// <summary>Write <paramref name="keys"/>, then either evict them from the main log's memory, so that reading a key promotes the key into
        /// the read cache, or make them read-only, so that a read that copies from immutable records promotes the key.</summary>
        private void Populate(IEnumerable<long> keys, bool evict = true)
        {
            using var session = NewSession();
            var context = session.BasicContext;
            foreach (var key in keys)
            {
                long k = key, v = ValueOf(key);
                _ = context.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref k)), SpanByte.FromPinnedVariable(ref v));
            }
            _ = context.CompletePending(wait: true);
            if (evict)
                store.Log.FlushAndEvict(wait: true);
            else
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
        }

        private static Status Read(BasicContext<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongStoreFunctions, LongAllocator, BasicSessionLocker<LongStoreFunctions, LongAllocator>> context, long key)
        {
            long output = 0;
            var status = context.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output);
            if (status.IsPending)
            {
                _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            ClassicAssert.IsTrue(status.Found, $"key {key}: {status}");
            ClassicAssert.AreEqual(ValueOf(key), output, $"key {key}");
            return status;
        }

        /// <summary>Read each of <paramref name="keys"/> and check its value. With <paramref name="expectCopiedToReadCache"/>, also check that
        /// each read copied its record into the read cache.</summary>
        private void ReadAll(IEnumerable<long> keys, bool expectCopiedToReadCache = false)
        {
            using var session = NewSession();
            var context = session.BasicContext;
            foreach (var key in keys)
            {
                var status = Read(context, key);
                if (expectCopiedToReadCache)
                    ClassicAssert.IsTrue(status.Record.CopiedToReadCache, $"key {key} was not copied to the read cache: {status}");
            }
        }

        /// <summary>Read random <paramref name="keys"/> until <paramref name="stop"/> is set, checking each value. Every read of a key that is not
        /// in the read cache promotes the key there, so these reads drive read-cache eviction.</summary>
        private void ReadUntilStopped(long[] keys, int seed, ReadCopyOptions readCopyOptions, CancellationToken stop)
        {
            using var session = NewSession(readCopyOptions);
            var context = session.BasicContext;
            var random = new Random(seed);
            var numPending = 0;

            while (!stop.IsCancellationRequested)
            {
                var key = keys[random.Next(keys.Length)];
                long output = 0;
                var status = context.Read(TestSpanByteKey.CopySpan(SpanByte.FromPinnedVariable(ref key)), ref output);
                if (!status.IsPending)
                {
                    ClassicAssert.IsTrue(status.Found, $"key {key}: {status}");
                    ClassicAssert.AreEqual(ValueOf(key), output, $"key {key}");
                }
                else if (++numPending % 16 == 0)
                    CompletePendingReads(context);
            }
            CompletePendingReads(context);
        }

        private static void CompletePendingReads(BasicContext<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, LongStoreFunctions, LongAllocator, BasicSessionLocker<LongStoreFunctions, LongAllocator>> context)
        {
            _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
            using (outputs)
            {
                while (outputs.Next())
                {
                    var key = outputs.Current.Key.KeyBytes.AsRef<long>();
                    ClassicAssert.IsTrue(outputs.Current.Status.Found, $"key {key}: {outputs.Current.Status}");
                    ClassicAssert.AreEqual(ValueOf(key), outputs.Current.Output, $"key {key}");
                }
            }
        }

        private Task[] StartReaders(long[] keys, int count, CancellationToken stop, ReadCopyOptions readCopyOptions = default)
            => [.. Enumerable.Range(0, count).Select(i => Task.Factory.StartNew(() => ReadUntilStopped(keys, i, readCopyOptions, stop), TaskCreationOptions.LongRunning))];

        /// <summary>
        /// Wait for <paramref name="task"/>, failing after <see cref="HangTimeout"/>. After a timeout, threads may still be running in the store,
        /// so the store and its log device are abandoned rather than disposed: disposing them would free memory under those threads. OnTearDown
        /// still resets the abandoned store's epoch, so later tests are unaffected.
        /// </summary>
        private async Task WaitWithinHangTimeout(Task task, string what)
        {
            try
            {
                await task.WaitAsync(HangTimeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                store = null;
                log = null;
                throw new TimeoutException($"{what} did not finish within {HangTimeout}; the store was abandoned rather than disposed");
            }
        }

        private long GetEntryWord(long key)
        {
            HashEntryInfo hei = new(key);
            ClassicAssert.IsTrue(store.FindTag(ref hei), $"key {key} has no hash entry");
            return hei.entry.word;
        }

        /// <summary>
        /// With no operations running, check the read-cache prefix of every entry in the current hash table: each read-cache record that an entry
        /// reaches is in memory, is linked from no other entry, and has a key that hashes to that entry. Eviction finds a record only through the
        /// entry of the record's own key, so a record reachable any other way can outlive its page.
        /// </summary>
        private unsafe void AssertReadCacheChainsAreValid()
        {
            HashSet<long> linked = [];
            store.epoch.Resume();
            try
            {
                var table = store.state[store.resizeInfo.version];
                for (long bucketIndex = 0; bucketIndex < table.size; bucketIndex++)
                {
                    var bucket = table.tableAligned + bucketIndex;
                    while (true)
                    {
                        for (var slot = 0; slot < Constants.kOverflowBucketIndex; slot++)
                        {
                            var entryAddress = store.ExpandIndexEntry(ref bucket->bucket_entries[slot], out var entryWord);
                            var entry = new HashBucketEntry { word = entryWord };
                            if (entry.word == 0 || entry.Tentative)
                                continue;
                            for (var address = entryAddress; IsReadCache(address);)
                            {
                                var where = $"bucket {bucketIndex} tag {entry.Tag} read-cache address {AddressString(address)}";
                                ClassicAssert.GreaterOrEqual(AbsoluteAddress(address), store.readcacheBase.HeadAddress, $"{where} is evicted");
                                ClassicAssert.IsTrue(linked.Add(address), $"{where} is linked from more than one hash entry");

                                var logRecord = store.readcache.CreateLogRecord(address);
                                var hash = store.storeFunctions.GetKeyHashCode64(logRecord);
                                ClassicAssert.AreEqual(bucketIndex, hash & table.size_mask, $"{where} holds a key of another bucket");
                                ClassicAssert.AreEqual(entry.Tag, HashBucketEntry.GetTag(hash), $"{where} holds a key of another tag");

                                address = store.ExpandReadCacheRecordPreviousAddress(address, logRecord.Info.StoredPreviousAddress);
                                ClassicAssert.Greater(address, kTempInvalidAddress, $"{where} has PreviousAddress {address}, which eviction skips");
                            }
                        }

                        var overflowAddress = bucket->bucket_entries[Constants.kOverflowBucketIndex] & kStoredAddressBitMask;
                        if (overflowAddress == 0)
                            break;
                        bucket = (HashBucket*)store.overflowBucketsAllocator.GetPhysicalAddress(overflowAddress);
                    }
                }
            }
            finally
            {
                store.epoch.Suspend();
            }
        }

        /// <summary>
        /// An index checkpoint copies the hash table, then rewrites each read-cache entry in the copy with the main-log address that the entry's
        /// chain reaches. A page close queued before the checkpoint acquired the epoch can, in between, unlink a copied record, stamp the record's
        /// PreviousAddress with <see cref="kTempInvalidAddress"/>, and free the record's page. The rewrite must then take the entry from the live
        /// bucket instead.
        /// </summary>
        [Test]
        [Category(ReadCacheTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public unsafe void CheckpointCopyRestartsFromLiveEntryAfterEviction()
        {
            CreateStore(1L << 12);
            const long key = 42;
            Populate([key]);
            using (var session = NewSession())
                ClassicAssert.IsTrue(Read(session.BasicContext, key).Record.CopiedToReadCache);

            HashEntryInfo hei = new(key);
            ClassicAssert.IsTrue(store.FindTag(ref hei));
            ClassicAssert.IsTrue(hei.IsReadCache);
            var copy = *hei.bucket;

            // The close ends at the tail, inside the record's page, so eviction unlinks and stamps the record without freeing its page.
            store.ReadCache.FlushAndEvict(wait: true);
            hei.SetToCurrent(store);
            ClassicAssert.IsFalse(hei.IsReadCache);

            store.epoch.Resume();
            try
            {
                store.SkipReadCacheBucket(&copy, hei.bucket);
            }
            finally
            {
                store.epoch.Suspend();
            }

            ClassicAssert.AreEqual(hei.entry.word, copy.bucket_entries[hei.slot], "The copy must hold the live entry's main-log address and tag");
        }

        /// <summary>
        /// After waiting for a copied record's close, the live entry cannot reach a closed record unless eviction missed that record. The
        /// checkpoint must then fail, rather than write an address that cannot be resolved.
        /// </summary>
        [Test]
        [Category(ReadCacheTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public unsafe void CheckpointFailsOnLiveEntryLinkingEvictedRecord()
        {
            CreateStore(1L << 12);
            const long key = 42;
            Populate([key]);
            using (var session = NewSession())
                ClassicAssert.IsTrue(Read(session.BasicContext, key).Record.CopiedToReadCache);

            HashEntryInfo hei = new(key);
            ClassicAssert.IsTrue(store.FindTag(ref hei));
            var copy = *hei.bucket;
            var readCacheWord = hei.entry.word;
            store.ReadCache.FlushAndEvict(wait: true);
            hei.SetToCurrent(store);
            var mainLogWord = hei.entry.word;

            // Simulate an eviction that missed the entry by putting the evicted read-cache address back into the live entry.
            hei.bucket->bucket_entries[hei.slot] = readCacheWord;
            Exception thrown = null;
            store.epoch.Resume();
            try
            {
                store.SkipReadCacheBucket(&copy, hei.bucket);
            }
            catch (TsavoriteException ex)
            {
                thrown = ex;
            }
            finally
            {
                store.epoch.Suspend();
                hei.bucket->bucket_entries[hei.slot] = mainLogWord;
            }

            ClassicAssert.IsNotNull(thrown, $"Expected a {nameof(TsavoriteException)}; the copy holds {new HashBucketEntry { word = copy.bucket_entries[hei.slot] }}");
        }

        /// <summary>
        /// Take index checkpoints while readers promote keys into a small read cache, which continually evicts, and check that every checkpoint
        /// recovers each key's main-log head. Reads do not change main-log heads, so the heads recorded before the readers start are exact.
        /// </summary>
        [Test]
        [Category(ReadCacheTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task IndexCheckpointDuringReadCacheEviction()
        {
            const int NumKeys = 4000;
            const int NumCheckpoints = 150;
            CreateStore(1L << 15);

            // Random keys spread over buckets and tags, so many buckets have overflow buckets and both checkpoint paths see read-cache entries.
            var random = new Random(101);
            var keys = new HashSet<long>();
            while (keys.Count < NumKeys)
                _ = keys.Add(random.NextInt64());
            var keyArray = keys.ToArray();
            Populate(keyArray);
            var expectedWords = keyArray.ToDictionary(key => key, GetEntryWord);
            ClassicAssert.Greater(store.overflowBucketsAllocator.GetMaxValidAddress(), 1, "Expected overflow buckets");

            using var htDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "IndexCheckpoint.ht"), deleteOnClose: true);
            using var ofbDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "IndexCheckpoint.ofb"), deleteOnClose: true);
            var initialClosedUntilAddress = store.readcacheBase.ClosedUntilAddress;
            List<string> mismatches = [];

            using var stop = new CancellationTokenSource();
            var readers = StartReaders(keyArray, count: 4, stop.Token);
            try
            {
                for (var checkpoint = 0; checkpoint < NumCheckpoints && mismatches.Count == 0 && !readers.Any(t => t.IsFaulted); checkpoint++)
                {
                    var (htBytes, ofbBytes, numOverflowBuckets) = TakeIndexCheckpoint(htDevice, ofbDevice);
                    await store.IsIndexFuzzyCheckpointCompletedAsync().ConfigureAwait(false);

                    var recovered = new TsavoriteBase(epoch: null, store.state[store.resizeInfo.version].size, overflowThreshold: 0, logger: null);
                    try
                    {
                        recovered.Initialize(store.state[store.resizeInfo.version].size, store.sectorSize);
                        await recovered.RecoverFuzzyIndexAsync(0, htDevice, htBytes, ofbDevice, numOverflowBuckets, ofbBytes, CancellationToken.None).ConfigureAwait(false);
                        foreach (var (key, expectedWord) in expectedWords)
                        {
                            var actualWord = FindEntryWord(recovered, key);
                            if (actualWord != expectedWord && mismatches.Count < 10)
                                mismatches.Add($"checkpoint {checkpoint} key {key}: expected {new HashBucketEntry { word = expectedWord }}, recovered {new HashBucketEntry { word = actualWord }}");
                        }
                    }
                    finally
                    {
                        recovered.Free();
                    }
                }
            }
            finally
            {
                stop.Cancel();

                // A reader that reaches an evicted read-cache record through a live chain waits for its eviction, then retries, forever.
                await WaitWithinHangTimeout(Task.WhenAll(readers), "readers").ConfigureAwait(false);
            }

            ClassicAssert.IsEmpty(mismatches, string.Join(Environment.NewLine, mismatches));
            ClassicAssert.Greater(store.readcacheBase.ClosedUntilAddress - initialClosedUntilAddress, 16L * store.readcacheBase.PageSize, "Expected continual read-cache eviction");
        }

        /// <summary>Run the index checkpoint's two staging passes, as <c>TakeIndexFuzzyCheckpoint</c> does, against the given devices.</summary>
        private (ulong htBytes, ulong ofbBytes, int numOverflowBuckets) TakeIndexCheckpoint(IDevice htDevice, IDevice ofbDevice)
        {
            unsafe
            {
                store.BeginMainIndexCheckpoint(store.resizeInfo.version, htDevice, out var htBytes, useReadCache: true, skipReadCache: store.SkipReadCacheBucket);
                var alignedIndexSize = (htBytes + (htDevice.SectorSize - 1)) & ~((ulong)htDevice.SectorSize - 1);
                store.overflowBucketsAllocator.BeginCheckpoint(ofbDevice, alignedIndexSize, out var ofbBytes, useReadCache: true, store.SkipReadCacheBucket, store.epoch);
                return (htBytes, ofbBytes, store.overflowBucketsAllocator.GetMaxValidAddress());
            }
        }

        private static long FindEntryWord(TsavoriteBase table, long key)
        {
            HashEntryInfo hei = new(key);
            return table.FindTag(ref hei) ? hei.entry.word : 0;
        }

        /// <summary>
        /// Keys <c>b</c> and <c>b + 64</c> share bucket <c>b</c> of a 64-bucket index, and are split apart when the index grows. Promoting
        /// <c>b + 64</c> and then <c>b</c> puts a record of each half in one read-cache chain. Splitting that chain must not leave a read-cache
        /// record reachable from an entry other than the entry of the record's own key, because eviction would not find such a record.
        /// </summary>
        [Test]
        [Category(ReadCacheTestCategory)]
        public void GrowIndexWithReadCacheChains()
        {
            const long NumBuckets = 64;
            CreateStore(NumBuckets * Constants.kCacheLineBytes);
            var keys = Enumerable.Range(0, 2 * (int)NumBuckets).Select(i => (long)i).ToArray();
            Populate(keys);
            ReadAll(Enumerable.Reverse(keys));

            ClassicAssert.IsTrue(store.GrowIndexAsync().GetAwaiter().GetResult());
            AssertReadCacheChainsAreValid();

            // The grow emptied the read cache and resumed promotions when it finished, so each of these reads goes to disk and refills the read cache.
            ReadAll(Enumerable.Reverse(keys), expectCopiedToReadCache: true);
            AssertReadCacheChainsAreValid();
            store.ReadCache.FlushAndEvict(wait: true);
            AssertReadCacheChainsAreValid();
            ReadAll(keys);
        }

        /// <summary>
        /// Grow the index repeatedly while readers promote keys into a small read cache, which continually evicts, then check every read-cache
        /// chain and every key.
        /// </summary>
        /// <remarks>Keys stay in the main log's read-only region and are promoted from there, so no read goes pending: a pending read that
        /// completes during a grow looks up its key's bucket without first splitting the bucket's chunk, which is a separate defect.</remarks>
        [Test]
        [Category(ReadCacheTestCategory)]
        public async Task GrowIndexDuringReadCacheEviction()
        {
            const int NumKeys = 2048;
            const int NumGrows = 3;
            CreateStore(256 * Constants.kCacheLineBytes, logMemorySize: 1L << 18);
            var keys = Enumerable.Range(0, NumKeys).Select(i => (long)i).ToArray();
            Populate(keys, evict: false);

            using var stop = new CancellationTokenSource();
            var readers = StartReaders(keys, count: 4, stop.Token, new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache));
            try
            {
                // A bucket split that fails partway leaves its chunk claimed, and every later lookup in that chunk waits for the claimed chunk forever.
                // GrowIndexAsync runs its first phase synchronously, so start each grow on a worker for the timeout to cover that phase too.
                for (var grow = 0; grow < NumGrows; grow++)
                {
                    await Task.Delay(50).ConfigureAwait(false);
                    var kv = store;
                    var grown = Task.Run(() => kv.GrowIndexAsync());
                    await WaitWithinHangTimeout(grown, $"grow {grow}").ConfigureAwait(false);
                    ClassicAssert.IsTrue(await grown.ConfigureAwait(false), $"grow {grow}");
                }
                await Task.Delay(50).ConfigureAwait(false);
            }
            finally
            {
                stop.Cancel();

                // After a timeout the store is abandoned with threads still running in it, so there is nothing to wait for.
                if (store is not null)
                    await WaitWithinHangTimeout(Task.WhenAll(readers), "readers").ConfigureAwait(false);
            }

            AssertReadCacheChainsAreValid();
            store.ReadCache.FlushAndEvict(wait: true);
            AssertReadCacheChainsAreValid();
            ReadAll(keys);
        }

        /// <summary>
        /// Eviction skips a read-cache record whose PreviousAddress is <see cref="kTempInvalidAddress"/>, which marks a record that is not linked.
        /// An entry whose tag was just created holds that address until the entry's creator links a record, so a read promoted into that entry
        /// in the meantime links a record that eviction never unlinks.
        /// </summary>
        [Test]
        [Category(ReadCacheTestCategory)]
        public unsafe void PendingReadDoesNotPromoteIntoEntryWithoutRecords()
        {
            CreateStore(1L << 12);
            long key = 42, output = 0;
            Populate([key]);
            using var session = NewSession();
            var context = session.BasicContext;
            ClassicAssert.IsTrue(context.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output).IsPending);

            // Construct an empty tag to exercise the promotion guard independently of production elision eligibility.
            HashEntryInfo hei = new(key);
            ClassicAssert.IsTrue(store.FindTag(ref hei));
            ClassicAssert.IsTrue(hei.TryElide());
            store.FindOrCreateTag(ref hei, store.Log.BeginAddress);
            ClassicAssert.AreEqual(kTempInvalidAddress, hei.Address);

            _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
            var (status, value) = GetSinglePendingResult(outputs);
            ClassicAssert.IsTrue(status.Found, status.ToString());
            ClassicAssert.IsFalse(status.Record.CopiedToReadCache, status.ToString());
            ClassicAssert.AreEqual(ValueOf(key), value);

            store.ReadCache.FlushAndEvict(wait: true);
            AssertReadCacheChainsAreValid();
        }

        [Test]
        [Category(ReadCacheTestCategory)]
        public unsafe void ReadDoesNotPromoteTruncatedSource([Values] bool pending, [Values] bool survivingCollision)
        {
            CreateStore(1L << 12);
            long key = 42, collision = key + (1L << 12), output = 0;
            Populate(survivingCollision ? [key, collision] : [key], evict: pending);

            var newBeginAddress = store.Log.TailAddress;
            if (survivingCollision)
            {
                HashEntryInfo hei = new(collision);
                ClassicAssert.IsTrue(store.FindTag(ref hei));
                newBeginAddress = hei.Address;
            }

            var functions = new TruncatingReadFunctions(() => store.Log.ShiftBeginAddress(newBeginAddress));
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(functions,
                readCopyOptions: new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache));
            var context = session.BasicContext;
            var status = context.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output);
            ClassicAssert.AreEqual(pending, status.IsPending, status.ToString());
            if (status.IsPending)
            {
                _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            ClassicAssert.IsTrue(status.Found, status.ToString());
            ClassicAssert.AreEqual(ValueOf(key), output);
            ClassicAssert.IsFalse(status.Record.CopiedToReadCache, status.ToString());
            ClassicAssert.AreEqual(newBeginAddress, store.Log.BeginAddress);

            status = context.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output);
            if (status.IsPending)
            {
                _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            ClassicAssert.IsTrue(status.NotFound, status.ToString());
            if (survivingCollision)
                _ = Read(context, collision);
            AssertReadCacheChainsAreValid();
        }

        [Test]
        [Category(ReadCacheTestCategory)]
        public unsafe void ReadCanPromoteSourceAtBeginAddress([Values] bool pending)
        {
            CreateStore(1L << 12);
            long key = 42, output = 0;
            Populate([key], evict: pending);
            HashEntryInfo hei = new(key);
            ClassicAssert.IsTrue(store.FindTag(ref hei));
            ClassicAssert.AreEqual(store.Log.BeginAddress, hei.Address);
            using var session = NewSession(new(ReadCopyFrom.AllImmutable, ReadCopyTo.ReadCache));
            var context = session.BasicContext;
            var status = context.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref output);
            if (status.IsPending)
            {
                _ = context.CompletePendingWithOutputs(out var outputs, wait: true);
                (status, output) = GetSinglePendingResult(outputs);
            }
            ClassicAssert.IsTrue(status.Found, status.ToString());
            ClassicAssert.AreEqual(ValueOf(key), output);
            ClassicAssert.IsTrue(status.Record.CopiedToReadCache, status.ToString());
            _ = Read(context, key);
        }

        private sealed class TruncatingReadFunctions(Action truncate) : SimpleLongSimpleFunctions
        {
            private Action truncate = truncate;

            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref long input, ref long output, ref ReadInfo readInfo)
            {
                var result = base.Reader(in srcLogRecord, ref input, ref output, ref readInfo);
                var action = truncate;
                truncate = null;
                action?.Invoke();
                return result;
            }
        }
    }
}