// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using LongAllocator = SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>>;
    using LongSession = ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>, SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>>>;
    using LongStoreFunctions = StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>;

    /// <summary>
    /// Tests of a log whose addresses pass 2^47, where a stored address wraps, and of the address limits and index cleanup that keep every
    /// stored address expandable. A store started just below 2^47 (<see cref="TsavoriteKV{TStoreFunctions, TAllocator}.StartLogAtAddress"/>)
    /// crosses that lap after a few pages of writes.
    /// </summary>
    [TestFixture]
    internal partial class StoredAddressExpansionTests : TestBase
    {
        /// <summary>Keys share buckets modulo this, so each hash chain interleaves records of several keys on both sides of the lap.</summary>
        const long HashMod = 512;
        const int NumKeys = 2048;
        const long ValueAdd = 1_000_000;
        const long FillerKeyBase = 1L << 40;
        const long PageSize = MinKvLogPageSize;

        // The small limits: the log may use 128 pages above the index floor, of which the last 16 are the compaction reserve.
        const long SmallLimitSpan = 128 * PageSize;
        const long SmallReserve = 16 * PageSize;
        const long SmallCleanupTriggerSpan = 32 * PageSize;

        TsavoriteKV<LongStoreFunctions, LongAllocator> store;
        IDevice log;

        [SetUp]
        public void Setup() => DeleteDirectory(MethodTestDir, wait: true);

        [TearDown]
        public void TearDown()
        {
            store?.Dispose();
            store = null;
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        void CreateStore(bool useReadCache = false, long hashMod = HashMod, long indexSize = 1L << 16, long segmentSize = 1L << 30, long logMemorySize = 1L << 15,
            RevivificationSettings revivificationSettings = null, long addressLimitSpan = 0, long compactionReserve = 0, long indexCleanupTriggerSpan = 0,
            long compactTriggerSpan = KVSettings.DefaultCompactTriggerSpan, IDevice device = null)
        {
            log = device ?? Devices.CreateLogDevice(Path.Join(MethodTestDir, "expansion.log"), deleteOnClose: true);
            store = new(new()
            {
                IndexSize = indexSize,
                LogDevice = log,
                PageSize = PageSize,
                LogMemorySize = logMemorySize,
                SegmentSize = segmentSize,
                ReadCacheEnabled = useReadCache,
                ReadCachePageSize = PageSize,
                ReadCacheMemorySize = 1L << 15,
                RevivificationSettings = revivificationSettings,
                AddressLimitSpan = addressLimitSpan,
                CompactionReserve = compactionReserve,
                IndexCleanupTriggerSpan = indexCleanupTriggerSpan,
                CompactTriggerSpan = compactTriggerSpan,
            }, StoreFunctions.Create(new LongKeyComparerModulo(hashMod), SpanByteRecordTriggers.Instance), (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        /// <summary>A store with the small limits, and an index large enough that the keys of a full store have short chains.</summary>
        void CreateSmallLimitStore()
            => CreateStore(hashMod: 0, indexSize: 1L << 20, logMemorySize: 1L << 16, addressLimitSpan: SmallLimitSpan, compactionReserve: SmallReserve,
                indexCleanupTriggerSpan: SmallCleanupTriggerSpan);

        /// <summary>Start the empty store's log <paramref name="pages"/> pages below 2^47.</summary>
        void StartBelowLap(int pages, long readCacheStartAddress = 0)
        {
            var startAddress = kAddressLap - pages * PageSize;
            store.StartLogAtAddress(startAddress, readCacheStartAddress);
            ClassicAssert.AreEqual(startAddress + FirstValidAddress, store.Log.BeginAddress);
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.Log.TailAddress);
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.AreEqual(startAddress + kAddressLap, store.AllocationLimitAddress);
        }

        /// <summary>The address of the start of the page that holds <paramref name="address"/>; the address limits are page-aligned.</summary>
        static long PageStart(long address) => address & ~(PageSize - 1);

        LongSession NewSession() => store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions((input, oldValue) => oldValue + input));

        static Status Upsert(LongSession session, long key, long value)
            => session.BasicContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value));

        static void Rmw(LongSession session, long key, long input)
        {
            var status = session.BasicContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input);
            if (status.IsPending)
                _ = session.BasicContext.CompletePending(wait: true);
        }

        static Status Delete(LongSession session, long key)
            => session.BasicContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));

        static (bool found, long value) Read(LongSession session, long key)
        {
            var (status, output) = session.BasicContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
            if (status.IsPending)
            {
                _ = session.BasicContext.CompletePendingWithOutputs(out var outputs, wait: true);
                using (outputs)
                {
                    ClassicAssert.IsTrue(outputs.Next(), $"key {key}: no pending output");
                    (status, output) = (outputs.Current.Status, outputs.Current.Output);
                }
            }
            ClassicAssert.IsFalse(status.IsFaulted, $"key {key}: {status}");
            return (status.Found, output);
        }

        /// <summary>Check the keys 0..<paramref name="numKeys"/>-1: <paramref name="expected"/> gives a key's value, or null if it must not be found.</summary>
        static void VerifyKeys(LongSession session, Func<long, long?> expected, long numKeys = NumKeys)
        {
            for (long key = 0; key < numKeys; key++)
            {
                var (found, value) = Read(session, key);
                var expectedValue = expected(key);
                ClassicAssert.AreEqual(expectedValue.HasValue, found, $"key {key}");
                if (expectedValue.HasValue)
                    ClassicAssert.AreEqual(expectedValue.Value, value, $"key {key}");
            }
        }

        /// <summary>
        /// Write hash chains whose records lie on both sides of the lap. Every caller first starts the log 32 pages (128 KB) below 2^47
        /// (<see cref="StartBelowLap"/>), and the records are written in this order:
        /// <list type="number">
        ///     <item>Below the lap: an upsert of each key 0 to 2,047 (<see cref="NumKeys"/>), with value = key.</item>
        ///     <item>Below the lap: an upsert of filler keys from <see cref="FillerKeyBase"/> up, until the tail is within one page (4 KB) below 2^47.</item>
        ///     <item>If <paramref name="evictOriginals"/>, flush and evict the log, so that each copy-update below reads its source record from disk.</item>
        ///     <item>Across the lap: an RMW of each key 0 to 2,047, adding <see cref="ValueAdd"/>, each of which appends a copy-update; the first ones
        ///         are below 2^47 and the rest above it.</item>
        ///     <item>Above the lap: a delete of every seventh key (0, 7, ..., 2,044: 293 keys). A key whose copy-update is no longer in the mutable region
        ///         gets a tombstone appended; one whose copy-update still is has that record marked deleted in place.</item>
        /// </list>
        /// The tail ends more than a page above 2^47, and BeginAddress stays below it; <see cref="ExpectedAfterChains"/> gives each key's final value.
        /// </summary>
        /// <param name="session">The session that writes the records.</param>
        /// <param name="evictOriginals">Whether to flush and evict the log before the copy-updates.</param>
        void WriteChainsAcrossLap(LongSession session, bool evictOriginals = true)
        {
            for (long key = 0; key < NumKeys; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            for (var fillerKey = FillerKeyBase; store.Log.TailAddress < kAddressLap - PageSize; fillerKey++)
                ClassicAssert.IsFalse(Upsert(session, fillerKey, fillerKey).IsFaulted);
            ClassicAssert.Less(store.Log.TailAddress, kAddressLap);

            // With the originals on disk, each copy-update reads its source through a pending IO.
            if (evictOriginals)
                store.Log.FlushAndEvict(wait: true);
            for (long key = 0; key < NumKeys; key++)
                Rmw(session, key, ValueAdd);
            for (long key = 0; key < NumKeys; key += 7)
                ClassicAssert.IsFalse(Delete(session, key).IsFaulted);

            ClassicAssert.Greater(store.Log.TailAddress, kAddressLap + PageSize);
            ClassicAssert.Less(store.Log.BeginAddress, kAddressLap);
        }

        static long? ExpectedAfterChains(long key) => key % 7 == 0 ? null : key + ValueAdd;

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void OperationsAcrossLap([Values] bool useReadCache, [Values] bool evictBeforeReads)
        {
            CreateStore(useReadCache);
            StartBelowLap(32);
            using var session = NewSession();
            WriteChainsAcrossLap(session);

            if (evictBeforeReads)
                store.Log.FlushAndEvict(wait: true);

            // With the read cache, the second pass reads what the first pass promoted.
            for (var pass = 0; pass < 2; pass++)
                VerifyKeys(session, ExpectedAfterChains);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(ReadCacheTestCategory)]
        public void ReadCacheAcrossItsLap()
        {
            // The main log stays below 2^47; the read cache's log starts just below it and crosses it while reads promote records and evict others.
            CreateStore(useReadCache: true);
            store.StartLogAtAddress(0, readCacheStartAddress: kAddressLap - 4 * PageSize);
            using var session = NewSession();
            for (long key = 0; key < NumKeys; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            store.Log.FlushAndEvict(wait: true);

            for (var pass = 0; pass < 3; pass++)
                VerifyKeys(session, key => key);
            ClassicAssert.Greater(store.ReadCache.TailAddress, kAddressLap + PageSize);
            ClassicAssert.Greater(store.ReadCache.HeadAddress, kAddressLap);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(RevivificationCategory)]
        public void RevivificationAcrossLap()
        {
            // The memory is large enough that the records past the lap stay in the mutable region. Each key has its own bucket, so a deleted record
            // is the only record in its chain, which lets Delete move it to the free list.
            CreateStore(hashMod: 0, indexSize: 1L << 20, logMemorySize: 1L << 22, revivificationSettings: RevivificationSettings.PowerOf2Bins);
            StartBelowLap(4);
            using var session = NewSession();
            for (long key = 0; key < NumKeys; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            ClassicAssert.Greater(store.Log.TailAddress, kAddressLap + 4 * PageSize);

            // Delete keys whose records are past the lap, then insert as many new keys, which take the freed records rather than appending. The
            // free list's bin for this record size holds 256 records.
            const int numFreed = 128;
            for (long key = NumKeys - numFreed; key < NumKeys; key++)
                ClassicAssert.IsFalse(Delete(session, key).IsFaulted);
            var tailBeforeInserts = store.Log.TailAddress;
            for (long key = NumKeys; key < NumKeys + numFreed; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);

            RevivificationStats stats = default;
            session.MergeRevivificationStatsTo(ref stats, reset: false);
            ClassicAssert.AreEqual(numFreed, stats.successfulAdds, stats.ToString());
            ClassicAssert.AreEqual(numFreed, stats.successfulTakes, stats.ToString());
            ClassicAssert.AreEqual(tailBeforeInserts, store.Log.TailAddress);

            VerifyKeys(session, key => key < NumKeys - numFreed || key >= NumKeys ? key : null, NumKeys + numFreed);
        }

        struct KeyCountingScanFunctions : IScanIteratorFunctions
        {
            internal Dictionary<long, long> values;
            internal long numRecords, minAddress, maxAddress;

            public bool OnStart(long beginAddress, long endAddress)
            {
                values = [];
                minAddress = long.MaxValue;
                return true;
            }

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord logRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;
                ++numRecords;
                minAddress = Math.Min(minAddress, recordMetadata.Address);
                maxAddress = Math.Max(maxAddress, recordMetadata.Address);
                if (!logRecord.Info.Tombstone)
                    values[logRecord.Key.AsRef<long>()] = logRecord.ValueSpan.AsRef<long>();
                return true;
            }

            public readonly void OnException(Exception exception, long numberOfRecords) => Assert.Fail(exception.ToString());

            public readonly void OnStop(bool completed, long numberOfRecords) { }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(IteratorCategory)]
        public void ScanAndIterateAcrossLap()
        {
            CreateStore();
            StartBelowLap(32);
            using var session = NewSession();
            WriteChainsAcrossLap(session);

            // A physical scan reports the records on both sides of the lap.
            KeyCountingScanFunctions scanFunctions = new();
            ClassicAssert.IsTrue(store.Log.Scan(ref scanFunctions, store.Log.BeginAddress, store.Log.TailAddress));
            ClassicAssert.Less(scanFunctions.minAddress, kAddressLap);
            ClassicAssert.Greater(scanFunctions.maxAddress, kAddressLap);

            // Iterate reports each live key once, with its latest value.
            KeyCountingScanFunctions iterateFunctions = new();
            ClassicAssert.IsTrue(session.Iterate(ref iterateFunctions));
            for (long key = 0; key < NumKeys; key++)
            {
                var expected = ExpectedAfterChains(key);
                ClassicAssert.AreEqual(expected.HasValue, iterateFunctions.values.TryGetValue(key, out var value), $"key {key}");
                if (expected.HasValue)
                    ClassicAssert.AreEqual(expected.Value, value, $"key {key}");
            }

            // The versions of a key are found through its chain, across the lap. The last key's copy-update is well past the lap.
            KeyCountingScanFunctions versionFunctions = new();
            long versionKey = NumKeys - 1;
            ClassicAssert.IsTrue(store.Log.IterateKeyVersions(ref versionFunctions, TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref versionKey))));
            ClassicAssert.AreEqual(2, versionFunctions.numRecords);
            ClassicAssert.Less(versionFunctions.minAddress, kAddressLap);
            ClassicAssert.Greater(versionFunctions.maxAddress, kAddressLap);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category("Compaction")]
        public void CompactAcrossLap([Values] CompactionType compactionType)
        {
            CreateStore();
            StartBelowLap(32);
            using var session = NewSession();
            WriteChainsAcrossLap(session);
            store.Log.Flush(wait: true);

            var compactUntilAddress = store.Log.SafeReadOnlyAddress;
            ClassicAssert.Greater(compactUntilAddress, kAddressLap);
            var compactedUntilAddress = session.Compact(compactUntilAddress, compactionType);
            ClassicAssert.AreEqual(compactedUntilAddress, store.Log.BeginAddress);
            ClassicAssert.GreaterOrEqual(store.Log.BeginAddress, compactUntilAddress);
            VerifyKeys(session, ExpectedAfterChains);

            // A cleanup raises the floor past the lap, and every entry still expands to its address.
            _ = store.RunIndexCleanupAsync().GetAwaiter().GetResult();
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.Greater(store.IndexFloor, kAddressLap);
            ClassicAssert.AreEqual(PageStart(store.IndexFloor + kAddressLap), store.AllocationLimitAddress);
            VerifyKeys(session, ExpectedAfterChains);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public async Task GrowIndexAcrossLap()
        {
            CreateStore();
            StartBelowLap(32);
            using (var session = NewSession())
                WriteChainsAcrossLap(session, evictOriginals: false);

            ClassicAssert.IsTrue(await store.GrowIndexAsync().ConfigureAwait(false));
            using (var session = NewSession())
                VerifyKeys(session, ExpectedAfterChains);
        }

        sealed class AddressCapturingFunctions : SimpleLongSimpleFunctions
        {
            internal long address;
            internal RecordInfo recordInfo;

            public override bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref long input, ref long output, ref ReadInfo readInfo)
            {
                address = readInfo.Address;
                recordInfo = srcLogRecord.Info;
                return base.Reader(in srcLogRecord, ref input, ref output, ref readInfo);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(ReadTestCategory)]
        public void ReadAtAddressWalksVersionsAcrossLap([Values] bool evict)
        {
            // The key's bucket holds no other key, so its chain holds only its versions: one below the lap and two past it.
            CreateStore(hashMod: 0);
            StartBelowLap(4);
            using var session = store.NewSession<TestSpanByteKey, long, long, Empty, AddressCapturingFunctions>(new AddressCapturingFunctions());
            var bContext = session.BasicContext;
            long keyValue = 5;
            var key = TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref keyValue));

            long value = 100;
            ClassicAssert.IsFalse(bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value)).IsFaulted);
            for (long ii = 0; store.Log.TailAddress < kAddressLap + PageSize; ii++)
            {
                // Bucket 6 is not the key's bucket.
                var fillerKey = ii * 1024 + 6;
                ClassicAssert.IsFalse(bContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref fillerKey)), SpanByte.FromPinnedVariable(ref fillerKey)).IsFaulted);
            }
            // Each update follows a shift of the read-only address, so it appends a new version rather than updating in place.
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            value = 200;
            ClassicAssert.IsFalse(bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value)).IsFaulted);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            value = 300;
            ClassicAssert.IsFalse(bContext.Upsert(key, SpanByte.FromPinnedVariable(ref value)).IsFaulted);
            if (evict)
                store.Log.FlushAndEvict(wait: true);

            List<long> versions = [];
            List<long> addresses = [];
            ReadOptions readOptions = default;
            long input = 0, output = 0;
            var status = bContext.Read(key, ref input, ref output, ref readOptions, out _);
            while (true)
            {
                if (status.IsPending)
                {
                    _ = bContext.CompletePendingWithOutputs(out var outputs, wait: true);
                    using (outputs)
                    {
                        ClassicAssert.IsTrue(outputs.Next());
                        (status, output) = (outputs.Current.Status, outputs.Current.Output);
                    }
                }
                ClassicAssert.IsTrue(status.Found, status.ToString());
                versions.Add(output);
                addresses.Add(session.functions.address);

                var previousAddress = session.functions.recordInfo.ExpandMainLogPreviousAddress(session.functions.address);
                if (previousAddress < store.Log.BeginAddress)
                    break;
                status = bContext.ReadAtAddress(previousAddress, key, ref input, ref output, ref readOptions, out _);
            }
            CollectionAssert.AreEqual(new long[] { 300, 200, 100 }, versions);
            ClassicAssert.Greater(addresses[1], kAddressLap);
            ClassicAssert.Less(addresses[2], kAddressLap);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void TailPageCounterWraps([Values((1L << 31) - 4, (1L << 32) - 4)] long startPage)
        {
            // The 32-bit page counter in the tail goes negative at page 2^31 and wraps to 0 at page 2^32; the tail's 64-bit page carries on.
            CreateStore();
            store.StartLogAtAddress(startPage * PageSize);
            using var session = NewSession();
            var lastTailAddress = store.Log.TailAddress;
            for (long key = 0; key < NumKeys; key++)
            {
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
                var tailAddress = store.Log.TailAddress;
                ClassicAssert.Greater(tailAddress, lastTailAddress);
                lastTailAddress = tailAddress;
            }

            var hlogBase = store.hlogBase;
            ClassicAssert.Greater(hlogBase.tailPage, startPage + 8);
            ClassicAssert.AreEqual(hlogBase.tailPage, hlogBase.GetTailPage(hlogBase.TailPageOffset.Page));
            ClassicAssert.AreEqual(unchecked((int)hlogBase.tailPage), hlogBase.TailPageOffset.Page);
            if (startPage < 1L << 32)
                ClassicAssert.Less(hlogBase.TailPageOffset.Page, startPage < 1L << 31 ? 0 : 1 << 20, "Expected the 32-bit page counter to have wrapped");

            store.Log.FlushAndEvict(wait: true);
            VerifyKeys(session, key => key);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void DeviceSegmentLimitEndsLog()
        {
            // With 4 KiB segments, a storage device's 2^31 segment ids end at 2^43, below the limit from the index floor.
            CreateStore(hashMod: 0, indexSize: 1L << 20, segmentSize: PageSize);
            const long deviceLimit = 1L << (MinKvLogPageSizeBits + 31);
            store.StartLogAtAddress(deviceLimit - 64 * PageSize);
            ClassicAssert.AreEqual(deviceLimit, store.AllocationLimitAddress);

            // The reserve is then an eighth of the span from the start of the index floor's page, 64 pages: 8 pages. The delete limit is halfway
            // between the write limit and the allocation limit.
            ClassicAssert.AreEqual(deviceLimit - 8 * PageSize, store.WriteLimitAddress);
            ClassicAssert.AreEqual(deviceLimit - 4 * PageSize, store.DeleteLimitAddress);

            using var session = NewSession();
            var numKeys = InsertUntilRefused(session, 0);
            ClassicAssert.GreaterOrEqual(store.Log.TailAddress, store.WriteLimitAddress);
            ClassicAssert.Less(store.Log.TailAddress, deviceLimit);

            store.Log.FlushAndEvict(wait: true);
            VerifyKeys(session, key => key, numKeys);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void StoreWithoutDeviceIsLimitedOnlyByTheFloor()
        {
            CreateStore(segmentSize: PageSize, device: new NullDevice());
            ClassicAssert.AreEqual(PageStart(store.IndexFloor + kAddressLap), store.AllocationLimitAddress);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void CompactionReserveMustBeAMultipleOfTwoPages()
        {
            // The delete limit is halfway through the reserve, on a page boundary, so a reserve of an odd number of pages is refused.
            var ex = Assert.Throws<TsavoriteException>(() => CreateStore(addressLimitSpan: SmallLimitSpan, compactionReserve: SmallReserve + PageSize));
            StringAssert.Contains("multiple of 2 log pages", ex.Message);
            ClassicAssert.IsNull(store);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void HighAddressModeStartsLogsBelowTwoLaps()
        {
            // The fixtures that rerun existing tests in high-address mode rely on this: a new store's log and read cache start four of their pages
            // below 2^48, unless the store's device cannot reach a lap above that start.
            var previousLogStart = HighAddressMode.Enter();
            try
            {
                CreateStore(useReadCache: true);
                var start = HighAddressMode.LogStartTarget - 4 * PageSize + FirstValidAddress;
                ClassicAssert.AreEqual(start, store.Log.TailAddress);
                ClassicAssert.AreEqual(start, store.Log.BeginAddress);
                ClassicAssert.AreEqual(start, store.IndexFloor);
                ClassicAssert.AreEqual(start, store.ReadCache.TailAddress);
                store.Dispose();
                store = null;
                log.Dispose();
                log = null;

                // With 4 KiB segments, the device's 2^31 segment ids end at 2^43, so the store keeps its usual start.
                CreateStore(segmentSize: PageSize);
                ClassicAssert.AreEqual(FirstValidAddress, store.Log.TailAddress);
            }
            finally
            {
                HighAddressMode.Exit(previousLogStart);
            }
        }

        /// <summary>Insert new keys from <paramref name="firstKey"/> until an append is refused; returns the first key that was not inserted.</summary>
        static long InsertUntilRefused(LongSession session, long firstKey)
        {
            for (var key = firstKey; ; key++)
            {
                try
                {
                    _ = Upsert(session, key, key);
                }
                catch (TsavoriteAddressSpaceFullException)
                {
                    return key;
                }
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AppendsRefusedAtWriteLimit()
        {
            CreateSmallLimitStore();
            using var session = NewSession();
            ClassicAssert.AreEqual(PageStart(store.IndexFloor + SmallLimitSpan), store.AllocationLimitAddress);
            ClassicAssert.AreEqual(store.AllocationLimitAddress - SmallReserve, store.WriteLimitAddress);
            ClassicAssert.AreEqual(store.AllocationLimitAddress - SmallReserve / 2, store.DeleteLimitAddress);

            // Appends are refused once the tail has turned onto the page at the write limit. BeginAddress is above the index floor of a new store, but
            // by less than a page, so the refusal does not start an index cleanup.
            var numKeys = InsertUntilRefused(session, 0);
            var tailAddress = store.Log.TailAddress;
            ClassicAssert.GreaterOrEqual(tailAddress, store.WriteLimitAddress);
            ClassicAssert.Less(tailAddress, store.WriteLimitAddress + PageSize);
            ClassicAssert.AreEqual(0, store.WriteHeadroom);
            Thread.Sleep(100);
            ClassicAssert.AreEqual(0, store.IndexFloor);

            // A refused append does not move the tail, and reads continue.
            _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, numKeys, numKeys));
            ClassicAssert.AreEqual(tailAddress, store.Log.TailAddress);
            VerifyKeys(session, key => key, numKeys);

            // An update of a record in the mutable region is in place, so it continues; one that must append is refused.
            var mutableKey = numKeys - 1;
            ClassicAssert.IsFalse(Upsert(session, mutableKey, -1).IsFaulted);
            ClassicAssert.AreEqual(-1, Read(session, mutableKey).value);
            _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, 0, -1));

            // Tombstones continue until the delete limit.
            long numDeleted = 0;
            _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() =>
            {
                for (; numDeleted < numKeys; numDeleted++)
                    _ = Delete(session, numDeleted);
            });
            ClassicAssert.Greater(numDeleted, 0);
            ClassicAssert.GreaterOrEqual(store.Log.TailAddress, store.DeleteLimitAddress);
            ClassicAssert.Less(store.Log.TailAddress, store.AllocationLimitAddress);
            VerifyKeys(session, key => key < numDeleted ? null : key == mutableKey ? -1 : key, numKeys);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category("Compaction")]
        public void DeletesThenCompactionReopenFullStore([Values] bool deleteUntilRefused)
        {
            // Lookup compaction: a Scan compaction near the limits also runs in chunks, but rescans the log above each one.
            CreateSmallLimitStore();
            using var session = NewSession();
            var numKeys = InsertUntilRefused(session, 0);
            var allocationLimitBefore = store.AllocationLimitAddress;

            // Delete the oldest keys, then compact: tombstones may use half of the reserve, and compaction copies use the other half, in chunks,
            // with index cleanups that raise the limits as BeginAddress advances. With deleteUntilRefused, the tombstones use their whole half.
            long numDeleted = 0;
            if (deleteUntilRefused)
            {
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() =>
                {
                    for (; numDeleted < numKeys; numDeleted++)
                        _ = Delete(session, numDeleted);
                });
                ClassicAssert.GreaterOrEqual(store.Log.TailAddress, store.DeleteLimitAddress);
            }
            else
            {
                for (; numDeleted < 512; numDeleted++)
                    ClassicAssert.IsFalse(Delete(session, numDeleted).IsFaulted);
            }
            store.Log.Flush(wait: true);
            _ = session.Compact(store.Log.SafeReadOnlyAddress, CompactionType.Lookup);
            _ = store.RunIndexCleanupAsync().GetAwaiter().GetResult();
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.Greater(store.AllocationLimitAddress, allocationLimitBefore);
            ClassicAssert.Greater(store.WriteHeadroom, 0);

            VerifyKeys(session, key => key < numDeleted ? null : key, numKeys);
            for (var key = numKeys; key < numKeys + 64; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            VerifyKeys(session, key => key < numDeleted ? null : key, numKeys + 64);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category("Compaction")]
        public void CompactionChunksEndOnPageBoundaries()
        {
            CreateSmallLimitStore();
            using var session = NewSession();
            for (var key = FillerKeyBase; store.Log.TailAddress < 8 * PageSize; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);

            // Move BeginAddress to a record within page 2, and the index floor with it, so that no index cleanup can raise the limits.
            long beginAddress;
            using (var iter = store.Log.Scan(store.Log.BeginAddress, store.Log.TailAddress))
            {
                do
                    ClassicAssert.IsTrue(iter.GetNext());
                while (iter.CurrentAddress < 2 * PageSize + PageSize / 2);
                beginAddress = iter.CurrentAddress;
            }
            store.Log.ShiftBeginAddress(beginAddress, false);
            _ = store.RunIndexCleanupAsync().GetAwaiter().GetResult();
            ClassicAssert.AreEqual(beginAddress, store.IndexFloor);
            ClassicAssert.AreNotEqual(beginAddress, PageStart(beginAddress));

            // Away from the limits, a Lookup chunk spans at most half the guaranteed room, which is the space from the delete limit to the allocation
            // limit less two pages; a Scan chunk spans at most half the space below the write limit less the reserve, which is larger here. Each ends
            // on a page boundary.
            var farAddress = store.AllocationLimitAddress;
            var lookupChunkEnd = PageStart(beginAddress + (store.AllocationLimitAddress - store.DeleteLimitAddress - 2 * PageSize) / 2);
            var scanChunkEnd = PageStart(beginAddress + (store.WriteLimitAddress - SmallReserve - store.Log.TailAddress) / 2);
            ClassicAssert.Greater(lookupChunkEnd, PageStart(beginAddress) + 2 * PageSize);
            ClassicAssert.Greater(scanChunkEnd, lookupChunkEnd);
            ClassicAssert.AreEqual(lookupChunkEnd, store.GetCompactionChunkEnd(farAddress, CompactionType.Lookup));
            ClassicAssert.AreEqual(scanChunkEnd, store.GetCompactionChunkEnd(farAddress, CompactionType.Scan));

            // The last chunk ends at the requested address, which may be within a page, if that address is at or below the page-aligned chunk end.
            ClassicAssert.AreEqual(lookupChunkEnd - 8, store.GetCompactionChunkEnd(lookupChunkEnd - 8, CompactionType.Lookup));
            ClassicAssert.AreEqual(lookupChunkEnd, store.GetCompactionChunkEnd(lookupChunkEnd + 8, CompactionType.Lookup));

            // With the tail on the last page below the allocation limit there is no room for copies, but a chunk still extends to the end of the page
            // after BeginAddress's page, so a compaction progresses where the chunk holds no live record.
            store.Log.FlushAndEvict(wait: true);
            store.AdvanceLogTail(store.AllocationLimitAddress - PageSize);
            ClassicAssert.AreEqual(PageStart(beginAddress) + 2 * PageSize, store.GetCompactionChunkEnd(farAddress, CompactionType.Lookup));
            ClassicAssert.AreEqual(PageStart(beginAddress) + 2 * PageSize, store.GetCompactionChunkEnd(farAddress, CompactionType.Scan));
        }

        static void WaitFor(Func<bool> condition, string what)
        {
            var stopwatch = Stopwatch.StartNew();
            while (!condition())
            {
                if (stopwatch.Elapsed > TimeSpan.FromSeconds(30))
                    Assert.Fail($"Timed out waiting for {what}");
                Thread.Sleep(5);
            }
        }

        /// <summary>A state machine task that holds the state machine driver, so that no other state machine can run, until it is released.</summary>
        sealed class DriverHolder : IStateMachineTask
        {
            internal readonly ManualResetEventSlim holding = new(), release = new();

            public void GlobalBeforeEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver)
            {
                if (nextState.Phase == Phase.PREPARE_INDEX_CLEANUP)
                {
                    holding.Set();
                    _ = release.Wait(TimeSpan.FromMinutes(2));
                }
            }

            public void GlobalAfterEnteringState(SystemState nextState, StateMachineDriver stateMachineDriver) { }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void RefusedAppendWaitsForABusyDriver()
        {
            CreateSmallLimitStore();
            using var session = NewSession();
            var numKeys = InsertUntilRefused(session, 0);
            store.Log.ShiftBeginAddress(store.Log.BeginAddress + 8 * PageSize, snapToPageStart: true);

            // Another state machine holds the driver, so the index cleanup that a refused append starts waits, and appends stay refused.
            DriverHolder holder = new();
            ClassicAssert.IsTrue(store.stateMachineDriver.Register(new IndexCleanupSM(holder)));
            try
            {
                ClassicAssert.IsTrue(holder.holding.Wait(TimeSpan.FromSeconds(30)));
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, numKeys, numKeys));
                Thread.Sleep(200);
                ClassicAssert.Less(store.IndexFloor, store.Log.BeginAddress);
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, numKeys, numKeys));
            }
            finally
            {
                holder.release.Set();
            }

            // Once the driver is free, the cleanup runs, and appends resume. A cleanup raises the index floor before the limits, so wait for the
            // write limit.
            WaitFor(() => store.WriteHeadroom > 0, "the index cleanup to raise the write limit");
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.IsFalse(Upsert(session, numKeys, numKeys).IsFaulted);
            ClassicAssert.AreEqual(numKeys, Read(session, numKeys).value);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void EvictionWithoutDeviceStartsIndexCleanup()
        {
            // Without a storage device, eviction moves BeginAddress, so eviction starts index cleanups. The tail stays below the write limit, so no
            // refused append starts one.
            CreateStore(logMemorySize: 1L << 15, device: new NullDevice(), addressLimitSpan: SmallLimitSpan, compactionReserve: SmallReserve,
                indexCleanupTriggerSpan: SmallCleanupTriggerSpan);
            var writeLimit = store.WriteLimitAddress;
            using var session = NewSession();
            for (long key = 0; store.Log.BeginAddress < 2 * SmallCleanupTriggerSpan; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            ClassicAssert.Less(store.Log.TailAddress, writeLimit);

            // A cleanup raises the index floor before the limits, so wait for the write limit.
            WaitFor(() => store.WriteLimitAddress > writeLimit, "an index cleanup started by eviction to raise the write limit");
            ClassicAssert.GreaterOrEqual(store.IndexFloor, SmallCleanupTriggerSpan);
            ClassicAssert.LessOrEqual(store.IndexFloor, store.Log.BeginAddress);
        }

        struct TombstoneFindingScanFunctions : IScanIteratorFunctions
        {
            internal long key, address;
            internal RecordInfo recordInfo;

            public readonly bool OnStart(long beginAddress, long endAddress) => true;

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord logRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;
                if (logRecord.Info.Tombstone && logRecord.Key.AsRef<long>() == key)
                {
                    address = recordMetadata.Address;
                    recordInfo = logRecord.Info;
                }
                return true;
            }

            public readonly void OnException(Exception exception, long numberOfRecords) => Assert.Fail(exception.ToString());

            public readonly void OnStop(bool completed, long numberOfRecords) { }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void TombstoneEndsAChainWhosePreviousAddressIsDead()
        {
            // A delete appends a tombstone for the only live record of a chain, whose previous address is below BeginAddress, and elides that record.
            // The tombstone ends the chain with kInvalidAddress rather than carrying the dead address forward, where it would expand a lap high once
            // the log is a lap past it.
            CreateStore(hashMod: 0, logMemorySize: 1L << 20);
            StartBelowLap(4);
            using var session = NewSession();
            const long key = 5;
            ClassicAssert.IsFalse(Upsert(session, key, 100).IsFaulted);
            var deadUntilAddress = store.Log.TailAddress;

            // Fill past the lap with keys in another bucket, then update the key; its new version's previous address is its first version.
            for (long ii = 0; store.Log.TailAddress < kAddressLap + PageSize; ii++)
                ClassicAssert.IsFalse(Upsert(session, ii * 1024 + 6, ii).IsFaulted);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            var liveAddress = store.Log.TailAddress;
            ClassicAssert.IsFalse(Upsert(session, key, 200).IsFaulted);

            // The first version is now below BeginAddress, and the second is in the read-only region, so the delete appends a tombstone.
            store.Log.ShiftBeginAddress(deadUntilAddress);
            store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
            ClassicAssert.IsFalse(Delete(session, key).IsFaulted);

            TombstoneFindingScanFunctions scanFunctions = new() { key = key };
            ClassicAssert.IsTrue(store.Log.Scan(ref scanFunctions, liveAddress, store.Log.TailAddress));
            ClassicAssert.Greater(scanFunctions.address, kAddressLap);
            ClassicAssert.AreEqual(kInvalidAddress, scanFunctions.recordInfo.StoredPreviousAddress);

            ClassicAssert.IsFalse(Read(session, key).found);
            ClassicAssert.IsFalse(Upsert(session, key, 300).IsFaulted);
            ClassicAssert.AreEqual(300, Read(session, key).value);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void RefusedAppendStartsIndexCleanup()
        {
            CreateSmallLimitStore();
            using var session = NewSession();
            var numKeys = InsertUntilRefused(session, 0);

            // Truncating by less than the cleanup trigger span does not start a cleanup, so the limits stay where they were.
            store.Log.ShiftBeginAddress(store.Log.BeginAddress + 8 * PageSize, snapToPageStart: true);
            ClassicAssert.Less(store.IndexFloor, store.Log.BeginAddress);

            // The next refused append starts one, after which appends resume. A cleanup raises the index floor before the limits, so wait for the
            // write limit.
            _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, numKeys, numKeys));
            WaitFor(() => store.WriteHeadroom > 0, "the index cleanup to raise the write limit");
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.IsFalse(Upsert(session, numKeys, numKeys).IsFaulted);
            ClassicAssert.AreEqual(numKeys, Read(session, numKeys).value);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void BeginAddressTriggerSpanAboveFloorStartsCleanup()
        {
            CreateSmallLimitStore();
            using var session = NewSession();
            const long numKeys = NumKeys * 4;
            for (long key = 0; key < numKeys; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);

            // Raise the index floor to an address that is not a multiple of the trigger span.
            store.Log.ShiftBeginAddress(20 * PageSize, snapToPageStart: true);
            ClassicAssert.IsFalse(store.IsIndexCleanupDue());
            ClassicAssert.IsTrue(store.RunIndexCleanupAsync().GetAwaiter().GetResult());
            var floorBefore = store.IndexFloor;
            ClassicAssert.AreEqual(store.Log.BeginAddress, floorBefore);
            ClassicAssert.Greater(store.Log.TailAddress, floorBefore + SmallCleanupTriggerSpan);

            // BeginAddress passes a multiple of the trigger span, but is less than the span above the floor, so no cleanup is due.
            store.Log.ShiftBeginAddress(SmallCleanupTriggerSpan + PageSize, snapToPageStart: true);
            ClassicAssert.Less(store.Log.BeginAddress - floorBefore, SmallCleanupTriggerSpan);
            ClassicAssert.IsFalse(store.IsIndexCleanupDue());
            ClassicAssert.AreEqual(floorBefore, store.IndexFloor);

            // At the span above the floor a cleanup starts. It raises the index floor before the limits, so wait for the allocation limit.
            var allocationLimitBefore = store.AllocationLimitAddress;
            store.Log.ShiftBeginAddress(floorBefore + SmallCleanupTriggerSpan, snapToPageStart: true);
            WaitFor(() => store.AllocationLimitAddress > allocationLimitBefore, "the index cleanup to raise the allocation limit");
            ClassicAssert.AreEqual(floorBefore + SmallCleanupTriggerSpan, store.Log.BeginAddress);
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.AreEqual(PageStart(store.IndexFloor + SmallLimitSpan), store.AllocationLimitAddress);

            // The keys whose records are below BeginAddress are gone, and the rest remain.
            long firstLiveKey = 0;
            while (!Read(session, firstLiveKey).found)
                firstLiveKey++;
            ClassicAssert.Greater(firstLiveKey, 0);
            VerifyKeys(session, key => key < firstLiveKey ? null : key, numKeys);

            // Each key has its own bucket entry. The cleanup cleared the entries of the keys below BeginAddress, which the raised floor would expand
            // to addresses a lap above it.
            ClassicAssert.AreEqual(numKeys - firstLiveKey, store.EntryCount);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(ReadCacheTestCategory)]
        public void IndexCleanupEmptiesReadCacheAndResumesIt()
        {
            CreateStore(useReadCache: true);
            using var session = NewSession();
            for (long key = 0; key < NumKeys; key++)
                ClassicAssert.IsFalse(Upsert(session, key, key).IsFaulted);
            store.Log.FlushAndEvict(wait: true);
            VerifyKeys(session, key => key);
            ClassicAssert.Greater(store.ReadCache.TailAddress, store.ReadCache.HeadAddress);

            store.Log.ShiftBeginAddress(store.Log.BeginAddress + 4 * PageSize, snapToPageStart: true);
            ClassicAssert.IsTrue(store.RunIndexCleanupAsync().GetAwaiter().GetResult());
            ClassicAssert.AreEqual(store.ReadCache.TailAddress, store.ReadCache.HeadAddress);
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);

            // There is nothing left to clean up.
            ClassicAssert.IsFalse(store.RunIndexCleanupAsync().GetAwaiter().GetResult());

            // Reads promote to the read cache again.
            long firstLiveKey = 0;
            while (!Read(session, firstLiveKey).found)
                firstLiveKey++;
            VerifyKeys(session, key => key < firstLiveKey ? null : key);
            ClassicAssert.Greater(store.ReadCache.TailAddress, store.ReadCache.HeadAddress);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void AllocationLimitStopsAllocations()
        {
            CreateStore(device: new NullDevice());
            var limitAddress = store.hlogBase.GetTailPageStartAddress() + 3 * PageSize;
            store.hlogBase.SetAllocationLimitAddress(limitAddress);

            store.epoch.Resume();
            try
            {
                var allocations = 0;
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() =>
                {
                    while (true)
                    {
                        ClassicAssert.IsTrue(store.hlogBase.TryAllocateRetryNow(64, out _));
                        allocations++;
                    }
                });
                ClassicAssert.Greater(allocations, 0);
                ClassicAssert.LessOrEqual(store.Log.TailAddress, limitAddress);

                // Another attempt is refused too, and raising the limit lets allocation continue on the next page.
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => store.hlogBase.TryAllocateRetryNow((int)PageSize / 2, out _));
                store.hlogBase.SetAllocationLimitAddress(limitAddress + 4 * PageSize);
                ClassicAssert.IsTrue(store.hlogBase.TryAllocateRetryNow((int)PageSize / 2, out var address));
                ClassicAssert.GreaterOrEqual(address, limitAddress);
            }
            finally
            {
                store.epoch.Suspend();
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void CompactionNeededAtTriggerSpan()
        {
            CreateStore(compactTriggerSpan: 8 * PageSize);
            using var session = NewSession();
            ClassicAssert.IsFalse(store.IsCompactionNeeded);
            for (long key = 0; store.LiveSpan < 8 * PageSize; key++)
            {
                ClassicAssert.IsFalse(store.IsCompactionNeeded);
                _ = Upsert(session, key, key);
            }
            ClassicAssert.IsTrue(store.IsCompactionNeeded);
            ClassicAssert.AreEqual(store.Log.TailAddress - store.Log.BeginAddress, store.LiveSpan);

            store.Log.ShiftBeginAddress(store.Log.TailAddress);
            ClassicAssert.IsFalse(store.IsCompactionNeeded);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category("Compaction")]
        public void CompactionAndCleanupRaceUpdates()
        {
            // Threads increment counters while compaction repeatedly moves BeginAddress, until it is past the lap, and cleanups raise the floor behind
            // it, both from this thread and in the background each time BeginAddress is 16 pages above the index floor.
            CreateStore(logMemorySize: 1L << 16, indexCleanupTriggerSpan: 16 * PageSize);
            StartBelowLap(16);
            const int numThreads = 4, numCounters = 512;
            using (var session = NewSession())
            {
                for (long key = 0; key < numCounters; key++)
                    ClassicAssert.IsFalse(Upsert(session, key, 0).IsFaulted);
            }

            var stop = 0;
            var increments = new long[numThreads];
            var writers = Enumerable.Range(0, numThreads).Select(thread => Task.Run(() =>
            {
                using var session = NewSession();
                var random = new Random(thread);
                while (Volatile.Read(ref stop) == 0)
                {
                    Rmw(session, random.Next(numCounters), 1);
                    increments[thread]++;
                }
            })).ToArray();

            var compactions = 0;
            var stopwatch = Stopwatch.StartNew();
            try
            {
                using var session = NewSession();
                while (store.Log.BeginAddress < kAddressLap + 16 * PageSize && !writers.Any(writer => writer.IsCompleted))
                {
                    ClassicAssert.Less(stopwatch.Elapsed, TimeSpan.FromMinutes(2), $"BeginAddress {store.Log.BeginAddress} did not pass the lap");

                    // Making the whole log read-only lets compaction copy every counter, and makes the next increment of each counter copy it.
                    store.Log.Flush(wait: true);
                    var untilAddress = store.Log.SafeReadOnlyAddress;
                    if (untilAddress > store.Log.BeginAddress)
                    {
                        _ = session.Compact(untilAddress, CompactionType.Lookup);
                        compactions++;
                    }
                    _ = store.RunIndexCleanupAsync().GetAwaiter().GetResult();
                }
            }
            finally
            {
                Volatile.Write(ref stop, 1);
                Task.WaitAll(writers);
            }
            ClassicAssert.Greater(compactions, 2);
            ClassicAssert.Greater(store.IndexFloor, kAddressLap);

            using (var session = NewSession())
            {
                long total = 0;
                for (long key = 0; key < numCounters; key++)
                {
                    var (found, value) = Read(session, key);
                    ClassicAssert.IsTrue(found, $"key {key}");
                    total += value;
                }
                ClassicAssert.AreEqual(increments.Sum(), total);
            }
        }
    }
}