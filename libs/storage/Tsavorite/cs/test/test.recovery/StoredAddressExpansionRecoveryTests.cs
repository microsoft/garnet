// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.recovery
{
    using LongSession = ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, StoreFunctions<LongKeyComparerModulo, StoredAddressExpansionRecoveryTests.TruncationTracker>, SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, StoredAddressExpansionRecoveryTests.TruncationTracker>>>;
    using LongStore = TsavoriteKV<StoreFunctions<LongKeyComparerModulo, StoredAddressExpansionRecoveryTests.TruncationTracker>, SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, StoredAddressExpansionRecoveryTests.TruncationTracker>>>;

    /// <summary>
    /// Tests of checkpoints and recovery of a log whose addresses pass 2^47, where a stored address wraps. The index and the log are recovered with
    /// an index floor at the recovered BeginAddress, so every recovered address must expand relative to it.
    /// </summary>
    [TestFixture]
    internal class StoredAddressExpansionRecoveryTests : TestBase
    {
        /// <summary>Keys share buckets modulo this, so each hash chain interleaves records of several keys on both sides of the lap.</summary>
        const long HashMod = 512;
        const int NumKeys = 2048;
        const long ValueAdd = 1_000_000;
        const long FillerKeyBase = 1L << 40;
        const long PageSize = MinKvLogPageSize;

        IDevice log;

        /// <summary>The truncation tracker of the store that <see cref="CreateStore"/> created last.</summary>
        TruncationTracker truncationTracker;

        /// <summary>
        /// Notes each completed truncation of the log. A checkpoint truncates the log below its BeginAddress on a task of its own, which uses the
        /// log device; the stores of a test share that device, so a test waits for the truncation before it disposes the store.
        /// </summary>
        internal sealed class TruncationTracker : IRecordTriggers
        {
            long truncatedUntilAddress;

            public bool CallOnTruncate => true;

            public void OnTruncate(long newBeginAddress) => _ = Utility.MonotonicUpdate(ref truncatedUntilAddress, newBeginAddress, out _);

            internal void WaitForTruncation(long untilAddress)
            {
                var stopwatch = Stopwatch.StartNew();
                while (Volatile.Read(ref truncatedUntilAddress) < untilAddress)
                {
                    if (stopwatch.Elapsed > TimeSpan.FromMinutes(1))
                        Assert.Fail($"The log was not truncated to {untilAddress}; it is truncated to {Volatile.Read(ref truncatedUntilAddress)}");
                    Thread.Sleep(1);
                }
            }
        }

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            RecreateDirectory(MethodTestDir);
            log = Devices.CreateLogDevice(Path.Join(MethodTestDir, "expansion.log"), deleteOnClose: false);
        }

        [TearDown]
        public void TearDown()
        {
            log?.Dispose();
            log = null;
            OnTearDown();
        }

        /// <summary>Create a store on the test's log device; a nonzero <paramref name="addressLimitSpan"/> and <paramref name="compactionReserve"/>
        /// replace the address limits' 2^47 span and 8 TiB reserve.</summary>
        LongStore CreateStore(long addressLimitSpan = 0, long compactionReserve = 0, long logMemorySize = 1L << 15)
        {
            truncationTracker = new();
            return new(new()
            {
                IndexSize = 1L << 16,
                LogDevice = log,
                PageSize = PageSize,
                LogMemorySize = logMemorySize,
                CheckpointDir = MethodTestDir,
                AddressLimitSpan = addressLimitSpan,
                CompactionReserve = compactionReserve,
            }, StoreFunctions.Create(new LongKeyComparerModulo(HashMod), truncationTracker), (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        static LongSession NewSession(LongStore store)
            => store.NewSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions>(new SimpleLongSimpleFunctions((input, oldValue) => oldValue + input));

        static void Upsert(LongSession session, long key, long value)
            => ClassicAssert.IsFalse(session.BasicContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value)).IsFaulted);

        static void Rmw(LongSession session, long key, long input)
        {
            var status = session.BasicContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), ref input);
            if (status.IsPending)
                _ = session.BasicContext.CompletePending(wait: true);
        }

        static void Delete(LongSession session, long key)
            => ClassicAssert.IsFalse(session.BasicContext.Delete(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key))).IsFaulted);

        /// <summary>Check the keys 0..<paramref name="numKeys"/>-1: <paramref name="expected"/> gives a key's value, or null if it must not be found.</summary>
        static void VerifyKeys(LongSession session, Func<long, long?> expected, long numKeys = NumKeys)
        {
            for (long key = 0; key < numKeys; key++)
            {
                var (status, output) = session.BasicContext.Read(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)));
                if (status.IsPending)
                {
                    _ = session.BasicContext.CompletePendingWithOutputs(out var outputs, wait: true);
                    (status, output) = GetSinglePendingResult(outputs);
                }
                var expectedValue = expected(key);
                ClassicAssert.AreEqual(expectedValue.HasValue, status.Found, $"key {key}: {status}");
                if (expectedValue.HasValue)
                    ClassicAssert.AreEqual(expectedValue.Value, output, $"key {key}");
            }
        }

        /// <summary>Insert new filler keys from <paramref name="fillerKey"/> until the tail reaches <paramref name="untilAddress"/>.</summary>
        static long PadLog(LongStore store, LongSession session, long untilAddress, long fillerKey = FillerKeyBase)
        {
            for (; store.Log.TailAddress < untilAddress; fillerKey++)
                Upsert(session, fillerKey, fillerKey);
            return fillerKey;
        }

        /// <summary>Whether <paramref name="key"/> is in the lower half of the buckets.</summary>
        static bool IsInLowerBuckets(long key) => key % HashMod < HashMod / 2;

        /// <summary>
        /// In a store started 32 pages below 2^47, insert every key and pad to just below the lap; then copy-update past it the keys in the lower
        /// half of the buckets, and delete every seventh of those. The index then holds addresses on both sides of the lap.
        /// </summary>
        static void WriteAcrossLap(LongStore store, LongSession session)
        {
            store.StartLogAtAddress(kAddressLap - 32 * PageSize);
            for (long key = 0; key < NumKeys; key++)
                Upsert(session, key, key);
            _ = PadLog(store, session, kAddressLap - PageSize);

            // With the originals on disk, each copy-update reads its source through a pending IO.
            store.Log.FlushAndEvict(wait: true);
            for (long key = 0; key < NumKeys; key++)
            {
                if (IsInLowerBuckets(key))
                    Rmw(session, key, ValueAdd);
            }
            for (long key = 0; key < NumKeys; key += 7)
            {
                if (IsInLowerBuckets(key))
                    Delete(session, key);
            }
            ClassicAssert.Greater(store.Log.TailAddress, kAddressLap + PageSize);
        }

        static long? ExpectedAfterWriteAcrossLap(long key) => !IsInLowerBuckets(key) ? key : key % 7 == 0 ? null : key + ValueAdd;

        async Task<Guid> TakeCheckpointAsync(LongStore store, CheckpointType checkpointType, bool withIndex)
        {
            Guid token;
            while (!(withIndex ? store.TryInitiateFullCheckpoint(out token, checkpointType) : store.TryInitiateHybridLogCheckpoint(out token, checkpointType)))
                await Task.Yield();
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            truncationTracker.WaitForTruncation(store.Log.BeginAddress);
            return token;
        }

        static async Task<Guid> TakeIndexCheckpointAsync(LongStore store)
        {
            Guid token;
            while (!store.TryInitiateIndexCheckpoint(out token))
                await Task.Yield();
            await store.CompleteCheckpointAsync().ConfigureAwait(false);
            return token;
        }

        /// <summary>The checkpoint version written in the first line of a log checkpoint's metadata.</summary>
        static int GetCheckpointVersion(LongStore store, Guid token)
        {
            using StreamReader reader = new(new MemoryStream(store.CheckpointManager.GetLogCheckpointMetadata(token)));
            return int.Parse(reader.ReadLine());
        }

        static void VerifyFloorAndLimits(LongStore store)
        {
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.AreEqual((store.IndexFloor + kAddressLap) & ~(PageSize - 1), store.AllocationLimitAddress);
            ClassicAssert.Less(store.WriteLimitAddress, store.AllocationLimitAddress);
            ClassicAssert.Greater(store.WriteHeadroom, 0);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task RecoverAcrossLap([Values(CheckpointType.FoldOver, CheckpointType.Snapshot)] CheckpointType checkpointType, [Values] bool withIndex)
        {
            Guid token;
            using (var store = CreateStore())
            {
                using (var session = NewSession(store))
                    WriteAcrossLap(store, session);
                token = await TakeCheckpointAsync(store, checkpointType, withIndex).ConfigureAwait(false);
                ClassicAssert.AreEqual(HybridLogRecoveryInfo.PastLapCheckpointVersion, GetCheckpointVersion(store, token));
            }

            // Without an index checkpoint, recovery rebuilds the index by replaying the log from BeginAddress.
            using (var store = CreateStore())
            {
                _ = withIndex ? await store.RecoverAsync(token).ConfigureAwait(false) : await store.RecoverAsync(default, token).ConfigureAwait(false);
                ClassicAssert.Less(store.Log.BeginAddress, kAddressLap);
                ClassicAssert.Greater(store.Log.TailAddress, kAddressLap);
                VerifyFloorAndLimits(store);

                using var session = NewSession(store);
                VerifyKeys(session, ExpectedAfterWriteAcrossLap);

                // The recovered store updates every key past the lap; a deleted key starts again from the RMW input.
                for (long key = 0; key < NumKeys; key++)
                    Rmw(session, key, ValueAdd);
                VerifyKeys(session, key => ExpectedAfterWriteAcrossLap(key) is long value ? value + ValueAdd : ValueAdd);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task CheckpointVersionChangesWhenTheLogReachesTheLap()
        {
            // A checkpoint below the lap has the existing version, which recovers; the recovered store then crosses the lap, and its next checkpoint
            // has the version that a build without stored-address expansion rejects.
            Guid belowLapToken, pastLapToken;
            using (var store = CreateStore())
            {
                store.StartLogAtAddress(kAddressLap - 32 * PageSize);
                using var session = NewSession(store);
                for (long key = 0; key < NumKeys; key++)
                    Upsert(session, key, key);
                belowLapToken = await TakeCheckpointAsync(store, CheckpointType.FoldOver, withIndex: true).ConfigureAwait(false);
                ClassicAssert.AreEqual(HybridLogRecoveryInfo.CheckpointVersion, GetCheckpointVersion(store, belowLapToken));
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync(belowLapToken).ConfigureAwait(false);
                VerifyFloorAndLimits(store);
                using (var session = NewSession(store))
                {
                    VerifyKeys(session, key => key);
                    _ = PadLog(store, session, kAddressLap - PageSize);
                    store.Log.FlushAndEvict(wait: true);
                    for (long key = 0; key < NumKeys; key++)
                        Rmw(session, key, ValueAdd);
                }
                ClassicAssert.Greater(store.Log.TailAddress, kAddressLap);
                pastLapToken = await TakeCheckpointAsync(store, CheckpointType.FoldOver, withIndex: true).ConfigureAwait(false);
                ClassicAssert.AreEqual(HybridLogRecoveryInfo.PastLapCheckpointVersion, GetCheckpointVersion(store, pastLapToken));
            }

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync(pastLapToken).ConfigureAwait(false);
                VerifyFloorAndLimits(store);
                using var session = NewSession(store);
                VerifyKeys(session, key => key + ValueAdd);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task RecoveryRejectsALaterCheckpointVersion()
        {
            Guid token;
            using (var store = CreateStore())
            {
                using (var session = NewSession(store))
                {
                    for (long key = 0; key < 64; key++)
                        Upsert(session, key, key);
                }
                token = await TakeCheckpointAsync(store, CheckpointType.FoldOver, withIndex: true).ConfigureAwait(false);

                // Rewrite the version, the metadata's first line, as a later build would write it.
                var metadata = Encoding.UTF8.GetString(store.CheckpointManager.GetLogCheckpointMetadata(token));
                var firstLineEnd = metadata.IndexOfAny(['\r', '\n']);
                ClassicAssert.AreEqual(HybridLogRecoveryInfo.CheckpointVersion.ToString(), metadata[..firstLineEnd]);
                store.CheckpointManager.CommitLogCheckpointMetadata(token, Encoding.UTF8.GetBytes((HybridLogRecoveryInfo.PastLapCheckpointVersion + 1) + metadata[firstLineEnd..]));
            }

            using (var store = CreateStore())
            {
                var exception = Assert.ThrowsAsync<TsavoriteException>(async () => await store.RecoverAsync(token).ConfigureAwait(false));
                Assert.That(exception.Message, Does.Contain($"checkpoint version {HybridLogRecoveryInfo.PastLapCheckpointVersion + 1}"));
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        public async Task RecoverIndexCheckpointOlderThanTruncation([Values] bool acrossLap)
        {
            // The log is truncated after an index checkpoint, past records that the checkpoint refers to but below the address at which it starts,
            // so recovery loads it and replays the log from there. Recovery clears the entries below the recovered BeginAddress: expanded relative to
            // an index floor there, they would refer to addresses a lap above it. The keys written before the truncation point are in the lower half
            // of the buckets and the keys written after it are in the upper half, so replay does not replace the entries that refer below it.
            Guid indexToken, logToken;
            long truncateAddress;
            using (var store = CreateStore())
            {
                if (acrossLap)
                    store.StartLogAtAddress(kAddressLap - 8 * PageSize);
                using (var session = NewSession(store))
                {
                    for (long key = 0; key < NumKeys; key++)
                    {
                        if (IsInLowerBuckets(key))
                            Upsert(session, key, key);
                    }
                    truncateAddress = store.Log.TailAddress;
                    for (long key = 0; key < NumKeys; key++)
                    {
                        if (!IsInLowerBuckets(key))
                            Upsert(session, key, key);
                    }
                }
                indexToken = await TakeIndexCheckpointAsync(store).ConfigureAwait(false);
                store.Log.ShiftBeginAddress(truncateAddress, snapToPageStart: false);
                logToken = await TakeCheckpointAsync(store, CheckpointType.FoldOver, withIndex: false).ConfigureAwait(false);
            }
            if (acrossLap)
                ClassicAssert.Greater(truncateAddress, kAddressLap);

            using (var store = CreateStore())
            {
                _ = await store.RecoverAsync(indexToken, logToken).ConfigureAwait(false);
                ClassicAssert.AreEqual(truncateAddress, store.Log.BeginAddress);
                VerifyFloorAndLimits(store);

                // Each bucket holds one entry, and only the buckets of the keys written after the truncation point hold one now.
                ClassicAssert.AreEqual(HashMod / 2, store.EntryCount);

                using var session = NewSession(store);
                VerifyKeys(session, key => IsInLowerBuckets(key) ? null : key);

                // New records do not revive the truncated keys.
                _ = PadLog(store, session, store.Log.TailAddress + 8 * PageSize);
                VerifyKeys(session, key => IsInLowerBuckets(key) ? null : key);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        [Category(CheckpointRestoreCategory)]
        [Category("Compaction")]
        public async Task RecoveredAboveTheDeleteLimitCompactsThenAppends([Values(CompactionType.Lookup, CompactionType.Scan)] CompactionType compactionType)
        {
            // Decision D8: a store written without the address limits, as a binary without stored-address expansion writes it, is recovered with its tail
            // already past them. The limits are scaled down to pages from the 120 TiB and 128 TiB that such a store can pass: the tail is above the
            // delete limit, so neither an append nor a tombstone fits, and below the allocation limit. Compaction copies may use the space up to the
            // allocation limit, so compaction drops the superseded records and moves BeginAddress, index cleanups raise the limits, and appends resume.
            const long numKeys = 4 * NumKeys;
            static long Expected(long key) => key % 2 == 0 ? key : key + ValueAdd;

            Guid token;
            long firstPassEnd, tailPage;
            using (var store = CreateStore())
            {
                using (var session = NewSession(store))
                {
                    for (long key = 0; key < numKeys; key++)
                        Upsert(session, key, key);
                    firstPassEnd = store.Log.TailAddress;

                    // Write the odd keys again, as new records, so that their first records are superseded.
                    store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                    for (long key = 1; key < numKeys; key += 2)
                        Upsert(session, key, key + ValueAdd);
                }
                token = await TakeCheckpointAsync(store, CheckpointType.FoldOver, withIndex: true).ConfigureAwait(false);
                tailPage = store.Log.TailAddress & ~(PageSize - 1);
            }

            // The allocation limit is 4 pages above the tail's page and the reserve is 8 pages, so the delete limit is the start of the tail's page
            // and the write limit is 4 pages below that. A reserve may be at most an eighth of the span. The recovered store holds the whole log in
            // memory, which keeps the test fast; the limits do not depend on it.
            var addressLimitSpan = tailPage + 4 * PageSize;
            const long compactionReserve = 8 * PageSize;
            ClassicAssert.GreaterOrEqual(addressLimitSpan, 8 * compactionReserve);

            using (var store = CreateStore(addressLimitSpan, compactionReserve, logMemorySize: 1L << 20))
            {
                _ = await store.RecoverAsync(token).ConfigureAwait(false);
                ClassicAssert.AreEqual(FirstValidAddress, store.Log.BeginAddress);
                ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
                ClassicAssert.AreEqual(addressLimitSpan, store.AllocationLimitAddress);
                ClassicAssert.AreEqual(tailPage, store.DeleteLimitAddress);
                ClassicAssert.AreEqual(tailPage - 4 * PageSize, store.WriteLimitAddress);

                using var session = NewSession(store);
                VerifyKeys(session, key => Expected(key), numKeys);
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Upsert(session, numKeys, numKeys));
                _ = Assert.Throws<TsavoriteAddressSpaceFullException>(() => Delete(session, 0));

                // Compaction copies the even keys' first records, which are live, and drops the odd keys' first records. Its copies pass the
                // allocation limit that recovery set, because the index cleanups between its chunks raise the limits as BeginAddress advances.
                var compactedUntil = session.Compact(firstPassEnd, compactionType);
                ClassicAssert.AreEqual(compactedUntil, store.Log.BeginAddress);
                ClassicAssert.Greater(compactedUntil, firstPassEnd - PageSize);
                ClassicAssert.Greater(store.Log.TailAddress, addressLimitSpan);
                ClassicAssert.Less(store.Log.TailAddress, store.AllocationLimitAddress);

                _ = await store.RunIndexCleanupAsync().ConfigureAwait(false);
                ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
                ClassicAssert.Greater(store.WriteHeadroom, 0);

                VerifyKeys(session, key => Expected(key), numKeys);

                // The compaction copies are in the mutable region, so make them read-only: the delete then appends a tombstone.
                store.Log.ShiftReadOnlyAddress(store.Log.TailAddress, wait: true);
                Upsert(session, numKeys, numKeys);
                Delete(session, 0);
                VerifyKeys(session, key => key == 0 ? null : key == numKeys ? numKeys : Expected(key), numKeys + 1);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void ResetRestartsTheIndexFloorAndLimits()
        {
            using var store = CreateStore();
            using (var session = NewSession(store))
                WriteAcrossLap(store, session);
            ClassicAssert.Greater(store.IndexFloor, kAddressLap / 2);

            // Reset rewinds the log to its first address, so the index floor and the limits start over.
            store.Reset();
            ClassicAssert.AreEqual(FirstValidAddress, store.Log.TailAddress);
            ClassicAssert.AreEqual(0, store.IndexFloor);
            ClassicAssert.AreEqual(kAddressLap, store.AllocationLimitAddress);

            using (var session = NewSession(store))
            {
                VerifyKeys(session, key => null);
                for (long key = 0; key < NumKeys; key++)
                    Upsert(session, key, key);
                VerifyKeys(session, key => key);
            }
        }
    }
}