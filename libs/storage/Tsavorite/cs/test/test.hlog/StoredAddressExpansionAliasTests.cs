// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;
using static Tsavorite.core.LogAddress;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test
{
    using LongSession = ClientSession<TestSpanByteKey, long, long, Empty, SimpleLongSimpleFunctions, StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>, SpanByteAllocator<StoreFunctions<LongKeyComparerModulo, SpanByteRecordTriggers>>>;

    /// <summary>
    /// Tests of stored addresses whose 47 bits are also those of another address: a dead previous address whose bits are a live record's, an index
    /// entry that a newer record leaves with the same bits while an operation waits on IO, and the addresses reported to callers past 2^47. Each
    /// stored address expands relative to its base address, so each gives the address it was written with.
    /// <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.AdvanceLogTail"/> moves the log to the addresses where the bits coincide.
    /// </summary>
    internal partial class StoredAddressExpansionTests
    {
        const long GiB = 1L << 30;
        const long TiB = 1L << 40;

        /// <summary>A lookup that does not end within this fails its test rather than hanging it, if a chain has become a cycle.</summary>
        static readonly TimeSpan LookupTimeout = TimeSpan.FromSeconds(30);

        /// <summary>The index entry of <paramref name="key"/>'s bucket; its <see cref="HashEntryInfo.Address"/> is the expanded address.</summary>
        HashEntryInfo FindEntry(long key)
        {
            ClassicAssert.IsTrue(store.FindHashBucketEntryForKey(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), out var entry), $"key {key} has no index entry");
            return entry;
        }

        /// <summary>
        /// Overwrite the previous address of the in-memory record at the head of <paramref name="key"/>'s chain with <paramref name="previousAddress"/>,
        /// as a binary without stored-address expansion can leave it: there, a copy-update that elides its source record carries the source's previous
        /// address forward even when that address is dead, while this code ends the chain instead.
        /// </summary>
        void SetPreviousAddressOfChainHead(long key, long previousAddress)
        {
            var headAddress = FindEntry(key).Address;
            ClassicAssert.GreaterOrEqual(headAddress, store.Log.HeadAddress, "the chain's head record must be in memory");
            LogRecord.GetInfoRef(store.hlogBase.GetPhysicalAddress(headAddress)).StoredPreviousAddress = ToStoredAddress(previousAddress);
        }

        /// <summary>Read <paramref name="key"/> on another thread, failing if the read does not end within <see cref="LookupTimeout"/>.</summary>
        static (bool found, long value) ReadWithTimeout(LongSession session, long key)
        {
            var task = Task.Run(() => Read(session, key));
            ClassicAssert.IsTrue(task.Wait(LookupTimeout), $"The lookup of key {key} did not end, so its chain is a cycle");
            return task.Result;
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void DeadPreviousAddressFarBelowItsRecordEndsTheChain([Values] bool evict)
        {
            // BeginAddress is 100 TiB, and the record at the head of a chain has a dead previous address of 5 GiB + 64, almost 100 TiB below it. That
            // address selects the same page-buffer slot and offset as the record itself, so a lookup that took it to be in memory would read the record
            // again, without end. Expanded below its record, the address is below BeginAddress, so the chain ends there.
            CreateStore();
            store.StartLogAtAddress(100 * TiB);
            using var session = NewSession();
            const long key = 1, absentKey = key + HashMod, insertedKey = key + 2 * HashMod, createdKey = key + 3 * HashMod;
            ClassicAssert.IsFalse(Upsert(session, key, 10).IsFaulted);
            var recordAddress = store.Log.BeginAddress;
            const long deadAddress = 5 * GiB + FirstValidAddress;
            ClassicAssert.AreEqual(recordAddress, FindEntry(key).Address);
            ClassicAssert.AreEqual(store.hlogBase.GetPhysicalAddress(recordAddress), store.hlogBase.GetPhysicalAddress(deadAddress));

            SetPreviousAddressOfChainHead(key, deadAddress);
            ClassicAssert.AreEqual(deadAddress, LogRecord.GetInfo(store.hlogBase.GetPhysicalAddress(recordAddress)).ExpandMainLogPreviousAddress(recordAddress));
            if (evict)
                store.Log.FlushAndEvict(wait: true);

            ClassicAssert.IsFalse(ReadWithTimeout(session, absentKey).found);
            ClassicAssert.AreEqual((true, 10L), ReadWithTimeout(session, key));

            // An insert and an RMW that creates its key search the chain too.
            ClassicAssert.IsFalse(Upsert(session, insertedKey, 20).IsFaulted);
            Rmw(session, createdKey, 30);
            ClassicAssert.AreEqual((true, 20L), ReadWithTimeout(session, insertedKey));
            ClassicAssert.AreEqual((true, 30L), ReadWithTimeout(session, createdKey));
            ClassicAssert.AreEqual((true, 10L), ReadWithTimeout(session, key));
            ClassicAssert.IsFalse(ReadWithTimeout(session, absentKey).found);
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void DeadPreviousAddressWithTheBitsOfALiveRecordEndsTheChain([Values] bool evict)
        {
            // BeginAddress is 120 TiB, and the record at the head of a chain is at 127 TiB with a dead previous address of 5 GiB + 64. The log then
            // passes 2^47 + 5 GiB, and the next record of the chain is at 2^47 + 5 GiB + 64, whose stored bits are those of the dead address. Expanded
            // below the record that holds it, the dead address stays 5 GiB + 64. Expanded from the index floor, as an index entry is, it would be the
            // newer record, and a lookup would go from that record to the one at 127 TiB and back, without end.
            CreateStore();
            store.StartLogAtAddress(120 * TiB);
            using var session = NewSession();
            const long key = 1, newerKey = key + HashMod, absentKey = key + 2 * HashMod;
            store.AdvanceLogTail(127 * TiB);
            ClassicAssert.IsFalse(Upsert(session, key, 10).IsFaulted);
            const long deadAddress = 5 * GiB + FirstValidAddress;
            SetPreviousAddressOfChainHead(key, deadAddress);

            store.Log.FlushAndEvict(wait: true);
            store.AdvanceLogTail(kAddressLap + 5 * GiB);
            ClassicAssert.IsFalse(Upsert(session, newerKey, 20).IsFaulted);
            var entry = FindEntry(newerKey);
            ClassicAssert.AreEqual(kAddressLap + deadAddress, entry.Address);
            ClassicAssert.AreEqual(ToStoredAddress(deadAddress), entry.entry.StoredAddress);
            if (evict)
                store.Log.FlushAndEvict(wait: true);

            ClassicAssert.IsFalse(ReadWithTimeout(session, absentKey).found);
            ClassicAssert.AreEqual((true, 10L), ReadWithTimeout(session, key));
            ClassicAssert.AreEqual((true, 20L), ReadWithTimeout(session, newerKey));
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void PendingRmwFindsANewerRecordWithItsSourcesIndexEntryBits([Values] bool evictNewer)
        {
            // An RMW waits on the IO for a key's record. Meanwhile BeginAddress passes that record, an index cleanup clears its index entry and raises
            // the floor, and the key is written again exactly 2^47 above the record, so its new index entry has the same bits as the entry that the
            // RMW read. The continued RMW expands the entry from the raised floor, sees a newer record, and updates it rather than the one it read.
            // The two records are 2^47 apart, 131,072 segments of 1 GiB. The Linux native device keeps open every segment file between the lowest
            // and highest that it has used, which would exceed a process's open-file limit, so this test uses a device that opens only those it uses.
            CreateStore(device: Devices.CreateLogDevice(Path.Join(MethodTestDir, "expansion.log"), DeviceType.RandomAccess, deleteOnClose: true));
            using var session = NewSession();
            const long key = 1;
            ClassicAssert.IsFalse(Upsert(session, key, 10).IsFaulted);
            var entry = FindEntry(key);
            var recordAddress = entry.Address;
            var entryWord = entry.entry.word;
            store.Log.FlushAndEvict(wait: true);

            long rmwKey = key, input = 5;
            var status = session.BasicContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref rmwKey)), ref input);
            ClassicAssert.IsTrue(status.IsPending, status.ToString());

            // BeginAddress passes the record, and a cleanup clears its index entry and raises the floor to BeginAddress. The write limit, 8 TiB below
            // the allocation limit, is then above 2^47.
            store.AdvanceLogTail(16 * TiB);
            store.Log.ShiftBeginAddress(12 * TiB, truncateLog: false);
            ClassicAssert.IsTrue(store.RunIndexCleanupAsync().GetAwaiter().GetResult());
            ClassicAssert.AreEqual(store.Log.BeginAddress, store.IndexFloor);
            ClassicAssert.Greater(store.WriteLimitAddress, kAddressLap);
            ClassicAssert.IsFalse(store.FindHashBucketEntryForKey(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref rmwKey)), out _));

            store.AdvanceLogTail(kAddressLap);
            ClassicAssert.IsFalse(Upsert(session, key, 100).IsFaulted);
            entry = FindEntry(key);
            ClassicAssert.AreEqual(recordAddress + kAddressLap, entry.Address);
            ClassicAssert.AreEqual(entryWord, entry.entry.word);
            if (evictNewer)
                store.Log.FlushAndEvict(wait: true);

            _ = session.BasicContext.CompletePending(wait: true);
            ClassicAssert.AreEqual((true, 105L), Read(session, key));
        }

        /// <summary>Notes the address that a flush reports for each key's record.</summary>
        sealed class FlushAddressTriggers : IRecordTriggers
        {
            internal readonly Dictionary<long, long> flushedAddresses = [];

            public bool CallOnFlush => true;

            public void OnFlush(ref LogRecord logRecord, long logicalAddress)
            {
                lock (flushedAddresses)
                    flushedAddresses[logRecord.Key.AsRef<long>()] = logicalAddress;
            }
        }

        /// <summary>Notes the source address that a copy-update reports.</summary>
        sealed class SourceAddressCapturingFunctions : SimpleLongSimpleFunctions
        {
            internal long sourceAddress;

            public SourceAddressCapturingFunctions() : base((input, oldValue) => oldValue + input) { }

            public override bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref long input,
                ref long output, ref RMWInfo rmwInfo)
            {
                sourceAddress = rmwInfo.SourceAddress;
                return base.CopyUpdater(in srcLogRecord, ref dstLogRecord, in sizeInfo, ref input, ref output, ref rmwInfo);
            }
        }

        [Test]
        [Category(TsavoriteKVTestCategory)]
        public void CopyUpdateReportsTheAddressThatFlushReported([Values] bool evict)
        {
            // Garnet's range index names a snapshot file by the address that a flush reports for a record, and finds the file again by the source
            // address that a later copy-update of the record reports. Past 2^47 both are the record's logical address, not its stored bits. Only the
            // object allocator, which Garnet uses, reports flushes.
            FlushAddressTriggers triggers = new();
            using var device = Devices.CreateLogDevice(Path.Join(MethodTestDir, "flush.log"), deleteOnClose: true);
            using var objectDevice = Devices.CreateLogDevice(Path.Join(MethodTestDir, "flush.obj.log"), deleteOnClose: true);
            using var flushStore = new TsavoriteKV<StoreFunctions<LongKeyComparerModulo, FlushAddressTriggers>, ObjectAllocator<StoreFunctions<LongKeyComparerModulo, FlushAddressTriggers>>>(new()
            {
                IndexSize = 1L << 16,
                LogDevice = device,
                ObjectLogDevice = objectDevice,
                PageSize = PageSize,
                LogMemorySize = 1L << 15,
            }, StoreFunctions.Create(new LongKeyComparerModulo(0), triggers), (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
            flushStore.StartLogAtAddress(kAddressLap - 4 * PageSize);

            using var session = flushStore.NewSession<TestSpanByteKey, long, long, Empty, SourceAddressCapturingFunctions>(new SourceAddressCapturingFunctions());
            long key = 0;
            for (; flushStore.Log.TailAddress < kAddressLap + 4 * PageSize; key++)
            {
                var value = key;
                ClassicAssert.IsFalse(session.BasicContext.Upsert(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref key)), SpanByte.FromPinnedVariable(ref value)).IsFaulted);
            }
            var lastKey = key - 1;
            if (evict)
                flushStore.Log.FlushAndEvict(wait: true);
            else
                flushStore.Log.ShiftReadOnlyAddress(flushStore.Log.TailAddress, wait: true);

            long input = 1;
            var status = session.BasicContext.RMW(TestSpanByteKey.FromPinnedSpan(SpanByte.FromPinnedVariable(ref lastKey)), ref input);
            if (status.IsPending)
                _ = session.BasicContext.CompletePending(wait: true);

            long flushedAddress;
            lock (triggers.flushedAddresses)
                flushedAddress = triggers.flushedAddresses[lastKey];
            ClassicAssert.Greater(flushedAddress, kAddressLap);
            ClassicAssert.AreEqual(flushedAddress, session.functions.sourceAddress);
        }
    }
}