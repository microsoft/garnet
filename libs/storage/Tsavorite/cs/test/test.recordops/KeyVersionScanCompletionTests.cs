// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using NUnit.Framework;
using Tsavorite.core;
using static Tsavorite.test.TestUtils;

namespace Tsavorite.test.Objects
{
    using ScanAllocator = ObjectAllocator<StoreFunctions<ScanKeyComparer, DefaultRecordTriggers>>;
    using ScanStoreFunctions = StoreFunctions<ScanKeyComparer, DefaultRecordTriggers>;

    /// <summary>Full-key equality, with every key of <see cref="KeyVersionScanCompletionTests.ScanKeyBytes"/> bytes in one hash bucket and tag, and
    /// other keys hashed normally.</summary>
    internal readonly struct ScanKeyComparer : IKeyComparer
    {
        public bool Equals<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => SpanByteComparer.StaticEquals(k1.KeyBytes, k2.KeyBytes);

        public long GetHashCode64<TKey>(TKey key)
            where TKey : IKey, allows ref struct
            => key.KeyBytes.Length == KeyVersionScanCompletionTests.ScanKeyBytes ? 42 : SpanByteComparer.StaticGetHashCode64(key.KeyBytes);
    }

    /// <summary>
    /// A synchronous key-version scan (<c>IterateKeyVersions</c>) verifies each record it reads from disk, which reads an object record's
    /// out-of-line components from the object log, and issues the walk's next read, all on the scan's own thread. A read's completion only wakes
    /// the scan: on the Linux native device that completion runs on a drainer thread, normally the only thread that reaps its rings'
    /// completions, so it must neither wait, as for an object-log read, nor submit to its own device.
    /// </summary>
    /// <remarks>
    /// The main log and the object log each sit behind a <see cref="GatedCompletionDevice"/>, so the test runs each main-log read's completion on
    /// a thread of its own, and holds the object-log reads.
    /// </remarks>
    [TestFixture]
    internal class KeyVersionScanCompletionTests : TestBase
    {
        /// <summary>Length of the keys whose versions the test scans, which all collide.</summary>
        internal const int ScanKeyBytes = 8;

        /// <summary>Length of the filler keys, which do not collide with the scanned keys.</summary>
        const int FillerKeyBytes = 12;

        /// <summary>Largest value kept inline; the fillers' values are larger, so they go to the object log.</summary>
        const int MaxInlineValueBytes = 32;

        /// <summary>Bytes in each filler's value.</summary>
        const int FillerValueBytes = 1024;

        /// <summary>Number of fillers: their values fill the object log's memory four times over, so the scanned records' objects are read from
        /// the object log's device.</summary>
        const int FillerCount = 64;

        /// <summary>How long a test waits for something that should happen.</summary>
        static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(30);

        /// <summary>How long a read's completion may take to return before it is taken to be blocked.</summary>
        static readonly TimeSpan HangBound = TimeSpan.FromSeconds(10);

        /// <summary>The store under test, over <see cref="gatedLog"/> and <see cref="gatedObjectLog"/>.</summary>
        TsavoriteKV<ScanStoreFunctions, ScanAllocator> store;

        /// <summary>The main log's device, which holds each read until the test releases it.</summary>
        GatedCompletionDevice gatedLog;

        /// <summary>The object log's device, which holds each read until the test releases it.</summary>
        GatedCompletionDevice gatedObjectLog;

        /// <summary>The scan's thread, if a test started one.</summary>
        Thread scanThread;

        /// <summary>Records each version a scan pushes: its key, and its value object's value.</summary>
        sealed class VersionCollector : IScanIteratorFunctions
        {
            /// <summary>Each version the scan pushed, in order.</summary>
            internal readonly List<(byte[] key, int value)> versions = [];

            /// <summary>The exception the scan reported through <see cref="OnException"/>, if any.</summary>
            internal Exception exception;

            public bool OnStart(long beginAddress, long endAddress) => true;

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord logRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;
                versions.Add((logRecord.Key.ToArray(), logRecord.DataHeader.ValueIsObject ? ((TestObjectValue)logRecord.ValueObject).value : -1));
                return true;
            }

            public void OnStop(bool completed, long numberOfRecords) { }

            public void OnException(Exception exception, long numberOfRecords) => this.exception = exception;
        }

        [SetUp]
        public void Setup()
        {
            DeleteDirectory(MethodTestDir, wait: true);
            gatedLog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "scan.log"), deleteOnClose: true));
            gatedObjectLog = new GatedCompletionDevice(Devices.CreateLogDevice(Path.Join(MethodTestDir, "scan.obj.log"), deleteOnClose: true));

            // Four object-log pages, the fewest an object log has, so the fillers push the scanned records' objects out of its memory.
            store = new(new KVSettings
            {
                IndexSize = 1L << 13,
                LogDevice = gatedLog,
                ObjectLogDevice = gatedObjectLog,
                LogMemorySize = 1L << 20,
                PageSize = MinKvLogPageSize,
                MaxInlineValueSize = MaxInlineValueBytes,
                ObjectLogPageSize = 1L << LogSettings.kMinPageSizeBits,
                ObjectLogMemorySize = (long)ObjectLog.MinPageCount << LogSettings.kMinPageSizeBits,
            }, StoreFunctions.Create(new ScanKeyComparer(), () => new TestObjectValue.Serializer()),
                (allocatorSettings, storeFunctions) => new(allocatorSettings, storeFunctions));
        }

        [TearDown]
        public void TearDown()
        {
            // Let every held read complete, so that a scan still waiting ends before the store goes.
            if (gatedLog is not null)
            {
                var deadline = DateTime.UtcNow + WaitTimeout;
                do
                {
                    gatedLog.ReleaseAll();
                    gatedObjectLog.ReleaseAll();
                }
                while (scanThread is not null && !scanThread.Join(10) && DateTime.UtcNow < deadline);
            }
            store?.Dispose();
            store = null;
            gatedLog?.Dispose();
            gatedLog = null;
            gatedObjectLog?.Dispose();
            gatedObjectLog = null;
            OnTearDown();
        }

        static byte[] MakeKey(int id, int length)
        {
            var key = new byte[length];
            key.AsSpan().Fill((byte)id);
            key[0] = (byte)(id >> 8);
            return key;
        }

        /// <summary>
        /// The scan of B reads A first, the newer record in their shared hash chain, and the completion of that read must not issue the read of
        /// B. The completion of B's read must return while the object-log read of B's value is held, and that read must come from the scan's
        /// thread. Without this, the completion of B's read waits for that object-log read, and the walk's reads are issued from completions.
        /// </summary>
        [Test]
        [Category(TsavoriteKVTestCategory), Category(IteratorCategory)]
        public void ScanVerifiesItsReadsAndWalksTheChainOnItsOwnThread()
        {
            var keyA = MakeKey(1, ScanKeyBytes);
            var keyB = MakeKey(2, ScanKeyBytes);
            using (var session = store.NewSession<TestSpanByteKey, PinnedSpanByte, CollisionOutput, Empty, CollisionFunctions>(new CollisionFunctions()))
            {
                var bContext = session.BasicContext;
                _ = bContext.Upsert(TestSpanByteKey.FromArray(keyB), new TestObjectValue { value = 2000 });
                _ = bContext.Upsert(TestSpanByteKey.FromArray(keyA), new TestObjectValue { value = 1000 });
                var fillerValue = new byte[FillerValueBytes];
                for (var ii = 0; ii < FillerCount; ii++)
                    _ = bContext.Upsert(TestSpanByteKey.FromArray(MakeKey(100 + ii, FillerKeyBytes)), fillerValue);
            }
            store.Log.FlushAndEvict(wait: true);

            gatedLog.Gate = gatedObjectLog.Gate = true;
            var scanFunctions = new VersionCollector();
            var scanResult = false;
            Exception scanException = null;
            scanThread = new Thread(() =>
            {
                try
                {
                    scanResult = store.Log.IterateKeyVersions(ref scanFunctions, TestSpanByteKey.FromArray(keyB));
                }
                catch (Exception ex)
                {
                    scanException = ex;
                }
            })
            { IsBackground = true, Name = "key-version scan" };
            scanThread.Start();

            // A's record, the head of the chain.
            gatedLog.WaitForPending(1, WaitTimeout);
            Assert.That(gatedLog.SubmitterThreadId(0), Is.EqualTo(scanThread.ManagedThreadId), "The thread that read A's record");
            Assert.That(CompleteReadOnAThreadOfItsOwn(0), Is.True, "The completion of the read of A's record did not return");

            // B's record, which A's record's PreviousAddress points to.
            gatedLog.WaitForPending(2, WaitTimeout);
            Assert.That(gatedLog.SubmitterThreadId(1), Is.EqualTo(scanThread.ManagedThreadId),
                "The read of B's record was issued by the completion of the read of A's, not by the scan's thread");
            Assert.That(CompleteReadOnAThreadOfItsOwn(1), Is.True,
                "The completion of the read of B's record did not return while the object-log read of its value was held");

            // B's value object, read from the object log's device by the scan's thread.
            gatedObjectLog.WaitForPending(1, WaitTimeout);
            Assert.That(gatedObjectLog.SubmitterThreadId(0), Is.EqualTo(scanThread.ManagedThreadId), "The thread that read B's value object");

            var deadline = DateTime.UtcNow + WaitTimeout;
            while (!scanThread.Join(10))
            {
                Assert.That(DateTime.UtcNow, Is.LessThan(deadline), "The scan did not end");
                gatedObjectLog.ReleaseAll();
                gatedLog.ReleaseAll();
            }

            Assert.That(scanException, Is.Null, $"The scan threw: {scanException}");
            Assert.That(scanFunctions.exception, Is.Null, $"The scan reported: {scanFunctions.exception}");
            Assert.That(scanResult, Is.True, "The scan's result");
            Assert.That(scanFunctions.versions, Has.Count.EqualTo(1), "The versions of B");
            Assert.That(scanFunctions.versions[0].key, Is.EqualTo(keyB), "The key the scan pushed");
            Assert.That(scanFunctions.versions[0].value, Is.EqualTo(2000), "The value the scan pushed");
        }

        /// <summary>
        /// Completes the held main-log read at <paramref name="index"/> on a new thread, which thereby runs its completion, and waits for that
        /// completion to return, for at most <see cref="HangBound"/>. If it does not, releases every held read, so that it ends.
        /// </summary>
        /// <returns>Whether the completion returned within <see cref="HangBound"/>.</returns>
        bool CompleteReadOnAThreadOfItsOwn(int index)
        {
            Exception failure = null;
            var completion = new Thread(() =>
            {
                try
                {
                    gatedLog.ReleaseOnCallingThread(index);
                }
                catch (Exception ex)
                {
                    failure = ex;
                }
            })
            { IsBackground = true, Name = $"completion of read {index}" };
            completion.Start();
            var returned = completion.Join(HangBound);
            if (!returned)
            {
                var deadline = DateTime.UtcNow + WaitTimeout;
                do
                    gatedObjectLog.ReleaseAll();
                while (!completion.Join(10) && DateTime.UtcNow < deadline);
            }
            Assert.That(failure, Is.Null, $"The completion of read {index} threw: {failure}");
            return returned;
        }
    }
}