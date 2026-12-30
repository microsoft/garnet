// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.IO;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

#pragma warning disable IDE1006 // Naming Styles

namespace Tsavorite.test
{
    [TestFixture]
    internal class LogScanTests : TestBase
    {
        private TsavoriteLog log;
        private IDevice device;
        private TsavoriteLog logUncommitted;
        private IDevice deviceUnCommitted;

        static byte[] entry;
        const int entryLength = 100;
        const int numEntries = 1000;
        static readonly int entryFlag = 9999;

        // Create and populate the log file so can do various scans
        [SetUp]
        public void Setup()
        {
            entry = new byte[100];
            // Clean up log files from previous test runs in case they weren't cleaned up
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown()
        {
            log?.Dispose();
            log = null;
            device?.Dispose();
            device = null;
            deviceUnCommitted?.Dispose();
            deviceUnCommitted = null;
            logUncommitted?.Dispose();
            logUncommitted = null;

            // Clean up log files
            TestUtils.OnTearDown();
        }

        public void PopulateLog(TsavoriteLog log)
        {
            //****** Populate log for Basic data for tests 
            // Set Default entry data
            for (int i = 0; i < entryLength; i++)
                entry[i] = (byte)i;

            // Enqueue but set each Entry in a way that can differentiate between entries
            for (int i = 0; i < numEntries; i++)
            {
                // Flag one part of entry data that corresponds to index
                if (i < entryLength)
                    entry[i] = (byte)entryFlag;

                // puts back the previous entry value
                if ((i > 0) && (i < entryLength))
                    entry[i - 1] = (byte)(i - 1);

                // Add to TsavoriteLog
                _ = log.Enqueue(entry);
            }

            // Commit to the log
            log.Commit(true);
        }

        public void PopulateUncommittedLog(TsavoriteLog logUncommitted)
        {
            //****** Populate uncommitted log / device for ScanUncommittedTest
            // Set Default entry data
            for (int j = 0; j < entryLength; j++)
                entry[j] = (byte)j;

            // Enqueue but set each Entry in a way that can differentiate between entries
            for (int j = 0; j < numEntries; j++)
            {
                // Flag one part of entry data that corresponds to index
                if (j < entryLength)
                    entry[j] = (byte)entryFlag;

                // puts back the previous entry value
                if ((j > 0) && (j < entryLength))
                    entry[j - 1] = (byte)(j - 1);

                // Add to TsavoriteLog
                _ = logUncommitted.Enqueue(entry);
            }

            // Wait for safe tail to catch up
            while (logUncommitted.RefreshSafeTailAddress() < logUncommitted.TailAddress)
                _ = Thread.Yield();
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanBasicDefaultTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanDefault" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Basic default scan from start to end 
            // Indirectly used in other tests, but good to have the basic test here for completeness

            // Read the log - Look for the flag so know each entry is unique
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanBehindBeginAddressTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanDefault" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Basic default scan from start to end 
            // Indirectly used in other tests, but good to have the basic test here for completeness

            // Read the log - Look for the flag so know each entry is unique
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress))
            {
                var next = iter.GetNext(out byte[] result, out _, out _);
                ClassicAssert.IsTrue(next);

                // Verify result
                ClassicAssert.AreEqual((byte)entryFlag, result[0]);

                // truncate log to tail
                log.TruncateUntil(log.TailAddress);
                log.Commit(true);
                ClassicAssert.AreEqual(log.TailAddress, log.BeginAddress);

                // Wait for allocator to realize the new BeginAddress
                // Needed as this is done post-commit
                while (log.AllocatorBeginAddress < log.TailAddress)
                    _ = Thread.Yield();

                // Iterator will skip ahead to tail
                next = iter.GetNext(out result, out _, out _);
                ClassicAssert.IsFalse(next);

                // WaitAsync should not complete, as we are at end of iteration
                var tcs = new CancellationTokenSource();
                var task = iter.WaitAsync(tcs.Token);
                ClassicAssert.IsFalse(task.IsCompleted);
                tcs.Cancel();
                try
                {
                    _ = task.GetAwaiter().GetResult();
                }
                catch { }
            }
        }


        internal class TestConsumer : ILogEntryConsumer
        {
            internal int currentEntry = 0;

            public unsafe void Consume(byte* payloadPtr, int payloadLength, long currentAddress, long nextAddress, bool isProtected)
            {
                if (currentEntry < entryLength)
                {
                    // Span Batch only added first entry several times so have separate verification
                    ClassicAssert.AreEqual((byte)entryFlag, *(payloadPtr + currentEntry));
                    currentEntry++;
                }
            }
        }
        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanConsumerTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanDefault" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Basic default scan from start to end 
            // Indirectly used in other tests, but good to have the basic test here for completeness

            // Read the log - Look for the flag so know each entry is unique
            var consumer = new TestConsumer();
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress))
            {
                while (iter.TryConsumeNext(consumer)) { }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, consumer.currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        public void ScanNoDefaultTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Test where all params are set just to make sure handles it ok

            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanNoDefault" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Read the log - Look for the flag so know each entry is unique
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress, recover: true, scanBufferingMode: DiskScanBufferingMode.DoublePageBuffering, scanUncommitted: false))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanByNameTest([Values] TestUtils.TestDeviceType deviceType)
        {
            //You can persist iterators(or more precisely, their CompletedUntilAddress) as part of a commit by simply naming them during their creation. 

            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanByName" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Read the log - Look for the flag so know each entry is unique
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress, recover: true))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanWithoutRecoverTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // You may also force an iterator to start at the specified begin address, i.e., without recovering: recover parameter = false

            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanWithoutRecover" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Read the log 
            int currentEntry = 9;   // since starting at specified address of 1000, need to set current entry as 9 so verification starts at proper spot
            using (var iter = log.Scan(1000, LogAddress.MaxValidAddress, recover: false))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanBufferingModeDoublePageTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Same as default, but do it just to make sure have test in case default changes

            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanDoublePage" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Read the log - Look for the flag so know each entry is unique
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress, scanBufferingMode: DiskScanBufferingMode.DoublePageBuffering))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanBufferingModeSinglePageTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanSinglePage" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateLog(log);

            // Read the log - Look for the flag so know each entry is unique
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress, scanBufferingMode: DiskScanBufferingMode.SinglePageBuffering))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanUncommittedTest([Values] TestUtils.TestDeviceType deviceType)
        {
            // Create log and device here (not in setup) because using DeviceType Enum which can't be used in Setup
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScan" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            PopulateUncommittedLog(log);

            // Setting scanUnCommitted to true is actual test here.
            // Read the log - Look for the flag so know each entry is unique and still reads uncommitted
            int currentEntry = 0;
            using (var iter = log.Scan(0, LogAddress.MaxValidAddress, scanUncommitted: true))
            {
                while (iter.GetNext(out byte[] result, out _, out _))
                {
                    if (currentEntry < entryLength)
                    {
                        // Span Batch only added first entry several times so have separate verification
                        ClassicAssert.AreEqual((byte)entryFlag, result[currentEntry]);
                        currentEntry++;
                    }
                }
            }

            // Make sure expected length is same as current - also makes sure that data verification was not skipped
            ClassicAssert.AreEqual(entryLength, currentEntry);
        }

        // Regression test: a scanUncommitted iterator that is parked at the tail must terminate (observe
        // Ended) once the log is completed via CompleteLog, rather than waiting forever.
        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public async Task ScanUncommittedEndsOnCompleteLogTest([Values] TestUtils.TestDeviceType deviceType)
        {
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanComplete" + deviceType.ToString() + ".log");
            device = TestUtils.CreateTestDevice(deviceType, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });

            const int producedEntries = 5;
            byte[] buffer = new byte[entryLength];
            for (int i = 0; i < entryLength; i++)
                buffer[i] = (byte)i;

            // Producer: enqueue a few entries with delays so the consumer drains to the tail and parks in
            // WaitAsync before the log is completed, then complete the log.
            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < producedEntries; i++)
                {
                    _ = await log.EnqueueAsync(buffer).ConfigureAwait(false);
                    await Task.Delay(50).ConfigureAwait(false);
                }
                log.CompleteLog();
            });

            // Consumer: mirror the documented scanUncommitted usage that checks Ended for completion.
            var consumer = Task.Run(async () =>
            {
                int count = 0;
                using var iter = log.Scan(log.BeginAddress, LogAddress.MaxValidAddress, scanUncommitted: true);
                while (true)
                {
                    while (!iter.GetNext(out _, out _, out _))
                    {
                        if (iter.Ended)
                            return count;
                        _ = await iter.WaitAsync().ConfigureAwait(false);
                    }
                    count++;
                }
            });

            _ = await Task.WhenAny(Task.WhenAll(producer, consumer), Task.Delay(30000)).ConfigureAwait(false);
            ClassicAssert.AreEqual(TaskStatus.RanToCompletion, consumer.Status, "scanUncommitted iterator did not terminate after CompleteLog");
            ClassicAssert.AreEqual(producedEntries, await consumer.ConfigureAwait(false));
        }

        // Regression test: TsavoriteLog.Initialize rewinds the log, so it must also rewind the cached SafeTailAddress. A replica that
        // re-attaches to a primary rewinds its AOF this way. If SafeTailAddress stays at its pre-rewind (higher) value, a
        // scanUncommitted iterator that has caught up to the real tail believes the unwritten space below the stale SafeTailAddress is
        // readable, reads a zero length there, treats it as end-of-page padding, and skips to the next page, permanently missing
        // every entry that is subsequently appended to the current page.
        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void ScanUncommittedAfterInitializeDoesNotSkipPageTest()
        {
            string filename = Path.Join(TestUtils.MethodTestDir, "LogScanInitialize.log");
            device = TestUtils.CreateTestDevice(TestUtils.TestDeviceType.LocalMemory, filename);
            log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, PageSizeBits = 12, MemorySizeBits = 14, SegmentSizeBits = 22, LogCommitDir = TestUtils.MethodTestDir });
            const int pageSize = 1 << 12;
            var buffer = new byte[entryLength];

            // Fill part of the first page and publish the safe tail, as recovery (or earlier use) of a log does.
            for (var i = 0; i < 10; i++)
                _ = log.Enqueue(buffer);
            var staleSafeTail = log.RefreshSafeTailAddress();
            ClassicAssert.Greater(staleSafeTail, log.BeginAddress + 2 * entryLength);

            // Rewind the log to its beginning, as a replica does when it (re-)attaches.
            var begin = log.BeginAddress;
            log.Initialize(begin, begin);
            ClassicAssert.AreEqual(begin, log.TailAddress);
            ClassicAssert.LessOrEqual(log.SafeTailAddress, log.TailAddress, "SafeTailAddress must not be ahead of the log's tail after Initialize");

            using var iter = log.Scan(begin, LogAddress.MaxValidAddress, scanUncommitted: true);

            // Append one entry and consume it, so the iterator is at the tail, still below the stale SafeTailAddress.
            _ = log.Enqueue(buffer);
            ClassicAssert.IsTrue(iter.GetNext(out _, out _, out var firstAddress));
            ClassicAssert.Less(firstAddress, pageSize);
            ClassicAssert.IsFalse(iter.GetNext(out _, out _, out _), "no entry has been appended after the first");

            // The next entry is appended on the same page; the iterator must return it rather than having skipped to the next page.
            _ = log.Enqueue(buffer);
            ClassicAssert.IsTrue(iter.GetNext(out _, out _, out var secondAddress), "iterator skipped entries on the current page");
            ClassicAssert.Less(secondAddress, pageSize);
        }
    }
}