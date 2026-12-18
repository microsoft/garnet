// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading.Tasks;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Tsavorite.test
{
    /// <summary>
    /// A commit record cut short by a crash is followed by zeros, since a log segment is zero-filled before it is written. The
    /// zeros read as a record with no addresses, no commit number and no cookie, whose checksum, the XOR of those fields, is
    /// zero too, so only the fields themselves can tell it from a real commit.
    /// </summary>
    [TestFixture]
    internal class LogTornCommitRecordTests : TsavoriteLogTestBase
    {
        [SetUp]
        public void Setup() => BaseSetup(false);

        [TearDown]
        public void TearDown() => BaseTearDown();

        /// <summary>
        /// The bytes a commit record with no cookie begins with, as the issue reported them: a length of -40 and version 1
        /// </summary>
        private static readonly byte[] IssueBytes = [0xd8, 0xff, 0xff, 0xff, 0x01, 0x00, 0x00, 0x00];

        [Test]
        [Category("TsavoriteLog")]
        public void InitializeRejectsACommitRecordCutOffAfterItsVersion()
        {
            var info = new TsavoriteLogRecoveryInfo { BeginAddress = 64, UntilAddress = 4096, CommitNum = 7, Cookie = [1, 2, 3] };

            // Version 1 and then zeros: the record's checksum, addresses and commit number are all zero
            var torn = new byte[40];
            IssueBytes.AsSpan(4).CopyTo(torn);
            _ = Assert.Throws<TsavoriteException>(() => info.Initialize(torn));

            // Nothing is changed when Initialize throws
            ClassicAssert.AreEqual(64, info.BeginAddress);
            ClassicAssert.AreEqual(4096, info.UntilAddress);
            ClassicAssert.AreEqual(7, info.CommitNum);
            Assert.That(info.Cookie, Is.EqualTo(new byte[] { 1, 2, 3 }));
        }

        /// <summary>
        /// Recovery from the start of the log must stop at a torn commit record and keep the last whole commit, wherever the record
        /// was cut. A record is 4 bytes of length then 40 of body: version, checksum, begin, until, commit number, cookie length.
        /// </summary>
        [Test]
        [Category("TsavoriteLog")]
        public async Task FastCommitRecoveryKeepsTheLastCommitWhenTheNextRecordIsTorn([Values(4, 8, 12, 20, 28, 36, 40, 43)] int keptBytes)
        {
            var filename = Path.Join(TestUtils.MethodTestDir, "torn.log");
            var segment = filename + ".0";

            long lastCommitAddress = 0;
            var cookie = new byte[100];
            Array.Fill(cookie, (byte)0x5A);
            long beginAddress;

            device = Devices.CreateLogDevice(filename, deleteOnClose: false);
            var logSettings = new TsavoriteLogSettings
            {
                LogDevice = device,
                LogCommitManager = manager,
                FastCommitMode = true,
                TryRecoverLatest = false,
                SegmentSizeBits = 26
            };
            log = new TsavoriteLog(logSettings);
            beginAddress = log.BeginAddress;
            for (var commitNum = 1; commitNum <= 3; commitNum++)
            {
                for (var i = 0; i < 10; i++)
                    _ = log.Enqueue(entry);
                ClassicAssert.IsTrue(log.CommitStrongly(out lastCommitAddress, out _, true, cookie, commitNum));
            }
            log.Dispose();
            log = null;
            device.Dispose();
            device = null;

            // Append the start of a fourth commit record where the last record ends. Records are 4-byte aligned.
            var image = File.ReadAllBytes(segment);
            var end = (image.AsSpan().LastIndexOfAnyExcept((byte)0) + 4) & ~3;
            var next = new TsavoriteLogRecoveryInfo { BeginAddress = beginAddress, UntilAddress = lastCommitAddress + 1000, CommitNum = 4 }.ToByteArray();
            Assert.That(next, Has.Length.EqualTo(40));
            var record = new byte[4 + next.Length];
            BinaryPrimitives.WriteInt32LittleEndian(record, -next.Length);
            next.CopyTo(record, 4);
            if (keptBytes == 8)
                Assert.That(record.AsSpan(0, 8).SequenceEqual(IssueBytes), Is.True, "the cut after the version is the issue's record");
            record.AsSpan(0, keptBytes).CopyTo(image.AsSpan(end));
            File.WriteAllBytes(segment, image);

            // Without commit-metadata files, the recovery scan starts at the beginning of the log
            manager.RemoveAllCommits();

            device = Devices.CreateLogDevice(filename, deleteOnClose: false);
            logSettings.LogDevice = device;
            var recoveredLog = new TsavoriteLog(logSettings);
            try
            {
                await recoveredLog.RecoverAsync().ConfigureAwait(false);
                ClassicAssert.AreEqual(lastCommitAddress, recoveredLog.TailAddress);
                ClassicAssert.AreEqual(lastCommitAddress, recoveredLog.CommittedUntilAddress);
                Assert.That(recoveredLog.RecoveredCookie, Is.EqualTo(cookie));
            }
            finally
            {
                recoveredLog.Dispose();
            }
        }
    }
}