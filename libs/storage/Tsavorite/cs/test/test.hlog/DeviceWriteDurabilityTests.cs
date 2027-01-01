// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using NUnit.Framework;
using NUnit.Framework.Legacy;
using Tsavorite.core;

namespace Tsavorite.test
{
    /// <summary>
    /// A completed device write is what a log commit or checkpoint reports as durable. On Linux that holds only if the segment
    /// file is open with O_DSYNC (or O_SYNC, which includes it): O_DIRECT leaves the block allocation and file size in memory,
    /// so a power failure can lose the write. A test cannot cut the power, so these read the flags the kernel holds for the
    /// open file, from /proc/self/fdinfo.
    /// </summary>
    [TestFixture]
    internal class DeviceWriteDurabilityTests : TestBase
    {
        // Same value on x64 and arm64. O_SYNC is this bit plus another.
        private const int O_DSYNC = 0x1000;
        private const int O_ACCMODE = 0x3;

        [SetUp]
        public void Setup()
        {
            if (!OperatingSystem.IsLinux())
                Assert.Ignore("Reads open-file flags from /proc");
            TestUtils.DeleteDirectory(TestUtils.MethodTestDir, wait: true);
        }

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void CommittedLogIsWrittenThrough(
            [Values(DeviceType.Native, DeviceType.RandomAccess, DeviceType.FileStream)] DeviceType deviceType)
            => AssertWriteThrough(deviceType, NativeStorageDevice.IoBackend.Libaio, deleteOnClose: false, expected: true);

        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void CommittedLogIsWrittenThroughWithUring()
        {
            if (!NativeStorageDevice.GetAvailableBackends().uringAvailable)
                Assert.Ignore("io_uring does not work on this host");
            AssertWriteThrough(DeviceType.Native, NativeStorageDevice.IoBackend.Uring, deleteOnClose: false, expected: true);
        }

        /// <summary>A file that is deleted on close is never recovered from, so it does not pay for durability.</summary>
        [Test]
        [Category("TsavoriteLog")]
        [Category("Smoke")]
        public void DeleteOnCloseLogIsNotWrittenThrough()
            => AssertWriteThrough(DeviceType.Native, NativeStorageDevice.IoBackend.Libaio, deleteOnClose: true, expected: false);

        private static void AssertWriteThrough(DeviceType deviceType, NativeStorageDevice.IoBackend ioBackend, bool deleteOnClose, bool expected)
        {
            var path = Path.Join(TestUtils.MethodTestDir, "durability.log");
            using var device = Devices.CreateLogDevice(path, deviceType, deleteOnClose: deleteOnClose,
                nativeDeviceOptions: new NativeDeviceOptions { IoBackend = ioBackend });
            using var log = new TsavoriteLog(new TsavoriteLogSettings { LogDevice = device, LogCommitDir = TestUtils.MethodTestDir, PageSizeBits = 12, MemorySizeBits = 14 });

            _ = log.Enqueue(new byte[100]);
            log.Commit(spinWait: true);

            var flags = GetWritableOpenFlags(path);
            ClassicAssert.IsNotEmpty(flags, $"no file open for writing under {path}");
            foreach (var flag in flags)
                ClassicAssert.AreEqual(expected, (flag & O_DSYNC) != 0, $"{deviceType}: open flags 0{Convert.ToString(flag, 8)}");
        }

        /// <summary>The open(2) flags of every descriptor of this process that can write a file whose path starts with <paramref name="path"/>.</summary>
        private static List<int> GetWritableOpenFlags(string path)
        {
            List<int> result = [];
            foreach (var fd in Directory.GetFileSystemEntries("/proc/self/fd"))
            {
                try
                {
                    if (new FileInfo(fd).LinkTarget?.StartsWith(path, StringComparison.Ordinal) != true)
                        continue;
                    foreach (var line in File.ReadLines($"/proc/self/fdinfo/{Path.GetFileName(fd)}"))
                    {
                        if (!line.StartsWith("flags:", StringComparison.Ordinal))
                            continue;
                        var flags = Convert.ToInt32(line["flags:".Length..].Trim(), 8);
                        if ((flags & O_ACCMODE) != 0)
                            result.Add(flags);
                    }
                }
                catch (IOException)
                {
                    // Another thread closed the descriptor after it was listed
                }
            }
            return result;
        }
    }
}