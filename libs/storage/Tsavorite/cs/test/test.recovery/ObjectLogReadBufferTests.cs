// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading.Tasks;
using NUnit.Framework;
using Tsavorite.core;

namespace Tsavorite.test.recovery.objects
{
    /// <summary>
    /// The buffers <see cref="CircularDiskReadBuffer"/> reads object-log bytes into. A buffer's read callback records the number of bytes read before
    /// it completes the read, so a buffer is consumed only once its read has completed; otherwise its consumer can finish with it, and release it,
    /// while the callback is still running.
    /// </summary>
    [TestFixture]
    public class ObjectLogReadBufferTests : TestBase
    {
        const int SegmentSizeBits = LogSettings.kMinObjectLogSegmentSizeBits;

        [TearDown]
        public void TearDown() => TestUtils.OnTearDown();

        [Test]
        [Category(TestUtils.TsavoriteKVTestCategory)]
        public void BufferIsNotConsumedBeforeItsReadCompletes()
        {
            using var device = new GatedCompletionDevice(new NullDevice()) { Gate = true };
            var sectorSize = (int)device.SectorSize;
            var bufferPool = new SectorAlignedBufferPool(1, sectorSize);
            try
            {
                using var readBuffers = new CircularDiskReadBuffer(bufferPool, bufferSize: 4 * sectorSize, numBuffers: 2, device, logger: null);
                var position = new ObjectLogFilePositionInfo(0, SegmentSizeBits);
                readBuffers.OnBeginReadRecords(position, totalLength: (ulong)sectorSize);
                device.WaitForPending(1, TimeSpan.FromSeconds(30));

                // Put the buffer in the state its read callback leaves it in between recording the bytes read and completing the read.
                var buffer = readBuffers.GetCurrentBuffer();
                Assert.That(buffer.TryRetireRead(), Is.True);
                buffer.endPosition += sectorSize;

                var begin = Task.Run(() => readBuffers.OnBeginRecord(position));
                Assert.That(begin.Wait(TimeSpan.FromSeconds(1)), Is.False, "The buffer was consumed before its read completed");

                _ = buffer.countdownEvent.Signal();
                Assert.That(begin.Wait(TimeSpan.FromSeconds(30)), Is.True, "The buffer was not consumed once its read completed");
                Assert.That(begin.Result, Is.True);
            }
            finally
            {
                bufferPool.Free();
            }
        }
    }
}