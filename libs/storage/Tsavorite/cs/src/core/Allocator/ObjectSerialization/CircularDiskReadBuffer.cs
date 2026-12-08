// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
#pragma warning disable IDE0065 // Misplaced using directive
    using static Utility;

    /// <summary>
    /// This class drives object-deserialization reading from the disk. It has multiple buffers and reads buffers ahead of the current one
    /// ahead while deserialization logic is running.</summary>
    public class CircularDiskReadBuffer : IDisposable
    {
        internal readonly SectorAlignedBufferPool bufferPool;
        internal readonly int bufferSize;
        internal readonly IDevice objectLogDevice;
        internal readonly ILogger logger;

        DiskReadBuffer[] buffers;
        int currentIndex;

        bool disposed;

        /// <summary>Device address to do the next read from (segment and offset); set at the start of a record by <see cref="ObjectLogReader{TStoreFunctions}"/>
        /// and incremented with each buffer read; all of these should be aligned to sector size, so this address remains sector-aligned.</summary>
        internal ObjectLogFilePositionInfo nextFileReadPosition;

        /// <summary>Track the remaining length to be read for one or more records for Object values, and we can also read some or all of Overflow values into the buffer.</summary>
        ulong unreadLengthRemaining;

        internal CircularDiskReadBuffer(SectorAlignedBufferPool bufferPool, int bufferSize, int numBuffers, IDevice objectLogDevice, ILogger logger)
        {
            this.bufferPool = bufferPool;
            this.bufferSize = bufferSize;
            this.objectLogDevice = objectLogDevice;
            this.logger = logger;

            buffers = new DiskReadBuffer[numBuffers];
            currentIndex = 0;
        }

        internal DiskReadBuffer GetCurrentBuffer()
        {
            if (disposed)
                throw new ObjectDisposedException(nameof(CircularDiskReadBuffer));
            return buffers[currentIndex];
        }

        int GetNextBufferIndex(int curIndex)
        {
            var index = curIndex + 1;
            return index >= buffers.Length ? 0 : index;
        }

        private DiskReadBuffer CreateBuffer(int bufferIndex)
        {
            DiskReadBuffer buffer = new(bufferPool.Get(bufferSize), objectLogDevice, logger);
            buffers[bufferIndex] = buffer;
            return buffer;
        }

        /// <summary>
        /// Prepare the <see cref="DiskReadBuffer"/> and local variables to read the next buffer (or as much of it as we need) and issue the read.
        /// This is called by OnBeginReadRecords and when we are leaving a buffer with more data, to fill that buffer so it is available when we
        /// wrap around to it again. For both of these, we do not have to worry that there is pending IO in the buffer.
        /// </summary>
        /// <param name="bufferIndex">The index into <see cref="buffers"/> of the <see cref="DiskReadBuffer"/> that will do the reading</param>
        /// <param name="unalignedReadStartPosition">The "actual" read start position in the buffer (relative to start of buffer), which will
        ///     become the "current position" of the buffer</param>
        private void DoReadBuffer(int bufferIndex, int unalignedReadStartPosition)
        {
            var buffer = buffers[bufferIndex];
            if (buffer is null)
                buffer = CreateBuffer(bufferIndex);
            else
            {
                Debug.Assert(buffer.countdownEvent.CurrentCount == 0, $"Unexpected countdownEvent.CurrentCount ({buffer.countdownEvent.CurrentCount}) when preparing to read into buffer");
                buffer.Initialize();
            }

            var alignedReadStartPosition = RoundDown(unalignedReadStartPosition, (int)objectLogDevice.SectorSize);
            var bufferStartPosition = unalignedReadStartPosition - alignedReadStartPosition;

            // See how much to read. We have two limits: the total size requested for this ReadAsync operation, and the segment size.
            var unalignedReadLength = bufferSize - alignedReadStartPosition;
            if ((ulong)unalignedReadLength > unreadLengthRemaining)
                unalignedReadLength = (int)unreadLengthRemaining;

            Debug.Assert(IsAligned(nextFileReadPosition.Offset, (int)objectLogDevice.SectorSize), $"filePosition.Offset ({nextFileReadPosition.Offset}) is not sector-aligned");
            var segmentIsComplete = false;
            if (nextFileReadPosition.Offset + (ulong)unalignedReadLength >= nextFileReadPosition.SegmentSize)
            {
                unalignedReadLength = (int)(nextFileReadPosition.SegmentSize - nextFileReadPosition.Offset);
                Debug.Assert(IsAligned(unalignedReadLength, (int)objectLogDevice.SectorSize), $"unalignedReadLength ({unalignedReadLength}) is not sector-aligned at segment end");
                segmentIsComplete = true;
            }

            // We may not have had a sector-aligned amount of remaining unread data.
            var alignedReadLength = RoundUp(unalignedReadLength, (int)objectLogDevice.SectorSize);
            buffer.ReadFromDevice(nextFileReadPosition, bufferStartPosition, (uint)alignedReadLength, ReadFromDeviceCallback);

            // Advance the filePosition. This used aligned read length so may advance it past end of record but that's OK because
            // filePosition is for the "read buffer-sized chunks" logic while data transfer via Read() uses buffer.currentPosition.
            // Note: If segmentIsComplete, this increment results in nextFileReadPosition.Offset == SegmentSize, which will mask off to a 0.
            nextFileReadPosition.Offset += (uint)alignedReadLength;

            Debug.Assert(nextFileReadPosition.Offset <= nextFileReadPosition.SegmentSize, $"filePosition.Offset ({nextFileReadPosition.Offset}) must be <= filePosition.SegmentSize ({nextFileReadPosition.SegmentSize})");
            if (segmentIsComplete)
                nextFileReadPosition.AdvanceToNextSegment();

            unreadLengthRemaining -= (uint)unalignedReadLength;
        }

        /// <summary>
        /// Called when one or more records are to be read via ReadAsync.
        /// </summary>
        /// <param name="startFilePosition">The initial file position to read</param>
        /// <param name="totalLength">The cumulative length of all object-log entries for the span of records to be read. We read ahead for all record
        ///     in the ReadAsync call. It is 0 if no record in the span has object-log bytes, such as one whose value object was null when it was flushed.</param>
        internal void OnBeginReadRecords(ObjectLogFilePositionInfo startFilePosition, ulong totalLength)
        {
            if (disposed)
                throw new ObjectDisposedException(nameof(CircularDiskReadBuffer));

            nextFileReadPosition = startFilePosition;
            unreadLengthRemaining = totalLength;

            // Initialize all buffers
            for (var ii = 0; ii < buffers.Length; ii++)
                buffers[ii]?.Initialize();
            currentIndex = 0;

            // With no object bytes there is nothing to read; the sector-aligning read below would read only the bytes before the start position, and
            // no record would wait for it.
            if (totalLength == 0)
                return;

            // Do an initial read to fill the buffers, at least as much as we have. Again, totalLength applies to all records in the ReadAsync range,
            // whether one or many. First align the initial read. recordStartPosition is the padding between rounded-down-to-align-readStart and recordStart.
            var alignedReadPosition = RoundDown(nextFileReadPosition.Offset, (int)objectLogDevice.SectorSize);
            var recordStartPosition = (int)(nextFileReadPosition.Offset - alignedReadPosition);
            unreadLengthRemaining += (uint)recordStartPosition;
            nextFileReadPosition.Offset -= (uint)recordStartPosition;

            // Load all the buffers as long as we have more unread data. Leave currentIndex at 0.
            for (var ii = 0; ii < buffers.Length; ii++)
            {
                if (unreadLengthRemaining == 0)
                    break;
                DoReadBuffer(ii, recordStartPosition);
                recordStartPosition = 0;  // After the first read, subsequent reads start on an aligned address
            }
        }

        /// <summary>
        /// Called when one or more records with Objects have been read and via ReadAsync, e.g. being processed by AsyncReadPageWithObjectsCallback,
        /// and we have completed reading and deserializing those objects.
        /// </summary>
        internal void OnEndReadRecords()
        {
            for (var ii = 0; ii < buffers.Length; ii++)
            {
                Debug.Assert(buffers[ii] is null || !buffers[ii].HasInFlightRead, $"All reads should have been completed by OnEndReadRecords()");
            }
        }

        /// <summary>
        /// Waits for the reads issued into the buffers to complete. Reading can stop before the end of the range, such as when an object fails to
        /// deserialize or a read fails to submit, leaving reads that were issued ahead in flight; the buffers must not be released or reused until those
        /// complete. Whoever stops reading early calls this at that point, before it releases the buffers or hands them back for reuse.
        /// </summary>
        internal void WaitForInFlightReads()
        {
            for (var ii = 0; ii < buffers.Length; ii++)
                buffers[ii]?.countdownEvent.Wait();
        }

        internal bool OnBeginRecord(ObjectLogFilePositionInfo recordFilePosition)
        {
            var buffer = buffers[currentIndex] ?? throw new TsavoriteException($"Internal error in read buffer sequencing; empty buffer[{currentIndex}] encountered with unreadLengthRemaining {unreadLengthRemaining}");

            // A record's objects start at or after the current position, never before it. Each partial flush ends with a sector-aligning write, so a record
            // written by a later flush starts up to a sector further on. A record that is not read leaves a larger gap: recovery's undo of the checkpoint's
            // v+1 records invalidates them but leaves their objects in place, and the record after them can follow those objects. The read covers the whole
            // range from the first record read to the end of the last one, so skip forward to the record, across buffers and segments if the gap spans them.
            if (!buffer.WaitForDataAvailable())
                return false;

            while (true)
            {
                var bufferFilePosition = buffer.GetCurrentFilePosition();
                Debug.Assert(recordFilePosition.word >= bufferFilePosition.word, $"Record file position ({recordFilePosition}) should be >= ongoing position {bufferFilePosition}");
                var increment = recordFilePosition - bufferFilePosition;

                // The record starts in this buffer, or further on; a record that starts exactly at the end of this buffer starts the next one.
                if (increment < (ulong)(buffer.endPosition - buffer.currentPosition))
                {
                    buffer.currentPosition += (int)increment;
                    break;
                }

                if (!MoveToNextBuffer(out buffer))
                    break;
            }
            return true;
        }

        /// <summary>
        /// Begin the deserialization process for a single record.
        /// </summary>
        internal void OnBeginDeserialize()
        {
            // Currently nothing
        }

        /// <summary>
        /// Move to the next buffer and see if it has data.
        /// </summary>
        /// <param name="nextBuffer">The next buffer</param>
        /// <returns></returns>
        internal bool MoveToNextBuffer(out DiskReadBuffer nextBuffer)
        {
            // If we have more data to read, "backfill" this buffer with a read before departing it, else initialize it.
            if (unreadLengthRemaining > 0)
                DoReadBuffer(currentIndex, unalignedReadStartPosition: 0);
            else
                buffers[currentIndex].Initialize();

            // Move to the next buffer and wait for any in-flight read to complete. If there is no pending IO and the buffer is
            // empty, we are done with this read op.
            currentIndex = GetNextBufferIndex(currentIndex);
            nextBuffer = buffers[currentIndex];
            if (nextBuffer is not null && nextBuffer.WaitForDataAvailable())
                return true;

            Debug.Assert(unreadLengthRemaining == 0, $"unreadLengthRemaining ({unreadLengthRemaining}) was not 0 when WaitForDataAvailable returned false");
            return false;
        }

        internal void ReadFromDeviceCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            if (errorCode != 0)
            {
                if (ioException is null)
                    logger?.LogError($"{nameof(ReadFromDeviceCallback)} error: {{errorCode}}", errorCode);
                else
                    logger?.LogError($"{nameof(ReadFromDeviceCallback)} error: {{exception}}", Utility.GetCallbackExceptionDetail(ioException));
            }

            // Finish setting up the buffer, unless the failure to submit the read has already retired it.
            var buffer = (DiskReadBuffer)context;
            if (!buffer.TryRetireRead())
                return;

            buffer.endPosition += (int)numBytes;
            if (buffer.endPosition == 0)
                Debug.Assert(buffer.currentPosition == 0, $"buffer.currentPosition ({buffer.currentPosition}) must be 0 if buffer.endPosition ({buffer.endPosition}) is 0");
            else
                Debug.Assert(buffer.endPosition > buffer.currentPosition, $"buffer.endPosition ({buffer.endPosition}) must be >= buffer.currentPosition ({buffer.currentPosition})");

            // Signal the buffer's event to indicate the data is available.
            _ = buffer.countdownEvent.Signal();
        }

        /// <summary>
        /// Releases the buffers. No read may be in flight into them: whoever stops reading before the end of the range drains them first (see
        /// <see cref="WaitForInFlightReads"/>), because buffers are also reused without being disposed, so draining here alone would not suffice.
        /// </summary>
        public void Dispose()
        {
            disposed = true;

            // Atomic swap to avoid clearing twice.
            var localBuffers = Interlocked.Exchange(ref buffers, null);
            if (localBuffers == null)
                return;

            for (var ii = 0; ii < localBuffers.Length; ii++)
            {
                Debug.Assert(localBuffers[ii] is null || !localBuffers[ii].HasInFlightRead, "A read buffer must not be released while a read into it is in flight");
                localBuffers[ii]?.Dispose();
            }

            // Restore the now-cleared buffers array.
            //buffers = localBuffers;
        }

        /// <inheritdoc/>
        public override string ToString()
            => $"currIdx {currentIndex}; bufSize {bufferSize}; filePosition {nextFileReadPosition}; SecSize {(int)objectLogDevice.SectorSize}";
    }
}