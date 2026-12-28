// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed partial class MigrateSession : IDisposable
    {
        private unsafe ValueTask<bool> WriteOrSendRecordAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, PinnedSpanByte namespaceBytes, PinnedSpanByte key, ref VectorInput input, ref VectorOutput output, out GarnetStatus status)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            var localServerSession = operation.LocalSession;
            // Must initialize this here because we use the network buffer as output.
            if (gcs.NeedsInitialization)
                SetMigrateHeader(gcs);

            // Read the value for the key. This will populate output with the entire serialized record.
            // Migrated elements are deleted from this node afterwards, so do not copy them to the log tail.
            var readOptions = new ReadOptions { CopyOptions = ReadCopyOptions.None };
            var storeStatus = localServerSession.VectorBasicContext.Read(new VectorElementKey(namespaceBytes.ReadOnlySpan, key.ReadOnlySpan), ref input, ref output, ref readOptions);

            if (storeStatus.IsPending)
            {
                CompletePending(ref storeStatus, ref output, ref localServerSession.VectorBasicContext);
            }

            if (storeStatus.Found)
            {
                status = GarnetStatus.OK;
            }
            else if (storeStatus.IsWrongType)
            {
                status = GarnetStatus.WRONGTYPE;
            }
            else
            {
                status = GarnetStatus.NOTFOUND;
            }

            // Skip (but do not fail) if key NOTFOUND, WRONGTYPE, BADSTATE, etc.
            if (status != GarnetStatus.OK)
            {
                return new(true);
            }

            // Map up any namespaces as needed
            VectorManager.UpdateMigratedElementNamespaces(_namespaceMap, ref input, ref output);

            fixed (byte* ptr = output.SpanByteAndMemory.Span)
            {
                return WriteOrSendRecordSpanAsync(operation, MigrationRecordSpanType.VectorSetElement, new(ptr, output.SpanByteAndMemory.Span.Length));
            }

            // Complete reads that go pending
            static void CompletePending(ref Status status, ref VectorOutput output, ref VectorBasicContext ctx)
            {
                _ = ctx.CompletePendingWithOutputs(out var completedOutputs, wait: true);
                var more = completedOutputs.Next();
                Debug.Assert(more);
                status = completedOutputs.Current.Status;
                output = completedOutputs.Current.Output;
                Debug.Assert(!completedOutputs.Next());
                completedOutputs.Dispose();
            }
        }

        // Reusable per-record scratch for the accumulator send path (one record is fully sent before the next begins).
        readonly List<ReadOnlyMemory<byte>> sendPieces = [];
        byte[] sendAssembleBuffer = [];

        // Reusable 4-byte length prefixes for the overflow key/value on the chunked send path (safe to reuse: one record is fully
        // sent before the next begins).
        readonly byte[] chunkedKeyLengthPrefix = new byte[sizeof(int)];
        readonly byte[] chunkedValueLengthPrefix = new byte[sizeof(int)];

        private unsafe ValueTask<bool> WriteOrSendRecordAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, PinnedSpanByte key, ref UnifiedInput input, ref UnifiedOutput output, out GarnetStatus status)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            var localServerSession = operation.LocalSession;
            // Must initialize this here because we use the network buffer as output.
            if (gcs.NeedsInitialization)
                SetMigrateHeader(gcs);

            // Retain the reusable heap owner for records that cannot use the borrowed destination.
            var destination = gcs.GetRecordSerializationBuffer();
            output.SpanByteAndMemory.SpanByte = destination;
            try
            {
                // Pending reads complete synchronously before this borrowed buffer can be sent or recycled.
                // Migration deletes the source records, so reads must not copy them to the log tail or read cache.
                var readOptions = new ReadOptions { CopyOptions = ReadCopyOptions.None };
                status = localServerSession.BasicGarnetApi.Read_UnifiedStore(key, ref input, ref output, ref readOptions);
                if (status != GarnetStatus.OK)
                    return new(true);

                var acc = output.Accumulator;

                if (transferOption == TransferOption.SLOTS)
                {
                    if (acc.RecordType == VectorManager.RecordType)
                    {
                        operation.EncounteredVectorSet(key.ToArray(), acc.VectorIndexValue, acc.VectorIndexExpiration);
                        ProtectDeferredKey(key.ReadOnlySpan);
                        return new(true);
                    }
                    if (acc.RecordType == RangeIndexManager.RangeIndexRecordType)
                    {
                        operation.AddRangeIndexKey(key.ToArray());
                        return new(true);
                    }
                }

                if (output.SpanByteAndMemory.IsSpanByte)
                {
                    gcs.CommitRecordSpan(destination, acc.InlineLength, MigrationRecordSpanType.LogRecord);
                    return new(true);
                }

                // Fully-inline fallback: send the owned record whole, or chunk it if it exceeds a send buffer.
                if (acc.IsEmpty)
                {
                    if (acc.InlineLength <= NetworkBufferSettings.MaxSendBufferContentSize)
                    {
                        fixed (byte* ptr = output.SpanByteAndMemory.Span)
                            return WriteOrSendRecordSpanAsync(operation, MigrationRecordSpanType.LogRecord, new ReadOnlySpan<byte>(ptr, acc.InlineLength));
                    }
                    return WriteOrSendChunkedRecordAsync(operation, output.SpanByteAndMemory.Memory.Memory[..acc.InlineLength]);
                }

                return WriteOrSendAccumulatedRecordAsync(operation, output.SpanByteAndMemory.Memory.Memory[..acc.InlineLength], acc);
            }
            finally
            {
                if (output.SpanByteAndMemory.IsSpanByte)
                {
                    output.SpanByteAndMemory.ConvertToHeap();
                    output.SpanByteAndMemory.Length = 0;
                }
            }
        }

        /// <summary>
        /// Assemble a non-inline record from its captured pieces (inline portion + overflow key + overflow value or object value
        /// chunks) and send it: whole (type <see cref="MigrationRecordSpanType.LogRecord"/>) if it fits a send buffer, else as a
        /// sequence of <see cref="MigrationRecordSpanType.ChunkedLogRecord"/> chunks (continuation flag set until the record's
        /// final byte). Each overflow key/value is preceded by its 4-byte little-endian length; an object value is streamed with no
        /// prefix (its length is derived by the receiver). The concatenated pieces form exactly the stream the receiver reassembles.
        /// </summary>
        private async ValueTask<bool> WriteOrSendAccumulatedRecordAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, ReadOnlyMemory<byte> inline, MigrationChunkWriterAccumulator acc)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            var maxChunk = NetworkBufferSettings.MaxSendBufferContentSize;
            // Each overflow key/value carries a 4-byte length prefix; an object value is the tail with no prefix.
            var keyPrefixLen = acc.HasKey ? sizeof(int) : 0;
            var valuePrefixLen = acc.HasValueOverflow ? sizeof(int) : 0;
            var total = inline.Length + keyPrefixLen + acc.KeyLength + valuePrefixLen + acc.ValueLength;

            // A record whose whole serialized form fits one send buffer is sent as a single LogRecord, including an object value:
            // its object bytes are the tail of the image, so the receiver derives the object length from the record span. A larger
            // record is streamed as ChunkedLogRecord chunks.
            if (total <= maxChunk)
            {
                // Small enough for one send buffer: assemble contiguously and send as a single whole record.
                if (sendAssembleBuffer.Length < total)
                    sendAssembleBuffer = new byte[(int)total];
                var span = sendAssembleBuffer.AsSpan(0, (int)total);
                var off = inline.Length;
                inline.Span.CopyTo(span);
                if (acc.HasKey)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(span.Slice(off), (int)acc.KeyLength);
                    off += sizeof(int);
                    acc.KeyMemory.Span.CopyTo(span.Slice(off));
                    off += (int)acc.KeyLength;
                }
                if (acc.HasValueOverflow)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(span.Slice(off), (int)acc.ValueLength);
                    off += sizeof(int);
                    acc.ValueOverflowMemory.Span.CopyTo(span.Slice(off));
                }
                else if (acc.HasObjectValue)
                {
                    for (var i = 0; i < acc.ChunkCount; i++)
                    {
                        var chunk = acc.GetChunk(i);
                        chunk.Span.CopyTo(span.Slice(off));
                        off += chunk.Length;
                    }
                }
                return await WriteOrSendRecordSpanAsync(operation, MigrationRecordSpanType.LogRecord, sendAssembleBuffer.AsSpan(0, (int)total)).ConfigureAwait(false);
            }

            // Large (or > 2 GB object): send the pieces in order as ChunkedLogRecord chunks. Chunk boundaries are arbitrary
            // send-buffer cut points; the receiver reassembles the stream and routes each component by the layout header and the
            // 4-byte length prefixes that precede each overflow key/value.
            sendPieces.Clear();
            sendPieces.Add(inline);
            if (acc.HasKey)
            {
                BinaryPrimitives.WriteInt32LittleEndian(chunkedKeyLengthPrefix, (int)acc.KeyLength);
                sendPieces.Add(chunkedKeyLengthPrefix);
                sendPieces.Add(acc.KeyMemory);
            }
            if (acc.HasValueOverflow)
            {
                BinaryPrimitives.WriteInt32LittleEndian(chunkedValueLengthPrefix, (int)acc.ValueLength);
                sendPieces.Add(chunkedValueLengthPrefix);
                sendPieces.Add(acc.ValueOverflowMemory);
            }
            else if (acc.HasObjectValue)
            {
                // Object value: streamed with no length prefix (the receiver derives its length from the reassembled stream).
                for (var i = 0; i < acc.ChunkCount; i++)
                    sendPieces.Add(acc.GetChunk(i));
            }

            // Recompute the total across the pieces so the continuation flag clears exactly on the record's last byte.
            long chunkedTotal = 0;
            foreach (var piece in sendPieces)
                chunkedTotal += piece.Length;

            long sent = 0;
            foreach (var piece in sendPieces)
            {
                var offset = 0;
                while (offset < piece.Length)
                {
                    var chunkLength = Math.Min(maxChunk, piece.Length - offset);
                    var moreChunksFollow = sent + chunkLength < chunkedTotal;

                    if (gcs.NeedsInitialization)
                        SetMigrateHeader(gcs);

                    if (gcs.TryWriteChunkedRecordSpan(piece.Span.Slice(offset, chunkLength), moreChunksFollow, out var task))
                    {
                        offset += chunkLength;
                        sent += chunkLength;
                        continue;
                    }

                    // Client buffer is full: flush and retry the same chunk.
                    if (!await operation.HandleMigrateTaskResponseAsync(task).ConfigureAwait(false))
                        return false;
                    SetMigrateHeader(gcs);
                }
            }
            return true;
        }

        /// <summary>
        /// Send a serialized record larger than one send buffer as a sequence of <see cref="MigrationRecordSpanType.ChunkedLogRecord"/>
        /// chunks, flushing and retrying when the client buffer fills. The receiver reassembles the chunks and deserializes.
        /// </summary>
        private async ValueTask<bool> WriteOrSendChunkedRecordAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, ReadOnlyMemory<byte> record)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            var maxChunk = NetworkBufferSettings.MaxSendBufferContentSize;
            var offset = 0;
            while (offset < record.Length)
            {
                var chunkLength = Math.Min(maxChunk, record.Length - offset);
                var moreChunksFollow = offset + chunkLength < record.Length;

                if (gcs.NeedsInitialization)
                    SetMigrateHeader(gcs);

                if (gcs.TryWriteChunkedRecordSpan(record.Span.Slice(offset, chunkLength), moreChunksFollow, out var task))
                {
                    offset += chunkLength;
                    continue;
                }

                // Client buffer is full: flush and retry the same chunk.
                if (!await operation.HandleMigrateTaskResponseAsync(task).ConfigureAwait(false))
                    return false;
                SetMigrateHeader(gcs);
            }

            return true;
        }

        /// <summary>
        /// Send a serialized record held as a list of segments (used when an object value serialized to more than 2 GB, which a
        /// single buffer cannot hold) as a sequence of <see cref="MigrationRecordSpanType.ChunkedLogRecord"/> chunks. The chunks
        /// carry the concatenated segment bytes; the continuation flag is set until the record's final byte.
        /// </summary>
        private async ValueTask<bool> WriteOrSendSegmentedRecordAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, List<byte[]> segments)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            var maxChunk = NetworkBufferSettings.MaxSendBufferContentSize;
            long total = 0;
            foreach (var segment in segments)
                total += segment.Length;

            long sent = 0;
            foreach (var segment in segments)
            {
                var offset = 0;
                while (offset < segment.Length)
                {
                    var chunkLength = (int)Math.Min(maxChunk, segment.Length - offset);
                    var moreChunksFollow = sent + chunkLength < total;

                    if (gcs.NeedsInitialization)
                        SetMigrateHeader(gcs);

                    if (gcs.TryWriteChunkedRecordSpan(new ReadOnlySpan<byte>(segment, offset, chunkLength), moreChunksFollow, out var task))
                    {
                        offset += chunkLength;
                        sent += chunkLength;
                        continue;
                    }

                    // Client buffer is full: flush and retry the same chunk.
                    if (!await operation.HandleMigrateTaskResponseAsync(task).ConfigureAwait(false))
                        return false;
                    SetMigrateHeader(gcs);
                }
            }

            return true;
        }

        /// <summary>
        /// Write a serialized record directly to the client buffer; if there is not enough room, flush the buffer and retry writing.
        /// </summary>
        /// <param name="operation">The operation owning the client session and response window.</param>
        /// <param name="type"></param>
        /// <param name="span"></param>
        /// <returns>True on success, else false</returns>
        private ValueTask<bool> WriteOrSendRecordSpanAsync<TBatchProtection>(MigrateOperation<TBatchProtection> operation, MigrationRecordSpanType type, ReadOnlySpan<byte> span)
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            var gcs = operation.Client;
            // Check if we need to initialize cluster migrate command arguments
            if (gcs.NeedsInitialization)
                SetMigrateHeader(gcs);

            // Try to write serialized record to client buffer
            if (!gcs.TryWriteRecordSpan(span, type, out var task))
            {
                // Flush records in the buffer and retry
                var handleTask = operation.HandleMigrateTaskResponseAsync(task);
                return new(RetryAsync(gcs, handleTask, span.ToArray()));
            }

            return new(true);

            async Task<bool> RetryAsync(GarnetClientSession gcs, Task<bool> task, byte[] span)
            {
                if (!await task.ConfigureAwait(false))
                {
                    return false;
                }

                SetMigrateHeader(gcs);

                if (!gcs.TryWriteRecordSpan(span, type, out _))
                {
                    logger?.LogWarning($"TryWriteRecordSpan failed on retry");
                    return false;
                }

                return true;
            }
        }
    }
}