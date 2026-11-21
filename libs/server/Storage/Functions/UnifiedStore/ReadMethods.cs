// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
#pragma warning disable IDE0065 // Misplaced using directive
    using static LogRecordUtils;
    using static Utility;

    /// <summary>
    /// Unified store functions
    /// </summary>
    public readonly unsafe partial struct UnifiedSessionFunctions : ISessionFunctions<UnifiedInput, UnifiedOutput, long>
    {
        public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref UnifiedInput input,
            ref UnifiedOutput output, ref ReadInfo readInfo) where TSourceLogRecord : ISourceLogRecord
        {
            if (CheckExpiry(in srcLogRecord))
            {
                readInfo.Action = ReadAction.Expire;
                return false;
            }

            var cmd = input.header.cmd;
            return cmd switch
            {
                RespCommand.EXISTS or RespCommand.TOUCH => true,
                RespCommand.MIGRATE => HandleMigrate(in srcLogRecord, ref output),
                RespCommand.MEMORY_USAGE => HandleMemoryUsage(in srcLogRecord, ref output),
                RespCommand.TYPE => HandleType(in srcLogRecord, ref output),
                RespCommand.OBJECT_ENCODING => HandleObjectEncoding(in srcLogRecord, ref output),
                RespCommand.OBJECT_REFCOUNT => HandleObjectRefCount(ref output),
                RespCommand.OBJECT_IDLETIME => HandleObjectIdleTime(ref output),
                RespCommand.OBJECT_FREQ => HandleObjectFreq(ref output),
                RespCommand.TTL or
                RespCommand.PTTL => HandleTtl(in srcLogRecord, ref output, cmd == RespCommand.PTTL),
                RespCommand.EXPIRETIME or
                RespCommand.PEXPIRETIME => HandleExpireTime(in srcLogRecord, ref output, cmd == RespCommand.PEXPIRETIME),
                RespCommand.RENAME => HandleRename(in srcLogRecord, ref output),
                _ => throw new NotImplementedException(),
            };
        }

        private bool HandleObjectEncoding<TSourceLogRecord>(in TSourceLogRecord srcLogRecord,
            ref UnifiedOutput output) where TSourceLogRecord : ISourceLogRecord
        {
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);

            ReadOnlySpan<byte> encoding;
            if (srcLogRecord.DataHeader.ValueIsObject)
            {
                // Garnet does not use the compact listpack/intset encodings; collections are stored as
                // hashtable / linked-list / skiplist structures. Report the closest standard encoding name:
                // hashtable (hash/set), quicklist (list), skiplist (sorted set).
                encoding = srcLogRecord.ValueObject switch
                {
                    SortedSetObject => CmdStrings.skiplist,
                    ListObject => CmdStrings.quicklist,
                    SetObject => CmdStrings.hashtable,
                    HashObject => CmdStrings.hashtable,
                    _ => CmdStrings.hashtable,
                };
            }
            else
            {
                // Garnet stores raw string values as bytes (inline or overflow); it has no native
                // integer or embedded-string representation, so report "raw".
                encoding = CmdStrings.raw;
            }

            writer.WriteBulkString(encoding);
            return true;
        }

        private bool HandleObjectRefCount(ref UnifiedOutput output)
        {
            // Garnet does not share value objects, so the reference count is always 1.
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);
            writer.WriteInt64(1);
            return true;
        }

        private bool HandleObjectIdleTime(ref UnifiedOutput output)
        {
            // Garnet does not track per-key LRU idle time.
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);
            writer.WriteInt64(0);
            return true;
        }

        private bool HandleObjectFreq(ref UnifiedOutput output)
        {
            // Garnet does not implement an LFU maxmemory policy, so access frequency is not tracked.
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);
            writer.WriteError(CmdStrings.RESP_ERR_OBJECT_FREQ_UNSUPPORTED);
            return true;
        }

        private bool HandleMemoryUsage<TSourceLogRecord>(in TSourceLogRecord srcLogRecord,
            ref UnifiedOutput output) where TSourceLogRecord : ISourceLogRecord
        {
            var inlineRecordSize = srcLogRecord.AllocatedSize;
            long heapMemoryUsage = 0;
            if (srcLogRecord.DataHeader.KeyIsOverflow)
                heapMemoryUsage += srcLogRecord.Key.Length + MemoryUtils.ByteArrayOverhead;

            if (srcLogRecord.DataHeader.ValueIsOverflow)
                heapMemoryUsage += srcLogRecord.ValueSpan.Length + MemoryUtils.ByteArrayOverhead;
            else if (srcLogRecord.DataHeader.ValueIsObject)
            {
                heapMemoryUsage = RecordInfo.Size + (2 * IntPtr.Size) + // Log record length
                              Utility.RoundUp(srcLogRecord.Key.Length, IntPtr.Size) + MemoryUtils.ByteArrayOverhead + // Key allocation in heap with overhead
                              srcLogRecord.ValueObject.HeapMemorySize; // Value allocation in heap
            }

            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);
            writer.WriteInt64(heapMemoryUsage + inlineRecordSize);

            return true;
        }

        private bool HandleType<TSourceLogRecord>(in TSourceLogRecord srcLogRecord,
            ref UnifiedOutput output) where TSourceLogRecord : ISourceLogRecord
        {
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);

            if (srcLogRecord.DataHeader.ValueIsObject)
            {
                switch (srcLogRecord.ValueObject)
                {
                    case SortedSetObject:
                        writer.WriteSimpleString(CmdStrings.zset);
                        break;
                    case ListObject:
                        writer.WriteSimpleString(CmdStrings.list);
                        break;
                    case SetObject:
                        writer.WriteSimpleString(CmdStrings.set);
                        break;
                    case HashObject:
                        writer.WriteSimpleString(CmdStrings.hash);
                        break;
                }
            }
            else
            {
                if (srcLogRecord.RecordType == RangeIndexManager.RangeIndexRecordType)
                    writer.WriteSimpleString(CmdStrings.rangeindext);
                else if (srcLogRecord.RecordType == VectorManager.RecordType)
                    writer.WriteSimpleString(CmdStrings.vectorsett);
                else
                    writer.WriteSimpleString(CmdStrings.stringt);
            }

            return true;
        }

        private bool HandleTtl<TSourceLogRecord>(in TSourceLogRecord srcLogRecord,
            ref UnifiedOutput output, bool milliseconds) where TSourceLogRecord : ISourceLogRecord
        {
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);

            var expiration = srcLogRecord.DataHeader.HasExpiration ? srcLogRecord.Expiration : -1;
            var ttlValue = milliseconds
                ? ConvertUtils.MillisecondsFromDiffUtcNowTicks(expiration)
                : ConvertUtils.SecondsFromDiffUtcNowTicks(expiration);

            writer.WriteInt64(ttlValue);
            return true;
        }

        private bool HandleExpireTime<TSourceLogRecord>(in TSourceLogRecord srcLogRecord,
            ref UnifiedOutput output, bool milliseconds) where TSourceLogRecord : ISourceLogRecord
        {
            using var writer = new RespMemoryWriter(functionsState.respProtocolVersion, ref output.SpanByteAndMemory);

            var expiration = srcLogRecord.DataHeader.HasExpiration ? srcLogRecord.Expiration : -1;
            var expireTime = milliseconds
                ? ConvertUtils.UnixTimeInMillisecondsFromTicks(expiration)
                : ConvertUtils.UnixTimeInSecondsFromTicks(expiration);

            writer.WriteInt64(expireTime);
            return true;
        }

        private bool HandleMigrate<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref UnifiedOutput output)
            where TSourceLogRecord : ISourceLogRecord
        {
            // Capture the record's pieces while holding the store epoch (a migrating key is NOT locked, so its object/overflow
            // value may be concurrently updated). Fully-inline records can use a borrowed send-buffer span, but the caller
            // commits and sends only after the synchronous read completes. Other records capture owned pieces for sending
            // outside the epoch:
            //   - inline portion  -> SpanByteAndMemory (compacted to RoundUp(ActualSize) so the receiver locates the overflow/object pieces),
            //   - overflow key     -> accumulator (shallow ref; store keys are immutable so the backing array is stable),
            //   - overflow value   -> accumulator (deep copy; the store value may be mutated once we release the epoch),
            //   - object value     -> accumulator (serialized into a chunk list; may exceed 2 GB).
            var acc = output.Accumulator ??= new MigrationChunkWriterAccumulator();
            acc.Reset();
            acc.RecordType = srcLogRecord.RecordType;
            if (srcLogRecord.RecordType == VectorManager.RecordType)
            {
                acc.VectorIndexValue = srcLogRecord.ValueSpan.ToArray();
                acc.VectorIndexExpiration = srcLogRecord.DataHeader.HasExpiration ? new DateTime(srcLogRecord.Expiration, DateTimeKind.Utc) : null;
            }

            if (!srcLogRecord.DataHeader.RecordIsInline ||
                acc.RecordType == VectorManager.RecordType || acc.RecordType == RangeIndexManager.RangeIndexRecordType)
                output.SpanByteAndMemory.ConvertToHeap();

            acc.InlineLength = DiskLogRecord.SerializeInlinePortionForMigration(in srcLogRecord, functionsState.memoryPool, ref output.SpanByteAndMemory);

            if (!srcLogRecord.DataHeader.RecordIsInline)
            {
                if (srcLogRecord.DataHeader.KeyIsOverflow)
                    acc.SetKeyOverflow(srcLogRecord.KeyOverflow);

                if (srcLogRecord.DataHeader.ValueIsOverflow)
                    acc.SetValueOverflowDeepCopy(srcLogRecord.ValueOverflow);
                else
                    acc.SerializeObjectValue(srcLogRecord.ValueObject, functionsState.garnetObjectSerializer);
            }
            return true;
        }

        private bool HandleRename<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref UnifiedOutput output)
            where TSourceLogRecord : ISourceLogRecord
        {
            // First, copy the inline portion of the record to the output. Any object references are retained in this step; we do *not* serialize,
            // but rather hand off the object references (remapped to the transient allocator if needed), because RENAME is an in-memory operation.

            // network In case of significant shrinkage, calculate this AllocatedSize separately rather than logRecord.GetInlineRecordSizes().allocatedSize.
            var inlineRecordSize = RoundUp(srcLogRecord.ActualSize, 8); // TODO: Constants.kRecordAlignment
            DiskLogRecord.DirectCopyInlinePortionOfRecord(in srcLogRecord, inlineRecordSize, estimatedTotalSize: inlineRecordSize, maxHeapAllocationSize: inlineRecordSize,
                functionsState.memoryPool, ref output.SpanByteAndMemory);
            if (srcLogRecord.DataHeader.RecordHasObjects)
            {
                fixed (byte* recordPtr = output.SpanByteAndMemory.Span)
                {
                    var logRecord = new LogRecord(recordPtr, srcLogRecord.ObjectIdMap);

                    // The remap fails only for a record whose overflow key was released, which only an elision or other disposal of a sealed
                    // and invalidated record does; the read holds this record's bucket lock and found it valid.
                    if (!logRecord.TryRemapOverPinnedTransientMemory(srcLogRecord.ObjectIdMap, functionsState.transientObjectIdMap))
                        Debug.Fail("RENAME's source record lost its overflow key while it was read");

                    // Give the new key a clone of an object value, not the old record's object. An object's publication phase describes the
                    // record that holds it, and the old record may already have been flushed, so a checkpoint would take the new record for
                    // a flushed one and capture nothing. The clone shares the object's collections, so the old key's delete asks a checkpoint
                    // that still needs the old value to capture it (see RENAME in UnifiedStoreOps). An overflow array is handed over as is:
                    // its phase names the record it describes. The remap rewrote the record's ids for the transient map, so the clone goes
                    // through a record over that map.
                    var transientRecord = new LogRecord(recordPtr, functionsState.transientObjectIdMap);
                    if (transientRecord.DataHeader.ValueIsObject && transientRecord.ValueObject is { } valueObject)
                        _ = transientRecord.TrySetValueObject(valueObject.Clone());
                }
            }
            return true;
        }
    }
}