// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// State for Functions - one instance per session is created
    /// </summary>
    internal sealed class FunctionsState
    {
        private readonly CustomCommandManager customCommandManager;

        public readonly GarnetAppendOnlyFile appendOnlyFile;
        public readonly WatchVersionMap watchVersionMap;
        public readonly MemoryPool<byte> memoryPool;
        public readonly CacheSizeTracker cacheSizeTracker;
        private GarnetObjectSerializer garnetObjectSerializerInstance;

        /// <summary>
        /// Per-session object serializer, created lazily on first use. A <see cref="FunctionsState"/> is used mono-threaded (one
        /// instance per session), so this serializer is safe for streaming Serialize/Deserialize (which mutate the serializer's
        /// writer/reader), unlike the process-shared <see cref="StoreWrapper.GarnetObjectSerializer"/>.
        /// </summary>
        public GarnetObjectSerializer garnetObjectSerializer => garnetObjectSerializerInstance ??= new GarnetObjectSerializer(customCommandManager);
        public IStoreFunctions storeFunctions;
        public ObjectIdMap transientObjectIdMap;
        public readonly RangeIndexManager rangeIndexManager;
        public StoreWrapper storeWrapper;
        public readonly ILogger logger;
        public byte respProtocolVersion;
        public bool StoredProcMode;
        public readonly VectorManager vectorManager;

        /// <summary>
        /// Set while RENAME deletes its old key, whose value the new key now holds: a clone of an object, which shares the object's
        /// collections, or the same overflow array. The delete reports the value as handed over (<see cref="DeleteInfo.ValueHandedOver"/>),
        /// so that a checkpoint that still needs the old key's value captures it before the new key can change it. A session is used by one
        /// thread at a time, so a field suffices.
        /// </summary>
        internal bool deleteHandsOverValue;

        internal ReadOnlySpan<byte> nilResp => respProtocolVersion >= 3 ? CmdStrings.RESP3_NULL_REPLY : CmdStrings.RESP_ERRNOTFOUND;

        public FunctionsState(GarnetAppendOnlyFile appendOnlyFile, WatchVersionMap watchVersionMap, StoreWrapper storeWrapper,
            MemoryPool<byte> memoryPool, CacheSizeTracker objectStoreSizeTracker, VectorManager vectorManager, ILogger logger,
            byte respProtocolVersion = ServerOptions.DEFAULT_RESP_VERSION)
        {
            this.appendOnlyFile = appendOnlyFile;
            this.watchVersionMap = watchVersionMap;
            this.customCommandManager = storeWrapper.customCommandManager;
            this.memoryPool = memoryPool ?? MemoryPool<byte>.Shared;
            this.cacheSizeTracker = objectStoreSizeTracker;
            this.storeFunctions = storeWrapper.storeFunctions;
            this.transientObjectIdMap = storeWrapper.store.TransientObjectIdMap;

            // Hang onto this for access to storeWrapper.store.Log
            this.storeWrapper = storeWrapper;

            this.rangeIndexManager = storeWrapper.rangeIndexManager;
            this.logger = logger;
            this.respProtocolVersion = respProtocolVersion;
            this.vectorManager = vectorManager;
        }

        public CustomRawStringFunctions GetCustomCommandFunctions(int id)
            => customCommandManager.TryGetCustomCommand(id, out var cmd) ? cmd.functions : null;

        public CustomObjectFactory GetCustomObjectFactory(int id)
            => customCommandManager.TryGetCustomObjectCommand(id, out var cmd) ? cmd.factory : null;

        public CustomObjectFunctions GetCustomObjectSubCommandFunctions(int id, int subId)
            => customCommandManager.TryGetCustomObjectSubCommand(id, subId, out var cmd) ? cmd.functions : null;

        /// <summary>
        /// Copies the specified RESP response bytes into the destination <see cref="SpanByteAndMemory"/> buffer.
        /// If the response fits within the stack-allocated buffer, it is copied directly; otherwise, the buffer is converted to heap allocation and the response is copied there.
        /// </summary>
        /// <param name="resp">The response bytes to copy.</param>
        /// <param name="dst">The destination buffer to receive the copied response.</param>
        internal void CopyDefaultResp(ReadOnlySpan<byte> resp, ref SpanByteAndMemory dst)
        {
            if (resp.Length < dst.SpanByte.Length)
            {
                resp.CopyTo(dst.SpanByte.Span);
                dst.SpanByte.Length = resp.Length;
                return;
            }

            dst.ConvertToHeap();
            dst.Length = resp.Length;
            dst.Memory = memoryPool.Rent(resp.Length);
            resp.CopyTo(dst.MemorySpan);
        }

        /// <summary>
        /// Copies a RESP-formatted integer response into the destination <see cref="SpanByteAndMemory"/> buffer.
        /// If the buffer has sufficient stack-allocated space, the number is written directly; otherwise, the buffer is converted to heap allocation and the response is written there.
        /// </summary>
        /// <param name="number">The integer value to encode in RESP format.</param>
        /// <param name="dst">The destination buffer to receive the encoded response.</param>
        internal unsafe void CopyRespNumber(long number, ref SpanByteAndMemory dst)
        {
            var curr = dst.SpanByte.ToPointer();
            var end = curr + dst.SpanByte.Length;
            if (RespWriteUtils.TryWriteInt64(number, ref curr, end, out int integerLen, out int totalLen))
            {
                dst.SpanByte.Length = (int)(curr - dst.SpanByte.ToPointer());
                return;
            }

            // Handle resp buffer overflow here
            dst.ConvertToHeap();
            dst.Length = totalLen;
            dst.Memory = memoryPool.Rent(totalLen);
            fixed (byte* ptr = dst.MemorySpan)
            {
                var cc = ptr;
                *cc++ = (byte)':';
                NumUtils.WriteInt64(number, integerLen, ref cc);
                *cc++ = (byte)'\r';
                *cc = (byte)'\n';
            }
        }
    }
}