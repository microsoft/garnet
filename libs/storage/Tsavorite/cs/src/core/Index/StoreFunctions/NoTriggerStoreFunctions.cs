// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    /// <summary>
    /// Store functions for a store that holds copies of another store's records: the temporary store of <see cref="CompactionType.Scan"/>
    /// compaction, and that of <see cref="TsavoriteKV{TStoreFunctions, TAllocator}.Iterate{TInput, TOutput, TContext, TFunctions}(TFunctions, long)"/>.
    /// They compare keys and serialize values with the other store's functions, and call no record trigger, so that the application never acts
    /// on a copy as on its own record: deleting a copy, for example, must not dispose of what the original record still owns.
    /// </summary>
    /// <remarks>
    /// These are a separate type, rather than a state of the other store's functions, so that the other store's own trigger calls make no check.
    /// A store with these functions therefore needs an allocator over this type, of the same kind as the other store's: an
    /// <see cref="ObjectAllocator{TStoreFunctions}"/> or a <see cref="SpanByteAllocator{TStoreFunctions}"/>.
    /// </remarks>
    /// <typeparam name="TStoreFunctions">The type of the other store's functions.</typeparam>
    internal readonly struct NoTriggerStoreFunctions<TStoreFunctions> : IStoreFunctions
        where TStoreFunctions : IStoreFunctions
    {
        /// <summary>The other store's functions, which compare keys and serialize values.</summary>
        readonly TStoreFunctions storeFunctions;

        /// <summary>
        /// Create store functions that compare keys and serialize values with <paramref name="storeFunctions"/>, and call no record trigger.
        /// </summary>
        /// <param name="storeFunctions">The functions of the store whose records the new store holds copies of.</param>
        internal NoTriggerStoreFunctions(TStoreFunctions storeFunctions) => this.storeFunctions = storeFunctions;

        #region Key Comparer
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public long GetKeyHashCode64<TKey>(TKey key)
            where TKey : IKey, allows ref struct
            => storeFunctions.GetKeyHashCode64(key);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool KeysEqual<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => storeFunctions.KeysEqual(k1, k2);
        #endregion Key Comparer

        #region Value Serializer
        /// <inheritdoc/>
        public IObjectSerializer<IHeapObject> CreateValueObjectSerializer() => storeFunctions.CreateValueObjectSerializer();

        /// <inheritdoc/>
        public bool HasValueSerializer => storeFunctions.HasValueSerializer;

        /// <inheritdoc/>
        public IObjectSerializer<IHeapObject> BeginSerializeValue(Stream stream) => storeFunctions.BeginSerializeValue(stream);

        /// <inheritdoc/>
        public IObjectSerializer<IHeapObject> BeginDeserializeValue(Stream stream) => storeFunctions.BeginDeserializeValue(stream);
        #endregion Value Serializer

        #region Record Triggers
        /// <inheritdoc/>
        public bool CallOnFlush => false;

        /// <inheritdoc/>
        public bool CallOnEvict => false;

        /// <inheritdoc/>
        public bool CallOnDiskRead => false;

        /// <inheritdoc/>
        public bool CallPostCopyToTail => false;

        /// <inheritdoc/>
        public bool CallOnTruncate => false;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnDispose(ref LogRecord logRecord, DisposeReason reason) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnFlush(ref LogRecord logRecord, long logicalAddress) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnEvict(ref LogRecord logRecord, EvictionSource source) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnDiskRead(ref LogRecord logRecord) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnRecovery(Guid checkpointToken) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnRecoverySnapshotRead(ref LogRecord logRecord) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCheckpoint(CheckpointTrigger trigger, Guid checkpointToken) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress, ref LogRecord dstLogRecord, long dstLogicalAddress)
            where TSourceLogRecord : ISourceLogRecord, allows ref struct
        { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnTruncate(long newBeginAddress) { }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnFlushFailed(TsavoriteFlushFailedException exception) { }
        #endregion Record Triggers

        #region Checkpoint Completion
        /// <inheritdoc/>
        /// <remarks>A store of copies takes no checkpoint, so this keeps no callback.</remarks>
        public void SetCheckpointCompletedCallback(Action callback) { }

        /// <inheritdoc/>
        public void OnCheckpointCompleted() { }
        #endregion Checkpoint Completion
    }
}