// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    /// <summary>
    /// Store functions for an instance of TsavoriteKV.
    /// </summary>
    /// <remarks>
    /// The implementation takes instances of the supported interfaces (e.g. <see cref="IObjectSerializer{T}"/>) to allow custom
    /// implementation of any/all. We also provide standard implementations for standard types. The design exposes the instances
    /// because there is no need to wrap calls to them with additional functionality. This can be changed to redirect if such wrapper
    /// functionality is needed.
    /// </remarks>
    public struct StoreFunctions<TKeyComparer, TRecordTriggers>(TKeyComparer keyComparer, Func<IObjectSerializer<IHeapObject>> valueSerializerCreator, TRecordTriggers recordTriggers) : IStoreFunctions
        where TKeyComparer : IKeyComparer
        where TRecordTriggers : IRecordTriggers
    {
        #region Fields
        /// <summary>Compare two keys for equality, and get a key's hash code.</summary>
        readonly TKeyComparer keyComparer = keyComparer;

        /// <summary>Serialize a Value to persistent storage</summary>
        readonly Func<IObjectSerializer<IHeapObject>> valueSerializerCreator = valueSerializerCreator;

        /// <summary>Dispose a record</summary>
        public readonly TRecordTriggers recordTriggers = recordTriggers;

        /// <summary>Optional checkpoint completion callback, set separately from ctor.</summary>
        Action checkpointCompletionCallback = () => { };

        /// <summary>Whether no record trigger is called, as for a store that holds copies of another store's records; see <see cref="WithRecordTriggersDisabled"/>.</summary>
        bool recordTriggersDisabled;
        #endregion Fields

        #region Key Comparer
        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly long GetKeyHashCode64<TKey>(TKey key)
            where TKey : IKey, allows ref struct
            => keyComparer.GetHashCode64(key);

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly bool KeysEqual<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            => keyComparer.Equals(k1, k2);
        #endregion Key Comparer

        #region Value Serializer
        /// <inheritdoc/>
        public readonly IObjectSerializer<IHeapObject> CreateValueObjectSerializer() => valueSerializerCreator is null ? default : valueSerializerCreator();

        /// <inheritdoc/>
        public readonly bool HasValueSerializer => valueSerializerCreator is not null;

        /// <inheritdoc/>
        public readonly IObjectSerializer<IHeapObject> BeginSerializeValue(Stream stream)
        {
            var valueSerializer = CreateValueObjectSerializer();
            valueSerializer.BeginSerialize(stream);
            return valueSerializer;
        }

        /// <inheritdoc/>
        public readonly IObjectSerializer<IHeapObject> BeginDeserializeValue(Stream stream)
        {
            var valueSerializer = CreateValueObjectSerializer();
            valueSerializer.BeginDeserialize(stream);
            return valueSerializer;
        }
        #endregion Value Serializer

        #region Record Triggers
        /// <inheritdoc/>
        public readonly bool CallOnFlush => recordTriggers.CallOnFlush && !recordTriggersDisabled;

        /// <inheritdoc/>
        public readonly bool CallOnEvict => recordTriggers.CallOnEvict && !recordTriggersDisabled;

        /// <inheritdoc/>
        public readonly bool CallOnDiskRead => recordTriggers.CallOnDiskRead && !recordTriggersDisabled;

        /// <inheritdoc/>
        public readonly bool CallPostCopyToTail => recordTriggers.CallPostCopyToTail && !recordTriggersDisabled;

        /// <inheritdoc/>
        public readonly bool CallOnTruncate => recordTriggers.CallOnTruncate && !recordTriggersDisabled;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnDispose(ref LogRecord logRecord, DisposeReason reason)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnDispose(ref logRecord, reason);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnDisposeDiskRecord(ref logRecord, reason);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnFlush(ref LogRecord logRecord, long logicalAddress)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnFlush(ref logRecord, logicalAddress);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnEvict(ref LogRecord logRecord, EvictionSource source)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnEvict(ref logRecord, source);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnDiskRead(ref LogRecord logRecord)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnDiskRead(ref logRecord);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnRecovery(System.Guid checkpointToken)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnRecovery(checkpointToken);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnRecoverySnapshotRead(ref LogRecord logRecord)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnRecoverySnapshotRead(ref logRecord);
        }

        /// <inheritdoc/>
        public readonly void OnCheckpoint(CheckpointTrigger trigger, System.Guid checkpointToken)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnCheckpoint(trigger, checkpointToken);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress,
                                                              ref LogRecord dstLogRecord, long dstLogicalAddress)
            where TSourceLogRecord : ISourceLogRecord, allows ref struct
        {
            if (!recordTriggersDisabled)
                recordTriggers.PostCopyToTail(in srcLogRecord, srcLogicalAddress, ref dstLogRecord, dstLogicalAddress);
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public readonly void OnTruncate(long newBeginAddress)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnTruncate(newBeginAddress);
        }

        /// <inheritdoc/>
        public readonly void OnFlushFailed(TsavoriteFlushFailedException exception)
        {
            if (!recordTriggersDisabled)
                recordTriggers.OnFlushFailed(exception);
        }

        /// <inheritdoc/>
        public readonly IStoreFunctions WithRecordTriggersDisabled()
        {
            var storeFunctions = this;
            storeFunctions.recordTriggersDisabled = true;
            return storeFunctions;
        }
        #endregion Record Triggers

        #region Checkpoint Completion
        /// <inheritdoc/>
        public void SetCheckpointCompletedCallback(Action callback) => checkpointCompletionCallback = callback;

        /// <inheritdoc/>
        public readonly void OnCheckpointCompleted() => checkpointCompletionCallback();
        #endregion Checkpoint Completion
    }

    /// <summary>
    /// A minimally-parameterized version of StoreFunctions that provides type-reduced Create() methods.
    /// </summary>
    public struct StoreFunctions
    {
        /// <summary>
        /// Construct a StoreFunctions instance with all types specified and contained instances passed, e.g. for custom objects.
        /// </summary>
        public static StoreFunctions<TKeyComparer, TRecordTriggers> Create<TKeyComparer, TRecordTriggers>
                (TKeyComparer keyComparer, Func<IObjectSerializer<IHeapObject>> valueSerializerCreator, TRecordTriggers recordTriggers)
            where TKeyComparer : IKeyComparer
            where TRecordTriggers : IRecordTriggers
            => new(keyComparer, valueSerializerCreator, recordTriggers);

        /// <summary>
        /// Construct a StoreFunctions instance with all types specified and contained instances passed, e.g. for custom objects.
        /// </summary>
        public static StoreFunctions<TKeyComparer, DefaultRecordTriggers> Create<TKeyComparer>(TKeyComparer keyComparer, Func<IObjectSerializer<IHeapObject>> valueSerializerCreator)
            where TKeyComparer : IKeyComparer
            => new(keyComparer, valueSerializerCreator, DefaultRecordTriggers.Instance);

        /// <summary>
        /// Construct a StoreFunctions instance with all types specified and contained instances passed, e.g. for custom objects.
        /// </summary>
        public static StoreFunctions<TKeyComparer, TRecordTriggers> Create<TKeyComparer, TRecordTriggers>(TKeyComparer keyComparer, TRecordTriggers recordTriggers)
            where TKeyComparer : IKeyComparer
            where TRecordTriggers : IRecordTriggers
            => new(keyComparer, valueSerializerCreator: null, recordTriggers);

        /// <summary>
        /// Store functions that take only the <paramref name="keyComparer"/>
        /// </summary>
        public static StoreFunctions<TKeyComparer, DefaultRecordTriggers> Create<TKeyComparer>(TKeyComparer keyComparer)
            where TKeyComparer : IKeyComparer
            => new(keyComparer, valueSerializerCreator: null, DefaultRecordTriggers.Instance);

        /// <summary>
        /// Store functions for <see cref="Span{_byte_}"/> Key and Value
        /// </summary>
        public static StoreFunctions<SpanByteComparer, DefaultRecordTriggers> Create()
            => new(SpanByteComparer.Instance, valueSerializerCreator: null, DefaultRecordTriggers.Instance);
    }
}