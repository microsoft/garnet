// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.IO;

namespace Tsavorite.core
{
    /// <summary>
    /// The interface to define functions on the TsavoriteKV store itself (rather than a session).
    /// </summary>
    public interface IStoreFunctions
    {
        #region Key Comparer
        /// <summary>Get a 64-bit hash code for a key</summary>
        long GetKeyHashCode64<TKey>(TKey key)
            where TKey : IKey, allows ref struct
            ;

        /// <summary>Compare two keys for equality</summary>
        bool KeysEqual<TFirstKey, TSecondKey>(TFirstKey k1, TSecondKey k2)
            where TFirstKey : IKey, allows ref struct
            where TSecondKey : IKey, allows ref struct
            ;
        #endregion Key Comparer

        #region Value Serializer
        /// <summary>Creates an instance of the Value Serializer</summary>
        IObjectSerializer<IHeapObject> CreateValueObjectSerializer();

        /// <summary>Indicates whether the Value Serializer is to be used</summary>
        bool HasValueSerializer { get; }

        /// <summary>Instatiate a ValueSerializer and begin Value serialization to the given stream.</summary>
        /// <remarks>This must instantiate a new serializer as multiple threads may be serializing or deserializing.</remarks>
        IObjectSerializer<IHeapObject> BeginSerializeValue(Stream stream);

        /// <summary>Instatiate a ValueSerializer and begin Value deserialization from the given stream.</summary>
        /// <remarks>This must instantiate a new serializer as multiple threads may be serializing or deserializing.</remarks>
        IObjectSerializer<IHeapObject> BeginDeserializeValue(Stream stream);
        #endregion Value Serializer

        #region Record Triggers
        /// <inheritdoc cref="IRecordTriggers.CallOnFlush"/>
        bool CallOnFlush { get; }

        /// <inheritdoc cref="IRecordTriggers.CallOnEvict"/>
        bool CallOnEvict { get; }

        /// <inheritdoc cref="IRecordTriggers.CallOnDiskRead"/>
        bool CallOnDiskRead { get; }

        /// <inheritdoc cref="IRecordTriggers.CallPostCopyToTail"/>
        bool CallPostCopyToTail { get; }

        /// <inheritdoc cref="IRecordTriggers.CallOnTruncate"/>
        bool CallOnTruncate { get; }

        /// <inheritdoc cref="IRecordTriggers.OnDispose"/>
        void OnDispose(ref LogRecord logRecord, DisposeReason reason);

        /// <inheritdoc cref="IRecordTriggers.OnDisposeDiskRecord"/>
        void OnDisposeDiskRecord(ref DiskLogRecord logRecord, DisposeReason reason);

        /// <inheritdoc cref="IRecordTriggers.OnFlush(ref LogRecord, long)"/>
        void OnFlush(ref LogRecord logRecord, long logicalAddress);

        /// <inheritdoc cref="IRecordTriggers.OnEvict"/>
        void OnEvict(ref LogRecord logRecord, EvictionSource source);

        /// <inheritdoc cref="IRecordTriggers.OnDiskRead"/>
        void OnDiskRead(ref LogRecord logRecord);

        /// <inheritdoc cref="IRecordTriggers.OnRecovery"/>
        void OnRecovery(System.Guid checkpointToken);

        /// <inheritdoc cref="IRecordTriggers.OnRecoverySnapshotRead"/>
        void OnRecoverySnapshotRead(ref LogRecord logRecord);

        /// <inheritdoc cref="IRecordTriggers.OnCheckpoint"/>
        void OnCheckpoint(CheckpointTrigger trigger, System.Guid checkpointToken);

        /// <inheritdoc cref="IRecordTriggers.PostCopyToTail{TSourceLogRecord}(in TSourceLogRecord, long, ref LogRecord, long)"/>
        void PostCopyToTail<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, long srcLogicalAddress,
                                               ref LogRecord dstLogRecord, long dstLogicalAddress)
            where TSourceLogRecord : ISourceLogRecord, allows ref struct
            ;

        /// <inheritdoc cref="IRecordTriggers.OnTruncate"/>
        void OnTruncate(long newBeginAddress);

        /// <inheritdoc cref="IRecordTriggers.OnFlushFailed"/>
        void OnFlushFailed(TsavoriteFlushFailedException exception);

        /// <summary>
        /// Returns a copy of these store functions that calls none of the record triggers, for a store that holds copies of this store's
        /// records, such as the temporary store of <see cref="CompactionType.Scan"/> compaction or of <c>ClientSession.Iterate</c>. The
        /// application must not act on such a copy as on its own record: deleting the copy, for example, must not dispose of what the
        /// original record still owns.
        /// </summary>
        IStoreFunctions WithRecordTriggersDisabled();
        #endregion Record Triggers

        #region Checkpoint Completion
        /// <summary>Set the parameterless checkpoint completion callback.</summary>
        void SetCheckpointCompletedCallback(Action callback);

        /// <summary>Called when a checkpoint has completed.</summary>
        void OnCheckpointCompleted();
        #endregion Checkpoint Completion
    }
}