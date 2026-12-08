// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Functions for operating against the Main Store, but for data stored as part of a Vector Set operation - not a RESP command.
    /// </summary>
    public readonly struct VectorSessionFunctions : ISessionFunctions<VectorInput, VectorOutput, long>
    {
        private readonly FunctionsState functionsState;
        private readonly ReadSessionState readSessionState;

        /// <summary>
        /// Constructor
        /// </summary>
        /// <param name="functionsState"></param>
        /// <param name="readSessionState"></param>
        internal VectorSessionFunctions(FunctionsState functionsState, ReadSessionState readSessionState = null)
        {
            this.functionsState = functionsState;
            this.readSessionState = readSessionState;
        }

        #region Reads
        /// <inheritdoc/>
        public readonly bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref VectorInput input, ref VectorOutput output, ref ReadInfo readInfo)
            where TSourceLogRecord : ISourceLogRecord
        {
            Debug.Assert(srcLogRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            var value = srcLogRecord.ValueSpan;

            if (input.IsMigrationRead)
            {
                Debug.Assert(input.Callback == 0, "No callback expected");

                // We can't ship the log record over because of alignment shenanigans
                // TODO: When alignment is handled at the Tsavorite level, we CAN start shipping the log over like everything else

                var neededSpace = VectorManager.GetMigratedElementKeySerializationSize(srcLogRecord.KeyBytes, value);

                output.SpanByteAndMemory.EnsureHeapMemorySize(neededSpace);

                VectorManager.SerializeMigratedElementKey(output.SpanByteAndMemory.Span, srcLogRecord.NamespaceBytes, srcLogRecord.KeyBytes, value);

                return true;
            }

            unsafe
            {
                if (input.Callback != 0)
                {
                    Debug.Assert(BitConverter.IsLittleEndian, "Code assumes little-endian for everything for now");
                    var isAttribute = (srcLogRecord.NamespaceBytes[0] & (VectorManager.ContextStep - 1)) == DiskANNService.Attributes;

                    nint dataPtr;
                    GCHandle? dataPin;

                    if (srcLogRecord.IsPinnedValue)
                    {
                        dataPin = null;
                    }
                    else
                    {
                        dataPin = srcLogRecord.ValueOverflow.Pin();
                    }

                    try
                    {
                        dataPtr = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(value));
                        var dataLen = (nuint)value.Length;

                        AssertAlignment(in srcLogRecord, dataPtr);

                        // Ignore empty records if we're in a COW context and data length is zero - this implies we've written a "cenotaph" to fake a deletion
                        if (input.CopyOnWrite == VectorInput.CopyOnWriteOperation.ReadWithCenotaph && dataLen == 0)
                        {
                            readInfo.Action = ReadAction.CancelOperation;
                            return false;
                        }

                        ExtractRecordRootContext(in srcLogRecord, out var recordContext);

                        if (isAttribute)
                        {
                            // Attribute reads _may_ reverse p/invoke back into Garnet for filtering, so DO NOT suppress GC transition
                            var callback = (delegate* unmanaged[Cdecl]<int, ulong, nint, nint, nuint, void>)input.Callback;
                            callback(input.Index, recordContext, input.CallbackContext, dataPtr, dataLen);
                        }
                        else
                        {
                            // All other read types are entirely serviced on the DiskANN side, so suppress GC transition
                            var callback = (delegate* unmanaged[Cdecl, SuppressGCTransition]<int, ulong, nint, nint, nuint, void>)input.Callback;
                            callback(input.Index, recordContext, input.CallbackContext, dataPtr, dataLen);
                        }

                        return true;
                    }
                    finally
                    {
                        dataPin?.Free();
                    }
                }
            }

            if (input.ReadDesiredSize > 0)
            {
                Debug.Assert(output.SpanByteAndMemory.Length >= value.Length, "Should always have space for vector point reads");

                output.SpanByteAndMemory.Length = value.Length;
                value.CopyTo(output.SpanByteAndMemory.Span);
            }
            else
            {
                input.ReadDesiredSize = value.Length;
                if (output.SpanByteAndMemory.Length >= value.Length)
                {
                    value.CopyTo(output.SpanByteAndMemory.Span);
                    output.SpanByteAndMemory.Length = value.Length;
                }
            }

            return true;
        }

        /// <inheritdoc/>
        public readonly void ReadCompletionCallback(ref DiskLogRecord diskLogRecord, ref VectorInput input, ref VectorOutput output, long ctx, Status status, RecordMetadata recordMetadata)
        {
        }
        #endregion Reads

        #region Upserts
        /// <inheritdoc/>
        public readonly bool InitialWriter(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ReadOnlySpan<byte> srcValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        {
            Debug.Assert(logRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            var value = logRecord.ValueSpan;
            srcValue.CopyTo(value);

            return logRecord.TrySetContentLengths(logRecord.ValueSpan.Length, in sizeInfo);
        }

        /// <inheritdoc/>
        public readonly bool InitialWriter(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, IHeapObject srcValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        => ObjectOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public readonly bool InitialWriter<TSourceLogRecord>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, in TSourceLogRecord inputLogRecord, ref VectorOutput output, ref UpsertInfo upsertInfo)
            where TSourceLogRecord : ISourceLogRecord
        => LogRecordOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public readonly bool InPlaceWriter(ref LogRecord logRecord, ref VectorInput input, ReadOnlySpan<byte> newValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        {
            Debug.Assert(logRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            var sizeInfo = new RecordSizeInfo() { FieldInfo = GetUpsertFieldInfo(logRecord, newValue, ref input) };
            functionsState.storeWrapper.store.Log.PopulateRecordSizeInfo(ref sizeInfo);

            // Resize the value to the new payload; false means it can't grow in place, so Tsavorite reallocates via
            // InitialWriter. Without this the copy below would overflow on a grow or leave stale bytes on a shrink.
            if (!logRecord.TrySetContentLengths(sizeInfo.FieldInfo.ValueSize, in sizeInfo))
                return false;

            var value = logRecord.ValueSpan;

            newValue.CopyTo(value);

            return true;
        }

        /// <inheritdoc/>
        public readonly bool InPlaceWriter(ref LogRecord logRecord, ref VectorInput input, IHeapObject newValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        => ObjectOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public readonly bool InPlaceWriter<TSourceLogRecord>(ref LogRecord logRecord, ref VectorInput input, in TSourceLogRecord inputLogRecord, ref VectorOutput output, ref UpsertInfo upsertInfo)
            where TSourceLogRecord : ISourceLogRecord
        => LogRecordOperationsNotExpected<bool>();
        #endregion Upserts

        #region RMWs
        #region Variable Length
        /// <summary>Length of resulting value object when performing RMW modification of value using given input</summary>
        public readonly unsafe RecordFieldInfo GetRMWModifiedFieldInfo<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref VectorInput input)
            where TSourceLogRecord : ISourceLogRecord
        {
            var value = srcLogRecord.ValueSpan;

            int effectiveSize;

            if (input.WriteLengthCallback != null)
            {
                nuint size = 0;
                var sizeRef = (nint)Unsafe.AsPointer(ref size);

                byte success;
                if (srcLogRecord.IsPinnedValue)
                {
                    success = input.WriteLengthCallback(input.CallbackContext, (nint)srcLogRecord.PinnedValuePointer, (nuint)value.Length, sizeRef);
                }
                else
                {
                    fixed (byte* valuePtr = value)
                    {
                        success = input.WriteLengthCallback(input.CallbackContext, (nint)valuePtr, (nuint)value.Length, sizeRef);
                    }
                }

                if (success != 1 || size > int.MaxValue)
                {
                    throw new GarnetException("WriteLengthCallback failed");
                }

                effectiveSize = (int)size;

                // Remember requested size for later operations
                input.WriteDesiredSize = effectiveSize;
            }
            else
            {
                if (input.WriteDesiredSize < 0)
                {
                    // Add to value, this is a dynamically sized type - which are only used from Garnet, not DiskANN
                    effectiveSize = value.Length + (-input.WriteDesiredSize);
                }
                else
                {
                    // Exactly requested size
                    effectiveSize = input.WriteDesiredSize;
                }
            }

            return new() { KeySize = srcLogRecord.Key.Length, ValueSize = effectiveSize, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in srcLogRecord) };
        }

        /// <summary>Initial expected length of value object when populated by RMW using given input</summary>
        public readonly unsafe RecordFieldInfo GetRMWInitialFieldInfo<TKey>(TKey key, ref VectorInput input)
            where TKey : IKey, allows ref struct
        {
            int effectiveWriteDesiredSize;

            if (input.WriteLengthCallback != null)
            {
                nuint size = 0;
                var sizeRef = (nint)Unsafe.AsPointer(ref size);
                var success = input.WriteLengthCallback(input.CallbackContext, 0, 0, sizeRef);
                if (success != 1 || size > int.MaxValue)
                {
                    throw new GarnetException("WriteLengthCallback failed");
                }

                effectiveWriteDesiredSize = (int)size;

                // Remember requested size for later operations
                input.WriteDesiredSize = effectiveWriteDesiredSize;
            }
            else
            {
                effectiveWriteDesiredSize = input.WriteDesiredSize;

                if (effectiveWriteDesiredSize < 0)
                {
                    effectiveWriteDesiredSize = -effectiveWriteDesiredSize;
                }
            }

            return new() { KeySize = key.KeyBytes.Length, ValueSize = effectiveWriteDesiredSize, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key) };
        }

        /// <summary>Length of value object, when populated by Upsert using given value and input</summary>
        public readonly RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, ReadOnlySpan<byte> value, ref VectorInput input)
            where TKey : IKey, allows ref struct
        => new() { KeySize = key.KeyBytes.Length, ValueSize = value.Length, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key) };

        /// <summary>Length of value object, when populated by Upsert using given value and input</summary>
        public readonly RecordFieldInfo GetUpsertFieldInfo<TKey>(TKey key, IHeapObject value, ref VectorInput input)
            where TKey : IKey, allows ref struct
        => ObjectOperationsNotExpected<RecordFieldInfo>();

        /// <summary>Length of value object, when populated by Upsert using given log record</summary>
        public readonly RecordFieldInfo GetUpsertFieldInfo<TKey, TSourceLogRecord>(TKey key, in TSourceLogRecord inputLogRecord, ref VectorInput input)
            where TKey : IKey, allows ref struct
            where TSourceLogRecord : ISourceLogRecord
        => new() { KeySize = key.KeyBytes.Length, ValueSize = inputLogRecord.ValueSpan.Length, ExtendedNamespaceSize = RecordNamespace.GetExtendedNamespaceSize(in key) };
        #endregion Variable Length

        #region InitialUpdater
        /// <inheritdoc/>
        public readonly bool NeedInitialUpdate<TKey>(TKey key, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
            where TKey : IKey, allows ref struct
        {
            Debug.Assert(key.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            // If we're in an RMW on a COW chain, we need to bail if we'd create a new record
            if (input.CopyOnWrite == VectorInput.CopyOnWriteOperation.DisallowCreate)
            {
                rmwInfo.Action = RMWAction.CancelOperation;
                return false;
            }

            // Only needed when updating ContextMetadata via RMW or the DiskANN RMW callback, all of which set WriteDesiredSize
            return input.WriteDesiredSize != 0;
        }

        /// <inheritdoc/>
        public readonly bool InitialUpdater(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
        {
            Debug.Assert(logRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            var key = logRecord.Key;
            var alignedValue = logRecord.ValueSpan;

            if (input.Callback == 0)
            {
                if (input.CopyOnWrite == VectorInput.CopyOnWriteOperation.DisallowOverwrite)
                {
                    // We're making a copy before a RMW
                    output.SpanByteAndMemory.Span.CopyTo(alignedValue);
                    return logRecord.TrySetContentLengths(logRecord.ValueSpan.Length, in sizeInfo);
                }

                Debug.Assert(logRecord.NamespaceBytes.Length == 1 && logRecord.NamespaceBytes[0] == VectorManager.MetadataNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");
                Debug.Assert(key.Length == sizeof(int), "Should have int sized key for ContextMetadata");

                // Operating on ContextMetadata

                PinnedSpanByte newMetadataValue;
                unsafe
                {
                    newMetadataValue = PinnedSpanByte.FromPinnedPointer((byte*)input.CallbackContext, VectorManager.ContextMetadata.Size);
                }

                newMetadataValue.CopyTo(alignedValue);

                return logRecord.TrySetContentLengths(logRecord.ValueSpan.Length, in sizeInfo);
            }
            else
            {
                Debug.Assert(input.WriteDesiredSize <= alignedValue.Length, "Insufficient space for initial update, this should never happen");

                // Must explicitly 0 before passing if we're doing an initial update
                alignedValue.Clear();

                unsafe
                {
                    // Callback takes: dataCallbackContext, dataPtr, dataLength
                    var callback = (delegate* unmanaged[Cdecl, SuppressGCTransition]<nint, nint, nuint, void>)input.Callback;

                    var dataPtr = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(alignedValue));
                    var dataLen = (nuint)input.WriteDesiredSize;

                    AssertAlignment(in logRecord, dataPtr);
                    callback(input.CallbackContext, dataPtr, dataLen);

                    return logRecord.TrySetContentLengths(logRecord.ValueSpan.Length, in sizeInfo);
                }
            }
        }
        #endregion InitialUpdater

        #region CopyUpdater
        /// <inheritdoc/>
        public readonly bool NeedCopyUpdate<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
            where TSourceLogRecord : ISourceLogRecord
        {
            // A COW operation shouldn't overwrite a value, that implies we raced another thread doing the COW
            if (input.CopyOnWrite == VectorInput.CopyOnWriteOperation.DisallowOverwrite)
            {
                rmwInfo.Action = RMWAction.CancelOperation;
                return false;
            }

            return input.WriteDesiredSize != 0;
        }

        /// <inheritdoc/>
        public readonly bool CopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
            where TSourceLogRecord : ISourceLogRecord
        {
            Debug.Assert(srcLogRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            var key = srcLogRecord.Key;

            var oldValueAligned = srcLogRecord.ValueSpan;
            var newValueAligned = dstLogRecord.ValueSpan;

            if (input.Callback == 0)
            {
                // We're doing a Metadata update

                Debug.Assert(srcLogRecord.NamespaceBytes[0] == VectorManager.MetadataNamespace, "Should be operating on special namespace");
                Debug.Assert(key.Length == sizeof(int), "Should have int sized key for ContextMetadata");

                // Doing a Metadata update
                Debug.Assert(srcLogRecord.ValueSpan.Length == VectorManager.ContextMetadata.Size, "Should be ContextMetadata");
                Debug.Assert(dstLogRecord.ValueSpan.Length == VectorManager.ContextMetadata.Size, "Should be ContextMetadata");
                Debug.Assert(input.CallbackContext != 0, "Should have data on VectorInput");

                ref readonly var oldMetadata = ref MemoryMarshal.Cast<byte, VectorManager.ContextMetadata>(oldValueAligned)[0];

                PinnedSpanByte newMetadataValue;
                unsafe
                {
                    newMetadataValue = PinnedSpanByte.FromPinnedPointer((byte*)input.CallbackContext, VectorManager.ContextMetadata.Size);
                }

                ref readonly var newMetadata = ref MemoryMarshal.Cast<byte, VectorManager.ContextMetadata>(newMetadataValue.ReadOnlySpan)[0];

                if (newMetadata.Version < oldMetadata.Version)
                {
                    rmwInfo.Action = RMWAction.CancelOperation;
                    return false;
                }

                newMetadataValue.CopyTo(newValueAligned);
                return dstLogRecord.TrySetContentLengths(srcLogRecord.ValueSpan.Length, in sizeInfo);
            }
            else
            {
                // WriteDesiredSize is ignored on CopyUpdate

                var srcCopy = oldValueAligned;
                var dstCopy = newValueAligned[..oldValueAligned.Length];

                srcCopy.CopyTo(dstCopy);

                unsafe
                {
                    // Callback takes: dataCallbackContext, dataPtr, dataLength
                    var callback = (delegate* unmanaged[Cdecl, SuppressGCTransition]<nint, nint, nuint, void>)input.Callback;

                    var dataPtr = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(newValueAligned));
                    var dataLen = (nuint)dstCopy.Length;

                    AssertAlignment(in srcLogRecord, dataPtr);
                    callback(input.CallbackContext, dataPtr, dataLen);
                }

                return true;

            }
        }
        #endregion CopyUpdater

        #region InPlaceUpdater
        /// <inheritdoc/>
        public readonly bool InPlaceUpdater(ref LogRecord logRecord, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
        {
            Debug.Assert(logRecord.HasNamespace, "Should never write a non-namespaced value with VectorSessionFunctions");

            // A COW operation shouldn't overwrite a value, that implies we raced another thread doing the COW
            if (input.CopyOnWrite == VectorInput.CopyOnWriteOperation.DisallowOverwrite)
            {
                rmwInfo.Action = RMWAction.CancelOperation;
                return false;
            }

            var key = logRecord.Key;

            var alignedValue = logRecord.ValueSpan;

            if (input.Callback == 0)
            {
                // We're doing a Metadata update

                Debug.Assert(logRecord.NamespaceBytes.Length == 1 && logRecord.NamespaceBytes[0] == VectorManager.MetadataNamespace, "Should be operating on special namespace");

                // Doing a Metadata update
                Debug.Assert(alignedValue.Length >= VectorManager.ContextMetadata.Size, "Should be ContextMetadata");
                Debug.Assert(input.CallbackContext != 0, "Should have data on VectorInput");
                Debug.Assert(key.Length == sizeof(int), "Should have int sized key for ContextMetadata");

                ref readonly var oldMetadata = ref MemoryMarshal.Cast<byte, VectorManager.ContextMetadata>(alignedValue)[0];

                PinnedSpanByte newMetadataValue;
                unsafe
                {
                    newMetadataValue = PinnedSpanByte.FromPinnedPointer((byte*)input.CallbackContext, VectorManager.ContextMetadata.Size);
                }

                ref readonly var newMetadata = ref MemoryMarshal.Cast<byte, VectorManager.ContextMetadata>(newMetadataValue.ReadOnlySpan)[0];

                if (newMetadata.Version < oldMetadata.Version)
                {
                    rmwInfo.Action = RMWAction.CancelOperation;
                    return false;
                }

                newMetadataValue.CopyTo(alignedValue);
                return true;
            }
            else
            {
                Debug.Assert(input.WriteDesiredSize <= alignedValue.Length, "Insufficient space for inplace update, this should never happen");

                unsafe
                {
                    // Callback takes: dataCallbackContext, dataPtr, dataLength
                    var callback = (delegate* unmanaged[Cdecl, SuppressGCTransition]<nint, nint, nuint, void>)input.Callback;

                    var dataPtr = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(alignedValue));
                    var dataLen = (nuint)input.WriteDesiredSize;

                    AssertAlignment(in logRecord, dataPtr);
                    callback(input.CallbackContext, dataPtr, dataLen);
                }

                return true;
            }
        }
        #endregion InPlaceUpdater

        /// <inheritdoc/>
        public readonly void RMWCompletionCallback(ref DiskLogRecord diskLogRecord, ref VectorInput input, ref VectorOutput output, long ctx, Status status, RecordMetadata recordMetadata)
        {
        }
        #endregion RMWs

        #region Deletes
        /// <inheritdoc/>
        public readonly bool InitialDeleter(ref LogRecord logRecord, ref DeleteInfo deleteInfo)
        {
            //Debug.Assert(key.MetadataSize == 1, "Should never delete a non-namespaced value with VectorSessionFunctions");

            functionsState.watchVersionMap.IncrementVersion(deleteInfo.KeyHash);
            return true;
        }

        /// <inheritdoc/>
        public readonly bool InPlaceDeleter(ref LogRecord logRecord, ref DeleteInfo deleteInfo)
        => InitialDeleter(ref logRecord, ref deleteInfo);
        #endregion Deletes

        #region Utilities
        /// <inheritdoc/>
        public readonly void ConvertOutputToHeap(ref VectorInput input, ref VectorOutput output)
        {
        }
        #endregion Utilities

        [DoesNotReturn]
        private static TReturn ObjectOperationsNotExpected<TReturn>([CallerMemberName] string callerName = null, [CallerLineNumber] int lineNum = -1)
        => throw new InvalidOperationException($"Object related operations are not expected, was: {callerName} on {lineNum}");

        [DoesNotReturn]
        private static TReturn LogRecordOperationsNotExpected<TReturn>([CallerMemberName] string callerName = null, [CallerLineNumber] int lineNum = -1)
        => throw new InvalidOperationException($"LogRecord related operations are not expected, was: {callerName} on {lineNum}");

        #region Post operation callbacks
        /// <inheritdoc/>
        public readonly void PostInitialWriter(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ReadOnlySpan<byte> srcValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        {
        }

        /// <inheritdoc/>
        public readonly void PostInitialWriter(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, IHeapObject srcValue, ref VectorOutput output, ref UpsertInfo upsertInfo)
        => ObjectOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public readonly void PostInitialWriter<TSourceLogRecord>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, in TSourceLogRecord inputLogRecord, ref VectorOutput output, ref UpsertInfo upsertInfo)
            where TSourceLogRecord : ISourceLogRecord
        => LogRecordOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public readonly void PostInitialUpdater(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
        {
        }

        /// <inheritdoc/>
        public readonly bool PostCopyUpdater<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, ref LogRecord dstLogRecord, in RecordSizeInfo sizeInfo, ref VectorInput input, ref VectorOutput output, ref RMWInfo rmwInfo)
            where TSourceLogRecord : ISourceLogRecord
        => true;

        /// <inheritdoc/>
        public void PostUpsertOperation<TKey, TEpochAccessor>(TKey key, ref VectorInput input, ReadOnlySpan<byte> valueSpan, ref UpsertInfo upsertInfo, TEpochAccessor epochAccessor)
            where TKey : IKey, allows ref struct
            where TEpochAccessor : IEpochAccessor
        {
        }

        /// <inheritdoc/>
        public void PostUpsertOperation<TKey, TEpochAccessor>(TKey key, ref VectorInput input, IHeapObject valueObject, ref UpsertInfo upsertInfo, TEpochAccessor epochAccessor)
            where TKey : IKey, allows ref struct
            where TEpochAccessor : IEpochAccessor
        => ObjectOperationsNotExpected<bool>();

        /// <inheritdoc/>
        public void PostRMWOperation<TKey, TEpochAccessor>(TKey key, ref VectorInput input, ref RMWInfo rmwInfo, TEpochAccessor epochAccessor)
            where TKey : IKey, allows ref struct
            where TEpochAccessor : IEpochAccessor
        {
        }

        /// <inheritdoc/>
        public void PostDeleteOperation<TKey, TEpochAccessor>(TKey key, ref DeleteInfo deleteInfo, TEpochAccessor epochAccessor)
            where TKey : IKey, allows ref struct
            where TEpochAccessor : IEpochAccessor
        {
        }

        /// <inheritdoc/>
        public readonly void PostInitialDeleter(ref LogRecord logRecord, ref DeleteInfo deleteInfo)
        {
        }
        #endregion

        /// <inheritdoc />
        public void PreSingleKeyConsistentRead(long hash)
            => readSessionState?.PreSingleKeyConsistentRead(hash);

        /// <inheritdoc />
        public void PostSingleKeyConsistentReadCallback()
            => readSessionState?.PostSingleKeyConsistentReadCallback();

        /// <inheritdoc />
        public void PreBatchKeyConsistentReadCallback(ReadOnlySpan<PinnedSpanByte> parameters)
            => readSessionState?.PreBatchKeyConsistentReadCallback(parameters);

        /// <inheritdoc />
        public bool PostBatchKeyConsistentReadCallback(int keyCount)
            => readSessionState != null && readSessionState.PostBatchKeyConsistentReadCallback(keyCount);

        /// <summary>
        /// Extract the root context (that is, with no namespace bits) for the given record.
        /// </summary>
        private static void ExtractRecordRootContext<TSourceLogRecord>(in TSourceLogRecord srcRecord, out ulong context)
            where TSourceLogRecord : ISourceLogRecord
        {
            Debug.Assert(srcRecord.HasNamespace, "Should only be called with namespace records");

            var nsBytes = srcRecord.NamespaceBytes;

            if (nsBytes.Length == 1)
            {
                context = nsBytes[0];
            }
            else if (nsBytes.Length == 4)
            {
                context = BinaryPrimitives.ReadUInt32LittleEndian(nsBytes);
            }
            else
            {
                context = BinaryPrimitives.ReadUInt64LittleEndian(nsBytes);
            }

            // Mask off the namespace bits
            context &= ~(VectorManager.ContextStep - 1);
        }

        [Conditional("DEBUG")]
        private static void AssertAlignment<TSourceLogRecord>(in TSourceLogRecord record, nint dataPtr)
            where TSourceLogRecord : ISourceLogRecord
        {
            var nsBytes = record.NamespaceBytes;
            var ns = nsBytes.Length == 1 ? nsBytes[0] : BinaryPrimitives.ReadInt32LittleEndian(nsBytes);
            Debug.Assert((((ulong)ns & (VectorManager.ContextStep - 1)) is DiskANNService.InternalIdMap or DiskANNService.Attributes) || (dataPtr % 4) == 0, "About to pass unaligned value to DiskANN");
        }
    }
}