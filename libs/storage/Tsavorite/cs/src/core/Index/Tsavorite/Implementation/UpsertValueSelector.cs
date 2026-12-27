// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    public unsafe partial class TsavoriteKV<TStoreFunctions, TAllocator> where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>
        /// Eliminates switching on type of value or another variable to determine which overloaded value-taking method to call.
        /// </summary>
        /// <remarks>
        /// Implementations implement these members explicitly, with <see cref="MethodImplOptions.AggressiveInlining"/>. An implicit implementation
        /// of a member with an <c>in</c> parameter gets a compiler-generated forwarding method, because the parameter's signature differs between
        /// the interface and a non-virtual method; calls land on that method, which does not carry the attribute.
        /// </remarks>
        internal interface IUpsertValueSelector
        {
            static abstract RecordSizeInfo GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TAllocator allocator, TKey key,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
                where TKey : IKey, allows ref struct
                where TSourceLogRecord : ISourceLogRecord
                where TVariableLengthInput : IVariableLengthInput<TInput>;

            static abstract bool InitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                where TSourceLogRecord : ISourceLogRecord
                where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>;

            static abstract void PostInitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                where TSourceLogRecord : ISourceLogRecord
                where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>;

            static abstract bool InPlaceWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                where TSourceLogRecord : ISourceLogRecord
                where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>;

            static abstract void PostUpsertOperation<TKey, TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper, TEpochAccessor>(TKey key, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions, TEpochAccessor epochAccessor)
                where TKey : IKey, allows ref struct
                where TSourceLogRecord : ISourceLogRecord
                where TSessionFunctionsWrapper : ISessionFunctionsWrapper<TInput, TOutput, TContext, TStoreFunctions, TAllocator>
                where TEpochAccessor : IEpochAccessor;
        }

        internal struct SpanUpsertValueSelector : IUpsertValueSelector
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static RecordSizeInfo IUpsertValueSelector.GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TAllocator allocator, TKey key,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
                => allocator.GetUpsertRecordSize(key, valueSpan, ref input, varlenInput);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InitialWriter(ref logRecord, in sizeInfo, ref input, valueSpan, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostInitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.PostInitialWriter(ref logRecord, in sizeInfo, ref input, valueSpan, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InPlaceWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InPlaceWriter(ref logRecord, ref input, valueSpan, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostUpsertOperation<TKey, TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper, TEpochAccessor>(TKey key, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions, TEpochAccessor epochAccessor)
                => sessionFunctions.PostUpsertOperation(key, ref input, valueSpan, ref upsertInfo, epochAccessor);
        }

        internal struct ObjectUpsertValueSelector : IUpsertValueSelector
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static RecordSizeInfo IUpsertValueSelector.GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TAllocator allocator, TKey key,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
                => allocator.GetUpsertRecordSize(key, valueObject, ref input, varlenInput);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InitialWriter(ref logRecord, in sizeInfo, ref input, valueObject, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostInitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.PostInitialWriter(ref logRecord, in sizeInfo, ref input, valueObject, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InPlaceWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InPlaceWriter(ref logRecord, ref input, valueObject, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostUpsertOperation<TKey, TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper, TEpochAccessor>(TKey key, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions, TEpochAccessor epochAccessor)
                => sessionFunctions.PostUpsertOperation(key, ref input, valueObject, ref upsertInfo, epochAccessor);
        }

        internal struct LogRecordUpsertValueSelector : IUpsertValueSelector
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static RecordSizeInfo IUpsertValueSelector.GetUpsertRecordSize<TKey, TSourceLogRecord, TInput, TVariableLengthInput>(TAllocator allocator, TKey key,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TInput input, TVariableLengthInput varlenInput)
                => allocator.GetUpsertRecordSize(key, in inputLogRecord, ref input, varlenInput);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InitialWriter(ref logRecord, in sizeInfo, ref input, in inputLogRecord, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostInitialWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, in RecordSizeInfo sizeInfo, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.PostInitialWriter(ref logRecord, in sizeInfo, ref input, in inputLogRecord, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static bool IUpsertValueSelector.InPlaceWriter<TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper>(ref LogRecord logRecord, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref TOutput output, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions)
                => sessionFunctions.InPlaceWriter(ref logRecord, ref input, in inputLogRecord, ref output, ref upsertInfo);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            static void IUpsertValueSelector.PostUpsertOperation<TKey, TSourceLogRecord, TInput, TOutput, TContext, TSessionFunctionsWrapper, TEpochAccessor>(TKey key, ref TInput input,
                    ReadOnlySpan<byte> valueSpan, IHeapObject valueObject, in TSourceLogRecord inputLogRecord, ref UpsertInfo upsertInfo, TSessionFunctionsWrapper sessionFunctions, TEpochAccessor epochAccessor)
            {
                if (!inputLogRecord.DataHeader.ValueIsObject)
                    sessionFunctions.PostUpsertOperation(key, ref input, inputLogRecord.ValueSpan, ref upsertInfo, epochAccessor);
                else
                    sessionFunctions.PostUpsertOperation(key, ref input, inputLogRecord.ValueObject, ref upsertInfo, epochAccessor);
            }
        }
    }
}