// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        IStreamingSnapshotIteratorFunctions streamingSnapshotIteratorFunctions;
        long scannedUntilAddressCursor;
        long numberOfRecords;

        class StreamingSnapshotSessionFunctions : SessionFunctionsBase<Empty, Empty, Empty>
        {

        }

        class ScanPhase1Functions : IScanIteratorFunctions
        {
            readonly IStreamingSnapshotIteratorFunctions streamingSnapshotIteratorFunctions;
            readonly Guid checkpointToken;
            readonly long currentVersion;
            readonly long nextVersion;
            public long numberOfRecords;

            public ScanPhase1Functions(IStreamingSnapshotIteratorFunctions streamingSnapshotIteratorFunctions, Guid checkpointToken, long currentVersion, long nextVersion)
            {
                this.streamingSnapshotIteratorFunctions = streamingSnapshotIteratorFunctions;
                this.checkpointToken = checkpointToken;
                this.currentVersion = currentVersion;
                this.nextVersion = nextVersion;
            }

            /// <inheritdoc />
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;
                return streamingSnapshotIteratorFunctions.Reader(in srcLogRecord, recordMetadata, numberOfRecords);
            }

            /// <inheritdoc />
            public void OnException(Exception exception, long numberOfRecords)
                => streamingSnapshotIteratorFunctions.OnException(exception, numberOfRecords);

            /// <inheritdoc />
            public bool OnStart(long beginAddress, long endAddress)
                => streamingSnapshotIteratorFunctions.OnStart(checkpointToken, currentVersion, nextVersion);

            /// <inheritdoc />
            public void OnStop(bool completed, long numberOfRecords)
            {
                this.numberOfRecords = numberOfRecords;
            }
        }

        internal void StreamingSnapshotScanPhase1()
        {
            try
            {
                // Iterate all the read-only records in the store
                scannedUntilAddressCursor = Log.SafeReadOnlyAddress;
                var scanFunctions = new ScanPhase1Functions(streamingSnapshotIteratorFunctions, _hybridLogCheckpointToken, _hybridLogCheckpoint.info.version, _hybridLogCheckpoint.info.nextVersion);
                using var s = NewSession<ITsavoriteScanIterator, Empty, Empty, Empty, StreamingSnapshotSessionFunctions>(new());
                long cursor = 0;
                _ = s.ScanCursor(ref cursor, long.MaxValue, scanFunctions, scannedUntilAddressCursor);
                this.numberOfRecords = scanFunctions.numberOfRecords;
            }
            catch (Exception e)
            {
                logger?.LogError(e, "Exception in StreamingSnapshotScanPhase1");
                throw;
            }
        }

        class ScanPhase2Functions : IScanIteratorFunctions
        {
            readonly IStreamingSnapshotIteratorFunctions streamingSnapshotIteratorFunctions;
            readonly long phase1NumberOfRecords;

            public ScanPhase2Functions(IStreamingSnapshotIteratorFunctions streamingSnapshotIteratorFunctions, long acceptedRecordCount)
            {
                this.streamingSnapshotIteratorFunctions = streamingSnapshotIteratorFunctions;
                this.phase1NumberOfRecords = acceptedRecordCount;
            }

            /// <inheritdoc />
            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;
                return streamingSnapshotIteratorFunctions.Reader(in srcLogRecord, recordMetadata, numberOfRecords);
            }

            /// <inheritdoc />
            public void OnException(Exception exception, long numberOfRecords)
                => streamingSnapshotIteratorFunctions.OnException(exception, numberOfRecords);

            /// <inheritdoc />
            public bool OnStart(long beginAddress, long endAddress) => true;

            /// <inheritdoc />
            public void OnStop(bool completed, long numberOfRecords)
                => streamingSnapshotIteratorFunctions.OnStop(completed, phase1NumberOfRecords + numberOfRecords);
        }

        internal void StreamingSnapshotScanPhase2()
        {
            try
            {
                // Compaction copies completed before this registration are included in the tail sampled below.
                // Later compactions must retain originals until all scan callbacks and pending lookups finish.
                using var retention = hlogBase.RetainBeginAddress(scannedUntilAddressCursor);
                var untilAddress = hlogBase.GetTailAddress();

                // Iterate all the (v) records in the store
                var scanFunctions = new ScanPhase2Functions(streamingSnapshotIteratorFunctions, this.numberOfRecords);
                using var s = NewSession<ITsavoriteScanIterator, Empty, Empty, Empty, StreamingSnapshotSessionFunctions>(new());

                // Skip every invalid record, including elided ones, rather than pushing an elided record whose key has a record past
                // the bound, as other bounded lookups do (see ConditionalScanPush). A record elided before the tail sample is not in
                // this checkpoint's version: its key was updated below the bound, or deleted. IsFrozen keeps old-version records from
                // being elided after the version change, so a record elided after the sample is a new-version record, and the
                // replica's AOF replay recreates its key. Pushing elided records would also resurrect deleted values: a key deleted
                // in this version and re-created after the sample has a record past the bound, so its pre-delete record would be pushed.
                _ = s.ScanCursor(ref scannedUntilAddressCursor, long.MaxValue, scanFunctions, endAddress: untilAddress, validateCursor: false,
                    maxAddress: untilAddress, resetCursor: true, includeTombstones: false, skipInvalidRecords: true);

            }
            catch (Exception e)
            {
                logger?.LogError(e, "Exception in StreamingSnapshotScanPhase2");
                throw;
            }
            finally
            {
                ClearStreamingSnapshotState();
            }
        }

        internal void ClearStreamingSnapshotState()
        {
            scannedUntilAddressCursor = 0;
            numberOfRecords = 0;
            streamingSnapshotIteratorFunctions = null;
        }
    }
}