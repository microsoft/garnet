// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using Garnet.common;
using Garnet.server;
using Tsavorite.core;

namespace Garnet.cluster
{
    internal sealed unsafe partial class MigrateSession
    {
        internal sealed unsafe class StoreScan<TBatchProtection> : IScanIteratorFunctions
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            readonly MigrateOperation<TBatchProtection> migrateOperation;
            readonly ArgSliceVector destination;
            readonly bool trackDeferredRecords;
            readonly CancellationToken cancellationToken;

            /// <summary>
            /// Gather the keys of migrating slots into <paramref name="destination"/>.
            /// </summary>
            /// <param name="migrateOperation">Worker that owns the scan.</param>
            /// <param name="destination">Collection that receives the batch's keys.</param>
            /// <param name="trackDeferredRecords">Read values and set aside vector set and RangeIndex records,
            /// which are migrated after the scan, instead of gathering them as keys.</param>
            /// <param name="cancellationToken">Cancels the scan.</param>
            internal StoreScan(MigrateOperation<TBatchProtection> migrateOperation, ArgSliceVector destination, bool trackDeferredRecords, CancellationToken cancellationToken = default)
            {
                this.migrateOperation = migrateOperation;
                this.destination = destination;
                this.trackDeferredRecords = trackDeferredRecords;
                this.cancellationToken = cancellationToken;
            }

            public bool OnStart(long beginAddress, long endAddress) => true;

            public bool IncludeValues => trackDeferredRecords;

            public void OnStop(bool completed, long numberOfRecords) { }

            public void OnException(Exception exception, long numberOfRecords) { }

            public bool Reader<TSourceLogRecord>(in TSourceLogRecord srcLogRecord, RecordMetadata recordMetadata, long numberOfRecords, out CursorRecordResult cursorRecordResult)
                where TSourceLogRecord : ISourceLogRecord
            {
                cursorRecordResult = CursorRecordResult.Accept;

                migrateOperation.ThrowIfCancelled();
                cancellationToken.ThrowIfCancellationRequested();

                // Do not send key if it is expired
                if (!srcLogRecord.Info.Tombstone && ClusterSession.Expired(in srcLogRecord))
                    return true;

                if (srcLogRecord.HasNamespace)
                {
                    // Migrating a Vector Set element
                    if (migrateOperation.ContainsNamespace(srcLogRecord.NamespaceBytes) &&
                        !destination.TryAddItem(srcLogRecord.NamespaceBytes, srcLogRecord.KeyBytes))
                    {
                        cursorRecordResult = CursorRecordResult.EndBatch | CursorRecordResult.RetryLastRecord;
                        return true;
                    }
                }
                else
                {
                    var key = srcLogRecord.Key;
                    var slot = HashSlotUtils.HashSlot(key);

                    // Check if key belongs to slot that is being migrated and if it can be added to our buffer
                    if (migrateOperation.Contains(slot))
                    {
                        if (trackDeferredRecords)
                        {
                            switch (srcLogRecord.RecordType)
                            {
                                case RangeIndexManager.RangeIndexRecordType:
                                    // RangeIndex keys need out-of-band migration (snapshot + chunks)
                                    migrateOperation.AddRangeIndexKey(key.ToArray());
                                    return true;
                                case VectorManager.RecordType:
                                    // We can't delete the vector set _yet_ nor can we migrate it,
                                    // we just need to remember it to migrate once the associated namespaces are all moved over

                                    // Track expiration (if any) as a concrete date rather than offset since it may be a bit before we shove the bytes across the wire
                                    DateTime? expiration = srcLogRecord.DataHeader.HasExpiration ? new DateTime(srcLogRecord.Expiration, DateTimeKind.Utc) : null;
                                    migrateOperation.EncounteredVectorSet(key.ToArray(), srcLogRecord.ValueSpan.ToArray(), expiration);
                                    return true;
                            }
                        }

                        // Every other record (and every record when not tracking deferred records) joins the batch
                        if (!destination.TryAddItem(key))
                        {
                            cursorRecordResult = CursorRecordResult.EndBatch | CursorRecordResult.RetryLastRecord;
                            return true;
                        }
                    }
                }

                return true;
            }
        }
    }
}