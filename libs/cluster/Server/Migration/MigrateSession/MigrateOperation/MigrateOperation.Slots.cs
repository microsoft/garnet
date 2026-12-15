// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

#if DEBUG
using Garnet.common;
#endif

namespace Garnet.cluster
{
    internal sealed partial class MigrateSession
    {
        internal sealed partial class MigrateOperation<TBatchProtection>
            where TBatchProtection : struct, IMigrationBatchProtection<TBatchProtection>
        {
            /// <summary>
            /// Migrate slot key batches: gather a batch, protect it, ship it, delete it, then gather the next one.
            /// </summary>
            /// <param name="beginAddress">Start of this worker's disjoint scan range.</param>
            /// <param name="endAddress">End of this worker's scan range.</param>
            /// <param name="maxAddress">Shared snapshot boundary for liveness checks.</param>
            public async Task<bool> MigrateSlotsAsync(long beginAddress, long endAddress, long maxAddress)
            {
                using var scanSession = session.GetLocalSession();
                var token = session.migrationCancellationToken;
                var batch = BatchKeys;

                var batchStart = beginAddress;
                var cursor = ScanBatch(beginAddress);
                while (!batch.IsEmpty)
                {
                    token.ThrowIfCancellationRequested();
                    PrepareBatch(batchStart, cursor);
                    PublishStateTransition(BatchState.Transmitting);
#if DEBUG
                    await ExceptionInjectionHelper.ResetAndWaitAsync(ExceptionInjectionType.Migration_Slot_Keys_Transmitting).ConfigureAwait(false);
#endif
                    if (!await session.WaitForConfigPropagationAsync().ConfigureAwait(false))
                    {
                        session.logger?.LogError("Failed to protect migration batch");
                        return false;
                    }

                    if (!await TransmitSlotsAsync().ConfigureAwait(false))
                        return false;

                    if (TBatchProtection.RequiresLocalDelete)
                    {
                        PublishStateTransition(BatchState.Deleting);
                        if (!await session.WaitForConfigPropagationAsync().ConfigureAwait(false))
                        {
                            session.logger?.LogError("Failed to protect migration batch deletion");
                            return false;
                        }
                        DeleteKeys();
                    }

                    // Releasing protection needs no barrier: a request that still sees the previous state waits and retries,
                    // and the next batch's keys are not protected until its Transmitting barrier.
                    PublishStateTransition(BatchState.Idle);

                    batch.Clear();
                    batchStart = cursor;
                    if (cursor < endAddress)
                        cursor = ScanBatch(cursor);
                }

                return true;

                long ScanBatch(long cursor)
                {
                    token.ThrowIfCancellationRequested();
                    var scanner = new StoreScan<TBatchProtection>(this, batch, trackDeferredRecords: false, token);
                    scanSession.BasicGarnetApi.IterateStore(ref scanner, ref cursor, endAddress, maxAddress, includeTombstones: true);
                    token.ThrowIfCancellationRequested();
                    return cursor;
                }
            }
        }
    }
}