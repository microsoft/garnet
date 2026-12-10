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
        internal sealed partial class MigrateOperation<TFilter>
            where TFilter : struct, IBloomFilter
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
                var batch = sketch.argSliceVector;

                var cursor = ScanBatch(beginAddress);
                while (!batch.IsEmpty)
                {
                    token.ThrowIfCancellationRequested();
                    sketch.RebuildMembership();
                    sketch.SetStatus(SketchStatus.TRANSMITTING);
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

                    sketch.SetStatus(SketchStatus.DELETING);
                    if (!await session.WaitForConfigPropagationAsync().ConfigureAwait(false))
                    {
                        session.logger?.LogError("Failed to protect migration batch deletion");
                        return false;
                    }
                    DeleteKeys();
                    sketch.SetStatus(SketchStatus.MIGRATED);

                    batch.Clear();
                    if (cursor < endAddress)
                        cursor = ScanBatch(cursor);
                }

                sketch.RetireBatch();
                return true;

                long ScanBatch(long cursor)
                {
                    token.ThrowIfCancellationRequested();
                    var scanner = new StoreScan<TFilter>(this, batch, token);
                    scanSession.BasicGarnetApi.IterateStore(ref scanner, ref cursor, endAddress, maxAddress, includeTombstones: true);
                    token.ThrowIfCancellationRequested();
                    return cursor;
                }
            }
        }
    }
}