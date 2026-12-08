// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.CompilerServices;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Grows a database's hash index while its AOF is replayed, by the rule the index auto-grow task applies to live
    /// traffic: double the index once its overflow buckets exceed <see cref="GarnetServerOptions.IndexResizeThreshold"/>
    /// percent of its main buckets, up to <see cref="GarnetServerOptions.AdjustedIndexMaxCacheLines"/>.
    /// </summary>
    /// <remarks>
    /// Without a checkpoint, recovery starts the index at the configured index size however far it grew before, and the
    /// auto-grow task starts only after recovery. Replay also inserts keys far faster than that task samples, so it checks
    /// the rule itself. <see cref="GrowIfNeeded"/> must only be called where no replay session holds epoch protection or an
    /// open transaction and no replay thread is waiting on the caller, because a grow waits for both to drain.
    /// </remarks>
    internal sealed class ReplayIndexGrowth
    {
        readonly TsavoriteKV<StoreFunctions, StoreAllocator> store;
        readonly StateMachineDriver stateMachineDriver;
        readonly long indexMaxSize;
        readonly int indexResizeThreshold;
        readonly int dbId;
        readonly ILogger logger;

        /// <summary>Overflow bucket count above which the rule is evaluated; <see cref="long.MaxValue"/> once the index
        /// cannot grow.</summary>
        long growTrigger;

        /// <summary>
        /// Create a grower for the index of <paramref name="db"/>.
        /// </summary>
        /// <param name="db">Database being replayed.</param>
        /// <param name="serverOptions">Server options holding the index resize threshold and max size.</param>
        /// <param name="logger">Logger</param>
        public ReplayIndexGrowth(GarnetDatabase db, GarnetServerOptions serverOptions, ILogger logger)
        {
            store = db.Store;
            stateMachineDriver = db.StateMachineDriver;
            indexMaxSize = serverOptions.AdjustedIndexMaxCacheLines;
            indexResizeThreshold = serverOptions.IndexResizeThreshold;
            dbId = db.Id;
            this.logger = logger;
            growTrigger = GetGrowTrigger();
        }

        /// <summary>
        /// Grow the index if it has more overflow buckets than the resize threshold allows and is below its max size.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void GrowIfNeeded()
        {
            if (store.OverflowBucketAllocations > growTrigger)
                Grow();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        void Grow()
        {
            // Re-read the size: a grow by the auto-grow task, which runs during a replica's replay, moves the trigger.
            var indexSize = store.IndexSize;
            var overflowCount = store.OverflowBucketAllocations;
            if (indexSize < indexMaxSize && overflowCount > GetResizeTrigger(indexSize))
            {
                logger?.LogInformation("AOF replay: {overflowCount} overflow buckets exceed {indexResizeThreshold}% of {indexSize} index buckets. Doubling index size (DB ID: {id})",
                    overflowCount, indexResizeThreshold, indexSize, dbId);

                // A false return means another state machine, such as a checkpoint, is running. Wait for it; the next
                // call evaluates the index it leaves.
                if (!AsyncUtils.BlockingWait(store.GrowIndexAsync()))
                    _ = AsyncUtils.BlockingWait(stateMachineDriver.CompleteAsync());
            }

            growTrigger = GetGrowTrigger();
        }

        long GetResizeTrigger(long indexSize) => indexSize * indexResizeThreshold / 100;

        long GetGrowTrigger()
        {
            var indexSize = store.IndexSize;
            return indexSize < indexMaxSize ? GetResizeTrigger(indexSize) : long.MaxValue;
        }
    }
}