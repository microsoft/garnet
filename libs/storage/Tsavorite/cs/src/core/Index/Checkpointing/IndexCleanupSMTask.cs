// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;

namespace Tsavorite.core
{
    /// <summary>
    /// Raises the index floor to BeginAddress, which raises the store's address limits. Every main-log address that is expanded from the index floor
    /// must be at or above it: those in index entries, in revivification free-list entries, and in read-cache records' previous addresses. So the
    /// cleanup clears the index entries below the target and empties the free lists, with the read cache empty, before it raises the floor.
    /// </summary>
    /// <remarks>
    /// <list type="number">
    ///     <item>PREPARE_INDEX_CLEANUP, before it is published: take BeginAddress as the target, and empty the read cache and keep it empty.</item>
    ///     <item>PREPARE_INDEX_CLEANUP, after every thread has refreshed its epoch, so every operation that read an older BeginAddress has
    ///         finished its index compare-and-swap: clear the index entries below the target, and empty the free lists.</item>
    ///     <item>IN_PROGRESS_INDEX_CLEANUP, before it is published: raise the index floor to the target.</item>
    ///     <item>IN_PROGRESS_INDEX_CLEANUP, after every thread has refreshed its epoch, so no thread expands with the older floor: raise the safe index
    ///         floor, and with it the address limits.</item>
    ///     <item>REST: allow read-cache insertions again.</item>
    /// </list>
    /// Sessions take no action in these phases, and the version does not change.
    /// </remarks>
    internal sealed class IndexCleanupSMTask<TStoreFunctions, TAllocator> : IStateMachineTask
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        /// <summary>The store whose index floor this cleanup raises.</summary>
        readonly TsavoriteKV<TStoreFunctions, TAllocator> store;

        /// <summary>Cancels the cleanup's scan of the hash index; a cancelled scan throws, which aborts the cleanup.</summary>
        readonly CancellationToken cancellationToken;

        /// <summary>
        /// The address to which this cleanup raises the index floor: BeginAddress when the cleanup starts (PREPARE_INDEX_CLEANUP). The scan clears every
        /// index entry below it and empties the revivification free lists, and only then is the floor raised to it.
        /// </summary>
        long targetFloor;

        /// <summary>Create the task for one index cleanup.</summary>
        /// <param name="store">The store whose index floor this cleanup raises.</param>
        /// <param name="cancellationToken">Cancels the cleanup's scan of the hash index; a cancelled scan throws, which aborts the cleanup.</param>
        public IndexCleanupSMTask(TsavoriteKV<TStoreFunctions, TAllocator> store, CancellationToken cancellationToken)
        {
            this.store = store;
            this.cancellationToken = cancellationToken;
        }

        /// <inheritdoc />
        public void GlobalBeforeEnteringState(SystemState next, StateMachineDriver stateMachineDriver)
        {
            switch (next.Phase)
            {
                case Phase.PREPARE_INDEX_CLEANUP:
                    targetFloor = store.hlogBase.BeginAddress;

                    // A read-cache record's main-log previous address is expanded from the floor, so the read cache stays empty while the floor rises.
                    if (store.UseReadCache)
                        store.SuspendReadCacheInsertionsAndEvict();
                    break;

                case Phase.IN_PROGRESS_INDEX_CLEANUP:
                    store.RaiseIndexFloor(targetFloor);
                    break;

                case Phase.REST:
                    if (store.UseReadCache)
                        store.ResumeReadCacheInsertions();
                    break;

                default:
                    throw new TsavoriteException("Invalid Enum Argument");
            }
        }

        /// <inheritdoc />
        public void GlobalAfterEnteringState(SystemState next, StateMachineDriver stateMachineDriver)
        {
            switch (next.Phase)
            {
                case Phase.PREPARE_INDEX_CLEANUP:
                    // This runs as an epoch-drain action, possibly on a thread running an operation, so the scan runs on its own task, and the
                    // driver waits for it before it leaves this phase. A cancelled scan throws, which aborts the cleanup.
                    stateMachineDriver.AddToWaitingList(Task.Run(() => store.ClearAddressesBelowFloorTarget(targetFloor, cancellationToken)),
                        StateMachineTaskType.IndexCleanupSMTaskScan);
                    break;

                case Phase.IN_PROGRESS_INDEX_CLEANUP:
                    store.RaiseSafeIndexFloor(targetFloor);
                    break;
            }
        }

        /// <inheritdoc />
        public void OnAbort(StateMachineDriver stateMachineDriver, Exception exception)
        {
            // Mirrors the Phase.REST handling above, which an aborted state machine never reaches. A floor raised before the abort is safe:
            // the scan completed before it rose, and the limits still come from the older safe floor.
            if (store.UseReadCache)
                store.ResumeReadCacheInsertions();
        }
    }
}