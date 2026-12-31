// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Tsavorite.core
{
    /// <summary>
    /// Raises the index floor to BeginAddress (see <see cref="IndexCleanupSMTask{TStoreFunctions, TAllocator}"/>)
    /// </summary>
    internal sealed class IndexCleanupSM : StateMachineBase
    {
        /// <summary>
        /// Constructs a new IndexCleanupSM
        /// </summary>
        /// <param name="tasks">The cleanup's task, an <see cref="IndexCleanupSMTask{TStoreFunctions, TAllocator}"/>.</param>
        public IndexCleanupSM(params IStateMachineTask[] tasks) : base(tasks)
        {
        }

        /// <inheritdoc />
        public override SystemState NextState(SystemState start)
        {
            var nextState = SystemState.Copy(ref start);
            nextState.Phase = start.Phase switch
            {
                Phase.REST => Phase.PREPARE_INDEX_CLEANUP,
                Phase.PREPARE_INDEX_CLEANUP => Phase.IN_PROGRESS_INDEX_CLEANUP,
                Phase.IN_PROGRESS_INDEX_CLEANUP => Phase.REST,
                _ => throw new TsavoriteException("Invalid Enum Argument"),
            };
            return nextState;
        }
    }
}