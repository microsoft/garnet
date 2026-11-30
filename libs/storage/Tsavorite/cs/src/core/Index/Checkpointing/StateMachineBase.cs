// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;

namespace Tsavorite.core
{
    /// <summary>
    /// Abstract base class for IStateMachine that implements that state machine logic
    /// with IStateMachineTasks
    /// </summary>
    internal abstract class StateMachineBase : IStateMachine
    {
        readonly IStateMachineTask[] tasks;

        /// <summary>
        /// Construct a new SynchronizationStateMachine with the given tasks. The order of tasks given is the
        /// order they are executed on each state machine.
        /// </summary>
        /// <param name="tasks">The ISynchronizationTasks to run on the state machine</param>
        protected StateMachineBase(params IStateMachineTask[] tasks)
        {
            this.tasks = tasks;
        }

        /// <inheritdoc />
        public abstract SystemState NextState(SystemState start);

        /// <inheritdoc />
        public void GlobalBeforeEnteringState(SystemState next, StateMachineDriver stateMachineDriver)
        {
            foreach (var task in tasks)
                task.GlobalBeforeEnteringState(next, stateMachineDriver);
        }

        /// <inheritdoc />
        public void GlobalAfterEnteringState(SystemState next, StateMachineDriver stateMachineDriver)
        {
            foreach (var task in tasks)
                task.GlobalAfterEnteringState(next, stateMachineDriver);
        }

        /// <inheritdoc />
        public void OnAbort(StateMachineDriver stateMachineDriver, Exception exception)
        {
            // Each task releases what it acquired, and nothing repeats this cleanup, so every task's OnAbort runs even if an earlier one
            // throws. What they threw is then rethrown, for the driver to log; it never replaces the exception that aborted the state machine.
            List<Exception> failures = null;
            foreach (var task in tasks)
            {
                try
                {
                    task.OnAbort(stateMachineDriver, exception);
                }
                catch (Exception e)
                {
                    (failures ??= []).Add(e);
                }
            }

            if (failures is null)
                return;
            if (failures.Count == 1)
                ExceptionDispatchInfo.Throw(failures[0]);
            throw new AggregateException(failures);
        }
    }
}