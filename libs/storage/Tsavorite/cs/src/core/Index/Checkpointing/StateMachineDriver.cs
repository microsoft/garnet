// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    /// <summary>
    /// Driver for the state machine. This class is responsible for executing the state machine.
    /// </summary>
    public class StateMachineDriver
    {
        // Globally published phase and version.
        SystemState systemState;

        // The single state machine currently owning this driver; null while idle.
        IStateMachine stateMachine;

        // Already-started tasks that must complete before the driver can leave the current phase.
        // ProcessWaitingListAsync awaits these only after the transition-in epoch barrier completes.
        readonly List<(Task task, StateMachineTaskType type)> waitingList;

        // Completion source for the entire state-machine run, not an individual phase transition.
        TaskCompletionSource<bool> stateMachineCompleted;

        // Semaphore associated with the currently published state. MakeTransitionWorker releases it after
        // prior-epoch participants have advanced or suspended and GlobalAfterEnteringState has completed.
        // This does not include completion of tasks in waitingList.
        SemaphoreSlim waitForTransitionIn;

        // The transition worker for the currently published state; see TransitionWorker. Only the driver path reads or writes it.
        TransitionWorker transitionWorker;

        // Semaphore associated with the currently published state. GlobalStateMachineStep releases it as
        // soon as the next state is published; it does not wait for the transition-in epoch barrier.
        SemaphoreSlim waitForTransitionOut;

        // Version whose active transactions must drain before the state machine can advance.
        long lastVersion;
        TaskCompletionSource<bool> lastVersionTransactionsDone;

        List<IStateMachineCallback> callbacks;
        readonly LightEpoch epoch;
        readonly ILogger logger;

        // Active transaction counts are indexed by version parity; only two adjacent versions can be active.
        readonly long[] NumActiveTransactions;

        public SystemState SystemState => SystemState.Copy(ref systemState);

        /// <summary>
        /// The transition worker of one published state: the epoch action that runs the state machine's GlobalAfterEnteringState hooks for that
        /// state once every participant still announcing the prior epoch has advanced or suspended, and then releases the state's transition-in
        /// semaphore.
        /// </summary>
        /// <remarks>
        /// An epoch action cannot be removed once queued, and it runs on whatever thread next refreshes or suspends its epoch past the prior
        /// one. That can be long after its run was aborted and a newer run started: the epoch holder that keeps it queued may be what stalled
        /// the run. So the worker is an object created when its state is published, rather than a method that reads the driver's fields when
        /// it runs, and it provides two things those fields cannot:
        /// <list type="bullet">
        /// <item>It binds the action to its own run. It captures its run's state machine and semaphore, and keeps its own exception, which only
        /// its run's driver path rethrows. A late action therefore never reads fields that the abort has cleared, and never acts on a newer
        /// run's state machine, exception, or semaphore.</item>
        /// <item>Its <see cref="state"/> word decides between the action and the abort, which cannot dequeue it. The abort changes Pending to
        /// Aborted, and the action runs its hooks only if it first changes Pending to Running, so exactly one of them proceeds. The abort waits
        /// only for an action that is already Running: waiting for a queued one would hang the abort if the epoch holder that keeps it queued
        /// is what stalled the run.</item>
        /// </list>
        /// </remarks>
        sealed class TransitionWorker(IStateMachine stateMachine, SystemState nextState, SemaphoreSlim transitionIn)
        {
            /// <summary>Not yet started: its run's abort can still keep it from running.</summary>
            internal const int Pending = 0;

            /// <summary>Running the hooks; its run's abort waits for it.</summary>
            internal const int Running = 1;

            /// <summary>The hooks have finished, and <see cref="transitionIn"/> is released.</summary>
            internal const int Done = 2;

            /// <summary>Its run was aborted before it started; it never runs, and the abort released <see cref="transitionIn"/>.</summary>
            internal const int Aborted = 3;

            /// <summary>Pending, then Running and Done, or Aborted; changed from Pending only by compare-and-swap.</summary>
            internal int state;

            /// <summary>The state machine of the run that published <see cref="nextState"/>.</summary>
            internal readonly IStateMachine stateMachine = stateMachine;

            /// <summary>The state whose after-entering hooks this worker runs.</summary>
            internal readonly SystemState nextState = nextState;

            /// <summary>The run's transition-in semaphore for <see cref="nextState"/>; released, without limit, when the worker finishes.</summary>
            internal readonly SemaphoreSlim transitionIn = transitionIn;

            /// <summary>What the hooks threw, if anything; set before <see cref="transitionIn"/> is released, and rethrown on the driver path.</summary>
            internal Exception exception;
        }

        public StateMachineDriver(LightEpoch epoch, ILogger logger = null)
        {
            this.epoch = epoch;
            this.systemState = SystemState.Make(Phase.REST, 1);
            this.waitingList = [];
            this.NumActiveTransactions = new long[2];
            this.logger = logger;
        }

        public void SetSystemState(SystemState state)
            => systemState = SystemState.Copy(ref state);

        internal long GetNumActiveTransactions(long txnVersion)
            => Interlocked.Read(ref NumActiveTransactions[txnVersion & 0x1]);

        void IncrementActiveTransactions(long txnVersion)
            => _ = Interlocked.Increment(ref NumActiveTransactions[txnVersion & 0x1]);

        void DecrementActiveTransactions(long txnVersion)
        {
            if (Interlocked.Decrement(ref NumActiveTransactions[txnVersion & 0x1]) == 0)
            {
                var _lastVersionTransactionsDone = lastVersionTransactionsDone;
                if (_lastVersionTransactionsDone != null && txnVersion == lastVersion)
                {
                    _lastVersionTransactionsDone.TrySetResult(true);
                }
            }
        }

        internal void TrackLastVersion(long version)
        {
            if (GetNumActiveTransactions(version) > 0)
            {
                // Set version number first, then create TCS
                lastVersion = version;
                lastVersionTransactionsDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            // We have to re-check the number of active transactions after assigning lastVersion and lastVersionTransactionsDone
            if (GetNumActiveTransactions(version) > 0)
                AddToWaitingList(lastVersionTransactionsDone.Task, StateMachineTaskType.LastVersionTransactionsDone);
        }

        internal void ResetLastVersion()
        {
            // First null TCS, then reset version number
            lastVersionTransactionsDone = null;
            lastVersion = 0;
        }

        /// <summary>
        /// Acquire a transaction version - this should be called before
        /// BeginLockable is called for all sessions in the transaction.
        /// </summary>
        /// <returns></returns>
        public long AcquireTransactionVersion()
        {
            var isProtected = epoch.ThisInstanceProtected();
            if (!isProtected)
                epoch.Resume();
            try
            {
                // We create a barrier preventing new transactions from starting in the PREPARE_GROW phase
                // since the lock table needs to be drained and transferred to the larger hash index.
                while (systemState.Phase == Phase.PREPARE_GROW)
                {
                    epoch.ProtectAndDrain();
                    _ = Thread.Yield();
                }
                var txnVersion = systemState.Version;
                Debug.Assert(txnVersion > 0);
                IncrementActiveTransactions(txnVersion);
                return txnVersion;
            }
            finally
            {
                if (!isProtected)
                    epoch.Suspend();
            }
        }

        /// <summary>
        /// Verify transaction version - this should be called after
        /// all locks have been acquired for the transaction.
        /// </summary>
        /// <returns></returns>
        public long VerifyTransactionVersion(long txnVersion)
        {
            var isProtected = epoch.ThisInstanceProtected();
            if (!isProtected)
                epoch.Resume();
            try
            {
                Debug.Assert(txnVersion > 0);
                var currentTxnVersion = systemState.Version;
                if (currentTxnVersion > txnVersion)
                {
                    // We transfer the active transaction from txnVersion to currentTxnVersion
                    Debug.Assert(currentTxnVersion == txnVersion + 1);
                    DecrementActiveTransactions(txnVersion);
                    IncrementActiveTransactions(currentTxnVersion);
                }
                return currentTxnVersion;
            }
            finally
            {
                if (!isProtected)
                    epoch.Suspend();
            }
        }

        /// <summary>
        /// End transaction running in specified version. Should be called
        /// after EndLockable() is called for all relevant sessions.
        /// </summary>
        /// <param name="txnVersion">Transaction version</param>
        /// <returns></returns>
        public void EndTransaction(long txnVersion)
            => DecrementActiveTransactions(txnVersion);

        internal void AddToWaitingList(Task waiter, StateMachineTaskType type)
        {
            // Callers start the operation before registering it. The driver awaits it after transition-in.
            if (waiter != null)
                waitingList.Add((waiter, type));
        }

        public bool Register(IStateMachine stateMachine, CancellationToken token = default)
            => Register(stateMachine, out _, token);

        /// <summary>
        /// Registers <paramref name="stateMachine"/> and starts its run on the thread pool, as <see cref="Register(IStateMachine, CancellationToken)"/>
        /// does, and returns the run's completion source.
        /// </summary>
        /// <param name="stateMachine">The state machine to run.</param>
        /// <param name="run">The run's completion source, for <see cref="CompleteAsync(TaskCompletionSource{bool}, CancellationToken)"/>; null if
        /// another state machine owns the driver.</param>
        /// <param name="token">Cancels the run.</param>
        /// <returns>Whether the state machine was registered; false if another state machine owns the driver.</returns>
        /// <remarks>
        /// When a run ends, the driver completes its completion source and stops referring to it, so <see cref="CompleteAsync(CancellationToken)"/>
        /// finds a run only while it is in progress: called after a run has ended, it reports nothing, even if the run failed. A caller that keeps
        /// <paramref name="run"/> learns its own run's outcome however soon the run ends.
        /// </remarks>
        internal bool Register(IStateMachine stateMachine, out TaskCompletionSource<bool> run, CancellationToken token = default)
        {
            run = null;
            if (Interlocked.CompareExchange(ref this.stateMachine, stateMachine, null) != null)
            {
                return false;
            }
            run = stateMachineCompleted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = Task.Run(async () => await RunStateMachine(token).ConfigureAwait(false));
            return true;
        }

        /// <summary>
        /// Registers the given callback to be invoked for every state machine transition. Not safe to call with
        /// concurrent Tsavorite operations. Excessive synchronization or expensive computation in the callback 
        /// may slow or halt state machine execution. For advanced users only.
        /// </summary>
        /// <param name="callback"> callback to register </param>
        public void UnsafeRegisterCallback(IStateMachineCallback callback)
        {
            callbacks ??= new();
            callbacks.Add(callback);
        }

        public async Task<bool> RunAsync(IStateMachine stateMachine, CancellationToken token = default)
        {
            if (Interlocked.CompareExchange(ref this.stateMachine, stateMachine, null) != null)
            {
                return false;
            }
            stateMachineCompleted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            await RunStateMachine(token).ConfigureAwait(false);
            return true;
        }

        /// <summary>
        /// Waits for the run in progress, if any, to end.
        /// </summary>
        /// <param name="token">Cancels this wait, and also the run's completion source, so that every waiter on it observes cancellation.</param>
        /// <returns>True when the run completes; throws if it fails, or if it or this wait is canceled. Returns false at once when no run is in
        /// progress, including when the latest run has already ended, whatever its outcome.</returns>
        public async Task<bool> CompleteAsync(CancellationToken token = default)
        {
            var _stateMachineCompleted = stateMachineCompleted;
            if (_stateMachineCompleted != null)
            {
                return await CompleteAsync(_stateMachineCompleted, token).ConfigureAwait(false);
            }
            return false;
        }

        /// <summary>
        /// Waits for the run whose completion source is <paramref name="run"/> to end, and reports its outcome even if it has already ended.
        /// </summary>
        /// <param name="run">The completion source that <see cref="Register(IStateMachine, out TaskCompletionSource{bool}, CancellationToken)"/>
        /// returned.</param>
        /// <param name="token">Cancels this wait, and also <paramref name="run"/>, as <see cref="CompleteAsync(CancellationToken)"/> does.</param>
        /// <returns>True when the run completes; throws if it fails, or if it or this wait is canceled.</returns>
        internal static async Task<bool> CompleteAsync(TaskCompletionSource<bool> run, CancellationToken token)
        {
            using var reg = token.Register(() => run.TrySetCanceled());
            return await run.Task.WithCancellationAsync(token).ConfigureAwait(false);
        }

        /// <summary>
        /// Steps the global state machine. This will change the current global system state and perform some actions
        /// as prescribed by the current state machine. This function has no effect if the current state is not
        /// the given expected state.
        /// </summary>
        /// <param name="expectedState">expected current global state</param>
        void GlobalStateMachineStep(SystemState expectedState)
        {
            if (!SystemState.Equal(expectedState, systemState))
                return;

            var nextState = stateMachine.NextState(systemState);

            // Run task-specific work while systemState still identifies the previous phase.
            stateMachine.GlobalBeforeEnteringState(nextState, this);

            // External callbacks have the same before-publication ordering as the state-machine task hooks.
            if (callbacks != null)
            {
                foreach (var callback in callbacks)
                    callback.BeforeEnteringState(nextState);
            }

            // Publish the new phase and version so subsequent session refreshes observe nextState.
            systemState.Word = nextState.Word;

            // Release the semaphore associated with the phase just exited.
            _ = waitForTransitionOut?.Release(int.MaxValue);

            // Install semaphores for the newly published phase. Its transition-out semaphore is released
            // when the following phase is published; its transition-in semaphore is released by the
            // epoch-drain callback below. These assignments occur after systemState is published.
            waitForTransitionOut = new SemaphoreSlim(0);
            waitForTransitionIn = new SemaphoreSlim(0);
            var worker = transitionWorker = new TransitionWorker(stateMachine, nextState, waitForTransitionIn);

            logger?.LogTrace("SMD: Moved to {0}, {1}", nextState.Phase, nextState.Version);

            Debug.Assert(!epoch.ThisInstanceProtected());
            try
            {
                epoch.Resume();

                // Associate MakeTransitionWorker with the prior epoch. It becomes eligible only after
                // participants still announcing that epoch have advanced through ProtectAndDrain or suspended.
                epoch.BumpCurrentEpoch(() => MakeTransitionWorker(worker));
            }
            finally
            {
                epoch.Suspend();
            }
        }

        /// <summary>
        /// Wait for the state machine to change state out of currentState.
        /// </summary>
        /// <param name="currentState"></param>
        /// <returns></returns>
        public async Task WaitForStateChange(SystemState currentState)
        {
            // Capture before rechecking state so a racing transition that releases this semaphore is observed.
            var _waitForTransitionOut = waitForTransitionOut;
            if (SystemState.Equal(currentState, systemState))
            {
                await _waitForTransitionOut.WaitAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Wait for all thread participants to complete currentState.
        /// </summary>
        /// <param name="currentState"></param>
        /// <returns></returns>
        public async Task WaitForCompletion(SystemState currentState)
        {
            // First wait until currentState is no longer published.
            await WaitForStateChange(currentState).ConfigureAwait(false);

            // Then capture the newly published state and wait until its epoch transition and
            // GlobalAfterEnteringState hooks complete. Phase waiting-list tasks are not included.
            currentState = systemState;
            var _waitForTransitionIn = waitForTransitionIn;
            if (SystemState.Equal(currentState, systemState))
            {
                await _waitForTransitionIn.WaitAsync().ConfigureAwait(false);
            }
        }

        void MakeTransitionWorker(TransitionWorker worker)
        {
            // This is an epoch-drain action and may execute synchronously from BumpCurrentEpoch or later on any thread that advances
            // or suspends epoch protection, including after its run was aborted: the abort then claimed it, and it does nothing.
            if (Interlocked.CompareExchange(ref worker.state, TransitionWorker.Running, TransitionWorker.Pending) != TransitionWorker.Pending)
                return;
            try
            {
                worker.stateMachine.GlobalAfterEnteringState(worker.nextState, this);
            }
            catch (Exception e)
            {
                // Propagate on the driver path rather than throwing on an arbitrary epoch-drain thread.
                worker.exception = e;

                logger?.LogError(e, "Exception in state machine transition worker");
            }
            finally
            {
                // Signal that the epoch transition and all after-transition hooks have finished.
                Volatile.Write(ref worker.state, TransitionWorker.Done);
                _ = worker.transitionIn.Release(int.MaxValue);
            }
        }

        async Task ProcessWaitingListAsync(CancellationToken token = default)
        {
            // Do not process phase tasks until the prior epoch has drained and after-transition hooks finish.
            var worker = transitionWorker;
            await worker.transitionIn.WaitAsync(token).ConfigureAwait(false);
            if (worker.exception != null)
            {
                throw worker.exception;
            }

            // These tasks were started by state-machine hooks and may have progressed concurrently with
            // the epoch transition. Awaiting them here prevents the driver from publishing the next phase.
            foreach (var (task, type) in waitingList)
            {
                try
                {
                    await task.WaitAsync(token).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogError(ex, "State machine task '{type}' faulted", type);
                    throw;
                }
            }
            waitingList.Clear();
        }

        async Task RunStateMachine(CancellationToken token = default)
        {
            Exception ex = null;
            try
            {
                do
                {
                    // Publish one transition, then wait for both transition-in and its registered phase work.
                    GlobalStateMachineStep(systemState);
                    await ProcessWaitingListAsync(token).ConfigureAwait(false);
                } while (systemState.Phase != Phase.REST);
            }
            catch (Exception e)
            {
                await AbortTransitionWorkerAsync().ConfigureAwait(false);
                FastForwardStateMachineToRest();
                ReleaseAbortedStateMachineResources(e);
                logger?.LogError(e, "Exception in state machine");
                ex = e;
                throw;
            }
            finally
            {
                var _stateMachineCompleted = stateMachineCompleted;
                stateMachineCompleted = null;
                _ = Interlocked.Exchange(ref stateMachine, null);
                if (ex != null)
                {
                    // If the state machine stopped due to cancellation, propagate cancellation to the completion TCS
                    if (ex is OperationCanceledException || ex is TaskCanceledException)
                        _ = _stateMachineCompleted.TrySetCanceled();
                    else
                        _ = _stateMachineCompleted.TrySetException(ex);
                }
                else
                {
                    _ = _stateMachineCompleted.TrySetResult(true);
                }
            }
        }

        /// <summary>
        /// Lets the state machine release resources it acquired in the phases it entered before aborting, and
        /// complete anything the rest of the system is waiting on, since the REST phase that normally does both is
        /// never reached.
        /// </summary>
        /// <param name="exception">The exception that aborted the state machine.</param>
        void ReleaseAbortedStateMachineResources(Exception exception)
        {
            try
            {
                stateMachine.OnAbort(this, exception);
            }
            catch (Exception e)
            {
                // Must not replace the exception that aborted the state machine, which is the actionable one.
                logger?.LogError(e, "Exception while releasing the resources of an aborted state machine");
            }
        }

        /// <summary>
        /// Keeps the current state's transition worker from running if it has not started, or waits for it to finish if it has, before the
        /// aborted run's state is cleared and its tasks' OnAbort runs.
        /// </summary>
        /// <remarks>
        /// A worker that has not started may never start while the run is aborting: a participant that still holds the prior epoch keeps it
        /// queued, and that can be what stalled the run, for example when a cancellation ends the wait for it. Waiting for such a worker
        /// would hang the abort, so the abort claims it, and it does nothing when it eventually runs. Because it will not release its
        /// transition-in semaphore, the abort releases it, as <see cref="FastForwardStateMachineToRest"/> releases the transition-out
        /// semaphore, so that a <see cref="WaitForCompletion"/> caller waiting for the aborted state returns. A running worker is waited for,
        /// so that its hooks never run alongside OnAbort.
        /// </remarks>
        async Task AbortTransitionWorkerAsync()
        {
            var worker = transitionWorker;
            transitionWorker = null;
            if (worker == null)
                return;
            var priorState = Interlocked.CompareExchange(ref worker.state, TransitionWorker.Aborted, TransitionWorker.Pending);
            if (priorState == TransitionWorker.Pending)
                _ = worker.transitionIn.Release(int.MaxValue);
            else if (priorState == TransitionWorker.Running)
                await worker.transitionIn.WaitAsync().ConfigureAwait(false);
        }

        void FastForwardStateMachineToRest()
        {
            // Move system state to the next REST phase
            while (systemState.Phase != Phase.REST)
            {
                systemState.Word = stateMachine.NextState(systemState).Word;
            }

            // Reset last version
            ResetLastVersion();

            // Release any waiters on existing transition-out semaphore
            if (waitForTransitionOut?.CurrentCount == 0)
                _ = waitForTransitionOut?.Release(int.MaxValue);

            // Failure recovery does not execute skipped transition hooks. Discard their synchronization state.
            waitForTransitionOut = null;
            waitForTransitionIn = null;

            // The failed run no longer waits for phase-specific asynchronous work.
            waitingList.Clear();
        }
    }
}