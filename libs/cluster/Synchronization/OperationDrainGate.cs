// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;

namespace Garnet.cluster
{
    /// <summary>
    /// Tracks admitted operations and drains them before cleanup.
    /// </summary>
    /// <remarks>
    /// Each lifetime uses a new gate.
    /// </remarks>
    internal class OperationDrainGate
    {
        const int Closed = int.MinValue;
        // Keep the claim after exit while tracking the one-shot operation's active lifetime separately.
        const int OnceClaimed = 1 << 30;
        const int OnceActive = 1 << 29;
        const int CountMask = OnceActive - 1;

        int state = 1;
        SemaphoreSlim drainSignal;
        bool waiting;

        /// <summary>
        /// Gets the number of references, including the coordinator until cleanup completes.
        /// </summary>
        internal int CurrentCount => Volatile.Read(ref state) & CountMask;

        /// <summary>
        /// Whether admission is open and the one-shot operation has not been claimed.
        /// </summary>
        internal bool IsUnclaimedAdmissionOpen => (Volatile.Read(ref state) & (Closed | OnceClaimed)) == 0;

        /// <summary>
        /// Attempts to admit work. Each successful entry must be paired with an exit.
        /// </summary>
        /// <returns>True if the gate is open and the work was admitted.</returns>
        internal bool TryEnter()
        {
            var observed = Volatile.Read(ref state);
            while (observed >= 0)
            {
                if ((observed & CountMask) == CountMask)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate reference count overflow."));

                var previous = Interlocked.CompareExchange(ref state, observed + 1, observed);
                if (previous == observed)
                    return true;
                observed = previous;
            }
            return false;
        }

        /// <summary>
        /// Admits at most one one-shot operation for this gate's lifetime.
        /// </summary>
        /// <returns>True if the operation was admitted.</returns>
        internal bool TryEnterOnce()
        {
            var observed = Volatile.Read(ref state);
            while ((observed & (Closed | OnceClaimed)) == 0)
            {
                if ((observed & CountMask) == CountMask)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate reference count overflow."));

                var previous = Interlocked.CompareExchange(ref state, (observed + 1) | OnceClaimed | OnceActive, observed);
                if (previous == observed)
                    return true;
                observed = previous;
            }
            return false;
        }

        /// <summary>
        /// Releases a reference acquired by <see cref="TryEnter"/>.
        /// </summary>
        internal void Exit()
        {
            var observed = Volatile.Read(ref state);
            while (true)
            {
                if ((observed & CountMask) <= 1)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate has no admitted work to exit."));

                var next = observed - 1;
                var previous = Interlocked.CompareExchange(ref state, next, observed);
                if (previous == observed)
                {
                    if ((next & (Closed | CountMask)) == (Closed | 1))
                        SignalDrain();
                    return;
                }
                observed = previous;
            }
        }

        /// <summary>
        /// Releases the one-shot operation acquired by <see cref="TryEnterOnce"/>.
        /// </summary>
        internal void ExitOnce()
        {
            var observed = Volatile.Read(ref state);
            while (true)
            {
                if ((observed & OnceActive) == 0 || (observed & CountMask) <= 1)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate has no active one-shot operation."));

                var next = (observed & ~OnceActive) - 1;
                var previous = Interlocked.CompareExchange(ref state, next, observed);
                if (previous == observed)
                {
                    if ((next & Closed) != 0)
                        SignalDrain();
                    return;
                }
                observed = previous;
            }
        }

        /// <summary>
        /// Closes admission without waiting. The coordinator retains its reference until cleanup completes.
        /// </summary>
        internal void CloseAdmission() => _ = Interlocked.Or(ref state, Closed);

        /// <summary>
        /// Waits for admitted work to exit after admission has closed. Only one wait may be active at a time.
        /// </summary>
        /// <param name="cancellationToken">Cancels this wait without reopening the gate.</param>
        /// <returns>A task completed after all admitted work exits.</returns>
        internal ValueTask WaitForDrainAsync(CancellationToken cancellationToken = default)
            => WaitAsync(waitForOnce: false, cancellationToken);

        /// <summary>
        /// Waits for the admitted one-shot operation to exit after admission has closed.
        /// </summary>
        internal ValueTask WaitForOnceExitAsync(CancellationToken cancellationToken = default)
            => WaitAsync(waitForOnce: true, cancellationToken);

        ValueTask WaitAsync(bool waitForOnce, CancellationToken cancellationToken)
        {
            lock (this)
            {
                var observed = Volatile.Read(ref state);
                if (observed >= 0)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate admission must be closed before waiting."));
                if (waiting)
                    ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate already has an active drain wait."));
                if (HasFinished(observed, waitForOnce))
                    return ValueTask.CompletedTask;

                drainSignal ??= new SemaphoreSlim(0, 1);
                waiting = true;
            }

            return WaitForSignalAsync(waitForOnce, cancellationToken);
        }

        static bool HasFinished(int observed, bool waitForOnce)
            => waitForOnce ? (observed & OnceActive) == 0 : (observed & CountMask) <= 1;

        async ValueTask WaitForSignalAsync(bool waitForOnce, CancellationToken cancellationToken)
        {
            try
            {
                // A notification from the preceding wait can arrive after this wait starts.
                do
                {
                    await drainSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
                } while (!HasFinished(Volatile.Read(ref state), waitForOnce));
            }
            finally
            {
                lock (this)
                    waiting = false;
            }
        }

        void SignalDrain()
        {
            lock (this)
            {
                // One-shot exit and full drain share a single, coalesced notification.
                if (waiting && drainSignal.CurrentCount == 0)
                    _ = drainSignal.Release();
            }
        }

        /// <summary>
        /// Releases the coordinator reference after the gate has drained and cleanup has finished.
        /// </summary>
        internal void Complete()
        {
            var observed = Volatile.Read(ref state);
            if ((observed & (Closed | OnceActive | CountMask)) != (Closed | 1) ||
                Interlocked.CompareExchange(ref state, observed - 1, observed) != observed)
                ExceptionUtils.ThrowException(new InvalidOperationException("Operation drain gate must be closed and drained before completion."));
        }
    }
}