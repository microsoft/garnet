// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Garnet.common
{
    /// <summary>
    /// Controls resource admission for a <see cref="WaiterQueue{TThrottle, TContext}"/>.
    /// </summary>
    /// <typeparam name="TContext">Resource request context type.</typeparam>
    public interface IResourceThrottle<TContext>
        where TContext : struct
    {
        /// <summary>
        /// Validates that a request can eventually be admitted. Permanently invalid requests must throw rather
        /// than enter the wait queue.
        /// </summary>
        /// <param name="context">Resource request.</param>
        void Validate(in TContext context);

        /// <summary>
        /// Attempts to reserve the requested resource. A successful call must update active resource accounting;
        /// false means the valid request is temporarily unable to proceed. This method must be thread-safe and
        /// may run concurrently with <see cref="Release"/>.
        /// </summary>
        /// <param name="context">Resource request.</param>
        /// <returns>True when the resource was reserved.</returns>
        bool TryReserve(in TContext context);

        /// <summary>
        /// Releases a previously reserved resource. This method must be thread-safe and may run concurrently
        /// with <see cref="TryReserve"/>.
        /// </summary>
        /// <param name="context">Resource request originally admitted.</param>
        void Release(in TContext context);
    }

    /// <summary>
    /// FIFO admission queue for requests governed by a custom resource throttle.
    /// </summary>
    /// <remarks>
    /// Direct admission and bounded retries do not acquire the queue lock. A request that remains blocked then
    /// attempts to enter a fixed-capacity FIFO log represented by monotonically increasing logical addresses
    /// managed by <see cref="LightBoundedFifoQueue{T}"/>.
    /// </remarks>
    /// <typeparam name="TThrottle">Concrete resource throttle type.</typeparam>
    /// <typeparam name="TContext">Resource request context type.</typeparam>
    public sealed class WaiterQueue<TThrottle, TContext> : IDisposable
        where TThrottle : struct, IResourceThrottle<TContext>
        where TContext : struct
    {
        /// <summary>
        /// Default number of lock-free spin iterations before a request is enqueued.
        /// </summary>
        public const int DefaultSpinCount = 10;

        /// <summary>
        /// Default maximum number of spin iterations that a request waits for a waiter slot while the waiter ring is full.
        /// </summary>
        public const int DefaultMaxEnqueueSpinCount = 10;

        /// <summary>
        /// Default number of waiter slots in each ring page.
        /// </summary>
        public const int DefaultRingPageSize = 32;

        /// <summary>
        /// Default number of pages in the waiter ring.
        /// </summary>
        public const int DefaultRingPageCount = 4;

        sealed class Waiter
        {
            enum WaiterState
            {
                Pending,
                Granted,
                Canceled,
                Disposed,
            }

            readonly TaskCompletionSource<bool> signal;
            readonly WaiterQueue<TThrottle, TContext> owner;
            readonly CancellationToken cancellationToken;
            CancellationTokenRegistration cancellationRegistration;
            int state;

            internal readonly TContext context;

            internal Waiter(WaiterQueue<TThrottle, TContext> owner, in TContext context, CancellationToken cancellationToken)
            {
                this.owner = owner;
                this.context = context;
                this.cancellationToken = cancellationToken;
                signal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                if (cancellationToken.CanBeCanceled)
                    cancellationRegistration = cancellationToken.UnsafeRegister(static state => ((Waiter)state).Cancel(), this);
            }

            internal Task<bool> Task => signal.Task;

            internal bool IsCanceled => Volatile.Read(ref state) == (int)WaiterState.Canceled;

            void Cancel()
            {
                if (Interlocked.CompareExchange(ref state, (int)WaiterState.Canceled, (int)WaiterState.Pending) !=
                    (int)WaiterState.Pending)
                    return;

                signal.TrySetException(new OperationCanceledException(cancellationToken));
                owner.Drain();
            }

            /// <summary>
            /// Atomically completes an already-reserved grant if cancellation or disposal has not won the waiter state.
            /// </summary>
            internal bool TryCompleteGrant()
            {
                if (Interlocked.CompareExchange(ref state, (int)WaiterState.Granted, (int)WaiterState.Pending) !=
                    (int)WaiterState.Pending)
                    return false;

                signal.TrySetResult(true);
                return true;
            }

            internal void TryDispose(Exception exception)
            {
                if (Interlocked.CompareExchange(ref state, (int)WaiterState.Disposed, (int)WaiterState.Pending) ==
                    (int)WaiterState.Pending)
                    signal.TrySetException(exception);
            }

            internal void Release()
            {
                cancellationRegistration.Dispose();
                cancellationRegistration = default;
            }

            internal void Abort()
            {
                Interlocked.CompareExchange(ref state, (int)WaiterState.Disposed, (int)WaiterState.Pending);
                Release();
            }
        }

        TThrottle throttle;
        readonly LightBoundedFifoQueue<Waiter> waiterQueue;
        readonly int spinCount;

        int drainWork;
        int pendingWaiterCount;
        int disposed;

        /// <summary>
        /// Number of requests currently waiting for admission.
        /// </summary>
        public int WaiterCount => waiterQueue.Count;

        /// <summary>
        /// Creates a FIFO waiter queue over a custom resource throttle.
        /// </summary>
        /// <param name="throttle">Resource throttle used for reservation and release.</param>
        /// <param name="ringPageSize">Number of waiter slots in each ring page. Must be a power of two.</param>
        /// <param name="ringPageCount">Number of pages in the waiter ring. Must be a power of two.</param>
        /// <param name="spinCount">Lock-free spin iterations before enqueueing and parking.</param>
        /// <param name="maxEnqueueSpinCount">Maximum spin iterations that a request waits for a waiter slot while the waiter ring is full.</param>
        public WaiterQueue(
            TThrottle throttle,
            int ringPageSize = DefaultRingPageSize,
            int ringPageCount = DefaultRingPageCount,
            int spinCount = DefaultSpinCount,
            int maxEnqueueSpinCount = DefaultMaxEnqueueSpinCount)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(spinCount);
            ArgumentOutOfRangeException.ThrowIfNegative(maxEnqueueSpinCount);

            this.throttle = throttle;
            this.spinCount = spinCount;
            this.waiterQueue = new LightBoundedFifoQueue<Waiter>(
                ringPageSize,
                ringPageCount,
                maxEnqueueSpinCount);
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) != 0)
                return;

            List<Exception> exceptions = null;
            var drainAcquired = false;

            try
            {
                waiterQueue.CompleteAdding();

                var spinner = new SpinWait();
                while (Interlocked.CompareExchange(ref drainWork, 1, 0) != 0)
                    spinner.SpinOnce();
                drainAcquired = true;

                var disposeException = new ObjectDisposedException(nameof(WaiterQueue<TThrottle, TContext>));
                while (waiterQueue.TryDequeue(out var waiter))
                {
                    DecrementPendingWaiterCount();
                    try
                    {
                        waiter.TryDispose(disposeException);
                    }
                    catch (Exception ex)
                    {
                        (exceptions ??= []).Add(ex);
                    }

                    try
                    {
                        waiter.Release();
                    }
                    catch (Exception ex)
                    {
                        (exceptions ??= []).Add(ex);
                    }
                }
            }
            finally
            {
                if (drainAcquired)
                    Volatile.Write(ref drainWork, 0);
                try
                {
                    waiterQueue.Dispose();
                }
                catch (Exception ex)
                {
                    (exceptions ??= []).Add(ex);
                }
            }

            if (exceptions != null)
                throw new AggregateException("One or more waiters failed during disposal.", exceptions);
        }

        /// <summary>
        /// Admits a request in FIFO order, yielding asynchronously if it cannot be granted during the spin phase.
        /// </summary>
        /// <param name="context">Resource request.</param>
        /// <param name="token">Token used to cancel the wait.</param>
        /// <returns>A task whose result is false when the waiter ring stays full for the enqueue spin limit; otherwise true after admission.</returns>
        public ValueTask<bool> AdmitAsync(in TContext context, CancellationToken token = default)
        {
            throttle.Validate(context);
            token.ThrowIfCancellationRequested();
            ThrowIfDisposed();

            if (TryReserveFast(context, token))
                return ValueTask.FromResult(true);

            var waitTask = TryEnqueueWaiterAsync(context, token);
            if (waitTask == null)
                return ValueTask.FromResult(false);

            Drain();
            return new ValueTask<bool>(waitTask);
        }

        /// <summary>
        /// Admits a request in FIFO order, blocking if it cannot be granted during the spin phase.
        /// </summary>
        /// <param name="context">Resource request.</param>
        /// <param name="token">Token used to cancel the wait.</param>
        /// <returns>False when the waiter ring stays full for the enqueue spin limit; otherwise true after admission.</returns>
        public bool Admit(in TContext context, CancellationToken token = default)
        {
            throttle.Validate(context);
            token.ThrowIfCancellationRequested();
            ThrowIfDisposed();

            if (TryReserveFast(context, token))
                return true;

            var waitTask = TryEnqueueWaiterAsync(context, token);
            if (waitTask == null)
                return false;

            Drain();
            return AsyncUtils.BlockingWait(waitTask);
        }

        bool TryReserveFast(in TContext context, CancellationToken token)
        {
            if (TryReserveWithoutBacklog(context))
                return true;

            var spinner = new SpinWait();
            for (var attempt = 0; attempt < spinCount; attempt++)
            {
                Thread.Yield();
                token.ThrowIfCancellationRequested();
                ThrowIfDisposed();
                spinner.SpinOnce();
                if (TryReserveWithoutBacklog(context))
                    return true;
            }

            return false;
        }

        bool TryReserveWithoutBacklog(in TContext context)
        {
            if (Volatile.Read(ref pendingWaiterCount) != 0 || !throttle.TryReserve(context))
                return false;

            if (Volatile.Read(ref pendingWaiterCount) == 0)
                return true;

            // A waiter declared its intent to enqueue while this reservation was in flight. Return the
            // capacity and let the FIFO drain preserve arrival order.
            throttle.Release(context);
            Drain();
            return false;
        }

        Task<bool> TryEnqueueWaiterAsync(in TContext context, CancellationToken token)
        {
            Interlocked.Increment(ref pendingWaiterCount);
            var enqueued = false;
            Waiter waiter = null;
            try
            {
                ThrowIfDisposed();
                token.ThrowIfCancellationRequested();

                waiter = new Waiter(this, context, token);
                var waitTask = waiter.Task;
                if (!waiterQueue.TryEnqueue(waiter))
                {
                    waiter.Abort();
                    return null;
                }

                enqueued = true;
                return waitTask;
            }
            catch
            {
                waiter?.Abort();
                throw;
            }
            finally
            {
                if (!enqueued)
                    DecrementPendingWaiterCount();
            }
        }

        /// <summary>
        /// Releases a previously admitted request and drains newly available capacity.
        /// </summary>
        /// <param name="context">Resource request originally admitted.</param>
        public void Release(in TContext context)
        {
            throttle.Release(context);
            Drain();
        }

        /// <summary>
        /// Attempts to admit queued requests in FIFO order. Calls are coalesced so only one drain runner consumes
        /// the queue, while a request arriving during drain shutdown cannot be lost.
        /// </summary>
        internal void Drain()
        {
            if (Volatile.Read(ref disposed) != 0)
                return;

            var pendingWork = Interlocked.Increment(ref drainWork);
            if (Volatile.Read(ref disposed) != 0)
            {
                Interlocked.Decrement(ref drainWork);
                return;
            }

            if (pendingWork != 1)
                return;

            do
                ReleaseWaiters();
            while (Interlocked.Decrement(ref drainWork) != 0);

            void ReleaseWaiters()
            {
                while (true)
                {
                    TContext context;
                    if (Volatile.Read(ref disposed) != 0 || !waiterQueue.TryPeek(out var waiter))
                        break;

                    if (waiter.IsCanceled)
                    {
                        // Cancellation completes the caller immediately, but its slot is reclaimed only when it
                        // reaches the FIFO head.
                        if (waiterQueue.TryDequeue(out waiter))
                        {
                            DecrementPendingWaiterCount();
                            waiter.Release();
                        }
                        continue;
                    }

                    context = waiter.context;

                    // Preserve FIFO fairness: a live head that cannot reserve blocks every later waiter.
                    // Concurrent releases increment drainWork, forcing this owner or the releaser to retry.
                    if (!throttle.TryReserve(context))
                        break;

                    // Disposal may begin after reservation; return capacity before yielding queue ownership.
                    if (Volatile.Read(ref disposed) != 0)
                    {
                        throttle.Release(context);
                        break;
                    }

                    if (!waiterQueue.TryDequeue(out waiter))
                    {
                        // Never retain a reservation unless its waiter was removed from the queue.
                        throttle.Release(context);
                        continue;
                    }
                    DecrementPendingWaiterCount();

                    // Cancellation can win after the initial state check and before this grant transition.
                    if (!waiter.TryCompleteGrant())
                        throttle.Release(context);

                    // The queue no longer references the waiter, so its cancellation registration can be released.
                    waiter.Release();
                }
            }
        }

        void DecrementPendingWaiterCount()
        {
            var remaining = Interlocked.Decrement(ref pendingWaiterCount);
            System.Diagnostics.Debug.Assert(remaining >= 0, "Pending waiter count underflow.");
        }

        void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
    }
}