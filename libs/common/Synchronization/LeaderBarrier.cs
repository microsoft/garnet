// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;

namespace Garnet.common
{
    /// <summary>
    /// Synchronizes a group of participants, allowing one to act as the leader while others wait until released.
    /// </summary>
    /// <param name="participantCount"></param>
    public sealed class LeaderBarrier(int participantCount)
    {
        const int Pending = 0;
        const int Released = 1;
        const int Failed = 2;
        readonly int participantCount = participantCount;
        int arrivedCount = participantCount;

        readonly ManualResetEventSlim releaseFirst = new(false);
        readonly ManualResetEventSlim releaseAll = new(false);

        int status;
        Exception failureException;

        /// <summary>
        /// Checks whether the barrier has failed.
        /// </summary>
        /// <returns>true if the barrier has failed; otherwise, false.</returns>
        public bool HasFailed() => Volatile.Read(ref status) == Failed;

        /// <summary>
        /// Gets the cached exception after <see cref="HasFailed"/> returns true.
        /// </summary>
        /// <returns>The first exception reported by a participant.</returns>
        public Exception GetException() => Volatile.Read(ref failureException);

        /// <summary>
        /// Attempts to signal arrival and wait for other participants within the specified timeout and cancellation
        /// token.
        /// </summary>
        /// <param name="exception">When this method returns, contains the exception that occurred during the operation, or null if no exception
        /// was thrown. All participants observe the first failure, including a <see cref="TimeoutException"/> when any wait times out.</param>
        /// <param name="timeout">The maximum time to wait for other participants. Zero, including the default value, means infinite.</param>
        /// <param name="cancellationToken">A cancellation token to observe while waiting.</param>
        /// <returns>true if the caller is the first participant to arrive, even on failure; otherwise, false.</returns>
        public bool TrySignalOrWait(out Exception exception, TimeSpan timeout = default, CancellationToken cancellationToken = default)
        {
            if (timeout == default)
                timeout = Timeout.InfiniteTimeSpan;

            exception = null;
            var newValue = Interlocked.Decrement(ref arrivedCount);
            var isLeader = newValue == participantCount - 1;

            try
            {
                if (newValue < 0)
                    ExceptionUtils.ThrowException(new Exception("Invalid count value < 0"));

                if (Volatile.Read(ref status) == Failed)
                {
                    exception = Volatile.Read(ref failureException);
                    return isLeader;
                }

                // First participant to arrive
                if (isLeader)
                {
                    // Wait only if there are more participants to arrive
                    if (newValue > 0 && !releaseFirst.Wait(timeout, cancellationToken))
                        ExceptionUtils.ThrowException(new TimeoutException("Timed out waiting for all barrier participants to arrive."));
                }
                else
                {
                    // Last participant to arrive - release the first
                    if (newValue == 0)
                        releaseFirst.Set();

                    if (!releaseAll.Wait(timeout, cancellationToken))
                        ExceptionUtils.ThrowException(new TimeoutException("Timed out waiting for the barrier leader to release participants."));
                }

                exception = Volatile.Read(ref status) == Failed ? Volatile.Read(ref failureException) : null;
                return isLeader;
            }
            catch (Exception ex)
            {
                if (newValue < 0)
                {
                    exception = ex;
                    return false;
                }

                Release(ex);
                exception = Volatile.Read(ref status) == Failed ? Volatile.Read(ref failureException) : null;
                return isLeader;
            }
        }

        /// <summary>
        /// Release all waiting participants, preserving the first failure or successful release.
        /// </summary>
        /// <param name="exception">A failure to report to all participants, or null for a successful release.</param>
        public void Release(Exception exception = null)
        {
            // Publish the exception before making failure visible to waiters.
            if (exception != null)
                Interlocked.CompareExchange(ref failureException, exception, null);
            Interlocked.CompareExchange(ref status, exception is null ? Released : Failed, Pending);
            if (Volatile.Read(ref status) == Failed)
                releaseFirst.Set();
            releaseAll.Set();
        }
    }
}