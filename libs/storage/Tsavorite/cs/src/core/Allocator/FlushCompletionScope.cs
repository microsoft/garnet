// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;

namespace Tsavorite.core
{
    /// <summary>
    /// Debug-only check of the flush-completion contract: a flush completion callback only publishes state, wakes waiters and queues work.
    /// It never takes the store epoch and never waits, because what it waited for could be a completion that its own thread, or work queued
    /// behind it, must deliver. A record read's completion (<c>AllocatorBase.AsyncGetFromDiskCallback</c>) is held to the same contract and
    /// checked the same way.
    /// </summary>
    /// <remarks>
    /// <para>Each flush completion callback, and each record read's, runs inside a scope (<see cref="Enter"/> and <see cref="Exit"/>). Scopes
    /// nest, because one completion can run another inline: an object-log flush completes a main-log page's join, which runs that page's
    /// callback. Each place that takes the store epoch or waits, including a wait for an object-log device read, asserts that its thread is in
    /// no scope (<see cref="AssertNotInCompletion"/>).</para>
    /// <para>The depth is per thread, so only work on the completion's own thread is checked. Work a completion hands to another thread,
    /// such as the deferred-disposal drain worker, runs outside any scope. Every member is compiled out of Release builds, and the check is
    /// kept out of <see cref="LightEpoch"/>, which Garnet.client also compiles.</para>
    /// <para>A completion path may catch the exception that a failed assertion throws under a test host: the object log's notification of
    /// its flush waiters and the Linux native device log what a callback throws, and go on. So each violation is also counted, and test
    /// teardown fails a test that recorded one (<see cref="TakeViolations"/>).</para>
    /// </remarks>
    internal static class FlushCompletionScope
    {
#if DEBUG
        /// <summary>The number of flush completion callbacks running on this thread.</summary>
        [System.ThreadStatic]
        static int depth;

        /// <summary>The number of violations since the last <see cref="TakeViolations"/>, on any thread.</summary>
        static int violationCount;

        /// <summary>The message of the first violation since the last <see cref="TakeViolations"/>, or null.</summary>
        static string firstViolation;
#endif

        /// <summary>Enter a flush completion callback on this thread. Pair with <see cref="Exit"/> in a <c>finally</c>.</summary>
        [Conditional("DEBUG")]
        internal static void Enter()
        {
#if DEBUG
            depth++;
#endif
        }

        /// <summary>Leave the flush completion callback entered by <see cref="Enter"/>.</summary>
        [Conditional("DEBUG")]
        internal static void Exit()
        {
#if DEBUG
            Debug.Assert(depth > 0, "FlushCompletionScope.Exit without a matching Enter");
            depth--;
#endif
        }

        /// <summary>Assert that this thread is not running a flush completion callback, before <paramref name="operation"/> takes the store
        /// epoch or waits.</summary>
        [Conditional("DEBUG")]
        internal static void AssertNotInCompletion(string operation)
        {
#if DEBUG
            if (depth != 0)
            {
                var message = $"{operation} on a flush completion thread. A flush completion callback must not take the store epoch or wait; "
                    + "hand the work to a worker instead.";
                _ = System.Threading.Interlocked.Increment(ref violationCount);
                _ = System.Threading.Interlocked.CompareExchange(ref firstViolation, message, null);
                Debug.Fail(message);
            }
#endif
        }

        /// <summary>Test hook: the number of violations since the last call, on any thread, and clear it.</summary>
        /// <param name="first">The first of those violations' messages, or null if there were none</param>
        /// <returns>The number of violations; always 0 in Release builds, which do not check.</returns>
        internal static int TakeViolations(out string first)
        {
#if DEBUG
            var count = System.Threading.Interlocked.Exchange(ref violationCount, 0);
            first = System.Threading.Interlocked.Exchange(ref firstViolation, null);
            return count;
#else
            first = null;
            return 0;
#endif
        }
    }
}