// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.server
{
    /// <summary>
    /// A unit of work run on an owner thread: a top-level invocation, a posted invocation, or a hop
    /// (one frame of an invocation that holds the group's run lock).
    /// </summary>
    internal sealed class DynamicWorkItem
    {
        /// <summary>The work to run.</summary>
        public Action<object> Action;

        /// <summary>Argument passed to <see cref="Action"/>.</summary>
        public object State;

        /// <summary>The run-lock holder this item runs for.</summary>
        public object Token;

        /// <summary>Exception thrown by the work, rethrown on the waiting thread.</summary>
        public ExceptionDispatchInfo Error;

        /// <summary>Set when the work has finished.</summary>
        public volatile bool Done;

        /// <summary>No thread waits for this item (a post); its completion callback cleans up.</summary>
        public bool Detached;

        /// <summary>The owner whose thread waits for this item while serving its own hops, if any.</summary>
        public DynamicOwner WaiterOwner;

        readonly ManualResetEventSlim doneEvent = new(false);

        public void Reset(Action<object> action, object state, object token)
        {
            Action = action;
            State = state;
            Token = token;
            Error = null;
            Done = false;
            Detached = false;
            WaiterOwner = null;
            doneEvent.Reset();
        }

        public void Complete()
        {
            Done = true;
            var waiter = WaiterOwner;
            if (waiter != null)
                waiter.Pulse();
            else
                doneEvent.Set();
        }

        /// <summary>Block (adaptive spin, then wait) until the work is done.</summary>
        public void Wait() => doneEvent.Wait();

        public void ThrowIfFailed() => Error?.Throw();
    }

    /// <summary>
    /// The owner of one affinity group: one dedicated thread (the module-main-thread equivalent) and the group's
    /// run lock <c>T_g</c>.
    /// <list type="bullet">
    /// <item>A top-level affine invocation is queued in the mailbox; the owner takes <c>T_g</c> for it and runs it.</item>
    /// <item>Any other requester (an EXEC plan, a checkpoint, a frame entering the group from elsewhere) is granted
    /// <c>T_g</c> in mailbox (FIFO) order; the owner then runs only that holder's hops until it releases.</item>
    /// <item>An owner thread that blocks inside an invocation (waiting for a hop it made to another group) keeps
    /// serving its own group's hops of that invocation, so a chain g->h->g completes (rendezvous).</item>
    /// </list>
    /// </summary>
    internal sealed class DynamicOwner
    {
        [ThreadStatic]
        static DynamicOwner current;

        /// <summary>The owner whose thread this is, or null.</summary>
        internal static DynamicOwner Current => current;

        /// <summary>
        /// Make the calling thread act as <paramref name="owner"/>'s thread (null: stop), returning what it acted as
        /// before. Only a thread that holds the group's run lock may do this: while it holds the lock the real owner
        /// thread runs nothing of its own, so the group's code still runs on one thread at a time.
        /// </summary>
        internal static DynamicOwner Impersonate(DynamicOwner owner)
        {
            var previous = current;
            current = owner;
            return previous;
        }

        sealed class Waiter
        {
            public object Token;
            public bool Granted;
        }

        readonly DynamicGroup group;
        readonly ILogger logger;
        readonly object sync = new();
        readonly LinkedList<object> mailbox = new();      // DynamicWorkItem (run) or Waiter (run-lock request), FIFO
        readonly Queue<DynamicWorkItem> hops = new();     // frames of the current holder
        object holder;                                    // current holder of T_g, or null
        Thread thread;
        bool stopping;
        bool stopped;

        /// <summary>Posts queued or running on this owner (bounded).</summary>
        internal int PendingPosts;

        /// <summary>Session used to run posted invocations on this owner (created at the first post).</summary>
        internal RespServerSession DetachedSession;

        public DynamicOwner(DynamicGroup group, ILogger logger)
        {
            this.group = group;
            this.logger = logger;
        }

        internal DynamicGroup Group => group;

        /// <summary>The session posted invocations run on, created at the first post.</summary>
        internal RespServerSession GetOrCreateDetachedSession(StoreWrapper storeWrapper)
        {
            var session = DetachedSession;
            if (session != null)
                return session;
            lock (sync)
                return DetachedSession ??= DynamicRegistry.CreateDetachedSession(storeWrapper);
        }

        void EnsureStartedLocked()
        {
            if (thread != null || stopping)
                return;
            thread = new Thread(ThreadMain)
            {
                IsBackground = true,
                Name = $"garnet-dyn-{group.Name}",
            };
            thread.Start();
        }

        internal void Pulse()
        {
            lock (sync)
                Monitor.PulseAll(sync);
        }

        /// <summary>Whether <paramref name="token"/> holds this group's run lock.</summary>
        internal bool IsHeldBy(object token) => ReferenceEquals(Volatile.Read(ref holder), token);

        /// <summary>
        /// Take the run lock, waiting without a bound. The caller holds no bucket and no store version
        /// (run locks taken this way are taken in ascending group id).
        /// </summary>
        internal void Acquire(object token)
        {
            var acquired = TryAcquire(token, Timeout.InfiniteTimeSpan);
            if (!acquired)
                throw new GarnetException("Server is shutting down");
        }

        /// <summary>
        /// Take the run lock, waiting at most <paramref name="timeout"/> (negative: no bound). Requests are granted in
        /// arrival order together with queued invocations. A request that times out is withdrawn atomically: either
        /// the caller owns the lock when this returns true, or it holds nothing of it when this returns false.
        /// </summary>
        internal bool TryAcquire(object token, TimeSpan timeout)
        {
            lock (sync)
            {
                if (stopped)
                    return false;

                if (holder == null && mailbox.Count == 0)
                {
                    holder = token;
                    return true;
                }

                var waiter = new Waiter { Token = token };
                var node = mailbox.AddLast(waiter);
                var infinite = timeout < TimeSpan.Zero;
                var deadline = infinite ? 0 : Environment.TickCount64 + (long)Math.Ceiling(timeout.TotalMilliseconds);
                EnsureStartedLocked();
                Monitor.PulseAll(sync);

                while (!waiter.Granted)
                {
                    if (stopped)
                    {
                        mailbox.Remove(node);
                        return false;
                    }

                    if (infinite)
                    {
                        Monitor.Wait(sync);
                        continue;
                    }

                    var remaining = deadline - Environment.TickCount64;
                    if (remaining <= 0 || !Monitor.Wait(sync, (int)Math.Min(remaining, int.MaxValue)))
                    {
                        if (waiter.Granted)
                            break;
                        if (deadline - Environment.TickCount64 <= 0)
                        {
                            // Withdraw: the request leaves the mailbox under the same lock that grants it.
                            mailbox.Remove(node);
                            GrantNextLocked();
                            return false;
                        }
                    }
                }
                return true;
            }
        }

        /// <summary>Release the run lock held by <paramref name="token"/>.</summary>
        internal void Release(object token)
        {
            lock (sync)
            {
                if (!ReferenceEquals(holder, token))
                    return;
                holder = null;
                GrantNextLocked();
                Monitor.PulseAll(sync);
            }
        }

        /// <summary>
        /// With the lock free, grant it to the request at the head of the mailbox if that is a run-lock request.
        /// A queued invocation at the head is left for the owner thread, which takes the lock for it.
        /// </summary>
        void GrantNextLocked()
        {
            if (holder != null)
                return;
            var head = mailbox.First;
            if (head?.Value is Waiter waiter)
            {
                mailbox.RemoveFirst();
                holder = waiter.Token;
                waiter.Granted = true;
                Monitor.PulseAll(sync);
            }
        }

        /// <summary>
        /// Queue a top-level invocation: the owner takes the run lock for <c>item.Token</c> and runs it. The work
        /// releases the run lock when it ends. Returns false if the owner has stopped.
        /// </summary>
        internal bool Enqueue(DynamicWorkItem item)
        {
            lock (sync)
            {
                if (stopping)
                    return false;
                mailbox.AddLast(item);
                EnsureStartedLocked();
                Monitor.PulseAll(sync);
                return true;
            }
        }

        /// <summary>
        /// Run one frame on this owner's thread for a caller that holds the run lock, and wait for it. If the caller
        /// is itself an owner thread, it keeps serving its own group's hops while it waits (rendezvous). An exception
        /// thrown by the frame is rethrown here.
        /// </summary>
        internal void Hop(object token, Action<object> action, object state)
        {
            if (ReferenceEquals(current, this))
            {
                action(state);
                return;
            }

            var item = new DynamicWorkItem();
            item.Reset(action, state, token);
            var me = current;
            item.WaiterOwner = me;

            lock (sync)
            {
                if (stopped)
                    throw new GarnetException("Server is shutting down");
                if (!ReferenceEquals(holder, token))
                    throw new InvalidOperationException("A hop requires the group's run lock");
                hops.Enqueue(item);
                EnsureStartedLocked();
                Monitor.PulseAll(sync);
            }

            Interlocked.Increment(ref group.Hops);

            if (me == null)
                item.Wait();
            else
                me.ServeHopsUntil(item);

            item.ThrowIfFailed();
        }

        /// <summary>
        /// Called on this owner's thread while it is blocked inside an invocation: run this group's hops (which can
        /// only belong to that invocation, the holder of the run lock) until <paramref name="awaited"/> is done.
        /// </summary>
        void ServeHopsUntil(DynamicWorkItem awaited)
        {
            while (true)
            {
                DynamicWorkItem next;
                lock (sync)
                {
                    while (!awaited.Done && hops.Count == 0)
                        Monitor.Wait(sync);
                    if (hops.Count == 0)
                        return;
                    next = hops.Dequeue();
                }
                RunItem(next);
            }
        }

        void ThreadMain()
        {
            current = this;
            while (true)
            {
                DynamicWorkItem item;
                var fromMailbox = false;
                lock (sync)
                {
                    while (true)
                    {
                        if (hops.Count > 0)
                        {
                            item = hops.Dequeue();
                            break;
                        }

                        if (holder == null && mailbox.First != null)
                        {
                            if (mailbox.First.Value is DynamicWorkItem run)
                            {
                                mailbox.RemoveFirst();
                                holder = run.Token;
                                item = run;
                                fromMailbox = true;
                                break;
                            }

                            GrantNextLocked();
                            continue;
                        }

                        if (stopping && mailbox.Count == 0 && holder == null)
                        {
                            stopped = true;
                            Monitor.PulseAll(sync);
                            return;
                        }

                        Monitor.Wait(sync);
                    }
                }

                RunItem(item);

                // A top-level item releases the run lock itself; make sure a failure in it cannot leak the lock.
                if (fromMailbox)
                    Release(item.Token);
            }
        }

        void RunItem(DynamicWorkItem item)
        {
            try
            {
                item.Action(item.State);
            }
            catch (Exception ex)
            {
                if (item.Detached)
                    logger?.LogError(ex, "Posted dynamic invocation failed on group {group}", group.Name);
                else
                    item.Error = ExceptionDispatchInfo.Capture(ex);
            }
            finally
            {
                if (!item.Detached)
                    item.Complete();
            }
        }

        /// <summary>
        /// Stop the owner thread once its mailbox has drained. Queued invocations still run (their sessions are
        /// waiting for them); new ones are refused.
        /// </summary>
        internal void Stop()
        {
            Thread t;
            lock (sync)
            {
                stopping = true;
                t = thread;
                if (t == null)
                    stopped = true;
                Monitor.PulseAll(sync);
            }

            if (t != null && !ReferenceEquals(Thread.CurrentThread, t))
            {
                if (!t.Join(TimeSpan.FromSeconds(10)))
                    logger?.LogWarning("Owner thread of dynamic group {group} did not stop in time", group.Name);
            }

            lock (sync)
            {
                stopped = true;
                Monitor.PulseAll(sync);
            }

            try { DetachedSession?.Dispose(); } catch { }
            DetachedSession = null;
        }
    }
}