// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Threading;
using Garnet.server.Auth;
using Microsoft.Extensions.Logging;

namespace Garnet.server
{
    /// <summary>
    /// Runs posts whose target is a keyed procedure, one at a time, on one shared worker thread
    /// (<c>garnet-dyn-post</c>) with a detached session of its own.
    /// </summary>
    internal sealed class DynamicPostWorker : IDisposable
    {
        readonly DynamicRegistry registry;
        readonly BlockingCollection<DynamicPost> queue = [];
        readonly object startLock = new();
        Thread thread;
        RespServerSession detachedSession;

        /// <summary>Posts queued or running on this worker (bounded).</summary>
        internal int PendingPosts;

        public DynamicPostWorker(DynamicRegistry registry)
        {
            this.registry = registry;
        }

        public bool Enqueue(DynamicPost post)
        {
            if (queue.IsAddingCompleted)
                return false;

            if (thread == null)
            {
                lock (startLock)
                {
                    if (thread == null)
                    {
                        thread = new Thread(Main) { IsBackground = true, Name = "garnet-dyn-post" };
                        thread.Start();
                    }
                }
            }

            try
            {
                queue.Add(post);
                return true;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        void Main()
        {
            foreach (var post in queue.GetConsumingEnumerable())
            {
                try
                {
                    if (!registry.IsShutdown)
                    {
                        detachedSession ??= DynamicRegistry.CreateDetachedSession(registry.StoreWrapper);
                        detachedSession.RunPostedDynamic(post);
                    }
                }
                catch (Exception ex)
                {
                    registry.Logger?.LogError(ex, "Posted dynamic invocation of {name} failed", post.Target.Name);
                }
                finally
                {
                    _ = Interlocked.Decrement(ref PendingPosts);
                    post.ReturnBuffer();
                }
            }
        }

        public void Dispose()
        {
            queue.CompleteAdding();
            var t = thread;
            if (t != null && !ReferenceEquals(Thread.CurrentThread, t))
                _ = t.Join(TimeSpan.FromSeconds(10));

            // Queued posts are dropped at shutdown: posts are not durable.
            while (queue.TryTake(out var post))
                post.ReturnBuffer();

            try { detachedSession?.Dispose(); } catch { }
            detachedSession = null;
        }
    }

    public sealed partial class DynamicRegistry
    {
        /// <summary>
        /// A session with no connection, used to run posted invocations: its own storage session, transaction manager
        /// and AOF session id, always authenticated (the poster's user is set before each post).
        /// </summary>
        internal static RespServerSession CreateDetachedSession(StoreWrapper storeWrapper)
            => new(0, new ScratchBufferNetworkSender(), storeWrapper, storeWrapper.subscribeBroker, new GarnetNoAuthAuthenticator(), enableScripts: false);

        /// <summary>
        /// Hand a post to its queue: the mailbox of the target group's owner (affine), or the post worker (keyed).
        /// A post that cannot be queued (shutdown) is dropped.
        /// </summary>
        internal void EnqueuePost(DynamicPost post)
        {
            var queued = false;
            try
            {
                if (shutdown)
                    return;

                if (post.Target.Mode == DynamicMode.Affine)
                {
                    var group = post.Target.Group;
                    var owner = group.Owner;
                    var session = owner.GetOrCreateDetachedSession(storeWrapper);
                    var item = new DynamicWorkItem();

                    // The owner takes the group's run lock for the detached session's invocation and runs the post.
                    item.Reset(static state =>
                    {
                        var p = (DynamicPost)state;
                        var o = p.Target.Group.Owner;
                        try
                        {
                            o.DetachedSession?.RunPostedDynamic(p);
                        }
                        finally
                        {
                            _ = Interlocked.Decrement(ref o.PendingPosts);
                            p.ReturnBuffer();
                        }
                    }, post, session.DynamicRuntime);
                    item.Detached = true;
                    _ = Interlocked.Increment(ref group.Posts);
                    queued = owner.Enqueue(item);
                }
                else
                {
                    queued = PostWorker.Enqueue(post);
                }
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Failed to queue a post to dynamic procedure {name}", post.Target.Name);
            }
            finally
            {
                if (!queued)
                {
                    if (post.Target.Mode == DynamicMode.Affine)
                        _ = Interlocked.Decrement(ref post.Target.Group.Owner.PendingPosts);
                    else
                        _ = Interlocked.Decrement(ref PostWorker.PendingPosts);
                    _ = Interlocked.Increment(ref post.Target.PostsDropped);
                    post.ReturnBuffer();
                }
            }
        }
    }
}
