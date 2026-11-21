// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using NUnit.Framework;
using Tsavorite.core;

namespace Tsavorite.test.recovery
{
    /// <summary>
    /// Holds a store's epoch on a dedicated thread until released, so that epoch actions that wait for every thread holding an older epoch,
    /// such as a page close or a checkpoint's state transition, stay queued until then.
    /// </summary>
    /// <remarks>
    /// Release suspends the thread's epoch. If no other thread then holds the epoch, that call runs the actions that become ready, on the
    /// holder's thread. If one of them throws, the exception escapes Suspend, which drains by re-acquiring the epoch, so the thread is left
    /// holding the epoch; the holder records both, then suspends again so the store can be disposed.
    /// </remarks>
    internal sealed class EpochHolder : IDisposable
    {
        /// <summary>Bounds the waits for the thread, so a failure shows as a timeout rather than a hang.</summary>
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        /// <summary>The thread that holds the epoch.</summary>
        readonly Thread thread;

        /// <summary>Set once the thread holds the epoch.</summary>
        readonly ManualResetEventSlim acquired = new();

        /// <summary>Set to make the thread release the epoch.</summary>
        readonly ManualResetEventSlim release = new();

        /// <summary>What an epoch action run by the thread's Suspend threw out of it, or null; valid once <see cref="Release"/> returns.</summary>
        public Exception ReleaseException { get; private set; }

        /// <summary>Whether the thread still held the epoch after its Suspend threw; valid once <see cref="Release"/> returns.</summary>
        public bool KeptEpoch { get; private set; }

        public EpochHolder(LightEpoch epoch)
        {
            thread = new Thread(() =>
            {
                epoch.Resume();
                acquired.Set();
                release.Wait();
                try
                {
                    epoch.Suspend();
                }
                catch (Exception e)
                {
                    ReleaseException = e;
                    KeptEpoch = epoch.ThisInstanceProtected();
                    if (KeptEpoch)
                        epoch.Suspend();
                }
            })
            { IsBackground = true };
            thread.Start();
            Assert.That(acquired.Wait(Timeout), Is.True, "The holder thread did not acquire the epoch");
        }

        /// <summary>Releases the epoch and waits until the thread has.</summary>
        public void Release()
        {
            release.Set();
            Assert.That(thread.Join(Timeout), Is.True, "The holder thread did not release the epoch");
        }

        public void Dispose()
        {
            if (!release.IsSet)
                Release();
            acquired.Dispose();
            release.Dispose();
        }
    }
}