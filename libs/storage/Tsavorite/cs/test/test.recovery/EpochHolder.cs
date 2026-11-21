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
    /// holder's thread.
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

        public EpochHolder(LightEpoch epoch)
        {
            thread = new Thread(() =>
            {
                epoch.Resume();
                acquired.Set();
                release.Wait();
                epoch.Suspend();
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