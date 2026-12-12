// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Garnet.cluster;
using NUnit.Framework;

namespace Garnet.test.cluster
{
    [TestFixture]
    public class OperationDrainGateTests : TestBase
    {
        [Test, CancelAfter(10_000)]
        public async Task IdleGateClosesAndCompletes(CancellationToken cancellationToken)
        {
            var gate = new OperationDrainGate();
            Assert.That(gate.CurrentCount, Is.EqualTo(1));
            Assert.Throws<InvalidOperationException>(() => gate.WaitForDrainAsync());
            Assert.That(gate.TryEnter(), Is.True);
            gate.Exit();

            gate.CloseAdmission();
            await gate.WaitForDrainAsync(cancellationToken);
            gate.CloseAdmission();
            Assert.That(gate.TryEnter(), Is.False);
            Assert.That(gate.CurrentCount, Is.EqualTo(1));

            gate.Complete();
            Assert.That(gate.CurrentCount, Is.Zero);
            Assert.That(gate.TryEnter(), Is.False);
            Assert.Throws<InvalidOperationException>(gate.Complete);
        }

        [Test, CancelAfter(10_000)]
        public async Task DrainWaitsForEveryAdmittedWorker(CancellationToken cancellationToken)
        {
            var gate = new OperationDrainGate();
            Assert.That(gate.TryEnter(), Is.True);
            Assert.That(gate.TryEnter(), Is.True);
            Assert.That(gate.CurrentCount, Is.EqualTo(3));
            Assert.Throws<InvalidOperationException>(gate.Complete);

            gate.CloseAdmission();
            var drain = gate.WaitForDrainAsync(cancellationToken);
            Assert.That(drain.IsCompleted, Is.False);
            Assert.Throws<InvalidOperationException>(() => gate.WaitForDrainAsync());
            Assert.That(gate.TryEnter(), Is.False);
            Assert.Throws<InvalidOperationException>(gate.Complete);

            gate.Exit();
            Assert.That(gate.CurrentCount, Is.EqualTo(2));
            Assert.That(drain.IsCompleted, Is.False);
            gate.Exit();
            await drain;
            Assert.That(gate.CurrentCount, Is.EqualTo(1));
            Assert.Throws<InvalidOperationException>(gate.Exit);

            gate.Complete();
            Assert.That(gate.CurrentCount, Is.Zero);
        }

        [Test, CancelAfter(10_000)]
        public async Task CancelingDrainWaitAllowsRetry(CancellationToken cancellationToken)
        {
            var gate = new OperationDrainGate();
            Assert.That(gate.TryEnter(), Is.True);
            gate.CloseAdmission();
            using var canceled = new CancellationTokenSource();
            await canceled.CancelAsync();
            Assert.ThrowsAsync(Is.InstanceOf<OperationCanceledException>(), async () => await gate.WaitForDrainAsync(canceled.Token));
            var drain = gate.WaitForDrainAsync(cancellationToken);
            Assert.That(drain.IsCompleted, Is.False);

            gate.Exit();
            await drain;
            gate.Complete();
        }

        [Test, CancelAfter(10_000)]
        public async Task OneShotAndOrdinaryOperationsDrainIndependently(CancellationToken cancellationToken)
        {
            var gate = new OperationDrainGate();
            Assert.That(gate.IsUnclaimedAdmissionOpen, Is.True);
            Assert.That(gate.TryEnter(), Is.True);
            Assert.That(gate.TryEnterOnce(), Is.True);
            Assert.That(gate.IsUnclaimedAdmissionOpen, Is.False);
            Assert.That(gate.TryEnterOnce(), Is.False);
            Assert.That(gate.TryEnter(), Is.True, "Ordinary operations may still enter while admission is open.");
            gate.Exit();

            gate.CloseAdmission();
            var recovery = gate.WaitForOnceExitAsync(cancellationToken);
            Assert.That(recovery.IsCompleted, Is.False);
            Assert.Throws<InvalidOperationException>(() => gate.WaitForDrainAsync());
            gate.ExitOnce();
            await recovery;
            Assert.That(gate.TryEnterOnce(), Is.False, "One-shot admission remains consumed after exit.");
            Assert.Throws<InvalidOperationException>(gate.ExitOnce);

            var drain = gate.WaitForDrainAsync(cancellationToken);
            Assert.That(drain.IsCompleted, Is.False, "An ordinary operation remains active.");
            gate.Exit();
            await drain;
            gate.Complete();
        }

        [Test, CancelAfter(10_000)]
        public async Task CancelingOneShotWaitAllowsRetry(CancellationToken cancellationToken)
        {
            var gate = new OperationDrainGate();
            Assert.That(gate.TryEnterOnce(), Is.True);
            gate.CloseAdmission();
            using var canceled = new CancellationTokenSource();
            await canceled.CancelAsync();
            Assert.ThrowsAsync(Is.InstanceOf<OperationCanceledException>(), async () => await gate.WaitForOnceExitAsync(canceled.Token));
            var wait = gate.WaitForOnceExitAsync(cancellationToken);
            Assert.That(wait.IsCompleted, Is.False);
            gate.ExitOnce();
            await wait;
            await gate.WaitForDrainAsync(cancellationToken);
            gate.Complete();
        }

        [Test, CancelAfter(30_000)]
        public async Task ConcurrentOneShotAdmissionSucceedsOnlyOnce(CancellationToken cancellationToken)
        {
            for (var iteration = 0; iteration < 100; iteration++)
            {
                var gate = new OperationDrainGate();
                var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var attempts = Enumerable.Range(0, 32).Select(_ => Task.Run(async () =>
                {
                    await start.Task;
                    if (!gate.TryEnterOnce())
                        return false;
                    gate.ExitOnce();
                    return true;
                }, cancellationToken)).ToArray();

                start.TrySetResult(true);
                var admitted = await Task.WhenAll(attempts).WaitAsync(cancellationToken);
                Assert.That(admitted.Count(static result => result), Is.EqualTo(1));
                Assert.That(gate.TryEnterOnce(), Is.False);
                gate.CloseAdmission();
                await gate.WaitForOnceExitAsync(cancellationToken);
                await gate.WaitForDrainAsync(cancellationToken);
                gate.Complete();
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task CloseRacesWithOneShotAdmission(CancellationToken cancellationToken)
        {
            for (var iteration = 0; iteration < 500; iteration++)
            {
                var gate = new OperationDrainGate();
                var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var worker = Task.Run(async () =>
                {
                    await start.Task;
                    if (gate.TryEnterOnce())
                        gate.ExitOnce();
                }, cancellationToken);
                var closer = Task.Run(async () =>
                {
                    await start.Task;
                    gate.CloseAdmission();
                    await gate.WaitForOnceExitAsync(cancellationToken);
                    await gate.WaitForDrainAsync(cancellationToken);
                }, cancellationToken);

                start.TrySetResult(true);
                await Task.WhenAll(closer, worker).WaitAsync(cancellationToken);
                Assert.That(gate.TryEnterOnce(), Is.False);
                gate.Complete();
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task OneShotExitRacesWithLastOrdinaryExit(CancellationToken cancellationToken)
        {
            for (var iteration = 0; iteration < 500; iteration++)
            {
                var gate = new OperationDrainGate();
                Assert.That(gate.TryEnter(), Is.True);
                Assert.That(gate.TryEnterOnce(), Is.True);
                gate.CloseAdmission();
                var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var once = Task.Run(async () =>
                {
                    await start.Task;
                    gate.ExitOnce();
                }, cancellationToken);
                var worker = Task.Run(async () =>
                {
                    await start.Task;
                    gate.Exit();
                }, cancellationToken);

                start.TrySetResult(true);
                await gate.WaitForOnceExitAsync(cancellationToken);
                await gate.WaitForDrainAsync(cancellationToken);
                await Task.WhenAll(once, worker).WaitAsync(cancellationToken);
                gate.Complete();
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task CloseRacesWithConcurrentEntries(CancellationToken cancellationToken)
        {
            const int workers = 32;
            const int iterations = 100;
            for (var iteration = 0; iteration < iterations; iteration++)
            {
                var gate = new OperationDrainGate();
                var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var attempted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var remaining = workers;
                var admitted = 0;
                var tasks = Enumerable.Range(0, workers).Select(_ => Task.Run(async () =>
                {
                    await start.Task;
                    var entered = gate.TryEnter();
                    if (entered)
                        Interlocked.Increment(ref admitted);
                    if (Interlocked.Decrement(ref remaining) == 0)
                        attempted.TrySetResult(true);
                    if (entered)
                    {
                        try
                        {
                            await release.Task;
                        }
                        finally
                        {
                            gate.Exit();
                        }
                    }
                }, cancellationToken)).ToArray();

                var closer = Task.Run(async () =>
                {
                    await start.Task;
                    gate.CloseAdmission();
                }, cancellationToken);
                try
                {
                    start.TrySetResult(true);
                    await closer.WaitAsync(cancellationToken);
                    await attempted.Task.WaitAsync(cancellationToken);
                    Assert.That(gate.TryEnter(), Is.False);
                    Assert.That(gate.CurrentCount, Is.EqualTo(admitted + 1));
                    if (admitted == 0)
                        Assert.That(gate.WaitForDrainAsync().IsCompletedSuccessfully, Is.True);
                }
                finally
                {
                    release.TrySetResult(true);
                }
                await Task.WhenAll(tasks).WaitAsync(cancellationToken);
                await gate.WaitForDrainAsync(cancellationToken);
                gate.Complete();
                Assert.That(gate.CurrentCount, Is.Zero);
            }
        }

        [Test, CancelAfter(30_000)]
        public async Task CloseRacesWithLastExit(CancellationToken cancellationToken)
        {
            for (var iteration = 0; iteration < 500; iteration++)
            {
                var gate = new OperationDrainGate();
                Assert.That(gate.TryEnter(), Is.True);
                var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var closer = Task.Run(async () =>
                {
                    await start.Task;
                    gate.CloseAdmission();
                    await gate.WaitForDrainAsync(cancellationToken);
                }, cancellationToken);
                var worker = Task.Run(async () =>
                {
                    await start.Task;
                    gate.Exit();
                }, cancellationToken);

                start.TrySetResult(true);
                await Task.WhenAll(closer, worker).WaitAsync(cancellationToken);
                gate.Complete();
                Assert.That(gate.CurrentCount, Is.Zero);
            }
        }
    }
}