// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager
    {
        enum ReplicaRecoveryReplyState : byte
        {
            Pending,
            Authorized,
            AttachEnded
        }

        ReplicaAttachState replicaAttachGate;

        sealed class ReplicaAttachState(Guid attachId) : OperationDrainGate
        {
            internal Guid AttachId { get; } = attachId;
        }

        // Boxed so that readers on the AOF stream path observe the identity atomically; null when no attach is current
        object replicaStreamAttachToken;
        ReplicaRecoveryReplyState replicaRecoveryReplyState = ReplicaRecoveryReplyState.AttachEnded;

        /// <summary>
        /// Open admission for a new replica attach.
        /// </summary>
        /// <param name="attachId">Identity of this attach; a new one is generated when null.</param>
        /// <returns>The attach identity in effect.</returns>
        internal Guid OpenReplicaRecovery(Guid? attachId = null)
        {
            var id = attachId ?? Guid.NewGuid();
            var attach = new ReplicaAttachState(id);
            Volatile.Write(ref replicaStreamAttachToken, id);
            _ = Interlocked.Exchange(ref replicaRecoveryReplyState, ReplicaRecoveryReplyState.Pending);
            // The outer recovery lock serializes attach lifetimes; publish fully initialized state last.
            Volatile.Write(ref replicaAttachGate, attach);
            return id;
        }

        /// <summary>
        /// Check whether the attach identity is the most recent attach that has not failed.
        /// This stays true after recovery completes so that the AOF stream of the attach is accepted.
        /// </summary>
        /// <param name="attachId">Attach identity to check.</param>
        /// <returns>True if the identity belongs to the current attach.</returns>
        internal bool IsCurrentReplicaAttach(Guid attachId)
            => Volatile.Read(ref replicaStreamAttachToken) is Guid current && current == attachId;

        /// <summary>
        /// Enters the current attach, or permits an untagged operation outside an attach.
        /// </summary>
        /// <param name="attachId">Attach identity of the caller; null identifies an untagged operation.</param>
        /// <param name="guard">Guard that releases the admitted operation, or a no-op guard outside an attach.</param>
        /// <returns>True if the operation is permitted.</returns>
        internal bool TryEnterReplicaAttach(Guid? attachId, out ReplicaAttachGuard guard)
        {
            var attach = Volatile.Read(ref replicaAttachGate);
            guard = default;
            if (attach == null)
                return !attachId.HasValue;
            if ((attachId.HasValue && attachId != attach.AttachId) || !attach.TryEnter())
                return false;

            if (attachId.HasValue && !attach.IsUnclaimedAdmissionOpen)
            {
                attach.Exit();
                return false;
            }
            guard = new ReplicaAttachGuard(attach);
            return true;
        }

        /// <summary>
        /// Try to admit one replica recovery handler.
        /// </summary>
        /// <param name="attachId">Attach identity of the caller; null skips the identity check.</param>
        /// <param name="guard">Guard that releases the admitted recovery operation when disposed.</param>
        /// <returns>True if the handler was admitted.</returns>
        internal bool TryBeginReplicaRecovery(Guid? attachId, out ReplicaRecoveryGuard guard)
        {
            guard = default;
            var attach = Volatile.Read(ref replicaAttachGate);
            if (attach == null || (attachId.HasValue && attachId != attach.AttachId) || !attach.TryEnterOnce())
                return false;

            guard = new ReplicaRecoveryGuard(this, attach);
            return true;
        }

        /// <summary>
        /// End the attach, close admission and wait for any admitted recovery handler.
        /// </summary>
        /// <param name="attachId">Attach identity, used for diagnostics.</param>
        /// <param name="attachFailure">Failure that ended the attach, or null if it completed.</param>
        internal async ValueTask DrainReplicaRecoveryAsync(Guid? attachId = null, Exception attachFailure = null)
        {
            // End the attach and close admission before waiting for an admitted handler.
            // A failed attach must not accept further stream traffic from its primary
            if (attachFailure != null)
                Volatile.Write(ref replicaStreamAttachToken, null);
            _ = Interlocked.Exchange(ref replicaRecoveryReplyState, ReplicaRecoveryReplyState.AttachEnded);
            var gate = Volatile.Read(ref replicaAttachGate);
            if (gate != null && (!attachId.HasValue || gate.AttachId == attachId))
            {
                gate.CloseAdmission();
                recvCheckpointHandler?.Cancel();
            }
            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining);
            if (gate != null && (!attachId.HasValue || gate.AttachId == attachId))
            {
                var recovery = gate.WaitForOnceExitAsync();
                if (!recovery.IsCompleted && logger?.IsEnabled(LogLevel.Warning) == true)
                {
                    var reason = attachFailure switch
                    {
                        TimeoutException => "timeout",
                        OperationCanceledException when ctsRepManager.IsCancellationRequested => "shutdown",
                        OperationCanceledException when resetHandler?.IsCancellationRequested == true => "reset",
                        OperationCanceledException => "canceled",
                        null => "completed",
                        _ => "failed"
                    };
                    logger.LogWarning(attachFailure,
                        "Waiting for replica recovery before attach cleanup: attachId={attachId}, reason={reason}. Recovery exclusion remains held.",
                        attachId, reason);
                    await WaitWithWarningsAsync(recovery, (logger, attachId, reason), static (state, elapsed) =>
                        state.logger.LogWarning(
                            "Still waiting for replica recovery before attach cleanup: attachId={attachId}, reason={reason}, elapsedSeconds={elapsedSeconds}. Recovery exclusion remains held.",
                            state.attachId, state.reason, elapsed.TotalSeconds)).ConfigureAwait(false);
                }
                else
                {
                    await recovery.ConfigureAwait(false);
                }

                var drain = gate.WaitForDrainAsync();
                if (!drain.IsCompleted && logger?.IsEnabled(LogLevel.Warning) == true)
                {
                    logger.LogWarning("Waiting for replica attach operations before cleanup: attachId={attachId}, activeOperations={activeOperations}.",
                        attachId, gate.CurrentCount - 1);
                    await WaitWithWarningsAsync(drain, (logger, attachId, gate), static (state, elapsed) =>
                        state.logger.LogWarning(
                            "Still waiting for replica attach operations before cleanup: attachId={attachId}, activeOperations={activeOperations}, elapsedSeconds={elapsedSeconds}.",
                            state.attachId, state.gate.CurrentCount - 1, elapsed.TotalSeconds)).ConfigureAwait(false);
                }
                else
                {
                    await drain.ConfigureAwait(false);
                }
            }
        }

        static async Task WaitWithWarningsAsync<TState>(ValueTask wait, TState state, Action<TState, TimeSpan> warn)
        {
            var task = wait.AsTask();
            var started = Stopwatch.GetTimestamp();
            while (true)
            {
                try
                {
                    await task.WaitAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false);
                    return;
                }
                catch (TimeoutException)
                {
                    if (task.IsCompleted)
                    {
                        await task.ConfigureAwait(false);
                        return;
                    }
                    warn(state, Stopwatch.GetElapsedTime(started));
                }
            }
        }

        internal void CompleteReplicaAttach(Guid? attachId)
        {
            var gate = Volatile.Read(ref replicaAttachGate);
            if (gate != null && (!attachId.HasValue || gate.AttachId == attachId))
            {
                gate.Complete();
                _ = Interlocked.CompareExchange(ref replicaAttachGate, null, gate);
            }
        }

        internal readonly struct ReplicaAttachGuard(OperationDrainGate gate) : IDisposable
        {
            internal bool IsActive => gate != null;

            public void Dispose() => gate?.Exit();
        }

        internal readonly struct ReplicaRecoveryGuard(ReplicationManager manager, OperationDrainGate gate) : IDisposable
        {
            internal bool TryAuthorizeReply()
                => manager != null && Interlocked.CompareExchange(ref manager.replicaRecoveryReplyState,
                    ReplicaRecoveryReplyState.Authorized, ReplicaRecoveryReplyState.Pending) == ReplicaRecoveryReplyState.Pending;

            public void Dispose() => gate?.ExitOnce();
        }
    }
}