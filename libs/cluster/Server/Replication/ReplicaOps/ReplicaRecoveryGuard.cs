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

        readonly SemaphoreSlim replicaRecoveryLock = new(1, 1);
        bool replicaRecoveryAdmissionOpen;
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
            replicaRecoveryLock.Wait();
            try
            {
                var id = attachId ?? Guid.NewGuid();
                Volatile.Write(ref replicaAttachGate, new ReplicaAttachState(id));
                Volatile.Write(ref replicaStreamAttachToken, id);
                _ = Interlocked.Exchange(ref replicaRecoveryReplyState, ReplicaRecoveryReplyState.Pending);
                Volatile.Write(ref replicaRecoveryAdmissionOpen, true);
                return id;
            }
            finally
            {
                replicaRecoveryLock.Release();
            }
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

            if (attachId.HasValue && !Volatile.Read(ref replicaRecoveryAdmissionOpen))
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
        /// <param name="guard">Guard that releases the recovery exclusion when disposed.</param>
        /// <returns>True if the handler was admitted.</returns>
        internal bool TryBeginReplicaRecovery(Guid? attachId, out ReplicaRecoveryGuard guard)
        {
            guard = default;
            if (!replicaRecoveryLock.Wait(0))
                return false;

            if (!Volatile.Read(ref replicaRecoveryAdmissionOpen) || !TryEnterReplicaAttach(attachId, out var attachGuard) || !attachGuard.IsActive)
            {
                replicaRecoveryLock.Release();
                return false;
            }

            Volatile.Write(ref replicaRecoveryAdmissionOpen, false);
            guard = new ReplicaRecoveryGuard(this, attachGuard);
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
            Volatile.Write(ref replicaRecoveryAdmissionOpen, false);
            var gate = Volatile.Read(ref replicaAttachGate);
            if (gate != null && (!attachId.HasValue || gate.AttachId == attachId))
            {
                gate.CloseAdmission();
                recvCheckpointHandler?.Cancel();
            }
            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining);
            if (!await replicaRecoveryLock.WaitAsync(0).ConfigureAwait(false))
            {
                if (logger?.IsEnabled(LogLevel.Warning) == true)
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
                    var started = Stopwatch.GetTimestamp();
                    logger.LogWarning(attachFailure,
                        "Waiting for replica recovery before attach cleanup: attachId={attachId}, reason={reason}. Recovery exclusion remains held.",
                        attachId, reason);

                    // The interval controls diagnostics, not the recovery wait.
                    while (!await replicaRecoveryLock.WaitAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false))
                    {
                        logger.LogWarning(
                            "Still waiting for replica recovery before attach cleanup: attachId={attachId}, reason={reason}, elapsedSeconds={elapsedSeconds}. Recovery exclusion remains held.",
                            attachId, reason, Stopwatch.GetElapsedTime(started).TotalSeconds);
                    }
                }
                else
                {
                    await replicaRecoveryLock.WaitAsync().ConfigureAwait(false);
                }
            }
            replicaRecoveryLock.Release();
            if (gate != null && (!attachId.HasValue || gate.AttachId == attachId))
            {
                var drain = gate.WaitForDrainAsync();
                if (!drain.IsCompleted)
                    logger?.LogWarning("Waiting for replica attach operations before cleanup: attachId={attachId}, activeOperations={activeOperations}.",
                        attachId, gate.CurrentCount - 1);
                await drain.ConfigureAwait(false);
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

        internal readonly struct ReplicaRecoveryGuard(ReplicationManager manager, ReplicaAttachGuard attachGuard) : IDisposable
        {
            internal bool TryAuthorizeReply()
                => manager != null && Interlocked.CompareExchange(ref manager.replicaRecoveryReplyState,
                    ReplicaRecoveryReplyState.Authorized, ReplicaRecoveryReplyState.Pending) == ReplicaRecoveryReplyState.Pending;

            public void Dispose()
            {
                manager?.replicaRecoveryLock.Release();
                attachGuard.Dispose();
            }
        }
    }
}