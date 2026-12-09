// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
#if DEBUG
using Garnet.common;
#endif
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal sealed partial class ReplicationManager
    {
        readonly SemaphoreSlim replicaRecoveryLock = new(1, 1);
        bool replicaRecoveryAdmissionOpen;
        Guid replicaAttachId;

        internal Guid OpenReplicaRecovery()
        {
            replicaRecoveryLock.Wait();
            try
            {
                replicaAttachId = Guid.NewGuid();
                Volatile.Write(ref replicaRecoveryAdmissionOpen, true);
                return replicaAttachId;
            }
            finally
            {
                replicaRecoveryLock.Release();
            }
        }

        internal bool TryBeginReplicaRecovery(Guid? attachId, out ReplicaRecoveryGuard guard)
        {
            guard = default;
            if (!replicaRecoveryLock.Wait(0))
                return false;

            if (!Volatile.Read(ref replicaRecoveryAdmissionOpen) || (attachId.HasValue && attachId != replicaAttachId))
            {
                replicaRecoveryLock.Release();
                return false;
            }

            Volatile.Write(ref replicaRecoveryAdmissionOpen, false);
            guard = new ReplicaRecoveryGuard(replicaRecoveryLock);
            return true;
        }

        internal async ValueTask DrainReplicaRecoveryAsync(Guid? attachId = null, Exception attachFailure = null)
        {
            // Close admission before waiting for a handler that already acquired the semaphore.
            Volatile.Write(ref replicaRecoveryAdmissionOpen, false);
#if DEBUG
            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining);
#endif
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
        }

        internal readonly struct ReplicaRecoveryGuard(SemaphoreSlim semaphore) : IDisposable
        {
            public void Dispose() => semaphore?.Release();
        }
    }
}