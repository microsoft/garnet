// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Threading;
using System.Threading.Tasks;
#if DEBUG
using Garnet.common;
#endif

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

        internal async ValueTask DrainReplicaRecoveryAsync()
        {
            // Close admission before waiting for a handler that already acquired the semaphore.
            Volatile.Write(ref replicaRecoveryAdmissionOpen, false);
#if DEBUG
            ExceptionInjectionHelper.DisableException(ExceptionInjectionType.Replication_Signal_Replica_Recovery_Draining);
#endif
            await replicaRecoveryLock.WaitAsync().ConfigureAwait(false);
            replicaRecoveryLock.Release();
        }

        internal readonly struct ReplicaRecoveryGuard(SemaphoreSlim semaphore) : IDisposable
        {
            public void Dispose() => semaphore?.Release();
        }
    }
}