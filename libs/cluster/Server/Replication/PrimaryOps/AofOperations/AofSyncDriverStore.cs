// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    /// <summary>
    /// Storage provider for AOF tasks
    /// </summary>
    internal sealed class AofSyncDriverStore : IDisposable
    {
        internal sealed class LogShiftTailCallback(int physicalSublogIdx, AofSyncDriverStore store)
        {
            readonly int physicalSublogIdx = physicalSublogIdx;
            readonly AofSyncDriverStore store = store;

            internal void SafeTailPageShiftCallback(long oldTailAddress, long newTailAddress)
            {
                // Truncate 2 pages above ReadOnly mark, so that we have sufficient time to shift begin before we flush.
                // Make sure this is page-aligned, in case we go to a non-page-aligned ReadOnlyAddress.
                var truncateUntilAddress = store.clusterProvider.storeWrapper.appendOnlyFile.Log.UnsafeGetReadOnlyAddressAbove(physicalSublogIdx, newTailAddress, numPagesAbove: 2);
                if (truncateUntilAddress > 0)
                    _ = store.SafeTruncateAof(truncateUntilAddress, physicalSublogIdx);
            }
        }

        readonly ClusterProvider clusterProvider;
        readonly ILogger logger;

        AofSyncDriver[] syncDrivers;
        int numDrivers;
        SingleWriterMultiReaderLock _lock;
        bool _disposed;
        internal AofAddress TruncatedUntil;

        public int AofSyncDriverCount => numDrivers;

        public AofSyncDriverStore(ClusterProvider clusterProvider, int initialSize = 1, ILogger logger = null)
        {
            this.clusterProvider = clusterProvider;
            this.logger = logger;
            syncDrivers = new AofSyncDriver[initialSize];
            numDrivers = 0;
            if (clusterProvider.storeWrapper.appendOnlyFile != null)
            {
                if (clusterProvider.serverOptions.FastAofTruncate)
                {
                    for (var i = 0; i < clusterProvider.serverOptions.AofPhysicalSublogCount; i++)
                    {
                        var logShiftTailCallback = new LogShiftTailCallback(i, this);
                        clusterProvider.storeWrapper.appendOnlyFile.Log.SetLogShiftTailCallback(i, logShiftTailCallback.SafeTailPageShiftCallback);
                    }
                }
            }
            TruncatedUntil = AofAddress.Create(clusterProvider.serverOptions.AofPhysicalSublogCount, 0);
        }

        /// <summary>
        /// Safely truncate AOF sublog
        /// </summary>
        /// <param name="truncateUntil"></param>
        /// <param name="physicalSublogIdx"></param>
        /// <returns></returns>
        long SafeTruncateAof(long truncateUntil, int physicalSublogIdx)
        {
            _lock.WriteLock();

            if (_disposed)
            {
                _lock.WriteUnlock();
                return -1;
            }

            // Calculate min address of all iterators
            var TruncatedUntil = truncateUntil;
            try
            {
                for (var i = 0; i < numDrivers; i++)
                {
                    Debug.Assert(syncDrivers[i] != null, $"syncDriver cannot be null at {nameof(SafeTruncateAof)}");
                    var prevAddress = syncDrivers[i].GetPreviousAddress(physicalSublogIdx);
                    if (prevAddress < TruncatedUntil)
                        TruncatedUntil = prevAddress;
                }

                // Bound truncation by replicationOffset to avoid truncating replica log beyond the point of active replay
                var replicationUpperBound = clusterProvider.replicationManager.GetReplicationOffset(physicalSublogIdx);
                if (replicationUpperBound < TruncatedUntil)
                    TruncatedUntil = replicationUpperBound;

                // Inform that we have logically truncatedUntil
                this.TruncatedUntil.MonotonicUpdate(TruncatedUntil, physicalSublogIdx);
            }
            finally
            {
                // Release lock early
                _lock.WriteUnlock();
            }

            if (clusterProvider.serverOptions.FastAofTruncate)
            {
                clusterProvider.storeWrapper.appendOnlyFile?.Log.UnsafeShiftBeginAddress(physicalSublogIdx, TruncatedUntil, snapToPageStart: true, truncateLog: true);
            }
            else
            {
                clusterProvider.storeWrapper.appendOnlyFile?.Log.TruncateUntil(physicalSublogIdx, TruncatedUntil);
                clusterProvider.storeWrapper.appendOnlyFile?.Log.Commit();
            }

            return TruncatedUntil;
        }

        /// <summary>
        /// Safely truncate AOF until provided address by checking against active AofSyncDrivers
        /// </summary>
        /// <param name="role">Role of caller</param>
        /// <param name="truncateUntil">TruncateUntil address</param>
        /// <param name="truncatedUntil">Published logical truncation frontier, captured before releasing the writer lock.
        /// Physical log reclamation may lag behind this frontier.</param>
        public void SafeTruncateAof(NodeRole role, in AofAddress truncateUntil, out AofAddress truncatedUntil)
        {
            Debug.Assert(role == NodeRole.PRIMARY, $"{nameof(SafeTruncateAof)} should be called only by a PRIMARY node!");
            _lock.WriteLock();

            // Calculate min address of all iterators
            var TruncatedUntil = truncateUntil;
            try
            {
                if (_disposed)
                    ExceptionUtils.ThrowException(new ObjectDisposedException(nameof(AofSyncDriverStore)));

                for (var i = 0; i < numDrivers; i++)
                {
                    Debug.Assert(syncDrivers[i] != null, $"syncDriver cannot be null {nameof(SafeTruncateAof)}");
                    var previousAddress = syncDrivers[i].PreviousAddress;
                    for (var physicalSublogIdx = 0; physicalSublogIdx < previousAddress.Length; physicalSublogIdx++)
                    {
                        if (previousAddress[physicalSublogIdx] < TruncatedUntil[physicalSublogIdx])
                            TruncatedUntil[physicalSublogIdx] = previousAddress[physicalSublogIdx];
                    }
                }

                // NOTE: Do not need truncation based on replicationOffset because caller should always be a PRIMARY.
                // Inform that we have logically truncatedUntil
                this.TruncatedUntil.MonotonicUpdate(ref TruncatedUntil);
                truncatedUntil = this.TruncatedUntil;
            }
            finally
            {
                // Release lock early
                _lock.WriteUnlock();
            }

            if (clusterProvider.serverOptions.FastAofTruncate)
            {
                clusterProvider.storeWrapper.appendOnlyFile?.Log.UnsafeShiftBeginAddress(TruncatedUntil, snapToPageStart: true, truncateLog: true);
            }
            else
            {
                clusterProvider.storeWrapper.appendOnlyFile?.Log.TruncateUntil(TruncatedUntil);
                clusterProvider.storeWrapper.appendOnlyFile?.Log.Commit();
            }
        }

        /// <summary>
        /// Get relevant information for all attached replicas
        /// </summary>
        /// <param name="PrimaryReplicationOffset"></param>
        /// <returns></returns>
        public List<RoleInfo> GetReplicaInfo(in AofAddress PrimaryReplicationOffset)
        {
            // secondary0: ip=127.0.0.1,port=7001,state=online,offset=56,lag=0
            List<RoleInfo> replicaInfo = new(numDrivers);

            _lock.ReadLock();
            var current = clusterProvider.clusterManager.CurrentConfig;
            try
            {
                if (_disposed) return replicaInfo;

                for (var i = 0; i < numDrivers; ++i)
                {
                    var cr = syncDrivers[i];
                    var (address, port) = current.GetWorkerClientAddressFromNodeId(cr.RemoteNodeId);
                    replicaInfo.Add(new()
                    {
                        address = address,
                        port = port,
                        replication_state = cr.IsConnected ? "online" : "offline",
                        replication_offset = cr.PreviousAddress,
                        replication_lag = cr.PreviousAddress.Diff(PrimaryReplicationOffset)
                    });
                }
            }
            finally
            {
                _lock.ReadUnlock();
            }
            return replicaInfo;
        }

        /// <summary>
        /// Count the connected replicas that have been sent the AOF up to the provided address on every sublog
        /// </summary>
        /// <param name="address">AOF address to compare against</param>
        /// <returns>Number of connected replicas at or past the address</returns>
        public int CountReplicasSentUntil(in AofAddress address)
        {
            var count = 0;

            _lock.ReadLock();
            try
            {
                if (_disposed) return count;

                for (var i = 0; i < numDrivers; i++)
                {
                    var cr = syncDrivers[i];
                    if (cr.IsConnected && !cr.SentAddress.AnyLesser(address))
                        count++;
                }
            }
            finally
            {
                _lock.ReadUnlock();
            }
            return count;
        }

        /// <summary>
        /// Publish one physical sublog's minimum shipped address across all attached replicas into
        /// the AOF backpressure gate (long.MaxValue when none is attached, which releases it). A
        /// sync task calls this for its own sublog as it ships, so only the watermark of the sublog
        /// that made progress is recomputed and written. Appenders self-check their own tail against
        /// the watermark, so this is a freshness hint, never a correctness action: a stale value
        /// makes appenders stall sooner, not later. Must not be called while holding the store lock.
        /// </summary>
        /// <param name="physicalSublogIdx"></param>
        internal void PublishShippedAddress(int physicalSublogIdx)
        {
            var appendOnlyFile = clusterProvider.storeWrapper.appendOnlyFile;
            var backpressure = appendOnlyFile?.backpressure;
            if (backpressure == null)
                return;

            var minShipped = long.MaxValue;
            _lock.ReadLock();
            try
            {
                if (!_disposed && numDrivers > 0)
                {
                    for (var i = 0; i < numDrivers; i++)
                        minShipped = Math.Min(minShipped, syncDrivers[i].GetShippedWatermarkAddress(physicalSublogIdx));
                }
            }
            finally
            {
                _lock.ReadUnlock();
            }

            backpressure.PublishShippedAddress(physicalSublogIdx, minShipped);
        }

        /// <summary>
        /// Publish every physical sublog's minimum shipped address across all attached replicas into
        /// the AOF backpressure gate (long.MaxValue per sublog when none is attached, or during
        /// dispose, which releases the gate). The store calls this whenever the driver set changes,
        /// since attaching or detaching a replica can change every sublog's minimum at once. Must
        /// not be called while holding the store lock.
        /// </summary>
        internal void PublishShippedAddresses()
        {
            var appendOnlyFile = clusterProvider.storeWrapper.appendOnlyFile;
            var backpressure = appendOnlyFile?.backpressure;
            if (backpressure == null)
                return;

            var sublogCount = clusterProvider.serverOptions.AofPhysicalSublogCount;
            _lock.ReadLock();
            try
            {
                if (_disposed || numDrivers == 0)
                {
                    for (var physicalSublogIdx = 0; physicalSublogIdx < sublogCount; physicalSublogIdx++)
                        backpressure.PublishShippedAddress(physicalSublogIdx, long.MaxValue);
                }
                else
                {
                    for (var physicalSublogIdx = 0; physicalSublogIdx < sublogCount; physicalSublogIdx++)
                    {
                        var minShipped = long.MaxValue;
                        for (var i = 0; i < numDrivers; i++)
                            minShipped = Math.Min(minShipped, syncDrivers[i].GetShippedWatermarkAddress(physicalSublogIdx));
                        backpressure.PublishShippedAddress(physicalSublogIdx, minShipped);
                    }
                }
            }
            finally
            {
                _lock.ReadUnlock();
            }
        }

        /// <summary>
        /// Dispose the AofSyncDriverStore
        /// </summary>
        public void Dispose()
        {
            try
            {
                _lock.WriteLock();
                if (_disposed) return;
                _disposed = true;
            }
            finally
            {
                _lock.WriteUnlock();
            }

            for (var i = 0; i < numDrivers; i++)
            {
                var syncDriver = syncDrivers[i];
                syncDrivers[i] = null;
                try
                {
                    syncDriver?.Dispose();
                }
                catch { }
            }
            numDrivers = 0;
            Array.Clear(syncDrivers);

            // With no drivers attached, PublishShippedAddresses writes a max watermark per sublog,
            // making every appender's computed lag non-positive so none stalls on the gate.
            PublishShippedAddresses();
        }

        /// <summary>
        /// Add a new AofSyncDriver
        /// </summary>
        /// <param name="remoteNodeId"></param>
        /// <param name="startAddress"></param>
        /// <param name="aofSyncDriver"></param>
        /// <param name="attachId">Attach identity tagged onto the driver's connection names, or null for untagged connections.</param>
        /// <returns></returns>
        /// <exception cref="GarnetException"></exception>
        public bool TryAddReplicationDriver(string remoteNodeId, ref AofAddress startAddress, out AofSyncDriver aofSyncDriver, Guid? attachId = null)
        {
            aofSyncDriver = null;

            startAddress.SetValueIf(ReplicationManager.kFirstValidAofAddress, 0);
            var success = false;
            var current = clusterProvider.clusterManager.CurrentConfig;
            var (address, port) = current.GetWorkerAddressFromNodeId(remoteNodeId);

            // If address is null or port is not valid, we cannot create a task
            if (address == null || port <= 0 || ExceptionInjectionHelper.TriggerCondition(ExceptionInjectionType.Replication_Failed_To_AddAofSyncTask_UnknownNode))
                throw new GarnetException($"Failed to create AOF sync task for {remoteNodeId} with address {address} and port {port}");

            // Create AofSyncTask
            try
            {
                aofSyncDriver = new AofSyncDriver(
                    clusterProvider,
                    this,
                    current.LocalNodeId,
                    remoteNodeId,
                    new IPEndPoint(IPAddress.Parse(address), port),
                    ref startAddress,
                    attachId,
                    logger);
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "An error occurred at TryAddReplicationTask task creation for {remoteNodeId}", remoteNodeId);
                return false;
            }

            Debug.Assert(aofSyncDriver != null, $"aofSyncTaskInfo should not be null {nameof(TryAddReplicationDriver)}");

            // Lock to prevent add/remove tasks and truncate operations
            _lock.WriteLock();
            try
            {
                if (_disposed) return success;

                // Fail adding the task if truncation has happened, and we are not in AllowDataLoss mode
                if (startAddress.AnyLesser(TruncatedUntil) && !clusterProvider.AllowDataLoss)
                {
                    logger?.LogWarning("AOF sync task for {remoteNodeId}, with start address {startAddress}, could not be added, local AOF is truncated until {truncatedUntil}", remoteNodeId, startAddress, TruncatedUntil);
                    return success;
                }

                // Iterate array of existing tasks and update associated task if it already exists
                for (var i = 0; i < numDrivers; i++)
                {
                    var syncDriver = syncDrivers[i];
                    Debug.Assert(syncDriver != null, "syncDriver should not be null");
                    if (syncDriver.RemoteNodeId == remoteNodeId)
                    {
                        syncDrivers[i] = aofSyncDriver;
                        syncDriver.Dispose();
                        success = true;
                        break;
                    }
                }

                // If task did not exist we add it here
                if (!success)
                {
                    if (numDrivers == syncDrivers.Length)
                    {
                        var old_tasks = syncDrivers;
                        var _tasks = new AofSyncDriver[syncDrivers.Length * 2];
                        Array.Copy(syncDrivers, _tasks, syncDrivers.Length);
                        syncDrivers = _tasks;
                        Array.Clear(old_tasks);
                    }
                    syncDrivers[numDrivers++] = aofSyncDriver;
                    success = true;
                }
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "An error occurred at TryAddReplicationTask task addition for {remoteNodeId}", remoteNodeId);
            }
            finally
            {
                _lock.WriteUnlock();
                if (!success)
                {
                    aofSyncDriver?.Dispose();
                    aofSyncDriver = null;
                }
            }

            if (success)
                PublishShippedAddresses();

            return success;
        }

        /// <summary>
        /// Add AofSyncDrivers collection
        /// </summary>
        /// <param name="replicaSyncSessions"></param>
        /// <param name="startAddress"></param>
        /// <returns></returns>
        /// <exception cref="GarnetException"></exception>
        public bool TryAddReplicationDrivers(ReplicaSyncSession[] replicaSyncSessions, ref AofAddress startAddress)
        {
            var current = clusterProvider.clusterManager.CurrentConfig;
            var success = true;
            startAddress.SetValueIf(ReplicationManager.kFirstValidAofAddress, 0);

            // First iterate through all sync sessions and add an AOF sync task
            // All tasks will be
            foreach (var rss in replicaSyncSessions)
            {
                if (rss == null) continue;
                var replicaNodeId = rss.replicaSyncMetadata.originNodeId;
                var (address, port) = current.GetWorkerAddressFromNodeId(replicaNodeId);

                // If address is null or port is not valid, we cannot create a task
                if (address == null || port <= 0)
                    throw new GarnetException($"Failed to create AOF sync task for {replicaNodeId} with address {address} and port {port}");

                try
                {
                    rss.AddAofSyncTask(new AofSyncDriver(
                        clusterProvider,
                        this,
                        current.LocalNodeId,
                        replicaNodeId,
                        new IPEndPoint(IPAddress.Parse(address), port),
                        ref startAddress,
                        rss.attachId,
                        logger));
                }
                catch (Exception ex)
                {
                    logger?.LogError(ex, "{method} creating AOF sync task for {replicaNodeId} failed", nameof(TryAddReplicationDrivers), replicaNodeId);
                    return false;
                }
            }

            _lock.WriteLock();
            try
            {
                if (_disposed) return false;

                // Fail adding the task if truncation has happened
                if (startAddress.AnyLesser(TruncatedUntil) && !clusterProvider.AllowDataLoss)
                {
                    logger?.LogError("{method} failed to add tasks for AOF sync {startAddress} {truncatedUntil}", nameof(TryAddReplicationDrivers), startAddress, TruncatedUntil);
                    return false;
                }

                foreach (var rss in replicaSyncSessions)
                {
                    if (rss == null) continue;

                    var added = false;
                    // Find if AOF sync task already exists
                    for (var i = 0; i < numDrivers; i++)
                    {
                        var syncDriver = syncDrivers[i];
                        Debug.Assert(syncDriver != null, $"syncDrive should not be null {nameof(TryAddReplicationDrivers)}");
                        if (syncDriver.RemoteNodeId == rss.replicaSyncMetadata.originNodeId)
                        {
                            syncDrivers[i] = rss.AofSyncDriver;
                            syncDriver.Dispose();
                            added = true;
                            break;
                        }
                    }

                    if (added) continue;

                    // If AOF sync task did not exist and was not added we added below
                    // Check if array can hold a new AOF sync task
                    if (numDrivers == syncDrivers.Length)
                    {
                        var old_tasks = syncDrivers;
                        var _tasks = new AofSyncDriver[syncDrivers.Length * 2];
                        Array.Copy(syncDrivers, _tasks, syncDrivers.Length);
                        syncDrivers = _tasks;
                        Array.Clear(old_tasks);
                    }
                    // Add new AOF sync task
                    syncDrivers[numDrivers++] = rss.AofSyncDriver;
                }

                success = true;
            }
            finally
            {
                _lock.WriteUnlock();

                if (!success)
                {
                    foreach (var rss in replicaSyncSessions)
                    {
                        if (rss == null) continue;
                        rss.AofSyncDriver?.Dispose();
                    }
                }
            }

            if (success)
                PublishShippedAddresses();

            return true;
        }

        /// <summary>
        /// Remove provided AofSyncDriver
        /// </summary>
        /// <param name="aofSyncDriver"></param>
        /// <returns></returns>
        public bool TryRemove(AofSyncDriver aofSyncDriver)
        {
            // Lock addition of new tasks
            _lock.WriteLock();

            var success = false;
            try
            {
                if (_disposed) return success;

                for (var i = 0; i < numDrivers; i++)
                {
                    var syncDriver = syncDrivers[i];
                    Debug.Assert(syncDriver != null, $"syncDriver should not be null at {nameof(TryRemove)}");
                    if (syncDriver == aofSyncDriver)
                    {
                        syncDrivers[i] = null;
                        if (i < numDrivers - 1)
                        {
                            // Swap the last task into the free slot
                            syncDrivers[i] = syncDrivers[numDrivers - 1];
                            syncDrivers[numDrivers - 1] = null;
                        }
                        // Reduce the number of tasks
                        numDrivers--;

                        // Kill the task
                        try
                        {
                            syncDriver.Dispose();
                        }
                        catch { }
                        success = true;
                        break;
                    }
                }
            }
            finally
            {
                _lock.WriteUnlock();
            }

            if (success)
                PublishShippedAddresses();

            return success;
        }

        /// <summary>
        /// Count the number of AofSyncDriver connections
        /// </summary>
        /// <returns></returns>
        public int CountConnectedReplicas()
        {
            var count = 0;
            _lock.ReadLock();
            try
            {
                if (_disposed) return 0;

                for (var i = 0; i < numDrivers; i++)
                {
                    var t = syncDrivers[i];
                    count += t.IsConnected ? 1 : 0;
                }
            }
            finally
            {
                _lock.ReadUnlock();
            }
            return count;
        }

        /// <summary>
        /// Update TruncatedUntil address
        /// </summary>
        /// <param name="truncatedUntil"></param>
        public void UpdateTruncatedUntil(AofAddress truncatedUntil)
        {
            try
            {
                _lock.WriteLock();
                TruncatedUntil.MonotonicUpdate(ref truncatedUntil);
            }
            finally
            {
                _lock.WriteUnlock();
            }
        }

        /// <summary>
        /// Remove and dispose all active aof sync drivers
        /// </summary>
        public void Reset()
        {
            try
            {
                _lock.WriteLock();
                if (_disposed) return;
                for (var i = 0; i < numDrivers; i++)
                {
                    var syncDriver = syncDrivers[i];
                    syncDrivers[i] = null;
                    try
                    {
                        syncDriver?.Dispose();
                    }
                    catch { }
                }
                numDrivers = 0;
                Array.Clear(syncDrivers);
            }
            finally
            {
                _lock.WriteUnlock();
            }

            // No drivers remain, so PublishShippedAddresses writes a max watermark per sublog and
            // no appender stays stalled on the gate.
            PublishShippedAddresses();
        }

#if DEBUG
        internal AofSyncDriver TryGetDriver(string remoteNodeId)
        {
            _lock.ReadLock();
            try
            {
                if (_disposed) return null;

                for (var i = 0; i < numDrivers; i++)
                {
                    var syncDriver = syncDrivers[i];
                    if (syncDriver.RemoteNodeId == remoteNodeId)
                        return syncDriver;
                }
                return null;
            }
            finally
            {
                _lock.ReadUnlock();
            }
        }
#endif
    }
}