// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Garnet.client;
using Garnet.common;
using Garnet.server;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.cluster
{
    /// <summary>
    /// MigrateSession
    /// </summary>
    internal sealed partial class MigrateSession : IDisposable
    {
        static readonly Memory<byte> IMPORTING = "IMPORTING"u8.ToArray();
        static readonly Memory<byte> NODE = "NODE"u8.ToArray();
        static readonly Memory<byte> STABLE = "STABLE"u8.ToArray();

        readonly ClusterSession clusterSession;
        readonly ClusterProvider clusterProvider;

        /// <summary>
        /// Get/Set migration status
        /// </summary>
        internal MigrateState Status { get; set; }

        readonly ILogger logger;
        readonly string _targetAddress;
        readonly int _targetPort;
        readonly string _targetNodeId;
        readonly string _username;
        readonly string _passwd;
        readonly string _sourceNodeId;
        readonly bool _copyOption;
        readonly bool _replaceOption;
        readonly TimeSpan _timeout;
        readonly List<(int, int)> _slotRanges;
        SingleWriterMultiReaderLock _disposed;

        readonly HashSet<int> _sslots;
        readonly ulong[] slotMembership = new ulong[ClusterConfig.MAX_HASH_SLOT_VALUE / 64];
        readonly CancellationTokenSource migrationCancellationSource = new();
        readonly CancellationToken migrationCancellationToken;

        HashSet<ulong> _namespaces;
        FrozenDictionary<ulong, ulong> _namespaceMap;

        /// <summary>
        /// Get endpoint of target node
        /// </summary>
        public string GetTargetEndpoint => _targetAddress + ":" + _targetPort;

        /// <summary>
        /// Source nodeId of migration task
        /// </summary>
        public string GetSourceNodeId => _sourceNodeId;

        /// <summary>
        /// Target nodeId of migration task
        /// </summary>
        public string GetTargetNodeId => _targetNodeId;

        /// <summary>
        /// Return slots for migration
        /// </summary>
        public IReadOnlyCollection<int> GetSlots => _sslots;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool ContainsSlot(int slot)
            => (uint)slot < ClusterConfig.MAX_HASH_SLOT_VALUE &&
                (slotMembership[slot >> 6] & (1UL << (slot & 63))) != 0;

        /// <summary>
        /// Get network buffer specs
        /// </summary>
        public NetworkBufferSettings NetworkBufferSettings => clusterProvider.migrationManager.GetNetworkBufferSettings;

        /// <summary>
        /// Get network pool
        /// </summary>
        public LimitedFixedBufferPool GetNetworkPool => clusterProvider.migrationManager.GetNetworkPool;

        /// <summary>
        /// Check for overlapping slots between migrate sessions
        /// </summary>
        /// <param name="session"></param>
        /// <returns></returns>
        public bool Overlap(MigrateSession session)
            => session._sslots.Overlaps(_sslots);

        /// <summary>
        /// Transfer option used for this migrateSession
        /// </summary>
        readonly TransferOption transferOption;

        /// <summary>
        /// Migrate operations of a MIGRATE ... SLOTS session, one per <c>ParallelMigrateTaskCount</c>, each scanning its own log range
        /// and publishing through its own batch protection. Operation 0 also migrates RangeIndex and vector set keys.
        /// </summary>
        readonly MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[] slotsParallelMigrateOperations;

        /// <summary>
        /// The single migrate operation of a MIGRATE ... KEYS session, publishing through its own batch protection.
        /// </summary>
        readonly MigrateOperation<CollectionBasedBatchProtection<KeysMigrationFilter>>[] keysMigrateOperations;

        /// <summary>
        /// Protection of the vector set keys of a MIGRATE ... SLOTS session. Each is found while its batch transmits, but is
        /// transmitted and deleted only after the last batch, once its element data has moved. Published
        /// <see cref="BatchState.Transmitting"/> for the whole session, so a key added here stays protected from writes after
        /// its batch commits, until it is deleted.
        /// </summary>
        CollectionBasedBatchProtection<KeysMigrationFilter> deferredKeysProtection;

        /// <summary>
        /// Serializes additions to <see cref="deferredKeysProtection"/> from parallel migrate operations.
        /// </summary>
        readonly Lock deferredKeysLock = new();

        /// <summary>
        /// MigrateSession Constructor
        /// </summary>
        /// <param name="clusterSession"></param>
        /// <param name="clusterProvider"></param>
        /// <param name="_targetAddress"></param>
        /// <param name="_targetPort"></param>
        /// <param name="_targetNodeId"></param>
        /// <param name="_username"></param>
        /// <param name="_passwd"></param>
        /// <param name="_sourceNodeId"></param>
        /// <param name="_copyOption"></param>
        /// <param name="_replaceOption"></param>
        /// <param name="_timeout"></param>
        /// <param name="_slots"></param>
        /// <param name="keys">Keys of MIGRATE ... KEYS, or null.</param>
        /// <param name="transferOption"></param>
        internal MigrateSession(
            ClusterSession clusterSession,
            ClusterProvider clusterProvider,
            string _targetAddress,
            int _targetPort,
            string _targetNodeId,
            string _username,
            string _passwd,
            string _sourceNodeId,
            bool _copyOption,
            bool _replaceOption,
            int _timeout,
            HashSet<int> _slots,
            List<(PinnedSpanByte, bool)> keys,
            TransferOption transferOption)
        {
            this.logger = clusterProvider.loggerFactory.CreateLogger($"MigrateSession - {GetHashCode()}"); ;
            this.clusterSession = clusterSession;
            this.clusterProvider = clusterProvider;
            this._targetAddress = _targetAddress;
            this._targetPort = _targetPort;
            this._targetNodeId = _targetNodeId;
            this._username = _username;
            this._passwd = _passwd;
            this._sourceNodeId = _sourceNodeId;
            this._copyOption = _copyOption;
            this._replaceOption = _replaceOption;
            this._timeout = TimeSpan.FromMilliseconds(_timeout);
            this._sslots = [.. _slots];
            foreach (var slot in _sslots)
            {
                ArgumentOutOfRangeException.ThrowIfNegative(slot);
                ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, ClusterConfig.MAX_HASH_SLOT_VALUE);
                slotMembership[slot >> 6] |= 1UL << (slot & 63);
            }
            this._slotRanges = GetRanges();
            this.transferOption = transferOption;
            migrationCancellationToken = migrationCancellationSource.Token;
            clusterProvider.serverOptions.ValidateMigrationOptions();

            Status = MigrateState.PENDING;

            if (transferOption == TransferOption.SLOTS)
            {
                var keySendBatchSize = clusterProvider.serverOptions.MigrateKeySendBatchSize;
                slotsParallelMigrateOperations = new MigrateOperation<CollectionBasedBatchProtection<BucketedBloomFilter>>[clusterProvider.serverOptions.ParallelMigrateTaskCount];
                for (var i = 0; i < slotsParallelMigrateOperations.Length; i++)
                    slotsParallelMigrateOperations[i] = new(this, new(new BucketedBloomFilter(keySendBatchSize)), maxBatchSize: keySendBatchSize + 1);
                deferredKeysProtection = new(new KeysMigrationFilter());
                deferredKeysProtection.PublishStateTransition(BatchState.Transmitting);
            }
            else
            {
                keysMigrateOperations = [new(this, new(new KeysMigrationFilter()), keys: keys)];
            }
        }

        public GarnetClientSession GetGarnetClient()
            => new(
                new IPEndPoint(IPAddress.Parse(_targetAddress), _targetPort),
                networkBufferSettings: NetworkBufferSettings,
                networkPool: GetNetworkPool,
                clusterProvider?.serverOptions.TlsOptions?.TlsClientOptions,
                authUsername: _username,
                authPassword: _passwd,
                logger: logger);

        private void SetMigrateHeader(GarnetClientSession client, bool isVectorSets = false)
            => client.SetClusterMigrateHeader(_sourceNodeId, _replaceOption, isVectorSets);

        public LocalServerSession GetLocalSession()
            => new(clusterProvider.storeWrapper);

        /// <summary>
        /// Ends the migration: cancels it and closes its connections, so a task waiting on a send or a reply fails
        /// fast. Each worker defers resource disposal until its owner and child scans have finished.
        /// </summary>
        public void Dispose()
        {
            if (!_disposed.TryWriteLock()) return;
            try
            {
                migrationCancellationSource.Cancel();
            }
            finally
            {
                try
                {
                    if (transferOption == TransferOption.SLOTS)
                    {
                        for (var i = 0; i < slotsParallelMigrateOperations.Length; i++)
                            slotsParallelMigrateOperations[i].Dispose();
                    }
                    else
                        keysMigrateOperations[0].Dispose();
                }
                finally
                {
                    migrationCancellationSource.Dispose();
                }
            }
        }

        private async ValueTask<bool> CheckConnectionAsync(GarnetClientSession client)
        {
            if (!client.IsConnected)
            {
                await client.ReconnectAsync((int)_timeout.TotalMilliseconds).ConfigureAwait(false);
                if (_passwd != null)
                {
                    try
                    {
                        var authResp = await client.Authenticate(_username, _passwd).WaitAsync(_timeout, migrationCancellationSource.Token).ConfigureAwait(false);

                        if (!authResp.Equals("OK", StringComparison.Ordinal))
                        {
                            logger?.LogError("Migrate CheckConnection Authentication Error: {resp}", authResp);
                            Status = MigrateState.FAIL;
                            return false;
                        }

                        return true;
                    }
                    catch (Exception ex)
                    {
                        logger?.LogError(ex, "An error occurred");
                        return false;
                    }
                }
            }

            return true;
        }

        /// <summary>
        /// Get slot ranges from slot list
        /// </summary>
        /// <returns></returns>
        private List<(int, int)> GetRanges()
        {
            if (_sslots.Count == 1) return new() { (_sslots.First(), _sslots.First()) };

            var slotRanges = new List<(int, int)>();
            var slots = _sslots.ToList();
            slots.Sort();
            int slotStart;
            int slotEnd;

            for (slotStart = 0; slotStart < slots.Count; slotStart++)
            {
                slotEnd = slotStart + 1;
                while (slotEnd < slots.Count && slots[slotEnd - 1] + 1 == slots[slotEnd])
                    slotEnd++;

                slotEnd--;
                slotRanges.Add((slots[slotStart], slots[slotEnd]));
                slotStart = slotEnd;
            }
            return slotRanges;
        }

        /// <summary>
        /// Reset local slot state
        /// </summary>
        public void ResetLocalSlot() => clusterProvider.clusterManager.TryResetSlotState(_sslots);

        /// <summary>
        /// Prepare remote node for importing
        /// </summary>
        /// <returns></returns>
        public bool TryPrepareLocalForMigration()
        {
            if (!clusterProvider.clusterManager.TryPrepareSlotsForMigration(_sslots, _targetNodeId, out var resp))
            {
                Status = MigrateState.FAIL;
                logger?.LogError("{errorMsg}", Encoding.ASCII.GetString(resp));
                return false;
            }
            return true;
        }

        /// <summary>
        /// Clean migration state
        /// </summary>
        /// <returns></returns>
        public bool RelinquishOwnership()
        {
            if (!clusterProvider.clusterManager.TryPrepareSlotsForOwnershipChange(_sslots, _targetNodeId, out var _))
                return false;
            return true;
        }
    }
}