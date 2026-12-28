// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Garnet.common;
using Garnet.networking;
using Garnet.server;
using Garnet.server.ACL;
using Garnet.server.Auth;
using Microsoft.Extensions.Logging;

namespace Garnet.cluster
{
    internal sealed partial class ClusterSession : IClusterSession
    {
        readonly ClusterProvider clusterProvider;
        readonly TransactionManager txnManager;
        readonly GarnetSessionMetrics sessionMetrics;
        BasicGarnetApi basicGarnetApi;
        readonly INetworkSender networkSender;
        readonly ILogger logger;
        ClusterSlotVerificationInput csvi;

        // Authenticator used to validate permissions for cluster commands
        readonly IGarnetAuthenticator authenticator;

        // User currently authenticated in this session
        UserHandle userHandle;

        SessionParseState parseState;
        unsafe byte* dcurr, dend;
        long localCurrentEpoch = 0;

        // Session whose epoch is released while waiting for a key; null when this session's own epoch is
        ClusterSession epochOwner;

        // Cancels a wait for a key protected by an in-flight migration batch, after the configured timeout or at server shutdown.
        // Created on the session's first wait and reused across requests; replaced only once it has been canceled.
        CancellationTokenSource migrationKeyWaitCancellation;

        public long LocalCurrentEpoch => Volatile.Read(ref localCurrentEpoch);

        bool readOnlySession;
        bool internalWriteSession;
        bool waitForAofBlocking = true;

        public bool ReadOnlySession => readOnlySession;
        public bool IsInternalWriteSession => internalWriteSession;

        /// <inheritdoc/>
        public bool IsWritePaused => clusterProvider.failoverManager.IsWritePaused;

        /// <inheritdoc/>
        public void WaitForWritesToResume()
        {
            // Internal replay must keep applying replication data so the replica can catch up and complete failover.
            if (internalWriteSession || !IsWritePaused ||
                clusterProvider.clusterManager.CurrentConfig.LocalNodeRole != NodeRole.PRIMARY)
                return;

            // Failover drains session epochs before releasing the pause.
            ReleaseEpochForWait();
            try
            {
                // Keep short pauses allocation-free; task blocking lets the pool compensate for longer waits.
                var spinner = ConfiguredSpinWait.CpuLocal();
                while (IsWritePaused)
                {
                    if (!spinner.TryWait())
                        AsyncUtils.BlockingWait(clusterProvider.failoverManager.WaitForWritesToResumeAsync());
                }
            }
            finally
            {
                AcquireEpochAfterWait();
            }
        }

        public void SetReadOnlySession() => readOnlySession = true;
        public void SetReadWriteSession() => readOnlySession = false;
        public void SetInternalWriteSession() => internalWriteSession = true;

        /// <inheritdoc/>
        public bool IsReplicating { get; private set; }

        /// <inheritdoc/>
        public IGarnetServer Server { get; set; }

        /// <inheritdoc/>
        public string ClientName
        {
            get => clientName;
            set
            {
                clientName = value;
                clientAttachId = ReplicaAttachConnectionName.TryParse(value, out var attachId) ? attachId : null;
            }
        }

        string clientName;
        Guid? clientAttachId;

        private StringBasicContext stringBasicContext;
        private VectorBasicContext vectorBasicContext;

        /// <summary>
        /// Streaming state for receiving inbound RangeIndex migration data.
        /// Unlike regular keys or VectorSet keys (which are each sent as a single record),
        /// a RangeIndex BfTree snapshot can be large and is transmitted as a sequence of
        /// chunked <c>SerializedRangeIndexStream</c> records
        /// spread across multiple <c>CLUSTER MIGRATE</c> commands on this connection.
        /// The sender serializes all chunks for one key sequentially before moving to the next,
        /// so per-connection state is sufficient to reassemble them.
        /// </summary>
        private readonly RangeIndexMigrationReceiveState rangeIndexMigrationState;

        public ClusterSession(ClusterProvider clusterProvider, TransactionManager txnManager, IGarnetAuthenticator authenticator, UserHandle userHandle, GarnetSessionMetrics sessionMetrics, BasicGarnetApi basicGarnetApi, StringBasicContext stringBasicContext, VectorBasicContext vectorBasicContext, INetworkSender networkSender, ILogger logger = null)
        {
            this.clusterProvider = clusterProvider;
            this.authenticator = authenticator;
            this.userHandle = userHandle;
            this.txnManager = txnManager;
            this.sessionMetrics = sessionMetrics;
            this.basicGarnetApi = basicGarnetApi;
            this.stringBasicContext = stringBasicContext;
            this.vectorBasicContext = vectorBasicContext;
            this.networkSender = networkSender;
            this.logger = logger;

            if (clusterProvider.serverOptions.EnableRangeIndexPreview)
                rangeIndexMigrationState = new RangeIndexMigrationReceiveState(clusterProvider.storeWrapper.DefaultDatabase.RangeIndexManager, clusterProvider.storeWrapper.appendOnlyFile, logger);
        }

        public unsafe void ProcessClusterCommands(RespCommand command, VectorManager vectorManager, ref SessionParseState parseState, ref byte* dcurr, ref byte* dend, bool waitForAofBlocking)
        {
            this.waitForAofBlocking = waitForAofBlocking || !command.IsAofIndependent();
            this.dcurr = dcurr;
            this.dend = dend;
            this.parseState = parseState;
            var invalidParameters = false;

            try
            {
                if (command.IsClusterSubCommand())
                {
                    if (RespCommandsInfo.TryGetSimpleRespCommandInfo(command, out var cmdInfo) && cmdInfo.KeySpecs?.Length > 0)
                    {
                        csvi.keySpecs = cmdInfo.KeySpecs;
                        csvi.isSubCommand = cmdInfo.IsSubCommand;
                        csvi.readOnly = command.IsReadOnly();
                        if (NetworkMultiKeySlotVerifyNoResponse(ref parseState, ref csvi, ref this.dcurr, ref this.dend))
                            return;
                    }

                    ProcessClusterCommands(command, vectorManager, out invalidParameters);
                }
                else
                {
                    _ = command switch
                    {
                        RespCommand.MIGRATE => NetworkTryMIGRATE(out invalidParameters),
                        RespCommand.FAILOVER => TryFAILOVER(),
                        RespCommand.SECONDARYOF or RespCommand.REPLICAOF => NetworkTryREPLICAOF(out invalidParameters),
                        _ => false
                    };
                }

                if (invalidParameters)
                {
                    var cmdName = RespCommandsInfo.GetRespCommandName(command);
                    var errorMessage = string.Format(CmdStrings.GenericErrWrongNumArgs, cmdName.ToLowerInvariant());
                    while (!RespWriteUtils.TryWriteError(errorMessage, ref this.dcurr, this.dend))
                        SendAndReset();
                }
            }
            finally
            {
                dcurr = this.dcurr;
                dend = this.dend;
                this.waitForAofBlocking = true;

                // this.parseState is a copy of the caller's struct, so it holds its own reference to the
                // session's pinned root buffer. Left populated it survives the owning session's shrink and
                // keeps whatever the widest cluster command ever saw alive for the life of the connection.
                this.parseState = default;
            }
        }

        unsafe void SendAndReset()
        {
            byte* d = networkSender.GetResponseObjectHead();
            if ((int)(dcurr - d) > 0)
            {
                Send(d);
                networkSender.GetResponseObject();
                dcurr = networkSender.GetResponseObjectHead();
                dend = networkSender.GetResponseObjectTail();
            }
            else
            {
                // The buffer is already empty, so retrying the write cannot make progress and the
                // caller's retry loop would spin forever. The message does not fit the response buffer.
                GarnetException.Throw("Failed to write to response buffer", LogLevel.Critical);
            }
        }

        unsafe void SendAndReset(ref byte* dcurr, ref byte* dend)
        {
            byte* d = networkSender.GetResponseObjectHead();
            if ((int)(dcurr - d) > 0)
            {
                // Send up to this caller's position. The dcurr field belongs to ProcessClusterCommands and is stale here.
                Send(d, dcurr);
                networkSender.GetResponseObject();
                dcurr = networkSender.GetResponseObjectHead();
                dend = networkSender.GetResponseObjectTail();
            }
            else
            {
                // See SendAndReset() above: an empty buffer means the retry loop cannot progress.
                GarnetException.Throw("Failed to write to response buffer", LogLevel.Critical);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        unsafe void Send(byte* d) => Send(d, dcurr);

        /// <summary>
        /// Sends the response bytes from <paramref name="d"/> up to <paramref name="end"/>.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        unsafe void Send(byte* d, byte* end)
        {
            // #if DEBUG
            // logger?.LogTrace("SEND: [{send}]", Encoding.UTF8.GetString(new Span<byte>(d, (int)(end - d))).Replace("\n", "|").Replace("\r", ""));
            // #endif

            if ((int)(end - d) > 0)
            {
                // Debug.WriteLine("SEND: [" + Encoding.UTF8.GetString(new Span<byte>(d, (int)(end - d))).Replace("\n", "|").Replace("\r", "!") + "]");
                if (waitForAofBlocking && clusterProvider.storeWrapper.appendOnlyFile != null && clusterProvider.storeWrapper.serverOptions.WaitForCommit)
                {
                    var task = clusterProvider.storeWrapper.appendOnlyFile.Log.WaitForCommitAsync();
                    if (!task.IsCompletedSuccessfully) AsyncUtils.BlockingWait(task);
                }
                int sendBytes = (int)(end - d);
                networkSender.SendResponse((int)(d - networkSender.GetResponseObjectHead()), sendBytes);
                sessionMetrics?.incr_total_net_output_bytes((ulong)sendBytes);
            }
        }

        /// <summary>
        /// Updates the user currently authenticated in the session.
        /// </summary>
        /// <param name="userHandle"><see cref="UserHandle"/> to set as authenticated user.</param>
        public void SetUserHandle(UserHandle userHandle)
        {
            this.userHandle = userHandle;
        }
        /// <summary>
        /// Announces this session as active at a stable current Garnet epoch.
        /// </summary>
        public void AcquireCurrentEpoch()
        {
            while (true)
            {
                var epoch = clusterProvider.garnetEpoch.GetCurrentEpoch();
                Interlocked.Exchange(ref localCurrentEpoch, epoch);
                if (epoch == clusterProvider.garnetEpoch.GetCurrentEpoch())
                    return;
            }
        }

        /// <summary>
        /// Announces this session as idle after all epoch-protected work is complete.
        /// </summary>
        public void ReleaseCurrentEpoch() => Volatile.Write(ref localCurrentEpoch, 0);

        /// <inheritdoc/>
        public void SetEpochOwner(IClusterSession owner) => epochOwner = (ClusterSession)owner;

        /// <summary>
        /// Releases the epoch that this session's progress is gated on, before a wait that depends on other sessions
        /// moving past a configuration change.
        /// </summary>
        internal void ReleaseEpochForWait() => (epochOwner ?? this).ReleaseCurrentEpoch();

        /// <summary>
        /// Re-acquires the epoch released by <see cref="ReleaseEpochForWait"/>.
        /// </summary>
        internal void AcquireEpochAfterWait() => (epochOwner ?? this).AcquireCurrentEpoch();

        /// <summary>
        /// The epoch announced by the session that <see cref="ReleaseEpochForWait"/> and <see cref="AcquireEpochAfterWait"/> act on.
        /// </summary>
        internal long EpochForWait => (epochOwner ?? this).LocalCurrentEpoch;

        /// <summary>
        /// Start a wait for a key protected by an in-flight migration batch. The returned token is canceled once
        /// <paramref name="timeout"/> elapses (never, for <see cref="Timeout.InfiniteTimeSpan"/>) or <paramref name="shutdownToken"/>
        /// is canceled. Every call must be paired with <see cref="EndKeyMigrationWait"/>.
        /// </summary>
        /// <param name="timeout">Longest the request may wait.</param>
        /// <param name="shutdownToken">Canceled when the server shuts down.</param>
        internal CancellationToken BeginKeyMigrationWait(TimeSpan timeout, CancellationToken shutdownToken)
        {
            var cancellation = migrationKeyWaitCancellation;
            // A source that was canceled cannot be reset, so replace it; otherwise reuse it without allocating.
            if (cancellation == null || !cancellation.TryReset())
            {
                cancellation?.Dispose();
                migrationKeyWaitCancellation = cancellation = CancellationTokenSource.CreateLinkedTokenSource(shutdownToken);
            }

            if (timeout != Timeout.InfiniteTimeSpan)
                cancellation.CancelAfter(timeout);
            return cancellation.Token;
        }

        /// <summary>
        /// End a wait started by <see cref="BeginKeyMigrationWait"/>, stopping its timeout so that it cannot cancel a later wait.
        /// </summary>
        internal void EndKeyMigrationWait() => _ = migrationKeyWaitCancellation?.TryReset();

        /// <summary>
        /// Release epoch, wait for config transition and re-acquire the epoch
        /// </summary>
        /// <param name="token">Cancellation token for the transition wait.</param>
        public async ValueTask<bool> UnsafeBumpAndWaitForEpochTransitionAsync(CancellationToken token = default)
        {
            ReleaseCurrentEpoch();
            try
            {
                return await clusterProvider.BumpAndWaitForEpochTransitionAsync(token).ConfigureAwait(false);
            }
            finally
            {
                AcquireCurrentEpoch();
            }
        }

        /// <summary>
        /// NOTE: Unsafe! DO NOT USE, other than benchmarking
        /// </summary>
        /// <param name="replicaOf"></param>
        public void UnsafeSetConfig(string replicaOf = null)
        {
            var config = clusterProvider.clusterManager.CurrentConfig;
            config = config.MakeReplicaOf(replicaOf);
            clusterProvider.clusterManager.UnsafeSetConfig(config);

            if (replicaOf != null)
                clusterProvider.replicationManager.ResetReplicaReplayDriverStore();
        }

        public void Dispose()
        {
            migrationKeyWaitCancellation?.Dispose();
            rangeIndexMigrationState?.Dispose();

            // A record whose chunks were still arriving when the connection went away holds pooled buffers that no Reset
            // will reach.
            chunkedRecordReassembler?.Dispose();

            // Drain replay before the network handler releases this session's receive buffer.
            if (IsReplicating)
                clusterProvider.replicationManager.DisposeReplicaReplayDriverStore(replicaReplayDriverStore);
        }
    }
}