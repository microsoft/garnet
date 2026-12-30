// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace Tsavorite.core
{
    public partial class TsavoriteKV<TStoreFunctions, TAllocator> : TsavoriteBase
        where TStoreFunctions : IStoreFunctions
        where TAllocator : IAllocator<TStoreFunctions>
    {
        internal Dictionary<object, SessionInfo> _activeSessions = [];

        /// <summary>
        /// Start a new client session with Tsavorite.
        /// </summary>
        /// <param name="functions">Callback functions</param>
        /// <param name="enableConsistentRead">Enable consistent read context</param>
        /// <param name="readCopyOptions"><see cref="ReadCopyOptions"/> for this session; override those specified at TsavoriteKV level, and may be overridden on individual Read operations</param>
        /// <param name="initialIORecordSize">Initial IO record size for disk reads in this session;
        ///     <see cref="KVSettings.UseDefaultInitialIORecordSize"/> means inherit from the store-level setting, and may be overridden on individual Read operations via <see cref="ReadOptions.InitialIORecordSize"/>.</param>
        /// <param name="sessionIdOverride">Specifies the id for this session - used to tie related sessions together, should come from earlier allocated session.</param>
        /// <returns>Session instance</returns>
        public ClientSession<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator> NewSession<TKey, TInput, TOutput, TContext, TFunctions>(
            TFunctions functions,
            bool enableConsistentRead = false,
            ReadCopyOptions readCopyOptions = default,
            int initialIORecordSize = KVSettings.UseDefaultInitialIORecordSize,
            int? sessionIdOverride = null)
            where TKey : IKey, allows ref struct
            where TFunctions : ISessionFunctions<TInput, TOutput, TContext>
        {
            if (functions == null)
                throw new ArgumentNullException(nameof(functions));

            var sessionID = sessionIdOverride ?? NextSessionID();
            var ctx = new TsavoriteExecutionContext<TInput, TOutput, TContext>(sessionID);
            ctx.MergeReadCopyOptions(ReadCopyOptions, readCopyOptions);
            ctx.InitialIORecordSize = initialIORecordSize;

            var session = new ClientSession<TKey, TInput, TOutput, TContext, TFunctions, TStoreFunctions, TAllocator>(this, ctx, functions, enableConsistentRead);
            lock (_activeSessions)
            {
                _ = _activeSessions.TryAdd(session, new SessionInfo { session = session, isActive = true });
            }
            return session;
        }

        /// <summary>
        /// Keep the given IDs from being assigned to new sessions, in addition to any reserved earlier. For IDs that a log
        /// still refers to, such as those of transactions that were never committed or aborted.
        /// </summary>
        /// <param name="sessionIds">Session IDs to reserve</param>
        public void ReserveSessionIds(IEnumerable<int> sessionIds)
        {
            lock (reservedSessionIdsLock)
                reservedSessionIds = reservedSessionIds.Concat(sessionIds).ToFrozenSet();
        }

        /// <summary>Whether the session ID is reserved, so that it is never assigned to a new session.</summary>
        /// <param name="sessionId">Session ID</param>
        public bool IsSessionIdReserved(int sessionId) => reservedSessionIds.Contains(sessionId);

        /// <summary>Make all reserved session IDs assignable again. For tests.</summary>
        internal void ClearReservedSessionIds()
        {
            lock (reservedSessionIdsLock)
                reservedSessionIds = [];
        }

        int NextSessionID()
        {
            int sessionID;
            do
            {
                sessionID = Interlocked.Increment(ref maxSessionID);
            }
            while (reservedSessionIds.Contains(sessionID));
            return sessionID;
        }

        /// <summary>
        /// Dispose session with Tsavorite
        /// </summary>
        /// <param name="sessionRef"></param>
        /// <returns></returns>
        internal void DisposeClientSession(object sessionRef)
        {
            lock (_activeSessions)
            {
                if (_activeSessions.TryGetValue(sessionRef, out var sessionInfo))
                {
                    var session = sessionInfo.session;
                    session.MergeRevivificationStatsTo(ref RevivificationManager.stats, reset: true);

                    _ = _activeSessions.Remove(sessionRef);
                }
            }
        }

        /// <summary>
        /// Dumps the revivification stats to a string.
        /// </summary>
        public string DumpRevivificationStats()
        {
            // Merge the session-level stats into the global stats, clear the session-level stats, and keep the cumulative stats.
            lock (_activeSessions)
            {
                foreach (var sessionInfo in _activeSessions.Values)
                    sessionInfo.session.MergeRevivificationStatsTo(ref RevivificationManager.stats, reset: true);
            }

            return RevivificationManager.stats.Dump();
        }

        /// <summary>
        /// Resets the revivification stats.
        /// </summary>
        public void ResetRevivificationStats()
        {
            lock (_activeSessions)
            {
                foreach (var sessionInfo in _activeSessions.Values)
                    sessionInfo.session.ResetRevivificationStats();
            }

            RevivificationManager.stats.Reset();
        }
    }
}