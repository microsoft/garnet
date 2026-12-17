// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Diagnostics;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Server session for RESP protocol - running the commands of a script that is part of a transaction
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// Set while this session runs a script that another session queued with MULTI, to that other session.
        /// 
        /// Scripts run on a session of their own, while the session that runs EXEC holds the locks of the transaction.
        /// </summary>
        internal RespServerSession TransactionOwner { get; set; }

        /// <summary>
        /// Whether this session is running a transaction
        /// </summary>
        internal bool IsTransactionRunning => txnManager.state == TxnState.Running;

        /// <summary>
        /// Process a command of a script that runs inside the transaction of <see cref="TransactionOwner"/>.
        /// 
        /// Taking a lock the transaction already holds would wait forever. So commands on keys the transaction locked use the
        /// storage session of the transaction, which also logs their writes as part of it. Commands on other keys run as
        /// they do outside of a transaction.
        /// </summary>
        private void ProcessScriptCommandInTransaction<TBasicApi>(RespCommand cmd, ref TBasicApi basicApi)
            where TBasicApi : IGarnetApi
        {
            // KEYS skips locking in a transaction, which is only safe if everything is locked
            if (cmd == RespCommand.KEYS && activeDbId == TransactionOwner.activeDbId && TransactionOwner.txnManager.HoldsAnyLock
                && !TransactionOwner.txnManager.HoldsAllLocks)
            {
                _ = AbortWithErrorMessage(CmdStrings.RESP_ERR_SCRIPT_KEYS_IN_TXN);
                return;
            }

            CheckTransactionLocks(cmd, out var usesLockedKeys, out var usesOtherKeys, out var slotsVerified);

            // EXEC verified the slots of the keys it was given. Don't verify them again while holding their locks, because
            // that can wait for a migration, or for the locks. Writes on a replica are redirected before that.
            if (clusterSession != null && !(usesLockedKeys && slotsVerified) && (!usesLockedKeys || storeWrapper.clusterProvider.IsReplica()))
            {
                if (!CanServeSlot(cmd))
                    return;
                slotsVerified = true;
            }

            if (!usesLockedKeys)
            {
                _ = ProcessBasicCommands(cmd, ref basicApi);
                return;
            }

            if (usesOtherKeys || !slotsVerified)
            {
                _ = AbortWithErrorMessage(CmdStrings.RESP_ERR_SCRIPT_MIXED_KEYS_IN_TXN);
                return;
            }

            // These need locks that the transaction only takes for a VADD outside of the script, or lock the key themselves
            if (cmd is RespCommand.VADD or RespCommand.XVCREATE or RespCommand.XVIMPORT)
            {
                _ = AbortWithErrorMessage(CmdStrings.RESP_ERR_SCRIPT_VADD_IN_TXN);
                return;
            }

            var owner = TransactionOwner;
            var ownDatabaseSession = ActiveDatabaseSession;

            // This also makes the storage session format replies for this session
            SwitchActiveDatabaseSession(owner.ActiveDatabaseSession);
            try
            {
                Debug.Assert(IsTransactionRunning);
                if (owner.consistentReadActive)
                    _ = ProcessBasicCommands(cmd, ref txnConsistentReadApi);
                else
                    _ = ProcessBasicCommands(cmd, ref transactionalGarnetApi);
            }
            finally
            {
                SwitchActiveDatabaseSession(ownDatabaseSession);
                owner.storageSession.UpdateRespProtocolVersion(owner.respProtocolVersion);
            }
        }

        /// <summary>
        /// SET without options for a script that runs inside the transaction of <see cref="TransactionOwner"/>.
        /// </summary>
        /// <returns>False if this node does not serve the key, so the command must run through the RESP path</returns>
        internal bool TrySetInTransaction(PinnedSpanByte key, PinnedSpanByte value)
        {
            if (activeDbId == TransactionOwner.activeDbId && TransactionOwner.txnManager.HoldsLock(key))
            {
                if (!TransactionOwner.txnManager.IsSlotVerified(key, readOnly: false))
                    return false;

                _ = TransactionOwner.transactionalGarnetApi.SET(key, value);
                return true;
            }

            if (clusterSession != null && !CanServeSlotForScriptKey(RespCommand.SET, key))
                return false;

            _ = basicGarnetApi.SET(key, value);
            return true;
        }

        /// <summary>
        /// Check whether the keys of the current command are covered by the locks of the transaction of <see cref="TransactionOwner"/>,
        /// and whether EXEC verified the slots of the covered keys.
        /// </summary>
        private void CheckTransactionLocks(RespCommand cmd, out bool usesLockedKeys, out bool usesOtherKeys, out bool slotsVerified)
        {
            usesLockedKeys = usesOtherKeys = false;
            slotsVerified = true;

            // The transaction has no locks in a database the script selected
            if (activeDbId != TransactionOwner.activeDbId)
                return;

            // These go over all keys, and would wait for the locks of the transaction unless they run in it
            if (cmd is RespCommand.DBSIZE or RespCommand.INFO or RespCommand.KEYS or RespCommand.SCAN)
            {
                usesLockedKeys = TransactionOwner.txnManager.HoldsAnyLock;
                return;
            }

            SimpleRespKeySpec[] keySpecs;
            var isSubCommand = false;
            var readOnly = cmd.IsReadOnly();
            if (cmd is RespCommand.CustomRawStringCmd or RespCommand.CustomObjCmd)
            {
                keySpecs = CustomCommandSingleKeySpec;
                readOnly = (cmd == RespCommand.CustomRawStringCmd ? currentCustomRawStringCommand.type : currentCustomObjectCommand.type) == CommandType.Read;
            }
            else
            {
                cmd = cmd.NormalizeForACLs();
                if (!RespCommandsInfo.TryGetSimpleRespCommandInfo(cmd, out var cmdInfo, logger: logger) || cmdInfo.KeySpecs == null)
                    return;

                keySpecs = cmdInfo.KeySpecs;

                // BITOP's operation argument is consumed by the parser, like a subcommand
                isSubCommand = cmdInfo.IsSubCommand || cmd == RespCommand.BITOP;
            }

            foreach (var keySpec in keySpecs)
            {
                if (!parseState.TryGetKeySearchArgsFromSimpleKeySpec(keySpec, isSubCommand, out var searchArgs))
                    continue;

                // An optional key that is absent, such as the one of STORE
                if (searchArgs.firstIdx < 0)
                    continue;

                for (var i = searchArgs.firstIdx; i <= searchArgs.lastIdx; i += searchArgs.step)
                {
                    var key = parseState.GetArgSliceByRef(i);
                    if (TransactionOwner.txnManager.HoldsLock(key))
                    {
                        usesLockedKeys = true;
                        slotsVerified &= TransactionOwner.txnManager.IsSlotVerified(key, readOnly);
                    }
                    else
                        usesOtherKeys = true;
                }
            }
        }

        private GarnetDatabaseSession ActiveDatabaseSession => consistentReadActive ? consistentReadDBSession : databaseSessions.Map[activeDbId];
    }
}