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

            CheckTransactionLocks(cmd, out var usesLockedKeys, out var usesOtherKeys);

            if (!usesLockedKeys)
            {
                _ = ProcessBasicCommands(cmd, ref basicApi);
                return;
            }

            if (usesOtherKeys)
            {
                _ = AbortWithErrorMessage(CmdStrings.RESP_ERR_SCRIPT_MIXED_KEYS_IN_TXN);
                return;
            }

            // These need a lock on the Vector Set metadata, which the transaction only takes for a VADD outside of the script
            if (cmd is RespCommand.VADD or RespCommand.XVCREATE)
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
        /// <returns>False if this node does not serve the key</returns>
        internal bool TrySetInTransaction(PinnedSpanByte key, PinnedSpanByte value)
        {
            if (clusterSession != null && !CanServeSlotForScriptKey(RespCommand.SET, key))
                return false;

            if (activeDbId == TransactionOwner.activeDbId && TransactionOwner.txnManager.HoldsLock(key))
                _ = TransactionOwner.transactionalGarnetApi.SET(key, value);
            else
                _ = basicGarnetApi.SET(key, value);
            return true;
        }

        /// <summary>
        /// Check whether the keys of the current command are covered by the locks of the transaction of <see cref="TransactionOwner"/>.
        /// </summary>
        private void CheckTransactionLocks(RespCommand cmd, out bool usesLockedKeys, out bool usesOtherKeys)
        {
            usesLockedKeys = usesOtherKeys = false;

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
            if (cmd is RespCommand.CustomRawStringCmd or RespCommand.CustomObjCmd)
            {
                keySpecs = CustomCommandSingleKeySpec;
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

                for (var i = searchArgs.firstIdx; i <= searchArgs.lastIdx; i += searchArgs.step)
                {
                    if (TransactionOwner.txnManager.HoldsLock(parseState.GetArgSliceByRef(i)))
                        usesLockedKeys = true;
                    else
                        usesOtherKeys = true;
                }
            }
        }

        private GarnetDatabaseSession ActiveDatabaseSession => consistentReadActive ? consistentReadDBSession : databaseSessions.Map[activeDbId];
    }
}