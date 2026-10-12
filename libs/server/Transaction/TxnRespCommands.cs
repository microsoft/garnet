// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Server session for RESP protocol - Transaction commands are in this file
    /// </summary>
    internal sealed unsafe partial class RespServerSession : ServerSessionBase
    {
        /// <summary>
        /// MULTI
        /// </summary>
        private bool NetworkMULTI()
        {
            if (txnManager.state != TxnState.None)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_NESTED_MULTI, ref dcurr, dend))
                    SendAndReset();
                txnManager.Abort();
                return true;
            }
            txnManager.txnStartHead = readHead;
            txnManager.state = TxnState.Started;
            txnManager.operationCntTxn = 0;

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        private bool NetworkEXEC()
        {
            // Pass over the EXEC in buffer during execution
            if (txnManager.state == TxnState.Running)
            {
                txnManager.Commit();
                return true;
            }

            // Abort and reset the transaction 
            if (txnManager.state == TxnState.Aborted)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_EXEC_ABORT, ref dcurr, dend))
                    SendAndReset();
                txnManager.Reset(false);
                txnManager.watchContainer.Reset();
                return true;
            }

            // Start running transaction and setting readHead to first operation
            if (txnManager.state == TxnState.Started)
            {
                var origReadHead = endReadHead;
                endReadHead = txnManager.txnStartHead;

                if (clusterSession != null)
                {
                    if (txnManager.ContainsDatabaseFlush)
                    {
                        clusterSession.WaitForWritesToResume();
                        if (storeWrapper.clusterProvider.IsReplica() && !clusterSession.IsInternalWriteSession)
                        {
                            txnManager.Reset(false);
                            txnManager.watchContainer.Reset();
                            endReadHead = origReadHead;
                            return AbortWithErrorMessage(CmdStrings.RESP_ERR_FLUSHALL_READONLY_REPLICA);
                        }
                    }

                    txnManager.GetSlotVerificationInput(SessionAsking, out var clusterSlotVerificationInput);
                    clusterSlotVerificationInput.readOnly &= !txnManager.ContainsDatabaseFlush;

                    if (txnManager.txnKeysParseState.Count > 0 &&
                        clusterSession.NetworkMultiKeySlotVerify(ref txnManager.txnKeysParseState, ref clusterSlotVerificationInput, ref dcurr, ref dend, isTxn: true))
                    {
                        logger?.LogWarning("Failed CheckClusterTxnKeys");
                        txnManager.Reset(false);
                        txnManager.watchContainer.Reset();
                        endReadHead = origReadHead;
                        return true;
                    }
                }

                var startTxn = txnManager.Run();

                if (startTxn)
                {
                    while (!RespWriteUtils.TryWriteArrayLength(txnManager.operationCntTxn, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    endReadHead = origReadHead;
                    WriteNullArray();
                }

                return true;
            }

            // EXEC without MULTI command
            while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_EXEC_WO_MULTI, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        /// <summary>
        /// Skip the commands, first phase of the transactions processing.
        /// </summary>
        private bool NetworkSKIP(RespCommand cmd)
        {
            // Retrieve the meta-data for the command to do basic sanity checking for command arguments
            // Normalize will turn internal "not-real commands" such as SETEXNX, and SETEXXX to the command info parent
            cmd = cmd.NormalizeForACLs();
            if (!RespCommandsInfo.TryGetSimpleRespCommandInfo(cmd, out var commandInfo, logger: logger) || !commandInfo.AllowedInTxn)
            {
                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_UNK_CMD, ref dcurr, dend))
                    SendAndReset();
                txnManager.Abort();
                return true;
            }

            // BITOP's operation argument (AND/OR/XOR/NOT/DIFF) is consumed by the parser, so its
            // arity and key indices need the same -2 offset applied to subcommands (see slot verification).
            var isSubCommand = commandInfo.IsSubCommand || cmd == RespCommand.BITOP;

            // Check if input is valid and abort if necessary
            // NOTE: Negative arity means it's an expected minimum of args. Positive means exact.
            var count = parseState.Count;
            var arity = commandInfo.Arity > 0 ? commandInfo.Arity - 1 : commandInfo.Arity + 1;
            if (isSubCommand)
                arity = arity > 0 ? arity - 1 : arity + 1;
            var invalidNumArgs = arity > 0 ? count != arity : count < -arity;

            // Watch not allowed during TXN
            var isWatch = cmd == RespCommand.WATCH || cmd == RespCommand.WATCHMS || cmd == RespCommand.WATCHOS;

            // todo: Remove once this is supported by enabling transactions across databases
            // SELECT / SWAPDB currently not allowed during TXN
            var isMaybeForbiddenCommand = cmd is RespCommand.SELECT or RespCommand.SWAPDB or RespCommand.HCOLLECT or RespCommand.ZCOLLECT or RespCommand.SCAN;

            if (invalidNumArgs || isWatch || isMaybeForbiddenCommand)
            {
                if (isWatch)
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_GENERIC_WATCH_IN_MULTI, ref dcurr, dend))
                        SendAndReset();
                    return true;
                }

                if (invalidNumArgs)
                {
                    var err = string.Format(CmdStrings.GenericErrWrongNumArgs, RespCommandsInfo.GetRespCommandName(cmd));
                    while (!RespWriteUtils.TryWriteError(err, ref dcurr, dend))
                        SendAndReset();
                    txnManager.Abort();
                    return true;
                }

                var errMsg = ReadOnlySpan<byte>.Empty;
                var abort = false;
                switch (cmd)
                {
                    case RespCommand.SWAPDB:
                        errMsg = CmdStrings.RESP_ERR_SWAPDB_IN_TXN_UNSUPPORTED;
                        abort = true;
                        break;
                    case RespCommand.SELECT:
                        if (parseState.TryGetInt(0, out var index) && index != activeDbId)
                        {
                            errMsg = CmdStrings.RESP_ERR_SELECT_IN_TXN_UNSUPPORTED;
                            abort = true;
                        }
                        break;
                    case RespCommand.HCOLLECT:
                        errMsg = CmdStrings.RESP_ERR_HCOLLECT_IN_TXN_UNSUPPORTED;
                        abort = true;
                        break;
                    case RespCommand.ZCOLLECT:
                        errMsg = CmdStrings.RESP_ERR_ZCOLLECT_IN_TXN_UNSUPPORTED;
                        abort = true;
                        break;
                    case RespCommand.SCAN:
                        if (HasTypeParameter(ref parseState))
                        {
                            errMsg = CmdStrings.RESP_ERR_SCAN_TYPE_IN_TXN_UNSUPPORTED;
                            abort = true;
                        }
                        break;
                }

                if (abort)
                {
                    while (!RespWriteUtils.TryWriteError(errMsg, ref dcurr, dend))
                        SendAndReset();
                    txnManager.Abort();
                    return true;
                }
            }

            if (cmd == RespCommand.DEBUG && !CanRunDebug())
            {
                while (!RespWriteUtils.TryWriteError(System.Text.Encoding.ASCII.GetBytes(string.Format(
                           CmdStrings.GenericErrCommandDisallowedWithOption, RespCommand.DEBUG, "enable-debug-command")), ref dcurr, dend))
                    SendAndReset();

                txnManager.Abort();
                return true;
            }

            // Commands which might need to update ContextMetadata on the current thread
            if (cmd is RespCommand.VADD or RespCommand.XVCREATE)
            {
                txnManager.LockVectorSetContextMetadata();

                // Still need to lock the outer index key
                txnManager.LockKeys(commandInfo, isSubCommand);
            }
            else if (cmd == RespCommand.KEYS)
            {
                // KEYS is a terrible command that requires both consistency and traversing the whole keyspace
                //
                // So if we're in a transaction, lock _everything_
                txnManager.LockEntireKeyspace();
            }
            else
            {
                txnManager.LockKeys(commandInfo, isSubCommand);
            }
            else if (cmd == RespCommand.KEYS)
            {
                // KEYS is a terrible command that requires both consistency and traversing the whole keyspace
                //
                // So if we're in a transaction, lock _everything_
                txnManager.LockEntireKeyspace();
            }
            else
            {
                txnManager.LockKeys(commandInfo, isSubCommand);
            }

            txnManager.LockKeys(commandInfo, isSubCommand);
            txnManager.commandFlags |= cmd switch
            {
                RespCommand.FLUSHDB => TransactionCommandFlags.FlushDb,
                RespCommand.FLUSHALL => TransactionCommandFlags.FlushAll,
                _ => TransactionCommandFlags.None,
            };

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_QUEUED, ref dcurr, dend))
                SendAndReset();

            txnManager.operationCntTxn++;
            return true;

            // Rare case where we need to check this, so don't inline to keep code size down
            [MethodImpl(MethodImplOptions.NoInlining)]
            static bool HasTypeParameter(ref SessionParseState parseState)
            {
                // SCAN starts [cursor] and then is followed by flag pairs
                if (parseState.Count <= 1)
                {
                    return false;
                }

                for (var ix = 1; ix < parseState.Count; ix++)
                {
                    ref var flag = ref parseState.GetArgSliceByRef(ix);

                    if (ix + 1 >= parseState.Count)
                    {
                        return false;
                    }

                    if (flag.ReadOnlySpan.EqualsLowerCaseSpanIgnoringCase("TYPE"u8, allowNonAlphabeticChars: false))
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        /// <summary>
        /// DISCARD
        /// </summary>
        private bool NetworkDISCARD()
        {
            if (txnManager.state == TxnState.None)
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_DISCARD_WO_MULTI);
            }
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            txnManager.Reset(false);
            txnManager.watchContainer.Reset();
            return true;
        }

        /// <summary>
        /// Common implementation of various WATCH commands and subcommands.
        /// </summary>
        /// <param name="type">Store type that's bein gwatch</param>
        /// <returns>true if parsing succeeded correctly, false if not all tokens could be consumed and further processing is necessary.</returns>
        private bool CommonWATCH(StoreType type)
        {
            var count = parseState.Count;
            // Have to provide at least one key
            if (count == 0)
            {
                return AbortWithErrorMessage(CmdStrings.GenericErrWrongNumArgs);
            }

            List<PinnedSpanByte> keys = [];

            for (var c = 0; c < count; c++)
            {
                var nextKey = parseState.GetArgSliceByRef(c);
                keys.Add(nextKey);
            }

            txnManager.AddTransactionStoreType(type);

            foreach (var toWatch in keys)
            {
                txnManager.Watch(toWatch);
            }

            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();

            return true;
        }

        /// <summary>
        /// WATCH MS key [key ..]
        /// </summary>
        private bool NetworkWATCH_MS()
        => CommonWATCH(StoreType.Main);

        /// <summary>
        /// WATCH OS key [key ..]
        /// </summary>
        private bool NetworkWATCH_OS()
        => CommonWATCH(StoreType.Object);

        /// <summary>
        /// Watch key [key ...]
        /// </summary>
        private bool NetworkWATCH()
        => CommonWATCH(StoreType.All);

        /// <summary>
        /// UNWATCH
        /// </summary>
        private bool NetworkUNWATCH()
        {
            if (txnManager.state == TxnState.None)
            {
                txnManager.watchContainer.Reset();
            }
            while (!RespWriteUtils.TryWriteDirect(CmdStrings.RESP_OK, ref dcurr, dend))
                SendAndReset();
            return true;
        }

        private bool NetworkRUNTXPFast(byte* ptr)
        {
            int count = *(ptr - 16 + 1) - '0';
            return NetworkRUNTXP();
        }

        private bool NetworkRUNTXP()
        {
            var count = parseState.Count;
            if (count < 1)
                return AbortWithWrongNumberOfArguments(nameof(RespCommand.RUNTXP));

            if (!parseState.TryGetInt(0, out var txId))
            {
                return AbortWithErrorMessage(CmdStrings.RESP_ERR_GENERIC_VALUE_IS_NOT_INTEGER);
            }

            CustomTransactionProcedure proc;
            int arity;
            string commandName;

            try
            {
                proc = customCommandManagerSession.GetCustomTransactionProcedure(txId, this, txnManager,
                    scratchBufferAllocator, out arity, out commandName);
            }
            catch (Exception e)
            {
                logger?.LogError(e, "Getting customer transaction in RUNTXP failed");

                while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_NO_TRANSACTION_PROCEDURE, ref dcurr, dend))
                    SendAndReset();

                return true;
            }

            if ((arity > 0 && count != arity) || (arity < 0 && count < -arity))
            {
                var expectedParams = arity > 0 ? arity - 1 : -arity - 1;
                while (!RespWriteUtils.TryWriteError(
                       string.Format(CmdStrings.GenericErrWrongNumArgsTxn, txId, expectedParams, count - 1), ref dcurr,
                       dend))
                    SendAndReset();
            }
            else
            {
                // Have to do ACL check here, as this is the earliest point at which we have the command name.
                //
                // RUNTXP has perms have already been checked, so this is just checking the custom command itself.
                // Mirrors the check performed for CustomTxn
                if (!_userHandle.User.CanAccessCustomCommand(RespCommand.CustomTxn, commandName))
                {
                    while (!RespWriteUtils.TryWriteError(CmdStrings.RESP_ERR_NOPERM, ref dcurr, dend))
                        SendAndReset();
                }
                else
                {
                    _ = TryTransactionProc((byte)txId, proc, 1);
                }
            }

            return true;
        }
    }
}