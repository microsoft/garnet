// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Collections.Concurrent;

namespace Garnet.server
{
    /// <summary>
    /// What a dynamic procedure's <c>Call</c> needs to know about an allowed built-in command.
    /// </summary>
    internal readonly struct DynamicCallInfo
    {
        /// <summary>Key specifications; every key the command touches comes from them.</summary>
        public readonly SimpleRespKeySpec[] KeySpecs;

        /// <summary>Whether key indices are resolved as for a subcommand (an extra token consumed by the parser).</summary>
        public readonly bool IsSubCommand;

        /// <summary>The command carries the Write flag: calling it makes the invocation dirty.</summary>
        public readonly bool IsWrite;

        /// <summary>The result is not a function of the keyspace (refused in verbatim frames).</summary>
        public readonly bool NonDeterministic;

        public DynamicCallInfo(SimpleRespKeySpec[] keySpecs, bool isSubCommand, bool isWrite, bool nonDeterministic)
        {
            KeySpecs = keySpecs;
            IsSubCommand = isSubCommand;
            IsWrite = isWrite;
            NonDeterministic = nonDeterministic;
        }
    }

    /// <summary>
    /// Classifies built-in commands for nested execution by a dynamic procedure (the <c>VM_Call</c> analogue).
    /// A command is allowed when it is a data command whose every key comes from its key specifications, whose
    /// handler preserves session and transaction state, and which changes nothing outside the keyspace.
    /// </summary>
    /// <remarks>
    /// Excluded: transaction and connection control, pub/sub, scripting, admin and dangerous commands, blocking
    /// commands, cross-database commands, scans and server introspection, vector-set and range-index commands
    /// (thread-affine native state), custom commands, and any command with a key the simplified key specs cannot
    /// describe.
    /// </remarks>
    internal static class DynamicCallAllowlist
    {
        const RespCommandFlags DeniedFlags =
            RespCommandFlags.Admin | RespCommandFlags.Blocking | RespCommandFlags.NoScript | RespCommandFlags.PubSub |
            RespCommandFlags.NoMulti | RespCommandFlags.Module | RespCommandFlags.Asking | RespCommandFlags.NoAuth;

        const RespAclCategories DeniedCategories =
            RespAclCategories.Admin | RespAclCategories.Blocking | RespAclCategories.Connection | RespAclCategories.Dangerous |
            RespAclCategories.PubSub | RespAclCategories.Scripting | RespAclCategories.Transaction | RespAclCategories.Custom |
            RespAclCategories.Vector;

        static readonly ConcurrentDictionary<RespCommand, (bool Allowed, DynamicCallInfo Info)> cache = new();

        /// <summary>
        /// Returns true, with the command's call info, if <paramref name="cmd"/> may be called from a dynamic procedure.
        /// A <paramref name="trusted"/> caller (a native module, which is trusted code with the whole server in its
        /// address space) may also call the keyless commands that read server state: configuration, ACL users,
        /// cluster topology, client and command introspection, and publish.
        /// </summary>
        public static bool TryGet(RespCommand cmd, bool trusted, out DynamicCallInfo info)
        {
            if (trusted && IsIntrospection(cmd))
            {
                info = new DynamicCallInfo(null, false, false, false);
                return true;
            }

            var normalized = cmd.NormalizeForACLs();
            if (!cache.TryGetValue(normalized, out var entry))
            {
                entry = Classify(normalized);
                cache[normalized] = entry;
            }
            info = entry.Info;
            return entry.Allowed;
        }

        static (bool, DynamicCallInfo) Classify(RespCommand cmd)
        {
            // Keyless commands with no effect on the keyspace or the session
            if (cmd is RespCommand.PING or RespCommand.ECHO)
                return (true, new DynamicCallInfo(null, false, false, false));

            if (IsExplicitlyDenied(cmd))
                return default;

            if (!RespCommandsInfo.TryGetRespCommandInfo(cmd, out var commandInfo) ||
                !RespCommandsInfo.TryGetSimpleRespCommandInfo(cmd, out var simpleInfo))
                return default;

            if ((commandInfo.Flags & DeniedFlags) != 0 || (commandInfo.AclCategories & DeniedCategories) != 0)
                return default;

            // Only commands that operate on keys, and whose every key the simplified specs describe.
            var declared = commandInfo.KeySpecifications?.Length ?? 0;
            if (declared == 0 || simpleInfo.KeySpecs == null || simpleInfo.KeySpecs.Length != declared)
                return default;

            var isWrite = (commandInfo.Flags & RespCommandFlags.Write) != 0;
            var nonDeterministic = (commandInfo.Flags & RespCommandFlags.Random) != 0 || IsNonDeterministic(cmd);

            // BITOP's operation argument is consumed by the parser, as a subcommand's name is.
            var isSubCommand = simpleInfo.IsSubCommand || cmd == RespCommand.BITOP;

            return (true, new DynamicCallInfo(simpleInfo.KeySpecs, isSubCommand, isWrite, nonDeterministic));
        }

        /// <summary>Keyless commands that read server state and change nothing in the keyspace, the session or a transaction.</summary>
        static bool IsIntrospection(RespCommand cmd) => cmd switch
        {
            RespCommand.CONFIG_GET or RespCommand.INFO or RespCommand.DBSIZE or RespCommand.TIME or RespCommand.LASTSAVE or
            RespCommand.ROLE or RespCommand.MODULE_LIST or
            RespCommand.ACL_GETUSER or RespCommand.ACL_WHOAMI or RespCommand.ACL_USERS or RespCommand.ACL_LIST or RespCommand.ACL_CAT or
            RespCommand.CLIENT_ID or RespCommand.CLIENT_GETNAME or RespCommand.CLIENT_INFO or RespCommand.CLIENT_LIST or
            RespCommand.COMMAND or RespCommand.COMMAND_COUNT or RespCommand.COMMAND_INFO or RespCommand.COMMAND_DOCS or
            RespCommand.COMMAND_GETKEYS or RespCommand.COMMAND_GETKEYSANDFLAGS or
            RespCommand.CLUSTER_SLOTS or RespCommand.CLUSTER_NODES or RespCommand.CLUSTER_SHARDS or RespCommand.CLUSTER_INFO or
            RespCommand.CLUSTER_MYID or RespCommand.CLUSTER_KEYSLOT or RespCommand.CLUSTER_COUNTKEYSINSLOT or
            RespCommand.PUBLISH or RespCommand.SPUBLISH => true,
            _ => false,
        };

        static bool IsExplicitlyDenied(RespCommand cmd)
        {
            if (cmd.IsRangeIndexCommand() || cmd.IsVectorSetCommand())
                return true;

            return cmd switch
            {
                // Transaction and connection control
                RespCommand.MULTI or RespCommand.EXEC or RespCommand.DISCARD or RespCommand.WATCH or RespCommand.WATCHMS or
                RespCommand.WATCHOS or RespCommand.UNWATCH or RespCommand.SELECT or RespCommand.AUTH or RespCommand.HELLO or
                RespCommand.QUIT or RespCommand.ASYNC => true,

                // Cross-database and whole-keyspace commands, scans and introspection
                RespCommand.SWAPDB or RespCommand.FLUSHDB or RespCommand.FLUSHALL or RespCommand.SCAN or RespCommand.KEYS or
                RespCommand.DBSIZE or RespCommand.INFO or RespCommand.MIGRATE => true,

                // Scripting, custom commands and procedures
                RespCommand.EVAL or RespCommand.EVALSHA or RespCommand.RUNTXP or
                RespCommand.CustomTxn or RespCommand.CustomRawStringCmd or RespCommand.CustomObjCmd or
                RespCommand.CustomProcedure or RespCommand.CustomDynamicProc => true,

                _ => false,
            };
        }

        static bool IsNonDeterministic(RespCommand cmd) => cmd switch
        {
            RespCommand.SPOP or RespCommand.SRANDMEMBER or RespCommand.HRANDFIELD or RespCommand.ZRANDMEMBER => true,
            _ => false,
        };
    }
}