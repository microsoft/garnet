// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Garnet.server.ACL;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// A <c>ValkeyModuleUser</c>: a user the module created (private to it, not in the ACL), or a view of an ACL user.
    /// </summary>
    internal sealed class NativeModuleUser
    {
        public readonly UserHandle Handle;
        public readonly bool OwnedByModule;
        GCHandle handle;

        public NativeModuleUser(UserHandle userHandle, bool ownedByModule)
        {
            Handle = userHandle;
            OwnedByModule = ownedByModule;
            handle = GCHandle.Alloc(this);
        }

        public nint Pointer => GCHandle.ToIntPtr(handle);

        public User User => Handle.User;

        public static NativeModuleUser FromPointer(nint pointer)
            => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleUser;

        public void Free()
        {
            if (handle.IsAllocated)
                handle.Free();
        }
    }

    /// <summary>
    /// Module API: users, ACL checks, authentication and client information.
    /// </summary>
    /// <remarks>
    /// Garnet's ACLs restrict commands and command categories; they have no key or channel patterns, so a key or
    /// channel permission check succeeds for every enabled user.
    /// </remarks>
    internal static unsafe partial class NativeModuleApi
    {
        #region Users

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint CreateModuleUser(byte* name)
        {
            var user = new User(CString(name) ?? "module-user");
            return new NativeModuleUser(new UserHandle(user), ownedByModule: true).Pointer;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int FreeModuleUser(nint userPointer)
        {
            var user = NativeModuleUser.FromPointer(userPointer);
            if (user == null)
                return ERR;
            user.Free();
            return OK;
        }

        static string ApplyAclOps(NativeModuleUser moduleUser, string acl)
        {
            if (moduleUser == null || acl == null)
                return "invalid user";

            // Operations apply to a copy, which replaces the user only if all of them are valid
            var handle = moduleUser.Handle;
            var current = handle.User;
            var updated = new User(current);
            try
            {
                foreach (var op in acl.Split(' ', StringSplitOptions.RemoveEmptyEntries))
                {
                    // Key and channel patterns have no counterpart in Garnet's ACLs: every key and channel is allowed
                    if (op[0] is '~' or '&' or '%' ||
                        op is "allkeys" or "resetkeys" or "allchannels" or "resetchannels" or "clearselectors")
                        continue;
                    ACLParser.ApplyACLOpToUser(ref updated, op);
                }
            }
            catch (ACLException ex)
            {
                return ex.Message;
            }

            return handle.TrySetUser(updated, current) ? null : "the user was changed concurrently";
        }

        /// <summary>Apply one ACL operation ("on", "+@all", "-set", "&gt;password", ...) to a module user.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetModuleUserACL(nint userPointer, byte* acl)
        {
            var problem = ApplyAclOps(NativeModuleUser.FromPointer(userPointer), CString(acl));
            if (problem == null)
                return OK;
            NativeModuleHost.SetErrno(Vm.EINVAL);
            return ERR;
        }

        /// <summary>Apply a space-separated list of ACL operations to a module user.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetModuleUserACLString(nint ctx, nint userPointer, byte* acl, NativeString** error)
        {
            var problem = ApplyAclOps(NativeModuleUser.FromPointer(userPointer), CString(acl));
            if (problem == null)
                return OK;

            if (error != null)
            {
                var message = Encoding.UTF8.GetBytes(problem);
                var context = Context(ctx);
                *error = context != null ? context.CreateString(message) : NativeString.Create(message);
            }
            return ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetModuleUserACLString(nint userPointer)
        {
            var user = NativeModuleUser.FromPointer(userPointer);
            if (user == null)
                return null;

            // "user <name> <rules>" without the prefix, as Valkey returns it
            var description = user.User.DescribeUser();
            var prefix = "user " + user.User.Name + " ";
            if (description.StartsWith(prefix, StringComparison.Ordinal))
                description = description[prefix.Length..];
            return NativeString.Create(Encoding.UTF8.GetBytes(description));
        }

        /// <summary>The ACL user with the given name, or NULL. The caller frees the returned user with FreeModuleUser.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetModuleUserFromUserName(NativeString* name)
        {
            if (name == null)
                return 0;

            var host = NativeModuleHost.ResolveCurrentModule(0)?.Host ?? NativeModuleHost.LoadingHost;
            var handle = host?.StoreWrapper.accessControlList?.GetUserHandle(Encoding.UTF8.GetString(name->Span));
            if (handle == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return 0;
            }
            return new NativeModuleUser(handle, ownedByModule: false).Pointer;
        }

        /// <summary>Commands the context calls with the 'C' flag are checked against this user (NULL: the client's own).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetContextUser(nint ctx, nint userPointer)
        {
            var context = Context(ctx);
            if (context == null)
                return ERR;
            context.ContextUser = NativeModuleUser.FromPointer(userPointer)?.Handle;
            return OK;
        }

        #endregion

        #region Permission checks

        /// <summary>
        /// Whether the user may run the command in argv (the command name and its arguments). On refusal errno is
        /// EACCES; ENOENT if the command does not exist.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLCheckCommandPermissions(nint userPointer, NativeString** argv, int argc)
        {
            var user = NativeModuleUser.FromPointer(userPointer);
            if (user == null || argv == null || argc < 1)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            var name = argv[0]->Span;
            Span<byte> upper = stackalloc byte[Math.Min(name.Length, 128)];
            if (name.Length > upper.Length)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return ERR;
            }
            name.CopyTo(upper);
            Garnet.common.AsciiUtils.ToUpperInPlace(upper);

            bool allowed;
            RespCommand cmd;
            fixed (byte* namePtr = upper)
                cmd = RespCommandHashLookup.Lookup(namePtr, upper.Length, out _, out _);

            if (cmd != RespCommand.NONE)
            {
                allowed = user.User.CanAccessCommand(cmd);
            }
            else
            {
                var host = NativeModuleHost.ResolveCurrentModule(0)?.Host;
                var commandName = Encoding.ASCII.GetString(upper);
                if (host == null || !host.StoreWrapper.customCommandManager.Dynamic.TryGet(commandName, out _))
                {
                    NativeModuleHost.SetErrno(Vm.ENOENT);
                    return ERR;
                }
                allowed = user.User.CanAccessCustomCommand(RespCommand.CustomDynamicProc, commandName);
            }

            if (allowed)
                return OK;
            NativeModuleHost.SetErrno(Vm.EACCES);
            return ERR;
        }

        static int CheckUser(nint userPointer)
        {
            if (NativeModuleUser.FromPointer(userPointer) != null)
                return OK;
            NativeModuleHost.SetErrno(Vm.EINVAL);
            return ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLCheckKeyPermissions(nint userPointer, NativeString* key, int flags) => CheckUser(userPointer);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLCheckKeyPrefixPermissions(nint userPointer, byte* key, nuint length, uint flags) => CheckUser(userPointer);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLCheckChannelPermissions(nint userPointer, NativeString* channel, int flags) => CheckUser(userPointer);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLAddLogEntry(nint ctx, nint userPointer, NativeString* obj, int reason)
        {
            var context = Context(ctx);
            var user = NativeModuleUser.FromPointer(userPointer);
            if (context == null || user == null)
                return ERR;
            context.Module.Host.Logger?.LogWarning("ACL: module {module} denied user {user} access to '{object}' (reason {reason})",
                context.Module.Name, user.User.Name, obj == null ? string.Empty : Encoding.UTF8.GetString(obj->Span), reason);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ACLAddLogEntryByUserName(nint ctx, NativeString* username, NativeString* obj, int reason)
        {
            var context = Context(ctx);
            if (context == null || username == null)
                return ERR;
            context.Module.Host.Logger?.LogWarning("ACL: module {module} denied user {user} access to '{object}' (reason {reason})",
                context.Module.Name, Encoding.UTF8.GetString(username->Span), obj == null ? string.Empty : Encoding.UTF8.GetString(obj->Span), reason);
            return OK;
        }

        #endregion

        #region Authentication

        /// <summary>The client a context acts for: the one being authenticated, else the one whose command is running.</summary>
        static RespServerSession ClientOf(NativeModuleContext context)
        {
            if (context == null)
                return null;
            if (context.AuthSession != null)
                return context.AuthSession;
            var session = context.Invocation?.Session;
            return session != null && session.HasStableReceiveBuffer ? session : null;
        }

        static int AuthenticateAs(nint ctx, UserHandle handle, nint callback, nint privdata, ulong* clientId)
        {
            var context = Context(ctx);
            var session = ClientOf(context);
            if (session == null || handle == null)
                return ERR;

            if (!handle.User.IsEnabled)
                return ERR;

            if (!session.TrySetAuthenticatedUser(handle))
                return ERR;

            if (clientId != null)
                *clientId = (ulong)session.Id;
            if (callback != 0)
                context.Module.Host.RegisterUserChangedCallback(context.Module, session.Id, callback, privdata);
            context.AuthSucceeded = true;
            return OK;
        }

        /// <summary>Authenticate the context's client as a module user.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AuthenticateClientWithUser(nint ctx, nint userPointer, nint callback, nint privdata, ulong* clientId)
            => AuthenticateAs(ctx, NativeModuleUser.FromPointer(userPointer)?.Handle, callback, privdata, clientId);

        /// <summary>Authenticate the context's client as an ACL user, by name.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AuthenticateClientWithACLUser(nint ctx, byte* name, nuint length, nint callback, nint privdata, ulong* clientId)
        {
            var context = Context(ctx);
            var handle = context?.Module.Host.StoreWrapper.accessControlList?.GetUserHandle(Encoding.UTF8.GetString(new ReadOnlySpan<byte>(name, checked((int)length))));
            return AuthenticateAs(ctx, handle, callback, privdata, clientId);
        }

        /// <summary>Close the connection of a client (which ends its authentication).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DeauthenticateAndCloseClient(nint ctx, ulong clientId)
        {
            var context = Context(ctx);
            var session = context?.Module.Host.FindClient((long)clientId);
            if (session == null)
                return ERR;
            return session.TryKill() ? OK : ERR;
        }

        /// <summary>
        /// Register a callback that takes part in AUTH and HELLO AUTH: it runs before the server's own check and
        /// either handles the attempt (authenticating the client, or denying it) or leaves it to the next one.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void RegisterAuthCallback(nint ctx, nint callback)
        {
            var context = Context(ctx);
            if (context == null || callback == 0)
                return;
            context.Module.Host.AddAuthCallback(context.Module, callback);
        }

        /// <summary>
        /// Called by an authentication callback that will answer later, from a thread of the module's: the client
        /// stays in its AUTH until the module unblocks it, and <paramref name="replyCallback"/> then finishes the
        /// attempt. NULL outside an authentication callback.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint BlockClientOnAuth(nint ctx, nint replyCallback, nint freePrivdata)
        {
            var context = Context(ctx);
            var session = context?.AuthSession;
            if (session == null || context.AuthBlock != null)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }

            var blocked = new NativeBlockedClient(context.Module, null, session, 0, 0, freePrivdata, 0, [], session.respProtocolVersion, (ulong)session.Id)
            {
                AuthReplyCallback = replyCallback,
            };
            context.AuthBlock = blocked;
            return blocked.Pointer;
        }

        #endregion

        #region Valkey-format replies

        /// <summary>
        /// A few commands have a reply whose shape modules written for Valkey depend on, and which Garnet's own command
        /// does not produce. A module's Call of such a command is answered here, in Valkey's format. Returns null for
        /// every other command.
        /// </summary>
        static byte[] TryAnswerInValkeyFormat(NativeModuleContext context, ReadOnlySpan<byte> command, PinnedSpanByte[] args, bool resp3)
        {
            // ACL GETUSER <name>: flags, passwords, commands, keys, channels, selectors
            if (command.Length == 3 && args.Length == 2 &&
                Garnet.common.AsciiUtils.EqualsUpperCaseSpanIgnoringCase(command, "ACL"u8) &&
                Garnet.common.AsciiUtils.EqualsUpperCaseSpanIgnoringCase(args[0].ReadOnlySpan, "GETUSER"u8))
            {
                var acl = context.Module.Host.StoreWrapper.accessControlList;
                var user = acl?.GetUserHandle(Encoding.UTF8.GetString(args[1].ReadOnlySpan))?.User;
                if (user == null)
                    return resp3 ? "_\r\n"u8.ToArray() : "*-1\r\n"u8.ToArray();

                var commands = user.GetEnabledCommandsDescription();
                if (string.IsNullOrWhiteSpace(commands))
                    commands = "-@all";

                var sb = new StringBuilder();
                _ = sb.Append(resp3 ? "%6\r\n" : "*12\r\n");
                AppendBulk(sb, "flags");
                var flags = new List<string> { user.IsEnabled ? "on" : "off" };
                if (user.IsPasswordless)
                    flags.Add("nopass");
                _ = sb.Append(resp3 ? '~' : '*').Append(flags.Count).Append("\r\n");
                foreach (var flag in flags)
                    AppendBulk(sb, flag);
                AppendBulk(sb, "passwords");
                _ = sb.Append("*0\r\n");
                AppendBulk(sb, "commands");
                AppendBulk(sb, commands.Trim());
                AppendBulk(sb, "keys");
                AppendBulk(sb, "~*");
                AppendBulk(sb, "channels");
                AppendBulk(sb, "&*");
                AppendBulk(sb, "selectors");
                _ = sb.Append("*0\r\n");
                return Encoding.UTF8.GetBytes(sb.ToString());
            }

            // CONFIG GET of a parameter every Valkey server has and Garnet's CONFIG GET does not know: modules read
            // these at load (valkey-search finds the port of its coordinator from the server's) and do not expect
            // an empty reply.
            if (command.Length == 6 && args.Length == 2 &&
                Garnet.common.AsciiUtils.EqualsUpperCaseSpanIgnoringCase(command, "CONFIG"u8) &&
                Garnet.common.AsciiUtils.EqualsUpperCaseSpanIgnoringCase(args[0].ReadOnlySpan, "GET"u8))
            {
                var name = Encoding.ASCII.GetString(args[1].ReadOnlySpan).ToLowerInvariant();
                var value = ValkeyConfigValue(context.Module.Host.StoreWrapper.serverOptions, name);
                if (value == null)
                    return null;

                var sb = new StringBuilder();
                _ = sb.Append(resp3 ? "%1\r\n" : "*2\r\n");
                AppendBulk(sb, name);
                AppendBulk(sb, value);
                return Encoding.UTF8.GetBytes(sb.ToString());
            }

            return null;
        }

        /// <summary>The value of a Valkey configuration parameter that has no Garnet parameter of the same name, or null.</summary>
        static string ValkeyConfigValue(GarnetServerOptions options, string name)
        {
            IPEndPoint endpoint = null;
            foreach (var candidate in options.EndPoints)
            {
                if (candidate is IPEndPoint ip)
                {
                    endpoint = ip;
                    break;
                }
            }

            // Garnet listens on one port, which speaks TLS when TLS is enabled
            var tls = options.TlsOptions != null;
            var port = endpoint?.Port ?? 0;
            return name switch
            {
                "port" => (tls ? 0 : port).ToString(),
                "tls-port" => (tls ? port : 0).ToString(),
                "bind" => endpoint?.Address.ToString() ?? string.Empty,
                "loglevel" => options.LogLevel switch
                {
                    LogLevel.Trace or LogLevel.Debug => "debug",
                    LogLevel.Information => "notice",
                    LogLevel.None => "nothing",
                    _ => "warning",
                },
                _ => null,
            };
        }

        static void AppendBulk(StringBuilder sb, string value)
            => sb.Append('$').Append(Encoding.UTF8.GetByteCount(value)).Append("\r\n").Append(value).Append("\r\n");

        #endregion

        #region Client information

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong GetClientId(nint ctx)
        {
            var context = Context(ctx);
            if (context == null)
                return 0;
            if (context.ClientIdOverride >= 0)
                return (ulong)context.ClientIdOverride;
            if (context.BlockedClient != null)
                return context.BlockedClient.ClientId;
            var session = ClientOf(context);
            return session == null ? 0 : (ulong)session.Id;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetCurrentUserName(nint ctx)
        {
            var context = Context(ctx);
            var name = context?.ContextUser?.User?.Name ?? ClientOf(context)?.CurrentUserHandle?.User?.Name ??
                context?.Invocation?.Session.CurrentUserHandle?.User?.Name ?? "default";
            return context != null ? context.CreateString(Encoding.UTF8.GetBytes(name)) : NativeString.Create(Encoding.UTF8.GetBytes(name));
        }

        /// <summary>Fill a ValkeyModuleClientInfo (version 1) for a connected client. With a NULL structure, only checks that it exists.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetClientInfoById(nint clientInfo, ulong clientId)
        {
            var host = NativeModuleHost.ResolveCurrentModule(0)?.Host;
            var session = host?.FindClient((long)clientId);
            if (session == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return ERR;
            }
            if (clientInfo == 0)
                return OK;
            if (*(ulong*)clientInfo != 1)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            NativeModuleHost.SplitEndpoint(session.RemoteEndpoint, out var address, out var port);
            ulong flags = 0;
            if (session.IsTls) flags |= 1 << 0;
            if (session.IsSubscribed) flags |= 1 << 1;
            if (session.IsInMulti) flags |= 1 << 5;
            NativeModuleHost.FillClientInfo(clientInfo, flags, session.Id, Encoding.ASCII.GetBytes(address), port, session.activeDbId);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetClientNameById(nint ctx, ulong clientId)
        {
            var context = Context(ctx);
            var session = (context?.Module.Host ?? NativeModuleHost.ResolveCurrentModule(0)?.Host)?.FindClient((long)clientId);
            if (session == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return null;
            }
            var name = Encoding.UTF8.GetBytes(session.ClientName ?? string.Empty);
            return context != null ? context.CreateString(name) : NativeString.Create(name);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetClientNameById(ulong clientId, NativeString* name)
        {
            var session = NativeModuleHost.ResolveCurrentModule(0)?.Host.FindClient((long)clientId);
            if (session == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return ERR;
            }

            var value = name == null ? null : Encoding.UTF8.GetString(name->Span);
            if (value != null && value.Any(c => c < '!' || c > '~'))
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }
            session.ClientName = string.IsNullOrEmpty(value) ? null : value;
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetClientUserNameById(nint ctx, ulong clientId)
        {
            var context = Context(ctx);
            var session = (context?.Module.Host ?? NativeModuleHost.ResolveCurrentModule(0)?.Host)?.FindClient((long)clientId);
            if (session == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return null;
            }
            var user = session.CurrentUserHandle?.User?.Name;
            if (user == null)
            {
                NativeModuleHost.SetErrno(Vm.ENOTSUP);
                return null;
            }
            var bytes = Encoding.UTF8.GetBytes(user);
            return context != null ? context.CreateString(bytes) : NativeString.Create(bytes);
        }

        /// <summary>The client's TLS certificate is not available to modules.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetClientCertificate(nint ctx, ulong clientId) => null;

        /// <summary>Garnet does not record command arguments (in a slow log or monitor) that this would have to hide.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RedactClientCommandArgument(nint ctx, int position) => OK;

        #endregion
    }

    internal sealed unsafe partial class NativeModuleHost
    {
        #region Clients

        /// <summary>The connected client with the given id, or null.</summary>
        internal RespServerSession FindClient(long clientId)
        {
            if (clientId <= 0)
                return null;
            foreach (var server in storeWrapper.Servers ?? [])
            {
                if (server is not GarnetServerBase garnetServer)
                    continue;
                foreach (var consumer in garnetServer.ActiveConsumers())
                {
                    if (consumer is RespServerSession session && session.Id == clientId)
                        return session;
                }
            }
            return null;
        }

        /// <summary>Split "address:port" (IPv6 addresses may be bracketed).</summary>
        internal static void SplitEndpoint(string endpoint, out string address, out int port)
        {
            address = endpoint ?? string.Empty;
            port = 0;
            var separator = address.LastIndexOf(':');
            if (separator > 0 && int.TryParse(address.AsSpan(separator + 1), out var parsed))
            {
                port = parsed;
                address = address[..separator].Trim('[', ']');
            }
        }

        #endregion

        #region Authentication callbacks

        volatile (NativeModule Module, nint Callback)[] authCallbacks = [];
        readonly Dictionary<long, (NativeModule Module, nint Callback, nint PrivData)> userChangedCallbacks = [];

        /// <summary>Whether any module takes part in authentication.</summary>
        internal bool HasAuthCallbacks => authCallbacks.Length > 0;

        internal void AddAuthCallback(NativeModule module, nint callback)
        {
            lock (sync)
                authCallbacks = [.. authCallbacks, (module, callback)];
        }

        void RemoveAuthCallbacks(NativeModule module)
        {
            lock (sync)
                authCallbacks = [.. authCallbacks.Where(c => !ReferenceEquals(c.Module, module))];
            lock (userChangedCallbacks)
            {
                foreach (var id in userChangedCallbacks.Where(kv => ReferenceEquals(kv.Value.Module, module)).Select(kv => kv.Key).ToArray())
                    _ = userChangedCallbacks.Remove(id);
            }
        }

        /// <summary>A module authenticated a client and wants to hear when that client's user changes or it disconnects.</summary>
        internal void RegisterUserChangedCallback(NativeModule module, long clientId, nint callback, nint privdata)
        {
            lock (userChangedCallbacks)
                userChangedCallbacks[clientId] = (module, callback, privdata);
        }

        /// <summary>A client authenticated again or disconnected: the module that authenticated it before is told.</summary>
        internal void OnClientUserChanged(long clientId)
        {
            (NativeModule Module, nint Callback, nint PrivData) entry;
            lock (userChangedCallbacks)
            {
                if (!userChangedCallbacks.Remove(clientId, out entry))
                    return;
            }
            _ = PostCallback(entry.Module, "MODULE.USERCHANGED", _ =>
                ((delegate* unmanaged[Cdecl]<ulong, nint, void>)entry.Callback)((ulong)clientId, entry.PrivData));
        }

        /// <summary>
        /// An AUTH (or HELLO AUTH) attempt: each module's authentication callback gets to handle it, in registration
        /// order. Returns true if a module handled the attempt; <paramref name="authenticated"/> then says whether it
        /// authenticated the client or denied it.
        /// </summary>
        internal bool TryModuleAuthentication(RespServerSession session, ReadOnlySpan<byte> username, ReadOnlySpan<byte> password, out bool authenticated)
        {
            authenticated = false;
            var callbacks = authCallbacks;
            if (callbacks.Length == 0)
                return false;

            var user = username.ToArray();
            var pass = password.ToArray();
            foreach (var (module, callback) in callbacks)
            {
                var result = Vm.AuthNotHandled;
                var succeeded = false;
                NativeBlockedClient block = null;

                // One call of an authentication function on the module's thread: the registered callback, or the
                // one that finishes an attempt the module had blocked
                string Attempt(nint function, NativeBlockedClient finished)
                    => RunCallback(module, "MODULE.AUTH", context =>
                    {
                        context.AuthSession = session;
                        context.ClientIdOverride = session.Id;
                        context.BlockedClient = finished;
                        context.IsBlockedReply = finished != null;
                        var userString = NativeString.Create(user.Length == 0 ? "default"u8 : user);
                        var passString = NativeString.Create(pass);
                        nint err = 0;
                        try
                        {
                            result = ((delegate* unmanaged[Cdecl]<nint, NativeString*, NativeString*, nint*, int>)function)(context.Pointer, userString, passString, &err);
                            succeeded = context.AuthSucceeded;
                            block = context.AuthBlock;
                        }
                        finally
                        {
                            NativeString.Release(userString);
                            NativeString.Release(passString);
                            if (err != 0)
                                NativeString.Release((NativeString*)err);
                        }
                    });

                var failure = Attempt(callback, null);
                if (failure == null && block != null)
                {
                    // The module answers later, from a thread of its own. The client waits in its AUTH, as a blocked
                    // client waits in its command; this thread holds nothing of the module's meanwhile.
                    var blocked = block;
                    result = Vm.AuthHandled;
                    succeeded = false;
                    try
                    {
                        if (blocked.WaitForAuthentication(session) && blocked.AuthReplyCallback != 0)
                        {
                            result = Vm.AuthNotHandled;
                            block = null;
                            failure = Attempt(blocked.AuthReplyCallback, blocked);

                            // An attempt is blocked once: a second block is not waited for
                            block?.FinishAuthentication();
                        }
                    }
                    finally
                    {
                        blocked.FinishAuthentication();
                    }
                }

                if (failure != null)
                {
                    // A callback that failed after it had blocked the client: nobody waits for that block
                    block?.FinishAuthentication();
                    Logger?.LogWarning("Authentication callback of module {module} failed: {failure}", module.Name, failure);
                    continue;
                }

                if (result == Vm.AuthHandled)
                {
                    authenticated = succeeded;
                    return true;
                }
            }
            return false;
        }

        #endregion
    }
}