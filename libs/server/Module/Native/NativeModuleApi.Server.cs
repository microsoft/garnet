// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// Module API: configuration parameters, INFO, server information, command metadata, digests, keyspace and key
    /// scans, and work queued for the module's main thread.
    /// </summary>
    internal static unsafe partial class NativeModuleApi
    {
        #region Configuration parameters

        static int RegisterConfig(nint ctx, NativeModuleConfig config)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext || string.IsNullOrEmpty(config.Name))
                return ERR;

            // As in Valkey: alphanumerics, '-' and '_' only, and no duplicates
            foreach (var c in config.Name)
            {
                if (!(char.IsAsciiLetterOrDigit(c) || c == '-' || c == '_'))
                    return ERR;
            }
            if (context.Module.Configs.Exists(c => c.Name.Equals(config.Name, StringComparison.OrdinalIgnoreCase)))
            {
                NativeModuleHost.SetErrno(Vm.EALREADY);
                return ERR;
            }

            config.Module = context.Module;
            context.Module.Configs.Add(config);
            return OK;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterBoolConfig(nint ctx, byte* name, int defaultValue, uint flags, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 'b', Flags = flags, DefaultNumber = defaultValue, GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterNumericConfig(nint ctx, byte* name, long defaultValue, uint flags, long min, long max, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 'n', Flags = flags, DefaultNumber = defaultValue, Min = min, Max = max, GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterStringConfig(nint ctx, byte* name, byte* defaultValue, uint flags, nint getfn, nint setfn, nint applyfn, nint privdata)
            => RegisterConfig(ctx, new NativeModuleConfig { Name = CString(name), Kind = 's', Flags = flags, DefaultString = CString(defaultValue), GetFn = getfn, SetFn = setfn, ApplyFn = applyfn, PrivData = privdata });

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int RegisterEnumConfig(nint ctx, byte* name, int defaultValue, uint flags, byte** enumValues, int* intValues, int count, nint getfn, nint setfn, nint applyfn, nint privdata)
        {
            var names = new string[Math.Max(0, count)];
            var values = new int[names.Length];
            for (var i = 0; i < names.Length; i++)
            {
                names[i] = CString(enumValues[i]);
                values[i] = intValues[i];
            }

            return RegisterConfig(ctx, new NativeModuleConfig
            {
                Name = CString(name),
                Kind = 'e',
                Flags = flags,
                DefaultNumber = defaultValue,
                EnumNames = names,
                EnumValues = values,
                GetFn = getfn,
                SetFn = setfn,
                ApplyFn = applyfn,
                PrivData = privdata,
            });
        }

        /// <summary>
        /// Give every registered parameter its value: the one supplied for it before the module loaded
        /// (<c>--module-config</c>, <c>MODULE LOADEX ... CONFIG</c>) or its default; then run the apply callbacks.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int LoadConfigs(nint ctx)
        {
            var context = Context(ctx);
            if (context == null || !context.IsLoadContext)
                return ERR;

            var module = context.Module;
            foreach (var config in module.Configs)
            {
                string problem;
                if (module.Host.TryTakePendingConfig(config.FullName, out var supplied))
                {
                    problem = NativeModuleHost.WriteConfig(config, supplied);
                }
                else
                {
                    problem = SetDefault(config);
                }

                if (problem != null)
                {
                    module.Host.Logger?.LogWarning("Module {module}: issue loading configuration {name}: {problem}", module.Name, config.FullName, problem);
                    return ERR;
                }
            }

            var applyProblem = NativeModuleHost.ApplyConfigs(context, module.Configs);
            if (applyProblem != null)
            {
                module.Host.Logger?.LogWarning("Module {module}: issue applying configuration: {problem}", module.Name, applyProblem);
                return ERR;
            }

            module.ConfigsLoaded = true;
            return OK;
        }

        static string SetDefault(NativeModuleConfig config)
        {
            if (config.SetFn == 0)
                return null;

            nint err = 0;
            int result;
            fixed (byte* name = Encoding.UTF8.GetBytes(config.Name + "\0"))
            {
                switch (config.Kind)
                {
                    case 'n':
                        result = ((delegate* unmanaged[Cdecl]<byte*, long, nint, nint*, int>)config.SetFn)(name, config.DefaultNumber, config.PrivData, &err);
                        break;
                    case 's':
                        var value = config.DefaultString == null ? null : NativeString.Create(Encoding.UTF8.GetBytes(config.DefaultString));
                        result = ((delegate* unmanaged[Cdecl]<byte*, NativeString*, nint, nint*, int>)config.SetFn)(name, value, config.PrivData, &err);
                        NativeString.Release(value);
                        break;
                    default:
                        result = ((delegate* unmanaged[Cdecl]<byte*, int, nint, nint*, int>)config.SetFn)(name, (int)config.DefaultNumber, config.PrivData, &err);
                        break;
                }
            }

            string message = null;
            if (err != 0)
            {
                message = Encoding.UTF8.GetString(((NativeString*)err)->Span);
                NativeString.Release((NativeString*)err);
            }
            return result == OK ? null : (message ?? "the module refused the default value");
        }

        #endregion

        #region Command metadata

        const int CommandInfoKeySpecMinSize = 56;

        /// <summary>
        /// Command metadata: arity, key specifications (which replace first/last/step as the command's declared keys)
        /// and documentation.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetCommandInfo(nint commandPointer, nint infoPointer)
        {
            var command = NativeModuleCommand.FromPointer(commandPointer);
            if (command == null || infoPointer == 0 || command.InfoSet)
            {
                NativeModuleHost.SetErrno(command != null && command.InfoSet ? Vm.EEXIST : Vm.EINVAL);
                return ERR;
            }

            // ValkeyModuleCommandInfo: version*, summary, complexity, since, history*, tips, arity, key_specs*, args*
            var fields = (nint*)infoPointer;
            var version = (byte*)fields[0];
            if (version == null)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            // ValkeyModuleCommandInfoVersion: int version; size_t sizeof_historyentry, sizeof_keyspec, sizeof_arg
            var keySpecSize = (int)*(nuint*)(version + 16);
            if (*(int*)version < 1 || keySpecSize < CommandInfoKeySpecMinSize)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            var arity = *(int*)(fields + 6);
            var keySpecs = (byte*)fields[7];

            List<RespCommandKeySpecification> specs = null;
            if (keySpecs != null)
            {
                for (var spec = keySpecs; ; spec += keySpecSize)
                {
                    // notes(8) flags(8) begin_search_type(4) [pad] bs(16 at 24) find_keys_type(4 at 40) fk(12 at 44)
                    var beginType = *(int*)(spec + 16);
                    if (beginType == 0)
                        break;

                    var flags = *(ulong*)(spec + 8);
                    KeySpecMethodBase begin;
                    switch (beginType)
                    {
                        case 2:
                            begin = new BeginSearchIndex(*(int*)(spec + 24));
                            break;
                        case 3:
                            begin = new BeginSearchKeyword(CString((byte*)*(nint*)(spec + 24)) ?? string.Empty, *(int*)(spec + 32));
                            break;
                        default:
                            begin = new BeginSearchUnknown();
                            break;
                    }

                    KeySpecMethodBase find;
                    switch (*(int*)(spec + 40))
                    {
                        case 0:
                            find = new FindKeysRange(0, 1, 0);
                            break;
                        case 2:
                            find = new FindKeysRange(*(int*)(spec + 44), *(int*)(spec + 48), *(int*)(spec + 52));
                            break;
                        case 3:
                            find = new FindKeysKeyNum(*(int*)(spec + 44), *(int*)(spec + 48), *(int*)(spec + 52));
                            break;
                        default:
                            find = new FindKeysUnknown();
                            break;
                    }

                    (specs ??= []).Add(new RespCommandKeySpecification
                    {
                        Notes = CString((byte*)*(nint*)spec),
                        BeginSearch = (BeginSearchKeySpecMethodBase)begin,
                        FindKeys = (FindKeysKeySpecMethodBase)find,
                        Flags = ConvertKeySpecFlags(flags),
                    });
                }
            }

            command.InfoSet = true;
            command.InfoArity = arity;
            command.InfoKeySpecs = specs?.ToArray();
            command.Summary = CString((byte*)fields[1]);
            command.Complexity = CString((byte*)fields[2]);
            command.Since = CString((byte*)fields[3]);
            command.Tips = CString((byte*)fields[5]);
            return OK;
        }

        static KeySpecificationFlags ConvertKeySpecFlags(ulong flags)
        {
            // VALKEYMODULE_CMD_KEY_*: RO, RW, OW, RM, ACCESS, UPDATE, INSERT, DELETE, NOT_KEY, INCOMPLETE, VARIABLE_FLAGS
            var result = KeySpecificationFlags.None;
            if ((flags & (1UL << 0)) != 0) result |= KeySpecificationFlags.RO;
            if ((flags & (1UL << 1)) != 0) result |= KeySpecificationFlags.RW;
            if ((flags & (1UL << 2)) != 0) result |= KeySpecificationFlags.OW;
            if ((flags & (1UL << 3)) != 0) result |= KeySpecificationFlags.RM;
            if ((flags & (1UL << 4)) != 0) result |= KeySpecificationFlags.Access;
            if ((flags & (1UL << 5)) != 0) result |= KeySpecificationFlags.Update;
            if ((flags & (1UL << 6)) != 0) result |= KeySpecificationFlags.Insert;
            if ((flags & (1UL << 7)) != 0) result |= KeySpecificationFlags.Delete;
            if ((flags & (1UL << 8)) != 0) result |= KeySpecificationFlags.NotKey;
            if ((flags & (1UL << 9)) != 0) result |= KeySpecificationFlags.Incomplete;
            if ((flags & (1UL << 10)) != 0) result |= KeySpecificationFlags.VariableFlags;
            return result;
        }

        /// <summary>
        /// ACL categories of a command, space separated. Categories Garnet knows select the command in ACL rules;
        /// categories the module added with AddACLCategory are recorded.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int SetCommandACLCategories(nint commandPointer, byte* categories)
        {
            var command = NativeModuleCommand.FromPointer(commandPointer);
            if (command == null)
                return ERR;

            var result = RespAclCategories.None;
            var text = CString(categories) ?? string.Empty;
            foreach (var name in text.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            {
                if (TryParseAclCategory(name, out var category))
                    result |= category;
                else if (!command.Module.AclCategories.Exists(c => c.Equals(name, StringComparison.OrdinalIgnoreCase)))
                    return ERR;
            }

            command.AclCategories = result;
            command.AclCategoryNames = text;
            return OK;
        }

        static bool TryParseAclCategory(string name, out RespAclCategories category)
        {
            foreach (var value in Enum.GetValues<RespAclCategories>())
            {
                if (value == RespAclCategories.None || value == RespAclCategories.All)
                    continue;
                if (value.ToString().Equals(name, StringComparison.OrdinalIgnoreCase))
                {
                    category = value;
                    return true;
                }
            }
            category = RespAclCategories.None;
            return false;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int AddACLCategory(nint ctx, byte* name)
        {
            var context = Context(ctx);
            var category = CString(name);
            if (context == null || !context.IsLoadContext || string.IsNullOrEmpty(category))
                return ERR;

            foreach (var c in category)
            {
                if (!(char.IsAsciiLetterOrDigit(c) || c == '-' || c == '_'))
                {
                    NativeModuleHost.SetErrno(Vm.EINVAL);
                    return ERR;
                }
            }

            if (TryParseAclCategory(category, out _) || context.Module.AclCategories.Exists(c => c.Equals(category, StringComparison.OrdinalIgnoreCase)))
            {
                NativeModuleHost.SetErrno(Vm.EBUSY);
                return ERR;
            }

            context.Module.AclCategories.Add(category);
            return OK;
        }

        #endregion

        #region INFO

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddSection(nint info, byte* name)
            => NativeModuleInfo.FromPointer(info)?.AddSection(CString(name)) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoBeginDictField(nint info, byte* name)
            => NativeModuleInfo.FromPointer(info)?.BeginDict(CString(name)) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoEndDictField(nint info)
            => NativeModuleInfo.FromPointer(info)?.EndDict() == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddFieldString(nint info, byte* field, NativeString* value)
            => NativeModuleInfo.FromPointer(info)?.AddField(CString(field), value == null ? string.Empty : Encoding.UTF8.GetString(value->Span)) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddFieldCString(nint info, byte* field, byte* value)
            => NativeModuleInfo.FromPointer(info)?.AddField(CString(field), CString(value) ?? string.Empty) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddFieldDouble(nint info, byte* field, double value)
            => NativeModuleInfo.FromPointer(info)?.AddField(CString(field), value.ToString("0.#################", CultureInfo.InvariantCulture)) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddFieldLongLong(nint info, byte* field, long value)
            => NativeModuleInfo.FromPointer(info)?.AddField(CString(field), value.ToString(CultureInfo.InvariantCulture)) == true ? OK : ERR;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int InfoAddFieldULongLong(nint info, byte* field, ulong value)
            => NativeModuleInfo.FromPointer(info)?.AddField(CString(field), value.ToString(CultureInfo.InvariantCulture)) == true ? OK : ERR;

        #endregion

        #region Server information

        /// <summary>The fields of the server's INFO output, as GetServerInfo hands them to a module.</summary>
        sealed class ServerInfoData
        {
            public readonly Dictionary<string, string> Fields = new(StringComparer.OrdinalIgnoreCase);
            public readonly List<nint> CStrings = [];
            public GCHandle Handle;

            public static ServerInfoData FromPointer(nint pointer)
                => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as ServerInfoData;
        }

        /// <summary>
        /// The server's INFO fields: of one section, or of every section when <paramref name="section"/> is NULL.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint GetServerInfo(nint ctx, byte* section)
        {
            var context = Context(ctx);
            var host = context?.Module.Host ?? NativeModuleHost.LoadingHost;
            if (host == null)
                return 0;

            try
            {
                InfoMetricsType[] sections;
                var name = CString(section);
                if (string.IsNullOrEmpty(name) || name.Equals("all", StringComparison.OrdinalIgnoreCase) || name.Equals("everything", StringComparison.OrdinalIgnoreCase))
                    sections = GarnetInfoMetrics.DefaultInfo;
                else if (Enum.TryParse<InfoMetricsType>(name, ignoreCase: true, out var parsed))
                    sections = [parsed];
                else
                    sections = [];

                var data = new ServerInfoData();
                if (sections.Length > 0)
                {
                    string text;
                    using (context?.EnterStore() ?? default)
                        text = new GarnetInfoMetrics().GetRespInfo(sections, context?.Invocation?.Session.activeDbId ?? 0, host.StoreWrapper);

                    foreach (var line in text.Split('\n'))
                    {
                        var trimmed = line.TrimEnd('\r');
                        if (trimmed.Length == 0 || trimmed[0] == '#')
                            continue;
                        var separator = trimmed.IndexOf(':');
                        if (separator > 0)
                            data.Fields[trimmed[..separator]] = trimmed[(separator + 1)..];
                    }
                }

                AddCompatibilityFields(host, data);
                data.Handle = GCHandle.Alloc(data);
                return GCHandle.ToIntPtr(data.Handle);
            }
            catch (Exception ex)
            {
                host.Logger?.LogWarning(ex, "GetServerInfo failed");
                return 0;
            }
        }

        /// <summary>Fields modules commonly read under their Valkey names.</summary>
        static void AddCompatibilityFields(NativeModuleHost host, ServerInfoData data)
        {
            var options = host.StoreWrapper.serverOptions;
            _ = data.Fields.TryAdd("redis_version", "7.2.4");
            _ = data.Fields.TryAdd("valkey_version", NativeModuleHost.ReportedValkeyVersion);
            _ = data.Fields.TryAdd("server_name", "garnet");
            _ = data.Fields.TryAdd("role", host.StoreWrapper.clusterProvider != null && host.StoreWrapper.clusterProvider.IsReplica() ? "slave" : "master");
            _ = data.Fields.TryAdd("cluster_enabled", options.EnableCluster ? "1" : "0");
            _ = data.Fields.TryAdd("maxmemory", "0");
            _ = data.Fields.TryAdd("aof_enabled", options.EnableAOF ? "1" : "0");
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void FreeServerInfo(nint ctx, nint dataPointer)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data == null)
                return;
            foreach (var s in data.CStrings)
                NativeMemory.Free((void*)s);
            data.CStrings.Clear();
            data.Handle.Free();
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* ServerInfoGetField(nint ctx, nint dataPointer, byte* field)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data == null || !data.Fields.TryGetValue(CString(field) ?? string.Empty, out var value))
                return null;
            var bytes = Encoding.UTF8.GetBytes(value);
            var context = Context(ctx);
            return context != null ? context.CreateString(bytes) : NativeString.Create(bytes);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static byte* ServerInfoGetFieldC(nint dataPointer, byte* field)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data == null || !data.Fields.TryGetValue(CString(field) ?? string.Empty, out var value))
                return null;

            var bytes = Encoding.UTF8.GetBytes(value);
            var native = (byte*)NativeMemory.Alloc((nuint)bytes.Length + 1);
            bytes.CopyTo(new Span<byte>(native, bytes.Length));
            native[bytes.Length] = 0;
            data.CStrings.Add((nint)native);
            return native;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static long ServerInfoGetFieldSigned(nint dataPointer, byte* field, int* outErr)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data != null && data.Fields.TryGetValue(CString(field) ?? string.Empty, out var value) &&
                long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number))
            {
                if (outErr != null) *outErr = OK;
                return number;
            }
            if (outErr != null) *outErr = ERR;
            return 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong ServerInfoGetFieldUnsigned(nint dataPointer, byte* field, int* outErr)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data != null && data.Fields.TryGetValue(CString(field) ?? string.Empty, out var value) &&
                ulong.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number))
            {
                if (outErr != null) *outErr = OK;
                return number;
            }
            if (outErr != null) *outErr = ERR;
            return 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static double ServerInfoGetFieldDouble(nint dataPointer, byte* field, int* outErr)
        {
            var data = ServerInfoData.FromPointer(dataPointer);
            if (data != null && data.Fields.TryGetValue(CString(field) ?? string.Empty, out var value) &&
                double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number))
            {
                if (outErr != null) *outErr = OK;
                return number;
            }
            if (outErr != null) *outErr = ERR;
            return 0;
        }

        #endregion

        #region Digest

        /// <summary>
        /// The <c>ValkeyModuleDigest</c> a type's digest callback feeds: an order-sensitive digest of each sequence of
        /// elements, combined order-insensitively across sequences, as in Valkey.
        /// </summary>
        internal sealed class NativeModuleDigest : IDisposable
        {
            public readonly byte[] Ordered = new byte[20];
            public readonly byte[] Unordered = new byte[20];
            public byte[] KeyName;
            public NativeString* KeyNameString;
            GCHandle handle;

            public NativeModuleDigest(byte[] keyName)
            {
                KeyName = keyName;
                handle = GCHandle.Alloc(this);
            }

            public nint Pointer => GCHandle.ToIntPtr(handle);

            public static NativeModuleDigest FromPointer(nint pointer)
                => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeModuleDigest;

            /// <summary>Mix an element into the current sequence: digest = SHA1(digest xor SHA1(element)).</summary>
            public void Add(ReadOnlySpan<byte> element)
            {
                Span<byte> hash = stackalloc byte[20];
                _ = SHA1.HashData(element, hash);
                for (var i = 0; i < 20; i++)
                    Ordered[i] ^= hash[i];
                _ = SHA1.HashData(Ordered, hash);
                hash.CopyTo(Ordered);
            }

            /// <summary>Close the current sequence: its digest is xor-ed into the result.</summary>
            public void EndSequence()
            {
                for (var i = 0; i < 20; i++)
                    Unordered[i] ^= Ordered[i];
                Array.Clear(Ordered);
            }

            public void Dispose()
            {
                if (KeyNameString != null)
                {
                    NativeString.Release(KeyNameString);
                    KeyNameString = null;
                }
                if (handle.IsAllocated)
                    handle.Free();
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void DigestAddStringBuffer(nint md, byte* element, nuint length)
            => NativeModuleDigest.FromPointer(md)?.Add(new ReadOnlySpan<byte>(element, checked((int)length)));

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void DigestAddLongLong(nint md, long value)
        {
            Span<byte> buffer = stackalloc byte[24];
            _ = System.Buffers.Text.Utf8Formatter.TryFormat(value, buffer, out var written);
            NativeModuleDigest.FromPointer(md)?.Add(buffer[..written]);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void DigestEndSequence(nint md) => NativeModuleDigest.FromPointer(md)?.EndSequence();

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* GetKeyNameFromDigest(nint md)
        {
            var digest = NativeModuleDigest.FromPointer(md);
            if (digest?.KeyName == null)
                return null;
            return digest.KeyNameString != null ? digest.KeyNameString : (digest.KeyNameString = NativeString.Create(digest.KeyName));
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetDbIdFromDigest(nint md) => 0;

        /// <summary>
        /// The digest of a module value, as a type's digest callback computes it (40 hex characters), or null when the
        /// type has no digest callback. The caller holds the module's execution lock.
        /// </summary>
        internal static string ComputeDigest(NativeModuleType type, nint value, byte[] keyName)
        {
            if (type.Methods.Digest == 0 || value == 0)
                return null;

            var digest = new NativeModuleDigest(keyName);
            try
            {
                ((delegate* unmanaged[Cdecl]<nint, nint, void>)type.Methods.Digest)(digest.Pointer, value);
                digest.EndSequence();
                return Convert.ToHexString(digest.Unordered).ToLowerInvariant();
            }
            finally
            {
                digest.Dispose();
            }
        }

        #endregion

        #region Scans

        /// <summary>A <c>ValkeyModuleScanCursor</c>.</summary>
        sealed class NativeScanCursor
        {
            public long Cursor;
            public bool Done;
            public GCHandle Handle;

            public static NativeScanCursor FromPointer(nint pointer)
                => pointer == 0 ? null : GCHandle.FromIntPtr(pointer).Target as NativeScanCursor;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static nint ScanCursorCreate()
        {
            var cursor = new NativeScanCursor();
            cursor.Handle = GCHandle.Alloc(cursor);
            return GCHandle.ToIntPtr(cursor.Handle);
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ScanCursorRestart(nint pointer)
        {
            var cursor = NativeScanCursor.FromPointer(pointer);
            if (cursor != null)
            {
                cursor.Cursor = 0;
                cursor.Done = false;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static void ScanCursorDestroy(nint pointer) => NativeScanCursor.FromPointer(pointer)?.Handle.Free();

        const int ScanBatch = 64;

        /// <summary>
        /// One step of a keyspace scan: the callback is called for a batch of keys, each opened for reading (and so
        /// locked, like any key the invocation reads, until the invocation ends). Returns 1 while there is more to scan.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int Scan(nint ctx, nint cursorPointer, nint callback, nint privdata)
        {
            var context = Context(ctx);
            var cursor = NativeScanCursor.FromPointer(cursorPointer);
            if (context?.Invocation == null || cursor == null || callback == 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }
            if (cursor.Done)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return 0;
            }
            if (context.Failure != null)
                return 0;

            var keys = new List<byte[]>();
            long next;
            try
            {
                using (context.EnterStore())
                    context.Invocation.Scan(Literal("*"u8), cursor.Cursor, ScanBatch, default, keys, out next);
            }
            catch (Exception ex)
            {
                Fail(context, ex);
                NativeModuleHost.SetErrno(Vm.EBUSY);
                return 0;
            }

            cursor.Cursor = next;
            cursor.Done = next == 0;

            var function = (delegate* unmanaged[Cdecl]<nint, NativeString*, nint, nint, void>)callback;
            foreach (var key in keys)
            {
                var name = NativeString.Create(key);
                NativeModuleKey handle = null;
                try
                {
                    // A key that went away since the scan saw it is skipped; a key that cannot be locked ends the scan.
                    handle = OpenKeyCore(context, name, Vm.Read);
                    if (context.Failure != null)
                        break;
                    if (handle == null)
                        continue;
                    function(ctx, name, handle.Pointer, privdata);
                }
                finally
                {
                    if (handle != null && !handle.Closed)
                        handle.Close(fromContext: false);
                    NativeString.Release(name);
                }
                if (context.Failure != null)
                    break;
            }

            return cursor.Done || context.Failure != null ? 0 : 1;
        }

        /// <summary>The elements of a flat RESP array of bulk strings.</summary>
        static List<byte[]> ReadBulkArray(DynamicReply reply)
        {
            var elements = new List<byte[]>();
            var resp = reply.Resp;
            if (resp.Length == 0 || resp[0] != (byte)'*')
                return elements;

            fixed (byte* start = resp)
            {
                var ptr = start;
                var end = start + resp.Length;
                if (!RespReadUtils.TryReadUnsignedArrayLength(out var count, ref ptr, end))
                    return elements;
                for (var i = 0; i < count; i++)
                {
                    if (!RespReadUtils.TryReadByteArrayWithLengthHeader(out var element, ref ptr, end))
                        break;
                    elements.Add(element);
                }
            }
            return elements;
        }

        /// <summary>
        /// Scan the elements of a hash (field, value), a set (member, NULL) or a sorted set (member, score). All the
        /// elements are delivered in one step, so the call returns 0.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int ScanKey(nint keyPointer, nint cursorPointer, nint callback, nint privdata)
        {
            var key = NativeModuleKey.FromPointer(keyPointer);
            var cursor = NativeScanCursor.FromPointer(cursorPointer);
            if (!Usable(key, forWrite: false) || cursor == null || callback == 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return 0;
            }
            if (cursor.Done)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return 0;
            }

            try
            {
                List<byte[]> elements;
                int stride;
                switch (ResolveType(key))
                {
                    case Vm.KeyTypeHash:
                        elements = ReadBulkArray(InternalCall(key.Context, "HGETALL"u8, key.Slice));
                        stride = 2;
                        break;
                    case Vm.KeyTypeSet:
                        elements = ReadBulkArray(InternalCall(key.Context, "SMEMBERS"u8, key.Slice));
                        stride = 1;
                        break;
                    case Vm.KeyTypeZset:
                        elements = ReadBulkArray(InternalCall(key.Context, "ZRANGE"u8, key.Slice, Literal("0"u8), Literal("-1"u8), Literal("WITHSCORES"u8)));
                        stride = 2;
                        break;
                    default:
                        NativeModuleHost.SetErrno(Vm.EINVAL);
                        return 0;
                }

                cursor.Done = true;
                var function = (delegate* unmanaged[Cdecl]<nint, NativeString*, NativeString*, nint, void>)callback;
                for (var i = 0; i + stride <= elements.Count; i += stride)
                {
                    var field = NativeString.Create(elements[i]);
                    var value = stride == 2 ? NativeString.Create(elements[i + 1]) : null;
                    try
                    {
                        function(keyPointer, field, value, privdata);
                    }
                    finally
                    {
                        NativeString.Release(field);
                        NativeString.Release(value);
                    }
                }
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                NativeModuleHost.SetErrno(Vm.EBUSY);
            }

            return 0;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static ulong DbSize(nint ctx)
        {
            var context = Context(ctx);
            if (context?.Invocation == null || context.Failure != null)
                return 0;

            try
            {
                using (context.EnterStore())
                    return (ulong)Math.Max(0, context.Invocation.ScanDbSize());
            }
            catch (Exception ex)
            {
                Fail(context, ex);
                return 0;
            }
        }

        /// <summary>A key of the database chosen at random among those a scan step returns, or NULL when it is empty.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static NativeString* RandomKey(nint ctx)
        {
            var context = Context(ctx);
            if (context?.Invocation == null || context.Failure != null)
                return null;

            try
            {
                var keys = new List<byte[]>();
                using (context.EnterStore())
                    context.Invocation.Scan(Literal("*"u8), 0, ScanBatch, default, keys, out _);
                return keys.Count == 0 ? null : context.CreateString(keys[Random.Shared.Next(keys.Count)]);
            }
            catch (Exception ex)
            {
                Fail(context, ex);
                return null;
            }
        }

        #endregion

        #region Work for the main thread

        /// <summary>
        /// Run a function once on the module's main thread. Callable from any thread: the function is queued behind
        /// what the module's thread already has to do.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int EventLoopAddOneShot(nint function, nint userData)
        {
            if (function == 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            var module = NativeModuleHost.ResolveCurrentModule(function);
            if (module == null)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return ERR;
            }

            return module.Host.PostCallback(module, "MODULE.EVENTLOOP", _ => ((delegate* unmanaged[Cdecl]<nint, void>)function)(userData)) ? OK : ERR;
        }

        /// <summary>Latency samples are accepted and not recorded.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int BlockedClientMeasureTimeStart(nint blockedClient) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int BlockedClientMeasureTimeEnd(nint blockedClient) => OK;

        #endregion

        #region Publish, command keys, eviction hints

        static int Publish(nint ctx, NativeString* channel, NativeString* message, ReadOnlySpan<byte> command)
        {
            var context = Context(ctx);
            if (context == null || channel == null || message == null)
                return 0;

            try
            {
                // Inside an invocation the message is published like a client's PUBLISH (and forwarded in a cluster)
                if (context.Invocation != null && context.Failure == null)
                {
                    var reply = InternalCall(context, command, Slice(channel), Slice(message));
                    return reply.TryGetInteger(out var receivers) ? (int)receivers : 0;
                }

                var broker = context.Module.Host.StoreWrapper.subscribeBroker;
                return broker == null ? 0 : broker.PublishNow(Slice(channel), Slice(message));
            }
            catch (Exception ex)
            {
                context.Module.Host.Logger?.LogWarning(ex, "PublishMessage failed in module {module}", context.Module.Name);
                return 0;
            }
        }

        /// <summary>Publish a message to the subscribers of a channel. Returns the number of clients that received it on this node.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int PublishMessage(nint ctx, NativeString* channel, NativeString* message) => Publish(ctx, channel, message, "PUBLISH"u8);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int PublishMessageShard(nint ctx, NativeString* channel, NativeString* message) => Publish(ctx, channel, message, "SPUBLISH"u8);

        static int* CommandKeys(nint ctx, NativeString** argv, int argc, int* numKeys, int** outFlags)
        {
            if (numKeys != null)
                *numKeys = 0;
            if (outFlags != null)
                *outFlags = null;
            if (argv == null || argc < 1 || numKeys == null)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return null;
            }

            var name = argv[0]->Span;
            Span<byte> upper = stackalloc byte[Math.Min(name.Length, 128)];
            if (name.Length > upper.Length)
            {
                NativeModuleHost.SetErrno(Vm.ENOENT);
                return null;
            }
            name.CopyTo(upper);
            AsciiUtils.ToUpperInPlace(upper);

            SimpleRespKeySpec[] specs = null;
            var isSubCommand = false;
            RespCommand cmd;
            fixed (byte* namePtr = upper)
                cmd = RespCommandHashLookup.Lookup(namePtr, upper.Length, out _, out _);

            if (cmd != RespCommand.NONE)
            {
                if (RespCommandsInfo.TryGetSimpleRespCommandInfo(cmd.NormalizeForACLs(), out var simple))
                {
                    specs = simple.KeySpecs;
                    isSubCommand = simple.IsSubCommand;
                }
            }
            else
            {
                var host = Context(ctx)?.Module.Host ?? NativeModuleHost.ResolveCurrentModule(0)?.Host;
                if (host == null || !host.StoreWrapper.customCommandManager.Dynamic.TryGet(Encoding.ASCII.GetString(upper), out var descriptor))
                {
                    NativeModuleHost.SetErrno(Vm.ENOENT);
                    return null;
                }
                specs = descriptor.KeySpecs;
            }

            var positions = new List<(int Position, int Flags)>();
            if (specs != null && argc > 1)
            {
                SessionParseState state = default;
                state.Initialize(argc - 1);
                for (var i = 1; i < argc; i++)
                    state.SetArgument(i - 1, Slice(argv[i]));

                foreach (var spec in specs)
                {
                    if (!state.TryGetKeySearchArgsFromSimpleKeySpec(spec, isSubCommand, out var search))
                        continue;
                    for (var i = search.firstIdx; i <= search.lastIdx && i < state.Count; i += Math.Max(1, search.step))
                        positions.Add((i + 1, (int)spec.Flags));
                }
            }

            if (positions.Count == 0)
            {
                NativeModuleHost.SetErrno(Vm.EINVAL);
                return null;
            }

            // Allocated with malloc: the module frees the arrays with ValkeyModule_Free
            var result = (int*)NativeMemory.Alloc((nuint)(positions.Count * sizeof(int)));
            var flags = outFlags != null ? (int*)NativeMemory.Alloc((nuint)(positions.Count * sizeof(int))) : null;
            for (var i = 0; i < positions.Count; i++)
            {
                result[i] = positions[i].Position;
                if (flags != null)
                    flags[i] = ConvertToModuleKeyFlags((KeySpecificationFlags)positions[i].Flags);
            }
            if (outFlags != null)
                *outFlags = flags;
            *numKeys = positions.Count;
            return result;
        }

        static int ConvertToModuleKeyFlags(KeySpecificationFlags flags)
        {
            var result = 0;
            if ((flags & KeySpecificationFlags.RO) != 0) result |= 1 << 0;
            if ((flags & KeySpecificationFlags.RW) != 0) result |= 1 << 1;
            if ((flags & KeySpecificationFlags.OW) != 0) result |= 1 << 2;
            if ((flags & KeySpecificationFlags.RM) != 0) result |= 1 << 3;
            if ((flags & KeySpecificationFlags.Access) != 0) result |= 1 << 4;
            if ((flags & KeySpecificationFlags.Update) != 0) result |= 1 << 5;
            if ((flags & KeySpecificationFlags.Insert) != 0) result |= 1 << 6;
            if ((flags & KeySpecificationFlags.Delete) != 0) result |= 1 << 7;
            return result;
        }

        /// <summary>
        /// The positions, in argv, of the keys of a command (argv[0] is the command name): an array the module frees
        /// with ValkeyModule_Free. NULL with errno ENOENT for an unknown command, EINVAL for a command without keys.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int* GetCommandKeys(nint ctx, NativeString** argv, int argc, int* numKeys) => CommandKeys(ctx, argv, argc, numKeys, null);

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int* GetCommandKeysWithFlags(nint ctx, NativeString** argv, int argc, int* numKeys, int** outFlags) => CommandKeys(ctx, argv, argc, numKeys, outFlags);

        /// <summary>Garnet keeps no per-key idle time or access frequency: the value is reported as unknown (-1).</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetLRU(nint keyPointer, long* idle)
        {
            if (idle != null)
                *idle = -1;
            return NativeModuleKey.FromPointer(keyPointer) != null ? OK : ERR;
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int GetLFU(nint keyPointer, long* frequency)
        {
            if (frequency != null)
                *frequency = -1;
            return NativeModuleKey.FromPointer(keyPointer) != null ? OK : ERR;
        }

        #endregion

        #region Memory accounting and shared buffers

        /// <summary>Memory a module holds outside the allocator API; accepted, and not part of Garnet's accounting.</summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int IncrExternalMemory(nuint bytes) => OK;

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int DecrExternalMemory(nuint bytes) => OK;

        /// <summary>
        /// Valkey replaces the value of an existing hash field with a reference to a buffer the module owns, to keep
        /// one copy of the bytes instead of two. Garnet's store owns its values (they move between memory and disk),
        /// so no reference is kept: the field, which must exist, is given the buffer's bytes if it does not already
        /// hold them, and it is never reported as sharing the module's buffer. As in Valkey, no keyspace event is
        /// raised.
        /// </summary>
        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int HashSetStringRef(nint keyPointer, NativeString* field, byte* buffer, nuint length)
        {
            var key = NativeModuleKey.FromPointer(keyPointer);
            if (!Usable(key, forWrite: true) || field == null || buffer == null)
                return ERR;

            try
            {
                if (ResolveType(key) != Vm.KeyTypeHash)
                    return ERR;

                var session = key.Context.Invocation.Session;
                var fieldSlice = Slice(field);
                var value = PinnedSpanByte.FromPinnedPointer(buffer, checked((int)length));
                using (key.Context.EnterStore())
                {
                    // The field must exist
                    if (session.transactionalGarnetApi.HashGet(key.Slice, fieldSlice, out var current) != GarnetStatus.OK || current.ToPointer() == null)
                        return ERR;

                    // The usual case: the module shares the bytes the field already holds. Nothing changes.
                    if (current.ReadOnlySpan.SequenceEqual(value.ReadOnlySpan))
                        return OK;

                    _ = session.transactionalGarnetApi.HashSet(key.Slice, fieldSlice, value, out _);
                }

                key.Context.Invocation.MarkDirty();
                return OK;
            }
            catch (Exception ex)
            {
                Fail(key.Context, ex);
                return ERR;
            }
        }

        [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
        public static int HashHasStringRef(nint keyPointer, NativeString* field) => 0;

        #endregion
    }
}