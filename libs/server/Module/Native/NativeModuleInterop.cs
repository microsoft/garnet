// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Runtime.InteropServices;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// A <c>ValkeyModuleString</c>. The layout is shared with the native shim (GmsString), which reads the pointer and
    /// length directly. The bytes are always NUL-terminated, as Valkey's are, and by default live right after the header.
    /// </summary>
    [StructLayout(LayoutKind.Sequential)]
    internal unsafe struct NativeString
    {
        public byte* Ptr;
        public nuint Len;
        public int RefCount;
        public uint Flags;

        /// <summary>The bytes were reallocated out of line (after an append) and are freed separately.</summary>
        public const uint OutOfLine = 1;

        public readonly ReadOnlySpan<byte> Span => new(Ptr, checked((int)Len));

        public static NativeString* Create(ReadOnlySpan<byte> data)
        {
            var s = (NativeString*)NativeMemory.Alloc((nuint)(sizeof(NativeString) + data.Length + 1));
            s->Ptr = (byte*)(s + 1);
            s->Len = (nuint)data.Length;
            s->RefCount = 1;
            s->Flags = 0;
            data.CopyTo(new Span<byte>(s->Ptr, data.Length));
            s->Ptr[data.Length] = 0;
            return s;
        }

        public static NativeString* Create(byte* data, nuint length)
            => Create(new ReadOnlySpan<byte>(data, checked((int)length)));

        public static void Retain(NativeString* s) => s->RefCount++;

        public static void Release(NativeString* s)
        {
            if (s == null || --s->RefCount > 0)
                return;
            if ((s->Flags & OutOfLine) != 0)
                NativeMemory.Free(s->Ptr);
            NativeMemory.Free(s);
        }

        public static void Append(NativeString* s, ReadOnlySpan<byte> data)
        {
            var newLength = (int)s->Len + data.Length;
            var buffer = (byte*)NativeMemory.Alloc((nuint)newLength + 1);
            new ReadOnlySpan<byte>(s->Ptr, (int)s->Len).CopyTo(new Span<byte>(buffer, newLength));
            data.CopyTo(new Span<byte>(buffer + (int)s->Len, data.Length));
            buffer[newLength] = 0;
            if ((s->Flags & OutOfLine) != 0)
                NativeMemory.Free(s->Ptr);
            s->Ptr = buffer;
            s->Len = (nuint)newLength;
            s->Flags |= OutOfLine;
        }
    }

    /// <summary>
    /// A <c>ValkeyModuleCtx</c>. The module API header reads the first pointer-sized field as the GetApi function;
    /// the second identifies the managed context.
    /// </summary>
    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeCtx
    {
        public nint GetApi;
        public nint Handle;
    }

    /// <summary>
    /// <c>ValkeyModuleTypeMethods</c>, as declared by valkeymodule.h. Fields past the version a module declares are not
    /// read.
    /// </summary>
    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeTypeMethods
    {
        public ulong Version;
        public nint RdbLoad;
        public nint RdbSave;
        public nint AofRewrite;
        public nint MemUsage;
        public nint Digest;
        public nint Free;
        // version 2
        public nint AuxLoad;
        public nint AuxSave;
        public int AuxSaveTriggers;
        // version 3
        public nint FreeEffort;
        public nint Unlink;
        public nint Copy;
        public nint Defrag;
        // version 4
        public nint MemUsage2;
        public nint FreeEffort2;
        public nint Unlink2;
        public nint Copy2;
        // version 5
        public nint AuxSave2;
    }

    /// <summary>
    /// One node of a <c>ValkeyModuleCallReply</c> tree. A top-level reply owns one native block that holds every node,
    /// the element pointer arrays and a copy of the RESP protocol bytes; nested nodes point into it.
    /// </summary>
    [StructLayout(LayoutKind.Sequential)]
    internal unsafe struct NativeReply
    {
        public int Type;
        public int IsRoot;
        public long Integer;
        public double Double;
        public byte* Str;
        public nuint StrLen;
        public NativeReply** Elements;
        public nuint Count;
        public byte* Proto;
        public nuint ProtoLen;
        public NativeReply* Attribute;

        /// <summary>The native block that holds the whole tree (set on the root).</summary>
        public void* Block;
    }

    /// <summary>Constants of valkeymodule.h used by the host.</summary>
    internal static class Vm
    {
        public const int OK = 0;
        public const int ERR = 1;

        public const int Read = 1 << 0;
        public const int Write = 1 << 1;
        public const int OpenKeyAll = Read | Write | (1 << 16) | (1 << 17) | (1 << 18) | (1 << 19) | (1 << 20);

        public const int ListHead = 0;
        public const int ListTail = 1;

        public const int KeyTypeEmpty = 0;
        public const int KeyTypeString = 1;
        public const int KeyTypeList = 2;
        public const int KeyTypeHash = 3;
        public const int KeyTypeSet = 4;
        public const int KeyTypeZset = 5;
        public const int KeyTypeModule = 6;
        public const int KeyTypeStream = 7;

        public const int ReplyUnknown = -1;
        public const int ReplyString = 0;
        public const int ReplyError = 1;
        public const int ReplyInteger = 2;
        public const int ReplyArray = 3;
        public const int ReplyNull = 4;
        public const int ReplyMap = 5;
        public const int ReplySet = 6;
        public const int ReplyBool = 7;
        public const int ReplyDouble = 8;
        public const int ReplyBigNumber = 9;
        public const int ReplyVerbatimString = 10;
        public const int ReplyAttribute = 11;

        public const long PostponedLen = -1;
        public const long NoExpire = -1;

        public const int ZaddXX = 1 << 0;
        public const int ZaddNX = 1 << 1;
        public const int ZaddAdded = 1 << 2;
        public const int ZaddUpdated = 1 << 3;
        public const int ZaddNop = 1 << 4;
        public const int ZaddGT = 1 << 5;
        public const int ZaddLT = 1 << 6;

        public const int HashNX = 1 << 0;
        public const int HashXX = 1 << 1;
        public const int HashCFields = 1 << 2;
        public const int HashExists = 1 << 3;
        public const int HashCountAll = 1 << 4;

        public const int CtxFlagsLua = 1 << 0;
        public const int CtxFlagsMulti = 1 << 1;
        public const int CtxFlagsPrimary = 1 << 2;
        public const int CtxFlagsReplica = 1 << 3;
        public const int CtxFlagsReadOnly = 1 << 4;
        public const int CtxFlagsCluster = 1 << 5;
        public const int CtxFlagsAof = 1 << 6;
        public const int CtxFlagsLoading = 1 << 13;
        public const int CtxFlagsDenyBlocking = 1 << 21;
        public const int CtxFlagsResp3 = 1 << 22;
        public const int CtxFlagsServerStartup = 1 << 24;
        public const int CtxFlagsAll = (1 << 25) - 1;

        public const int AuxBeforeRdb = 1 << 0;
        public const int AuxAfterRdb = 1 << 1;

        public const int OptionsAll = (1 << 6) - 1;

        public const int TypeMethodVersion = 5;
        public const int ApiVersion1 = 1;

        // Configuration parameter flags
        public const uint ConfigImmutable = 1 << 0;
        public const uint ConfigSensitive = 1 << 1;
        public const uint ConfigHidden = 1 << 4;
        public const uint ConfigProtected = 1 << 5;
        public const uint ConfigDenyLoading = 1 << 6;
        public const uint ConfigMemory = 1 << 7;
        public const uint ConfigBitFlags = 1 << 8;

        // Keyspace notification classes
        public const int NotifyGeneric = 1 << 2;
        public const int NotifyString = 1 << 3;
        public const int NotifyList = 1 << 4;
        public const int NotifySet = 1 << 5;
        public const int NotifyHash = 1 << 6;
        public const int NotifyZset = 1 << 7;
        public const int NotifyExpired = 1 << 8;
        public const int NotifyEvicted = 1 << 9;
        public const int NotifyStream = 1 << 10;
        public const int NotifyKeyMiss = 1 << 11;
        public const int NotifyLoaded = 1 << 12;
        public const int NotifyModule = 1 << 13;
        public const int NotifyNew = 1 << 14;
        public const int NotifyAll = NotifyGeneric | NotifyString | NotifyList | NotifySet | NotifyHash | NotifyZset | NotifyExpired | NotifyEvicted | NotifyStream | NotifyModule;

        // Server events
        public const ulong EventReplicationRoleChanged = 0;
        public const ulong EventPersistence = 1;
        public const ulong EventFlushDb = 2;
        public const ulong EventLoading = 3;
        public const ulong EventClientChange = 4;
        public const ulong EventShutdown = 5;
        public const ulong EventReplicaChange = 6;
        public const ulong EventPrimaryLinkChange = 7;
        public const ulong EventCronLoop = 8;
        public const ulong EventModuleChange = 9;
        public const ulong EventLoadingProgress = 10;
        public const ulong EventSwapDb = 11;
        public const ulong EventForkChild = 13;
        public const ulong EventReplAsyncLoad = 14;
        public const ulong EventEventLoop = 15;
        public const ulong EventConfig = 16;
        public const ulong EventKey = 17;

        public const int CtxFlagsReplicated = 1 << 12;
        public const int CtxFlagsReplicaIsOnline = 1 << 17;

        public const int AuthHandled = 0;
        public const int AuthNotHandled = 1;

        // Cluster node flags
        public const int NodeMyself = 1 << 0;
        public const int NodePrimary = 1 << 1;
        public const int NodeReplica = 1 << 2;
        public const int NodePFail = 1 << 3;
        public const int NodeFail = 1 << 4;
        public const int NodeIdLength = 40;

        // errno values (Linux)
        public const int EACCES = 13;
        public const int EEXIST = 17;
        public const int EALREADY = 114;
        public const int ETIMEDOUT = 110;
        public const int ENOSYS = 38;
        public const int EPERM = 1;
        public const int ENOENT = 2;
        public const int EBADF = 9;
        public const int EAGAIN = 11;
        public const int EBUSY = 16;
        public const int EINVAL = 22;
        public const int ERANGE = 34;
        public const int EDOM = 33;
        public const int EROFS = 30;
        public const int ENETDOWN = 100;
        public const int ENOTSUP = 95;
    }
}