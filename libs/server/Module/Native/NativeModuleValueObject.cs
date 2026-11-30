// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Garnet.common;
using Microsoft.Extensions.Logging;
using Tsavorite.core;

namespace Garnet.server.Module.Native
{
    /// <summary>
    /// The value of a native module data type: either a live native pointer (materialized), or the bytes its
    /// rdb_save produced (as read back from disk, a checkpoint or a replication stream), or both never.
    /// </summary>
    /// <remarks>
    /// <para><b>Sharing.</b> Garnet's store shallow-clones a value object when it copies a record (copy-update,
    /// copy-to-tail); every clone refers to the same <see cref="NativeModuleValue"/>, so the native value has one
    /// owner whatever the number of records that refer to it. It is freed, with the type's free callback on the
    /// module's owner thread, when no record refers to it any more (the garbage collector tells us).</para>
    /// <para><b>Lazy materialization.</b> A value read back from disk stays serialized until the module asks for it
    /// (on its owner thread). Generic commands (TYPE, DEL, EXPIRE, RENAME), eviction and re-flushing therefore run
    /// no module code.</para>
    /// <para><b>Serialization.</b> The store serializes values from flush and checkpoint threads. A materialized
    /// value is serialized by calling rdb_save under the module's execution lock, which the owner thread holds
    /// while module code runs, and never while a command frame holds the value for writing.</para>
    /// </remarks>
    internal sealed class NativeModuleValue
    {
        public readonly NativeModuleHost Host;
        public readonly string TypeName;
        public readonly int Encver;

        NativeModuleType type;
        nint pointer;
        byte[] serialized;
        long memoryPressure;

        /// <summary>Managed thread id of the frame that holds the value for writing, or 0.</summary>
        public volatile int WriteHolder;

        /// <summary>A live value created by the module.</summary>
        public NativeModuleValue(NativeModuleType type, nint pointer)
        {
            Host = type.Module.Host;
            this.type = type;
            TypeName = type.Name;
            Encver = type.Encver;
            this.pointer = pointer;
            TrackMemory();
        }

        /// <summary>A serialized value read from disk; its type is resolved when the module that owns it is loaded.</summary>
        public NativeModuleValue(NativeModuleHost host, string typeName, int encver, byte[] serialized)
        {
            Host = host;
            TypeName = typeName;
            Encver = encver;
            this.serialized = serialized;
        }

        public NativeModuleType Type => type ??= Host.FindType(TypeName);

        public bool IsMaterialized => Volatile.Read(ref pointer) != 0;

        /// <summary>Approximate memory the value occupies: what mem_usage reported, or its serialized size.</summary>
        public long ApproximateSize => memoryPressure > 0 ? memoryPressure : serialized?.Length ?? 0;

        void TrackMemory()
        {
            var size = Math.Max(64, type.MemUsage(pointer));
            memoryPressure = size;
            GC.AddMemoryPressure(size);
        }

        /// <summary>
        /// The live native value, materializing it with rdb_load if it is still serialized. Called on the module's
        /// owner thread with the execution lock held. Returns 0 if the type is not loaded or rdb_load fails.
        /// </summary>
        public nint GetPointer()
        {
            lock (this)
            {
                if (pointer != 0)
                    return pointer;

                var t = Type;
                if (t == null || serialized == null)
                    return 0;

                var loaded = t.Load(serialized, Encver);
                if (loaded == 0)
                {
                    Host.Logger?.LogError("Module type {type} failed to load a value", TypeName);
                    return 0;
                }

                pointer = loaded;
                serialized = null;
                TrackMemory();
                return pointer;
            }
        }

        /// <summary>Replace the native value, returning the old one (ModuleTypeReplaceValue).</summary>
        public nint Replace(NativeModuleType newType, nint newPointer)
        {
            lock (this)
            {
                var old = pointer;
                type = newType;
                pointer = newPointer;
                serialized = null;
                return old;
            }
        }

        /// <summary>
        /// The serialized form: the stored bytes if the value was never materialized, otherwise the output of
        /// rdb_save. May be called from any thread.
        /// </summary>
        public byte[] Serialize()
        {
            nint value;
            NativeModuleType t;
            lock (this)
            {
                if (pointer == 0)
                    return serialized ?? [];
                value = pointer;
                t = type;
            }

            var module = t.Module;
            if (module.Unloaded)
                return [];

            lock (module.ExecutionLock)
            {
                // A frame that holds the value for writing may be mutating it across host calls (during which it
                // gives up the execution lock): wait for it to finish, unless that frame is this very thread
                // (the store copying the record on behalf of the frame's own operation).
                var me = Environment.CurrentManagedThreadId;
                var waited = 0;
                while (WriteHolder != 0 && WriteHolder != me)
                {
                    if (!Monitor.Wait(module.ExecutionLock, 100) && (waited += 100) >= NativeModuleHost.SerializeWaitTimeoutMs)
                    {
                        // The holder is stuck inside a host call (possibly waiting for this very flush). Its native
                        // code is not running, so reading the value is memory-safe; the record is rewritten when the
                        // frame ends, which supersedes whatever is captured here.
                        Host.Logger?.LogWarning("Serializing a value of module type {type} while a command still holds it for writing", TypeName);
                        break;
                    }
                }

                return t.Save(value);
            }
        }

        public void WriteTo(BinaryWriter writer)
        {
            var bytes = Serialize();
            writer.Write(TypeName);
            writer.Write(Encver);
            writer.Write(bytes.Length);
            writer.Write(bytes);
        }

        public static NativeModuleValue ReadFrom(NativeModuleHost host, BinaryReader reader)
        {
            var typeName = reader.ReadString();
            var encver = reader.ReadInt32();
            var length = reader.ReadInt32();
            var bytes = reader.ReadBytes(length);
            if (bytes.Length != length)
                throw new GarnetException("Truncated native module value");
            return new NativeModuleValue(host, typeName, encver, bytes);
        }

        ~NativeModuleValue()
        {
            // No record refers to the value any more: free it on the module's owner thread.
            var value = pointer;
            if (value != 0 && type != null)
                type.Module.EnqueueFree(type, value, memoryPressure);
        }
    }

    /// <summary>
    /// The store object that holds a native module value. A record's object is cloned when the record is copied; all
    /// clones share the <see cref="NativeModuleValue"/>.
    /// </summary>
    internal sealed class NativeModuleValueObject : CustomObjectBase
    {
        internal readonly NativeModuleValue Value;

        public NativeModuleValueObject(NativeModuleValue value)
            : base(CustomCommandManager.NativeModuleObjectTypeId, heapMemorySize: 96 + value.ApproximateSize)
        {
            Value = value;
        }

        /// <inheritdoc />
        public override void SerializeObject(BinaryWriter writer) => Value.WriteTo(writer);

        /// <inheritdoc />
        public override CustomObjectBase CloneObject() => new NativeModuleValueObject(Value);

        /// <inheritdoc />
        public override void Dispose()
        {
            // The native value is shared between the clones of this object; it is freed when the last one is collected.
        }

        /// <inheritdoc />
        public override unsafe void Scan(long start, out List<byte[]> items, out long cursor, int count = 10, byte* pattern = default, int patternLength = 0, bool isNoValue = false)
        {
            cursor = 0;
            items = [];
        }
    }

    /// <summary>
    /// Factory of <see cref="NativeModuleValueObject"/>, registered at the object type id reserved for native module
    /// values. Values are created by modules (ModuleTypeSetValue), never by the store.
    /// </summary>
    internal sealed class NativeModuleValueFactory : CustomObjectFactory
    {
        readonly NativeModuleHost host;

        public NativeModuleValueFactory(NativeModuleHost host)
        {
            this.host = host;
        }

        public override CustomObjectBase Create(byte type)
            => throw new GarnetException("Native module values are created by their module");

        public override CustomObjectBase Deserialize(byte type, BinaryReader reader)
            => new NativeModuleValueObject(NativeModuleValue.ReadFrom(host, reader));
    }

    /// <summary>
    /// The internal object command a module frame uses to obtain a value for writing: a read-modify-write that changes
    /// nothing, but makes the store bring the record to the mutable region of the current version first (copying it,
    /// and capturing the previous version for an in-flight checkpoint, exactly as for any update) and then hands back
    /// the live object of that record.
    /// </summary>
    internal sealed class NativeModuleTouchFunctions : CustomObjectFunctions
    {
        [ThreadStatic]
        internal static IGarnetObject Captured;

        public override bool NeedInitialUpdate(scoped ReadOnlySpan<byte> key, ref ObjectInput input, ref RespMemoryWriter writer) => false;

        public override bool Updater(ReadOnlySpan<byte> key, ref ObjectInput input, IGarnetObject value, ref RespMemoryWriter writer, ref RMWInfo rmwInfo)
        {
            Captured = value;
            return true;
        }

        public override bool Reader(ReadOnlySpan<byte> key, ref ObjectInput input, IGarnetObject value, ref RespMemoryWriter writer, ref ReadInfo readInfo)
        {
            Captured = value;
            return true;
        }
    }
}
