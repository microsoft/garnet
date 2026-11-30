// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Text;
using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Base class of a dynamic procedure: a server-side procedure, invoked by name like any command, whose keys are
    /// locked as it runs. Each key the body touches through <c>api</c> or <c>ctx</c> is locked on first use (shared for
    /// reads, exclusive for writes) and held to the end of the invocation (strict two-phase locking).
    /// </summary>
    /// <remarks>
    /// The return value has <see cref="CustomProcedure"/> semantics: true sends <c>output</c> or <c>+OK</c>; false sends
    /// <c>output</c> or <c>-ERR Command failed.</c>
    /// An instance is cached per session and never used concurrently; state shared between sessions belongs in an
    /// affinity group (see <see cref="DynamicMode.Affine"/> and <see cref="IDynamicGroupState"/>).
    /// </remarks>
    public abstract class CustomDynamicProcedure : CustomProcedureBase
    {
        /// <summary>
        /// Options used when the procedure is registered with <c>REGISTERCS DYNAMIC</c>; server-side registration
        /// passes them explicitly.
        /// </summary>
        public virtual DynamicProcedureOptions Options => null;

        /// <summary>
        /// The procedure body.
        /// </summary>
        /// <param name="api">Typed keyspace API; every method locks its keys before it runs.</param>
        /// <param name="ctx">The invocation context: nested calls, explicit locks, posts.</param>
        /// <param name="input">The command arguments.</param>
        /// <param name="output">The RESP reply, if any.</param>
        public abstract bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
            where TGarnetApi : IDynamicGarnetApi;
    }

    /// <summary>
    /// The reply of a <see cref="DynamicProcedureContext.Call(ReadOnlySpan{byte}, PinnedSpanByte[])"/>, as RESP bytes.
    /// Valid until the next <c>Call</c> or the end of <c>Execute</c>.
    /// </summary>
    public readonly unsafe struct DynamicReply
    {
        readonly byte* ptr;
        readonly int length;

        internal DynamicReply(byte* ptr, int length)
        {
            this.ptr = ptr;
            this.length = length;
        }

        /// <summary>The raw RESP reply.</summary>
        public ReadOnlySpan<byte> Resp => new(ptr, length);

        /// <summary>The raw RESP reply as a pinned slice.</summary>
        public PinnedSpanByte RespSlice => PinnedSpanByte.FromPinnedPointer(ptr, length);

        /// <summary>True if the reply is a RESP error.</summary>
        public bool IsError => length > 0 && *ptr == (byte)'-';

        /// <summary>True if the reply is a RESP2 null bulk string / null array or a RESP3 null.</summary>
        public bool IsNull
        {
            get
            {
                var r = Resp;
                return r.SequenceEqual("$-1\r\n"u8) || r.SequenceEqual("*-1\r\n"u8) || r.SequenceEqual("_\r\n"u8);
            }
        }

        /// <summary>The error text (without the leading '-'), if the reply is an error.</summary>
        public string ErrorMessage => IsError ? Encoding.UTF8.GetString(Resp[1..]).TrimEnd('\r', '\n') : null;

        /// <summary>Reads an integer reply.</summary>
        public bool TryGetInteger(out long value)
        {
            value = 0;
            if (length < 4 || *ptr != (byte)':')
                return false;
            var p = ptr;
            return RespReadUtils.TryReadInt64(out value, ref p, ptr + length);
        }

        /// <summary>Reads a bulk string or simple string reply. The slice points into the reply.</summary>
        public bool TryGetString(out PinnedSpanByte value)
        {
            value = default;
            if (length == 0 || IsNull)
                return false;

            if (*ptr == (byte)'+')
            {
                var end = Resp.IndexOf("\r\n"u8);
                if (end < 0)
                    return false;
                value = PinnedSpanByte.FromPinnedPointer(ptr + 1, end - 1);
                return true;
            }

            if (*ptr == (byte)'$')
            {
                var p = ptr;
                byte* start = null;
                var len = 0;
                if (!RespReadUtils.TryReadPtrWithLengthHeader(ref start, ref len, ref p, ptr + length))
                    return false;
                value = PinnedSpanByte.FromPinnedPointer(start, len);
                return true;
            }

            return false;
        }

        /// <inheritdoc />
        public override string ToString() => Encoding.UTF8.GetString(Resp);
    }
}
