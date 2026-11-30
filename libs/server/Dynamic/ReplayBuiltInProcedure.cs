// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Garnet.common;
using Tsavorite.core;

namespace Garnet.server
{
    /// <summary>
    /// Internal procedure used at replay for a built-in command that an invocation propagated explicitly: its
    /// arguments are the command name followed by the command's arguments, and its body is one Call.
    /// </summary>
    internal sealed class ReplayBuiltInProcedure : CustomDynamicProcedure
    {
        internal static readonly DynamicProcedureDescriptor Descriptor = new(-1, "__REPLAY_BUILTIN", static () => new ReplayBuiltInProcedure(),
            DynamicMode.Keyed, null, reRunnable: false, DynamicPropagation.Effects, commandInfo: null, registeredAfterStart: false);

        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var count = input.parseState.Count;
            if (count == 0)
                return false;

            var name = input.parseState.GetArgSliceByRef(0);
            var args = new PinnedSpanByte[count - 1];
            for (var i = 1; i < count; i++)
                args[i - 1] = input.parseState.GetArgSliceByRef(i);

            var reply = ctx.Call(name.ReadOnlySpan, args);
            if (reply.IsError)
                throw new GarnetException($"replayed command '{System.Text.Encoding.ASCII.GetString(name.ReadOnlySpan)}' failed: {reply.ErrorMessage}");
            return true;
        }
    }
}
