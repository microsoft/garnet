// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using Garnet.common;
using Garnet.server;
using Tsavorite.core;

namespace Garnet
{
    /// <summary>
    /// A sample dynamic procedure: sums the integer values of the given keys. Unlike <see cref="Sum"/> (a
    /// <see cref="CustomProcedure"/>, which reads each key atomically but not the set of keys), each key is locked in
    /// shared mode when it is read and stays locked until the procedure ends, so the sum is a consistent snapshot.
    /// No key needs to be declared: keys are locked as the procedure touches them.
    /// </summary>
    sealed class DynamicSum : CustomDynamicProcedure
    {
        /// <inheritdoc />
        public override DynamicProcedureOptions Options => new() { Mode = DynamicMode.Keyed };

        /// <inheritdoc />
        public override bool Execute<TGarnetApi>(TGarnetApi api, DynamicProcedureContext ctx, ref CustomProcedureInput input, ref MemoryResult<byte> output)
        {
            var offset = 0;
            var sum = 0L;
            PinnedSpanByte key;

            while ((key = GetNextArg(ref input, ref offset)).Length > 0)
            {
                if (api.GET(key, out var value) == GarnetStatus.OK && long.TryParse(value.ReadOnlySpan, out var number))
                    sum += number;
            }

            WriteSimpleString(ref output, sum.ToString());
            return true;
        }
    }
}
