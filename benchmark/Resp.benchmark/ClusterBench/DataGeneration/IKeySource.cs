// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Owns slot and prefix selection without retaining worker-local random or distribution state.
    /// </summary>
    public interface IKeySource
    {
        /// <summary>Representative prefix for reporting and legacy keyspace validation.</summary>
        string KeyPrefix { get; }

        /// <summary>Creates a workload key or enumerates the load domain using an explicit index.</summary>
        /// <param name="rng">Caller-owned randomness, required when no index is supplied.</param>
        /// <param name="keyIndex">Source-local key ordinal, or a negative value for random selection.</param>
        string CreateKey(Random rng, int keyIndex = -1);
    }
}