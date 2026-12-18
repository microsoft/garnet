// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Shared shard topology and key source, independent of provider-local connections and sampling.
    /// </summary>
    public class ShardInfo
    {
        IKeySource keySource;

        /// <summary>Primary node serving this shard.</summary>
        public NodeInfo Primary { get; }

        /// <summary>Replica nodes available for provider-local read routing.</summary>
        public IReadOnlyList<NodeInfo> Replicas { get; }

        /// <summary>
        /// Initial slot assignment. Each range is inclusive and remains unchanged during a workload.
        /// </summary>
        public IReadOnlyList<(int Start, int End)> InitialSlotRanges { get; }

        /// <summary>Key source shared by every provider targeting this shard.</summary>
        public IKeySource KeySource => keySource ?? throw new InvalidOperationException("The shard's key source has not been initialized.");

        /// <summary>Captures a shard's topology before its key source is initialized.</summary>
        /// <param name="primary">Primary node serving the shard.</param>
        /// <param name="initialSlotRanges">Initial inclusive slot ranges.</param>
        /// <param name="replicas">Replica nodes associated with the primary.</param>
        public ShardInfo(NodeInfo primary, IEnumerable<(int Start, int End)> initialSlotRanges, IEnumerable<NodeInfo> replicas)
        {
            ArgumentNullException.ThrowIfNull(primary);
            ArgumentNullException.ThrowIfNull(initialSlotRanges);
            ArgumentNullException.ThrowIfNull(replicas);
            Primary = primary;
            InitialSlotRanges = Array.AsReadOnly(initialSlotRanges.ToArray());
            Replicas = Array.AsReadOnly(replicas.ToArray());
        }

        /// <summary>Binds the shared key source once, before providers or workers are created.</summary>
        /// <param name="source">Key source configured for this shard and dataset.</param>
        public void InitializeKeySource(IKeySource source)
        {
            ArgumentNullException.ThrowIfNull(source);
            if (keySource != null)
                throw new InvalidOperationException("The shard's key source has already been initialized.");
            keySource = source;
        }

        /// <summary>
        /// Total number of slots in the initial assignment.
        /// </summary>
        public int InitialSlotCount
        {
            get
            {
                var count = 0;
                for (var i = 0; i < InitialSlotRanges.Count; i++)
                {
                    var (start, end) = InitialSlotRanges[i];
                    count += end - start + 1;
                }
                return count;
            }
        }

        /// <summary>
        /// Checks whether a slot belongs to the initial assignment.
        /// </summary>
        /// <param name="slot">Hash slot to check against the initial topology.</param>
        public bool OwnsInitialSlot(int slot)
        {
            for (var i = 0; i < InitialSlotRanges.Count; i++)
            {
                var (start, end) = InitialSlotRanges[i];
                if (slot >= start && slot <= end)
                    return true;
            }
            return false;
        }

        /// <inheritdoc/>
        public override string ToString()
            => $"{Primary.Address}:{Primary.Port} ({InitialSlotCount} slots)";
    }
}