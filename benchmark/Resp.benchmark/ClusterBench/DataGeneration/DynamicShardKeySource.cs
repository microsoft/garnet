// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

namespace Resp.benchmark
{
    /// <summary>
    /// Tracks mutable shard slot membership with potentially stale, lock-free reads and serialized writes.
    /// </summary>
    public sealed class DynamicShardKeySource : IKeySource
    {
        readonly Lock slotMapLock = new();
        readonly ushort[] slots = new ushort[SlotPrefixCatalog.SlotCount];
        readonly int[] slotIndexes = new int[SlotPrefixCatalog.SlotCount];
        int slotCount;
        readonly ushort[] populatedSlots = new ushort[SlotPrefixCatalog.SlotCount];
        readonly int[] populatedSlotIndexes = new int[SlotPrefixCatalog.SlotCount];
        int populatedSlotCount;
        readonly SlotKeySpace keySpace;
        readonly StaticShardKeySource initialSource;

        /// <summary>Initial representative prefix for reporting and preload validation.</summary>
        public string KeyPrefix => initialSource.KeyPrefix;

        /// <summary>Published slot count, which may change before a subsequent read.</summary>
        public int SlotCount => Volatile.Read(ref slotCount);

        /// <summary>Initializes membership from the shard's initial slot assignment.</summary>
        /// <param name="shard">Shard whose initial slots seed the ownership map.</param>
        /// <param name="keySpace">Shared immutable dataset bounds.</param>
        public DynamicShardKeySource(ShardInfo shard, SlotKeySpace keySpace)
        {
            ArgumentNullException.ThrowIfNull(shard);
            ArgumentNullException.ThrowIfNull(keySpace);
            this.keySpace = keySpace;
            initialSource = new StaticShardKeySource(shard, keySpace);
            Array.Fill(slotIndexes, -1);
            Array.Fill(populatedSlotIndexes, -1);

            for (var slot = 0; slot < slots.Length; slot++)
            {
                if (!shard.OwnsInitialSlot(slot))
                    continue;

                slotIndexes[slot] = slotCount;
                slots[slotCount++] = (ushort)slot;
                if (keySpace.GetSlotKeyDomain(slot).KeyCount > 0)
                {
                    populatedSlotIndexes[slot] = populatedSlotCount;
                    populatedSlots[populatedSlotCount++] = (ushort)slot;
                }
            }
        }

        /// <summary>Checks membership without locking; the result may be stale.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        public bool OwnsSlot(int slot)
        {
            ValidateSlot(slot);
            return Volatile.Read(ref slotIndexes[slot]) >= 0;
        }

        /// <summary>Uniformly selects a slot using one captured count, allowing stale ownership.</summary>
        /// <param name="rng">Caller-owned random generator.</param>
        /// <param name="slot">Selected slot when successful.</param>
        /// <returns>False if the captured count is zero; otherwise true.</returns>
        public bool TryGetSlot(Random rng, out ushort slot)
        {
            ArgumentNullException.ThrowIfNull(rng);
            var count = Volatile.Read(ref slotCount);
            if (count == 0)
            {
                slot = default;
                return false;
            }

            slot = Volatile.Read(ref slots[rng.Next(count)]);
            return true;
        }

        /// <summary>Adds a slot to the current membership.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <returns>True if added; false if the slot is already owned.</returns>
        public bool AddSlot(int slot)
        {
            ValidateSlot(slot);
            lock (slotMapLock)
            {
                if (!AddSlot(slot, slots, slotIndexes, ref slotCount))
                    return false;

                if (keySpace.GetSlotKeyDomain(slot).KeyCount > 0)
                    _ = AddSlot(slot, populatedSlots, populatedSlotIndexes, ref populatedSlotCount);
                return true;
            }
        }

        /// <summary>Removes a slot by moving the last member into its position.</summary>
        /// <param name="slot">Hash slot in [0, 16384).</param>
        /// <returns>True if removed; false if the slot is not owned.</returns>
        public bool RemoveSlot(int slot)
        {
            ValidateSlot(slot);
            lock (slotMapLock)
            {
                if (!RemoveSlot(slot, slots, slotIndexes, ref slotCount))
                    return false;

                _ = RemoveSlot(slot, populatedSlots, populatedSlotIndexes, ref populatedSlotCount);
                return true;
            }
        }

        /// <summary>Samples only slots and keys present in the immutable preload domain.</summary>
        /// <param name="rng">Caller-owned random generator.</param>
        /// <param name="key">Generated key when successful.</param>
        /// <returns>False if no populated slots were observed.</returns>
        public bool TryCreateKey(Random rng, out string key)
        {
            ArgumentNullException.ThrowIfNull(rng);
            var count = Volatile.Read(ref populatedSlotCount);
            if (count == 0)
            {
                key = null;
                return false;
            }
            var slot = Volatile.Read(ref populatedSlots[rng.Next(count)]);
            var domain = keySpace.GetSlotKeyDomain(slot);
            var index = rng.Next(domain.KeyCount);
            key = keySpace.CreateKey(slot, index / domain.PrefixCount, index % domain.PrefixCount);
            return true;
        }

        /// <summary>Enumerates the initial preload by index, or samples current populated membership.</summary>
        /// <param name="rng">Caller-owned randomness for runtime sampling.</param>
        /// <param name="keyIndex">Initial shard-local preload ordinal, or a negative value for sampling.</param>
        public string CreateKey(Random rng, int keyIndex = -1)
        {
            if (keyIndex >= 0)
                return initialSource.CreateKey(rng, keyIndex);
            if (TryCreateKey(rng, out var key))
                return key;
            throw new InvalidOperationException("The shard has no populated slots. Use TryCreateKey to handle inactive sources.");
        }

        static bool AddSlot(int slot, ushort[] map, int[] indexes, ref int count)
        {
            if (indexes[slot] >= 0)
                return false;
            var index = count;
            Volatile.Write(ref map[index], (ushort)slot);
            Volatile.Write(ref indexes[slot], index);
            Volatile.Write(ref count, index + 1);
            return true;
        }

        static bool RemoveSlot(int slot, ushort[] map, int[] indexes, ref int count)
        {
            var index = indexes[slot];
            if (index < 0)
                return false;
            var nextCount = count - 1;
            var lastSlot = map[nextCount];
            Volatile.Write(ref map[index], lastSlot);
            Volatile.Write(ref indexes[lastSlot], index);
            Volatile.Write(ref indexes[slot], -1);
            // Retain the tail entry for readers that captured an older count.
            Volatile.Write(ref count, nextCount);
            return true;
        }

        static void ValidateSlot(int slot)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(slot);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(slot, SlotPrefixCatalog.SlotCount);
        }
    }
}