// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using static Tsavorite.core.LogAddress;

#pragma warning disable IDE1006 // Naming Styles: Must begin with uppercase letter

namespace Tsavorite.core
{
    // Long value layout: [1-bit tentative][15-bit TAG][48-bit stored address]
    // Physical little endian memory layout: [48-bit stored address][15-bit TAG][1-bit tentative]
    // The stored address holds the low LogAddress.kStoredAbsAddressBits bits of a logical address and, above them, the read-cache flag
    // (see LogAddress). Expanding it into a logical address needs the store's base addresses, so TsavoriteBase expands entries as it reads them.
    [StructLayout(LayoutKind.Explicit, Size = 8)]
    internal struct HashBucketEntry
    {
        // Position of fields in hash-table entry
        public const int kTentativeBitShift = 63;
        public const long kTentativeBitMask = 1L << kTentativeBitShift;

        public const int kTagSize = 63 - kStoredAddressBits;
        public const int kTagShift = 63 - kTagSize;
        public const long kTagMask = (1L << kTagSize) - 1;
        public const long kTagPositionMask = kTagMask << kTagShift;

        // Position of tag in hash value (offset is always in the least significant bits)
        public const int kHashTagShift = 64 - kTagSize;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static ushort GetTag(long hashCode) => (ushort)(((ulong)hashCode >> kHashTagShift) & kTagMask);

        [FieldOffset(0)]
        public long word;

        /// <summary>Set the entry to an in-memory logical address (or sentinel) and a tag, clearing the tentative bit.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Set(long address, ushort tag)
        {
            word = ToStoredAddress(address)
                 | ((tag & kTagMask) << kTagShift);
        }

        /// <summary>The stored address bits of this entry, including the stored read-cache flag.</summary>
        public readonly long StoredAddress
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => word & kStoredAddressBitMask;
        }

        /// <summary>Set the stored address bits of this entry from an in-memory logical address or sentinel.</summary>
        /// <param name="address">A logical address, with the in-memory read-cache flag if it is in the read cache, or a sentinel.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void SetAddress(long address) => word = (word & ~kStoredAddressBitMask) | ToStoredAddress(address);

        public ushort Tag
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            readonly get => (ushort)((word & kTagPositionMask) >> kTagShift);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            set => word = (word & ~kTagPositionMask) | ((value & kTagMask) << kTagShift);
        }

        public bool Tentative
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            readonly get => (word & kTentativeBitMask) != 0;

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            set => word = value ? (word | kTentativeBitMask) : (word & ~kTentativeBitMask);
        }

        /// <summary>Whether this entry holds a read-cache address.</summary>
        public readonly bool IsReadCache
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => IsStoredReadCache(word);
        }

        /// <summary>Whether this entry holds <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>.</summary>
        public readonly bool IsSentinel
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => IsStoredSentinel(word);
        }

        public override readonly string ToString()
        {
            static string bstr(bool value) => value ? "T" : "F";
            return $"addr {StoredAddressString(StoredAddress)}, tag {Tag}, tent {bstr(Tentative)}";
        }
    }
}