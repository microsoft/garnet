// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#pragma warning disable IDE1006 // Naming Styles: Must begin with uppercase letter

using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    /// <summary>Static utility class for manipulating logical addresses.</summary>
    public static class LogAddress
    {
        /// <summary>Packed addresses occupy 48 bits: 47 bits in eight-byte units and a read-cache indicator.</summary>
        public const int kAddressBits = 48;
        /// <summary>Mask for a packed address field, or an unshifted overflow-bucket allocator index. Not a byte-address mask.</summary>
        public const long kAddressBitMask = (1L << kAddressBits) - 1;

        /// <summary>Read-cache indicator in a packed record or hash-entry word; other word bits may contain flags or tags.</summary>
        internal const long kIsPackedReadCacheBitMask = 1L << (kAddressBits - 1);
        /// <summary>Read-cache indicator in an unpacked logical byte address, above its 50 address bits.</summary>
        internal const long kIsReadCacheBitMask = kIsPackedReadCacheBitMask << Constants.kRecordAlignmentShift;
        /// <summary>Mask for an unpacked absolute byte address, excluding the read-cache indicator.</summary>
        internal const long kAbsoluteAddressBitMask = kIsReadCacheBitMask - 1;

        /// <summary>Invalid record logical address; used for initialization. Zero means an IsNull RecordInfo is Invalid.</summary>
        public const long kInvalidAddress = 0L;
        /// <summary>Invalid record logical address used for some specific initializations.</summary>
        public const long kTempInvalidAddress = Constants.kRecordAlignment;

        /// <summary>First valid address in the log; reserves the page header and excludes both invalid-address sentinels.</summary>
        public const long FirstValidAddress = PageHeader.Size;

        /// <summary>Inclusive maximum byte address in the 1 PiB range. The last aligned record start is seven bytes lower.</summary>
        public const long MaxValidAddress = kAbsoluteAddressBitMask;

        /// <summary>Pack an aligned logical byte address, including its optional read-cache indicator, into a storage field.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long PackAddress(long address)
        {
            Debug.Assert((address & Constants.kRecordAlignmentMask) == 0, "Packed record addresses must be eight-byte aligned");
            Debug.Assert((address & ~(kAbsoluteAddressBitMask | kIsReadCacheBitMask)) == 0, "Logical address exceeds the packed address range");
            return (address >> Constants.kRecordAlignmentShift) & kAddressBitMask;
        }

        /// <summary>Extract an unpacked logical byte address from a packed word, discarding neighboring flags or tags.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long UnpackAddress(long word) => (word & kAddressBitMask) << Constants.kRecordAlignmentShift;

        /// <summary>Test the read-cache indicator in a packed word, not an unpacked logical address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsPackedReadCache(long word) => (word & kIsPackedReadCacheBitMask) != 0;

        /// <summary>Test the read-cache indicator in an unpacked logical byte address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsReadCache(long address) => (address & kIsReadCacheBitMask) != 0;

        /// <summary>Get the absolute address (no readcache bit)</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long AbsoluteAddress(long address) => address & kAbsoluteAddressBitMask;

        /// <summary>Utility shared between AllocatorBase and ScanIteratorBase</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long GetPageOfAddress(long logicalAddress, int logPageSizeBits) => AbsoluteAddress(logicalAddress) >> logPageSizeBits;

        /// <summary>Utility shared between AllocatorBase and ScanIteratorBase</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long GetLogicalAddressOfStartOfPage(long page, int logPageSizeBits) => page << logPageSizeBits;

        /// <summary>Pretty-print the address</summary>
        public static string AddressString(long address)
        {
            var absoluteAddress = AbsoluteAddress(address);
            if (IsReadCache(address))
                return $"rc:{absoluteAddress}";
            if (address == kInvalidAddress)
                return "kInvalid";
            if (address == kTempInvalidAddress)
                return "kTempInvalid";
            return $"log:{address}";
        }
    }
}