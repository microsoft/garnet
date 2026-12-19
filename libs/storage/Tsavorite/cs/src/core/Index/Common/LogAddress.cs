// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#pragma warning disable IDE1006 // Naming Styles: Must begin with uppercase letter

using System.Diagnostics;
using System.Runtime.CompilerServices;

namespace Tsavorite.core
{
    /// <summary>Static utility class for manipulating logical addresses.</summary>
    /// <remarks>
    /// <para>A logical address in memory is a 64-bit value that only increases; a read-cache address carries <see cref="kReadCacheBitMask"/>.
    /// Three fields store an address in fewer bits: a hash-index entry, a record's <see cref="RecordInfo.RawPreviousAddress"/>, and a
    /// revivification free-list entry. Such a field keeps the low <see cref="kStoredAddressBits"/> bits of the address and, at bit
    /// <see cref="kStoredAddressBits"/>, the read-cache flag. Every such field is written through <see cref="StoreAddress"/>, and read back
    /// through the Expand* methods here, which expand the stored address to the full logical address.</para>
    /// <para>A stored value repeats every <see cref="kAddressLap"/> bytes, so an expansion needs a base address that fixes a window of
    /// <see cref="kAddressLap"/> addresses known to contain the true address:</para>
    /// <list type="number">
    ///     <item>A record's previous address in the record's own log is below the record by less than <see cref="kAddressLap"/>, so it is expanded by
    ///         subtracting that distance from the address of the record that holds it (<see cref="ExpandPreviousAddress"/>).</item>
    ///     <item>A main-log address that is not held by a main-log record (an index entry, a free-list entry, or a read-cache record's previous
    ///         address) is at or above the store's index floor and less than <see cref="kAddressLap"/> above it (<see cref="ExpandFromFloor"/>).</item>
    ///     <item>A read-cache address in an index entry is within half of <see cref="kAddressLap"/> of the read cache's HeadAddress
    ///         (<see cref="ExpandNear"/>).</item>
    /// </list>
    /// <para>Below <see cref="kAddressLap"/> every stored value equals the address it holds, so the stored format is unchanged.</para>
    /// </remarks>
    public static class LogAddress
    {
        /// <summary>The number of low-order bits of a logical address that a stored address field keeps.</summary>
        public const int kStoredAddressBits = 47;

        /// <summary>Mask of the <see cref="kStoredAddressBits"/> low-order bits of a logical address.</summary>
        public const long kStoredAddressMask = (1L << kStoredAddressBits) - 1;

        /// <summary>The number of bytes after which a stored address repeats: addresses that differ by a multiple of this store the same bits.</summary>
        public const long kAddressLap = 1L << kStoredAddressBits;

        /// <summary>Bit position of the read-cache flag in a stored address field, just above the stored address bits.</summary>
        internal const int kStoredReadCacheBitShift = kStoredAddressBits;

        /// <summary>The read-cache flag in a stored address field.</summary>
        internal const long kStoredReadCacheBitMask = 1L << kStoredReadCacheBitShift;

        /// <summary>The width of a stored address field: the stored address bits plus the read-cache flag.</summary>
        public const int kAddressBits = kStoredAddressBits + 1;

        /// <summary>Mask of a stored address field, including its read-cache flag. Overflow-bucket pointers in the hash index use the same field width.</summary>
        public const long kAddressBitMask = (1L << kAddressBits) - 1;

        /// <summary>Bit position of the read-cache flag in an in-memory logical address; it never reaches a stored field.</summary>
        internal const int kReadCacheBitShift = 62;

        /// <summary>The read-cache flag in an in-memory logical address.</summary>
        internal const long kReadCacheBitMask = 1L << kReadCacheBitShift;

        /// <summary>Mask of an in-memory logical address without its read-cache flag.</summary>
        internal const long kAbsoluteAddressBitMask = kReadCacheBitMask - 1;

        /// <summary>Invalid record logical address; used for initialization. Zero means an IsNull RecordInfo is Invalid.</summary>
        public const long kInvalidAddress = 0L;
        /// <summary>Invalid record logical address used for some specific initializations.</summary>
        public const long kTempInvalidAddress = 1L;

        /// <summary>First valid address in the log; ensures space for page header and that 0 and 1 are never valid addresses.</summary>
        public const long FirstValidAddress = PageHeader.Size;

        /// <summary>The highest logical address: every address without the in-memory read-cache flag.</summary>
        public const long MaxValidAddress = kAbsoluteAddressBitMask;

        /// <summary>Whether an in-memory logical address is a read-cache address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsReadCache(long address) => (address & kReadCacheBitMask) != 0;

        /// <summary>Get the absolute address (no readcache bit)</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long AbsoluteAddress(long address) => address & kAbsoluteAddressBitMask;

        /// <summary>Make the in-memory read-cache address of an absolute address in the read cache's log.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ToReadCacheAddress(long absoluteAddress) => absoluteAddress | kReadCacheBitMask;

        /// <summary>Store an in-memory logical address, or a sentinel, in the bits of a stored address field: its low
        /// <see cref="kStoredAddressBits"/> bits, and the read-cache flag.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long StoreAddress(long address)
            => (address & kStoredAddressMask) | ((address >> (kReadCacheBitShift - kStoredReadCacheBitShift)) & kStoredReadCacheBitMask);

        /// <summary>Whether a stored address field holds a read-cache address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsStoredReadCache(long storedAddress) => (storedAddress & kStoredReadCacheBitMask) != 0;

        /// <summary>Whether a stored address field holds <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>.</summary>
        /// <remarks>No record address stores as either value, because every lap starts at a page boundary and every page starts with a
        /// <see cref="PageHeader"/>.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsStoredSentinel(long storedAddress) => (storedAddress & kAddressBitMask) <= kTempInvalidAddress;

        /// <summary>
        /// Expand a record's stored previous address into a logical address, given the logical address of the record that holds it.
        /// </summary>
        /// <param name="containingRecordAddress">The logical address of the record whose <see cref="RecordInfo"/> holds the previous address.</param>
        /// <param name="rawPreviousAddress">The stored bits, as returned by <see cref="RecordInfo.RawPreviousAddress"/>.</param>
        /// <returns>The logical address of the previous record, or the sentinel <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>.</returns>
        /// <remarks>A previous address always refers to an older record, less than <see cref="kAddressLap"/> below the record that holds it,
        /// so the expansion subtracts that distance, which the stored bits give modulo <see cref="kAddressLap"/>. Every record in the main log refers
        /// only to the main log. A read-cache record that refers to the main log cannot be expanded here; Tsavorite expands those internally.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long ExpandPreviousAddress(long containingRecordAddress, long rawPreviousAddress)
        {
            var storedAddress = rawPreviousAddress & kAddressBitMask;
            if (storedAddress <= kTempInvalidAddress)
                return storedAddress;
            if (!IsStoredReadCache(storedAddress))
            {
                Debug.Assert(!IsReadCache(containingRecordAddress), "A read-cache record's main-log previous address is expanded from the index floor");
                return ExpandBelow(containingRecordAddress, storedAddress);
            }
            Debug.Assert(IsReadCache(containingRecordAddress), "Only a read-cache record can refer to a read-cache record");
            return ToReadCacheAddress(ExpandBelow(AbsoluteAddress(containingRecordAddress), storedAddress));
        }

        /// <summary>
        /// Expand the stored previous address of a record that is known to be in the main log, given the record's logical address.
        /// </summary>
        /// <returns>The logical address of the previous record, or the sentinel <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>.</returns>
        /// <remarks>A main-log record refers only to the main log, so its stored read-cache flag is always clear. This form omits
        /// <see cref="ExpandPreviousAddress"/>'s test of that flag; the <see cref="kStoredAddressBits"/>-bit mask removes the flag with the rest
        /// of the word. Use it where the reader knows the record's log, such as a hash-chain walk in the main log.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandMainLogPreviousAddress(long containingRecordAddress, long rawPreviousAddress)
        {
            Debug.Assert(!IsReadCache(containingRecordAddress), "Expected a main-log record");
            Debug.Assert(IsStoredSentinel(rawPreviousAddress) || !IsStoredReadCache(rawPreviousAddress), "A main-log record refers only to the main log");
            var storedAddress = rawPreviousAddress & kStoredAddressMask;
            return storedAddress <= kTempInvalidAddress ? storedAddress : ExpandBelow(containingRecordAddress, storedAddress);
        }

        /// <summary>Rule 1: the highest address at or below <paramref name="baseAddress"/> whose low <see cref="kStoredAddressBits"/> bits are those of
        /// <paramref name="storedAddress"/>. A true previous address is from 1 to <see cref="kAddressLap"/> - 1 bytes below its base address.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static long ExpandBelow(long baseAddress, long storedAddress) => baseAddress - ((baseAddress - storedAddress) & kStoredAddressMask);

        /// <summary>
        /// Rule 2: expand a stored main-log address that lies in the <see cref="kAddressLap"/> addresses starting at <paramref name="floor"/>.
        /// </summary>
        /// <remarks>The caller handles sentinels and read-cache addresses.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandFromFloor(long floor, long storedAddress) => floor + ((storedAddress - floor) & kStoredAddressMask);

        /// <summary>
        /// Rule 3: expand a stored address that lies within half of <see cref="kAddressLap"/> of <paramref name="baseAddress"/>, returning an absolute address.
        /// </summary>
        /// <remarks>The caller handles sentinels and adds the in-memory read-cache flag.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandNear(long baseAddress, long storedAddress)
            => baseAddress + (((storedAddress - baseAddress) << (64 - kStoredAddressBits)) >> (64 - kStoredAddressBits));

        /// <summary>Utility shared between AllocatorBase and ScanIteratorBase</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long GetPageOfAddress(long logicalAddress, int logPageSizeBits) => AbsoluteAddress(logicalAddress) >> logPageSizeBits;

        /// <summary>Utility shared between AllocatorBase and ScanIteratorBase</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long GetLogicalAddressOfStartOfPage(long page, int logPageSizeBits) => page << logPageSizeBits;

        /// <summary>Pretty-print an in-memory logical address</summary>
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

        /// <summary>Pretty-print the bits of a stored address field</summary>
        public static string StoredAddressString(long storedAddress)
        {
            storedAddress &= kAddressBitMask;
            if (IsStoredReadCache(storedAddress))
                return $"rc-stored:{storedAddress & kStoredAddressMask}";
            if (storedAddress == kInvalidAddress)
                return "kInvalid";
            if (storedAddress == kTempInvalidAddress)
                return "kTempInvalid";
            return $"log-stored:{storedAddress}";
        }
    }
}