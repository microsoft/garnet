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
    /// Three fields store an address in fewer bits: a hash-index entry, a record's <see cref="RecordInfo.StoredPreviousAddress"/>, and a
    /// revivification free-list entry. Such a field keeps the low <see cref="kStoredAbsAddressBits"/> bits of the address and, at bit
    /// <see cref="kStoredAbsAddressBits"/>, the read-cache flag. Every such field is written through <see cref="ToStoredAddress"/>, and read back
    /// through the Expand* methods here, which expand the stored address to the full logical address.</para>
    /// <para>A stored value repeats every <see cref="kAddressLap"/> bytes, so an expansion needs a base address that fixes a window of
    /// <see cref="kAddressLap"/> addresses known to contain the true address:</para>
    /// <list type="number">
    ///     <item>A record's previous address in the record's own log is below the record by less than <see cref="kAddressLap"/>, so it is expanded by
    ///         subtracting that distance from the address of the record that holds it (<see cref="ExpandMainLogPreviousAddress"/>, and
    ///         <see cref="ExpandReadCachePreviousAddress"/> for a read-cache record that refers to another read-cache record).</item>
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
        public const int kStoredAbsAddressBits = 47;

        /// <summary>Mask of the <see cref="kStoredAbsAddressBits"/> low-order bits of a logical address.</summary>
        public const long kStoredAbsAddressBitMask = (1L << kStoredAbsAddressBits) - 1;

        /// <summary>The number of bytes after which a stored address repeats: addresses that differ by a multiple of this store the same bits.</summary>
        public const long kAddressLap = 1L << kStoredAbsAddressBits;

        /// <summary>Bit position of the read-cache flag in a stored address field, just above the stored address bits.</summary>
        internal const int kStoredReadCacheBitShift = kStoredAbsAddressBits;

        /// <summary>The read-cache flag in a stored address field.</summary>
        internal const long kStoredReadCacheBitMask = 1L << kStoredReadCacheBitShift;

        /// <summary>The width of a stored address field: the stored address bits plus the read-cache flag.</summary>
        public const int kStoredAddressBits = kStoredAbsAddressBits + 1;

        /// <summary>Mask of a stored address field, including its read-cache flag. Overflow-bucket pointers in the hash index use the same field width.</summary>
        public const long kStoredAddressBitMask = (1L << kStoredAddressBits) - 1;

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
        /// <param name="absoluteAddress">An address in the read cache's log, without the in-memory read-cache flag.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ToReadCacheAddress(long absoluteAddress) => absoluteAddress | kReadCacheBitMask;

        /// <summary>Store an in-memory logical address, or a sentinel, in the bits of a stored address field: its low
        /// <see cref="kStoredAbsAddressBits"/> bits, and the read-cache flag.</summary>
        /// <param name="address">An in-memory logical address, with the in-memory read-cache flag if it is in the read cache, or a sentinel.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ToStoredAddress(long address)
            => (address & kStoredAbsAddressBitMask) | ((address >> (kReadCacheBitShift - kStoredReadCacheBitShift)) & kStoredReadCacheBitMask);

        /// <summary>Whether a stored address field holds a read-cache address.</summary>
        /// <param name="storedAddress">A stored address field, or a word that holds one in its low <see cref="kStoredAddressBits"/> bits.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsStoredReadCache(long storedAddress) => (storedAddress & kStoredReadCacheBitMask) != 0;

        /// <summary>Whether a stored address field holds <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>.</summary>
        /// <remarks>No record address stores as either value, because every lap starts at a page boundary and every page starts with a
        /// <see cref="PageHeader"/>.</remarks>
        /// <param name="storedAddress">A stored address field, or a word that holds one in its low <see cref="kStoredAddressBits"/> bits.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool IsStoredSentinel(long storedAddress) => (storedAddress & kStoredAddressBitMask) <= kTempInvalidAddress;

        /// <summary>
        /// Expand the stored previous address of a main-log record into a logical address, given the logical address of the record that holds it.
        /// </summary>
        /// <param name="containingRecordAddress">The logical address of the main-log record whose <see cref="RecordInfo"/> holds the previous address.</param>
        /// <param name="storedPreviousAddress">The stored field, as <see cref="RecordInfo.StoredPreviousAddress"/> returns it.</param>
        /// <returns>The logical address of the previous record, or the sentinel <see cref="kInvalidAddress"/> or <see cref="kTempInvalidAddress"/>,
        /// which is returned unchanged.</returns>
        /// <remarks>A previous address always refers to an older record, less than <see cref="kAddressLap"/> below the record that holds it, so the
        /// expansion subtracts that distance, which the stored field gives modulo <see cref="kAddressLap"/>. A main-log record refers only to the
        /// main log, so its stored read-cache flag is always clear. The caller must know that the record is in the main log; a read-cache record's
        /// previous address is expanded by <see cref="ExpandReadCachePreviousAddress"/> or from the index floor.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static long ExpandMainLogPreviousAddress(long containingRecordAddress, long storedPreviousAddress)
        {
            Debug.Assert(!IsReadCache(containingRecordAddress), "Expected a main-log record");
            Debug.Assert((storedPreviousAddress & ~kStoredAddressBitMask) == 0, "Expected a stored address field, as RecordInfo.StoredPreviousAddress returns it");
            Debug.Assert(!IsStoredReadCache(storedPreviousAddress), "A main-log record refers only to the main log");
            return storedPreviousAddress <= kTempInvalidAddress ? storedPreviousAddress : ExpandBelow(containingRecordAddress, storedPreviousAddress);
        }

        /// <summary>
        /// Expand the stored previous address of a read-cache record that refers to another read-cache record, given the in-memory read-cache
        /// address of the record that holds it. The result is an in-memory read-cache address.
        /// </summary>
        /// <param name="containingRecordAddress">The in-memory read-cache address of the record whose <see cref="RecordInfo"/> holds the previous address.</param>
        /// <param name="storedPreviousAddress">The stored field, as <see cref="RecordInfo.StoredPreviousAddress"/> returns it, with its read-cache flag set.</param>
        /// <remarks>The caller handles a read-cache record whose previous address is in the main log, which is expanded from the index floor, and
        /// tests the stored read-cache flag to tell the two apart. A stored address with the read-cache flag is never a sentinel.</remarks>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandReadCachePreviousAddress(long containingRecordAddress, long storedPreviousAddress)
        {
            Debug.Assert(IsReadCache(containingRecordAddress), "Expected a read-cache record");
            Debug.Assert((storedPreviousAddress & ~kStoredAddressBitMask) == 0, "Expected a stored address field, as RecordInfo.StoredPreviousAddress returns it");
            Debug.Assert(IsStoredReadCache(storedPreviousAddress), "Expected a read-cache previous address; a main-log one is expanded from the index floor");
            return ExpandBelow(containingRecordAddress, storedPreviousAddress);
        }

        /// <summary>Rule 1: the highest address below <paramref name="baseAddress"/> whose low <see cref="kStoredAbsAddressBits"/> bits are those of
        /// <paramref name="storedAddress"/>. A true previous address is from 1 to <see cref="kAddressLap"/> - 1 bytes below its base address.</summary>
        /// <remarks>Only the low <see cref="kStoredAbsAddressBits"/> bits of the difference are used, so the stored read-cache flag does not matter,
        /// and a base address with the in-memory read-cache flag gives a result with that flag.</remarks>
        /// <param name="baseAddress">The logical address of the record that holds the stored previous address.</param>
        /// <param name="storedAddress">The stored previous address; not a sentinel.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        static long ExpandBelow(long baseAddress, long storedAddress)
        {
            Debug.Assert(!IsStoredSentinel(storedAddress), "The caller handles sentinels");
            return baseAddress - ((baseAddress - storedAddress) & kStoredAbsAddressBitMask);
        }

        /// <summary>
        /// Rule 2: expand a stored main-log address that lies in the <see cref="kAddressLap"/> addresses starting at <paramref name="floor"/>.
        /// </summary>
        /// <remarks>The caller handles sentinels and read-cache addresses.</remarks>
        /// <param name="floor">The index floor: at or below every main-log address that is expanded from it.</param>
        /// <param name="storedAddress">The stored main-log address; neither a sentinel nor a read-cache address.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandFromFloor(long floor, long storedAddress)
        {
            Debug.Assert(!IsReadCache(floor), "The index floor is a main-log address");
            Debug.Assert((storedAddress & ~kStoredAddressBitMask) == 0, "Expected a stored address field");
            Debug.Assert(!IsStoredSentinel(storedAddress), "The caller handles sentinels");
            Debug.Assert(!IsStoredReadCache(storedAddress), "The caller handles read-cache addresses");
            return floor + ((storedAddress - floor) & kStoredAbsAddressBitMask);
        }

        /// <summary>
        /// Rule 3: expand a stored read-cache address that lies within half of <see cref="kAddressLap"/> of <paramref name="baseAddress"/>, an
        /// absolute address in the read cache's log, returning an absolute address.
        /// </summary>
        /// <remarks>The caller adds the in-memory read-cache flag. A stored address with the read-cache flag is never a sentinel.</remarks>
        /// <param name="baseAddress">The read cache's HeadAddress, an absolute address in the read cache's log.</param>
        /// <param name="storedAddress">The stored read-cache address, with its stored read-cache flag set.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static long ExpandNear(long baseAddress, long storedAddress)
        {
            Debug.Assert(!IsReadCache(baseAddress), "Expected an absolute address in the read cache's log");
            Debug.Assert((storedAddress & ~kStoredAddressBitMask) == 0, "Expected a stored address field");
            Debug.Assert(IsStoredReadCache(storedAddress), "Expected a stored read-cache address");
            return baseAddress + (((storedAddress - baseAddress) << (64 - kStoredAbsAddressBits)) >> (64 - kStoredAbsAddressBits));
        }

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
        /// <param name="storedAddress">A stored address field; bits above the field are ignored.</param>
        public static string StoredAddressString(long storedAddress)
        {
            storedAddress &= kStoredAddressBitMask;
            if (IsStoredReadCache(storedAddress))
                return $"rc-stored:{storedAddress & kStoredAbsAddressBitMask}";
            if (storedAddress == kInvalidAddress)
                return "kInvalid";
            if (storedAddress == kTempInvalidAddress)
                return "kTempInvalid";
            return $"log-stored:{storedAddress}";
        }
    }
}