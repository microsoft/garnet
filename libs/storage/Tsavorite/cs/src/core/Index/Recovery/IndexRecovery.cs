// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace Tsavorite.core
{
    /// <summary/>
    public partial class TsavoriteBase
    {
        internal ICheckpointManager checkpointManager;
        internal bool disposeCheckpointManager;

        /// <summary>
        /// CheckpointManager
        /// </summary>
        public ICheckpointManager CheckpointManager => checkpointManager;

        // Derived class exposed API
        /// <summary>Recover the hash index from <paramref name="info"/>.</summary>
        /// <remarks>Cancelling <paramref name="cancellationToken"/> abandons the wait but not the reads it was waiting
        /// for: the reads are writing into the in-memory table and reading from the checkpoint file, so this returns
        /// only once every issued read has called back. A device that never completes a read therefore makes a
        /// cancelled recovery wait indefinitely rather than returning promptly.</remarks>
        /// <param name="info">The index checkpoint.</param>
        /// <param name="cancellationToken">Cancels the wait for the reads.</param>
        /// <param name="recoveredBeginAddress">The BeginAddress that recovery restores. The entries below it are dead and are deleted, so that the
        /// index floor can be set to it.</param>
        internal async ValueTask RecoverFuzzyIndexAsync(IndexCheckpointInfo info, CancellationToken cancellationToken, long recoveredBeginAddress = 0)
        {
            try
            {
                ulong alignedIndexSize = InitializeMainIndexRecovery(ref info, isAsync: true);
                await recoveryCountdown.WaitAsync(cancellationToken).ConfigureAwait(false);
                ThrowIfMainIndexRecoveryFailed();
                await overflowBucketsAllocator.RecoverAsync(info.main_ht_device, alignedIndexSize, info.info.num_buckets, info.info.num_ofb_bytes, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // FinalizeMainIndexRecovery, which closes the index checkpoint file on the success path, is not
                // reached. Reads may still be outstanding against that file: cancelling the waits above does not
                // cancel the reads they were waiting for, and InitializeMainIndexRecovery can throw partway through
                // issuing them. Let every issued read call back before closing the device it is reading from.
                await DrainMainIndexRecoveryAsync().ConfigureAwait(false);
                await overflowBucketsAllocator.DrainRecoveryAsync().ConfigureAwait(false);
                info.main_ht_device?.Dispose();
                throw;
            }
            FinalizeMainIndexRecovery(info, recoveredBeginAddress);
        }

        private ulong InitializeMainIndexRecovery(ref IndexCheckpointInfo info, bool isAsync)
        {
            var token = info.info.token;
            var ht_version = resizeInfo.version;

            // Drop any state left by an earlier recovery so a failure before BeginMainIndexRecovery cannot drain
            // against a stale countdown, and so a stale error cannot fail this recovery.
            recoveryCountdown = null;
            mainIndexRecoveryError = null;

            // Create devices to read from using Async API
            info.main_ht_device = checkpointManager.GetIndexDevice(token);
            VerifyIndexSectorSize(info.main_ht_device);
            var deviceSectorSize = info.main_ht_device.SectorSize;

            if (state[ht_version].size != info.info.table_size)
            {
                // This will allocate over any existing table for this version and initialize the new table size
                Initialize(info.info.table_size, sectorSize);
            }

            // The buckets about to be recovered belong to the checkpointed table, so rebuild the allocator for the size
            // actually installed and for the overflow the checkpoint holds. Both can exceed what this process was
            // configured for -- a larger checkpointed table, or a threshold lowered since the checkpoint was taken --
            // and recovery must install what was checkpointed rather than fail part-way through reading it.
            overflowBucketsAllocator.Dispose();
            overflowBucketsAllocator = NewOverflowBucketsAllocator(info.info.table_size, info.info.num_buckets);

            BeginMainIndexRecovery(ht_version, info.main_ht_device, info.info.num_ht_bytes, isAsync);

            // The overflow buckets start where the recorded main index ends. The recorded size includes the writer's sector padding,
            // so rounding it up to this device's sector size leaves it unchanged whenever that sector size divides it; a size recorded
            // without the padding is padded here as a writer with this device's sector size padded it.
            var alignedIndexSize = (info.info.num_ht_bytes + (deviceSectorSize - 1)) & ~((ulong)deviceSectorSize - 1);
            return alignedIndexSize;
        }

        /// <summary>
        /// Finish recovering the main hash index: close the index checkpoint's device, then delete the tentative entries and the entries below
        /// <paramref name="recoveredBeginAddress"/>.
        /// </summary>
        /// <param name="info">The index checkpoint being recovered; its final logical address bounds every main-log address in its entries.</param>
        /// <param name="recoveredBeginAddress">The BeginAddress of the hybrid-log checkpoint recovered with the index, to which recovery sets the index floor.</param>
        private void FinalizeMainIndexRecovery(IndexCheckpointInfo info, long recoveredBeginAddress)
        {
            // close index checkpoint files appropriately
            info.main_ht_device.Dispose();

            // Delete all tentative entries, and the entries below the recovered BeginAddress. While the checkpoint copied the index, every main-log
            // address in it was at or above the index floor and below the tail, which stays less than 2^47 above the floor; so every entry is in the
            // 2^47 addresses that end at the checkpoint's final tail.
            var recoveryIndexFloor = Math.Max(0, info.info.finalLogicalAddress - LogAddress.kAddressLap + 1);
            DeleteTentativeEntries(recoveryIndexFloor, recoveredBeginAddress);
        }

        // Test-only
        internal async ValueTask RecoverFuzzyIndexAsync(int ht_version, IDevice device, ulong num_ht_bytes, IDevice ofbdevice, int num_buckets, ulong num_ofb_bytes,
                CancellationToken cancellationToken, long maxIoBytesPerRequest = Constants.kMaxIoBytesPerRequest)
        {
            VerifyIndexSectorSize(device);
            VerifyIndexSectorSize(ofbdevice);
            BeginMainIndexRecovery(ht_version, device, num_ht_bytes, isAsync: true, maxIoBytesPerRequest);
            await recoveryCountdown.WaitAsync(cancellationToken).ConfigureAwait(false);
            ThrowIfMainIndexRecoveryFailed();
            var deviceSectorSize = device.SectorSize;
            var alignedIndexSize = (num_ht_bytes + (deviceSectorSize - 1)) & ~((ulong)deviceSectorSize - 1);
            await overflowBucketsAllocator.RecoverAsync(ofbdevice, alignedIndexSize, num_buckets, num_ofb_bytes, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Main Index Recovery Functions
        /// </summary>
        private protected CountdownWrapper recoveryCountdown;
        private IoFailure mainIndexRecoveryError;

        /// <summary>Record the first failure seen while reading the main index, so recovery fails with the error that
        /// occurred first; subsequent failures are logged but do not overwrite it.</summary>
        private void RecordMainIndexRecoveryError(string detail, Exception exception = null)
            => _ = Interlocked.CompareExchange(ref mainIndexRecoveryError, new IoFailure(detail, exception), null);

        /// <summary>Throw if any chunk of the main index failed to read, or read fewer bytes than were requested; the
        /// in-memory table would otherwise be silently missing the buckets that were not read.</summary>
        private void ThrowIfMainIndexRecoveryFailed()
        {
            var error = mainIndexRecoveryError;
            if (error is not null)
                throw error.ToException("Main index recovery failed");
        }

        /// <summary>Read the main hash index from <paramref name="device"/> as a sequence of chunks, none larger than
        /// <paramref name="maxIoBytesPerRequest"/>. The default is <see cref="Constants.kMaxIoBytesPerRequest"/>, which
        /// is deliberately below the largest single transfer any supported platform performs; tests lower it to
        /// exercise multi-chunk issuance without allocating a multi-gigabyte table.</summary>
        private unsafe void BeginMainIndexRecovery(
                                int version,
                                IDevice device,
                                ulong num_bytes,
                                bool isAsync = false,
                                long maxIoBytesPerRequest = Constants.kMaxIoBytesPerRequest)
        {
            long totalSize = state[version].size * sizeof(HashBucket);

            // Split the table into chunks small enough that no single device request exceeds the maximum the OS
            // transfers in one call; a larger request completes short (see Constants.kMaxIoBytesPerRequest) and would
            // leave the tail of the table unrecovered.
            var numChunks = Utility.GetNumIoChunks(totalSize, maxIoBytesPerRequest);

            uint chunkSize = (uint)(totalSize / numChunks);
            Debug.Assert(chunkSize <= maxIoBytesPerRequest, "Index recovery chunk exceeds the maximum device request size");

            // A table smaller than a device sector was written as one whole sector, and is read back the same way into
            // its allocation, which is rounded up to the table's sector size.
            var readSize = Math.Max(chunkSize, device.SectorSize);
            mainIndexRecoveryError = null;
            recoveryCountdown = new CountdownWrapper(numChunks, isAsync);
            HashBucket* start = state[version].tableAligned;

            ulong numBytesRead = 0;
            int index = 0;
            try
            {
                for (; index < numChunks; index++)
                {
                    IntPtr chunkStartBucket = (IntPtr)(((byte*)start) + (index * chunkSize));
                    HashIndexPageAsyncReadResult result = default;
                    result.chunkIndex = index;
                    result.numBytesToRead = readSize;
                    result.retirementGuard = new(0);
                    try
                    {
                        device.ReadAsync(numBytesRead, chunkStartBucket, readSize, AsyncPageReadCallback, result);
                    }
                    catch
                    {
                        // A device may invoke the completion callback synchronously and then throw back out of the
                        // submit, so this chunk may already have been retired. Claim exactly once: retiring it twice
                        // would let the countdown reach zero while earlier reads are still writing into the table,
                        // and the caller would close the device out from under them.
                        if (result.TryClaimRetirement())
                            recoveryCountdown.Decrement();
                        throw;
                    }
                    numBytesRead += chunkSize;
                }

                // The recorded size can exceed the table by the sector padding written after it.
                Debug.Assert(numBytesRead <= num_bytes, "The recorded main index size must cover the table");
            }
            catch
            {
                // The chunks already issued will still complete and touch the device, so the countdown must reach
                // zero for the caller to know when it is safe to dispose. Retire the chunks never issued; the one
                // that failed to issue was retired above.
                for (index++; index < numChunks; index++)
                    recoveryCountdown.Decrement();
                throw;
            }
        }

        /// <summary>Wait for every main-index read that was issued to complete, ignoring whether it succeeded. Used on
        /// failure paths before disposing the device, since cancelling the wait does not cancel the reads.</summary>
        internal ValueTask DrainMainIndexRecoveryAsync()
            => recoveryCountdown is null ? default : recoveryCountdown.DrainAsync();

        private unsafe void AsyncPageReadCallback(uint errorCode, uint numBytes, object context, Exception ioException)
        {
            var result = (HashIndexPageAsyncReadResult)context;
            if (errorCode != 0)
            {
                if (ioException is null)
                    logger?.LogError($"{nameof(AsyncPageReadCallback)} error: {{errorCode}}", errorCode);
                else
                    logger?.LogError($"{nameof(AsyncPageReadCallback)} error: {{exception}}", Utility.GetCallbackExceptionDetail(ioException));
                RecordMainIndexRecoveryError($"chunk {result.chunkIndex} failed with error code {errorCode}", ioException);
            }
            else if (numBytes != 0 && numBytes < result.numBytesToRead)
            {
                // A transferred count below the requested length means part of the chunk still holds its pre-read
                // contents, so fail recovery rather than bring up a hash table that is missing buckets. A count of
                // zero means the device does not report one (see DeviceIOCompletionCallback), not a short read.
                logger?.LogError($"{nameof(AsyncPageReadCallback)} error: read {{numBytes}} of {{numBytesToRead}} bytes", numBytes, result.numBytesToRead);
                RecordMainIndexRecoveryError($"chunk {result.chunkIndex} read {numBytes} of {result.numBytesToRead} bytes");
            }
            if (result.TryClaimRetirement())
                recoveryCountdown.Decrement();
        }

        /// <summary>
        /// After an index checkpoint is loaded, delete its tentative entries, and the entries whose main-log address is below
        /// <paramref name="beginAddress"/>. Every other entry keeps its stored bits, which an index floor of <paramref name="beginAddress"/> expands to
        /// the same address.
        /// </summary>
        /// <param name="recoveryIndexFloor">An index floor that expands every entry of the checkpoint.</param>
        /// <param name="beginAddress">The BeginAddress that recovery restores.</param>
        internal unsafe void DeleteTentativeEntries(long recoveryIndexFloor = 0, long beginAddress = 0)
        {
            HashBucketEntry entry = default;

            int version = resizeInfo.version;
            var table_size_ = state[version].size;
            var ptable_ = state[version].tableAligned;

            for (long bucket = 0; bucket < table_size_; bucket++)
            {
                HashBucket* b = ptable_ + bucket;
                while (true)
                {
                    for (int bucket_entry = 0; bucket_entry < Constants.kOverflowBucketIndex; bucket_entry++)
                    {
                        entry.word = b->bucket_entries[bucket_entry];
                        if (entry.Tentative || (entry.word != 0 && !entry.IsReadCache && ExpandMainLogAddressFromFloor(entry.StoredAddress, recoveryIndexFloor) < beginAddress))
                            b->bucket_entries[bucket_entry] = 0;
                    }
                    // Reset any ephemeral bucket level locks
                    b->bucket_entries[Constants.kOverflowBucketIndex] &= (long)LogAddress.kStoredAddressBitMask;
                    if (b->bucket_entries[Constants.kOverflowBucketIndex] == 0) break;
                    b = (HashBucket*)overflowBucketsAllocator.GetPhysicalAddress(b->bucket_entries[Constants.kOverflowBucketIndex]);
                }
            }
        }
    }
}