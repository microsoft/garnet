// Copyright (c) Microsoft Corporation.
// Licensed under the MIT license.

#include <algorithm>
#include <cstring>
#include <type_traits>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <linux/fs.h>
#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <sched.h>
#include <stdio.h>
#include <time.h>
#include "file_linux.h"
#include "native_device_error.h"

namespace FASTER {
namespace environment {

namespace {
/// In-epoch submission yield budget. ScheduleOperation runs inside NativeDeviceImpl's epoch
/// protection; on transient kernel back-pressure during submission (libaio io_submit == 0,
/// uring io_uring_get_sqe == nullptr or io_uring_submit -EAGAIN/-EBUSY) we yield this many times
/// to absorb the common microsecond-scale drain latency, then UNWIND (return Status::Pending),
/// having submitted nothing. NativeDeviceImpl::SubmitWithEpoch (ReadAsync / WriteAsync) then waits
/// and retries WITHOUT holding the epoch/thread-id slot; SubmitOnceWithEpoch (TryReadAsync /
/// TryWriteAsync, which the managed completion threads use) returns Pending to its caller. Kept
/// small: with the ring sized to the throttle limit a sustained-full ring is exceptional, so we
/// favor releasing the epoch quickly over avoiding the per-retry io_context rebuild. Permanent
/// submission errors are surfaced immediately and not retried.
constexpr int kSubmitYieldBudget = 16;

/// Most completions one QueueRunFor call reaps before it returns, in both backends. A managed completion thread (drainer)
/// retries the submissions it deferred (NativeStorageDevice.RetryDeferredSubmissions), and polls the other rings it owns,
/// only between calls. Without a bound, a ring that always has completions ready would keep the call going, and those
/// waiting, for as long as that load lasts. Completions beyond the bound are not consumed: they stay in the ring for the
/// drainer's next call, which follows at once (after it polls its other rings, if it owns several) and does not block,
/// since a completion is ready. Large enough that the extra return costs nothing measurable when a drainer is saturated
/// (one return and yield per this many completions).
constexpr int kMaxReapEventsPerRun = 1024;
} // anonymous namespace

namespace {
// Max completions to reap per io_getevents in the opportunistic TryComplete()/TryCompleteFor()
// poll. Reaping >1 event per syscall amortises the io_getevents call + its kernel aio-context
// ring-lock across many completions when several are ready (bursty / lower-QD completion), and is
// harmless at the saturated peak (the poll simply returns fewer than the max). Fixed at 8
// (matching IO_BATCH_EVENTS, the dedicated-drainer reap batch).
constexpr int kTryCompleteBatchEvents = 8;
} // anonymous namespace

using namespace FASTER::core;

#ifdef _DEBUG
#define DCHECK_ALIGNMENT(o, l, b) \
do { \
  assert(reinterpret_cast<uintptr_t>(b) % device_alignment() == 0); \
  assert((o) % device_alignment() == 0); \
  assert((l) % device_alignment() == 0); \
} while (0)
#else
#define DCHECK_ALIGNMENT(o, l, b) do {} while(0)
#endif

namespace {
/// open(2) flags for a segment file.
///
/// O_DIRECT only bypasses the page cache. A completed O_DIRECT write can still be lost on power failure, because the block
/// allocation and file size that make it reachable are in memory until the file system commits them, and the data may be in
/// the disk's volatile cache. O_DSYNC makes each write complete only once both are durable, which is what the callers'
/// completion callbacks (log commit, checkpoint) take a completion to mean. Files deleted on close have nothing to recover.
int GetOpenFlags(const FileOptions& options) {
  int flags = 0;
  if(options.unbuffered) {
    flags |= O_DIRECT;
  }
  if(!options.delete_on_close) {
    flags |= O_DSYNC;
  }
  return flags;
}
} // anonymous namespace

Status File::Open(int flags, FileCreateDisposition create_disposition, bool* exists) {
  if(exists) {
    *exists = false;
  }

  int create_flags = GetCreateDisposition(create_disposition);

  // Probe file existence BEFORE open(); errno is unspecified after a successful open().
  // TOCTOU between stat() and open() is acceptable here: `exists` is informational only.
  bool file_existed_before_open = false;
  if (exists != nullptr) {
    struct stat st;
    file_existed_before_open = (::stat(filename_.c_str(), &st) == 0);
  }

  // OpenExisting on a missing file is a non-error: report via *exists=false + Status::Ok
  // (matches the Windows path).
  if (exists != nullptr && create_disposition == FileCreateDisposition::OpenExisting && !file_existed_before_open) {
    *exists = false;
    return Status::Ok;
  }

  /// Always unbuffered (O_DIRECT).
  fd_ = ::open(filename_.c_str(), flags | O_RDWR | create_flags, S_IRUSR | S_IWUSR);

  if(fd_ == -1) {
    int saved_errno = errno;
    native_device::set_last_error(
        "open('%s') failed: %d (%s). %s",
        filename_.c_str(), saved_errno, std::strerror(saved_errno),
        saved_errno == EACCES ? "Check directory and file permissions." :
        saved_errno == ENOSPC ? "Disk is full." :
        saved_errno == EINVAL && (flags & O_DIRECT) ? "Filesystem may not support O_DIRECT — try ext4/xfs, or pass disableFileBuffering=false." :
        "");
    return Status::IOError;
  }

  if (exists != nullptr) {
    *exists = file_existed_before_open;
  }

  Status result = GetDeviceAlignment();
  if(result != Status::Ok) {
    Close();
    return result;
  }
  owner_ = true;
  return result;
}

Status File::Close() {
  if(fd_ != -1) {
    int result = ::close(fd_);
    fd_ = -1;
    if(result == -1) {
      int error = errno;
      return Status::IOError;
    }
  }
  owner_ = false;
  return Status::Ok;
}

Status File::Delete() {
  int result = ::remove(filename_.c_str());
  if(result == -1) {
    int error = errno;
    return Status::IOError;
  }
  return Status::Ok;
}

Status File::Empty() {
  if(::ftruncate(fd_, 0) == -1) {
    return Status::IOError;
  }
  return Status::Ok;
}

Status File::GetDeviceAlignment() {
  // Probe the kernel's required direct-I/O alignment for this file and record it in
  // device_alignment_. Uses statx(STATX_DIOALIGN) on Linux 6.1+ when available; falls back
  // to 512 (also the default for pre-6.1 kernels and filesystems that do not populate the
  // statx alignment fields). Mismatches with the upper layer's pre-computed sector size are
  // caught by the C# Initialize cross-check.
  device_alignment_ = 512;

#if defined(__linux__) && defined(STATX_DIOALIGN)
  struct statx stx{};
  if (::statx(fd_, "", AT_EMPTY_PATH, STATX_DIOALIGN, &stx) == 0) {
    uint32_t required = std::max(stx.stx_dio_offset_align, stx.stx_dio_mem_align);
    if (required != 0) {
      // Round up to a power of two (the upper-layer bit-mask arithmetic assumes pow2).
      uint32_t pow2 = 512;
      while (pow2 < required) pow2 <<= 1;
      device_alignment_ = std::max<size_t>(device_alignment_, pow2);
    }
  }
#endif

  return Status::Ok;
}

int File::GetCreateDisposition(FileCreateDisposition create_disposition) {
  switch(create_disposition) {
  case FileCreateDisposition::CreateOrTruncate:
    return O_CREAT | O_TRUNC;
  case FileCreateDisposition::OpenOrCreate:
    return O_CREAT;
  case FileCreateDisposition::OpenExisting:
    return 0;
  default:
    assert(false);
    return 0; // not reached
  }
}

void QueueIoHandler::IoCompletionCallback(io_context_t ctx, struct iocb* iocb, long res,
    long res2) {
  auto callback_context = core::make_context_unique_ptr<IoCallbackContext>(
                            reinterpret_cast<IoCallbackContext*>(iocb));
  size_t bytes_transferred;
  Status return_status;
  if(res < 0) {
    return_status = Status::IOError;
    bytes_transferred = 0;
  } else {
    return_status = Status::Ok;
    bytes_transferred = res;
  }
  callback_context->callback(callback_context->caller_context, return_status, bytes_transferred);
}

bool QueueIoHandler::TryComplete() {
  // Compat scanner: walk all shards. Matches UringIoHandler::TryComplete() so
  // callers that don't know about sharding (e.g., AllocatorBase's throttle-wait
  // loop calling device.TryComplete() opportunistically) still observe
  // completions on shards >0.
  bool any = false;
  for (int i = 0; i < static_cast<int>(io_objects_.size()); ++i) {
    if (TryCompleteFor(i)) any = true;
  }
  return any;
}

bool QueueIoHandler::TryCompleteFor(int idx) {
  if (idx < 0 || idx >= static_cast<int>(io_objects_.size())) return false;
  io_context_t ctx = io_objects_[idx];
  if (ctx == 0) return false;
  struct timespec timeout;
  std::memset(&timeout, 0, sizeof(timeout));
  struct io_event events[kTryCompleteBatchEvents];
  // Reap up to a batch of ready completions in a single (non-blocking, timeout=0) io_getevents,
  // amortising the syscall + kernel aio-context ring-lock over many events. min_nr stays 1 so a
  // zeroed timeout makes this a pure poll (returns immediately with 0..max ready events).
  int result = ::io_getevents(ctx, 1, kTryCompleteBatchEvents, events, &timeout);
  if (result <= 0) return false;
  for (int i = 0; i < result; ++i) {
    io_callback_t callback = reinterpret_cast<io_callback_t>(events[i].data);
    callback(ctx, events[i].obj, events[i].res, events[i].res2);
  }
  return true;
}

#define IO_BATCH_EVENTS	8		/* number of events to batch up */

int QueueIoHandler::QueueRun(int timeout_secs) {
  // Compat: drain across all contexts. First context uses the full timeout; subsequent
  // contexts poll (timeout=0). This matches the legacy single-context behaviour for
  // num_contexts==1 (one ::io_getevents with the full timeout, batched up to
  // IO_BATCH_EVENTS).
  if (io_objects_.empty()) return 0;
  int total = 0;
  int first = QueueRunFor(0, timeout_secs);
  if (first > 0) total += first;
  for (int i = 1; i < static_cast<int>(io_objects_.size()); ++i) {
    int n = QueueRunFor(i, 0);
    if (n > 0) total += n;
  }
  return total > 0 ? total : first;
}

int QueueIoHandler::QueueRunFor(int idx, int timeout_secs) {
    if (idx < 0 || idx >= static_cast<int>(io_objects_.size())) {
      // Cold path: a drainer bound to a shard that does not exist can never reap a completion. Name
      // the condition so the managed drainer can distinguish it from an idle pass.
      native_device::set_last_error(
          "QueueRunFor: libaio context index %d is out of range (%d context(s) exist).",
          idx, static_cast<int>(io_objects_.size()));
      return -1;
    }
    io_context_t ctx = io_objects_[idx];
    if (ctx == 0) {
      native_device::set_last_error("QueueRunFor: libaio io_context for shard %d is null.", idx);
      return -1;
    }
    struct timespec timeout;
    timeout.tv_sec = timeout_secs;
    timeout.tv_nsec = 0;
    struct io_event events[IO_BATCH_EVENTS];
    struct io_event* ep;

    int ret = 0;		/* total number of events processed */
    int n;

    /*
     * Process io events and call the callbacks.
     * Try to batch the events up to IO_BATCH_EVENTS at a time.
     * Loop until we have read all the available events and called the callbacks.
     */
    do {
        int i;
        if ((n = ::io_getevents(ctx, 1, IO_BATCH_EVENTS, events, &timeout)) <= 0)
            break;
        ret += n;
        for (ep = events, i = n; i-- > 0; ep++) {
            io_callback_t callback = reinterpret_cast<io_callback_t>(ep->data);
            callback(ctx, ep->obj, ep->res, ep->res2);
        }
        // Only the first wait blocks: after a full batch, take what else is available and return, rather than wait
        // again. A callback above may have deferred a submission, which the managed completion thread retries only
        // once this returns; a second blocking wait on an idle ring would hold that retry for the whole timeout.
        timeout.tv_sec = 0;
        timeout.tv_nsec = 0;
        // For the same reason, return after kMaxReapEventsPerRun even if more are ready: a ring that never runs dry
        // would otherwise hold that retry for as long as its load lasts.
    } while (n == IO_BATCH_EVENTS && ret < kMaxReapEventsPerRun);

    if (ret) return ret;
    if (n < 0) {
        // A blocking io_getevents is interrupted whenever a signal lands on the drainer thread, which
        // is not a drain failure. Report it as an idle pass, matching the submission path.
        if (n == -EINTR) return 0;
        native_device::set_last_error("io_getevents on libaio shard %d failed: errno %d (%s).",
                                      idx, -n, std::strerror(-n));
    }
    return n;
}

namespace {

// No-op io_callback_t used by QueueIoHandler::Wake — frees the heap-allocated iocb that
// was submitted purely to unblock a sleeping io_getevents waiter.
void QueueWakeCompletionCallback(io_context_t, struct iocb* iocb, long /*res*/, long /*res2*/) {
    delete iocb;
}

} // namespace

int QueueIoHandler::Wake(int idx) {
    if (idx < 0 || idx >= static_cast<int>(io_objects_.size())) return -1;
    io_context_t ctx = io_objects_[idx];
    if (ctx == 0) return -1;
    int wake_fd = wake_fds_[idx];
    if (wake_fd < 0) return -1;
    // Submit a 0-byte read on /dev/null. The kernel completes it immediately (reads on
    // /dev/null always return 0 bytes), io_getevents wakes up, dispatches the callback
    // which frees the iocb. We allocate a fresh iocb each call because Wake() runs at
    // most once per Dispose() per context — the per-allocation cost is negligible vs the
    // ~1s stall it eliminates.
    static thread_local char dummy_buf[8] alignas(8) = {};
    struct iocb* wake_iocb = new struct iocb();
    ::io_prep_pread(wake_iocb, wake_fd, dummy_buf, 0, 0);
    ::io_set_callback(wake_iocb, &QueueWakeCompletionCallback);
    struct iocb* iocbs[1] = { wake_iocb };
    int res = ::io_submit(ctx, 1, iocbs);
    if (res != 1) {
        delete wake_iocb;
        return -1;
    }
    return 0;
}

Status QueueFile::Open(FileCreateDisposition create_disposition, const FileOptions& options,
                       QueueIoHandler* handler, bool* exists) {
  int flags = GetOpenFlags(options);
  RETURN_NOT_OK(File::Open(flags, create_disposition, exists));
  if(exists && !*exists) {
    return Status::Ok;
  }

  handler_ = handler;
  return Status::Ok;
}

Status QueueFile::Read(size_t offset, uint32_t length, uint8_t* buffer,
                       IAsyncContext& context, AsyncIOCallback callback) const {
  DCHECK_ALIGNMENT(offset, length, buffer);
#ifdef IO_STATISTICS
  ++read_count_;
  bytes_read_ += length;
#endif
  return const_cast<QueueFile*>(this)->ScheduleOperation(FileOperationType::Read, buffer,
         offset, length, context, callback);
}

Status QueueFile::Write(size_t offset, uint32_t length, const uint8_t* buffer,
                        IAsyncContext& context, AsyncIOCallback callback) {
  DCHECK_ALIGNMENT(offset, length, buffer);
#ifdef IO_STATISTICS
  bytes_written_ += length;
#endif
  return ScheduleOperation(FileOperationType::Write, const_cast<uint8_t*>(buffer), offset, length,
                           context, callback);
}

Status QueueFile::ScheduleOperation(FileOperationType operationType, uint8_t* buffer,
                                    size_t offset, uint32_t length, IAsyncContext& context,
                                    AsyncIOCallback callback) {
  // Defense-in-depth: refuse to submit to io_submit with an invalid fd. The
  // FileSystemSegmentBundle/OpenSegment fix in file_system_disk.h prevents a partially-
  // opened bundle from being committed to files_, so in well-behaved flows fd_ is always
  // valid here. This guard catches any future regression that re-introduces fd_=-1 on
  // the submit path — empirically, io_submit with aio_fildes=-1 has been observed to
  // hang inside libaio on some kernels instead of returning -EBADF synchronously, which
  // crashes the calling process.
  if (fd_ < 0) {
    return Status::IOError;
  }

  auto io_context = core::alloc_context<QueueIoHandler::IoCallbackContext>(sizeof(
                      QueueIoHandler::IoCallbackContext));
  if(!io_context.get()) return Status::OutOfMemory;

  IAsyncContext* caller_context_copy;
  RETURN_NOT_OK(context.DeepCopy(caller_context_copy));
  // Guards own io_context and caller_context_copy until io_submit returns 1; on every
  // failure path the destructors release both.
  auto caller_copy_guard = core::make_context_unique_ptr<IAsyncContext>(caller_context_copy);

  new(io_context.get()) QueueIoHandler::IoCallbackContext(operationType, fd_, offset, length,
      buffer, caller_context_copy, callback);

  struct iocb* iocbs[1];
  iocbs[0] = reinterpret_cast<struct iocb*>(io_context.get());

  // Pick a per-thread sharded io_context so each submitter primarily lands on its own
  // kernel io_context_t mutex. With num_contexts >= num_submitters, io_submit becomes
  // effectively contention-free at the kernel side.
  io_context_t ctx = handler_->pick_context();


  //   1            : kernel accepted; one completion will fire.
  //   0 or -EAGAIN : transient kernel ring full; brief in-epoch yield, then unwind.
  //                  The iocb is not queued; we still own it.
  //   other <0     : permanent error (EINVAL/EBADF/EIO); surface immediately.
  //
  // We MUST NOT surface transient EAGAIN to the caller as an error: the engine interprets
  // numBytes=0 as a short read, recursively retries via AsyncGetFromDiskCallback, and we
  // spiral into a positive feedback loop that backs up the ThreadPool and never drains.
  //
  // Two-stage backoff: first a short in-epoch yield budget (kSubmitYieldBudget sched_yield's) that
  // absorbs the common case where the kernel drainer frees a slot within microseconds — cheap,
  // and avoids tearing down/rebuilding the per-op io_context. If the ring is STILL full after
  // that budget (sustained saturation — only reachable when in-flight exceeds the ring depth,
  // which the throttle-sized ring normally prevents), we return Status::Pending. Nothing was
  // submitted, so the RAII guards below free io_context/caller_context_copy cleanly.
  // For ReadAsync / WriteAsync, NativeDeviceImpl::SubmitWithEpoch catches Pending, RELEASES the
  // epoch (and its thread-id slot) so other submitters and the drainer make progress, backs off,
  // and retries the whole op — re-resolving the segment bundle under fresh epoch protection. This
  // preserves their "submit either succeeds or returns a permanent error" contract toward the
  // managed layer while never holding the epoch across a long wait. TryReadAsync / TryWriteAsync
  // (SubmitOnceWithEpoch) instead return Pending to the managed layer: its completion threads must
  // not wait for ring room that only their own reaping frees, so they retry later themselves.
  int retries = 0;
  int result;
  while (true) {
    result = ::io_submit(ctx, 1, iocbs);
    if (result == 1) break;
    // Nothing was queued (result != 1), so retrying can never double-submit. -EINTR is not a
    // documented io_submit(2) error, but treat it as transient rather than failing the read.
    if (result < 0 && result != -EAGAIN && result != -EINTR) return Status::IOError;
    // result == 0 (ring full), -EAGAIN (kernel saying "try later"), or -EINTR (signal)
    if (retries >= kSubmitYieldBudget) {
      // Unwind: the caller retries outside the epoch, or returns Pending (see kSubmitYieldBudget).
      return Status::Pending;
    }
    ::sched_yield();
    ++retries;
  }

  // Ownership transferred to the kernel.
  caller_copy_guard.release();
  io_context.release();
  return Status::Ok;
}

#ifdef FASTER_URING

namespace {

// Dispatches one completion CQE to the user callback. Negative `io_res` becomes
// Status::IOError; non-negative carries the bytes-transferred count. Every submission
// must produce exactly one callback to balance the C# numPending counter.
inline void DispatchUringCqe(int io_res, UringIoHandler::IoCallbackContext* context) {
    static_assert(std::is_trivially_destructible<UringIoHandler::IoCallbackContext>::value,
                  "DispatchUringCqe relies on trivial destruction; route through "
                  "make_context_unique_ptr if a non-trivial member is added.");
    core::Status return_status;
    size_t bytes_transferred;
    if (io_res < 0) {
        return_status = core::Status::IOError;
        bytes_transferred = 0;
    } else {
        return_status = core::Status::Ok;
        bytes_transferred = static_cast<size_t>(io_res);
    }
    context->callback(context->caller_context, return_status, bytes_transferred);
    lss_allocator.Free(context);
}

} // anonymous namespace

bool UringIoHandler::TryComplete() {
  // Drain one CQE from any ring (compat: scans all rings).
  bool any = false;
  for (int i = 0; i < num_contexts(); ++i) {
    if (TryCompleteFor(i)) any = true;
  }
  return any;
}

bool UringIoHandler::TryCompleteFor(int idx) {
  if (idx < 0 || idx >= static_cast<int>(rings_.size())) return false;
  struct io_uring* ring = rings_[idx];
  if (ring == nullptr) return false;
  // cq_lock serialises peek + cqe_seen against the all-rings compat scanner so the same
  // CQE cannot be dispatched twice.
  SpinLock* cq_lock = cq_locks_[idx];
  struct io_uring_cqe* cqe = nullptr;
  cq_lock->Acquire();
  int res = io_uring_peek_cqe(ring, &cqe);
  if (res == 0 && cqe) {
    int io_res = cqe->res;
    auto* context = reinterpret_cast<UringIoHandler::IoCallbackContext*>(io_uring_cqe_get_data(cqe));
    io_uring_cqe_seen(ring, cqe);
    cq_lock->Release();
    // user_data == nullptr is the sentinel for wake-up SQEs (UringIoHandler::Wake) and
    // rewritten-after-failed-submit SQEs (ScheduleOperation error path). Must NOT
    // dispatch — there's no caller context to deliver to. Counts as a successful drain
    // so TryComplete()'s any-flag flips, matching the QueueRunFor semantics.
    if (context == nullptr) {
      return true;
    }
    DispatchUringCqe(io_res, context);
    return true;
  }
  cq_lock->Release();
  return false;
}

// Non-blocking batch drain of ONE ring (the caller's affine ring), reaping up to kCqeBatch
// completions in a single cq_lock section with dispatch moved outside the lock. This is the
// io_uring analogue of libaio's batched TryCompleteMine (io_getevents up to
// kTryCompleteBatchEvents): the inline submitter-thread completion path (Tsavorite
// CompletePending / AsyncGetFromDisk throttle-wait) reaps its own ring a batch at a time
// instead of one io_uring_peek_cqe per call, cutting per-completion cq_lock + peek overhead ~Nx.
// Mirrors QueueRunFor's phase-2 (snapshot-before-advance, dispatch-after-release) but is a single
// non-blocking pass (no wait, no drain-until-empty loop) so it stays a bounded poll.
bool UringIoHandler::TryCompleteMineBatch(int idx) {
  if (idx < 0 || idx >= static_cast<int>(rings_.size())) return false;
  struct io_uring* ring = rings_[idx];
  if (ring == nullptr) return false;
  SpinLock* cq_lock = cq_locks_[idx];

  constexpr unsigned kCqeBatch = 64;
  struct io_uring_cqe* cqes[kCqeBatch];
  struct DrainSlot {
    int io_res;
    UringIoHandler::IoCallbackContext* context;
  } snapshot[kCqeBatch];

  cq_lock->Acquire();
  unsigned n = io_uring_peek_batch_cqe(ring, cqes, kCqeBatch);
  if (n == 0) {
    cq_lock->Release();
    return false;
  }
  for (unsigned i = 0; i < n; ++i) {
    snapshot[i].io_res = cqes[i]->res;
    snapshot[i].context = reinterpret_cast<UringIoHandler::IoCallbackContext*>(
        io_uring_cqe_get_data(cqes[i]));
  }
  io_uring_cq_advance(ring, n);
  cq_lock->Release();

  // Dispatch outside the lock. null user_data marks wake-up / rewritten-after-failed-submit SQEs
  // (no caller context); skip them, exactly as TryCompleteFor / QueueRunFor do.
  for (unsigned i = 0; i < n; ++i) {
    if (snapshot[i].context == nullptr) continue;
    DispatchUringCqe(snapshot[i].io_res, snapshot[i].context);
  }
  return true;
}

int UringIoHandler::QueueRun(int timeout_secs) {
  // Compat: drain across all rings. First ring uses the full timeout; subsequent rings poll.
  if (rings_.empty()) return 0;
  int total = 0;
  int first = QueueRunFor(0, timeout_secs);
  if (first > 0) total += first;
  for (int i = 1; i < static_cast<int>(rings_.size()); ++i) {
    int n = QueueRunFor(i, 0);
    if (n > 0) total += n;
  }
  return total > 0 ? total : first;
}

int UringIoHandler::QueueRunFor(int idx, int timeout_secs) {
    // Blocking drain for one ring. The wait phase is lock-free (kernel wakes every blocked
    // thread on a CQE); peek+advance is serialised by cq_lock against the compat scanner.
    if (idx < 0 || idx >= static_cast<int>(rings_.size())) {
        native_device::set_last_error(
            "QueueRunFor: io_uring ring index %d is out of range (%d ring(s) exist).",
            idx, static_cast<int>(rings_.size()));
        return -1;
    }
    struct io_uring* ring = rings_[idx];
    if (ring == nullptr) {
        native_device::set_last_error("QueueRunFor: io_uring ring for shard %d is null.", idx);
        return -1;
    }
    SpinLock* cq_lock = cq_locks_[idx];

    int ret = 0;

    // Phase 1: wait up to `timeout_secs` for at least one CQE; do not consume.
    if (timeout_secs > 0) {
        if (ext_arg_supported_) {
            struct __kernel_timespec ts;
            ts.tv_sec = timeout_secs;
            ts.tv_nsec = 0;
            struct io_uring_cqe* wait_cqe = nullptr;
            (void)io_uring_wait_cqe_timeout(ring, &wait_cqe, &ts);
        } else {
            // Without IORING_FEAT_EXT_ARG the kernel cannot carry the timeout in io_uring_enter, so
            // liburing emulates it by taking an SQE, writing a timeout request with a reserved
            // user_data and flushing the SQ. That is unusable here on two counts: submitters mutate
            // the same SQ under sq_lock, which this path does not hold, and the reserved user_data is
            // non-null so the batch dispatch below would treat it as a caller context. Poll the CQ
            // instead. The wait only saves wakeups; Wake() posts a CQE, so shutdown still unblocks
            // within one sleep interval.
            constexpr long kPollIntervalNs = 1000000;
            const long iterations = static_cast<long>(timeout_secs) * 1000;
            for (long i = 0; i < iterations && io_uring_cq_ready(ring) == 0; ++i) {
                struct timespec poll_backoff { 0, kPollIntervalNs };
                (void)nanosleep(&poll_backoff, nullptr);
            }
        }
    }

    // Phase 2: batch-drain. The current scheme amortizes one cq_lock acquire/release across
    // up to kCqeBatch CQEs (libaio's io_getevents pulls up to 128 per syscall; this is the
    // io_uring equivalent). Just as important, the snapshot-then-advance-then-release pattern
    // moves the user callback dispatch OUT of the locked section so submitters that need the
    // ring aren't blocked by callback latency. Without batching, a single drainer caps the
    // ring at ~340K IOPS on this hardware even though libaio at ct=1 saturates at ~750K;
    // with batching the per-CQE lock cost goes away and the gap closes substantially.
    //
    // Snapshot BEFORE io_uring_cq_advance: once advanced the kernel may reuse the CQ slots,
    // so the cqe pointers (which point into the CQ ring) become dangling.
    constexpr unsigned kCqeBatch = 64;
    struct io_uring_cqe* cqes[kCqeBatch];
    struct DrainSlot {
        int io_res;
        UringIoHandler::IoCallbackContext* context;
    } snapshot[kCqeBatch];

    // Reap at most kMaxReapEventsPerRun per call, even when more are ready, so that the managed completion thread gets to
    // retry the submissions it deferred and to poll its other rings: see kMaxReapEventsPerRun. Each batch takes at most
    // what is left of that bound, so a call never reaps more.
    while (ret < kMaxReapEventsPerRun) {
        const unsigned left = static_cast<unsigned>(kMaxReapEventsPerRun - ret);
        cq_lock->Acquire();
        unsigned n = io_uring_peek_batch_cqe(ring, cqes, left < kCqeBatch ? left : kCqeBatch);
        if (n == 0) {
            cq_lock->Release();
            break;
        }
        for (unsigned i = 0; i < n; ++i) {
            snapshot[i].io_res = cqes[i]->res;
            snapshot[i].context = reinterpret_cast<UringIoHandler::IoCallbackContext*>(
                io_uring_cqe_get_data(cqes[i]));
        }
        io_uring_cq_advance(ring, n);
        cq_lock->Release();

        // Dispatch outside the lock. user_data == nullptr marks the wake-up SQE
        // (UringIoHandler::Wake) and rewritten-after-failed-submit SQEs — both carry no
        // caller context and must be skipped, never dispatched.
        for (unsigned i = 0; i < n; ++i) {
            if (snapshot[i].context == nullptr) {
                ++ret;
                continue;
            }
            DispatchUringCqe(snapshot[i].io_res, snapshot[i].context);
            ++ret;
        }
    }

    return ret;
}

int UringIoHandler::Wake(int idx) {
    if (idx < 0 || idx >= static_cast<int>(rings_.size())) return -1;
    struct io_uring* ring = rings_[idx];
    if (ring == nullptr) return -1;
    SpinLock* sq_lock = sq_locks_[idx];

    sq_lock->Acquire();
    struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
    if (sqe == nullptr) {
        sq_lock->Release();
        return -1;
    }
    io_uring_prep_nop(sqe);
    // user_data = nullptr is the sentinel for "wake-up; do not dispatch a callback"
    // recognised by the QueueRunFor drain loop.
    io_uring_sqe_set_data(sqe, nullptr);
    int res = io_uring_submit(ring);
    sq_lock->Release();
    // io_uring_submit flushes all pending SQEs and returns the count; any res >= 1 means our
    // wake no-op reached the kernel (it may also have flushed stale no-ops in front of it).
    return res >= 1 ? 0 : -1;
}

Status UringFile::Open(FileCreateDisposition create_disposition, const FileOptions& options,
                       UringIoHandler* handler, bool* exists) {
  int flags = GetOpenFlags(options);
  RETURN_NOT_OK(File::Open(flags, create_disposition, exists));
  if(exists && !*exists) {
    return Status::Ok;
  }

  handler_ = handler;
  return Status::Ok;
}

Status UringFile::Read(size_t offset, uint32_t length, uint8_t* buffer,
                       IAsyncContext& context, AsyncIOCallback callback) const {
  DCHECK_ALIGNMENT(offset, length, buffer);
#ifdef IO_STATISTICS
  ++read_count_;
  bytes_read_ += length;
#endif
  return const_cast<UringFile*>(this)->ScheduleOperation(FileOperationType::Read, buffer,
         offset, length, context, callback);
}

Status UringFile::Write(size_t offset, uint32_t length, const uint8_t* buffer,
                        IAsyncContext& context, AsyncIOCallback callback) {
  DCHECK_ALIGNMENT(offset, length, buffer);
#ifdef IO_STATISTICS
  bytes_written_ += length;
#endif
  return ScheduleOperation(FileOperationType::Write, const_cast<uint8_t*>(buffer), offset, length,
                           context, callback);
}

Status UringFile::ScheduleOperation(FileOperationType operationType, uint8_t* buffer,
                                    size_t offset, uint32_t length, IAsyncContext& context,
                                    AsyncIOCallback callback) {
  auto io_context = alloc_context<UringIoHandler::IoCallbackContext>(sizeof(UringIoHandler::IoCallbackContext));
  if (!io_context.get()) return Status::OutOfMemory;

  IAsyncContext* caller_context_copy;
  RETURN_NOT_OK(context.DeepCopy(caller_context_copy));
  // Guard owns caller_context_copy until io_uring_submit confirms our SQE was flushed (res >= 1).
  auto caller_copy_guard = core::make_context_unique_ptr<IAsyncContext>(caller_context_copy);

  bool is_read = operationType == FileOperationType::Read;
  new(io_context.get()) UringIoHandler::IoCallbackContext(is_read, fd_, buffer, length, offset, caller_context_copy, callback);

  // pick_ring distributes submissions across rings via atomic round-robin (single ring under N=1).
  struct io_uring* ring = nullptr;
  SpinLock* sq_lock = nullptr;
  handler_->pick_ring(ring, sq_lock);

  // Acquire an SQE. io_uring_get_sqe returns nullptr when the SQ ring is full; brief in-lock-free
  // yield budget, then unwind — same rationale and contract as the libaio path
  // (QueueFile::ScheduleOperation): a short yield burst absorbs the common transient, and a
  // sustained-full ring returns Status::Pending, which the caller retries WITHOUT holding the
  // epoch, or returns (see kSubmitYieldBudget). Nothing has been committed to the ring at this point
  // (no SQE obtained), so the RAII guards free io_context/caller_context_copy on the Pending
  // return. sq_lock is released before yielding/unwinding so other submitters are not blocked.
  struct io_uring_sqe* sqe = nullptr;
  int retries = 0;
  while (true) {
    sq_lock->Acquire();
    sqe = io_uring_get_sqe(ring);
    if (sqe != nullptr) break;
    sq_lock->Release();
    if (retries >= kSubmitYieldBudget) {
      // Sustained-full SQ ring: unwind (Pending); the caller retries outside the epoch, or returns Pending.
      return Status::Pending;
    }
    ::sched_yield();
    ++retries;
  }
  // sq_lock is held; sqe is non-null.

  if (is_read) {
    io_uring_prep_readv(sqe, fd_, &io_context->vec_, 1, offset);
  } else {
    io_uring_prep_writev(sqe, fd_, &io_context->vec_, 1, offset);
  }
  io_uring_sqe_set_data(sqe, io_context.get());

  // Submit. NOTE: the invariant described here holds for the NON-SQPOLL path only; the SQPOLL branch
  // below has different semantics (see its inline comment). io_uring_submit() flushes SQEs pending in
  // this ring's SQ ring (everything between the kernel-consumed head and our just-prepared SQE at the
  // tail) and returns the COUNT consumed —
  // but that count is NOT an authoritative "our SQE reached the kernel" signal: io_uring_submit()
  // may PARTIALLY consume (return a positive count < pending) under kernel backpressure, so res >= 1
  // can be true while OUR tail SQE is still pending. The authoritative signal is an EMPTY SQ:
  // io_uring_sq_ready(ring) == 0 means every SQE up to and including ours was consumed.
  //
  // CRITICAL: we hold sq_lock across the ENTIRE submit-retry burst and do NOT release it while
  // yielding. If we dropped the lock, a peer submitter sharing this ring could flush our
  // prepared-but-unsubmitted SQE; our own retry would then observe an empty SQ / res 0, misread it
  // as "nothing submitted", rewrite our SQE to a no-op, and free an io_context whose IO is already
  // in flight in the kernel -> use-after-free when the drainer dispatches the completion. Holding
  // sq_lock guarantees no peer touches our SQE, so sq_ready == 0 is an unambiguous success. The
  // completion drainers use a SEPARATE cq_lock (QueueRunFor / TryCompleteMineBatch), so holding
  // sq_lock here never blocks CQ draining; a transient CQ-full -EAGAIN/-EBUSY clears as the drainers
  // free CQ space while we yield.
  //
  // On sustained transient (-EAGAIN/-EBUSY past the yield budget) we UNWIND (Status::Pending) exactly
  // like the get_sqe / libaio paths so we never spin on submit while holding the epoch and thread-id
  // slot. Both the unwind path and a permanent submit error rewrite our still-pending SQE to a no-op
  // with null user_data (skipped by the drainer) so a later submit cannot dispatch a completion
  // against the io_context we are about to free; the next successful submit flushes that no-op
  // harmlessly. This rewrite is safe precisely because sq_ready > 0 proves our SQE was never consumed.
  int res = 0;
  bool submitted;
  bool permanent = false;
  if (handler_->sqpoll()) {
    // SQPOLL: a kernel thread polls the SQ and consumes SQEs ASYNCHRONOUSLY, so the two assumptions
    // the non-SQPOLL path relies on both break:
    //   (1) io_uring_sq_ready() is not a synchronous "consumed" signal — it can read > 0 right after
    //       submit simply because the poll thread has not advanced the kernel head yet; and
    //   (2) the SQE must NEVER be rewritten after submit — the poll thread may read our readv/writev
    //       the instant io_uring_submit()'s flush advances the SQ tail, so the no-op rewrite trick
    //       would race the kernel and, if we then freed io_context, cause a use-after-free.
    // io_uring_submit()'s internal flush UNCONDITIONALLY publishes our SQE (advances ktail to the
    // tail) before any syscall; the syscall it may issue only (re)wakes a parked poll thread. Hence
    // once we call submit our SQE is owned by the kernel regardless of the return value — we retry
    // only to redeliver the wakeup, and always treat the op as submitted. SQ-full backpressure is
    // already handled above by io_uring_get_sqe returning nullptr.
    //
    // Every negative return is retried, not just -EAGAIN/-EBUSY: the enter that carries
    // IORING_ENTER_SQ_WAKEUP is only issued when the kernel has flagged the poll thread as parked,
    // so a failure can leave the SQE published with the poller still asleep. With no later submit to
    // redeliver the wakeup, that IO would never complete and Dispose's drain-wait would hang.
    // Retrying is safe: liburing recomputes the pending count from the ring, so while our SQE is
    // unconsumed the retry re-issues the wakeup.
    //
    // Retries are bounded to a few yields because the failures here are terminal rather than
    // transient: an enter carrying only IORING_ENTER_SQ_WAKEUP never waits, so it cannot return
    // -EINTR (documented only for IORING_ENTER_GETEVENTS), and the rest are permanent —
    // -EOWNERDEAD once the poll thread has been killed, -EBADF / -ENXIO / -EINVAL / -EOPNOTSUPP
    // otherwise. Waiting longer cannot turn such a failure into a success, and sq_lock and the
    // epoch are held throughout, so a larger budget would only stall the ring and block epoch
    // reclamation before reaching the same outcome. On exhaustion the op is still reported submitted,
    // because the kernel owns the SQE. While the poll thread is merely parked the next submit on this
    // ring redelivers the wakeup and the SQE is consumed then. Once it is gone (-EOWNERDEAD) nothing
    // redelivers: that ring accepts IOs whose completions never arrive. Failing them individually would
    // not restore correctness — everything already in flight on the ring is lost with it, and the kernel
    // holds the only reference to those contexts (their user_data), so there is nothing to enumerate.
    // NativeStorageDevice.Dispose bounds its drain so a ring in this state cannot hang teardown.
    // The condition is reported once per device, with the errno and its consequence.
    int submit_retries = 0;
    while (true) {
      res = io_uring_submit(ring);
      if (res >= 0) break;                                   // awake: pending count; parked: wakeup delivered
      if (submit_retries >= kSubmitYieldBudget) break;        // gave up redelivering; SQE already published
      ::sched_yield();
      ++submit_retries;
    }
    if (res < 0 && handler_->TryClaimSqPollWakeFailureReport()) {
      // pick_ring_index returns this thread's cached affine ring, i.e. the one just submitted to.
      fprintf(stderr,
              "Tsavorite native device: io_uring SQPOLL wakeup failed on ring %d with errno %d; the "
              "kernel owns the submitted entry, so this ring may accept IOs whose completions never "
              "arrive. Reported once per device.\n",
              handler_->pick_ring_index(), -res);
    }
    submitted = true;
  } else {
    // Acceptance is decided by io_uring_sq_ready(), not by the submit return value. That helper is
    // sqe_tail - *khead: it measures against the KERNEL head, not against ktail. io_uring_submit()'s
    // internal flush only advances ktail, so the flush alone can never drive it to zero — only the
    // kernel consuming SQEs can. sq_lock is held throughout, so our SQE is the last one produced, and
    // the kernel consumes in order. Hence sq_ready == 0 proves the kernel took ours, and sq_ready > 0
    // proves it did not — covering a short submit that consumed only a preceding stale no-op, and an
    // io_uring_enter that returned an error without consuming anything.
    int submit_retries = 0;
    while (true) {
      res = io_uring_submit(ring);
      if (io_uring_sq_ready(ring) == 0) break;                 // kernel consumed our SQE (and any stale nop)
      // Reaching here means our SQE was NOT consumed, so retrying can never double-submit. -EINTR
      // (io_uring_enter interrupted by a signal — routine in a managed process) is transient like
      // -EAGAIN/-EBUSY: surfacing it as a permanent IO error would fail an otherwise healthy read.
      if (res < 0 && res != -EAGAIN && res != -EBUSY && res != -EINTR) break;  // permanent submit error
      if (submit_retries >= kSubmitYieldBudget) break;         // sustained transient; unwind (our SQE still pending)
      ::sched_yield();
      ++submit_retries;
    }
    submitted = io_uring_sq_ready(ring) == 0;
    permanent = !submitted && res < 0 && res != -EAGAIN && res != -EBUSY && res != -EINTR;
    if (!submitted) {
      // Our SQE was never consumed (sq_ready > 0 and we held sq_lock throughout). Rewrite it to a
      // no-op (the drain loop skips null user_data) so a later submit cannot reference the io_context
      // we free on return. Safe to mutate `sqe`: we still hold sq_lock and the kernel only observes it
      // on the next io_uring_submit.
      io_uring_prep_nop(sqe);
      io_uring_sqe_set_data(sqe, nullptr);
    }
  }
  sq_lock->Release();
  if (!submitted) {
    // RAII frees io_context/caller_context_copy on return. Sustained transient -> Pending: the caller
    // retries the whole op outside the epoch, or returns Pending; a permanent error surfaces to the caller.
    return permanent ? Status::IOError : Status::Pending;
  }

  // Our SQE reached the kernel: ownership transferred.
  caller_copy_guard.release();
  io_context.release();
  return Status::Ok;
}

#endif

#undef DCHECK_ALIGNMENT

}
} // namespace FASTER::environment
