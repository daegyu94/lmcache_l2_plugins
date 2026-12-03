// SPDX-License-Identifier: Apache-2.0
//! One kvlog device in the v4 format: superblocks, segment log, run I/O and
//! a read-first I/O queue. Rust counterpart of the Python `DeviceLog`
//! (`lmcache_l2_plugins/kvlog/device.py`); comments there apply here.
//!
//! Segment bookkeeping is guarded by `st`. Which identities live in a
//! segment belongs to the engine. Objects that go to one device together
//! form a run: contiguous space, written and read back as one request, or
//! on the ring as parts the block queue takes unsplit (`max_io`). Runs go
//! through one io_uring per device; superblock, segment header, tombstone
//! and scan I/O stay synchronous (`pread`/`pwrite`).

use std::alloc::{self, Layout};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use io_uring::{opcode, types, IoUring};
use xxhash_rust::xxh3::xxh3_64;

use crate::format::*;

/// A run never exceeds these, keeping iovec counts under IOV_MAX.
pub const MAX_RUN_OBJECTS: usize = 256;
pub const MAX_RUN_BYTES: u64 = 64 << 20;
pub const TOMBSTONE_BYTES: u64 = OBJECT_HEADER_BYTES as u64;
const PROBE_BYTES: u64 = 1 << 20;

/// Lock a mutex, ignoring poisoning: a panic is caught at the thread
/// boundary, and the state it guarded stays usable as in Python.
pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Page-aligned heap buffer for O_DIRECT I/O.
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    cap: usize,
}

// SAFETY: the buffer exclusively owns its allocation.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    pub fn new(size: usize) -> Self {
        let cap = align_up(size.max(1) as u64, READ_ALIGN as u64) as usize;
        let layout = Layout::from_size_align(cap, READ_ALIGN).expect("buffer layout");
        // SAFETY: the layout has a non-zero size.
        let p = unsafe { alloc::alloc_zeroed(layout) };
        let ptr = NonNull::new(p).unwrap_or_else(|| alloc::handle_alloc_error(layout));
        AlignedBuf { ptr, cap }
    }

    /// The first `size` bytes, growing (in 1 MiB steps) if needed.
    pub fn view(&mut self, size: usize) -> &mut [u8] {
        if size > self.cap {
            *self = AlignedBuf::new(align_up(size as u64, 1 << 20) as usize);
        }
        // SAFETY: `ptr` is valid and initialized (zeroed) for `cap >= size`
        // bytes and uniquely borrowed through `&mut self`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), size) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.cap, READ_ALIGN).expect("buffer layout");
        // SAFETY: allocated in `new` with this exact layout.
        unsafe { alloc::dealloc(self.ptr.as_ptr(), layout) }
    }
}

fn retry_eintr(f: impl Fn() -> isize) -> io::Result<usize> {
    loop {
        let n = f();
        if n >= 0 {
            return Ok(n as usize);
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

fn iov(ptr: *const u8, len: usize) -> libc::iovec {
    libc::iovec {
        iov_base: ptr as *mut libc::c_void,
        iov_len: len,
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SegState {
    Free,
    Open,
    Sealed,
}

#[derive(Clone, Debug)]
pub struct Segment {
    pub state: SegState,
    pub epoch: u64,
    pub write_off: u64,
    pub pending_writes: u32,
    /// Tombstones in this segment. Reclaim carries the ones still needed
    /// (an object record older than them exists elsewhere) forward.
    pub deletes: u64,
    /// Oldest object record (tombstones excluded); 0 when there is none.
    pub min_seq: u64,
    pub max_seq: u64,
    pub delete_seq_max: u64,
    /// Highest tombstone seq per ident held here; set by the engine after a
    /// tombstone write and rebuilt by `scan`.
    pub tombstones: HashMap<[u8; 16], u64>,
    /// Gang of the newest gang-drop tombstone per ident held here (a
    /// delete's has none), so a carried copy keeps it for recovery's gang
    /// check.
    pub tomb_gangs: HashMap<[u8; 16], u64>,
    /// Reclaim dropped this segment's objects and is releasing it: nothing
    /// may be put back into it (a delete rollback checks this).
    pub reclaiming: bool,
    /// Reclaim carried this segment's needed tombstones already: a sealed
    /// segment gets no new records, so a retry need not carry them again.
    pub carried: bool,
    /// Gang tombstones `(device, ident, seq, gang)` that must land before
    /// this victim may be released (no space when reclaim dropped them).
    pub owed: Vec<(usize, [u8; 16], u64, u64)>,
}

impl Default for Segment {
    fn default() -> Self {
        Segment {
            state: SegState::Free,
            epoch: 0,
            write_off: SEGMENT_HEADER_BYTES as u64,
            pending_writes: 0,
            deletes: 0,
            min_seq: 0,
            max_seq: 0,
            delete_seq_max: 0,
            tombstones: HashMap::new(),
            tomb_gangs: HashMap::new(),
            reclaiming: false,
            carried: false,
            owed: Vec::new(),
        }
    }
}

pub struct DevState {
    pub segments: Vec<Segment>,
    pub free: VecDeque<usize>,
    pub open_seg: Option<usize>,
    /// Invalidation failures are counted separately: an interleaved
    /// successful I/O must not erase a persistent bad segment.
    pub release_failures: u32,
    /// Live segments where scan resynced past a torn record, or where a
    /// write failed (`mark_torn`). While any remains, close leaves the
    /// device dirty so the next open resyncs again (sticky dirty).
    pub torn: HashSet<usize>,
}

/// Segments of one scan: `(seg, epoch, [(offset, record)])`.
pub type ScanSegments = Vec<(usize, u64, Vec<(u64, RecordHeader)>)>;

/// Why a device could not be opened. `Value` mirrors Python's ValueError
/// (refused device; aborts the pool), `Io` its OSError (failed slot).
#[derive(Debug)]
pub enum OpenError {
    Value(String),
    Io(io::Error),
}

impl From<io::Error> for OpenError {
    fn from(e: io::Error) -> Self {
        OpenError::Io(e)
    }
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenError::Value(s) => f.write_str(s),
            OpenError::Io(e) => write!(f, "{e}"),
        }
    }
}

pub struct DeviceOpts {
    pub pool_name: String,
    pub capacity_bytes: u64,
    pub segment_bytes: u64,
    pub align: u64,
    pub use_odirect: bool,
    pub format_if_empty: bool,
    pub io_threads: usize,
    pub max_inflight_bytes: u64,
    pub write_age_ms: u64,
    pub verify_on_read: bool,
}

/// One request of a run: `len` bytes at device offset `off`.
struct Part {
    off: u64,
    iov: Vec<libc::iovec>,
    len: usize,
}

/// Cut the run `v` at device offset `off` into requests of at most `max`
/// bytes (a multiple of 4 KiB, so every cut stays O_DIRECT aligned).
fn split(v: &[libc::iovec], off: u64, max: usize) -> Vec<Part> {
    let mut parts = vec![Part {
        off,
        iov: Vec::new(),
        len: 0,
    }];
    for x in v {
        let (mut base, mut left) = (x.iov_base as usize, x.iov_len);
        while left > 0 {
            let last = parts.last_mut().expect("one part at least");
            if last.len == max {
                let off = last.off + max as u64;
                parts.push(Part {
                    off,
                    iov: Vec::new(),
                    len: 0,
                });
                continue;
            }
            let take = left.min(max - last.len);
            last.iov.push(iov(base as *const u8, take));
            last.len += take;
            base += take;
            left -= take;
        }
    }
    parts
}

/// One run on the ring. It owns the header and tail scratch the kernel
/// reads or writes; payload memory stays owned by the op. Both must stay
/// valid until its completion. The ring issues it as `parts`, each at
/// most the device's largest unsplit request (`Device::max_io`).
pub struct RunIo {
    write: bool,
    off: u64,
    /// The whole run as one vector, for `run_sync`.
    #[cfg(test)]
    iov: Vec<libc::iovec>,
    parts: Vec<Part>,
    total: usize,
    /// `(main, tail)` bytes per object (see `Device::plan`).
    plans: Vec<(usize, usize)>,
    hdrs: AlignedBuf,
    tails: AlignedBuf,
    /// Test seam: a raw fd in place of the device file (-1 fails with
    /// EBADF in the kernel; a pipe stalls).
    #[cfg(test)]
    fd: Option<i32>,
}

impl RunIo {
    /// Test seam: read `buf` from `fd` (a pipe models a stalled device).
    #[cfg(test)]
    pub fn read_fd(fd: i32, buf: &mut [u8]) -> RunIo {
        let v = vec![iov(buf.as_mut_ptr(), buf.len())];
        RunIo {
            write: false,
            off: 0,
            parts: split(&v, 0, usize::MAX),
            #[cfg(test)]
            iov: v,
            total: buf.len(),
            plans: Vec::new(),
            hdrs: AlignedBuf::new(0),
            tails: AlignedBuf::new(0),
            fd: Some(fd),
        }
    }

    /// The SQE of part `i`.
    fn sqe(&self, i: usize, user_data: u64) -> io_uring::squeue::Entry {
        let p = &self.parts[i];
        let (ptr, len) = (p.iov.as_ptr(), p.iov.len() as u32);
        #[cfg(test)]
        if let Some(fd) = self.fd {
            let fd = types::Fd(fd);
            return if self.write {
                opcode::Writev::new(fd, ptr, len).offset(p.off).build()
            } else {
                opcode::Readv::new(fd, ptr, len).offset(p.off).build()
            }
            .user_data(user_data);
        }
        // The device file is registered at index 0 of its ring.
        let fd = types::Fixed(0);
        if self.write {
            opcode::Writev::new(fd, ptr, len).offset(p.off).build()
        } else {
            opcode::Readv::new(fd, ptr, len).offset(p.off).build()
        }
        .user_data(user_data)
    }
}

/// Per-object results, and whether the device failed (`None` when no I/O
/// was attempted, e.g. a full device).
pub type OpResult = (Vec<bool>, Option<bool>);

/// A queued run read or write, executed on the device's ring thread.
/// `start` and `finish` run on that thread and must not block on I/O.
///
/// # Safety
///
/// The kernel reads or writes the memory a `RunIo` from `start` points at
/// until its completion. Every buffer it references that `RunIo` does not
/// own (the payloads) must stay valid, unmoved and otherwise unaccessed
/// until `finish` is called for it.
pub unsafe trait Op: Send {
    /// Build the request, or finish without one (`Err`).
    fn start(&mut self) -> Result<RunIo, OpResult>;
    /// Classify the completed request (`res`: bytes moved, or the error).
    fn finish(&mut self, io: RunIo, res: io::Result<usize>) -> OpResult;
    /// Receive the per-object results (all false if the op never ran).
    fn done(self: Box<Self>, results: Vec<bool>);
}

struct Queued {
    op: Box<dyn Op>,
    nbytes: u64,
    count: usize,
    t_enqueue: Instant,
}

#[derive(Default)]
struct QState {
    reads: VecDeque<Queued>,
    writes: VecDeque<Queued>,
    inflight_read_bytes: u64,
    inflight_read_ops: u32,
    inflight_write_bytes: u64,
    inflight_write_ops: u32,
    read_owed: bool,
    stopping: bool,
    consecutive_errors: u32,
    /// Test seam: the most read bytes ever in flight.
    #[cfg(test)]
    peak_read_bytes: u64,
}

struct IoQueue {
    st: Mutex<QState>,
    read_cap: u64,
    write_cap: u64,
    write_age: Duration,
    /// eventfd that wakes the ring thread for a new op or shutdown.
    wake: OwnedFd,
}

/// `user_data` of the ring's eventfd read.
const WAKE: u64 = u64::MAX;
/// Resubmissions of a run after -EINTR/-EAGAIN before it counts as failed.
const MAX_RESUBMITS: u32 = 16;

/// Ops of each kind (read, write) that may be in flight past the byte caps.
const MIN_OPS_PER_KIND: u32 = 2;

impl IoQueue {
    /// Choose the next kind (`Some(is_read)`), or `None` if nothing can
    /// start. Reads have priority, but a write that waited `write_age` goes
    /// first, at most once in a row (`read_owed`). Each kind always keeps
    /// `MIN_OPS_PER_KIND` ops in flight, even when one op exceeds its byte cap.
    fn pick(&self, s: &mut QState) -> Option<bool> {
        let read_ok = !s.reads.is_empty()
            && (s.inflight_read_bytes < self.read_cap || s.inflight_read_ops < MIN_OPS_PER_KIND);
        let write_ok = !s.writes.is_empty()
            && (s.inflight_write_bytes < self.write_cap || s.inflight_write_ops < MIN_OPS_PER_KIND);
        if !read_ok && !write_ok {
            return None;
        }
        let aged = write_ok
            && !self.write_age.is_zero()
            && !s.read_owed
            && s.writes[0].t_enqueue.elapsed() >= self.write_age;
        if write_ok && (!read_ok || aged) {
            if aged && read_ok {
                s.read_owed = true;
            }
            return Some(false);
        }
        s.read_owed = false;
        Some(true)
    }

    fn wake(&self) {
        let one: u64 = 1;
        // SAFETY: writes 8 bytes from a valid local to our eventfd.
        unsafe { libc::write(self.wake.as_raw_fd(), (&one as *const u64).cast(), 8) };
    }

    /// Release an op's remaining budget (`charged` bytes and the op),
    /// update the error streak, then complete it.
    fn complete(
        &self,
        q: Queued,
        is_read: bool,
        (results, io_failed): OpResult,
        charged: u64,
        path: &str,
    ) {
        {
            let mut s = lock(&self.st);
            if is_read {
                s.inflight_read_bytes -= charged;
                s.inflight_read_ops -= 1;
            } else {
                s.inflight_write_bytes -= charged;
                s.inflight_write_ops -= 1;
            }
            // None: no I/O was attempted (device full); it must
            // neither reset the streak nor add to it.
            if let Some(failed) = io_failed {
                s.consecutive_errors = if failed { s.consecutive_errors + 1 } else { 0 };
            }
        }
        if catch_unwind(AssertUnwindSafe(|| q.op.done(results))).is_err() {
            log_err(format_args!(
                "kvlog: completion callback panicked on {path}"
            ));
        }
    }

    /// The device's ring thread: start ops while `pick` allows, queue
    /// their parts, keep up to `depth` parts in the kernel (one
    /// `io_uring_enter` per batch), reap CQEs and complete each op when
    /// its last part is back. A part's bytes leave the budget when it
    /// completes, so the device keeps a budget's worth in flight however
    /// large the runs are. An eventfd read stays armed so a new op or
    /// shutdown wakes the wait.
    fn ring_loop(&self, ring: &mut IoUring, depth: usize, path: &str) {
        // `user_data` of a part: run slot (high 32 bits), part index.
        let mut runs: Vec<Option<Live>> = Vec::new();
        let mut free: Vec<usize> = Vec::new();
        let mut live = 0;
        let mut pending: VecDeque<(usize, usize)> = VecDeque::new();
        let mut in_kernel = 0;
        let mut wake_buf = [0u8; 8];
        let mut wake_armed = false;
        let mut cqes = Vec::new();
        loop {
            if !wake_armed {
                let sqe =
                    opcode::Read::new(types::Fd(self.wake.as_raw_fd()), wake_buf.as_mut_ptr(), 8)
                        .build()
                        .user_data(WAKE);
                // SAFETY: `wake_buf` outlives the request: the loop only
                // returns after reaping it.
                unsafe { ring.submission().push(&sqe) }.expect("ring has room for the wake");
                wake_armed = true;
            }
            let mut started = Vec::new();
            {
                let mut s = lock(&self.st);
                if s.stopping && live == 0 {
                    break;
                }
                while !s.stopping {
                    let Some(is_read) = self.pick(&mut s) else {
                        break;
                    };
                    let q = if is_read {
                        s.reads.pop_front()
                    } else {
                        s.writes.pop_front()
                    }
                    .expect("picked queue is not empty");
                    if is_read {
                        s.inflight_read_bytes += q.nbytes;
                        s.inflight_read_ops += 1;
                        #[cfg(test)]
                        {
                            s.peak_read_bytes = s.peak_read_bytes.max(s.inflight_read_bytes);
                        }
                    } else {
                        s.inflight_write_bytes += q.nbytes;
                        s.inflight_write_ops += 1;
                    }
                    started.push((q, is_read));
                }
            }
            let mut finished_early = false;
            for (mut q, is_read) in started {
                match catch_unwind(AssertUnwindSafe(|| q.op.start())) {
                    Ok(Ok(io)) => {
                        let n = io.parts.len();
                        let i = free.pop().unwrap_or_else(|| {
                            runs.push(None);
                            runs.len() - 1
                        });
                        pending.extend((0..n).map(|p| (i, p)));
                        runs[i] = Some(Live {
                            charged: q.nbytes,
                            q,
                            is_read,
                            io,
                            left: n,
                            res: Ok(0),
                            resubmits: vec![0; n],
                        });
                        live += 1;
                    }
                    Ok(Err(r)) => {
                        let charged = q.nbytes;
                        self.complete(q, is_read, r, charged, path);
                        finished_early = true;
                    }
                    Err(_) => {
                        // The ring thread must survive any error, or the
                        // task never completes and the caller waits forever.
                        log_err(format_args!("kvlog: I/O op panicked on {path}"));
                        let (count, charged) = (q.count, q.nbytes);
                        self.complete(q, is_read, (vec![false; count], Some(true)), charged, path);
                        finished_early = true;
                    }
                }
            }
            while in_kernel < depth {
                let Some((i, p)) = pending.pop_front() else {
                    break;
                };
                let run = runs[i].as_ref().expect("live run");
                // SAFETY: the part's iovecs and the memory they point to
                // live in `runs[i]` and its op until its CQE.
                unsafe {
                    ring.submission()
                        .push(&run.io.sqe(p, ((i as u64) << 32) | p as u64))
                }
                .expect("ring has room for depth requests");
                in_kernel += 1;
            }
            // An op finished without I/O freed budget: pick again first.
            match ring.submit_and_wait(usize::from(!finished_early)) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => {
                    log_err(format_args!("kvlog: io_uring_enter failed on {path}: {e}"));
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            cqes.extend(ring.completion().map(|c| (c.user_data(), c.result())));
            let (mut freed_read, mut freed_write) = (0, 0);
            let mut done = Vec::new();
            for (ud, res) in cqes.drain(..) {
                if ud == WAKE {
                    wake_armed = false;
                    continue;
                }
                let (i, p) = ((ud >> 32) as usize, (ud & 0xffff_ffff) as usize);
                let run = runs[i].as_mut().expect("in-flight run");
                // A request the kernel keeps refusing fails like any
                // other error instead of spinning forever.
                if (res == -libc::EINTR || res == -libc::EAGAIN) && run.resubmits[p] < MAX_RESUBMITS
                {
                    run.resubmits[p] += 1;
                    // SAFETY: as at the first push; the run is unchanged.
                    unsafe { ring.submission().push(&run.io.sqe(p, ud)) }.expect("ring has room");
                    continue;
                }
                in_kernel -= 1;
                let freed = (run.io.parts[p].len as u64).min(run.charged);
                run.charged -= freed;
                if run.is_read {
                    freed_read += freed;
                } else {
                    freed_write += freed;
                }
                if res < 0 {
                    if run.res.is_ok() {
                        run.res = Err(io::Error::from_raw_os_error(-res));
                    }
                } else if let Ok(n) = &mut run.res {
                    *n += res as usize;
                }
                run.left -= 1;
                if run.left == 0 {
                    done.push(i);
                }
            }
            if freed_read + freed_write > 0 {
                let mut s = lock(&self.st);
                s.inflight_read_bytes -= freed_read;
                s.inflight_write_bytes -= freed_write;
            }
            for i in done {
                let Live {
                    mut q,
                    is_read,
                    io,
                    res,
                    charged,
                    ..
                } = runs[i].take().expect("in-flight run");
                free.push(i);
                live -= 1;
                let r =
                    catch_unwind(AssertUnwindSafe(|| q.op.finish(io, res))).unwrap_or_else(|_| {
                        log_err(format_args!("kvlog: I/O op panicked on {path}"));
                        (vec![false; q.count], Some(true))
                    });
                self.complete(q, is_read, r, charged, path);
            }
        }
        // Reap the armed wake read so no request outlives `wake_buf`.
        while wake_armed {
            self.wake();
            let _ = ring.submit_and_wait(1);
            wake_armed = !ring.completion().any(|c| c.user_data() == WAKE);
        }
    }
}

/// A run on the ring until its last part completes.
struct Live {
    q: Queued,
    is_read: bool,
    io: RunIo,
    /// Parts not completed yet.
    left: usize,
    /// Bytes moved so far, or the first error of any part.
    res: io::Result<usize>,
    /// Budget bytes still charged to this run (released part by part).
    charged: u64,
    /// Resubmissions per part after -EINTR/-EAGAIN.
    resubmits: Vec<u32>,
}

/// One object of a run write.
pub struct WriteItem<'a> {
    pub payload: &'a [u8],
    /// `xxh3_64(payload)`, computed before the write is built (the engine
    /// hashes off the ring thread).
    pub payload_hash: u64,
    pub ident: [u8; 16],
    pub gang: u64,
    pub storage_key: &'a [u8],
    pub seq: u64,
}

/// One object of a run read; `buf` is exactly the payload length.
/// `check`: the `(epoch, seq, piece index, piece count)` the header must
/// carry (`header_matches`).
pub struct ReadItem<'a> {
    pub buf: &'a mut [u8],
    pub ident: [u8; 16],
    pub verify: bool,
    pub check: Option<(u64, u64, usize, usize)>,
}

/// Test seams: faults injected at the syscall layer.
#[cfg(test)]
#[derive(Default)]
pub struct Faults {
    /// Every synchronous write fails with EIO; run writes get EBADF from
    /// the kernel (submitted on fd -1).
    pub fail_writes: AtomicBool,
    /// Run reads get EBADF from the kernel (submitted on fd -1).
    pub fail_reads: AtomicBool,
    /// Run writes drop their last iovec: the kernel writes short.
    pub short_writes: AtomicBool,
    /// `allocate` reports a full device.
    pub full: AtomicBool,
    /// `write_run` marks the device failed before writing.
    pub fail_during_write: AtomicBool,
    /// Zeroed-header writes (release) fail with EIO.
    pub fail_release: AtomicBool,
    /// `Some(n)`: the next `n` tombstone writes succeed, later ones fail
    /// with EIO.
    pub tombstone_writes_left: Mutex<Option<u32>>,
    /// Runs once at the start of the next `release`.
    #[allow(clippy::type_complexity)]
    pub before_release: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// While set, run builds (`prepare_read`, `prepare_write`) wait: a
    /// stalled device.
    pub stall: Stall,
    /// While set, `allocate` waits.
    pub alloc_gate: Stall,
}

/// Test seam: a gate that holds I/O while set.
#[cfg(test)]
#[derive(Default)]
pub struct Stall(Mutex<bool>, std::sync::Condvar);

#[cfg(test)]
impl Stall {
    pub fn set(&self, on: bool) {
        *lock(&self.0) = on;
        self.1.notify_all();
    }

    fn wait(&self) {
        let mut g = lock(&self.0);
        while *g {
            g = self.1.wait(g).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Test seam: paths whose scan fails with EIO.
#[cfg(test)]
pub static FAIL_SCAN: Mutex<Vec<String>> = Mutex::new(Vec::new());

pub struct Device {
    file: File,
    pub slot: usize,
    pub path: String,
    pub uuid: [u8; 16],
    pub segment_bytes: u64,
    pub num_segments: usize,
    pub align: u64,
    /// Whether the last close was clean (read at open, then cleared).
    pub clean: bool,
    /// The superblock carries the pieces flag (`mark_pieces`).
    pieces: AtomicBool,
    verify_on_read: bool,
    /// The largest request the block queue takes without splitting it
    /// (`queue_limits`); a run goes to the ring in parts of at most this.
    max_io: usize,
    st: Mutex<DevState>,
    open_lock: Mutex<()>,
    failed: AtomicBool,
    pub bytes_written: AtomicU64,
    pub bytes_read: AtomicU64,
    /// Reads in flight per segment (`pin`): reclaim does not release a
    /// pinned segment, so a read never meets a reused one.
    pins: Box<[AtomicU32]>,
    pub scan_resyncs: AtomicU64,
    pub scan_skipped_bytes: AtomicU64,
    q: Arc<IoQueue>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// Held for the whole shutdown, so a second caller returns only once
    /// the first has joined the ring thread; true once shut down.
    closed: Mutex<bool>,
    #[cfg(test)]
    pub faults: Faults,
}

/// Refuse block devices that are partitioned or used by another layer.
/// Returns whether `path` is a block device (false for a file).
fn check_block_device(path: &str) -> Result<bool, OpenError> {
    if !std::fs::metadata(path)?.file_type().is_block_device() {
        return Ok(false);
    }
    let real = std::fs::canonicalize(path)?;
    let name = real
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let sysdir = format!("/sys/class/block/{name}");
    if Path::new(&format!("{sysdir}/partition")).exists() {
        return Err(OpenError::Value(format!(
            "{path} is a partition; give kvlog a whole device"
        )));
    }
    let mut parts: Vec<String> = std::fs::read_dir(&sysdir)?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|p| p.starts_with(&name))
        .collect();
    if !parts.is_empty() {
        parts.sort();
        return Err(OpenError::Value(format!(
            "{path} has partitions ({}); wipe its partition table first if its \
             contents can be destroyed",
            parts.join(", ")
        )));
    }
    let holders: Vec<String> = std::fs::read_dir(format!("{sysdir}/holders"))?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    if !holders.is_empty() {
        return Err(OpenError::Value(format!(
            "{path} is in use by {}",
            holders.join(", ")
        )));
    }
    Ok(true)
}

/// A random version-4 UUID, as Python's `uuid.uuid4().bytes`.
fn uuid4() -> io::Result<[u8; 16]> {
    let mut b = [0u8; 16];
    // SAFETY: `b` is valid for 16 writable bytes.
    let n = unsafe { libc::getrandom(b.as_mut_ptr().cast(), b.len(), 0) };
    if n != 16 {
        return Err(io::Error::last_os_error());
    }
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    Ok(b)
}

impl Device {
    pub fn open(slot: usize, path: &str, o: &DeviceOpts) -> Result<Arc<Device>, OpenError> {
        let is_block = check_block_device(path)?;
        let mut flags = 0;
        if o.use_odirect {
            flags |= libc::O_DIRECT;
        }
        if is_block {
            // Exclusive open fails while a filesystem, md or another kvlog
            // holds the device.
            flags |= libc::O_EXCL;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(flags)
            .open(path)?;
        let mut size = (&file).seek(SeekFrom::End(0))?;
        if o.capacity_bytes > 0 {
            size = if size > 0 {
                size.min(o.capacity_bytes)
            } else {
                o.capacity_bytes
            };
        }
        let (max_io, tags) = queue_limits(&file);
        let max_io = max_io.unwrap_or(usize::MAX);
        let depth = if o.io_threads > 0 {
            ring_depth(o.max_inflight_bytes, o.align, max_io, tags)
        } else {
            0
        };
        let mut ring = new_ring(&file, depth).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("io_uring setup failed on {path} (is io_uring disabled?): {e}"),
            )
        })?;
        // SAFETY: plain syscall; the fd is checked below.
        let wake = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        if wake < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let q = Arc::new(IoQueue {
            st: Mutex::new(QState::default()),
            read_cap: o.max_inflight_bytes,
            write_cap: o.max_inflight_bytes,
            write_age: Duration::from_millis(o.write_age_ms),
            // SAFETY: `wake` is a fresh fd owned by nobody else.
            wake: unsafe { OwnedFd::from_raw_fd(wake) },
        });
        let mut dev = Device {
            file,
            slot,
            path: path.to_string(),
            uuid: [0; 16],
            segment_bytes: o.segment_bytes,
            num_segments: 0,
            align: o.align,
            clean: false,
            pieces: AtomicBool::new(false),
            verify_on_read: o.verify_on_read,
            max_io,
            st: Mutex::new(DevState {
                segments: Vec::new(),
                free: VecDeque::new(),
                open_seg: None,
                release_failures: 0,
                torn: HashSet::new(),
            }),
            open_lock: Mutex::new(()),
            failed: AtomicBool::new(false),
            bytes_written: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            pins: Box::new([]),
            scan_resyncs: AtomicU64::new(0),
            scan_skipped_bytes: AtomicU64::new(0),
            q: q.clone(),
            threads: Mutex::new(Vec::new()),
            closed: Mutex::new(false),
            #[cfg(test)]
            faults: Faults::default(),
        };
        let sb = dev.load_or_format(&o.pool_name, size, o.format_if_empty)?;
        // Read whether the last close was clean, then mark this session
        // dirty. A crash leaves the dirty marker behind for the next scan.
        let mut marker = AlignedBuf::new(CLEAN_BYTES);
        let buf = marker.view(CLEAN_BYTES);
        dev.clean = matches!(dev.pread(buf, CLEAN_OFFSET), Ok(n) if n >= CLEAN_MAGIC.len()
            && buf[..CLEAN_MAGIC.len()] == *CLEAN_MAGIC);
        buf[..CLEAN_MAGIC.len()].fill(0);
        if let Err(e) = dev.pwrite(buf, CLEAN_OFFSET) {
            eprintln!("kvlog: cannot clear the clean marker on {path}: {e}");
        }
        dev.uuid = sb.device_uuid;
        dev.pieces = AtomicBool::new(sb.pieces);
        dev.num_segments = sb.num_segments as usize;
        {
            let st = dev.st.get_mut().unwrap_or_else(|e| e.into_inner());
            st.segments = vec![Segment::default(); dev.num_segments];
            st.free = (0..dev.num_segments).collect();
        }
        dev.pins = (0..dev.num_segments).map(|_| AtomicU32::new(0)).collect();
        let dev = Arc::new(dev);
        // `io_threads` (io_threads_per_device) 0 starts no ring thread;
        // any other value starts one, of `depth` requests.
        if o.io_threads > 0 {
            let p = path.to_string();
            let t = std::thread::Builder::new()
                .name(format!("kvlog-dev{slot}"))
                .spawn(move || q.ring_loop(&mut ring, depth, &p))?;
            lock(&dev.threads).push(t);
        }
        Ok(dev)
    }

    fn load_or_format(
        &self,
        pool_name: &str,
        size: u64,
        format_if_empty: bool,
    ) -> Result<Superblock, OpenError> {
        let mut sbuf = AlignedBuf::new(SUPERBLOCK_BYTES);
        let buf = sbuf.view(SUPERBLOCK_BYTES);
        for (k, off) in SUPERBLOCK_OFFSETS.into_iter().enumerate() {
            if self.pread(buf, off)? != SUPERBLOCK_BYTES {
                continue;
            }
            let sb = match Superblock::decode(buf) {
                Ok(Some(sb)) => sb,
                Ok(None) => continue,
                Err(v) => {
                    return Err(OpenError::Value(format!(
                        "unsupported kvlog format version {v}"
                    )))
                }
            };
            if sb.pool_name != pool_name {
                return Err(OpenError::Value(format!(
                    "{} belongs to kvlog pool '{}', not '{}'",
                    self.path, sb.pool_name, pool_name
                )));
            }
            if sb.segment_bytes != self.segment_bytes || sb.align as u64 != self.align {
                return Err(OpenError::Value(format!(
                    "{} was formatted with a different geometry",
                    self.path
                )));
            }
            let end = DATA_START + sb.num_segments * sb.segment_bytes;
            if end > size {
                return Err(OpenError::Value(format!(
                    "{} was formatted for {end} bytes, more than the {size} bytes \
                     allowed now (device size or capacity_bytes)",
                    self.path
                )));
            }
            if self.other_copy_is_v5(k)? != sb.pieces {
                // The copies disagree on the pieces flag: a v4 to v5 switch
                // stopped between them. Finish it before any I/O, or losing
                // the v5 copy later would let a v4 reader open the pool.
                let sb = Superblock { pieces: true, ..sb };
                self.write_superblock(&sb)?;
                return Ok(sb);
            }
            return Ok(sb);
        }
        if !format_if_empty {
            return Err(OpenError::Value(format!(
                "{} has no kvlog superblock; set format_if_empty to format it \
                 (this destroys its contents)",
                self.path
            )));
        }
        let num_segments = size.saturating_sub(DATA_START) / self.segment_bytes;
        if num_segments < 2 {
            return Err(OpenError::Value(format!(
                "{} is too small for two segments",
                self.path
            )));
        }
        let sb = Superblock {
            pool_name: pool_name.to_string(),
            device_uuid: uuid4()?,
            segment_bytes: self.segment_bytes,
            num_segments,
            align: self.align as u32,
            pieces: false,
        };
        self.write_superblock(&sb)?;
        Ok(sb)
    }

    /// Whether the superblock copy other than `k` is a valid v5 one.
    fn other_copy_is_v5(&self, k: usize) -> io::Result<bool> {
        let mut sbuf = AlignedBuf::new(SUPERBLOCK_BYTES);
        let buf = sbuf.view(SUPERBLOCK_BYTES);
        Ok(
            self.pread(buf, SUPERBLOCK_OFFSETS[1 - k])? == SUPERBLOCK_BYTES
                && matches!(Superblock::decode(buf), Ok(Some(sb)) if sb.pieces),
        )
    }

    /// Write both superblock copies, then fsync.
    fn write_superblock(&self, sb: &Superblock) -> io::Result<()> {
        let mut sbuf = AlignedBuf::new(SUPERBLOCK_BYTES);
        let buf = sbuf.view(SUPERBLOCK_BYTES);
        buf.copy_from_slice(&sb.encode());
        for off in SUPERBLOCK_OFFSETS {
            if self.pwrite(buf, off)? != SUPERBLOCK_BYTES {
                return Err(io::Error::other(format!(
                    "short superblock write on {}",
                    self.path
                )));
            }
        }
        self.file.sync_all()
    }

    pub fn segment_offset(&self, seg: usize) -> u64 {
        DATA_START + seg as u64 * self.segment_bytes
    }

    pub fn state(&self) -> MutexGuard<'_, DevState> {
        lock(&self.st)
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    pub fn set_failed(&self) {
        let _st = lock(&self.st);
        self.failed.store(true, Ordering::SeqCst);
    }

    pub fn consecutive_errors(&self) -> u32 {
        lock(&self.q.st).consecutive_errors
    }

    /// Count I/O done outside the ring thread in the error streak.
    pub fn note_io(&self, failed: bool) {
        let mut s = lock(&self.q.st);
        s.consecutive_errors = if failed { s.consecutive_errors + 1 } else { 0 };
    }

    #[cfg(test)]
    pub fn set_consecutive_errors(&self, n: u32) {
        lock(&self.q.st).consecutive_errors = n;
    }

    pub fn release_failures(&self) -> u32 {
        lock(&self.st).release_failures
    }

    fn preadv(&self, iov: &[libc::iovec], off: u64) -> io::Result<usize> {
        let fd = self.file.as_raw_fd();
        retry_eintr(|| {
            // SAFETY: every iovec points to memory the caller keeps valid
            // and writable for its length during this call.
            unsafe { libc::preadv(fd, iov.as_ptr(), iov.len() as i32, off as i64) }
        })
    }

    fn pwritev(&self, iov: &[libc::iovec], off: u64) -> io::Result<usize> {
        #[cfg(test)]
        {
            let zero_header = iov.first().is_some_and(|v| {
                // SAFETY: the caller keeps every iovec readable for its length.
                let s = unsafe { std::slice::from_raw_parts(v.iov_base as *const u8, v.iov_len) };
                s.len() >= 16 && s[..16] == [0u8; 16]
            });
            if self.faults.fail_writes.load(Ordering::SeqCst)
                || (zero_header && self.faults.fail_release.load(Ordering::SeqCst))
            {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
        }
        let fd = self.file.as_raw_fd();
        retry_eintr(|| {
            // SAFETY: every iovec points to memory the caller keeps valid
            // and readable for its length during this call.
            unsafe { libc::pwritev(fd, iov.as_ptr(), iov.len() as i32, off as i64) }
        })
    }

    fn pread(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        self.preadv(&[iov(buf.as_mut_ptr(), buf.len())], off)
    }

    fn pwrite(&self, buf: &[u8], off: u64) -> io::Result<usize> {
        self.pwritev(&[iov(buf.as_ptr(), buf.len())], off)
    }

    /// Set the pieces flag before the first piece lands on this device.
    /// Both copies are written and synced before the flag is taken as set;
    /// an open finishes a switch that stopped between the copies, so a set
    /// flag always means both copies are v5.
    pub fn mark_pieces(&self) -> io::Result<()> {
        if self.pieces.load(Ordering::SeqCst) {
            return Ok(());
        }
        let mut sbuf = AlignedBuf::new(SUPERBLOCK_BYTES);
        let buf = sbuf.view(SUPERBLOCK_BYTES);
        let mut found = None;
        for off in SUPERBLOCK_OFFSETS {
            if self.pread(buf, off)? == SUPERBLOCK_BYTES {
                if let Ok(Some(sb)) = Superblock::decode(buf) {
                    found = Some(sb);
                    break;
                }
            }
        }
        let sb = found.ok_or_else(|| io::Error::other("superblock lost"))?;
        self.write_superblock(&Superblock { pieces: true, ..sb })?;
        self.pieces.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Whether this device carries the pieces flag (v5): only then may
    /// recovery parse a record's key as a piece's.
    pub fn has_pieces(&self) -> bool {
        self.pieces.load(Ordering::SeqCst)
    }

    /// Write the clean marker unless a torn record is still live.
    pub fn mark_clean(&self) {
        if !lock(&self.st).torn.is_empty() {
            return;
        }
        let mut b = AlignedBuf::new(CLEAN_BYTES);
        let buf = b.view(CLEAN_BYTES);
        buf[..CLEAN_MAGIC.len()].copy_from_slice(CLEAN_MAGIC);
        if let Err(e) = self
            .pwrite(buf, CLEAN_OFFSET)
            .and_then(|_| self.file.sync_all())
        {
            eprintln!("kvlog: cannot write the clean marker on {}: {e}", self.path);
        }
    }

    /// Read every segment; return `(max clock, segments with records)`.
    ///
    /// A record is trusted only when its checksum holds and its epoch
    /// equals the segment's. On a dirty device a torn header is skipped by
    /// a bounded resync; on a clean one the rest of the segment is stale.
    /// Rebuilds the free list and seals segments that hold any record.
    /// Must run before any I/O.
    pub fn scan(&self) -> io::Result<(u64, ScanSegments)> {
        #[cfg(test)]
        if lock(&FAIL_SCAN).contains(&self.path) {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        let mut hbuf = AlignedBuf::new(SEGMENT_HEADER_BYTES);
        let mut obuf = AlignedBuf::new(OBJECT_HEADER_BYTES);
        let mut probe = AlignedBuf::new(PROBE_BYTES as usize);
        let mut segments = vec![Segment::default(); self.num_segments];
        let mut found: ScanSegments = Vec::new();
        let mut torn = HashSet::new();
        let mut free = Vec::new();
        let mut max_clock = 0;
        let mut resyncs = 0;
        let mut skipped = 0;
        let seg_bytes = self.segment_bytes;
        for (seg, state) in segments.iter_mut().enumerate() {
            let base = self.segment_offset(seg);
            let hdr = hbuf.view(SEGMENT_HEADER_BYTES);
            let n = self.pread(hdr, base)?;
            let Some(epoch) = decode_segment_header(&hdr[..n], &self.uuid, seg as u64) else {
                free.push(seg);
                continue;
            };
            max_clock = max_clock.max(epoch);
            let mut records = Vec::new();
            let mut resynced = false;
            let mut off = SEGMENT_HEADER_BYTES as u64;
            while off + OBJECT_HEADER_BYTES as u64 <= seg_bytes {
                let obj = obuf.view(OBJECT_HEADER_BYTES);
                let n = self.pread(obj, base + off)?;
                // A record of an older epoch is a stale tail, or, on a
                // dirty device, a reservation whose write never landed
                // (in flight at a crash) with newer records after it.
                let Some(h) = decode_record_header(&obj[..n]).filter(|h| h.epoch == epoch) else {
                    if self.clean {
                        // A cleanly closed device has no torn current
                        // record; the rest of the segment is stale.
                        break;
                    }
                    match self.find_next_record(&mut probe, base, off, epoch)? {
                        Some(next) => {
                            resyncs += 1;
                            resynced = true;
                            skipped += next - off;
                            off = next;
                            continue;
                        }
                        None => break,
                    }
                };
                let span = record_span(h.is_delete, h.payload_len, self.align);
                if off + span > seg_bytes {
                    break;
                }
                max_clock = max_clock.max(h.seq);
                if !h.is_delete && (state.min_seq == 0 || h.seq < state.min_seq) {
                    state.min_seq = h.seq;
                }
                state.max_seq = state.max_seq.max(h.seq);
                if h.is_delete {
                    state.deletes += 1;
                    state.delete_seq_max = state.delete_seq_max.max(h.seq);
                    // Padding (seq 0) is no tombstone of any key.
                    if h.seq > state.tombstones.get(&h.ident).copied().unwrap_or(0) {
                        state.tombstones.insert(h.ident, h.seq);
                        if h.gang != 0 {
                            state.tomb_gangs.insert(h.ident, h.gang);
                        } else {
                            state.tomb_gangs.remove(&h.ident);
                        }
                    }
                }
                records.push((off, h));
                off += span;
            }
            state.epoch = epoch;
            state.write_off = off;
            if records.is_empty() {
                free.push(seg);
            } else {
                state.state = SegState::Sealed;
                if resynced {
                    torn.insert(seg);
                }
                found.push((seg, epoch, records));
            }
        }
        self.scan_resyncs.store(resyncs, Ordering::Relaxed);
        self.scan_skipped_bytes.store(skipped, Ordering::Relaxed);
        let mut st = lock(&self.st);
        st.segments = segments;
        st.free = free.into();
        st.open_seg = None;
        st.torn = torn;
        Ok((max_clock, found))
    }

    /// Find the next record of this segment's epoch after a torn one.
    /// Reads 1 MiB at a time and checks only 4 KiB-aligned candidates that
    /// start with a record magic. Scans to the end of the segment: a hole
    /// left by writes in flight at a crash can be as long as the
    /// reservations made before it.
    fn find_next_record(
        &self,
        probe: &mut AlignedBuf,
        base: u64,
        off: u64,
        epoch: u64,
    ) -> io::Result<Option<u64>> {
        let limit = self.segment_bytes;
        let hdr = OBJECT_HEADER_BYTES as u64;
        let mut pos = off + READ_ALIGN as u64;
        while pos + hdr <= limit {
            let size = PROBE_BYTES.min(self.segment_bytes - pos) as usize;
            let buf = probe.view(size);
            let n = self.pread(buf, base + pos)?;
            if n < OBJECT_HEADER_BYTES {
                return Ok(None);
            }
            for rel in (0..=n - OBJECT_HEADER_BYTES).step_by(READ_ALIGN) {
                let cand = &buf[rel..rel + OBJECT_HEADER_BYTES];
                if cand[..8] != *OBJ_MAGIC && cand[..8] != *DEL_MAGIC {
                    continue;
                }
                if decode_record_header(cand).is_some_and(|h| h.epoch == epoch) {
                    return Ok(Some(pos + rel as u64));
                }
            }
            pos += n as u64;
        }
        Ok(None)
    }

    pub fn free_fraction(&self) -> f64 {
        let st = lock(&self.st);
        if self.num_segments == 0 {
            return 0.0;
        }
        st.free.len() as f64 / self.num_segments as f64
    }

    /// Reserve `span` contiguous bytes: `(seg, offset, epoch)`, or `None`
    /// when the device cannot take it (full or failed). `deletes` marks
    /// the reservation as tombstones. The caller must call `write_done(seg)`
    /// once per reservation. Opening a segment writes its header first; a
    /// failed header write is an I/O error, never "full".
    pub fn allocate(
        &self,
        span: u64,
        next_epoch: &dyn Fn() -> u64,
        deletes: u64,
    ) -> io::Result<Option<(usize, u64, u64)>> {
        if span > self.segment_bytes - SEGMENT_HEADER_BYTES as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "object larger than a segment",
            ));
        }
        #[cfg(test)]
        self.faults.alloc_gate.wait();
        #[cfg(test)]
        if self.faults.full.load(Ordering::SeqCst) {
            return Ok(None);
        }
        if let Some(placed) = self.reserve(span, deletes) {
            return Ok(placed);
        }
        // Only one thread opens at a time, and the segment becomes visible
        // only after its header is on the device.
        let _open = lock(&self.open_lock);
        if let Some(placed) = self.reserve(span, deletes) {
            return Ok(placed);
        }
        let (seg, epoch) = {
            let mut st = lock(&self.st);
            let Some(seg) = st.free.pop_front() else {
                return Ok(None);
            };
            let s = &mut st.segments[seg];
            s.state = SegState::Open;
            s.epoch = next_epoch();
            s.deletes = deletes;
            (seg, s.epoch)
        };
        let hdr = encode_segment_header(&self.uuid, seg as u64, epoch);
        let mut hb = AlignedBuf::new(SEGMENT_HEADER_BYTES);
        hb.view(SEGMENT_HEADER_BYTES).copy_from_slice(&hdr);
        let res = self.pwrite(hb.view(SEGMENT_HEADER_BYTES), self.segment_offset(seg));
        let mut st = lock(&self.st);
        match res {
            Ok(n) if n == SEGMENT_HEADER_BYTES => {
                let s = &mut st.segments[seg];
                s.write_off = SEGMENT_HEADER_BYTES as u64 + span;
                s.pending_writes = 1;
                st.open_seg = Some(seg);
                Ok(Some((seg, SEGMENT_HEADER_BYTES as u64, epoch)))
            }
            other => {
                st.segments[seg].state = SegState::Free;
                st.free.push_back(seg);
                let msg = match other {
                    Err(e) => format!("segment header write failed on {}: {e}", self.path),
                    Ok(_) => format!("segment header write failed on {}", self.path),
                };
                Err(io::Error::other(msg))
            }
        }
    }

    /// Reserve in the open segment: `Some(placement)` (which is `None`
    /// when the device is failed), or `None` when a segment must be opened.
    #[allow(clippy::option_option)]
    fn reserve(&self, span: u64, deletes: u64) -> Option<Option<(usize, u64, u64)>> {
        let mut st = lock(&self.st);
        if self.failed() {
            return Some(None);
        }
        if let Some(seg) = st.open_seg {
            let s = &mut st.segments[seg];
            if s.write_off + span <= self.segment_bytes {
                let off = s.write_off;
                s.write_off += span;
                s.pending_writes += 1;
                s.deletes += deletes;
                return Some(Some((seg, off, s.epoch)));
            }
            s.state = SegState::Sealed;
            st.open_seg = None;
        }
        None
    }

    /// Keep the device dirty while `off`'s segment holds a failed write:
    /// a clean open stops at the first invalid record.
    pub fn mark_torn(&self, off: u64) {
        let seg = ((off - DATA_START) / self.segment_bytes) as usize;
        lock(&self.st).torn.insert(seg);
    }

    pub fn write_done(&self, seg: usize) {
        lock(&self.st).segments[seg].pending_writes -= 1;
    }

    /// The sealed segment with the lowest epoch, if any.
    pub fn oldest_sealed(&self, skip: &HashSet<usize>) -> Option<usize> {
        let st = lock(&self.st);
        let mut best: Option<usize> = None;
        for (seg, s) in st.segments.iter().enumerate() {
            if s.state != SegState::Sealed
                || s.pending_writes > 0
                || self.pinned(seg)
                || skip.contains(&seg)
            {
                continue;
            }
            if best.is_none_or(|b| s.epoch < st.segments[b].epoch) {
                best = Some(seg);
            }
        }
        best
    }

    /// Pin `seg` for a read; `unpin` when the read is back.
    pub fn pin(&self, seg: usize) {
        self.pins[seg].fetch_add(1, Ordering::SeqCst);
    }

    pub fn unpin(&self, seg: usize) {
        self.pins[seg].fetch_sub(1, Ordering::SeqCst);
    }

    pub fn pinned(&self, seg: usize) -> bool {
        self.pins[seg].load(Ordering::SeqCst) > 0
    }

    /// Invalidate a segment on disk, then return it to the free list. On
    /// failure the segment is not made allocatable, so it can never be
    /// reused with stale headers.
    pub fn release(&self, seg: usize) -> bool {
        #[cfg(test)]
        if let Some(hook) = lock(&self.faults.before_release).take() {
            hook();
        }
        let mut zero = AlignedBuf::new(SEGMENT_HEADER_BYTES);
        let res = self.pwrite(zero.view(SEGMENT_HEADER_BYTES), self.segment_offset(seg));
        let ok = match res {
            Ok(n) => n == SEGMENT_HEADER_BYTES,
            Err(e) => {
                eprintln!(
                    "kvlog: cannot invalidate segment {seg} on {}: {e}",
                    self.path
                );
                false
            }
        };
        let mut st = lock(&self.st);
        if !ok {
            st.release_failures += 1;
            return false;
        }
        // A reused segment must not keep the old seq range: a stale low
        // min_seq makes the carry rule treat it as older forever.
        let s = &mut st.segments[seg];
        s.state = SegState::Free;
        s.deletes = 0;
        s.min_seq = 0;
        s.max_seq = 0;
        s.delete_seq_max = 0;
        s.tombstones.clear();
        s.tomb_gangs.clear();
        s.reclaiming = false;
        s.carried = false;
        s.owed.clear();
        st.release_failures = 0;
        st.torn.remove(&seg);
        st.free.push_back(seg);
        true
    }

    /// Write a contiguous run of tombstones `(ident, seq, gang)` at `off`;
    /// `gang` is 0 for a delete and the gang hash for a gang drop.
    pub fn write_deletes(&self, off: u64, items: &[([u8; 16], u64, u64)], epoch: u64) -> bool {
        let total = OBJECT_HEADER_BYTES * items.len();
        let mut b = AlignedBuf::new(total);
        let buf = b.view(total);
        for (i, (ident, seq, gang)) in items.iter().enumerate() {
            let slot = &mut buf[i * OBJECT_HEADER_BYTES..(i + 1) * OBJECT_HEADER_BYTES];
            write_record_header(slot, DEL_MAGIC, epoch, *seq, 0, ident, *gang, 0, b"");
        }
        #[cfg(test)]
        let res = match lock(&self.faults.tombstone_writes_left).as_mut() {
            Some(0) => Err(io::Error::from_raw_os_error(libc::EIO)),
            Some(left) => {
                *left -= 1;
                self.pwrite(buf, off)
            }
            None => self.pwrite(buf, off),
        };
        #[cfg(not(test))]
        let res = self.pwrite(buf, off);
        let ok = match res {
            Ok(n) => {
                self.bytes_written.fetch_add(n as u64, Ordering::Relaxed);
                n == total
            }
            Err(e) => {
                eprintln!("kvlog: tombstone write failed on {}: {e}", self.path);
                false
            }
        };
        if !ok {
            self.mark_torn(off);
        }
        ok
    }

    /// Main (direct from the caller, 4 KiB aligned) and tail (scratch)
    /// bytes of one object's payload region.
    fn plan(&self, len: usize, ptr: *const u8) -> (usize, usize) {
        let region = object_span(len as u64, self.align) as usize - OBJECT_HEADER_BYTES;
        let mut main = len - len % READ_ALIGN;
        if main > 0 && !(ptr as usize).is_multiple_of(READ_ALIGN) {
            main = 0;
        }
        (main, region - main)
    }

    /// Build the request writing contiguous objects at `off`.
    pub fn prepare_write(
        &self,
        off: u64,
        items: &[WriteItem<'_>],
        epoch: u64,
    ) -> io::Result<RunIo> {
        #[cfg(test)]
        self.faults.stall.wait();
        #[cfg(test)]
        if self.faults.fail_during_write.load(Ordering::SeqCst) {
            self.set_failed();
        }
        let plans: Vec<(usize, usize)> = items
            .iter()
            .map(|it| self.plan(it.payload.len(), it.payload.as_ptr()))
            .collect();
        let tails_len: usize = plans.iter().map(|p| p.1).sum();
        let mut hdrs = AlignedBuf::new(OBJECT_HEADER_BYTES * items.len());
        let mut tbuf = AlignedBuf::new(tails_len);
        let headers = hdrs.view(OBJECT_HEADER_BYTES * items.len());
        let tails = tbuf.view(tails_len);
        let mut v = Vec::with_capacity(items.len() * 3);
        let mut t = 0;
        let mut total = 0;
        for (i, (it, &(main, tail))) in items.iter().zip(&plans).enumerate() {
            let h = &mut headers[i * OBJECT_HEADER_BYTES..(i + 1) * OBJECT_HEADER_BYTES];
            let ok = write_record_header(
                h,
                OBJ_MAGIC,
                epoch,
                it.seq,
                it.payload.len() as u64,
                &it.ident,
                it.gang,
                it.payload_hash,
                it.storage_key,
            );
            if !ok {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "storage key does not fit in the object header",
                ));
            }
            v.push(iov(h.as_ptr(), OBJECT_HEADER_BYTES));
            if main > 0 {
                v.push(iov(it.payload.as_ptr(), main));
            }
            if tail > 0 {
                let rest = &it.payload[main..];
                let dst = &mut tails[t..t + tail];
                dst[..rest.len()].copy_from_slice(rest);
                v.push(iov(dst.as_ptr(), tail));
                t += tail;
            }
            total += OBJECT_HEADER_BYTES + main + tail;
        }
        #[cfg(test)]
        if self.faults.short_writes.load(Ordering::SeqCst) && v.len() > 1 {
            v.pop();
        }
        Ok(RunIo {
            write: true,
            off,
            parts: split(&v, off, self.max_io),
            #[cfg(test)]
            iov: v,
            total,
            plans,
            hdrs,
            tails: tbuf,
            #[cfg(test)]
            fd: self.faults.fail_writes.load(Ordering::SeqCst).then_some(-1),
        })
    }

    /// Classify a completed run write: `(per-object ok, device failed)`.
    /// A short write fails every object and the device op.
    pub fn finish_write(
        &self,
        io: &RunIo,
        res: io::Result<usize>,
    ) -> io::Result<(Vec<bool>, bool)> {
        let n = res.inspect_err(|_| self.mark_torn(io.off))?;
        self.bytes_written.fetch_add(n as u64, Ordering::Relaxed);
        if n != io.total {
            self.mark_torn(io.off);
        }
        Ok((vec![n == io.total; io.plans.len()], n != io.total))
    }

    /// Build the request reading contiguous objects at `off`: each
    /// object's whole span, so the run stays one request.
    pub fn prepare_read(&self, off: u64, items: &mut [ReadItem<'_>]) -> RunIo {
        #[cfg(test)]
        self.faults.stall.wait();
        let plans: Vec<(usize, usize)> = items
            .iter()
            .map(|it| self.plan(it.buf.len(), it.buf.as_ptr()))
            .collect();
        let tails_len: usize = plans.iter().map(|p| p.1).sum();
        let mut hdrs = AlignedBuf::new(OBJECT_HEADER_BYTES * items.len());
        let mut tbuf = AlignedBuf::new(tails_len);
        let headers = hdrs.view(OBJECT_HEADER_BYTES * items.len());
        let tails = tbuf.view(tails_len);
        let mut v = Vec::with_capacity(items.len() * 3);
        let mut t = 0;
        let mut total = 0;
        for (i, (it, &(main, tail))) in items.iter_mut().zip(&plans).enumerate() {
            v.push(iov(
                headers[i * OBJECT_HEADER_BYTES..].as_mut_ptr(),
                OBJECT_HEADER_BYTES,
            ));
            if main > 0 {
                v.push(iov(it.buf.as_mut_ptr(), main));
            }
            if tail > 0 {
                v.push(iov(tails[t..].as_mut_ptr(), tail));
                t += tail;
            }
            total += OBJECT_HEADER_BYTES + main + tail;
        }
        RunIo {
            write: false,
            off,
            parts: split(&v, off, self.max_io),
            #[cfg(test)]
            iov: v,
            total,
            plans,
            hdrs,
            tails: tbuf,
            #[cfg(test)]
            fd: self.faults.fail_reads.load(Ordering::SeqCst).then_some(-1),
        }
    }

    /// Classify a completed run read; checks identity and length, and the
    /// payload hash when asked. A short read fails the device op.
    pub fn finish_read(
        &self,
        mut io: RunIo,
        items: &mut [ReadItem<'_>],
        res: io::Result<usize>,
    ) -> io::Result<(Vec<bool>, bool)> {
        let n = res?;
        self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        if n != io.total {
            return Ok((vec![false; items.len()], true));
        }
        let headers = io.hdrs.view(OBJECT_HEADER_BYTES * items.len());
        let tails = io.tails.view(io.plans.iter().map(|p| p.1).sum());
        let mut ok = Vec::with_capacity(items.len());
        let mut t = 0;
        for (i, (it, &(main, tail))) in items.iter_mut().zip(&io.plans).enumerate() {
            let h = &headers[i * OBJECT_HEADER_BYTES..(i + 1) * OBJECT_HEADER_BYTES];
            let len = it.buf.len();
            ok.push(
                h[24..40] == it.ident
                    && h[16..24] == (len as u64).to_le_bytes()
                    && it.check.is_none_or(|c| header_matches(h, &it.ident, c)),
            );
            it.buf[main..].copy_from_slice(&tails[t..t + len - main]);
            t += tail;
        }
        for (i, it) in items.iter().enumerate() {
            if ok[i] && (it.verify || self.verify_on_read) {
                let h = &headers[i * OBJECT_HEADER_BYTES..(i + 1) * OBJECT_HEADER_BYTES];
                ok[i] =
                    decode_record_header(h).is_some_and(|r| r.payload_hash == xxh3_64(&it.buf[..]));
            }
        }
        Ok((ok, false))
    }

    /// Run a request synchronously (`preadv`/`pwritev`), outside the ring
    /// (tests).
    #[cfg(test)]
    fn run_sync(&self, io: &RunIo) -> io::Result<usize> {
        #[allow(unused_mut)]
        let mut fd = self.file.as_raw_fd();
        #[cfg(test)]
        if let Some(f) = io.fd {
            fd = f;
        }
        let (v, n, off) = (io.iov.as_ptr(), io.iov.len() as i32, io.off as i64);
        retry_eintr(|| {
            // SAFETY: the iovecs point to memory that `io` and the caller's
            // items keep valid (and writable for a read) during this call.
            unsafe {
                if io.write {
                    libc::pwritev(fd, v, n, off)
                } else {
                    libc::preadv(fd, v, n, off)
                }
            }
        })
    }

    /// Write contiguous objects at `off` synchronously:
    /// `(per-object ok, device failed)`.
    #[cfg(test)]
    pub fn write_run(
        &self,
        off: u64,
        items: &[WriteItem<'_>],
        epoch: u64,
    ) -> io::Result<(Vec<bool>, bool)> {
        let io = self.prepare_write(off, items, epoch)?;
        self.finish_write(&io, self.run_sync(&io))
    }

    /// Read contiguous objects at `off` synchronously (see `finish_read`).
    #[cfg(test)]
    pub fn read_run(&self, off: u64, items: &mut [ReadItem<'_>]) -> io::Result<(Vec<bool>, bool)> {
        let io = self.prepare_read(off, items);
        let res = self.run_sync(&io);
        self.finish_read(io, items, res)
    }

    /// Read `length` payload bytes of the object at segment offset `off`;
    /// an invalid header, other length or payload hash mismatch (a torn
    /// write) is `InvalidData`, never returned bytes.
    #[cfg(test)]
    pub fn read_payload(&self, seg: usize, off: u64, length: u64) -> io::Result<Vec<u8>> {
        let span = object_span(length, self.align) as usize;
        let mut b = AlignedBuf::new(span);
        let buf = b.view(span);
        let n = self.pread(buf, self.segment_offset(seg) + off)?;
        self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        if n != span {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short read"));
        }
        let data = &buf[OBJECT_HEADER_BYTES..OBJECT_HEADER_BYTES + length as usize];
        let valid = decode_record_header(&buf[..OBJECT_HEADER_BYTES]).is_some_and(|h| {
            !h.is_delete && h.payload_len == length && h.payload_hash == xxh3_64(data)
        });
        if !valid {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "object header or payload hash does not match",
            ));
        }
        Ok(data.to_vec())
    }

    /// Queue an op; reads go before writes. A closed device fails it.
    pub fn submit(&self, op: Box<dyn Op>, nbytes: u64, count: usize, is_read: bool) {
        // Without a ring thread (io_threads == 0) nothing would ever run it.
        let no_ring = lock(&self.threads).is_empty();
        let mut s = lock(&self.q.st);
        if s.stopping || no_ring {
            drop(s);
            done_safely(op, count, &self.path);
            return;
        }
        let q = Queued {
            op,
            nbytes,
            count,
            t_enqueue: Instant::now(),
        };
        if is_read {
            s.reads.push_back(q);
        } else {
            s.writes.push_back(q);
        }
        drop(s);
        self.q.wake();
    }

    pub fn queued(&self) -> (usize, usize) {
        let s = lock(&self.q.st);
        (s.reads.len(), s.writes.len())
    }

    /// Stop the workers, fail pending ops, join, and write the clean marker
    /// (see `mark_clean`). Only the first call marks clean: a device already
    /// shut down (crash path, earlier close) may now belong to a newer pool
    /// that holds it open and dirty. Dropping a device never writes the
    /// marker.
    pub fn close(&self) {
        if self.shutdown() {
            self.mark_clean();
        }
    }

    /// `close` without the clean marker (a device whose scan failed, or a
    /// drop without close). Returns whether this call did the shutdown.
    pub fn shutdown(&self) -> bool {
        let mut closed = lock(&self.closed);
        if *closed {
            return false;
        }
        *closed = true;
        let pending: Vec<Queued> = {
            let mut s = lock(&self.q.st);
            s.stopping = true;
            self.q.wake();
            let mut all: Vec<Queued> = s.reads.drain(..).collect();
            all.extend(s.writes.drain(..));
            all
        };
        for q in pending {
            done_safely(q.op, q.count, &self.path);
        }
        // Joined without the lock: a callback on the ring thread may submit
        // (`submit` reads `threads`) before the thread ends.
        let threads: Vec<_> = lock(&self.threads).drain(..).collect();
        for t in threads {
            let _ = t.join();
        }
        true
    }
}

impl Drop for Device {
    /// Stops the workers; never writes the clean marker (only `close` does).
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The block queue under `file` (the device itself, or the one holding a
/// regular file), from sysfs: `(largest request it takes unsplit, request
/// tags)`, each `None` when sysfs does not say.
///
/// A request above `max_sectors_kb`, or with more pages than
/// `max_segments` (each page of a buffer can be its own segment), is
/// split; the block layer refuses to split a `REQ_NOWAIT` bio, so
/// io_uring punts the request to an io-wq worker. Within the limit it is
/// issued inline from `io_uring_enter`. Requests beyond `nr_requests`
/// wait for a tag in the kernel and add nothing on the wire.
fn queue_limits(file: &File) -> (Option<usize>, Option<usize>) {
    use std::os::unix::fs::MetadataExt;
    let Ok(m) = file.metadata() else {
        return (None, None);
    };
    let dev = if m.file_type().is_block_device() {
        m.rdev()
    } else {
        m.dev()
    };
    let mut sys = std::path::PathBuf::from(format!(
        "/sys/dev/block/{}:{}",
        libc::major(dev),
        libc::minor(dev)
    ));
    if sys.join("partition").exists() {
        sys.push("..");
    }
    // An NVMe multipath head has no request queue; its paths have.
    if let Some(Ok(p)) = std::fs::read_dir(sys.join("multipath"))
        .ok()
        .and_then(|mut d| d.next())
    {
        sys = p.path();
    }
    let num = |f: &str| -> Option<usize> {
        std::fs::read_to_string(sys.join("queue").join(f))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    let max_io = num("max_sectors_kb")
        .zip(num("max_segments"))
        .map(|(kb, segs)| (kb << 10).min(segs * READ_ALIGN) / READ_ALIGN * READ_ALIGN)
        .filter(|&b| b >= READ_ALIGN);
    (max_io, num("nr_requests").filter(|&n| n > 0))
}

/// Most requests a ring keeps in the kernel. Each kind's in-flight bytes
/// are bounded by its budget (`max_inflight`, set to cover the device's
/// bandwidth-delay product); the depth must not bind before that, even
/// when every request is the smallest one a run can make: one object of
/// one byte, `object_span(1, align)` (a split run's parts average at least
/// half of `max_io`, larger than that). So `2 * max_inflight` (reads and
/// writes) over that size, but no more than the queue below holds: its
/// `tags` (more just wait in the kernel, and with `REQ_NOWAIT` they are
/// punted to io-wq to wait there). A queue that does not count requests
/// (bio-based dm or md) holds what the budgets make at `max_io` each; no
/// block queue at all (tmpfs) has no latency to overlap, so it gets the
/// floor: one request for each op `pick` must keep in flight per kind, so
/// an op over the byte cap that never completes (a pipe, a hung device)
/// cannot hold the only slot and starve the other kind. Stalled ops under
/// the cap are not bounded per kind: those of one kind can still fill every
/// slot, as reads and writes share one `pending` FIFO.
/// Never more than io_uring allows (32768 SQ entries, one for the wake).
/// The ring's memory counts against `RLIMIT_MEMLOCK`, so it is not
/// sized past what can be used: about 100 B per entry.
fn ring_depth(max_inflight: u64, align: u64, max_io: usize, tags: Option<usize>) -> usize {
    const IORING_MAX_ENTRIES: u64 = 32768;
    let both = max_inflight.saturating_mul(2);
    let held = tags.map_or(both.div_ceil(max_io as u64), |t| t as u64);
    both.div_ceil(object_span(1, align))
        .min(held)
        .clamp(2 * u64::from(MIN_OPS_PER_KIND), IORING_MAX_ENTRIES - 1) as usize
}

/// A ring sized for `depth` requests plus the wake read, with `file`
/// registered at index 0.
fn new_ring(file: &File, depth: usize) -> io::Result<IoUring> {
    let ring = IoUring::new((depth as u32 + 1).next_power_of_two())?;
    ring.submitter().register_files(&[file.as_raw_fd()])?;
    Ok(ring)
}

/// Log to stderr without panicking: these paths recover from a panic, and
/// `eprintln!` panics if stderr cannot be written.
fn log_err(args: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "{args}");
}

/// Fail an op that never ran; a panicking callback is logged.
pub fn done_safely(op: Box<dyn Op>, count: usize, path: &str) {
    if catch_unwind(AssertUnwindSafe(|| op.done(vec![false; count]))).is_err() {
        log_err(format_args!(
            "kvlog: completion callback panicked on {path}"
        ));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;
    use std::sync::atomic::AtomicU64;

    pub(crate) const SEG: u64 = 32 << 20;

    /// A temp dir removed on drop, also when the test panics: sparse
    /// pools must not pile up in TMPDIR (a tmpfs on some hosts).
    pub(crate) struct TmpDir(std::path::PathBuf);

    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl std::ops::Deref for TmpDir {
        type Target = Path;
        fn deref(&self) -> &Path {
            &self.0
        }
    }

    pub(crate) fn tmp_dir(name: &str) -> TmpDir {
        let d = std::env::temp_dir().join(format!("kvlog_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        TmpDir(d)
    }

    pub(crate) fn sparse_file(path: &Path, size: u64) -> String {
        let f = File::create(path).unwrap();
        f.set_len(size).unwrap();
        path.to_string_lossy().into_owned()
    }

    pub(crate) fn opts(format: bool) -> DeviceOpts {
        DeviceOpts {
            pool_name: "test".into(),
            capacity_bytes: 0,
            segment_bytes: SEG,
            align: 16 << 10,
            use_odirect: false,
            format_if_empty: format,
            io_threads: 0,
            max_inflight_bytes: 64 << 20,
            write_age_ms: 50,
            verify_on_read: false,
        }
    }

    fn write_one(dev: &Device, clock: &AtomicU64, ident: [u8; 16], seq: u64, payload: &[u8]) {
        let span = object_span(payload.len() as u64, dev.align);
        let next = || clock.fetch_add(1, Ordering::SeqCst) + 1;
        let (seg, off, epoch) = dev.allocate(span, &next, 0).unwrap().unwrap();
        let item = WriteItem {
            payload,
            payload_hash: xxh3_64(payload),
            ident,
            gang: 1,
            storage_key: b"key",
            seq,
        };
        let (ok, failed) = dev
            .write_run(dev.segment_offset(seg) + off, &[item], epoch)
            .unwrap();
        assert!(ok[0] && !failed);
        dev.write_done(seg);
    }

    #[test]
    fn format_geometry_matches_python() {
        let d = tmp_dir("geom");
        let p = sparse_file(&d.join("dev"), DATA_START + 4 * SEG);
        let dev = Device::open(0, &p, &opts(true)).unwrap();
        // (size - DATA_START) // segment_bytes, as format.py.
        assert_eq!(dev.num_segments, 4);
        dev.close();
        drop(dev);
        let mut o = opts(false);
        o.capacity_bytes = DATA_START + 2 * SEG;
        let err = Device::open(0, &p, &o).err().unwrap();
        assert!(matches!(err, OpenError::Value(ref s) if s.contains("formatted for")));
        o.capacity_bytes = 0;
        o.pool_name = "other".into();
        assert!(matches!(Device::open(0, &p, &o), Err(OpenError::Value(s)) if s.contains("pool")));
        let missing = d.join("missing").to_string_lossy().into_owned();
        assert!(matches!(
            Device::open(0, &missing, &opts(true)),
            Err(OpenError::Io(_))
        ));
        let small = sparse_file(&d.join("small"), DATA_START + SEG);
        assert!(matches!(
            Device::open(0, &small, &opts(true)),
            Err(OpenError::Value(_))
        ));
        let empty = sparse_file(&d.join("empty"), DATA_START + 2 * SEG);
        assert!(
            matches!(Device::open(0, &empty, &opts(false)), Err(OpenError::Value(s)) if s.contains("format_if_empty"))
        );
    }

    #[test]
    fn write_scan_read_release_and_segment_state() {
        let d = tmp_dir("wsr");
        let p = sparse_file(&d.join("dev"), DATA_START + 4 * SEG);
        let dev = Device::open(0, &p, &opts(true)).unwrap();
        let clock = AtomicU64::new(0);
        let payload: Vec<u8> = (0..70000u32).map(|i| i as u8).collect();
        for i in 0..5u8 {
            write_one(&dev, &clock, [i; 16], 100 + i as u64, &payload);
        }
        let next = || clock.fetch_add(1, Ordering::SeqCst) + 1;
        let (seg, off, epoch) = dev
            .allocate(2 * TOMBSTONE_BYTES, &next, 2)
            .unwrap()
            .unwrap();
        assert!(dev.write_deletes(
            dev.segment_offset(seg) + off,
            &[([0; 16], 200, 0), ([1; 16], 201, 0)],
            epoch
        ));
        dev.write_done(seg);
        let (clock_max, segs) = dev.scan().unwrap();
        assert_eq!(clock_max, 201);
        assert_eq!(segs.len(), 1);
        let (seg, _, records) = &segs[0];
        assert_eq!(records.len(), 7);
        let st = dev.state().segments[*seg].clone();
        assert_eq!(st.state, SegState::Sealed);
        assert_eq!(
            (st.deletes, st.min_seq, st.max_seq, st.delete_seq_max),
            (2, 100, 201, 201)
        );
        assert_eq!(
            st.tombstones,
            HashMap::from([([0; 16], 200), ([1; 16], 201)])
        );
        let (off, h) = &records[4];
        assert_eq!(h.seq, 104);
        assert_eq!(dev.read_payload(*seg, *off, 70000).unwrap(), payload);
        assert!(dev.read_payload(*seg, *off, 69999).is_err());
        let mut out = vec![0u8; 70000];
        let mut items = [ReadItem {
            buf: &mut out,
            ident: [4; 16],
            verify: true,
            check: None,
        }];
        let (ok, failed) = dev
            .read_run(dev.segment_offset(*seg) + off, &mut items)
            .unwrap();
        assert!(ok[0] && !failed);
        assert_eq!(out, payload);
        assert!(dev.release(*seg));
        // A reused segment must start with an empty seq range.
        let st = dev.state().segments[*seg].clone();
        assert_eq!((st.min_seq, st.max_seq, st.delete_seq_max), (0, 0, 0));
        assert!(st.tombstones.is_empty());
        assert!(dev.scan().unwrap().1.is_empty());
    }

    /// Records of a dirty device are found past a torn header by resync;
    /// a clean device stops at it.
    #[test]
    fn scan_resync_depends_on_clean_marker() {
        let d = tmp_dir("resync");
        let p = sparse_file(&d.join("dev"), DATA_START + 4 * SEG);
        let (seg, torn_off) = {
            let dev = Device::open(0, &p, &opts(true)).unwrap();
            let clock = AtomicU64::new(0);
            for i in 0..3u8 {
                write_one(&dev, &clock, [i; 16], 10 + i as u64, &[i; 1 << 20]);
            }
            let (_, segs) = dev.scan().unwrap();
            let (seg, _, records) = &segs[0];
            let off = records[1].0;
            dev.close();
            (*seg, dev.segment_offset(*seg) + off)
        };
        let f = OpenOptions::new().write(true).open(&p).unwrap();
        f.write_all_at(&[0xff; 16], torn_off).unwrap();
        // Clean close: stop at the torn record.
        let dev = Device::open(0, &p, &opts(false)).unwrap();
        assert!(dev.clean);
        let (_, segs) = dev.scan().unwrap();
        assert_eq!(segs[0].2.len(), 1);
        assert_eq!(dev.scan_resyncs.load(Ordering::Relaxed), 0);
        drop(dev); // not closed: the marker stays dirty
        let dev = Device::open(0, &p, &opts(false)).unwrap();
        assert!(!dev.clean);
        let (_, segs) = dev.scan().unwrap();
        assert_eq!(segs[0].0, seg);
        let seqs: Vec<u64> = segs[0].2.iter().map(|r| r.1.seq).collect();
        assert_eq!(seqs, vec![10, 12]);
        assert_eq!(dev.scan_resyncs.load(Ordering::Relaxed), 1);
        assert_eq!(
            dev.scan_skipped_bytes.load(Ordering::Relaxed),
            object_span(1 << 20, 16 << 10)
        );
    }

    /// A dirty scan finds the next record however far past a hole it is
    /// (the resync used to stop 128 MiB after the torn record).
    #[test]
    fn dirty_resync_scans_to_the_end_of_the_segment() {
        let seg_bytes = 256 << 20;
        let o = DeviceOpts {
            segment_bytes: seg_bytes,
            ..opts(true)
        };
        let d = tmp_dir("resync_far");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * seg_bytes);
        {
            let dev = Device::open(0, &p, &o).unwrap();
            let clock = AtomicU64::new(0);
            let next = || clock.fetch_add(1, Ordering::SeqCst) + 1;
            // A reservation a crash left unwritten, then a record 200 MiB on.
            let (seg, off, epoch) = dev
                .allocate(object_span(4096, dev.align), &next, 0)
                .unwrap()
                .unwrap();
            let item = WriteItem {
                payload: &[7u8; 4096],
                payload_hash: xxh3_64(&[7u8; 4096]),
                ident: [7; 16],
                gang: 1,
                storage_key: b"key",
                seq: 5,
            };
            let at = dev.segment_offset(seg) + off + (200 << 20);
            assert!(dev.write_run(at, &[item], epoch).unwrap().0[0]);
            dev.write_done(seg);
        } // not closed: dirty
        let dev = Device::open(
            0,
            &p,
            &DeviceOpts {
                format_if_empty: false,
                ..o
            },
        )
        .unwrap();
        assert!(!dev.clean);
        let (_, segs) = dev.scan().unwrap();
        let seqs: Vec<u64> = segs
            .iter()
            .flat_map(|s| s.2.iter().map(|r| r.1.seq))
            .collect();
        assert_eq!(seqs, vec![5]);
    }

    /// Sticky dirty: a resynced torn record keeps the device dirty across
    /// close, so a second open recovers the records after it again.
    #[test]
    fn torn_record_keeps_device_dirty_across_close() {
        let d = tmp_dir("sticky");
        let p = sparse_file(&d.join("dev"), DATA_START + 4 * SEG);
        let torn_off = {
            let dev = Device::open(0, &p, &opts(true)).unwrap();
            let clock = AtomicU64::new(0);
            for i in 0..5u8 {
                write_one(&dev, &clock, [i; 16], 10 + i as u64, &[i; 1 << 20]);
            }
            let (_, segs) = dev.scan().unwrap();
            dev.segment_offset(segs[0].0) + segs[0].2[2].0
            // dropped without close: dirty
        };
        let f = OpenOptions::new().write(true).open(&p).unwrap();
        f.write_all_at(&[0xff; 16], torn_off).unwrap();
        for _ in 0..2 {
            let dev = Device::open(0, &p, &opts(false)).unwrap();
            assert!(!dev.clean);
            let (_, segs) = dev.scan().unwrap();
            assert_eq!(segs[0].2.len(), 4);
            dev.close();
        }
        // Releasing the torn segment lets close mark the device clean.
        let dev = Device::open(0, &p, &opts(false)).unwrap();
        let (_, segs) = dev.scan().unwrap();
        assert!(dev.release(segs[0].0));
        dev.close();
        drop(dev);
        assert!(Device::open(0, &p, &opts(false)).unwrap().clean);
    }

    #[test]
    fn release_failure_keeps_segment_unallocatable() {
        let d = tmp_dir("relfail");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * SEG);
        let dev = Device::open(0, &p, &opts(true)).unwrap();
        let (seg, _, _) = dev.allocate(4096, &|| 1, 0).unwrap().unwrap();
        dev.write_done(seg);
        dev.faults.fail_release.store(true, Ordering::SeqCst);
        assert!(!dev.release(seg));
        assert!(!dev.state().free.contains(&seg));
        assert_eq!(dev.release_failures(), 1);
    }

    struct Noop(Arc<AtomicU64>);
    // SAFETY: the RunIo from `start` points only at buffers this op owns
    // (or that outlive it) and does not touch until `finish`.
    unsafe impl Op for Noop {
        fn start(&mut self) -> Result<RunIo, OpResult> {
            Err((vec![true], Some(false)))
        }
        fn finish(&mut self, _io: RunIo, _res: io::Result<usize>) -> OpResult {
            unreachable!("Noop submits no request")
        }
        fn done(self: Box<Self>, _results: Vec<bool>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn submit_without_a_ring_thread_completes_at_once() {
        let d = tmp_dir("noring");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * SEG);
        let dev = Device::open(0, &p, &opts(true)).unwrap(); // io_threads: 0
        let n = Arc::new(AtomicU64::new(0));
        dev.submit(Box::new(Noop(n.clone())), 4096, 1, false);
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    /// Blocks in `start` until its gate opens, then resubmits to its own
    /// device from `done` (a write retry does the same).
    struct Resubmit(Arc<Device>, Arc<Stall>, Arc<AtomicU64>);
    // SAFETY: as `Noop`: no request is submitted.
    unsafe impl Op for Resubmit {
        fn start(&mut self) -> Result<RunIo, OpResult> {
            self.1.wait();
            Err((vec![false], Some(false)))
        }
        fn finish(&mut self, _io: RunIo, _res: io::Result<usize>) -> OpResult {
            unreachable!("Resubmit submits no request")
        }
        fn done(self: Box<Self>, _results: Vec<bool>) {
            self.0
                .submit(Box::new(Noop(self.2.clone())), 4096, 1, false);
        }
    }

    /// Review r1 F20: a completion callback that submits on its own device
    /// while `shutdown` joins the ring thread must not deadlock.
    #[test]
    fn shutdown_does_not_deadlock_with_a_resubmitting_callback() {
        let d = tmp_dir("resubmit");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * SEG);
        let o = DeviceOpts {
            io_threads: 1,
            ..opts(true)
        };
        let dev = Device::open(0, &p, &o).unwrap();
        let gate = Arc::new(Stall::default());
        gate.set(true);
        let n = Arc::new(AtomicU64::new(0));
        dev.submit(
            Box::new(Resubmit(dev.clone(), gate.clone(), n.clone())),
            4096,
            1,
            false,
        );
        let (tx, rx) = std::sync::mpsc::channel();
        let d2 = dev.clone();
        std::thread::spawn(move || {
            d2.shutdown();
            tx.send(()).unwrap();
        });
        std::thread::sleep(Duration::from_millis(100)); // shutdown reaches the join
        gate.set(false);
        assert!(
            rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "shutdown deadlocked with the callback"
        );
        assert_eq!(
            n.load(Ordering::SeqCst),
            1,
            "the resubmitted op never completed"
        );
    }

    #[test]
    fn write_aging_beats_a_dispatchable_read() {
        // SAFETY: plain syscall; the fd is checked below.
        let wake = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        assert!(wake >= 0);
        let q = IoQueue {
            st: Mutex::new(QState::default()),
            read_cap: 64 << 20,
            write_cap: 64 << 20,
            write_age: Duration::from_millis(50),
            // SAFETY: `wake` is a fresh fd owned by nobody else.
            wake: unsafe { OwnedFd::from_raw_fd(wake) },
        };
        let n = Arc::new(AtomicU64::new(0));
        let mk = |age: u64| Queued {
            op: Box::new(Noop(n.clone())),
            nbytes: 4096,
            count: 1,
            t_enqueue: Instant::now() - Duration::from_millis(age),
        };
        let mut s = lock(&q.st);
        s.writes.push_back(mk(1000));
        s.reads.push_back(mk(0));
        assert_eq!(q.pick(&mut s), Some(false));
        s.writes.pop_front();
        // A second aged write must not starve the read: a read is owed.
        s.writes.push_back(mk(1000));
        assert_eq!(q.pick(&mut s), Some(true));
        // A fresh write does not preempt a queued read.
        s.writes.pop_front();
        s.writes.push_back(mk(0));
        assert_eq!(q.pick(&mut s), Some(true));
    }

    #[test]
    fn split_cuts_a_run_at_max_io() {
        let mut b = AlignedBuf::new(2 << 20);
        let base = b.view(2 << 20).as_mut_ptr();
        // SAFETY: both offsets stay within the 2 MiB buffer.
        let (main, tail) = unsafe { (base.add(4096), base.add(4096 + (1 << 20))) };
        let v = [iov(base, 4096), iov(main, 1 << 20), iov(tail, 12 << 10)];
        let parts = split(&v, 1 << 30, 128 << 10);
        assert_eq!(parts.len(), 9);
        let mut at = 0;
        for p in &parts {
            assert_eq!(p.off, (1 << 30) + at as u64);
            assert!(p.len <= 128 << 10 && p.len % 4096 == 0);
            // The parts cover the run's bytes in order.
            let mut x = at;
            for q in &p.iov {
                assert_eq!(q.iov_base as usize, base as usize + x);
                x += q.iov_len;
            }
            assert_eq!(x - at, p.len);
            at = x;
        }
        assert_eq!(at, 4096 + (1 << 20) + (12 << 10));
        assert_eq!(split(&v, 0, usize::MAX).len(), 1);
    }

    #[test]
    fn ring_depth_lets_the_budget_bind() {
        // 2 x 64 MiB of 16 KiB requests, the smallest a 16 KiB-aligned run
        // makes, within an NVMe queue's 1023 tags.
        assert_eq!(ring_depth(64 << 20, 16 << 10, 128 << 10, Some(1023)), 1023);
        assert_eq!(ring_depth(64 << 20, 16 << 10, 128 << 10, Some(65536)), 8192);
        // No tag count (dm): the budgets in 672 KiB requests; no queue: the
        // per-kind floor.
        assert_eq!(ring_depth(64 << 20, 16 << 10, 672 << 10, None), 196);
        assert_eq!(ring_depth(64 << 20, 16 << 10, usize::MAX, None), 4);
        assert_eq!(ring_depth(1 << 40, 4096, 4096, None), 32767);
    }

    #[test]
    fn closed_device_fails_pending_and_new_ops() {
        let d = tmp_dir("closeops");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * SEG);
        let dev = Device::open(0, &p, &opts(true)).unwrap();
        let n = Arc::new(AtomicU64::new(0));
        dev.submit(Box::new(Noop(n.clone())), 4096, 1, true);
        dev.close();
        dev.submit(Box::new(Noop(n.clone())), 4096, 1, false);
        assert_eq!(n.load(Ordering::SeqCst), 2);
    }

    /// One run write or read of `buf` at `off` through the ring; records
    /// how many ops were started and not yet done.
    struct RunOp {
        dev: Arc<Device>,
        off: u64,
        buf: AlignedBuf,
        len: usize,
        write: bool,
        active: Arc<(AtomicU64, AtomicU64)>,
        out: Out,
        result: Option<OpResult>,
    }

    impl RunOp {
        fn ident(&self) -> [u8; 16] {
            [(self.off >> 20) as u8; 16]
        }
    }

    // SAFETY: the RunIo from `start` points only at buffers this op owns
    // (or that outlive it) and does not touch until `finish`.
    unsafe impl Op for RunOp {
        fn start(&mut self) -> Result<RunIo, OpResult> {
            let (now, max) = &*self.active;
            max.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            let ident = self.ident();
            let (dev, off, len) = (self.dev.clone(), self.off, self.len);
            let buf = self.buf.view(len);
            if self.write {
                let item = WriteItem {
                    payload_hash: xxh3_64(buf),
                    payload: buf,
                    ident,
                    gang: 1,
                    storage_key: b"key",
                    seq: 1,
                };
                dev.prepare_write(off, &[item], 1)
                    .map_err(|_| (vec![false], Some(true)))
            } else {
                let mut items = [ReadItem {
                    buf,
                    ident,
                    verify: true,
                    check: None,
                }];
                Ok(dev.prepare_read(off, &mut items))
            }
        }
        fn finish(&mut self, io: RunIo, res: io::Result<usize>) -> OpResult {
            let ident = self.ident();
            let r = if self.write {
                self.dev.finish_write(&io, res)
            } else {
                let mut items = [ReadItem {
                    buf: self.buf.view(self.len),
                    ident,
                    verify: true,
                    check: None,
                }];
                self.dev.finish_read(io, &mut items, res)
            };
            let r = match r {
                Ok((ok, failed)) => (ok, Some(failed)),
                Err(_) => (vec![false], Some(true)),
            };
            self.result = Some(r.clone());
            r
        }
        fn done(mut self: Box<Self>, _results: Vec<bool>) {
            self.active.0.fetch_sub(1, Ordering::SeqCst);
            let r = self.result.take().unwrap_or((vec![false], None));
            let data = self.buf.view(self.len).to_vec();
            lock(&self.out).push((self.off, r, data));
        }
    }

    type Out = Arc<Mutex<Vec<(u64, OpResult, Vec<u8>)>>>;

    /// Queue `ops` under one lock so the ring thread sees them together,
    /// then wait until all are done.
    fn run_all(dev: &Device, ops: Vec<RunOp>, out: &Out) {
        let n = ops.len();
        {
            let mut s = lock(&dev.q.st);
            for op in ops {
                let write = op.write;
                let q = Queued {
                    nbytes: op.len as u64,
                    count: 1,
                    t_enqueue: Instant::now(),
                    op: Box::new(op),
                };
                if write {
                    s.writes.push_back(q);
                } else {
                    s.reads.push_back(q);
                }
            }
        }
        dev.q.wake();
        let t0 = Instant::now();
        while lock(out).len() < n {
            assert!(
                t0.elapsed() < Duration::from_secs(60),
                "ops never completed"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn run_ops(
        dev: &Arc<Device>,
        offs: &[u64],
        len: usize,
        write: bool,
        out: &Out,
    ) -> Arc<(AtomicU64, AtomicU64)> {
        let active = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let ops = offs
            .iter()
            .map(|&off| {
                let mut buf = AlignedBuf::new(len);
                buf.view(len).fill((off >> 20) as u8 ^ 0x5a);
                RunOp {
                    dev: dev.clone(),
                    off,
                    buf,
                    len,
                    write,
                    active: active.clone(),
                    out: out.clone(),
                    result: None,
                }
            })
            .collect();
        lock(out).clear();
        run_all(dev, ops, out);
        active
    }

    /// Many runs in flight on one O_DIRECT device (on a non-tmpfs dir):
    /// the ring depth never binds before the byte budget, and the budget
    /// holds (a run starts only below it); every run round-trips.
    #[test]
    fn many_runs_in_flight_on_one_device_odirect() {
        let d = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/kvlog-ring-test");
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let p = sparse_file(&d.join("dev"), DATA_START + 4 * SEG);
        let mut o = opts(true);
        o.use_odirect = true;
        o.io_threads = 1;
        o.max_inflight_bytes = 1 << 30;
        let dev = match Device::open(0, &p, &o) {
            Err(OpenError::Io(e)) if e.raw_os_error() == Some(libc::EINVAL) => {
                eprintln!("O_DIRECT unsupported here; skipped");
                return;
            }
            r => r.unwrap(),
        };
        // Odd payload length: each run has a scratch tail.
        let len = (1 << 20) - 100;
        let offs: Vec<u64> = (0..64u64).map(|i| DATA_START + (i << 21)).collect();
        let out: Out = Arc::default();
        let active = run_ops(&dev, &offs, len, true, &out);
        assert_eq!(active.1.load(Ordering::SeqCst), 64);
        assert!(lock(&out)
            .iter()
            .all(|(_, r, _)| *r == (vec![true], Some(false))));
        // Reads: the byte budget (4 runs) binds.
        let dev2 = {
            dev.close();
            drop(dev);
            o.format_if_empty = false;
            o.max_inflight_bytes = 4 * len as u64;
            Device::open(0, &p, &o).unwrap()
        };
        run_ops(&dev2, &offs, len, false, &out);
        let peak = lock(&dev2.q.st).peak_read_bytes;
        assert!(peak >= 4 * len as u64 && peak < 5 * len as u64, "{peak}");
        for (off, r, data) in lock(&out).iter() {
            assert_eq!(*r, (vec![true], Some(false)));
            assert!(data.iter().all(|b| *b == (off >> 20) as u8 ^ 0x5a));
        }
        assert_eq!(dev2.consecutive_errors(), 0);
    }

    /// A short CQE fails every object of the run and counts as a device
    /// error; a kernel error (EBADF) through the ring does too, and a
    /// good run resets the streak.
    #[test]
    fn short_and_failed_runs_through_the_ring() {
        let d = tmp_dir("ringerr");
        let p = sparse_file(&d.join("dev"), DATA_START + 2 * SEG);
        let mut o = opts(true);
        o.io_threads = 4;
        let dev = Device::open(0, &p, &o).unwrap();
        let out: Out = Arc::default();
        let len = 70000;
        let offs = [DATA_START + (1 << 20)];
        dev.faults.short_writes.store(true, Ordering::SeqCst);
        run_ops(&dev, &offs, len, true, &out);
        assert_eq!(lock(&out)[0].1, (vec![false], Some(true)));
        let written = dev.bytes_written.load(Ordering::Relaxed);
        assert!(written > 0 && written < object_span(len as u64, dev.align));
        assert_eq!(dev.consecutive_errors(), 1);
        dev.faults.short_writes.store(false, Ordering::SeqCst);
        dev.faults.fail_writes.store(true, Ordering::SeqCst);
        dev.faults.fail_reads.store(true, Ordering::SeqCst);
        run_ops(&dev, &offs, len, true, &out);
        run_ops(&dev, &offs, len, false, &out);
        assert_eq!(dev.consecutive_errors(), 3);
        dev.faults.fail_writes.store(false, Ordering::SeqCst);
        dev.faults.fail_reads.store(false, Ordering::SeqCst);
        run_ops(&dev, &offs, len, true, &out);
        assert_eq!(lock(&out)[0].1, (vec![true], Some(false)));
        assert_eq!(dev.consecutive_errors(), 0);
    }

    /// One run of `len` bytes at `off` for the benchmark; reports its
    /// start-to-done latency.
    struct BenchOp {
        dev: Arc<Device>,
        off: u64,
        buf: *mut u8,
        len: usize,
        write: bool,
        t0: Option<Instant>,
        lat: Arc<Mutex<Vec<Duration>>>,
    }

    // SAFETY: `buf` points into the benchmark's buffer, which outlives
    // every op; each op uses its own disjoint slice.
    unsafe impl Send for BenchOp {}

    /// The op's slice of the benchmark buffer.
    fn bench_buf<'a>(ptr: *mut u8, len: usize) -> &'a mut [u8] {
        // SAFETY: see `unsafe impl Send for BenchOp`.
        unsafe { std::slice::from_raw_parts_mut(ptr, len) }
    }

    // SAFETY: the RunIo from `start` points only at buffers this op owns
    // (or that outlive it) and does not touch until `finish`.
    unsafe impl Op for BenchOp {
        fn start(&mut self) -> Result<RunIo, OpResult> {
            self.t0 = Some(Instant::now());
            bench_prepare(
                &self.dev,
                self.off,
                bench_buf(self.buf, self.len),
                self.write,
            )
        }
        fn finish(&mut self, io: RunIo, res: io::Result<usize>) -> OpResult {
            let r = bench_finish(&self.dev, io, bench_buf(self.buf, self.len), res);
            assert!(r.0[0], "bench I/O failed: {r:?}");
            r
        }
        fn done(self: Box<Self>, _results: Vec<bool>) {
            lock(&self.lat).push(self.t0.unwrap().elapsed());
        }
    }

    fn bench_prepare(
        dev: &Device,
        off: u64,
        buf: &mut [u8],
        write: bool,
    ) -> Result<RunIo, OpResult> {
        if write {
            let item = WriteItem {
                payload_hash: xxh3_64(buf),
                payload: buf,
                ident: [7; 16],
                gang: 1,
                storage_key: b"k",
                seq: 1,
            };
            Ok(dev.prepare_write(off, &[item], 1).unwrap())
        } else {
            let mut items = [ReadItem {
                buf,
                ident: [7; 16],
                verify: false,
                check: None,
            }];
            Ok(dev.prepare_read(off, &mut items))
        }
    }

    fn bench_finish(dev: &Device, io: RunIo, buf: &mut [u8], res: io::Result<usize>) -> OpResult {
        let (ok, failed) = if io.write {
            dev.finish_write(&io, res).unwrap()
        } else {
            let mut items = [ReadItem {
                buf,
                ident: [7; 16],
                verify: false,
                check: None,
            }];
            dev.finish_read(io, &mut items, res).unwrap()
        };
        (ok, Some(failed))
    }

    /// File-backed microbenchmark: the old path (`qd` threads, each one
    /// blocking `pwritev`/`preadv` per run, as the per-device workers did)
    /// against the ring (a budget of `qd` runs on one thread), O_DIRECT on a
    /// regular file in target/. File numbers are not device evidence.
    /// `cargo test --release --no-default-features bench_ring -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_ring_vs_sync() {
        let d = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/kvlog-bench");
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let region: u64 = 1 << 30;
        let p = sparse_file(&d.join("dev"), DATA_START + region + SEG);
        let mut o = opts(true);
        o.use_odirect = true;
        o.max_inflight_bytes = 1 << 40;
        o.write_age_ms = 0;
        // Allocate every block first so writes do not measure allocation.
        Device::open(0, &p, &o).unwrap();
        let f = OpenOptions::new().write(true).open(&p).unwrap();
        let chunk = vec![0x11u8; 8 << 20];
        for i in 0..(region >> 23) {
            f.write_all_at(&chunk, DATA_START + (i << 23)).unwrap();
        }
        f.sync_all().unwrap();
        drop(f);
        o.format_if_empty = false;
        println!("path  op     run  qd   GB/s   p50_ms  p99_ms");
        for run in [1usize << 20, 4 << 20] {
            let n = (region / (run as u64 + 4096)) as usize;
            let len = run - OBJECT_HEADER_BYTES; // one record per run
            let offs: Vec<u64> = (0..n as u64).map(|i| DATA_START + i * run as u64).collect();
            let mut mem = AlignedBuf::new(n * run);
            let base = mem.view(n * run).as_mut_ptr() as usize;
            for qd in [1usize, 4, 16, 32] {
                for write in [true, false] {
                    let name = if write { "write" } else { "read " };
                    // Old path: qd blocking threads.
                    let dev = Device::open(0, &p, &o).unwrap();
                    let lat = Arc::new(Mutex::new(Vec::new()));
                    let t = Instant::now();
                    std::thread::scope(|sc| {
                        for w in 0..qd {
                            let (dev, lat, offs) = (&dev, &lat, &offs);
                            sc.spawn(move || {
                                for i in (w..n).step_by(qd) {
                                    // Run `i` owns bytes [i*run, i*run+len).
                                    let buf = bench_buf((base + i * run) as *mut u8, len);
                                    let t0 = Instant::now();
                                    let io = bench_prepare(dev, offs[i], buf, write).unwrap();
                                    let res = dev.run_sync(&io);
                                    assert!(bench_finish(dev, io, buf, res).0[0]);
                                    lock(lat).push(t0.elapsed());
                                }
                            });
                        }
                    });
                    report("sync", name, run, qd, n * run, t.elapsed(), &lat);
                    drop(dev);
                    // Ring: qd runs in flight on one thread.
                    let mut ro = opts(false);
                    ro.use_odirect = true;
                    // A budget of `qd` runs.
                    ro.max_inflight_bytes = (qd * run) as u64;
                    ro.write_age_ms = 0;
                    ro.io_threads = 1;
                    let dev = Device::open(0, &p, &ro).unwrap();
                    let lat = Arc::new(Mutex::new(Vec::new()));
                    let t = Instant::now();
                    for (i, &off) in offs.iter().enumerate() {
                        let op = BenchOp {
                            dev: dev.clone(),
                            off,
                            buf: (base + i * run) as *mut u8,
                            len,
                            write,
                            t0: None,
                            lat: lat.clone(),
                        };
                        dev.submit(Box::new(op), run as u64, 1, !write);
                    }
                    while lock(&lat).len() < n {
                        std::thread::sleep(Duration::from_micros(200));
                    }
                    report("ring", name, run, qd, n * run, t.elapsed(), &lat);
                    dev.shutdown();
                }
            }
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    fn report(
        path: &str,
        op: &str,
        run: usize,
        qd: usize,
        bytes: usize,
        wall: Duration,
        lat: &Mutex<Vec<Duration>>,
    ) {
        let mut l = lock(lat).clone();
        l.sort();
        let pct = |q: f64| l[((l.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
        println!(
            "{path}  {op}  {}M  {qd:>2}  {:>5.2}  {:>6.2}  {:>6.2}",
            run >> 20,
            bytes as f64 / wall.as_secs_f64() / 1e9,
            pct(0.5),
            pct(0.99)
        );
    }
}
