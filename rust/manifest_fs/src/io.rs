// SPDX-License-Identifier: Apache-2.0
use std::cell::RefCell;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, IoSlice};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Condvar, Mutex};

/// The direct-I/O unit, for all three O_DIRECT conditions. File offsets and
/// transfer lengths are BLOCK multiples by format (objects start on a block
/// and occupy whole blocks). Memory addresses must be BLOCK-aligned too:
/// `check_dio_align` refuses a mount that reports a stricter memory or offset
/// alignment, and the open probe refuses one without O_DIRECT, so BLOCK is
/// the stricter of 4096 and what the mount requires.
pub const BLOCK: usize = 4096;

pub struct Aligned {
    ptr: NonNull<u8>,
    len: usize,
}

// The allocation is exclusively owned and accessible only through a borrow.
unsafe impl Send for Aligned {}
unsafe impl Sync for Aligned {}

/// From this size up, buffers are mapped, not allocated: freed, a mapping
/// returns to the kernel, where malloc would keep a large freed chunk (its
/// threshold for mapping rises with each one freed) and the reader's
/// resident memory with it. Mapped pages are page-aligned and zeroed.
const MAP_BYTES: usize = 1 << 20;

impl Aligned {
    pub fn new(len: usize) -> io::Result<Self> {
        // Allocation and slice lengths are restricted to the isize range.
        if len == 0 || len > isize::MAX as usize {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid I/O allocation",
            ));
        }
        if len >= MAP_BYTES {
            // SAFETY: a fresh private anonymous mapping, owned by Self.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            let ptr = NonNull::new(ptr.cast::<u8>()).expect("mmap returned null");
            return Ok(Self { ptr, len });
        }
        let mut ptr = std::ptr::null_mut();
        let result = unsafe { libc::posix_memalign(&mut ptr, BLOCK, len) };
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result));
        }
        let ptr = NonNull::new(ptr.cast::<u8>()).expect("posix_memalign returned null");
        unsafe { ptr.as_ptr().write_bytes(0, len) };
        Ok(Self { ptr, len })
    }

    pub fn as_slice(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    pub fn as_mut(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for Aligned {
    fn drop(&mut self) {
        if self.len >= MAP_BYTES {
            unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
        } else {
            unsafe { libc::free(self.ptr.as_ptr().cast()) }
        }
    }
}

pub fn direct(path: &Path, write: bool, create_new: bool) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(write)
        .create_new(create_new)
        .mode(0o644)
        .custom_flags(libc::O_DIRECT | libc::O_NOFOLLOW)
        .open(path)
}

/// Refuse a mount whose reported direct-I/O alignment exceeds BLOCK. Mounts
/// that do not report it (NFS) rely on the BLOCK-sized open probe.
pub fn check_dio_align(file: &File) -> io::Result<()> {
    // SAFETY: statx writes only into `stx`; the path is a valid C string.
    let mut stx: libc::statx = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::statx(
            file.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_DIOALIGN,
            &mut stx,
        )
    };
    if rc == 0
        && stx.stx_mask & libc::STATX_DIOALIGN != 0
        && (stx.stx_dio_mem_align as usize > BLOCK || stx.stx_dio_offset_align as usize > BLOCK)
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "mount requires direct-I/O alignment of {} (memory) / {} (offset) bytes; \
                 manifest_fs supports up to {BLOCK}",
                stx.stx_dio_mem_align, stx.stx_dio_offset_align
            ),
        ));
    }
    Ok(())
}

/// Copies the object I/O could not avoid, reported by report_status.
#[derive(Default)]
pub struct Copies {
    /// Objects whose L1 address is not BLOCK-aligned: moved whole through
    /// an aligned scratch buffer.
    pub unaligned: AtomicU64,
    /// Bytes copied through the tail bounce or the scratch buffers.
    pub bounce_bytes: AtomicU64,
}

impl Copies {
    fn count(&self, unaligned: bool, bytes: usize) {
        if unaligned {
            self.unaligned.fetch_add(1, Relaxed);
        }
        self.bounce_bytes.fetch_add(bytes as u64, Relaxed);
    }
}

thread_local! {
    /// This thread's reusable aligned block for a payload's last partial block.
    static TAIL: RefCell<Option<Aligned>> = const { RefCell::new(None) };
}

fn with_tail<R>(f: impl FnOnce(&mut [u8]) -> io::Result<R>) -> io::Result<R> {
    TAIL.with(|tail| {
        let mut tail = tail.borrow_mut();
        if tail.is_none() {
            *tail = Some(Aligned::new(BLOCK)?);
        }
        f(tail.as_mut().unwrap().as_mut())
    })
}

fn misaligned(offset: u64) -> io::Result<()> {
    if offset % BLOCK as u64 != 0 {
        // What O_DIRECT would answer; the format never places such an object.
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    Ok(())
}

fn retry(mut io: impl FnMut() -> isize) -> io::Result<usize> {
    loop {
        let n = io();
        if n >= 0 {
            return Ok(n as usize);
        }
        let err = io::Error::last_os_error();
        if err.kind() != ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

/// Benchmarks only (cargo feature `bench-delay`, off in builds): model a
/// network filesystem's server before each object read or write. With
/// `MANIFEST_FS_BENCH_GIBPS`, objects pass one at a time, in arrival order,
/// through a link of that bandwidth (reads queue behind writes); then each
/// waits about `MANIFEST_FS_BENCH_DELAY_US` more (uniform from half to 1.5
/// times), its round trip.
#[cfg(feature = "bench-delay")]
fn bench_delay(bytes: usize) {
    use std::time::{Duration, Instant};
    static CONF: std::sync::OnceLock<(Duration, f64)> = std::sync::OnceLock::new();
    static FREE: Mutex<Option<Instant>> = Mutex::new(None);
    let (delay, rate) = *CONF.get_or_init(|| {
        let var = |name| std::env::var(name).ok().and_then(|v| v.parse::<f64>().ok());
        let us = var("MANIFEST_FS_BENCH_DELAY_US").unwrap_or(0.0);
        let gibps = var("MANIFEST_FS_BENCH_GIBPS").unwrap_or(0.0);
        (
            Duration::from_secs_f64(us / 1e6),
            gibps * (1u64 << 30) as f64,
        )
    });
    let mut done = Instant::now();
    if rate > 0.0 {
        let mut free = FREE.lock().unwrap();
        let start = free.map_or(done, |free| free.max(done));
        done = start + Duration::from_secs_f64(bytes as f64 / rate);
        *free = Some(done);
    }
    if !delay.is_zero() {
        // Uniform in [delay / 2, 3 * delay / 2), from a per-thread xorshift.
        thread_local!(static STATE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) });
        let r = STATE.with(|s| {
            // Seeded by the cell's address: distinct per thread.
            let mut x = s.get().max(s as *const _ as u64 | 1);
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            s.set(x);
            x
        });
        done += delay / 2 + delay.mul_f64((r >> 11) as f64 / (1u64 << 53) as f64);
    }
    std::thread::sleep(done.saturating_duration_since(Instant::now()));
}

#[cfg(not(feature = "bench-delay"))]
fn bench_delay(_: usize) {}

/// Write object `data` (any length) at block `offset` with one `pwritev`, as
/// pool.write_object: the BLOCK-multiple prefix straight from `data`, the
/// tail through this thread's bounce block padded with zeros. A `data` not
/// BLOCK-aligned in memory goes whole through a scratch buffer. Never reads
/// outside `data`; a short write is an error.
pub fn write_object(file: &File, data: &[u8], offset: u64, copies: &Copies) -> io::Result<()> {
    misaligned(offset)?;
    bench_delay(data.len());
    let prefix = data.len() / BLOCK * BLOCK;
    let tail = data.len() - prefix;
    if data.as_ptr() as usize % BLOCK != 0 {
        copies.count(true, data.len());
        let mut scratch = Aligned::new(data.len().div_ceil(BLOCK) * BLOCK)?;
        scratch.as_mut()[..data.len()].copy_from_slice(data);
        return write_at(file, scratch.as_slice(), offset);
    }
    with_tail(|pad| {
        let mut iov = Vec::with_capacity(2);
        if prefix > 0 {
            iov.push(IoSlice::new(&data[..prefix]));
        }
        if tail > 0 {
            pad[..tail].copy_from_slice(&data[prefix..]);
            pad[tail..].fill(0);
            copies.count(false, tail);
            iov.push(IoSlice::new(pad));
        }
        // SAFETY: IoSlice is ABI-compatible with iovec; every base is
        // BLOCK-aligned and every length a BLOCK multiple.
        let n = retry(|| unsafe {
            libc::pwritev(
                file.as_raw_fd(),
                iov.as_ptr().cast(),
                iov.len() as libc::c_int,
                offset as libc::off_t,
            )
        })?;
        if n != prefix + if tail > 0 { BLOCK } else { 0 } {
            return Err(io::Error::new(ErrorKind::WriteZero, "short direct write"));
        }
        Ok(())
    })
}

/// Read the object of `len` bytes at block `offset` into `dst` with one
/// `preadv`, as pool._read_object: the BLOCK-multiple prefix straight into
/// `dst`, the tail through this thread's bounce block. A `dst` not
/// BLOCK-aligned in memory is read whole through a scratch buffer. Never
/// writes outside `dst..dst + len`. Returns the bytes read; only when that
/// is the whole allocation (`len` rounded up to BLOCK) has every byte of
/// `dst` been written. Otherwise `dst` may hold garbage or be left as it was.
///
/// `dst` is a raw pointer, not `&mut [u8]`: the target (an L1 slot) need not
/// be initialized, and no reference is formed over it here.
///
/// # Safety
/// `dst..dst + len` must be valid for writes and used by nothing else for
/// the duration of the call.
pub unsafe fn read_object(
    file: &File,
    dst: *mut u8,
    len: usize,
    offset: u64,
    copies: &Copies,
) -> io::Result<usize> {
    misaligned(offset)?;
    bench_delay(len);
    let prefix = len / BLOCK * BLOCK;
    let tail = len - prefix;
    let alloc = len.div_ceil(BLOCK) * BLOCK;
    if dst as usize % BLOCK != 0 {
        copies.count(true, len);
        let mut scratch = Aligned::new(alloc)?;
        let n = read_at(file, scratch.as_mut(), offset)?;
        if n == alloc {
            // SAFETY: the caller's contract; scratch holds at least len bytes.
            unsafe { std::ptr::copy_nonoverlapping(scratch.as_slice().as_ptr(), dst, len) };
        }
        return Ok(n);
    }
    with_tail(|bounce| {
        let mut iov = Vec::with_capacity(2);
        if prefix > 0 {
            iov.push(libc::iovec {
                iov_base: dst.cast(),
                iov_len: prefix,
            });
        }
        if tail > 0 {
            iov.push(libc::iovec {
                iov_base: bounce.as_mut_ptr().cast(),
                iov_len: BLOCK,
            });
        }
        // SAFETY: every iovec lies within dst..dst + len or the bounce block;
        // every base is BLOCK-aligned and every length a BLOCK multiple.
        let n = retry(|| unsafe {
            libc::preadv(
                file.as_raw_fd(),
                iov.as_ptr(),
                iov.len() as libc::c_int,
                offset as libc::off_t,
            )
        })?;
        if tail > 0 && n == alloc {
            // SAFETY: dst + prefix + tail == dst + len, within the target.
            unsafe { std::ptr::copy_nonoverlapping(bounce.as_ptr(), dst.add(prefix), tail) };
            copies.count(false, tail);
        }
        Ok(n)
    })
}

pub fn write_at(file: &File, data: &[u8], offset: u64) -> io::Result<()> {
    loop {
        match file.write_at(data, offset) {
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Ok(n) if n == data.len() => return Ok(()),
            Ok(_) => return Err(io::Error::new(ErrorKind::WriteZero, "short direct write")),
            Err(err) => return Err(err),
        }
    }
}

pub fn read_at(file: &File, data: &mut [u8], offset: u64) -> io::Result<usize> {
    loop {
        match file.read_at(data, offset) {
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

pub fn write_blocks(file: &File, data: &[u8], offset: u64) -> io::Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut buf = Aligned::new(data.len())?;
    buf.as_mut().copy_from_slice(data);
    write_at(file, buf.as_slice(), offset)
}

/// Another client's mkdir of a parent can make ours fail with ENOENT while
/// this client still caches the parent's absence (NFS); listing the
/// grandparent refreshes it. Three tries, as in Python.
pub fn mkdirs(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    for attempt in 0.. {
        match fs::create_dir(path) {
            Ok(()) => return File::open(parent)?.sync_all(),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                // Another client made it, and this client may still cache its
                // absence (stat ENOENT): listing the parent refreshes that.
                if !path.is_dir() {
                    let _ = parent.read_dir().map(Iterator::count);
                }
                return if path.is_dir() { Ok(()) } else { Err(err) };
            }
            Err(err) if err.kind() == ErrorKind::NotFound && attempt < 2 => {
                mkdirs(parent)?;
                if let Some(grandparent) = parent.parent().filter(|p| !p.as_os_str().is_empty()) {
                    let _ = grandparent.read_dir().map(Iterator::count);
                }
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!()
}

pub fn unlink(path: &Path) {
    if let Err(err) = fs::remove_file(path) {
        if err.kind() != ErrorKind::NotFound {
            eprintln!("manifest_fs: unable to unlink {}: {err}", path.display());
        }
    }
}

pub struct LoadGate {
    state: Mutex<(usize, usize)>,
    changed: Condvar,
    many: usize,
    few: usize,
}

impl LoadGate {
    pub fn new(writers: usize, prioritize_reads: bool) -> Self {
        Self {
            state: Mutex::new((0, 0)),
            changed: Condvar::new(),
            many: writers,
            few: if prioritize_reads {
                (writers / 8).max(2).min(writers)
            } else {
                writers
            },
        }
    }

    pub fn read(&self) -> Permit<'_> {
        self.state.lock().unwrap().0 += 1;
        Permit {
            gate: self,
            read: true,
        }
    }

    pub fn write(&self) -> Permit<'_> {
        let mut state = self
            .changed
            .wait_while(self.state.lock().unwrap(), |state| {
                let (reads, writes) = *state;
                writes >= if reads > 0 { self.few } else { self.many }
            })
            .unwrap();
        state.1 += 1;
        Permit {
            gate: self,
            read: false,
        }
    }
}

pub struct Permit<'a> {
    gate: &'a LoadGate,
    read: bool,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap();
        // As pool.LoadFirst: a write's end frees one slot, for one waiter;
        // the last read's end raises the limit, for all of them. Waking
        // every waiting writer on every end had them contend for the lock.
        if self.read {
            state.0 -= 1;
            if state.0 == 0 {
                self.gate.changed.notify_all();
            }
        } else {
            state.1 -= 1;
            self.gate.changed.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_file(name: &str) -> File {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-io", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        let _ = fs::remove_file(&path);
        direct(&path, true, true).unwrap()
    }

    /// An arena of guard bytes around object ranges at chosen addresses.
    fn arena() -> Aligned {
        let mut arena = Aligned::new(8 * BLOCK).unwrap();
        arena.as_mut().fill(0xEE);
        arena
    }

    #[test]
    fn objects_round_trip_in_place_without_touching_neighbours() {
        let file = scratch_file("roundtrip");
        // (address offset in the arena, length): aligned, < BLOCK, k * BLOCK,
        // k * BLOCK + r, then misaligned addresses with and without a tail.
        let cases = [
            (0, BLOCK + 100),
            (0, 100),
            (0, 2 * BLOCK),
            (BLOCK, 2 * BLOCK + 7),
            (8, 2 * BLOCK + 7),
            (BLOCK + 512, 2 * BLOCK),
        ];
        for (n, &(at, len)) in cases.iter().enumerate() {
            let copies = Copies::default();
            let mut src = arena();
            for (i, b) in src.as_mut()[at..at + len].iter_mut().enumerate() {
                *b = (i * 7 + n) as u8;
            }
            let offset = (n * 4 * BLOCK) as u64;
            write_object(&file, &src.as_slice()[at..at + len], offset, &copies).unwrap();
            // The padding of the last block is zeros.
            let alloc = len.div_ceil(BLOCK) * BLOCK;
            let mut disk = Aligned::new(alloc).unwrap();
            assert_eq!(read_at(&file, disk.as_mut(), offset).unwrap(), alloc);
            assert_eq!(&disk.as_slice()[..len], &src.as_slice()[at..at + len]);
            assert!(disk.as_slice()[len..].iter().all(|&b| b == 0));

            let mut dst = arena();
            let at_ptr = dst.as_mut()[at..].as_mut_ptr();
            let n_read = unsafe { read_object(&file, at_ptr, len, offset, &copies) };
            assert_eq!(n_read.unwrap(), alloc);
            assert_eq!(&dst.as_slice()[at..at + len], &src.as_slice()[at..at + len]);
            assert!(dst.as_slice()[..at].iter().all(|&b| b == 0xEE));
            assert!(dst.as_slice()[at + len..].iter().all(|&b| b == 0xEE));

            let unaligned = at % BLOCK != 0;
            assert_eq!(copies.unaligned.load(Relaxed), 2 * unaligned as u64);
            let bounced = if unaligned { len } else { len % BLOCK };
            assert_eq!(copies.bounce_bytes.load(Relaxed), 2 * bounced as u64);
        }
    }

    #[test]
    fn small_and_mapped_buffers_are_aligned_zeroed_and_writable() {
        for len in [BLOCK, MAP_BYTES - BLOCK, MAP_BYTES, 3 * MAP_BYTES] {
            let mut buf = Aligned::new(len).unwrap();
            assert_eq!(buf.as_slice().as_ptr() as usize % BLOCK, 0);
            assert!(buf.as_slice().iter().all(|&b| b == 0));
            buf.as_mut()[len - 1] = 1;
            assert_eq!(buf.as_slice()[len - 1], 1);
        }
    }

    #[test]
    fn a_misaligned_file_offset_is_einval_and_writes_nothing() {
        let file = scratch_file("offset");
        let copies = Copies::default();
        let mut buf = Aligned::new(BLOCK).unwrap();
        let err = write_object(&file, buf.as_slice(), 512, &copies).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
        assert_eq!(file.metadata().unwrap().len(), 0);
        let err = unsafe { read_object(&file, buf.as_mut().as_mut_ptr(), BLOCK, 512, &copies) };
        let err = err.unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
    }

    #[test]
    fn a_short_read_leaves_the_tail_untouched() {
        let file = scratch_file("short");
        let copies = Copies::default();
        let mut dst = arena();
        // Nothing on disk: preadv returns 0, the tail stays as it was.
        let n = unsafe { read_object(&file, dst.as_mut().as_mut_ptr(), BLOCK + 9, 0, &copies) };
        let n = n.unwrap();
        assert_eq!(n, 0);
        assert!(dst.as_slice()[BLOCK..].iter().all(|&b| b == 0xEE));
    }
}
