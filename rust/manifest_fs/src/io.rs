// SPDX-License-Identifier: Apache-2.0
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::ptr::NonNull;
use std::slice;
use std::sync::{Condvar, Mutex};

pub const BLOCK: usize = 4096;

pub struct Aligned {
    ptr: NonNull<u8>,
    len: usize,
}

// The allocation is exclusively owned and accessible only through a borrow.
unsafe impl Send for Aligned {}
unsafe impl Sync for Aligned {}

impl Aligned {
    pub fn new(len: usize) -> io::Result<Self> {
        let mut ptr = std::ptr::null_mut();
        // Allocation and slice lengths are restricted to the isize range.
        if len == 0 || len > isize::MAX as usize {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid I/O allocation",
            ));
        }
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
        unsafe { libc::free(self.ptr.as_ptr().cast()) }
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
            Err(err) if err.kind() == ErrorKind::AlreadyExists && path.is_dir() => return Ok(()),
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
        if self.read {
            state.0 -= 1;
        } else {
            state.1 -= 1;
        }
        self.gate.changed.notify_all();
    }
}
