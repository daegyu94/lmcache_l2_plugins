// SPDX-License-Identifier: Apache-2.0
use crate::format::{
    corrupt, key_hash, pack, read_supers, replay, write_super, Entry, Index, Key, Record, Segment,
    Super, MAX_KEY_BYTES,
};
use crate::io::{
    check_dio_align, direct, mkdirs, read_at, unlink, write_blocks, write_object, Aligned, Copies,
    LoadGate, BLOCK,
};
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MIN_LOG_BLOCKS: u64 = 4096;
const BACKGROUND_ROTATION_KEYS: usize = 4096;
pub type KeyEvent = (&'static str, Vec<(String, u64)>);
pub type StoreResult = (bool, String, Vec<bool>);

pub struct Config {
    pub capacity: u64,
    pub streams: usize,
    pub sync_log: bool,
}

pub struct WriteItem<'a> {
    pub name: &'a str,
    /// The object bytes, exactly its length (an L1 buffer in the connector).
    pub data: &'a [u8],
    pub layout: u64,
}

#[derive(Default)]
pub struct Published {
    pub index: Index,
    pub files: HashMap<Segment, Arc<File>>,
    pub log_error: Option<String>,
    pub dropped: u64,
    pub sealed: u64,
    pub epoch: u32,
    pub segments: usize,
    pub used_bytes: u64,
}

struct Ownership {
    dir: PathBuf,
    lock: Option<File>,
}

static OWNED: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();

impl Ownership {
    fn acquire(dir: &Path) -> io::Result<Self> {
        let dir = dir.canonicalize()?;
        if !OWNED
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .insert(dir.clone())
        {
            return Err(io::Error::new(ErrorKind::WouldBlock, "pool already owned"));
        }
        let mut guard = Self { dir, lock: None };
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(guard.dir.join("lock"))?;
        let mut spec = libc::flock {
            l_type: libc::F_WRLCK as _,
            l_whence: libc::SEEK_SET as _,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        let mut rc = unsafe { libc::fcntl(lock.as_raw_fd(), libc::F_OFD_SETLK, &mut spec) };
        if rc == -1
            && matches!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::EINVAL | libc::EOPNOTSUPP)
            )
        {
            rc = unsafe { libc::fcntl(lock.as_raw_fd(), libc::F_SETLK, &mut spec) };
        }
        if rc == -1 {
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::ENOLCK | libc::EOPNOTSUPP | libc::ENOSYS) => {
                    eprintln!("manifest_fs: advisory ownership unavailable: {err}");
                }
                Some(libc::EAGAIN | libc::EACCES) => {
                    return Err(io::Error::new(
                        ErrorKind::WouldBlock,
                        format!("{} is owned by a live server", guard.dir.display()),
                    ));
                }
                _ => return Err(err),
            }
        }
        guard.lock = Some(lock);
        Ok(guard)
    }
}

impl Drop for Ownership {
    fn drop(&mut self) {
        drop(self.lock.take());
        OWNED.get().unwrap().lock().unwrap().remove(&self.dir);
    }
}

struct Log {
    fd: File,
    sb: Super,
    next: u64,
    cap: u64,
}

struct PreparedLog {
    log: Option<Log>,
    path: PathBuf,
}

impl Drop for PreparedLog {
    fn drop(&mut self) {
        if let Some(log) = self.log.take() {
            drop(log);
            unlink(&self.path);
        }
    }
}

struct Rotation {
    worker: JoinHandle<io::Result<PreparedLog>>,
    delta: Vec<Record>,
}

fn prepare_log(
    dir: &Path,
    sb: Super,
    mut snapshot: Vec<(Key, Entry, String)>,
) -> io::Result<PreparedLog> {
    let path = dir.join(&sb.log);
    let fd = direct(&path, true, true)?;
    let mut prepared = PreparedLog {
        log: Some(Log {
            fd,
            sb,
            next: 0,
            cap: MIN_LOG_BLOCKS,
        }),
        path,
    };
    let log = prepared.log.as_mut().unwrap();
    snapshot.sort_unstable_by_key(|(_, entry, _)| (entry.seg, entry.offset));
    let records: Vec<_> = snapshot
        .into_iter()
        .map(|(key, entry, name)| Record::Put(key, entry, name))
        .collect();
    for chunk in records.chunks(256) {
        let data = pack(chunk, &log.sb, log.next);
        write_blocks(&log.fd, &data, log.next * BLOCK as u64)?;
        log.next += (data.len() / BLOCK) as u64;
    }
    log.cap = MIN_LOG_BLOCKS.max(log.next * 8);
    log.fd.set_len(log.cap * BLOCK as u64)?;
    log.fd.sync_data()?;
    File::open(dir)?.sync_all()?;
    Ok(prepared)
}

struct SegmentFile {
    fd: Option<Arc<File>>,
    bytes: u64,
    next: u64,
    /// Some object was ever published in it (DEL does not clear this).
    published: bool,
}

pub struct Owner {
    dir: PathBuf,
    config: Config,
    published: Arc<RwLock<Published>>,
    copies: Arc<Copies>,
    super_fd: File,
    log: Option<Log>,
    previous_log: String,
    unsettled_logs: Vec<String>,
    rotation: Option<Rotation>,
    rotation_after: Instant,
    rotate_after: Instant,
    epoch: u32,
    nonce: u64,
    log_number: u32,
    segment_number: u32,
    sequence: u64,
    segment_bytes: u64,
    max_segment: u64,
    segments: BTreeMap<Segment, SegmentFile>,
    reserved_bytes: u64,
    open: Vec<Option<Segment>>,
    next_stream: usize,
    superseded: bool,
    _ownership: Ownership,
}

impl Drop for Owner {
    fn drop(&mut self) {
        // Finish the log writer before the pool lock is released.
        if let Some(rotation) = self.rotation.take() {
            let _ = rotation.worker.join();
        }
    }
}

impl Owner {
    pub fn open(dir: PathBuf, config: Config) -> io::Result<Self> {
        let block = BLOCK as u64;
        let divisor = (config.streams as u64)
            .checked_add(2)
            .ok_or_else(|| corrupt("invalid stream count"))?;
        let max_segment = config.capacity / divisor / block * block;
        if config.streams == 0 || max_segment < 4 * block {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "capacity too small for open_segments",
            ));
        }
        mkdirs(&dir)?;
        let ownership = Ownership::acquire(&dir)?;
        let super_path = dir.join("super");
        let super_fd = match direct(&super_path, true, true) {
            Err(err) if err.kind() == ErrorKind::AlreadyExists => direct(&super_path, true, false)?,
            result => result?,
        };
        let mut probe = Aligned::new(BLOCK)?;
        probe.as_mut()[..8].copy_from_slice(b"DFSPROBE");
        write_blocks(&super_fd, probe.as_slice(), 2 * block)?;
        if read_at(&super_fd, probe.as_mut(), 2 * block)? != BLOCK
            || &probe.as_slice()[..8] != b"DFSPROBE"
        {
            return Err(io::Error::other("O_DIRECT probe failed"));
        }
        check_dio_align(&super_fd)?;

        let copies = read_supers(&super_fd)?;
        let mut names = Vec::new();
        for path in dir.read_dir()? {
            if let Ok(name) = path?.file_name().into_string() {
                names.push(name);
            }
        }
        let present: HashSet<_> = names
            .iter()
            .filter_map(|n| Segment::parse(n, "seg"))
            .collect();
        let epoch = names
            .iter()
            .filter_map(|n| Segment::parse(n, "seg").or_else(|| Segment::parse(n, "log")))
            .map(|id| id.0)
            .chain(copies.iter().map(|sb| sb.epoch))
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| corrupt("epoch exhausted"))?;
        let mut nonce = [0; 8];
        getrandom::getrandom(&mut nonce).map_err(|err| io::Error::other(err.to_string()))?;
        let nonce = u64::from_le_bytes(nonce) & i64::MAX as u64;

        let mut index = Index::default();
        let mut previous_log = String::new();
        let mut collect = copies.is_empty();
        for (i, sb) in copies.iter().enumerate() {
            if sb.log.is_empty() {
                continue;
            }
            let fd = match direct(&dir.join(&sb.log), false, false) {
                Ok(fd) => fd,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            replay(&fd, sb, 0, true, |record| {
                if !matches!(&record, Record::Put(_, e, _) if !present.contains(&e.seg)) {
                    index.apply(record);
                }
            })?;
            previous_log.clone_from(&sb.log);
            collect = i == 0;
            break;
        }
        let mut segments = BTreeMap::new();
        let mut reserved_bytes = 0u64;
        for seg in index.segments.keys() {
            let bytes = fs::metadata(dir.join(seg.name("seg")))?.len();
            segments.insert(
                *seg,
                SegmentFile {
                    fd: None,
                    bytes,
                    next: bytes,
                    published: true,
                },
            );
            reserved_bytes = reserved_bytes
                .checked_add(bytes)
                .ok_or_else(|| corrupt("invalid segment sizes"))?;
        }
        // Falling back to the older copy can be caused by a temporarily
        // invisible name. Keep its newer counterpart and data in that case.
        if collect {
            for name in &names {
                if Segment::parse(name, "seg").is_some_and(|id| !segments.contains_key(&id))
                    || (Segment::parse(name, "log").is_some() && *name != previous_log)
                {
                    unlink(&dir.join(name));
                }
            }
        }
        let segment_bytes = (config.capacity / 128).div_ceil(block) * block;
        let segment_bytes = segment_bytes.clamp(64 << 20, 1 << 30);
        let open = vec![None; config.streams];
        // Progress beyond both copies, including an unreadable latest copy.
        // Target the opposite slot from the log we actually recovered.
        let mut sequence = copies.iter().map(|sb| sb.seq).max().unwrap_or(0);
        if let Some(recovered) = copies.iter().find(|sb| sb.log == previous_log) {
            if sequence % 2 != recovered.seq % 2 {
                sequence = sequence
                    .checked_add(1)
                    .ok_or_else(|| corrupt("sequence exhausted"))?;
            }
        }
        let published = Arc::new(RwLock::new(Published {
            segments: segments.len(),
            used_bytes: reserved_bytes,
            index,
            epoch,
            ..Published::default()
        }));
        let mut owner = Self {
            dir,
            config,
            published,
            copies: Arc::default(),
            super_fd,
            log: None,
            previous_log,
            unsettled_logs: Vec::new(),
            rotation: None,
            rotation_after: Instant::now(),
            rotate_after: Instant::now(),
            epoch,
            nonce,
            log_number: 0,
            segment_number: 0,
            sequence,
            segment_bytes,
            max_segment,
            segments,
            reserved_bytes,
            open,
            next_stream: 0,
            superseded: false,
            _ownership: ownership,
        };
        owner.rotate()?;
        Ok(owner)
    }

    pub fn published(&self) -> Arc<RwLock<Published>> {
        self.published.clone()
    }

    pub fn copies(&self) -> Arc<Copies> {
        self.copies.clone()
    }

    fn next_super(&mut self) -> io::Result<Super> {
        self.log_number = self
            .log_number
            .checked_add(1)
            .ok_or_else(|| corrupt("log number exhausted"))?;
        let seq = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| corrupt("sequence exhausted"))?;
        Ok(Super {
            seq,
            epoch: self.epoch,
            nonce: self.nonce,
            log: Segment(self.epoch, self.nonce, self.log_number).name("log"),
        })
    }

    fn snapshot(&self) -> Vec<(Key, Entry, String)> {
        self.published
            .read()
            .unwrap()
            .index
            .keys
            .iter()
            .map(|(key, (entry, name))| (*key, entry.clone(), name.clone()))
            .collect()
    }

    fn start_rotation(&mut self) -> io::Result<()> {
        let dir = self.dir.clone();
        let sb = self.next_super()?;
        let snapshot = self.snapshot();
        let worker = thread::Builder::new()
            .name("manifest-fs-rotation".into())
            .spawn(move || {
                let prepared = prepare_log(&dir, sb, snapshot)?;
                fault("rotate.background_written");
                Ok(prepared)
            })?;
        self.rotation = Some(Rotation {
            worker,
            delta: Vec::new(),
        });
        Ok(())
    }

    fn finish_rotation(&mut self, rotation: Rotation) -> io::Result<()> {
        let prepared = rotation
            .worker
            .join()
            .map_err(|_| io::Error::other("rotation worker panicked"))??;
        self.activate(prepared, &rotation.delta)
    }

    pub fn maintain_log(&mut self) {
        if self.superseded || self.published.read().unwrap().log_error.is_some() {
            return;
        }
        let result = if self
            .rotation
            .as_ref()
            .is_some_and(|r| r.worker.is_finished())
        {
            let rotation = self.rotation.take().unwrap();
            self.finish_rotation(rotation)
        } else if self.rotation.is_none()
            && Instant::now() >= self.rotation_after
            && self
                .log
                .as_ref()
                .is_some_and(|log| log.next >= 3 * log.cap / 4)
            && self.published.read().unwrap().index.keys.len() >= BACKGROUND_ROTATION_KEYS
        {
            self.start_rotation()
        } else {
            return;
        };
        if let Err(err) = result {
            eprintln!("manifest_fs: background manifest rotation failed: {err}");
            self.rotation_after = Instant::now() + Duration::from_secs(1);
        }
    }

    fn rotate(&mut self) -> io::Result<()> {
        if let Some(rotation) = self.rotation.take() {
            let healthy = self.published.read().unwrap().log_error.is_none();
            if healthy {
                // The old log is full. Finish the compaction now, or build
                // another snapshot if preparation failed.
                if self.finish_rotation(rotation).is_ok() {
                    return Ok(());
                }
            }
            // An abandoned preparation's return value removes its file.
        }
        let sb = self.next_super()?;
        let prepared = prepare_log(&self.dir, sb, self.snapshot())?;
        self.activate(prepared, &[])
    }

    /// Start a new log after a log error; tries are rate-limited because
    /// each may rewrite the compacted index.
    fn try_rotate(&mut self) -> io::Result<()> {
        let now = Instant::now();
        if self.superseded || now < self.rotate_after {
            let error = self.published.read().unwrap().log_error.clone();
            return Err(io::Error::other(
                error.unwrap_or_else(|| "log unavailable".into()),
            ));
        }
        self.rotate_after = now + Duration::from_secs(1);
        self.rotate().inspect_err(|err| {
            eprintln!("manifest_fs: log rotation failed; stores fail until one works: {err}");
            self.published.write().unwrap().log_error = Some(format!("rotation failed: {err}"));
        })
    }

    fn activate(&mut self, mut prepared: PreparedLog, delta: &[Record]) -> io::Result<()> {
        if !delta.is_empty() {
            let log = prepared.log.as_mut().unwrap();
            Self::append_to(log, delta, true)?;
        }
        fault("rotate.log_written");
        self.check_epoch()?;
        // Once super might name the new log, preserve it on any error.
        let log = prepared.log.take().unwrap();
        if let Err(err) = write_super(&self.super_fd, &log.sb) {
            self.published.write().unwrap().log_error = Some(err.to_string());
            self.unsettled_logs.push(log.sb.log);
            if let Ok(copies) = read_supers(&self.super_fd) {
                self.unsettled_logs.retain(|name| {
                    let referenced = copies.iter().any(|sb| sb.log == *name);
                    if !referenced {
                        unlink(&self.dir.join(name));
                    }
                    referenced
                });
            }
            return Err(err);
        }
        self.sequence = log.sb.seq;
        if let Some(old) = self.log.replace(log) {
            let old_name = old.sb.log.clone();
            drop(old);
            let retired = std::mem::replace(&mut self.previous_log, old_name);
            if !retired.is_empty() {
                unlink(&self.dir.join(retired));
            }
        }
        for name in self.unsettled_logs.drain(..) {
            unlink(&self.dir.join(name));
        }
        self.published.write().unwrap().log_error = None;
        Ok(())
    }

    fn append_to(log: &mut Log, records: &[Record], sync: bool) -> io::Result<()> {
        let data = pack(records, &log.sb, log.next);
        let new_next = log.next + (data.len() / BLOCK) as u64;
        if new_next > log.cap {
            let capacity = 2 * new_next;
            log.fd.set_len(capacity * BLOCK as u64)?;
            log.cap = capacity;
        }
        write_blocks(&log.fd, &data, log.next * BLOCK as u64)?;
        if sync {
            log.fd.sync_data()?;
        }
        log.next = new_next;
        Ok(())
    }

    fn check_epoch(&mut self) -> io::Result<()> {
        if self.superseded
            || read_supers(&self.super_fd)?
                .first()
                .is_some_and(|sb| sb.epoch > self.epoch)
        {
            self.superseded = true;
            return Err(io::Error::other("owner superseded by a newer pool epoch"));
        }
        Ok(())
    }

    fn append(&mut self, records: &[Record]) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        if self.superseded {
            return Err(io::Error::other("owner superseded by a newer pool epoch"));
        }
        let result = (|| {
            if self.published.read().unwrap().log_error.is_some() {
                self.try_rotate()?;
            }
            let log = self.log.as_ref().unwrap();
            // Every record fits a block. Delay exact packing until the
            // target log is known unless the worst case would cross its cap.
            let slots = log.cap.saturating_sub(log.next);
            if records.len() as u64 > slots
                && (pack(records, &log.sb, log.next).len() / BLOCK) as u64 > slots
            {
                self.rotate()?;
            }
            let has_drop = records.iter().any(|r| matches!(r, Record::Drop(_)));
            if has_drop {
                // The file is unlinked once its DROP commits: a later start of
                // the pool may index it, and only super tells.
                self.check_epoch()?;
            }
            Self::append_to(
                self.log.as_mut().unwrap(),
                records,
                self.config.sync_log || has_drop,
            )?;
            if let Some(rotation) = &mut self.rotation {
                rotation.delta.extend_from_slice(records);
            }
            Ok(())
        })();
        if let Err(err) = &result {
            // Retire a log with an uncertain tail. Readers may have observed
            // all or part of the failed append until the next rotation.
            let mut published = self.published.write().unwrap();
            if published.log_error.is_none() {
                eprintln!("manifest_fs: log append failed; starting a new log: {err}");
                published.log_error = Some(format!("append failed: {err}"));
                drop(published);
                let _ = self.try_rotate();
            }
        }
        result
    }

    fn evict(&mut self, busy: &HashSet<Segment>, events: &mut Vec<KeyEvent>) -> io::Result<bool> {
        // A newer owner holds the pool: drop nothing more and create no files.
        if self.superseded {
            return Ok(false);
        }
        let victim = self
            .segments
            .keys()
            .copied()
            .find(|s| !self.open.contains(&Some(*s)) && !busy.contains(s));
        let Some(victim) = victim else {
            return Ok(false);
        };
        let segment = self.segments.remove(&victim).unwrap();
        self.reserved_bytes -= segment.bytes;
        drop(segment);
        {
            let mut published = self.published.write().unwrap();
            published.files.remove(&victim);
            let gone = published.index.apply(Record::Drop(victim));
            published.dropped += 1;
            published.segments = self.segments.len();
            published.used_bytes = self.reserved_bytes;
            if !gone.is_empty() {
                events.push(("deleted", gone));
            }
        }
        let committed = self.append(&[Record::Drop(victim)]).is_ok();
        fault("drop.after_record");
        // Unpublished or superseded: a later start may index the segment, so
        // the file stays; a restart reclaims it.
        if committed {
            unlink(&self.dir.join(victim.name("seg")));
        }
        Ok(true)
    }

    fn place(
        &mut self,
        len: u64,
        layout: u64,
        busy: &HashSet<Segment>,
        events: &mut Vec<KeyEvent>,
    ) -> io::Result<Option<Entry>> {
        let size = len.div_ceil(BLOCK as u64) * BLOCK as u64;
        let slot = self.next_stream;
        let current = self.open[slot].filter(|s| {
            let seg = &self.segments[s];
            seg.next + size <= seg.bytes
        });
        let seg = if let Some(current) = current {
            current
        } else {
            let want = self.segment_bytes.max(4 * size).min(self.max_segment);
            while want > self.config.capacity.saturating_sub(self.reserved_bytes) {
                if !self.evict(busy, events)? {
                    return Ok(None);
                }
            }
            self.segment_number = self
                .segment_number
                .checked_add(1)
                .ok_or_else(|| corrupt("segment number exhausted"))?;
            let id = Segment(self.epoch, self.nonce, self.segment_number);
            let path = self.dir.join(id.name("seg"));
            let fd = direct(&path, true, true)?;
            if let Err(err) = fd.set_len(want) {
                drop(fd);
                unlink(&path);
                return Err(err);
            }
            self.reserved_bytes += want;
            self.segments.insert(
                id,
                SegmentFile {
                    fd: Some(Arc::new(fd)),
                    bytes: want,
                    next: 0,
                    published: false,
                },
            );
            self.open[slot] = Some(id);
            id
        };
        self.next_stream = (slot + 1) % self.open.len();
        let segment = self.segments.get_mut(&seg).unwrap();
        let offset = segment.next;
        segment.next += size;
        Ok(Some(Entry {
            seg,
            offset,
            len,
            layout,
            crc: 0,
            digest: [0; 16],
        }))
    }

    pub fn store(
        &mut self,
        batches: &[Vec<WriteItem<'_>>],
        parallel: &rayon::ThreadPool,
        gate: &LoadGate,
        events: &mut Vec<KeyEvent>,
    ) -> Vec<StoreResult> {
        let max_object = self.max_segment / (2 * BLOCK as u64) * BLOCK as u64;
        let mut results: Vec<_> = batches
            .iter()
            .map(|batch| (String::new(), vec![false; batch.len()]))
            .collect();
        if self.superseded {
            // A newer owner has the pool; acknowledged writes would be invisible.
            return results
                .into_iter()
                .map(|(_, written)| (false, "owner superseded".into(), written))
                .collect();
        }
        if self.published.read().unwrap().log_error.is_some() {
            if let Err(err) = self.try_rotate() {
                return results
                    .into_iter()
                    .map(|(_, written)| (false, err.to_string(), written))
                    .collect();
            }
        }
        let mut placed = Vec::new();
        let mut placing = HashSet::new();
        let mut busy = HashSet::new();
        for (b, batch) in batches.iter().enumerate() {
            let error = &mut results[b].0;
            if batch.iter().any(|i| {
                i.name.len() > MAX_KEY_BYTES
                    || i.data.is_empty()
                    || i.data.len() as u64 > max_object
            }) {
                *error = "invalid key or object size".into();
                continue;
            }
            for (i, item) in batch.iter().enumerate() {
                let key = key_hash(item.name);
                if self.published.read().unwrap().index.keys.contains_key(&key) {
                    continue;
                }
                if placing.contains(&key) {
                    *error = "duplicate key in an unpublished batch".into();
                    continue;
                }
                match self.place(item.data.len() as u64, item.layout, &busy, events) {
                    Ok(Some(entry)) => {
                        placing.insert(key);
                        busy.insert(entry.seg);
                        placed.push((b, i, key, entry));
                    }
                    Ok(None) => {
                        *error = "no FIFO segment available".into();
                        break;
                    }
                    Err(err) => {
                        *error = err.to_string();
                        break;
                    }
                }
            }
        }
        let writes: Vec<_> = parallel.install(|| {
            placed
                .into_par_iter()
                .map(|(b, i, key, mut entry)| {
                    let item = &batches[b][i];
                    (entry.crc, entry.digest) = entry.checksum(key, item.data);
                    let fd = self.segments[&entry.seg].fd.as_ref().unwrap();
                    let _writer = gate.write();
                    let result = write_object(fd, item.data, entry.offset, &self.copies);
                    (b, i, key, entry, result)
                })
                .collect()
        });
        let mut records = Vec::new();
        let mut indices = Vec::new();
        let touched: HashSet<Segment> = writes.iter().map(|w| w.3.seg).collect();
        for (b, i, key, entry, result) in writes {
            if let Err(err) = result {
                eprintln!("manifest_fs: segment write failed; sealing it: {err}");
                self.seal(entry.seg);
                results[b].0 = err.to_string();
                continue;
            }
            indices.push((b, i));
            records.push(Record::Put(key, entry, batches[b][i].name.to_owned()));
        }
        fault("store.after_data");
        match self.append(&records) {
            Ok(()) => {
                fault("store.after_put");
                let mut published = self.published.write().unwrap();
                let mut added = Vec::new();
                for record in records {
                    if let Record::Put(_, entry, name) = &record {
                        self.segments.get_mut(&entry.seg).unwrap().published = true;
                        added.push((name.clone(), entry.allocated()));
                        published.files.entry(entry.seg).or_insert_with(|| {
                            self.segments[&entry.seg].fd.as_ref().unwrap().clone()
                        });
                    }
                    published.index.apply(record);
                }
                published.segments = self.segments.len();
                published.used_bytes = self.reserved_bytes;
                if !added.is_empty() {
                    events.push(("stored", added));
                }
                for (b, i) in indices {
                    results[b].1[i] = true;
                }
            }
            Err(err) => {
                for (b, _) in indices {
                    results[b].0 = err.to_string();
                }
            }
        }
        self.release_empty(touched);
        results
            .into_iter()
            .map(|(error, written)| (error.is_empty(), error, written))
            .collect()
    }

    /// Its failed range is never written again; the segment counts only what
    /// was placed in it.
    fn seal(&mut self, seg: Segment) {
        if !self.open.contains(&Some(seg)) {
            return;
        }
        for open in &mut self.open {
            if *open == Some(seg) {
                *open = None;
            }
        }
        let segment = self.segments.get_mut(&seg).unwrap();
        let sealed = segment.next.max(BLOCK as u64);
        self.reserved_bytes -= segment.bytes - sealed;
        segment.bytes = sealed;
        self.published.write().unwrap().sealed += 1;
    }

    /// Remove sealed segments that failed writes left with nothing published,
    /// or they would count against capacity and push published ones out.
    fn release_empty(&mut self, segments: HashSet<Segment>) {
        let mut published = self.published.write().unwrap();
        for seg in segments {
            if self.open.contains(&Some(seg)) || self.segments.get(&seg).is_none_or(|s| s.published)
            {
                continue;
            }
            if let Some(segment) = self.segments.remove(&seg) {
                self.reserved_bytes -= segment.bytes;
                published.files.remove(&seg);
                published.index.segments.remove(&seg);
                unlink(&self.dir.join(seg.name("seg")));
            }
        }
        published.segments = self.segments.len();
        published.used_bytes = self.reserved_bytes;
    }

    pub fn delete(
        &mut self,
        keys: &[(Key, Option<Entry>)],
        events: &mut Vec<KeyEvent>,
    ) -> Vec<bool> {
        let mut records = Vec::new();
        let mut results = vec![false; keys.len()];
        let mut seen = HashSet::new();
        {
            let published = self.published.read().unwrap();
            for (i, (key, expected)) in keys.iter().enumerate() {
                if let Some((entry, _)) = published.index.keys.get(key) {
                    if expected.as_ref().is_none_or(|e| e == entry) && seen.insert(*key) {
                        records.push(Record::Del(*key, entry.seg, entry.offset));
                        results[i] = true;
                    }
                }
            }
        }
        let removed: Vec<_> = {
            let mut published = self.published.write().unwrap();
            records
                .iter()
                .flat_map(|record| published.index.apply(record.clone()))
                .collect()
        };
        if !removed.is_empty() {
            events.push(("deleted", removed));
        }
        // A DEL that cannot be written is only logged: after a restart the
        // key is back, with its own valid bytes.
        if let Err(err) = self.append(&records) {
            eprintln!("manifest_fs: delete record failed: {err}");
        }
        results
    }
}

#[cfg(not(test))]
fn fault(_: &str) {}

#[cfg(test)]
fn fault(point: &str) {
    if std::env::var("MANIFEST_FS_TEST_FAULT").as_deref() == Ok(point) {
        std::process::exit(91);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::LoadGate;
    use std::process::Command;

    #[test]
    fn a_lock_held_elsewhere_is_reported_as_a_live_owner() {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-busy", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("lock"))
            .unwrap();
        let mut spec = libc::flock {
            l_type: libc::F_WRLCK as _,
            l_whence: libc::SEEK_SET as _,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        // Another open file description holds it, as another server would.
        assert_eq!(
            unsafe { libc::fcntl(other.as_raw_fd(), libc::F_OFD_SETLK, &mut spec) },
            0
        );
        let err = Ownership::acquire(&dir).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        assert!(err.to_string().contains("owned by a live server"));
        drop(other);
        fs::remove_dir_all(dir).unwrap();
    }

    fn open_pool(dir: &Path) -> Owner {
        Owner::open(
            dir.to_owned(),
            Config {
                capacity: 48 * 1024,
                streams: 1,
                sync_log: true,
            },
        )
        .unwrap()
    }

    fn put(owner: &mut Owner, number: i32, pool: &rayon::ThreadPool, gate: &LoadGate) {
        let name = format!("model@00000000@0@{number:08x}");
        let mut data = Aligned::new(BLOCK).unwrap();
        data.as_mut()[..4080].fill(5);
        let result = owner.store(
            &[vec![WriteItem {
                name: &name,
                data: &data.as_slice()[..4080],
                layout: 7,
            }]],
            pool,
            gate,
            &mut Vec::new(),
        );
        assert!(result[0].0, "{}", result[0].1);
    }

    #[test]
    fn abrupt_writer() {
        let Some(dir) = std::env::var_os("MANIFEST_FS_TEST_DIR") else {
            return;
        };
        let point = std::env::var("MANIFEST_FS_TEST_POINT").unwrap();
        let mut owner = open_pool(Path::new(&dir));
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let gate = LoadGate::new(1, true);
        let count = if point == "drop.after_record" { 12 } else { 2 };
        for i in 0..count {
            put(&mut owner, i, &pool, &gate);
        }
        if point == "rotate.log_written" {
            owner.log.as_mut().unwrap().cap = owner.log.as_ref().unwrap().next;
        }
        std::env::set_var("MANIFEST_FS_TEST_FAULT", &point);
        if point == "rotate.background_written" {
            owner.start_rotation().unwrap();
            owner.rotate().unwrap();
        } else {
            put(&mut owner, count, &pool, &gate);
        }
        panic!("fault did not interrupt the writer");
    }

    #[test]
    fn group_commit_isolates_invalid_store_batches() {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-group", std::process::id()));
        let mut owner = open_pool(&dir);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let gate = LoadGate::new(2, true);
        let data = Aligned::new(BLOCK).unwrap();
        let write = |name, len| WriteItem {
            name,
            data: &data.as_slice()[..len],
            layout: 7,
        };
        let mut events = Vec::new();
        let results = owner.store(
            &[
                vec![write("model@00000000@0@01", 60)],
                vec![write("model@00000000@0@02", 0)],
                vec![write("model@00000000@0@03", 60)],
            ],
            &pool,
            &gate,
            &mut events,
        );
        assert_eq!(
            results
                .iter()
                .map(|(ok, _, written)| (*ok, written[0]))
                .collect::<Vec<_>>(),
            [(true, true), (false, false), (true, true)]
        );
        assert_eq!(owner.log.as_ref().unwrap().next, 1);
        assert_eq!(events[0].1.len(), 2);
        drop(owner);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_write_seals_segment_and_releases_never_published_one() {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-release", std::process::id()));
        let mut owner = open_pool(&dir);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let gate = LoadGate::new(1, true);
        put(&mut owner, 0, &pool, &gate);
        let name = "model@00000000@0@00000000";
        owner.delete(&[(key_hash(name), None)], &mut Vec::new());
        let seg = owner.open[0].unwrap();
        let path = dir.join(seg.name("seg"));
        owner.segments.get_mut(&seg).unwrap().fd = Some(Arc::new(File::open(&path).unwrap()));
        let data = Aligned::new(BLOCK).unwrap();
        let item = |name| WriteItem {
            name,
            data: &data.as_slice()[..60],
            layout: 7,
        };
        let results = owner.store(
            &[vec![item("model@00000000@0@01")]],
            &pool,
            &gate,
            &mut Vec::new(),
        );
        assert!(!results[0].0);
        // Once published, it stays until evicted; only its used part counts.
        assert_eq!(owner.open[0], None);
        assert_eq!(owner.segments[&seg].bytes, 2 * BLOCK as u64);
        assert_eq!(owner.reserved_bytes, 2 * BLOCK as u64);
        assert_eq!(owner.published.read().unwrap().sealed, 1);
        assert!(path.exists());

        let entry = owner
            .place(60, 7, &HashSet::new(), &mut Vec::new())
            .unwrap()
            .unwrap();
        let fresh = dir.join(entry.seg.name("seg"));
        owner.seal(entry.seg);
        owner.release_empty(HashSet::from([entry.seg]));
        assert!(!owner.segments.contains_key(&entry.seg));
        assert_eq!(owner.reserved_bytes, 2 * BLOCK as u64);
        assert!(!fresh.exists());

        owner.superseded = true;
        let results = owner.store(
            &[vec![item("model@00000000@0@02")]],
            &pool,
            &gate,
            &mut Vec::new(),
        );
        assert!(!results[0].0);
        assert_eq!(owner.segments.len(), 1);
        drop(owner);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn zombie_finds_its_successor_before_a_drop() {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-zombie", std::process::id()));
        let mut owner = open_pool(&dir);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let gate = LoadGate::new(1, true);
        for i in 0..12 {
            put(&mut owner, i, &pool, &gate);
        }
        let oldest = *owner.segments.keys().next().unwrap();
        // A later start of the pool (its lock did not hold) owns super now.
        let mut successor = read_supers(&owner.super_fd).unwrap().remove(0);
        successor.epoch += 1;
        successor.seq += 1;
        successor.log = Segment(successor.epoch, successor.nonce, 1).name("log");
        write_super(&owner.super_fd, &successor).unwrap();
        let data = Aligned::new(BLOCK).unwrap();
        let results = owner.store(
            &[vec![WriteItem {
                name: "model@00000000@0@63",
                data: &data.as_slice()[..60],
                layout: 7,
            }]],
            &pool,
            &gate,
            &mut Vec::new(),
        );
        assert!(!results[0].0);
        assert!(owner.superseded);
        assert!(dir.join(oldest.name("seg")).exists());
        drop(owner);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn background_rotation_includes_appends_since_snapshot() {
        let dir = std::env::temp_dir().join(format!("manifest-fs-{}-catch-up", std::process::id()));
        let mut owner = open_pool(&dir);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let gate = LoadGate::new(1, true);
        put(&mut owner, 0, &pool, &gate);
        owner.start_rotation().unwrap();
        put(&mut owner, 1, &pool, &gate);
        owner.rotate().unwrap();
        drop(owner);
        let owner = open_pool(&dir);
        assert_eq!(owner.published.read().unwrap().index.keys.len(), 2);
        drop(owner);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn recover_after_interrupted_publication() {
        for (point, expected) in [
            ("store.after_data", 0..2),
            ("store.after_put", 0..3),
            ("rotate.log_written", 0..2),
            ("rotate.background_written", 0..2),
            ("drop.after_record", 4..12),
        ] {
            let dir =
                std::env::temp_dir().join(format!("manifest-fs-{}-{point}", std::process::id()));
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "owner::tests::abrupt_writer", "--nocapture"])
                .env("MANIFEST_FS_TEST_DIR", &dir)
                .env("MANIFEST_FS_TEST_POINT", point)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(91), "{point}: {output:?}");

            let owner = open_pool(&dir);
            let state = owner.published.read().unwrap();
            let recovered = state.index.ordered();
            assert_eq!(recovered.len(), expected.len(), "{point}");
            for ((key, entry, name), i) in recovered.into_iter().zip(expected) {
                assert_eq!(name, format!("model@00000000@0@{i:08x}"), "{point}");
                let file = direct(&dir.join(entry.seg.name("seg")), false, false).unwrap();
                let mut data = Aligned::new(BLOCK).unwrap();
                assert_eq!(read_at(&file, data.as_mut(), entry.offset).unwrap(), BLOCK);
                assert_eq!(
                    entry.checksum(key, &data.as_slice()[..4080]),
                    (entry.crc, entry.digest)
                );
            }
            let names = dir
                .read_dir()
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect::<Vec<_>>();
            assert_eq!(
                names
                    .iter()
                    .filter(|e| e.to_string_lossy().starts_with("log."))
                    .count(),
                2
            );
            assert_eq!(
                names
                    .iter()
                    .filter(|e| e.to_string_lossy().starts_with("seg."))
                    .count(),
                state.segments
            );
            drop(state);
            drop(owner);
            fs::remove_dir_all(dir).unwrap();
        }
    }
}
