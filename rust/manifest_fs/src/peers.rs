// SPDX-License-Identifier: Apache-2.0
use crate::format::{read_supers, replay, Entry, Index, Key, Segment, Super};
use crate::io::direct;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

const MAX_PEERS: usize = 32;
const BUSY_WAIT: Duration = Duration::from_secs(1);

pub struct Peer {
    dir: PathBuf,
    index: RwLock<Index>,
    files: Mutex<HashMap<Segment, Arc<File>>>,
    stopped: AtomicBool,
    reads: Mutex<ReadSlots>,
    slot_freed: Condvar,
    thread: Mutex<Option<Thread>>,
    failed: AtomicBool,
    refreshing: AtomicBool,
}

#[derive(Default)]
struct ReadSlots {
    active: usize,
    stalled: bool,
}

impl Peer {
    fn entry(&self, key: &Key) -> Option<Entry> {
        self.index
            .read()
            .unwrap()
            .keys
            .get(key)
            .map(|(e, _)| e.clone())
    }

    pub fn file(&self, segment: Segment) -> io::Result<Arc<File>> {
        if let Some(file) = self.files.lock().unwrap().get(&segment) {
            return Ok(file.clone());
        }
        let file = Arc::new(direct(&self.dir.join(segment.name("seg")), false, false)?);
        let index = self.index.read().unwrap();
        if index.segments.contains_key(&segment) {
            return Ok(self
                .files
                .lock()
                .unwrap()
                .entry(segment)
                .or_insert(file)
                .clone());
        }
        Err(io::Error::from_raw_os_error(libc::EBADF))
    }

    fn replace_index(&self, index: Index) {
        let mut old = self.index.write().unwrap();
        self.files
            .lock()
            .unwrap()
            .retain(|segment, _| index.segments.contains_key(segment));
        *old = index;
    }

    pub fn enter_read(&self, limit: usize) -> Option<PeerRead<'_>> {
        let (mut reads, timer) = self
            .slot_freed
            .wait_timeout_while(self.reads.lock().unwrap(), BUSY_WAIT, |reads| {
                reads.active >= limit && !reads.stalled && !self.stopped.load(Relaxed)
            })
            .unwrap();
        if timer.timed_out() {
            reads.stalled = true;
            self.slot_freed.notify_all();
        }
        if reads.active >= limit || self.stopped.load(Relaxed) {
            return None;
        }
        reads.active += 1;
        Some(PeerRead(self))
    }
}

pub struct PeerRead<'a>(&'a Peer);

impl Drop for PeerRead<'_> {
    fn drop(&mut self) {
        let mut reads = self.0.reads.lock().unwrap();
        reads.active -= 1;
        reads.stalled = false;
        self.0.slot_freed.notify_all();
    }
}

pub struct PeerStatus {
    pub peers: usize,
    pub entries: usize,
    pub failed: Vec<String>,
    pub not_indexed: usize,
    pub refreshing: usize,
}

pub struct Peers {
    peers: RwLock<BTreeMap<String, Arc<Peer>>>,
    not_indexed: Mutex<std::collections::BTreeSet<String>>,
    stopped: AtomicBool,
    discovery: Mutex<Option<Thread>>,
    last_nudge: Mutex<Instant>,
    min_nudge: Duration,
}

impl Peers {
    pub fn start(
        root: PathBuf,
        own: String,
        interval: Duration,
        min_nudge: Duration,
    ) -> io::Result<Arc<Self>> {
        let peers = Arc::new(Self {
            peers: RwLock::new(BTreeMap::new()),
            not_indexed: Mutex::new(Default::default()),
            stopped: AtomicBool::new(false),
            discovery: Mutex::new(None),
            last_nudge: Mutex::new(Instant::now()),
            min_nudge,
        });
        let state = peers.clone();
        let join = thread::Builder::new()
            .name("manifest-fs-discovery".into())
            .spawn(move || {
                let delay = interval.saturating_mul(10);
                while !state.stopped.load(Relaxed) {
                    state.discover(&root, &own, interval);
                    if !state.stopped.load(Relaxed) {
                        thread::park_timeout(delay);
                    }
                }
            })?;
        *peers.discovery.lock().unwrap() = Some(join.thread().clone());
        Ok(peers)
    }

    pub fn lookup(&self, key: &Key) -> bool {
        self.peers
            .read()
            .unwrap()
            .values()
            .any(|peer| peer.entry(key).is_some())
    }

    pub fn candidates(&self, key: &Key) -> Vec<(Arc<Peer>, Entry)> {
        self.peers
            .read()
            .unwrap()
            .values()
            .filter_map(|peer| Some((peer.clone(), peer.entry(key)?)))
            .collect()
    }

    pub fn status(&self) -> PeerStatus {
        let peers = self.peers.read().unwrap();
        PeerStatus {
            peers: peers.len(),
            entries: peers
                .values()
                .map(|p| p.index.read().unwrap().keys.len())
                .sum(),
            failed: peers
                .iter()
                .filter(|(_, p)| p.failed.load(Relaxed))
                .map(|(name, _)| name.clone())
                .collect(),
            not_indexed: self.not_indexed.lock().unwrap().len(),
            // A peer that stays here is blocked in a syscall on its files.
            refreshing: peers
                .values()
                .filter(|p| p.refreshing.load(Relaxed))
                .count(),
        }
    }

    pub fn nudge(&self) {
        if self.min_nudge.is_zero() {
            return;
        }
        let mut last = self.last_nudge.lock().unwrap();
        if last.elapsed() >= self.min_nudge {
            *last = Instant::now();
            for peer in self.peers.read().unwrap().values() {
                if let Some(worker) = peer.thread.lock().unwrap().as_ref() {
                    worker.unpark();
                }
            }
        }
    }

    pub fn stop(&self) {
        self.stopped.store(true, Relaxed);
        if let Some(thread) = self.discovery.lock().unwrap().take() {
            thread.unpark();
        }
        let mut peers = self.peers.write().unwrap();
        for peer in std::mem::take(&mut *peers).into_values() {
            stop_peer(&peer);
        }
    }

    fn discover(&self, root: &Path, own: &str, refresh: Duration) {
        let entries = match root.read_dir() {
            Ok(entries) => entries,
            Err(_) => return,
        };
        let mut names: Vec<_> = entries
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                (name != own && valid_pool_id(&name) && entry.file_type().ok()?.is_dir())
                    .then_some(name)
            })
            .collect();
        names.sort_unstable();
        let mut peers = self.peers.write().unwrap();
        if self.stopped.load(Relaxed) {
            return;
        }
        peers.retain(|name, peer| {
            if names.binary_search(name).is_ok() {
                true
            } else {
                stop_peer(peer);
                false
            }
        });
        let mut not_indexed = self.not_indexed.lock().unwrap();
        not_indexed.retain(|name| names.binary_search(name).is_ok());
        for name in names {
            if peers.contains_key(&name) {
                continue;
            }
            if peers.len() >= MAX_PEERS {
                // Removed peers free slots, so a skipped pool is indexed later.
                if not_indexed.insert(name.clone()) {
                    eprintln!("manifest_fs: more than {MAX_PEERS} peers; {name} is not indexed");
                }
                continue;
            }
            not_indexed.remove(&name);
            let peer = Arc::new(Peer {
                dir: root.join(&name),
                index: RwLock::new(Index::default()),
                files: Mutex::new(HashMap::new()),
                stopped: AtomicBool::new(false),
                reads: Mutex::new(ReadSlots::default()),
                slot_freed: Condvar::new(),
                thread: Mutex::new(None),
                failed: AtomicBool::new(false),
                refreshing: AtomicBool::new(false),
            });
            let state = peer.clone();
            if let Ok(worker) = thread::Builder::new()
                .name(format!("manifest-fs-peer-{name}"))
                .spawn(move || refresh_peer(state, refresh))
            {
                *peer.thread.lock().unwrap() = Some(worker.thread().clone());
                peers.insert(name, peer);
            }
        }
    }
}

pub fn valid_pool_id(name: &str) -> bool {
    name.as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && name.len() <= 63
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

fn stop_peer(peer: &Peer) {
    {
        let _reads = peer.reads.lock().unwrap();
        peer.stopped.store(true, Relaxed);
        peer.slot_freed.notify_all();
    }
    if let Some(thread) = peer.thread.lock().unwrap().take() {
        thread.unpark();
    }
}

struct Tail {
    super_fd: Option<File>,
    log: Option<(File, Super, u64)>,
    seen: Option<(u32, u64)>,
    failed: Option<(u32, u64)>,
}

fn refresh_peer(peer: Arc<Peer>, interval: Duration) {
    let mut tail = Tail {
        super_fd: None,
        log: None,
        seen: None,
        failed: None,
    };
    let mut last_error = String::new();
    while !peer.stopped.load(Relaxed) {
        peer.refreshing.store(true, Relaxed);
        let result = tail.refresh(&peer);
        peer.refreshing.store(false, Relaxed);
        match result {
            Ok(()) => {
                last_error.clear();
                peer.failed.store(tail.failed.is_some(), Relaxed);
            }
            Err(err) if err.kind() == ErrorKind::InvalidData => {
                // A log that does not parse: its keys miss until a newer super.
                if !peer.failed.load(Relaxed) {
                    eprintln!(
                        "manifest_fs: peer {} fails closed: {err}",
                        peer.dir.display()
                    );
                }
                tail.failed = tail.seen;
                tail.log = None;
                peer.failed.store(true, Relaxed);
                peer.replace_index(Index::default());
            }
            Err(err) => {
                if matches!(
                    err.raw_os_error(),
                    Some(libc::ESTALE | libc::ENOENT | libc::EBADF)
                ) {
                    // Drop the fds and reread on demand; keep the hints, as
                    // reads are validated. A recreated pool restarts at epoch 1.
                    tail.super_fd = None;
                    tail.log = None;
                    tail.seen = None;
                    tail.failed = None;
                    peer.failed.store(false, Relaxed);
                    peer.files.lock().unwrap().clear();
                }
                let error = err.to_string();
                if error != last_error {
                    // A gone pool would log every tick.
                    eprintln!(
                        "manifest_fs: refresh of {} failed: {err}",
                        peer.dir.display()
                    );
                    last_error = error;
                }
            }
        }
        if !peer.stopped.load(Relaxed) {
            thread::park_timeout(interval);
        }
    }
}

impl Tail {
    fn refresh(&mut self, peer: &Peer) -> io::Result<()> {
        if self.super_fd.is_none() {
            let path = peer.dir.join("super");
            let fd = match direct(&path, false, false) {
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    // Refresh negative directory entries before retrying.
                    let _ = peer.dir.read_dir()?.count();
                    direct(&path, false, false)?
                }
                result => result?,
            };
            self.super_fd = Some(fd);
        }
        let Some(sb) = read_supers(self.super_fd.as_ref().unwrap())?
            .into_iter()
            .next()
        else {
            return Ok(());
        };
        let version = (sb.epoch, sb.seq);
        if sb.log.is_empty()
            || self.seen.is_some_and(|seen| version < seen)
            || self.failed.is_some_and(|failed| version <= failed)
        {
            return Ok(());
        }
        self.seen = Some(version);
        if let Some((fd, old, next)) = &mut self.log {
            if old.log == sb.log {
                let mut records = Vec::new();
                *next = replay(fd, &sb, *next, false, |rec| records.push(rec))?;
                if !records.is_empty() {
                    let mut index = peer.index.write().unwrap();
                    for record in records {
                        if let crate::format::Record::Drop(segment) = &record {
                            peer.files.lock().unwrap().remove(segment);
                        }
                        index.apply(record);
                    }
                }
                return Ok(());
            }
        }
        let fd = match direct(&peer.dir.join(&sb.log), false, false) {
            // Rotated again meanwhile: the next refresh reads the new name.
            Err(_) => return Ok(()),
            Ok(fd) => fd,
        };
        let mut index = Index::default();
        let next = replay(&fd, &sb, 0, false, |rec| {
            index.apply(rec);
        })?;
        peer.replace_index(index);
        self.log = Some((fd, sb, next));
        self.failed = None;
        Ok(())
    }
}
