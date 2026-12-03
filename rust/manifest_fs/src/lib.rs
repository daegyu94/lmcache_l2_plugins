// SPDX-License-Identifier: Apache-2.0
mod format;
mod io;
mod owner;
mod peers;
mod pool;

use crate::format::{key_hash, Entry, Key, Segment};
use crate::io::{direct, read_object, Copies, LoadGate};
use crate::owner::{write_placed, Config, KeyEvent, Owner, Placed, Published, Write, WriteItem};
use crate::peers::{valid_pool_id, Peers};
use crate::pool::Pool;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::PathBuf;
use std::slice;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{mpsc, Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::Duration;

type ResultRow = (u64, bool, String, Option<Vec<bool>>);
type KeyRow = (String, u64, (u32, u64, u32, u64));

// Zero copy: the I/O threads read and write LMCache's L1 buffers in place,
// through the pointer and length of a PyBuffer taken at submit, with the GIL.
// This is sound because:
// - LMCache's L2 adapter contract keeps a task's memory objects reserved
//   (read-locked for a store, write-reserved for a load) until the task's
//   completion is popped, and no Python code touches those bytes meanwhile;
//   each object of a task has its own range (no aliasing within or across
//   in-flight tasks).
// - The task holds the PyBuffer until its Completion is drained, so the
//   exporter stays alive (and cannot resize) for the whole I/O; the
//   completion is created only after the last I/O on the buffer returned.
//   PyBuffer is Send and Sync (PyO3 0.24); it is released only with the
//   GIL held: on the draining thread, by close(), or as a queued job is
//   discarded. I/O threads never release one.
// - close() (and Drop, which runs close) returns only after every load job
//   and the writer have ended, so no thread touches L1 after LMCache may
//   free it.
// - Alignment is checked per object pointer, not inferred from the L1 base:
//   see io::read_object and io::write_object.

/// The bytes behind a store's PyBuffer.
fn l1_bytes(view: &PyBuffer<u8>) -> &[u8] {
    if view.len_bytes() == 0 {
        return &[];
    }
    // SAFETY: see the zero-copy comment; a C-contiguous export of len_bytes.
    // A store's objects were filled by LMCache before submit, so the bytes
    // are initialized and only read here.
    unsafe { slice::from_raw_parts(view.buf_ptr().cast::<u8>(), view.len_bytes()) }
}

struct Completion {
    row: ResultRow,
    /// The L1 exports of the task, released when the completion is drained.
    views: Vec<PyBuffer<u8>>,
}

impl Completion {
    fn new(id: u64, ok: bool, error: String, results: Option<Vec<bool>>) -> Self {
        Self {
            row: (id, ok, error, results),
            views: Vec::new(),
        }
    }
}

#[derive(Default)]
struct Queues {
    done: Vec<Completion>,
    events: Vec<KeyEvent>,
}

struct Output {
    fd: Mutex<Option<OwnedFd>>,
    queues: Mutex<Queues>,
}

impl Output {
    fn new() -> std::io::Result<Self> {
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self {
            fd: Mutex::new(Some(unsafe { OwnedFd::from_raw_fd(fd) })),
            queues: Mutex::new(Queues::default()),
        })
    }

    fn fileno(&self) -> i32 {
        self.fd
            .lock()
            .unwrap()
            .as_ref()
            .map_or(-1, AsRawFd::as_raw_fd)
    }

    fn close(&self) {
        *self.queues.lock().unwrap() = Queues::default();
        self.fd.lock().unwrap().take();
    }

    fn push(&self, done: impl IntoIterator<Item = Completion>, events: Vec<KeyEvent>) {
        let mut queues = self.queues.lock().unwrap();
        queues.done.extend(done);
        queues.events.extend(events);
        let fd = self.fileno();
        // A saturated fd is already readable; it still wakes the demux.
        loop {
            if unsafe { libc::eventfd_write(fd, 1) } == 0
                || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
            {
                break;
            }
        }
    }

    /// Drains with the GIL held: releasing the views needs it.
    fn drain(&self, _py: Python<'_>) -> (Vec<ResultRow>, Vec<KeyEvent>) {
        let Queues { done, events } = {
            let mut queues = self.queues.lock().unwrap();
            let mut count = 0;
            unsafe { libc::eventfd_read(self.fileno(), &mut count) };
            std::mem::take(&mut *queues)
        };
        (done.into_iter().map(|item| item.row).collect(), events)
    }
}

enum Mutation {
    Store(u64, Vec<String>, Vec<(PyBuffer<u8>, u64)>),
    /// A placed store whose writes ended (sent by its store task).
    Written(Box<Written>),
    /// A publish's log append ended (sent by the log thread).
    Committed,
    Delete(u64, Vec<Key>),
    Repair(Vec<(Key, Entry)>, mpsc::Sender<()>),
    Stop,
}

struct Written {
    id: u64,
    names: Vec<String>,
    views: Vec<(PyBuffer<u8>, u64)>,
    placed: Placed,
    writes: Vec<Write>,
}

struct Transfers {
    published: Arc<RwLock<Published>>,
    peers: Arc<Peers>,
    owner_dir: PathBuf,
    gate: Arc<LoadGate>,
    output: Arc<Output>,
    writes: mpsc::Sender<Mutation>,
    pending: (Mutex<usize>, Condvar),
    misses: Mutex<BTreeMap<&'static str, usize>>,
    peer_read_limit: usize,
    copies: Arc<Copies>,
    own_io: Pool,
    peer_io: Pool,
}

impl Transfers {
    fn locate(&self, keys: &[Key]) -> Vec<Option<Entry>> {
        let published = self.published.read().unwrap();
        keys.iter().map(|k| published.index.get(k)).collect()
    }

    fn read(
        &self,
        key: Key,
        own: Option<&Entry>,
        own_only: bool,
        view: &PyBuffer<u8>,
        layout: u64,
    ) -> Result<(), &'static str> {
        if let Some(entry) = own {
            return self.read_one(|| self.own_file(entry.seg), key, entry, view, layout);
        }
        if own_only {
            // Gone since submit: own-load threads never wait on another pool.
            return Err("absent");
        }
        let mut miss = "absent";
        for (peer, entry) in self.peers.candidates(&key) {
            let Some(_slot) = peer.enter_read(self.peer_read_limit) else {
                miss = "busy";
                continue;
            };
            match self.read_one(|| peer.file(entry.seg), key, &entry, view, layout) {
                Ok(()) => return Ok(()),
                Err(reason) => miss = reason,
            }
        }
        Err(miss)
    }

    fn own_file(&self, segment: Segment) -> std::io::Result<Arc<File>> {
        if let Some(file) = self.published.read().unwrap().files.get(&segment) {
            return Ok(file.clone());
        }
        let file = Arc::new(direct(
            &self.owner_dir.join(segment.name("seg")),
            false,
            false,
        )?);
        let mut published = self.published.write().unwrap();
        if published.index.has_segment(&segment) {
            return Ok(published.files.entry(segment).or_insert(file).clone());
        }
        Err(std::io::Error::other("segment dropped"))
    }

    fn read_one(
        &self,
        file: impl FnOnce() -> std::io::Result<Arc<File>>,
        key: Key,
        entry: &Entry,
        view: &PyBuffer<u8>,
        layout: u64,
    ) -> Result<(), &'static str> {
        if view.len_bytes() as u64 != entry.len {
            return Err("length");
        }
        if layout != entry.layout {
            return Err("fmt");
        }
        let _reader = self.gate.read();
        let file = file().map_err(|_| "errno")?;
        // The target need not be initialized (an L1 slot, numpy.empty), so no
        // reference is formed over it until the read has written every byte.
        // A miss may leave garbage in it; LMCache does not use a missed object.
        let dst = view.buf_ptr().cast::<u8>();
        let len = view.len_bytes();
        // SAFETY: see the zero-copy comment; this job is the only user of the
        // writable, C-contiguous export of len bytes, and len == entry.len > 0
        // (the format rejects empty objects), so dst is a real buffer.
        let read = unsafe { read_object(&file, dst, len, entry.offset, &self.copies) };
        let read = read.map_err(|err| {
            if err.raw_os_error() == Some(libc::EINVAL) {
                "einval"
            } else {
                "errno"
            }
        })?;
        if read as u64 != entry.allocated() {
            return Err("short");
        }
        // SAFETY: the full-length read wrote all len bytes of the target.
        let data = unsafe { slice::from_raw_parts(dst, len) };
        if entry.checksum(key, data) != (entry.crc, entry.digest) {
            return Err("crc");
        }
        Ok(())
    }

    fn load(
        &self,
        id: u64,
        names: Vec<String>,
        keys: Vec<Key>,
        requests: Vec<(PyBuffer<u8>, u64)>,
        own_only: bool,
    ) {
        let own = self.locate(&keys);
        // Each key on its own I/O thread, as Python's run_all; tasks with
        // peer keys use their own threads, as their task threads do.
        let io = if own_only {
            &self.own_io
        } else {
            &self.peer_io
        };
        let results = io.run_all((0..keys.len()).collect(), |i| {
            let (view, layout) = &requests[i];
            self.read(keys[i], own[i].as_ref(), own_only, view, *layout)
        });
        let mut repair = Vec::new();
        let mut accessed = Vec::new();
        let mut hits = Vec::with_capacity(results.len());
        {
            let mut misses = self.misses.lock().unwrap();
            for (i, result) in results.into_iter().enumerate() {
                hits.push(result.is_ok());
                match result {
                    Ok(()) => {
                        if own[i].is_some() {
                            accessed.push((names[i].clone(), 0));
                        }
                    }
                    Err(reason) => {
                        *misses.entry(reason).or_default() += 1;
                        if matches!(reason, "short" | "crc") {
                            if let Some(entry) = &own[i] {
                                repair.push((keys[i], entry.clone()));
                            }
                        }
                    }
                }
            }
        }
        if !repair.is_empty() {
            let (ready, wait) = mpsc::channel();
            if self.writes.send(Mutation::Repair(repair, ready)).is_ok() {
                let _ = wait.recv();
            }
        }
        let events = if accessed.is_empty() {
            Vec::new()
        } else {
            vec![("accessed", accessed)]
        };
        let mut completion = Completion::new(id, true, String::new(), Some(hits));
        completion.views = requests.into_iter().map(|(view, _)| view).collect();
        self.output.push(Some(completion), events);
    }
}

#[pyclass(module = "lmcache_l2_plugins.manifest_fs._native")]
struct Connector {
    transfers: Arc<Transfers>,
    /// Load task threads, as the Python adapter's: own-only tasks on
    /// num_workers threads, tasks with peer keys on io_threads more, so a
    /// hung peer cannot take the threads own loads need. Tasks queue FIFO.
    own_tasks: Pool,
    peer_tasks: Pool,
    /// Every method takes &self: one in another thread may hold PyO3's
    /// shared borrow with the GIL released (batch_exists, close), and a
    /// &mut self method would then fail with "Already borrowed".
    open: Mutex<Open>,
    initial: Mutex<Vec<(String, u64)>>,
    capacity: u64,
    pool_id: String,
}

struct Open {
    /// Taken by close.
    writer: Option<thread::JoinHandle<()>>,
    next_id: u64,
}

fn parse_view(view: &Bound<'_, PyAny>, writable: bool) -> PyResult<PyBuffer<u8>> {
    let view = PyBuffer::<u8>::get(&view.call_method1("cast", ("B",))?)?;
    if !view.is_c_contiguous() || (writable && view.readonly()) {
        return Err(PyValueError::new_err(
            "expected a contiguous, writable load buffer",
        ));
    }
    Ok(view)
}

#[pymethods]
impl Connector {
    #[new]
    #[pyo3(signature = (root, pool_id, capacity, refresh_ms, open_segments, num_workers, io_threads, miss_refresh_ms, sync_log, load_priority))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        root: PathBuf,
        pool_id: String,
        capacity: u64,
        refresh_ms: u64,
        open_segments: usize,
        num_workers: usize,
        io_threads: usize,
        miss_refresh_ms: u64,
        sync_log: bool,
        load_priority: bool,
    ) -> PyResult<Self> {
        if root.as_os_str().is_empty()
            || !valid_pool_id(&pool_id)
            || refresh_ms == 0
            || io_threads == 0
            || num_workers == 0
        {
            return Err(PyValueError::new_err("invalid manifest_fs configuration"));
        }
        py.allow_threads(move || {
            let root = std::env::current_dir()?.join(root);
            let owner_dir = root.join("pools").join(&pool_id);
            let owner = Owner::open(
                owner_dir.clone(),
                Config {
                    capacity,
                    streams: open_segments,
                    sync_log,
                },
            )?;
            let published = owner.published();
            let copies = owner.copies();
            let initial = published
                .read()
                .unwrap()
                .index
                .ordered()
                .into_iter()
                .map(|(_, entry, name)| (name.to_owned(), entry.allocated()))
                .collect();
            let output = Arc::new(Output::new()?);
            let (writes, recv) = mpsc::channel();
            let written = writes.clone();
            let write_io = Pool::new("write", io_threads)?;
            let own_tasks = Pool::new("load", num_workers)?;
            let store_tasks = Pool::new("store", num_workers)?;
            let peer_tasks = Pool::new("peer-load", io_threads)?;
            let own_io = Pool::new("read", io_threads)?;
            let peer_io = Pool::new("peer-read", io_threads)?;
            let peers = Peers::start(
                root.join("pools"),
                pool_id.clone(),
                Duration::from_millis(refresh_ms),
                Duration::from_millis(miss_refresh_ms),
            )?;
            let gate = Arc::new(LoadGate::new(io_threads, load_priority));
            let transfers = Arc::new(Transfers {
                published,
                peers,
                owner_dir,
                gate: gate.clone(),
                output: output.clone(),
                writes,
                pending: (Mutex::new(0), Condvar::new()),
                misses: Mutex::new(BTreeMap::new()),
                peer_read_limit: io_threads.saturating_sub(1).max(1),
                copies,
                own_io,
                peer_io,
            });
            let writer = match thread::Builder::new()
                .name("manifest-fs-owner".into())
                .spawn(move || {
                    let stores = Stores {
                        tasks: store_tasks,
                        io: Arc::new(write_io),
                        gate,
                        written,
                        limit: num_workers,
                    };
                    write_loop(owner, recv, output, stores)
                }) {
                Ok(writer) => writer,
                Err(err) => {
                    transfers.peers.stop();
                    return Err(err.into());
                }
            };
            Ok(Self {
                transfers,
                own_tasks,
                peer_tasks,
                open: Mutex::new(Open {
                    writer: Some(writer),
                    next_id: 0,
                }),
                initial: Mutex::new(initial),
                capacity,
                pool_id,
            })
        })
    }

    fn event_fd(&self) -> i32 {
        self.transfers.output.fileno()
    }

    fn initial_keys(&self) -> Vec<(String, u64)> {
        std::mem::take(&mut *self.initial.lock().unwrap())
    }

    fn list_keys(&self) -> Vec<KeyRow> {
        self.transfers
            .published
            .read()
            .unwrap()
            .index
            .ordered()
            .into_iter()
            .map(|(_, entry, name)| {
                let seg = entry.seg;
                (
                    name.to_owned(),
                    entry.allocated(),
                    (seg.0, seg.1, seg.2, entry.offset),
                )
            })
            .collect()
    }

    fn report_status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        // Copy out first: Python allocation can switch threads under the lock.
        let (log_error, epoch, objects, used_bytes, segments, dropped, sealed) = {
            let state = self.transfers.published.read().unwrap();
            (
                state.log_error.clone(),
                state.epoch,
                state.index.len(),
                state.used_bytes,
                state.segments,
                state.dropped,
                state.sealed,
            )
        };
        let status = PyDict::new(py);
        status.set_item("type", "manifest_fs")?;
        let open = self.open.lock().unwrap().writer.is_some();
        status.set_item("is_healthy", open && log_error.is_none())?;
        status.set_item("log_error", log_error)?;
        status.set_item("pool_id", &self.pool_id)?;
        status.set_item("epoch", epoch)?;
        status.set_item("capacity_bytes", self.capacity)?;
        status.set_item("objects", objects)?;
        status.set_item("used_bytes", used_bytes)?;
        status.set_item("segments", segments)?;
        status.set_item("dropped_segments", dropped)?;
        let peers = self.transfers.peers.status();
        status.set_item("sealed", sealed)?;
        status.set_item("peers", peers.peers)?;
        status.set_item("peer_entries", peers.entries)?;
        status.set_item("peers_failed", peers.failed)?;
        status.set_item("peers_not_indexed", peers.not_indexed)?;
        status.set_item("peers_refreshing", peers.refreshing)?;
        status.set_item("misses", self.transfers.misses.lock().unwrap().clone())?;
        let copies = &self.transfers.copies;
        status.set_item("unaligned_objects", copies.unaligned.load(Relaxed))?;
        status.set_item("bounce_bytes", copies.bounce_bytes.load(Relaxed))?;
        Ok(status)
    }

    fn submit_batch_set_with_fingerprints(
        &self,
        keys: Vec<String>,
        views: Bound<'_, PyList>,
        layouts: Vec<u64>,
    ) -> PyResult<u64> {
        self.check_batch(keys.len(), views.len(), layouts.len())?;
        let data: Vec<_> = views
            .iter()
            .zip(layouts)
            .map(|(view, fp)| Ok((parse_view(&view, false)?, fp)))
            .collect::<PyResult<_>>()?;
        self.submit(|id| {
            self.transfers
                .writes
                .send(Mutation::Store(id, keys, data))
                .map_err(|_| PyRuntimeError::new_err("manifest_fs write worker stopped"))
        })
    }

    fn submit_batch_get_with_fingerprints(
        &self,
        names: Vec<String>,
        views: Bound<'_, PyList>,
        layouts: Vec<u64>,
    ) -> PyResult<u64> {
        self.check_batch(names.len(), views.len(), layouts.len())?;
        let requests: Vec<_> = views
            .iter()
            .zip(layouts)
            .map(|(view, fp)| Ok((parse_view(&view, true)?, fp)))
            .collect::<PyResult<_>>()?;
        let keys: Vec<_> = names.iter().map(|name| key_hash(name)).collect();
        let own = self.transfers.locate(&keys);
        let own_only = own.iter().all(Option::is_some);
        let executor = if own_only {
            &self.own_tasks
        } else {
            &self.peer_tasks
        };
        self.submit(|id| {
            let state = self.transfers.clone();
            *state.pending.0.lock().unwrap() += 1;
            executor.spawn(move || {
                let _pending = Pending(&state);
                state.load(id, names, keys, requests, own_only);
            });
            Ok(())
        })
    }

    fn submit_batch_exists(&self, py: Python<'_>, keys: Vec<String>) -> PyResult<u64> {
        let hits = self.batch_exists(py, keys)?;
        self.submit(|id| {
            let done = Completion::new(id, true, String::new(), Some(hits));
            self.transfers.output.push(Some(done), Vec::new());
            Ok(())
        })
    }

    /// Whether each key is in this pool or a peer's index, answered now:
    /// lookups touch memory only, so they need no task and no completion.
    fn batch_exists(&self, py: Python<'_>, keys: Vec<String>) -> PyResult<Vec<bool>> {
        if self.open.lock().unwrap().writer.is_none() {
            return Err(closed());
        }
        // The answer needs only memory, which the Arc keeps alive even if
        // close runs meanwhile.
        let transfers = &self.transfers;
        Ok(py.allow_threads(|| {
            let keys: Vec<_> = keys.iter().map(|name| key_hash(name)).collect();
            let mut hits: Vec<_> = {
                let published = transfers.published.read().unwrap();
                keys.iter().map(|k| published.index.contains(k)).collect()
            };
            for (hit, key) in hits.iter_mut().zip(&keys) {
                *hit = *hit || transfers.peers.lookup(key);
            }
            if hits.iter().any(|hit| !hit) {
                transfers.peers.nudge();
            }
            hits
        }))
    }

    fn submit_batch_delete(&self, keys: Vec<String>) -> PyResult<u64> {
        let keys = keys.iter().map(|name| key_hash(name)).collect();
        self.submit(|id| {
            self.transfers
                .writes
                .send(Mutation::Delete(id, keys))
                .map_err(|_| PyRuntimeError::new_err("manifest_fs write worker stopped"))
        })
    }

    fn drain_completions_with_key_events(&self, py: Python<'_>) -> (Vec<ResultRow>, Vec<KeyEvent>) {
        self.transfers.output.drain(py)
    }

    fn drain_completions(&self, py: Python<'_>) -> Vec<ResultRow> {
        self.transfers.output.drain(py).0
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        // Under the open lock: every submit that passed its check has queued
        // its work (and counted its load as pending) before this.
        let Some(writer) = self.open.lock().unwrap().writer.take() else {
            return Ok(());
        };
        let state = self.transfers.clone();
        let result = py.allow_threads(move || {
            state.peers.stop();
            drop(
                state
                    .pending
                    .1
                    .wait_while(state.pending.0.lock().unwrap(), |n| *n != 0)
                    .unwrap(),
            );
            let _ = state.writes.send(Mutation::Stop);
            writer.join()
        });
        // Drop the remaining buffer exports without writing to cancelled destinations.
        self.transfers.output.close();
        self.transfers.published.write().unwrap().files.clear();
        result.map_err(|_| PyRuntimeError::new_err("manifest_fs write worker panicked"))
    }
}

impl Connector {
    /// Run `queue` with a new task id while the connector is open, and
    /// return the id. It runs under the open lock (taken only with the GIL
    /// held, and `queue` neither releases the GIL nor calls Python), so
    /// close, which takes the writer under it, comes after what it queued.
    fn submit(&self, queue: impl FnOnce(u64) -> PyResult<()>) -> PyResult<u64> {
        let mut open = self.open.lock().unwrap();
        if open.writer.is_none() {
            return Err(closed());
        }
        open.next_id += 1;
        queue(open.next_id)?;
        Ok(open.next_id)
    }

    fn check_batch(&self, names: usize, views: usize, layouts: usize) -> PyResult<()> {
        if self.open.lock().unwrap().writer.is_none() {
            return Err(closed());
        }
        if names != views || names != layouts {
            return Err(PyValueError::new_err(
                "keys, views and layouts must have equal length",
            ));
        }
        Ok(())
    }
}

impl Drop for Connector {
    fn drop(&mut self) {
        // A caller that abandons the object without close: the jobs still
        // read and write L1 in place, so wait for them as close does.
        if self.open.get_mut().unwrap().writer.is_some() {
            Python::with_gil(|py| {
                let _ = self.close(py);
            });
        }
    }
}

fn closed() -> PyErr {
    PyRuntimeError::new_err("manifest_fs connector closed")
}

struct Pending<'a>(&'a Transfers);

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        *self.0.pending.0.lock().unwrap() -= 1;
        self.0.pending.1.notify_all();
    }
}

/// The store pipeline, as the Python adapter's: up to `limit` store tasks
/// (num_workers) are placed and writing at once, each on a store task
/// thread fanning its objects out to the write pool; the owner thread
/// places them, and publishes the ones whose writes ended with one log
/// append. Merging store tasks into one placement, write and publish (as
/// before) left the device idle while each merged group waited for its
/// slowest write and its append.
struct Stores {
    tasks: Pool,
    io: Arc<Pool>,
    gate: Arc<LoadGate>,
    written: mpsc::Sender<Mutation>,
    limit: usize,
}

/// Messages taken per pass of the write loop at most.
const DRAIN: usize = 64;

fn write_loop(
    mut owner: Owner,
    recv: mpsc::Receiver<Mutation>,
    output: Arc<Output>,
    stores: Stores,
) {
    // Received, not yet started, in order. A store starts while fewer than
    // `limit` are writing; a delete, repair or stop waits until none is
    // writing or waiting to publish (it waits for a running publish
    // itself), so it applies after every store submitted before it.
    let mut queue = std::collections::VecDeque::new();
    let mut in_flight = 0;
    // Written stores waiting for the running publish to end: the next one
    // takes them all, as Python's group commit.
    let mut written: Vec<Written> = Vec::new();
    // Publishes started, by ticket: their stores' ids and buffers.
    let mut publishing = HashMap::new();
    let mut ticket = 0u64;
    loop {
        // Take what has arrived, up to a bound: a steady stream of
        // submissions must not hold back the publish of written stores.
        for _ in 0..DRAIN {
            match recv.try_recv() {
                Ok(Mutation::Written(store)) => {
                    in_flight -= 1;
                    written.push(*store);
                }
                Ok(Mutation::Committed) => {}
                Ok(other) => queue.push_back(other),
                Err(_) => break,
            }
        }
        owner.poll();
        complete(&mut owner, &output, &mut publishing);
        if !written.is_empty() && !owner.committing() {
            owner.maintain_log();
            ticket += 1;
            let nudge = stores.written.clone();
            publish(
                &mut owner,
                ticket,
                std::mem::take(&mut written),
                &mut publishing,
                move || {
                    let _ = nudge.send(Mutation::Committed);
                },
            );
            complete(&mut owner, &output, &mut publishing);
            continue;
        }
        let ready = match queue.front() {
            Some(Mutation::Store(..)) => in_flight < stores.limit,
            Some(_) => in_flight == 0 && written.is_empty(),
            None => false,
        };
        if !ready {
            match recv.recv() {
                Ok(Mutation::Written(store)) => {
                    in_flight -= 1;
                    written.push(*store);
                }
                Ok(Mutation::Committed) => {}
                Ok(other) => queue.push_back(other),
                // Unreachable while `stores.written` lives; stop as for Stop.
                Err(_) => break,
            }
            continue;
        }
        owner.maintain_log();
        let mut events = Vec::new();
        let done = match queue.pop_front().unwrap() {
            Mutation::Store(id, names, views) => {
                let batch: Vec<_> = names
                    .iter()
                    .zip(&views)
                    .map(|(name, (view, layout))| WriteItem {
                        name,
                        data: l1_bytes(view),
                        layout: *layout,
                    })
                    .collect();
                let placed = owner.place(&batch, &mut events);
                // An eviction waits for the running publish: its stores'
                // events go out before the eviction's.
                complete(&mut owner, &output, &mut publishing);
                if !events.is_empty() {
                    output.push(None, std::mem::take(&mut events));
                }
                in_flight += 1;
                let (io, gate, copies) = (stores.io.clone(), stores.gate.clone(), owner.copies());
                let written = stores.written.clone();
                stores.tasks.spawn(move || {
                    let jobs = placed.items.iter().collect();
                    let writes = write_placed(&io, &gate, &copies, jobs, |i| l1_bytes(&views[i].0));
                    let _ = written.send(Mutation::Written(Box::new(Written {
                        id,
                        names,
                        views,
                        placed,
                        writes,
                    })));
                });
                continue;
            }
            // Delete and repair wait for the running publish (Owner::settle):
            // its stores complete first.
            Mutation::Delete(id, keys) => {
                let keys: Vec<_> = keys.into_iter().map(|key| (key, None)).collect();
                let hits = owner.delete(&keys, &mut events);
                complete(&mut owner, &output, &mut publishing);
                Completion::new(id, true, String::new(), Some(hits))
            }
            Mutation::Repair(keys, done) => {
                let keys: Vec<_> = keys
                    .into_iter()
                    .map(|(key, entry)| (key, Some(entry)))
                    .collect();
                owner.delete(&keys, &mut events);
                complete(&mut owner, &output, &mut publishing);
                if !events.is_empty() {
                    output.push(None, events);
                }
                let _ = done.send(());
                continue;
            }
            Mutation::Stop => {
                owner.settle();
                complete(&mut owner, &output, &mut publishing);
                break;
            }
            Mutation::Written(_) | Mutation::Committed => {
                unreachable!("written stores are published, not queued")
            }
        };
        output.push(Some(done), events);
    }
}

type Publishing = HashMap<u64, Vec<(u64, Vec<(PyBuffer<u8>, u64)>)>>;

/// Start publishing written stores with one log append (Owner::publish_start).
fn publish(
    owner: &mut Owner,
    ticket: u64,
    done: Vec<Written>,
    publishing: &mut Publishing,
    nudge: impl FnOnce() + Send + 'static,
) {
    let mut tasks = Vec::with_capacity(done.len());
    let mut batches = Vec::with_capacity(done.len());
    for Written {
        id,
        names,
        views,
        placed,
        writes,
    } in done
    {
        tasks.push((id, names, views));
        batches.push((placed, writes));
    }
    owner.publish_start(
        ticket,
        batches
            .into_iter()
            .zip(&tasks)
            .map(|((placed, writes), (_, names, _))| {
                (placed, writes, names.iter().map(String::as_str).collect())
            })
            .collect(),
        nudge,
    );
    publishing.insert(
        ticket,
        tasks.into_iter().map(|(id, _, views)| (id, views)).collect(),
    );
}

/// Complete the stores of every publish that ended.
fn complete(owner: &mut Owner, output: &Output, publishing: &mut Publishing) {
    for (ticket, results, events) in owner.take_finished() {
        let tasks = publishing.remove(&ticket).unwrap();
        output.push(
            tasks
                .into_iter()
                .zip(results)
                .map(|((id, views), (ok, error, written))| {
                    let mut done = Completion::new(id, ok, error, Some(written));
                    done.views = views.into_iter().map(|(view, _)| view).collect();
                    done
                }),
            events,
        );
    }
}

/// The CRC32 and XXH3-128 of a payload placed at `offset` in `seg`, as the
/// connector computes them (the tests compare them with Python's).
#[pyfunction]
fn payload_checks<'py>(
    py: Python<'py>,
    data: Bound<'py, PyAny>,
    seg: (u32, u64, u32),
    offset: u64,
    key: &[u8],
    layout: u64,
) -> PyResult<(u32, Bound<'py, PyBytes>)> {
    let view = parse_view(&data, false)?;
    let key: Key = key
        .try_into()
        .map_err(|_| PyValueError::new_err("a key hash has 16 bytes"))?;
    let data = l1_bytes(&view);
    let entry = Entry {
        seg: Segment(seg.0, seg.1, seg.2),
        offset,
        len: data.len() as u64,
        layout,
        crc: 0,
        digest: [0; 16],
    };
    let (crc, digest) = entry.checksum(key, data);
    Ok((crc, PyBytes::new(py, &digest)))
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Connector>()?;
    module.add_function(wrap_pyfunction!(payload_checks, module)?)
}
