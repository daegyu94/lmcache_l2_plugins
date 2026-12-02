// SPDX-License-Identifier: Apache-2.0
mod format;
mod io;
mod owner;
mod peers;

use crate::format::{key_hash, Entry, Key, Segment};
use crate::io::{direct, read_at, Aligned, LoadGate, BLOCK};
use crate::owner::{Config, KeyEvent, Owner, Published, WriteItem};
use crate::peers::{valid_pool_id, Peers};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::Duration;

type ResultRow = (u64, bool, String, Option<Vec<bool>>);
type KeyRow = (String, u64, (u32, u64, u32, u64));

struct Payload {
    buffer: Aligned,
    len: usize,
    layout: u64,
}

impl Payload {
    fn new(len: usize, layout: u64) -> std::io::Result<Self> {
        let padded = len.div_ceil(BLOCK).max(1) * BLOCK;
        Ok(Self {
            buffer: Aligned::new(padded)?,
            len,
            layout,
        })
    }

    fn data(&self) -> &[u8] {
        &self.buffer.as_slice()[..self.len]
    }

    fn data_mut(&mut self) -> &mut [u8] {
        &mut self.buffer.as_mut()[..self.len]
    }
}

type Loaded = Vec<Option<(PyBuffer<u8>, Payload)>>;

struct Completion {
    row: ResultRow,
    loaded: Loaded,
}

impl Completion {
    fn new(id: u64, ok: bool, error: String, results: Option<Vec<bool>>) -> Self {
        Self {
            row: (id, ok, error, results),
            loaded: Vec::new(),
        }
    }

    fn finish(mut self, py: Python<'_>) -> ResultRow {
        if let Some(hits) = &mut self.row.3 {
            for (i, loaded) in self.loaded.into_iter().enumerate() {
                if let Some((target, payload)) = loaded {
                    if let Err(err) = target.copy_from_slice(py, payload.data()) {
                        self.row.2 = err.to_string();
                        hits[i] = false;
                    }
                }
            }
        }
        self.row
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

    fn drain(&self, py: Python<'_>) -> (Vec<ResultRow>, Vec<KeyEvent>) {
        let Queues { done, events } = {
            let mut queues = self.queues.lock().unwrap();
            let mut count = 0;
            unsafe { libc::eventfd_read(self.fileno(), &mut count) };
            std::mem::take(&mut *queues)
        };
        (
            done.into_iter().map(|item| item.finish(py)).collect(),
            events,
        )
    }
}

enum Mutation {
    Store(u64, Vec<String>, Vec<Payload>),
    Delete(u64, Vec<Key>),
    Repair(Vec<(Key, Entry)>, mpsc::Sender<()>),
    Stop,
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
}

impl Transfers {
    fn locate(&self, keys: &[Key]) -> Vec<Option<Entry>> {
        let published = self.published.read().unwrap();
        keys.iter()
            .map(|k| published.index.keys.get(k).map(|(e, _)| e.clone()))
            .collect()
    }

    fn read(
        &self,
        key: Key,
        own: Option<&Entry>,
        own_only: bool,
        len: usize,
        layout: u64,
    ) -> Result<Payload, &'static str> {
        if let Some(entry) = own {
            return self.read_one(|| self.own_file(entry.seg), key, entry, len, layout);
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
            match self.read_one(|| peer.file(entry.seg), key, &entry, len, layout) {
                Ok(payload) => return Ok(payload),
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
        if published.index.segments.contains_key(&segment) {
            return Ok(published.files.entry(segment).or_insert(file).clone());
        }
        Err(std::io::Error::other("segment dropped"))
    }

    fn read_one(
        &self,
        file: impl FnOnce() -> std::io::Result<Arc<File>>,
        key: Key,
        entry: &Entry,
        len: usize,
        layout: u64,
    ) -> Result<Payload, &'static str> {
        if len as u64 != entry.len {
            return Err("length");
        }
        if layout != entry.layout {
            return Err("fmt");
        }
        let _reader = self.gate.read();
        let mut payload = Payload::new(len, layout).map_err(|_| "allocation")?;
        let file = file().map_err(|_| "errno")?;
        let read = read_at(&file, payload.buffer.as_mut(), entry.offset).map_err(|err| {
            if err.raw_os_error() == Some(libc::EINVAL) {
                "einval"
            } else {
                "errno"
            }
        })?;
        if read as u64 != entry.allocated() {
            return Err("short");
        }
        if entry.checksum(key, payload.data()) != (entry.crc, entry.digest) {
            return Err("crc");
        }
        Ok(payload)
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
        let results: Vec<_> = keys
            .par_iter()
            .zip(&own)
            .zip(requests.into_par_iter())
            .map(|((&key, entry), (view, layout))| {
                self.read(key, entry.as_ref(), own_only, view.len_bytes(), layout)
                    .map(|data| (view, data))
            })
            .collect();
        let mut repair = Vec::new();
        let mut accessed = Vec::new();
        let mut hits = Vec::with_capacity(results.len());
        let mut loaded = Vec::with_capacity(results.len());
        {
            let mut misses = self.misses.lock().unwrap();
            for (i, result) in results.into_iter().enumerate() {
                hits.push(result.is_ok());
                match result {
                    Ok(data) => {
                        if own[i].is_some() {
                            accessed.push((names[i].clone(), 0));
                        }
                        loaded.push(Some(data));
                    }
                    Err(reason) => {
                        loaded.push(None);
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
        completion.loaded = loaded;
        self.output.push(Some(completion), events);
    }
}

#[pyclass(module = "lmcache_l2_plugins.manifest_fs._native")]
struct Connector {
    transfers: Arc<Transfers>,
    own_load: rayon::ThreadPool,
    peer_load: rayon::ThreadPool,
    writer: Option<thread::JoinHandle<()>>,
    next_id: u64,
    initial: Vec<(String, u64)>,
    capacity: u64,
    pool_id: String,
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

fn io_pool(name: &'static str, threads: usize) -> PyResult<rayon::ThreadPool> {
    rayon::ThreadPoolBuilder::new()
        .thread_name(move |i| format!("manifest-fs-{name}-{i}"))
        .num_threads(threads)
        .build()
        .map_err(|err| PyRuntimeError::new_err(err.to_string()))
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
            let write_io = io_pool("write", io_threads)?;
            let own_load = io_pool("read", io_threads.max(num_workers))?;
            let peer_load = io_pool("peer-read", io_threads)?;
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
            });
            let writer = match thread::Builder::new()
                .name("manifest-fs-owner".into())
                .spawn(move || write_loop(owner, recv, output, write_io, gate, num_workers))
            {
                Ok(writer) => writer,
                Err(err) => {
                    transfers.peers.stop();
                    return Err(err.into());
                }
            };
            Ok(Self {
                transfers,
                own_load,
                peer_load,
                writer: Some(writer),
                next_id: 0,
                initial,
                capacity,
                pool_id,
            })
        })
    }

    fn event_fd(&self) -> i32 {
        self.transfers.output.fileno()
    }

    fn initial_keys(&mut self) -> Vec<(String, u64)> {
        std::mem::take(&mut self.initial)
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
                state.index.keys.len(),
                state.used_bytes,
                state.segments,
                state.dropped,
                state.sealed,
            )
        };
        let status = PyDict::new(py);
        status.set_item("type", "manifest_fs")?;
        status.set_item("is_healthy", self.writer.is_some() && log_error.is_none())?;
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
        Ok(status)
    }

    fn submit_batch_set_with_fingerprints(
        &mut self,
        keys: Vec<String>,
        views: Bound<'_, PyList>,
        layouts: Vec<u64>,
    ) -> PyResult<u64> {
        self.check_batch(keys.len(), views.len(), layouts.len())?;
        let py = views.py();
        let mut data = Vec::with_capacity(keys.len());
        for (view, layout) in views.iter().zip(layouts) {
            let view = parse_view(&view, false)?;
            let mut buffer = Payload::new(view.len_bytes(), layout)?;
            view.copy_to_slice(py, buffer.data_mut())?;
            data.push(buffer);
        }
        let id = self.id()?;
        self.transfers
            .writes
            .send(Mutation::Store(id, keys, data))
            .map_err(|_| PyRuntimeError::new_err("manifest_fs write worker stopped"))?;
        Ok(id)
    }

    fn submit_batch_get_with_fingerprints(
        &mut self,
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
        let id = self.id()?;
        let own_only = own.iter().all(Option::is_some);
        let executor = if own_only {
            &self.own_load
        } else {
            &self.peer_load
        };
        let state = self.transfers.clone();
        *state.pending.0.lock().unwrap() += 1;
        executor.spawn(move || {
            let _pending = Pending(&state);
            state.load(id, names, keys, requests, own_only);
        });
        Ok(id)
    }

    fn submit_batch_exists(&mut self, keys: Vec<String>) -> PyResult<u64> {
        let id = self.id()?;
        let keys: Vec<_> = keys.iter().map(|name| key_hash(name)).collect();
        let own = self.transfers.locate(&keys);
        let hits: Vec<_> = keys
            .iter()
            .zip(&own)
            .map(|(key, own)| own.is_some() || self.transfers.peers.lookup(key))
            .collect();
        if hits.iter().any(|hit| !hit) {
            self.transfers.peers.nudge();
        }
        self.transfers.output.push(
            Some(Completion::new(id, true, String::new(), Some(hits))),
            Vec::new(),
        );
        Ok(id)
    }

    fn submit_batch_delete(&mut self, keys: Vec<String>) -> PyResult<u64> {
        let id = self.id()?;
        self.transfers
            .writes
            .send(Mutation::Delete(
                id,
                keys.iter().map(|name| key_hash(name)).collect(),
            ))
            .map_err(|_| PyRuntimeError::new_err("manifest_fs write worker stopped"))?;
        Ok(id)
    }

    fn drain_completions_with_key_events(&self, py: Python<'_>) -> (Vec<ResultRow>, Vec<KeyEvent>) {
        self.transfers.output.drain(py)
    }

    fn drain_completions(&self, py: Python<'_>) -> Vec<ResultRow> {
        self.transfers.output.drain(py).0
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        let Some(writer) = self.writer.take() else {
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
    fn id(&mut self) -> PyResult<u64> {
        if self.writer.is_none() {
            return Err(PyRuntimeError::new_err("manifest_fs connector closed"));
        }
        self.next_id += 1;
        Ok(self.next_id)
    }

    fn check_batch(&self, names: usize, views: usize, layouts: usize) -> PyResult<()> {
        if self.writer.is_none() {
            return Err(PyRuntimeError::new_err("manifest_fs connector closed"));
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
        // Be safe if a caller abandons the object without calling close.
        // The load jobs own Python buffer exports, and never access them from
        // the worker. Closing is the synchronous route for LMCache.
        if self.writer.is_some() {
            self.transfers.peers.stop();
            let _ = self.transfers.writes.send(Mutation::Stop);
        }
    }
}

struct Pending<'a>(&'a Transfers);

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        *self.0.pending.0.lock().unwrap() -= 1;
        self.0.pending.1.notify_all();
    }
}

fn write_loop(
    mut owner: Owner,
    recv: mpsc::Receiver<Mutation>,
    output: Arc<Output>,
    write_io: rayon::ThreadPool,
    gate: Arc<LoadGate>,
    num_workers: usize,
) {
    let mut next_task = None;
    while let Some(task) = next_task.take().or_else(|| recv.recv().ok()) {
        owner.maintain_log();
        let mut events = Vec::new();
        let done = match task {
            Mutation::Store(id, names, data) => {
                let mut jobs = vec![(id, names, data)];
                while jobs.len() < num_workers {
                    match recv.try_recv() {
                        Ok(Mutation::Store(id, names, data)) => jobs.push((id, names, data)),
                        Ok(task) => {
                            next_task = Some(task);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let batches: Vec<_> = jobs
                    .iter()
                    .map(|(_, names, data)| {
                        names
                            .iter()
                            .zip(data)
                            .map(|(name, data)| WriteItem {
                                name,
                                disk_bytes: &data.buffer,
                                len: data.len,
                                layout: data.layout,
                            })
                            .collect()
                    })
                    .collect();
                let results = owner.store(&batches, &write_io, &gate, &mut events);
                output.push(
                    jobs.into_iter()
                        .zip(results)
                        .map(|((id, _, _), (ok, error, written))| {
                            Completion::new(id, ok, error, Some(written))
                        }),
                    events,
                );
                continue;
            }
            Mutation::Delete(id, keys) => {
                let keys: Vec<_> = keys.into_iter().map(|key| (key, None)).collect();
                let hits = owner.delete(&keys, &mut events);
                Completion::new(id, true, String::new(), Some(hits))
            }
            Mutation::Repair(keys, done) => {
                let keys: Vec<_> = keys
                    .into_iter()
                    .map(|(key, entry)| (key, Some(entry)))
                    .collect();
                owner.delete(&keys, &mut events);
                if !events.is_empty() {
                    output.push(None, events);
                }
                let _ = done.send(());
                continue;
            }
            Mutation::Stop => break,
        };
        output.push(Some(done), events);
    }
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Connector>()
}
