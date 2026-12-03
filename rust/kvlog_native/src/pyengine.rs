// SPDX-License-Identifier: Apache-2.0
//! `NativeEngine`: the PyO3 surface of the engine for the Python L2 shell.
//!
//! Keys are storage keys (`encode_storage_key(key).encode()`) as `bytes`.
//! Payloads are objects with the buffer protocol (e.g.
//! `obj.byte_array.cast("B")`), C-contiguous, writable for loads. The
//! engine reads or fills them in place; each buffer is held until its
//! task's result is popped. Stores and loads also take `names`, the
//! caller's own key objects: their events carry those instead of storage
//! keys, so the shell never decodes them. Engine work runs without the GIL;
//! panics surface as `PanicException`.
//!
//! Direct callers (not through the adapter) must call `pop_events`
//! regularly: a task's names are held until a `pop_events` after its
//! result, even when the task raises no event. Calls to `pop_events` are
//! meant to be serialized (the adapter's poll lock does it); concurrent
//! callers may get an event's keys as storage-key `bytes` with
//! `named=False` instead of the caller's objects.

use std::collections::HashMap;
use std::sync::Mutex;

use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::device::lock;
use crate::engine::{Buf, Config, Engine, EventKind, Key, Placement};

/// Per store or load task, filed before the engine sees the task, so no
/// result or event can come first.
#[derive(Default)]
struct Held {
    /// Payload buffers, until the task's result is popped.
    buffers: HashMap<u64, Vec<PyBuffer<u8>>>,
    /// The caller's key objects, until the task's event is popped. A task
    /// raises at most one event, queued no later than its result, so a
    /// task without one is forgotten by the first `pop_events` that
    /// starts after its result was popped (`retired`).
    names: HashMap<u64, Vec<PyObject>>,
    retired: Vec<u64>,
}

#[pyclass]
pub struct NativeEngine {
    eng: Engine,
    held: Mutex<Held>,
}

// `Vec<Vec<u8>>` would extract each byte as a Python int (~1 us a key).
fn keys_of(keys: &[Bound<'_, PyBytes>]) -> Vec<Key> {
    keys.iter().map(|k| Key::from(k.as_bytes())).collect()
}

fn buffers(objs: &[Bound<'_, PyAny>], writable: bool) -> PyResult<(Vec<PyBuffer<u8>>, Vec<Buf>)> {
    let mut held = Vec::with_capacity(objs.len());
    let mut bufs = Vec::with_capacity(objs.len());
    for o in objs {
        let b = PyBuffer::<u8>::get(o)?;
        if !b.is_c_contiguous() {
            return Err(PyValueError::new_err(
                "payload buffers must be C-contiguous",
            ));
        }
        if writable && b.readonly() {
            return Err(PyValueError::new_err("load buffers must be writable"));
        }
        bufs.push(Buf {
            ptr: b.buf_ptr() as usize,
            len: b.len_bytes(),
        });
        held.push(b);
    }
    Ok((held, bufs))
}

impl NativeEngine {
    /// File a new task's buffers and names; returns its id.
    fn hold(&self, held: Vec<PyBuffer<u8>>, names: Vec<PyObject>) -> u64 {
        let id = self.eng.new_task_id();
        let mut h = lock(&self.held);
        h.buffers.insert(id, held);
        h.names.insert(id, names);
        id
    }

    /// Results of `ids` were popped. Returns the buffers, to be dropped
    /// after the lock (a release may run Python code).
    fn release(&self, ids: impl Iterator<Item = u64>) -> Vec<Vec<PyBuffer<u8>>> {
        let mut h = lock(&self.held);
        let mut gone = Vec::new();
        for id in ids {
            gone.extend(h.buffers.remove(&id));
            if h.names.contains_key(&id) {
                h.retired.push(id);
            }
        }
        gone
    }

    /// Shared by stores and loads: file the task, then queue it.
    fn submit(
        &self,
        py: Python<'_>,
        keys: &[Bound<'_, PyBytes>],
        buffers_: &[Bound<'_, PyAny>],
        names: Vec<PyObject>,
        load: bool,
    ) -> PyResult<u64> {
        if keys.len() != buffers_.len() || keys.len() != names.len() {
            return Err(PyValueError::new_err(
                "keys, buffers and names differ in length",
            ));
        }
        let (held, bufs) = buffers(buffers_, load)?;
        let keys = keys_of(keys);
        let id = self.hold(held, names);
        py.allow_threads(|| {
            if load {
                // SAFETY: `hold` keeps every buffer exported, writable and
                // C-contiguous until the result is popped (`release`); the
                // shell does not touch it until the result is visible.
                unsafe { self.eng.submit_load(id, keys, bufs) }
            } else {
                // SAFETY: as above, for reads.
                unsafe { self.eng.submit_store(id, keys, bufs) }
            }
        });
        Ok(id)
    }
}

#[pymethods]
impl NativeEngine {
    #[new]
    #[pyo3(signature = (
        pool_name, devices, capacity_bytes=0, format_if_empty=false,
        segment_bytes=1<<30, align_bytes=16<<10, use_odirect=true, placement="psp",
        stripe_width=0, stripe_unit_target_bytes=8<<20, io_threads_per_device=4,
        max_inflight_bytes_per_device=64<<20, write_age_ms=50,
        reclaim_low_watermark=0.05, reclaim_high_watermark=0.08,
        reclaim_lock_wait_ms=200, chain_hint_ttl_sec=300.0, chain_hint_max=1<<20,
        fail_threshold=8, delete_wait_ms=2000, verify_payload_on_read=false,
        store_efd=-1, load_efd=-1, event_efd=-1,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        pool_name: String,
        devices: Vec<String>,
        capacity_bytes: u64,
        format_if_empty: bool,
        segment_bytes: u64,
        align_bytes: u64,
        use_odirect: bool,
        placement: &str,
        stripe_width: usize,
        stripe_unit_target_bytes: u64,
        io_threads_per_device: usize,
        max_inflight_bytes_per_device: u64,
        write_age_ms: u64,
        reclaim_low_watermark: f64,
        reclaim_high_watermark: f64,
        reclaim_lock_wait_ms: u64,
        chain_hint_ttl_sec: f64,
        chain_hint_max: usize,
        fail_threshold: u32,
        delete_wait_ms: u64,
        verify_payload_on_read: bool,
        store_efd: i32,
        load_efd: i32,
        event_efd: i32,
    ) -> PyResult<Self> {
        let placement = match placement {
            "psp" => Placement::Psp,
            "hash" => Placement::Hash,
            _ => return Err(PyValueError::new_err("placement must be 'psp' or 'hash'")),
        };
        if devices.is_empty() || segment_bytes <= SEGMENT_MIN || align_bytes == 0 {
            return Err(PyValueError::new_err("invalid geometry or devices"));
        }
        let cfg = Config {
            pool_name,
            devices,
            capacity_bytes,
            format_if_empty,
            segment_bytes,
            align_bytes,
            use_odirect,
            placement,
            stripe_width,
            stripe_unit_target_bytes,
            io_threads_per_device,
            max_inflight_bytes_per_device,
            write_age_ms,
            reclaim_low_watermark,
            reclaim_high_watermark,
            reclaim_lock_wait_ms,
            chain_hint_ttl_sec,
            chain_hint_max,
            fail_threshold,
            delete_wait_ms,
            verify_payload_on_read,
            store_efd,
            load_efd,
            event_efd,
        };
        let eng = py
            .allow_threads(|| Engine::open(cfg))
            .map_err(PyValueError::new_err)?;
        Ok(NativeEngine {
            eng,
            held: Mutex::new(Held::default()),
        })
    }

    /// Queue a store of `buffers[i]` under `keys[i]`; returns the task id.
    /// Its "stored" event carries `names[i]` for `keys[i]`.
    fn submit_store(
        &self,
        py: Python<'_>,
        keys: Vec<Bound<'_, PyBytes>>,
        buffers_: Vec<Bound<'_, PyAny>>,
        names: Vec<PyObject>,
    ) -> PyResult<u64> {
        self.submit(py, &keys, &buffers_, names, false)
    }

    /// `[(task_id, ok, bytes)]` of finished stores.
    fn pop_store_results(&self, py: Python<'_>) -> Vec<(u64, bool, u64)> {
        let r = py.allow_threads(|| self.eng.pop_store_results());
        drop(self.release(r.iter().map(|x| x.0)));
        r
    }

    /// Lock present keys; returns `(task_id, hits)`.
    fn lookup_and_lock(&self, py: Python<'_>, keys: Vec<Bound<'_, PyBytes>>) -> (u64, Vec<bool>) {
        let keys = keys_of(&keys);
        py.allow_threads(|| self.eng.lookup_and_lock(&keys))
    }

    fn unlock(&self, py: Python<'_>, keys: Vec<Bound<'_, PyBytes>>) {
        let keys = keys_of(&keys);
        py.allow_threads(|| self.eng.unlock(&keys));
    }

    fn touch(&self, py: Python<'_>, keys: Vec<Bound<'_, PyBytes>>) {
        let keys = keys_of(&keys);
        py.allow_threads(|| self.eng.touch(&keys));
    }

    /// Queue a load into `buffers[i]` (writable, at least the stored
    /// length); returns the task id. Its "accessed" event carries
    /// `names[i]` for `keys[i]`.
    fn submit_load(
        &self,
        py: Python<'_>,
        keys: Vec<Bound<'_, PyBytes>>,
        buffers_: Vec<Bound<'_, PyAny>>,
        names: Vec<PyObject>,
    ) -> PyResult<u64> {
        self.submit(py, &keys, &buffers_, names, true)
    }

    /// `[(task_id, hits)]` of finished loads.
    fn pop_load_results(&self, py: Python<'_>) -> Vec<(u64, Vec<bool>)> {
        let r = py.allow_threads(|| self.eng.pop_load_results());
        drop(self.release(r.iter().map(|x| x.0)));
        r
    }

    /// Durable delete; blocks until the tombstones are written.
    fn delete(&self, py: Python<'_>, keys: Vec<Bound<'_, PyBytes>>) {
        let keys = keys_of(&keys);
        py.allow_threads(|| self.eng.delete(&keys));
    }

    /// Test seam: one reclaim pass with the given watermarks (default:
    /// configured); whether it freed a segment.
    #[pyo3(signature = (low=None, high=None))]
    fn _reclaim_once(&self, py: Python<'_>, low: Option<f64>, high: Option<f64>) -> bool {
        py.allow_threads(|| self.eng.reclaim_once(low, high))
    }

    /// Listener notifications in order: `[(kind, keys, sizes, named)]`
    /// with kind "stored", "deleted" or "accessed" (sizes empty). `keys`
    /// are the task's `names` if `named`, else storage keys (`bytes`):
    /// touches, drops, and tasks whose names are gone (`close`).
    #[allow(clippy::type_complexity)]
    fn pop_events(&self, py: Python<'_>) -> Vec<(&'static str, Vec<PyObject>, Vec<u64>, bool)> {
        let retired = std::mem::take(&mut lock(&self.held).retired);
        let events = py.allow_threads(|| self.eng.pop_events());
        let mut h = lock(&self.held);
        // Dropped after the lock: a decref may run Python code.
        let mut gone = Vec::new();
        let mut out = Vec::with_capacity(events.len());
        for e in events {
            let kind = match e.kind {
                EventKind::Stored => "stored",
                EventKind::Deleted => "deleted",
                EventKind::Accessed => "accessed",
            };
            match e
                .task
                .and_then(|(id, pos)| Some((h.names.remove(&id)?, pos)))
            {
                Some((names, pos)) => {
                    let keys = pos.iter().map(|&p| names[p].clone_ref(py)).collect();
                    out.push((kind, keys, e.sizes, true));
                    gone.push(names);
                }
                None => {
                    let keys = e
                        .keys
                        .iter()
                        .map(|k| PyBytes::new(py, k).into_any().unbind());
                    out.push((kind, keys.collect(), e.sizes, false));
                }
            }
        }
        // Their events, if any, were queued before their results: popped by
        // now.
        gone.extend(retired.iter().filter_map(|id| h.names.remove(id)));
        drop(h);
        drop(gone);
        out
    }

    /// `(bytes_used, capacity_bytes, {cache_salt: bytes})`.
    fn usage(&self, py: Python<'_>) -> (u64, u64, HashMap<String, u64>) {
        let (used, cap, salts) = py.allow_threads(|| self.eng.usage());
        (used, cap, salts.into_iter().collect())
    }

    /// Resident `[(key, size)]` in index order.
    #[pyo3(signature = (model_name=None))]
    fn list_keys<'py>(
        &self,
        py: Python<'py>,
        model_name: Option<&str>,
    ) -> Vec<(Bound<'py, PyBytes>, u64)> {
        py.allow_threads(|| self.eng.list_keys(model_name))
            .into_iter()
            .map(|(k, s)| (PyBytes::new(py, &k), s))
            .collect()
    }

    /// `report_status()` of the Python adapter.
    fn status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = py.allow_threads(|| self.eng.status());
        let d = PyDict::new(py);
        d.set_item("is_healthy", s.is_healthy)?;
        d.set_item("type", "kvlog")?;
        d.set_item("placement", s.placement)?;
        d.set_item("stripe_width", s.stripe_width)?;
        d.set_item("objects", s.objects)?;
        d.set_item("chain_hints", s.chain_hints)?;
        d.set_item("bytes_used", s.bytes_used)?;
        d.set_item("capacity_bytes", s.capacity_bytes)?;
        let stats = PyDict::new(py);
        for (k, v) in s.stats.items() {
            stats.set_item(k, v)?;
        }
        d.set_item("stats", stats)?;
        let mut devs = Vec::new();
        for x in s.devices {
            let e = PyDict::new(py);
            e.set_item("path", x.path)?;
            e.set_item("failed", x.failed)?;
            e.set_item("free_fraction", x.free_fraction)?;
            e.set_item("queued_reads", x.queued_reads)?;
            e.set_item("queued_writes", x.queued_writes)?;
            e.set_item("bytes_written", x.bytes_written)?;
            e.set_item("bytes_read", x.bytes_read)?;
            devs.push(e);
        }
        d.set_item("devices", devs)?;
        Ok(d)
    }

    fn close(&self, py: Python<'_>) {
        py.allow_threads(|| self.eng.close());
        let gone = std::mem::take(&mut *lock(&self.held));
        drop(gone);
    }
}

/// The smallest segment that holds a segment header and one record.
const SEGMENT_MIN: u64 =
    (crate::format::SEGMENT_HEADER_BYTES + crate::format::OBJECT_HEADER_BYTES) as u64;
