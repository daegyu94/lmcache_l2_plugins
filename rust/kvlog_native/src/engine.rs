// SPDX-License-Identifier: Apache-2.0
//! The kvlog engine: device pool, index, gang table, PSP/hash placement,
//! reclaim, durable delete and recovery. Rust counterpart of the engine
//! part of `lmcache_l2_plugins/kvlog/adapter.py`; comments there apply.
//!
//! Keys are LMCache storage keys (`model@rank@group@hash[@salt[@tags]]`);
//! the engine reads model, kv rank, group, chunk hash and salt from them
//! for placement, gangs and usage. Payloads are caller memory given by
//! address and length (see `Buf`). Listener notifications are queued as
//! `Event`s for the Python shell; store and load results are popped.
//!
//! Lock order: engine `st` -> device state -> clock (atomic).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use xxhash_rust::xxh3::xxh3_64;

use crate::device::{
    done_safely, lock, Device, DeviceOpts, Op, OpResult, OpenError, ReadItem, RunIo, SegState,
    WriteItem, MAX_RUN_BYTES, MAX_RUN_OBJECTS, TOMBSTONE_BYTES,
};
use crate::format::{
    gang_hash, identity_hash, object_span, piece_key, split_piece_key, OBJECT_HEADER_BYTES,
    READ_ALIGN, SEGMENT_HEADER_BYTES,
};

pub type Ident = [u8; 16];
pub type Key = Arc<[u8]>;

/// U of the piece rule: the default `stripe_unit_target_bytes`, not a knob.
pub const PIECE_UNIT: u64 = 8 << 20;

/// Split an object into `p` contiguous pieces for distinct devices, as
/// Python's `piece_sizes`: `p = clamp(min(width / ranks, length / U), 1,
/// width / ranks)`; pieces but the last are a `READ_ALIGN` multiple, the
/// last takes the rest.
pub fn piece_sizes(length: u64, ranks: u64, width: u64) -> Vec<u64> {
    let p = (width / ranks).min(length / PIECE_UNIT).max(1);
    let part = length / p / READ_ALIGN as u64 * READ_ALIGN as u64;
    if p == 1 || part == 0 {
        return vec![length];
    }
    let mut v = vec![part; p as usize - 1];
    v.push(length - part * (p - 1));
    v
}

/// Where one piece (or a whole object) lies: `(slot, seg, off, length, epoch)`.
type Spot = (usize, usize, u64, u64, u64);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Placement {
    Psp,
    Hash,
}

/// Engine config; fields and defaults as `KvlogL2AdapterConfig`, which
/// stays the validator.
#[derive(Clone, Debug)]
pub struct Config {
    pub pool_name: String,
    pub devices: Vec<String>,
    pub capacity_bytes: u64,
    pub format_if_empty: bool,
    pub segment_bytes: u64,
    pub align_bytes: u64,
    pub use_odirect: bool,
    pub placement: Placement,
    pub stripe_width: usize,
    pub stripe_unit_target_bytes: u64,
    pub io_threads_per_device: usize,
    pub max_inflight_bytes_per_device: u64,
    pub write_age_ms: u64,
    pub reclaim_low_watermark: f64,
    pub reclaim_high_watermark: f64,
    pub reclaim_lock_wait_ms: u64,
    pub chain_hint_ttl_sec: f64,
    pub chain_hint_max: usize,
    pub fail_threshold: u32,
    pub delete_wait_ms: u64,
    pub verify_payload_on_read: bool,
    /// Eventfds written (counter += 1) when a store or load result is
    /// ready; -1 for none. Plumbing for the Python shell, not a knob.
    pub store_efd: i32,
    pub load_efd: i32,
    /// Signalled when a background drop (reclaim, torn object) queues a
    /// deletion event, so the shell can dispatch it without waiting for a call.
    pub event_efd: i32,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            pool_name: String::new(),
            devices: Vec::new(),
            capacity_bytes: 0,
            format_if_empty: false,
            segment_bytes: 1 << 30,
            align_bytes: 16 << 10,
            use_odirect: true,
            placement: Placement::Psp,
            stripe_width: 0,
            stripe_unit_target_bytes: 8 << 20,
            io_threads_per_device: 4,
            max_inflight_bytes_per_device: 64 << 20,
            write_age_ms: 50,
            reclaim_low_watermark: 0.05,
            reclaim_high_watermark: 0.08,
            reclaim_lock_wait_ms: 200,
            chain_hint_ttl_sec: 300.0,
            chain_hint_max: 1 << 20,
            fail_threshold: 8,
            delete_wait_ms: 2000,
            verify_payload_on_read: false,
            store_efd: -1,
            load_efd: -1,
            event_efd: -1,
        }
    }
}

/// Fields of a storage key the engine needs.
pub struct KeyInfo<'a> {
    pub model: &'a str,
    pub kv_rank: u64,
    pub group: u64,
    pub chunk_hash: Vec<u8>,
    pub salt: &'a str,
}

/// Parse `model@rank@group@hash[@salt[@tags]]` as `decode_storage_key`
/// splits it. The tags token is not validated here.
pub fn parse_key(key: &[u8]) -> Option<KeyInfo<'_>> {
    let s = std::str::from_utf8(key).ok()?;
    let mut parts: Vec<&str> = s.split('@').collect();
    if parts.len() == 6 {
        parts.pop();
    }
    if parts.len() == 4 {
        parts.push("");
    }
    if parts.len() != 5 {
        return None;
    }
    let hex = parts[3].as_bytes();
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let chunk_hash = hex
        .chunks(2)
        .map(|c| u8::from_str_radix(std::str::from_utf8(c).ok()?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    Some(KeyInfo {
        model: parts[0],
        kv_rank: u64::from_str_radix(parts[1], 16).ok()?,
        group: u64::from_str_radix(parts[2], 16).ok()?,
        chunk_hash,
        salt: parts[4],
    })
}

fn world_size(kv_rank: u64) -> u64 {
    ((kv_rank >> 24) & 0xFF).max(1)
}

fn salt_of(key: &[u8]) -> String {
    parse_key(key)
        .map(|k| k.salt.to_string())
        .unwrap_or_default()
}

/// The window slot of chunk `pos` of rank slot `rank`: extents of 1, 2,
/// 4, ... up to `u_max` chunks, `width / ranks` extents per size.
pub fn stripe_slot(rank: usize, ranks: usize, pos: usize, u_max: usize, width: usize) -> usize {
    let per_round = (width / ranks).max(1);
    let (mut extent, mut start, mut size) = (0, 0, 1);
    loop {
        let span = per_round * size;
        if pos < start + span || size >= u_max {
            extent += (pos - start) / size;
            break;
        }
        start += span;
        extent += per_round;
        size = (size * 2).min(u_max);
    }
    (rank + ranks * extent) % width
}

/// Device slots: the target, the rest of its window, then the others.
fn candidate_order(perm: &[usize], base: usize, slot: usize, width: usize) -> Vec<usize> {
    let n = perm.len();
    let mut out: Vec<usize> = (0..width)
        .map(|k| perm[(base + (slot + k) % width) % n])
        .collect();
    if width < n {
        for k in 0..n {
            let s = perm[(base + k) % n];
            if !out[..width].contains(&s) {
                out.push(s);
            }
        }
    }
    out
}

/// `os.path.realpath`: resolve the part of `p` that exists.
fn realpath(p: &Path) -> PathBuf {
    if let Ok(c) = std::fs::canonicalize(p) {
        return c;
    }
    match (p.parent(), p.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => realpath(parent).join(name),
        _ => p.to_path_buf(),
    }
}

/// The PCIe root complex of an NVMe namespace, or "".
fn pcie_root(path: &str) -> String {
    let name = realpath(Path::new(path))
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut candidates = vec![format!("/sys/block/{name}/device/device")];
    // nvme<ctrl>n<ns>: with native multipath, resolve the controller.
    if let Some(rest) = name.strip_prefix("nvme") {
        if let Some((ctrl, ns)) = rest.split_once('n') {
            let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if digits(ctrl) && digits(ns) {
                candidates.insert(0, format!("/sys/class/nvme/nvme{ctrl}/device"));
            }
        }
    }
    for link in candidates {
        let dev = realpath(Path::new(&link));
        for part in dev.iter() {
            let part = part.to_string_lossy();
            if part.starts_with("pci") {
                return part.into_owned();
            }
        }
    }
    String::new()
}

/// Device slots ordered so each root complex's devices are adjacent.
fn group_roots(paths: &[String]) -> Vec<usize> {
    let mut groups: Vec<(String, Vec<usize>)> = Vec::new();
    for (slot, path) in paths.iter().enumerate() {
        let root = pcie_root(path);
        match groups.iter_mut().find(|g| g.0 == root) {
            Some(g) => g.1.push(slot),
            None => groups.push((root, vec![slot])),
        }
    }
    groups.into_iter().flat_map(|g| g.1).collect()
}

/// Entries a gang drop removed: `(ident, dev, seg, gang, tombstone seq,
/// devices of its pieces)`; a whole object has no pieces.
type Gone = Vec<(Ident, usize, usize, u64, u64, Vec<usize>)>;

/// Entries a delete took out, for its rollback: `(ident, entry, the
/// members of its gang at the delete)`.
type Saved = Vec<(Ident, Entry, Vec<Ident>)>;

/// Gang tombstones `(device, ident, seq, gang)`.
type Tombs = Vec<(usize, Ident, u64, u64)>;

#[derive(Clone)]
struct Entry {
    key: Key,
    dev: usize,
    seg: usize,
    off: u64,
    length: u64,
    gang: u64,
    epoch: u64,
    seq: u64,
    locks: u32,
    hits: u64,
    last_hit: Option<Instant>,
    /// False for recovered objects until a load checked the payload hash.
    verified: bool,
    /// Insertion order, as Python's dict order (listing, replay).
    order: u64,
    /// Every piece of a split object (empty for a whole one); the fields
    /// above then name piece 0 and `length` is the whole object.
    pieces: Vec<Spot>,
    /// Another copy of this write (same seq) is on the media: it landed on
    /// a device that failed under it and was retried here. A gang drop of
    /// two or more members then tombstones it on its device if healthy,
    /// as if it reached outside its segment. Alone in its gang it gets
    /// none: the other copy, if its device comes back, restores the same
    /// bytes as a lone object.
    orphan: bool,
}

impl Entry {
    fn spots(&self) -> Vec<Spot> {
        if self.pieces.is_empty() {
            vec![(self.dev, self.seg, self.off, self.length, self.epoch)]
        } else {
            self.pieces.clone()
        }
    }
}

#[derive(Clone, Copy)]
struct Hint {
    base: usize,
    pos: usize,
    ranks: usize,
    rank: usize,
    /// When the lookup made it; it expires `chain_hint_ttl_sec` later.
    made: Instant,
}

/// Bounded, insertion-ordered hint map (Python's OrderedDict).
#[derive(Default)]
struct Hints {
    map: HashMap<Ident, (Hint, u64)>,
    order: VecDeque<(Ident, u64)>,
    next_gen: u64,
}

impl Hints {
    fn insert(&mut self, ident: Ident, hint: Hint) {
        self.next_gen += 1;
        self.map.insert(ident, (hint, self.next_gen));
        self.order.push_back((ident, self.next_gen));
    }

    fn pop(&mut self, ident: &Ident) -> Option<Hint> {
        self.map.remove(ident).map(|h| h.0)
    }

    fn trim(&mut self, max: usize) {
        while self.map.len() > max {
            let Some((ident, gen)) = self.order.pop_front() else {
                break;
            };
            if self.map.get(&ident).is_some_and(|h| h.1 == gen) {
                self.map.remove(&ident);
            }
        }
        if self.order.len() > 2 * self.map.len() + 1024 {
            let map = &self.map;
            self.order
                .retain(|(i, g)| map.get(i).is_some_and(|h| h.1 == *g));
        }
    }
}

/// Counters of `report_status()["stats"]`.
#[derive(Clone, Default, Debug)]
pub struct Stats {
    pub stored: u64,
    pub dedup: u64,
    pub shed: u64,
    pub store_failures: u64,
    pub loaded: u64,
    pub load_failures: u64,
    pub hint_hits: u64,
    pub hint_misses: u64,
    pub reclaimed_segments: u64,
    pub reclaimed_objects: u64,
    pub gang_drops: u64,
    pub torn_dropped: u64,
    pub deleted_tombstoned: u64,
    pub tombstone_bytes: u64,
    pub delete_io_errors: u64,
    pub psp_fallbacks: u64,
    pub gang_tombstoned: u64,
    pub tombstones_carried: u64,
}

impl Stats {
    pub fn items(&self) -> [(&'static str, u64); 18] {
        [
            ("stored", self.stored),
            ("dedup", self.dedup),
            ("shed", self.shed),
            ("store_failures", self.store_failures),
            ("loaded", self.loaded),
            ("load_failures", self.load_failures),
            ("hint_hits", self.hint_hits),
            ("hint_misses", self.hint_misses),
            ("reclaimed_segments", self.reclaimed_segments),
            ("reclaimed_objects", self.reclaimed_objects),
            ("gang_drops", self.gang_drops),
            ("torn_dropped", self.torn_dropped),
            ("deleted_tombstoned", self.deleted_tombstoned),
            ("tombstone_bytes", self.tombstone_bytes),
            ("delete_io_errors", self.delete_io_errors),
            ("psp_fallbacks", self.psp_fallbacks),
            ("gang_tombstoned", self.gang_tombstoned),
            ("tombstones_carried", self.tombstones_carried),
        ]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum EventKind {
    Stored,
    Deleted,
    Accessed,
}

/// A listener notification, in the order the Python adapter sends them.
pub struct Event {
    pub kind: EventKind,
    pub keys: Vec<Key>,
    pub sizes: Vec<u64>,
    /// The store or load task that raised it (at most one event per
    /// task), with each key's index in that task's `keys`; `None` for
    /// touches and drops.
    pub task: Option<(u64, Vec<usize>)>,
}

pub struct DeviceStatus {
    pub path: String,
    pub failed: bool,
    pub free_fraction: f64,
    pub queued_reads: usize,
    pub queued_writes: usize,
    pub bytes_written: u64,
    pub bytes_read: u64,
}

pub struct Status {
    pub is_healthy: bool,
    pub placement: &'static str,
    pub stripe_width: usize,
    pub objects: usize,
    pub chain_hints: usize,
    pub bytes_used: u64,
    pub capacity_bytes: u64,
    pub stats: Stats,
    pub devices: Vec<DeviceStatus>,
}

/// Caller memory of one payload. The caller keeps it valid (and, for
/// loads, writable and unaliased) until the task's result is popped.
#[derive(Clone, Copy)]
pub struct Buf {
    pub ptr: usize,
    pub len: usize,
}

/// # Safety
/// `ptr` must be valid for reads of `len` bytes for `'a` (or `len == 0`).
unsafe fn payload<'a>(ptr: usize, len: usize) -> &'a [u8] {
    if len == 0 {
        return &[];
    }
    // SAFETY: guaranteed by the caller.
    unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
}

/// # Safety
/// `ptr` must be valid for unaliased writes of `len` bytes for `'a`.
unsafe fn payload_mut<'a>(ptr: usize, len: usize) -> &'a mut [u8] {
    if len == 0 {
        return &mut [];
    }
    // SAFETY: guaranteed by the caller.
    unsafe { std::slice::from_raw_parts_mut(ptr as *mut u8, len) }
}

#[derive(Default)]
struct State {
    index: HashMap<Ident, Entry>,
    gangs: HashMap<u64, HashSet<Ident>>,
    hints: Hints,
    /// Identities per (device, segment).
    seg_objects: Vec<Vec<HashSet<Ident>>>,
    /// ident -> the strongest delete seq seen at runtime.
    deleted: HashMap<Ident, u64>,
    /// `deleted` entries in insertion order; those below every store and
    /// delete in flight are forgotten (`prune_deleted`).
    deleted_log: VecDeque<(u64, Ident)>,
    /// Seqs of the deletes in flight.
    delete_seqs: BTreeSet<u64>,
    /// Store tasks in flight, for delete's bounded wait.
    inflight: HashMap<u64, (u64, HashSet<Ident>)>,
    /// Identities a store task has in flight: one write per identity at a
    /// time, a second store of one is a duplicate.
    storing: HashSet<Ident>,

    store_results: Vec<(u64, bool, u64)>,
    load_results: Vec<(u64, Vec<bool>)>,
    stats: Stats,
    bytes_used: u64,
    bytes_by_salt: HashMap<String, u64>,
    events: Vec<Event>,
    next_order: u64,
}

impl State {
    fn charge(&mut self, keys: &[Key], sizes: &[u64]) {
        for (k, s) in keys.iter().zip(sizes) {
            self.bytes_used += s;
            *self.bytes_by_salt.entry(salt_of(k)).or_default() += s;
        }
    }

    fn uncharge(&mut self, dropped: &[(Key, u64)]) {
        for (k, s) in dropped {
            self.bytes_used = self.bytes_used.saturating_sub(*s);
            let salt = salt_of(k);
            if let Some(v) = self.bytes_by_salt.get_mut(&salt) {
                *v = v.saturating_sub(*s);
                if *v == 0 {
                    self.bytes_by_salt.remove(&salt);
                }
            }
        }
    }

    /// Forget `deleted` entries older than every store and delete in
    /// flight: no insert or rollback can consult them any more.
    fn prune_deleted(&mut self) {
        let floor = self
            .inflight
            .values()
            .map(|x| x.0)
            .chain(self.delete_seqs.first().copied())
            .min()
            .unwrap_or(u64::MAX);
        while let Some(&(seq, ident)) = self.deleted_log.front() {
            if seq >= floor {
                break;
            }
            self.deleted_log.pop_front();
            if self.deleted.get(&ident) == Some(&seq) {
                self.deleted.remove(&ident);
            }
        }
    }

    fn set_deleted(&mut self, ident: Ident, seq: u64) {
        self.deleted.insert(ident, seq);
        self.deleted_log.push_back((seq, ident));
    }
}

struct Slot {
    path: String,
    /// `None`: the device could not be opened or scanned (failed slot).
    dev: Option<Arc<Device>>,
}

impl Slot {
    fn failed(&self) -> bool {
        self.dev.as_ref().is_none_or(|d| d.failed())
    }
}

struct Task {
    id: u64,
    st: Mutex<TaskState>,
}

#[derive(Default)]
struct TaskState {
    remaining: usize,
    ok: bool,
    bytes: u64,
    keys: Vec<Key>,
    sizes: Vec<u64>,
    /// Each of `keys`' index in the submitted keys.
    pos: Vec<usize>,
    /// Each of `keys`' identity; collected only for a store (`finish_store`).
    idents: Option<Vec<Ident>>,
    bitmap: Vec<bool>,
}

impl Task {
    fn new(id: u64, n: usize, bits: usize, store: bool) -> Arc<Task> {
        Arc::new(Task {
            id,
            st: Mutex::new(TaskState {
                remaining: n,
                ok: true,
                bitmap: vec![false; bits],
                idents: store.then(Vec::new),
                ..Default::default()
            }),
        })
    }

    /// Record finished objects `(ok, key or None for a duplicate, len,
    /// index in the submitted keys, identity)`; return whether they were the task's
    /// last. Only the call that takes `remaining` to 0 returns true, so a
    /// task completes once (an empty `done`, e.g. a piece that is not its
    /// object's last, never completes it).
    fn finish(&self, done: Vec<(bool, Option<Key>, u64, usize, Ident)>) -> bool {
        let mut t = lock(&self.st);
        if done.is_empty() {
            return false;
        }
        t.remaining -= done.len();
        for (ok, key, len, pos, ident) in done {
            if !ok {
                t.ok = false;
            } else if let Some(k) = key {
                t.keys.push(k);
                t.sizes.push(len);
                t.pos.push(pos);
                if let Some(idents) = &mut t.idents {
                    idents.push(ident);
                }
                t.bytes += len;
            }
        }
        t.remaining == 0
    }
}

struct Plan {
    /// The header key: a piece's carries the piece suffix.
    key: Key,
    ident: Ident,
    length: u64,
    base: usize,
    slot: usize,
    gang: u64,
    tried: Vec<usize>,
    ptr: usize,
    seq: u64,
    /// `xxh3_64` of the payload, set by the hasher pool before the write.
    hash: u64,
    /// A piece: its object's `Pieces` and its index.
    group: Option<Arc<Pieces>>,
    index: usize,
    /// The object's index in the submitted keys.
    pos: usize,
    /// It landed on a device that failed under it (`Entry::orphan`).
    orphan: bool,
}

/// The pieces of one split object, indexed together once all landed.
struct Pieces {
    key: Key,
    length: u64,
    /// `(pieces left, where each landed)`.
    st: Mutex<(usize, Vec<Option<Spot>>)>,
    /// `(device each piece is bound for, shed)`: a retry never picks a
    /// sibling's device, so an object's pieces never share one; `shed`
    /// counts the object once however many of its pieces are shed.
    devs: Mutex<(Vec<usize>, bool)>,
}

struct Read {
    dev: usize,
    seg: usize,
    off: u64,
    j: usize,
    i: usize,
    key: Key,
    ident: Ident,
    ptr: usize,
    length: u64,
    verify: bool,
    epoch: u64,
    /// A piece: `(pieces left, all ok, object length)` of its object.
    agg: Option<Arc<Mutex<(usize, bool, u64)>>>,
    /// `(epoch, seq, piece index, piece count)` its header must carry.
    check: (u64, u64, usize, usize),
}

struct Inner {
    cfg: Config,
    slots: Vec<Slot>,
    perm: Vec<usize>,
    slot_pos: Vec<usize>,
    width: usize,
    seg_cap: u64,
    run_cap: u64,
    capacity: u64,
    st: Mutex<State>,
    /// Signals inflight changes and new results.
    cv: Condvar,
    clock: AtomicU64,
    next_task: AtomicU64,
    stopping: AtomicBool,
    /// `(closing, submits in progress)`: `stop` refuses new submits, then
    /// waits for the ones under way to hand their work off.
    submits: (Mutex<(bool, usize)>, Condvar),
    wake: (Mutex<bool>, Condvar),
    /// One reclaim pass at a time: two would pick the same victim.
    reclaim_lock: Mutex<()>,
    /// Whether every device carries the pieces flag (set on first use).
    pieces_marked: Mutex<bool>,
    /// Generation of this open's piece writes (`piece_key`): a seq reissued
    /// after a restart without some device still names one write.
    gen: u64,
    /// Feeds the hasher pool; taken (closing the pool) by `stop`.
    hash_tx: Mutex<Option<Sender<HashJob>>>,
    /// Per device: runs reach its queue in the order they were built,
    /// whichever finishes hashing first, so placement stays deterministic.
    order: Vec<Mutex<RunOrder>>,
    /// Held by a delete from start to end (see `delete`).
    delete_lock: Mutex<()>,
    #[cfg(test)]
    force_target: Mutex<Option<(usize, usize)>>,
}

/// The spots of the first write whose pieces are all in `recs` (one
/// identity's records of one seq, in scan order; Python's `_piece_set`). A
/// write is one generation; its pieces count once each (first copy) and
/// must sit on distinct devices. `None` when no write is whole.
#[allow(clippy::type_complexity)]
fn piece_set(
    recs: &[(
        usize,
        usize,
        u64,
        u64,
        crate::format::RecordHeader,
        Option<(usize, usize, u64)>,
    )],
) -> Option<Vec<Spot>> {
    let mut gens: Vec<u64> = Vec::new();
    for r in recs {
        if let Some((_, _, g)) = r.5 {
            if !gens.contains(&g) {
                gens.push(g);
            }
        }
    }
    for gen in gens {
        let p = recs
            .iter()
            .find_map(|r| r.5.filter(|x| x.2 == gen).map(|x| x.1))?;
        let mut by_index: Vec<Option<&_>> = vec![None; p];
        for r in recs {
            if let Some((i, rp, g)) = r.5 {
                if g == gen && rp == p && by_index[i].is_none() {
                    by_index[i] = Some(r);
                }
            }
        }
        let set: Vec<_> = by_index.into_iter().flatten().collect();
        if set.len() == p
            && set
                .iter()
                .enumerate()
                .all(|(i, r)| set[..i].iter().all(|q| q.0 != r.0))
        {
            return Some(
                set.iter()
                    .map(|r| (r.0, r.1, r.3, r.4.payload_len, r.2))
                    .collect(),
            );
        }
    }
    None
}

/// A random u64, as Python's `os.urandom(8)`.
fn random_u64() -> std::io::Result<u64> {
    let mut b = [0u8; 8];
    // SAFETY: `b` is valid for 8 writable bytes.
    let n = unsafe { libc::getrandom(b.as_mut_ptr().cast(), b.len(), 0) };
    if n != 8 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(u64::from_le_bytes(b))
}

fn notify_fd(fd: i32) {
    if fd >= 0 {
        let one: u64 = 1;
        // SAFETY: writes 8 bytes from a valid local to a caller-owned fd.
        unsafe { libc::write(fd, (&one as *const u64).cast(), 8) };
    }
}

pub struct Engine {
    inner: Arc<Inner>,
    reclaimer: Mutex<Option<JoinHandle<()>>>,
    hashers: Mutex<Vec<JoinHandle<()>>>,
    /// Held for the whole `stop`: a second close returns only once the
    /// first has joined every thread that may touch a caller's buffer.
    stop_lock: Mutex<()>,
}

/// A submit under way (`Inner::submits`); leaving wakes a waiting `stop`.
struct Submitting<'a>(&'a Inner);

impl Drop for Submitting<'_> {
    fn drop(&mut self) {
        let mut g = lock(&self.0.submits.0);
        g.1 -= 1;
        if g.1 == 0 {
            self.0.submits.1.notify_all();
        }
    }
}

/// The end of a delete (`Inner::delete`) with seq `.1`, however it returns.
struct DeleteEnd<'a>(&'a Inner, u64);

impl Drop for DeleteEnd<'_> {
    fn drop(&mut self) {
        let mut st = lock(&self.0.st);
        st.delete_seqs.remove(&self.1);
        st.prune_deleted();
    }
}

/// Tickets of one device's runs: `next` to hand out, `head` to queue
/// next; `ready` holds runs waiting for an earlier ticket. One thread
/// (`releasing`) queues at a time, so runs are queued in ticket order.
#[derive(Default)]
struct RunOrder {
    next: u64,
    head: u64,
    ready: BTreeMap<u64, Box<WriteOp>>,
    releasing: bool,
}

/// A run waiting for its payload hashes; queued on its device by the
/// job that hashes its last member.
struct HashRun {
    op: Option<Box<WriteOp>>,
    left: usize,
    /// A job skipped (closing) or panicked: the run must not be written.
    failed: bool,
}

/// Hash member `member` of `run`, whose payload is `buf`.
struct HashJob {
    run: Arc<Mutex<HashRun>>,
    member: usize,
    buf: Buf,
}

/// Test seam: hashing a payload of this length panics.
#[cfg(test)]
pub(crate) const PANIC_HASH_LEN: usize = 12345;

/// Hasher pool size. Every stored byte is hashed before its write, so the
/// pool must hash as fast as the devices write: `devices * W / R` threads,
/// W a device's write bandwidth and R one thread's xxh3 rate on cold
/// memory while the whole pool runs (threads share memory bandwidth).
/// Measured on host sid: W <= 6.5 GB/s (the drives' read ceiling; writes
/// are no faster), R = 8.8 GB/s alone, 49.5/8 = 6.2 GB/s at 8 threads and
/// 77.6/16 = 4.85 GB/s at 16. With R = 4.85 (the pool runs about 2 per
/// device), ceil(W / R) = 2 threads per device; that hashes 9.7 GB/s per
/// device, 1.5x headroom over W, so hashing stays off the store's
/// critical path. Never more threads than CPUs.
fn hash_threads(devices: usize, cpus: usize) -> usize {
    const DEVICE_WRITE_GBPS: f64 = 6.5;
    const XXH3_COLD_GBPS_PER_THREAD: f64 = 4.85;
    let per_device = (DEVICE_WRITE_GBPS / XXH3_COLD_GBPS_PER_THREAD).ceil() as usize;
    (devices * per_device).clamp(1, cpus)
}

/// A hasher pool thread: runs jobs until the engine drops the sender.
fn hash_loop(rx: &Mutex<Receiver<HashJob>>) {
    loop {
        let Ok(job) = lock(rx).recv() else {
            return;
        };
        hash_one(job);
    }
}

/// Hash one payload. Every job counts once, hashed or not; the last of a
/// run queues it, failed (never written) when any job skipped (closing:
/// a job skips only once `stopping` is set, and the last job sees that
/// too) or panicked. A failed run still takes its ticket, so the device's
/// later runs are not held back.
fn hash_one(job: HashJob) {
    let stopping = |r: &HashRun| {
        r.op.as_ref()
            .is_none_or(|op| op.inner.stopping.load(Ordering::SeqCst))
    };
    let skip = stopping(&lock(&job.run));
    let hash = if skip {
        None
    } else {
        catch_unwind(|| {
            #[cfg(test)]
            assert_ne!(job.buf.len, PANIC_HASH_LEN, "test seam: hash panics");
            // SAFETY: `submit_store`'s caller keeps the payload valid until
            // the task's result is popped; the result waits for this run's
            // op, which is queued only after this job.
            xxh3_64(unsafe { payload(job.buf.ptr, job.buf.len) })
        })
        .inspect_err(|_| eprintln!("kvlog: payload hash job panicked"))
        .ok()
    };
    let mut r = lock(&job.run);
    let Some(op) = r.op.as_mut() else {
        return;
    };
    match hash {
        Some(h) => op.members[job.member].hash = h,
        None => r.failed = true,
    }
    r.left -= 1;
    if r.left > 0 {
        return;
    }
    let fail = r.failed || stopping(&r);
    let mut op = r.op.take().expect("checked above");
    drop(r);
    op.unhashed = fail;
    op.inner.clone().queue_write(op);
}

impl Engine {
    /// Open every device, recover, start the reclaimer. `Err` is a
    /// refused device (Python's ValueError); an unopenable or unscannable
    /// device becomes a failed slot instead.
    pub fn open(cfg: Config) -> Result<Engine, String> {
        let dopts = DeviceOpts {
            pool_name: cfg.pool_name.clone(),
            capacity_bytes: cfg.capacity_bytes,
            segment_bytes: cfg.segment_bytes,
            align: cfg.align_bytes,
            use_odirect: cfg.use_odirect,
            format_if_empty: cfg.format_if_empty,
            io_threads: cfg.io_threads_per_device,
            max_inflight_bytes: cfg.max_inflight_bytes_per_device,
            write_age_ms: cfg.write_age_ms,
            verify_on_read: cfg.verify_payload_on_read,
        };
        let mut slots: Vec<Slot> = Vec::new();
        for (i, path) in cfg.devices.iter().enumerate() {
            let dev = match Device::open(i, path, &dopts) {
                Ok(d) => Some(d),
                Err(OpenError::Io(e)) => {
                    eprintln!("kvlog: cannot open {path}, marking it failed: {e}");
                    None
                }
                Err(OpenError::Value(msg)) => {
                    // Nothing was scanned: leave the devices dirty.
                    for s in &slots {
                        if let Some(d) = &s.dev {
                            d.shutdown();
                        }
                    }
                    return Err(msg);
                }
            };
            slots.push(Slot {
                path: path.clone(),
                dev,
            });
        }
        let perm = group_roots(&cfg.devices);
        let mut slot_pos = vec![0; perm.len()];
        for (i, &s) in perm.iter().enumerate() {
            slot_pos[s] = i;
        }
        let width = if cfg.stripe_width > 0 {
            cfg.stripe_width
        } else {
            slots.len()
        };
        let seg_cap = cfg.segment_bytes - SEGMENT_HEADER_BYTES as u64;
        let (hash_tx, hash_rx) = channel();
        let order = (0..slots.len()).map(|_| Mutex::default()).collect();
        let mut inner = Inner {
            run_cap: MAX_RUN_BYTES.min(seg_cap),
            seg_cap,
            cfg,
            slots,
            perm,
            slot_pos,
            width,
            capacity: 0,
            st: Mutex::new(State::default()),
            cv: Condvar::new(),
            clock: AtomicU64::new(0),
            next_task: AtomicU64::new(0),
            stopping: AtomicBool::new(false),
            submits: (Mutex::new((false, 0)), Condvar::new()),
            wake: (Mutex::new(false), Condvar::new()),
            reclaim_lock: Mutex::new(()),
            pieces_marked: Mutex::new(false),
            gen: random_u64().map_err(|e| e.to_string())?,
            hash_tx: Mutex::new(Some(hash_tx)),
            order,
            delete_lock: Mutex::new(()),
            #[cfg(test)]
            force_target: Mutex::new(None),
        };
        inner.recover();
        inner.capacity = inner
            .slots
            .iter()
            .filter_map(|s| s.dev.as_ref())
            .map(|d| d.num_segments as u64 * d.segment_bytes)
            .sum();
        let inner = Arc::new(inner);
        // Payload hashes run here, off the ring threads; see `hash_threads`.
        let rx = Arc::new(Mutex::new(hash_rx));
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        let mut hashers = Vec::new();
        for i in 0..hash_threads(inner.slots.len(), cpus) {
            let rx = rx.clone();
            let t = std::thread::Builder::new()
                .name(format!("kvlog-hash{i}"))
                .spawn(move || hash_loop(&rx))
                .map_err(|e| e.to_string())?;
            hashers.push(t);
        }
        let r = inner.clone();
        let reclaimer = std::thread::Builder::new()
            .name("kvlog-reclaim".into())
            .spawn(move || r.reclaim_loop())
            .map_err(|e| e.to_string())?;
        Ok(Engine {
            inner,
            reclaimer: Mutex::new(Some(reclaimer)),
            hashers: Mutex::new(hashers),
            stop_lock: Mutex::new(()),
        })
    }

    /// A fresh task id for `submit_store` or `submit_load`, so the caller
    /// can file the task before any of its events or results appear.
    pub fn new_task_id(&self) -> u64 {
        self.inner.next_task.fetch_add(1, Ordering::SeqCst)
    }

    /// Queue store `id` (from `new_task_id`). Results: `pop_store_results`.
    ///
    /// # Safety
    /// Each `bufs[i]` must stay valid for reads until this task's result
    /// has been popped.
    pub unsafe fn submit_store(&self, id: u64, keys: Vec<Key>, bufs: Vec<Buf>) {
        let inner = &self.inner;
        let Some(_submitting) = inner.enter() else {
            // Closing: fail it without a notification (the shell may have
            // closed the eventfd already).
            lock(&inner.st).store_results.push((id, false, 0));
            inner.cv.notify_all();
            return;
        };
        // Per-object parsing and hashing, before taking the engine lock.
        // Pieces need distinct devices: count only the window's healthy
        // ones, or a failed device would leave a piece nowhere to go.
        let healthy = inner.slots.iter().filter(|s| !s.failed()).count();
        let width = inner.width.min(healthy).max(1) as u64;
        let prepared: Vec<_> = keys
            .iter()
            .zip(bufs)
            .enumerate()
            .map(|(pos, (key, buf))| {
                let length = buf.len as u64;
                let info = parse_key(key);
                let sizes = info.as_ref().map_or(vec![length], |k| {
                    piece_sizes(length, world_size(k.kv_rank), width)
                });
                let gang = info.as_ref().map_or(0, |k| {
                    gang_hash(k.model, world_size(k.kv_rank) as u16, &k.chunk_hash, k.salt)
                });
                (pos, key, identity_hash(key), buf, info, sizes, gang)
            })
            .collect();
        let mut plans = Vec::new();
        let mut units = 0;
        let mut rejected = 0;
        {
            let mut st = lock(&inner.st);
            let seq = inner.new_seq();
            let mut seen = HashSet::new();
            for (pos, key, ident, buf, info, sizes, gang) in prepared {
                // One write per identity at a time. An indexed copy makes
                // this one a duplicate; another store's copy in flight may
                // still fail, so this one fails (the caller may retry).
                if st.index.contains_key(&ident) || seen.contains(&ident) {
                    st.stats.dedup += 1;
                    continue;
                }
                if st.storing.contains(&ident) {
                    rejected += 1;
                    continue;
                }
                seen.insert(ident);
                if st.deleted.get(&ident).is_some_and(|d| *d >= seq) {
                    // A delete with a later seq already covers this key.
                    rejected += 1;
                    continue;
                }
                let length = buf.len as u64;
                let last = *sizes.last().expect("one piece at least");
                let Some(info) = info.filter(|_| {
                    key.len() <= OBJECT_HEADER_BYTES - 128
                        && object_span(last, inner.cfg.align_bytes) <= inner.seg_cap
                }) else {
                    eprintln!("kvlog: cannot store a key: key or object too large, or bad key");
                    rejected += 1;
                    continue;
                };
                units += 1;
                st.storing.insert(ident);
                let p = sizes.len();
                let (base, slot) = inner.target(&mut st, &info, &ident, sizes[0], p);
                let n = inner.slots.len();
                let group = (p > 1).then(|| {
                    Arc::new(Pieces {
                        key: key.clone(),
                        length,
                        st: Mutex::new((p, vec![None; p])),
                        devs: Mutex::new((
                            (0..p)
                                .map(|i| inner.perm[(base + (slot + i) % inner.width) % n])
                                .collect(),
                            false,
                        )),
                    })
                });
                let mut start = 0;
                for (i, size) in sizes.into_iter().enumerate() {
                    plans.push(Plan {
                        key: if p > 1 {
                            piece_key(key, i, p, inner.gen).into()
                        } else {
                            key.clone()
                        },
                        ident,
                        length: size,
                        base,
                        slot: slot + i,
                        gang,
                        tried: Vec::new(),
                        ptr: buf.ptr + start,
                        seq,
                        hash: 0,
                        group: group.clone(),
                        index: i,
                        pos,
                        orphan: false,
                    });
                    start += size as usize;
                }
            }
            if !plans.is_empty() {
                let ids = plans.iter().map(|p| p.ident).collect();
                st.inflight.insert(id, (seq, ids));
            }
        }
        if units < plans.len() {
            inner.mark_pieces();
        }
        let task = Task::new(id, units, 0, true);
        if rejected > 0 {
            // No partial store: any object not written fails the task.
            lock(&task.st).ok = false;
        }
        if plans.is_empty() {
            inner.finish_store(&task);
            return;
        }
        inner.hash_then_write(&task, inner.group_runs(plans));
    }

    pub fn pop_store_results(&self) -> Vec<(u64, bool, u64)> {
        std::mem::take(&mut lock(&self.inner.st).store_results)
    }

    pub fn pop_load_results(&self) -> Vec<(u64, Vec<bool>)> {
        std::mem::take(&mut lock(&self.inner.st).load_results)
    }

    pub fn pop_events(&self) -> Vec<Event> {
        std::mem::take(&mut lock(&self.inner.st).events)
    }

    /// Lock present keys and record PSP chain hints for missing ones.
    pub fn lookup_and_lock(&self, keys: &[Key]) -> (u64, Vec<bool>) {
        let inner = &self.inner;
        let id = inner.next_task.fetch_add(1, Ordering::SeqCst);
        let idents: Vec<Ident> = keys.iter().map(|k| identity_hash(k)).collect();
        let mut bitmap = vec![false; keys.len()];
        let mut st = lock(&inner.st);
        for (i, ident) in idents.iter().enumerate() {
            if let Some(e) = st.index.get_mut(ident) {
                e.locks += 1;
                bitmap[i] = true;
            }
        }
        if inner.cfg.placement == Placement::Psp {
            inner.record_hints(&mut st, keys, &idents);
        }
        (id, bitmap)
    }

    pub fn unlock(&self, keys: &[Key]) {
        let mut st = lock(&self.inner.st);
        for k in keys {
            if let Some(e) = st.index.get_mut(&identity_hash(k)) {
                e.locks = e.locks.saturating_sub(1);
            }
        }
    }

    pub fn touch(&self, keys: &[Key]) {
        let now = Instant::now();
        let mut st = lock(&self.inner.st);
        let mut touched = Vec::new();
        for k in keys {
            if let Some(e) = st.index.get_mut(&identity_hash(k)) {
                e.hits += 1;
                e.last_hit = Some(now);
                touched.push(e.key.clone());
            }
        }
        if !touched.is_empty() {
            st.events.push(Event {
                kind: EventKind::Accessed,
                keys: touched,
                sizes: Vec::new(),
                task: None,
            });
        }
    }

    /// Queue load `id` (from `new_task_id`). Results: `pop_load_results`.
    ///
    /// # Safety
    /// Each `bufs[i]` must stay valid for unaliased writes until this
    /// task's result has been popped.
    pub unsafe fn submit_load(&self, id: u64, keys: Vec<Key>, bufs: Vec<Buf>) {
        let inner = &self.inner;
        let n = keys.len();
        let Some(_submitting) = inner.enter() else {
            // Closing: as in `submit_store`.
            lock(&inner.st).load_results.push((id, vec![false; n]));
            inner.cv.notify_all();
            return;
        };
        let mut reads = Vec::new();
        let mut units = 0;
        // Chain position (the key's index within its row) and identity,
        // computed before taking the engine lock.
        let mut pos: HashMap<(u64, u64, &str, &str), usize> = HashMap::new();
        let found: Vec<(usize, Ident)> = keys
            .iter()
            .map(|key| {
                let row = parse_key(key)
                    .map(|k| (k.kv_rank, k.group, k.model, k.salt))
                    .unwrap_or_default();
                let j = pos.entry(row).or_insert(0);
                *j += 1;
                (*j - 1, identity_hash(key))
            })
            .collect();
        {
            let st = lock(&inner.st);
            for (i, (buf, &(jj, ident))) in bufs.iter().zip(&found).enumerate() {
                let Some(e) = st.index.get(&ident) else {
                    continue;
                };
                if (buf.len as u64) < e.length {
                    continue;
                }
                units += 1;
                // A split object reads every piece into its offset of the
                // buffer; `agg` counts them down to one result.
                let agg = (!e.pieces.is_empty())
                    .then(|| Arc::new(Mutex::new((e.pieces.len(), true, e.length))));
                let mut start = 0;
                let spots = e.spots();
                let p = spots.len();
                for (pi, (dev, seg, off, length, epoch)) in spots.into_iter().enumerate() {
                    // Pinned while indexed: its segment is not released
                    // (and reused) until this read is back (`ReadOp::done`).
                    if let Some(d) = &inner.slots[dev].dev {
                        d.pin(seg);
                    }
                    reads.push(Read {
                        dev,
                        seg,
                        off,
                        j: jj,
                        i,
                        key: e.key.clone(),
                        ident,
                        ptr: buf.ptr + start,
                        length,
                        verify: !e.verified,
                        epoch,
                        agg: agg.clone(),
                        // The header the read must find (see ReadItem).
                        check: (epoch, e.seq, pi, p),
                    });
                    start += length as usize;
                }
            }
        }
        let task = Task::new(id, units, n, false);
        if reads.is_empty() {
            inner.finish_load(&task, Vec::new());
            return;
        }
        let loaded = Arc::new(Mutex::new(Vec::new()));
        for run in inner.read_runs(reads) {
            let slot = run[0].dev;
            let nbytes: u64 = run
                .iter()
                .map(|r| object_span(r.length, inner.cfg.align_bytes))
                .sum();
            let count = run.len();
            let op = Box::new(ReadOp {
                inner: inner.clone(),
                task: task.clone(),
                loaded: loaded.clone(),
                run,
                io_failed: None,
            });
            match &inner.slots[slot].dev {
                Some(d) => d.submit(op, nbytes, count, true),
                None => done_safely(op, count, &inner.slots[slot].path),
            }
        }
    }

    /// One reclaim pass with the given watermarks (default: configured);
    /// whether it freed a segment. A test seam (Python `_reclaim_once`).
    pub fn reclaim_once(&self, low: Option<f64>, high: Option<f64>) -> bool {
        let c = &self.inner.cfg;
        self.inner.reclaim_pass(
            low.unwrap_or(c.reclaim_low_watermark),
            high.unwrap_or(c.reclaim_high_watermark),
        )
    }

    /// Forget `keys` durably: tombstones on every healthy device, then the
    /// entries are announced dropped. Blocks; gives up silently (the
    /// controller may retry) as the Python adapter does.
    pub fn delete(&self, keys: &[Key]) {
        // Closing: the devices are stopping and the eventfds may be gone.
        if let Some(_submitting) = self.inner.enter() {
            self.inner.delete(keys)
        }
    }

    /// `(bytes used, capacity, bytes per cache salt > 0)`.
    pub fn usage(&self) -> (u64, u64, Vec<(String, u64)>) {
        let st = lock(&self.inner.st);
        let salts = st
            .bytes_by_salt
            .iter()
            .filter(|(_, v)| **v > 0)
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        (st.bytes_used, self.inner.capacity, salts)
    }

    /// Resident `(key, size)` in index order, optionally of one model.
    pub fn list_keys(&self, model: Option<&str>) -> Vec<(Key, u64)> {
        let st = lock(&self.inner.st);
        let mut items: Vec<&Entry> = st
            .index
            .values()
            .filter(|e| model.is_none_or(|m| parse_key(&e.key).is_some_and(|k| k.model == m)))
            .collect();
        items.sort_by_key(|e| e.order);
        items.iter().map(|e| (e.key.clone(), e.length)).collect()
    }

    pub fn status(&self) -> Status {
        let inner = &self.inner;
        let (stats, objects, chain_hints, bytes_used) = {
            let st = lock(&inner.st);
            (
                st.stats.clone(),
                st.index.len(),
                st.hints.map.len(),
                st.bytes_used,
            )
        };
        let devices: Vec<DeviceStatus> = inner
            .slots
            .iter()
            .map(|s| match &s.dev {
                Some(d) => {
                    let (r, w) = d.queued();
                    DeviceStatus {
                        path: s.path.clone(),
                        failed: d.failed(),
                        free_fraction: (d.free_fraction() * 1e4).round() / 1e4,
                        queued_reads: r,
                        queued_writes: w,
                        bytes_written: d.bytes_written.load(Ordering::Relaxed),
                        bytes_read: d.bytes_read.load(Ordering::Relaxed),
                    }
                }
                None => DeviceStatus {
                    path: s.path.clone(),
                    failed: true,
                    free_fraction: 0.0,
                    queued_reads: 0,
                    queued_writes: 0,
                    bytes_written: 0,
                    bytes_read: 0,
                },
            })
            .collect();
        Status {
            is_healthy: devices.iter().any(|d| !d.failed),
            placement: match inner.cfg.placement {
                Placement::Psp => "psp",
                Placement::Hash => "hash",
            },
            stripe_width: inner.width,
            objects,
            chain_hints,
            bytes_used,
            capacity_bytes: inner.capacity,
            stats,
            devices,
        }
    }

    /// Stop the reclaimer and workers, fail pending ops, write the clean
    /// markers. Idempotent.
    pub fn close(&self) {
        self.stop(true);
    }

    /// Stop the reclaimer and every device; only `close` marks clean.
    /// Every task accepted before is completed and notified on return.
    fn stop(&self, clean: bool) {
        let _one = lock(&self.stop_lock);
        let inner = &self.inner;
        {
            let mut g = lock(&inner.submits.0);
            g.0 = true;
            while g.1 > 0 {
                g = inner.submits.1.wait(g).unwrap_or_else(|e| e.into_inner());
            }
        }
        inner.stopping.store(true, Ordering::SeqCst);
        inner.wake_reclaimer();
        if let Some(t) = lock(&self.reclaimer).take() {
            let _ = t.join();
        }
        // Close the hasher pool: queued jobs fail their runs (`hash_one`)
        // and no payload is read once `stop` returns.
        drop(lock(&inner.hash_tx).take());
        for t in lock(&self.hashers).drain(..) {
            let _ = t.join();
        }
        for s in &inner.slots {
            if let Some(d) = &s.dev {
                if clean {
                    d.close();
                } else {
                    d.shutdown();
                }
            }
        }
    }
}

impl Drop for Engine {
    /// A drop without `close` is a crash: never write the clean marker.
    fn drop(&mut self) {
        self.stop(false);
    }
}

impl Inner {
    /// Count a submit in, or `None` once closing started.
    fn enter(&self) -> Option<Submitting<'_>> {
        let mut g = lock(&self.submits.0);
        if g.0 {
            return None;
        }
        g.1 += 1;
        Some(Submitting(self))
    }

    fn new_seq(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn wake_reclaimer(&self) {
        *lock(&self.wake.0) = true;
        self.wake.1.notify_all();
    }

    fn recover(&mut self) {
        let scans: Vec<Option<(u64, crate::device::ScanSegments)>> = std::thread::scope(|sc| {
            let handles: Vec<_> = self
                .slots
                .iter()
                .map(|s| s.dev.as_ref().map(|d| sc.spawn(move || d.scan())))
                .collect();
            handles
                .into_iter()
                .zip(&self.slots)
                .map(|(h, s)| {
                    let r = h?.join();
                    match r {
                        Ok(Ok(found)) => Some(found),
                        other => {
                            let why = match other {
                                Ok(Err(e)) => e.to_string(),
                                _ => "panic".into(),
                            };
                            eprintln!("kvlog: cannot scan {}, marking it failed: {why}", s.path);
                            // Python closes it (writing the clean marker);
                            // a partial scan must not mark it clean.
                            if let Some(d) = &s.dev {
                                d.shutdown();
                            }
                            None
                        }
                    }
                })
                .collect()
        });
        for (slot, found) in self.slots.iter_mut().zip(&scans) {
            if found.is_none() {
                slot.dev = None;
            }
        }
        let mut st = State {
            seg_objects: self
                .slots
                .iter()
                .map(|s| {
                    let n = s.dev.as_ref().map_or(0, |d| d.num_segments);
                    vec![HashSet::new(); n]
                })
                .collect(),
            ..Default::default()
        };
        // Newest record wins per identity, an object or a tombstone. The
        // pieces of a split object share its identity and seq: keep every
        // record of the newest seq, with its piece suffix (v5 devices only).
        type Rec = (
            usize,
            usize,
            u64,
            u64,
            crate::format::RecordHeader,
            Option<(usize, usize, u64)>,
        );
        let mut best: HashMap<Ident, (u64, Vec<Rec>)> = HashMap::new();
        let mut order: Vec<Ident> = Vec::new();
        let mut clock = 0;
        for (slot, found) in scans.into_iter().enumerate() {
            let Some((max_clock, segments)) = found else {
                continue;
            };
            clock = clock.max(max_clock);
            let v5 = self.slots[slot]
                .dev
                .as_ref()
                .is_some_and(|d| d.has_pieces());
            for (seg, epoch, records) in segments {
                for (off, h) in records {
                    let piece = (v5 && !h.is_delete)
                        .then(|| split_piece_key(&h.storage_key, &h.ident))
                        .flatten()
                        .map(|(_, i, p, gen)| (i, p, gen));
                    let (ident, seq) = (h.ident, h.seq);
                    let rec = (slot, seg, epoch, off, h, piece);
                    match best.get_mut(&ident) {
                        Some(prev) if prev.0 > seq => {}
                        Some(prev) if prev.0 == seq => prev.1.push(rec),
                        prev => {
                            if prev.is_none() {
                                order.push(ident);
                            }
                            best.insert(ident, (seq, vec![rec]));
                        }
                    }
                }
            }
        }
        self.clock.store(clock, Ordering::SeqCst);
        let mut broken: Gone = Vec::new();
        // Gang -> newest gang-drop tombstone winning for one of its members.
        let mut dropped_gangs: HashMap<u64, u64> = HashMap::new();
        for ident in order {
            let (seq, recs) = best.remove(&ident).expect("ordered ident");
            let (slot, seg, epoch, off, h, piece) = &recs[0];
            if h.is_delete {
                if h.gang != 0 {
                    let t = dropped_gangs.entry(h.gang).or_default();
                    *t = (*t).max(seq);
                }
                continue;
            }
            let skey = piece
                .and(split_piece_key(&h.storage_key, &h.ident))
                .map_or(&h.storage_key[..], |x| x.0);
            let key: Key = skey.into();
            if parse_key(&key).is_none() {
                continue;
            }
            let mut pieces = Vec::new();
            if piece.is_some() {
                match piece_set(&recs) {
                    Some(spots) => pieces = spots,
                    None => {
                        // Not every piece of one write of this version is
                        // present, on distinct devices: never served, and
                        // its gang goes with it (below). Its tombstone goes
                        // to a device holding a piece.
                        let devs = recs.iter().filter(|r| r.5.is_some()).map(|r| r.0).collect();
                        broken.push((ident, *slot, usize::MAX, h.gang, 0, devs));
                        continue;
                    }
                }
            }
            let (dev, seg, off, _, epoch) =
                pieces
                    .first()
                    .copied()
                    .unwrap_or((*slot, *seg, *off, h.payload_len, *epoch));
            st.next_order += 1;
            let e = Entry {
                key,
                dev,
                seg,
                off,
                length: if pieces.is_empty() {
                    h.payload_len
                } else {
                    pieces.iter().map(|s| s.3).sum()
                },
                gang: h.gang,
                epoch,
                seq,
                locks: 0,
                hits: 0,
                last_hit: None,
                verified: false,
                order: st.next_order,
                // A whole object with copies of one seq in several places
                // (a write retried after its device failed): the others
                // need a gang drop's tombstone (`Entry::orphan`).
                orphan: pieces.is_empty() && recs.len() > 1,
                pieces,
            };
            for (d, g, ..) in e.spots() {
                st.seg_objects[d][g].insert(ident);
            }
            st.gangs.entry(h.gang).or_default().insert(ident);
            st.index.insert(ident, e);
        }
        // The gang check: a gang one of whose members a gang drop
        // tombstoned after another member was stored lost that member while
        // the other's tombstone never landed (a crash between devices, no
        // space, a failed device that came back). Drop the rest too.
        let stale: Vec<Ident> = dropped_gangs
            .iter()
            .flat_map(|(g, &t)| {
                let index = &st.index;
                st.gangs
                    .get(g)
                    .into_iter()
                    .flatten()
                    .filter(move |m| index[*m].seq < t)
                    .copied()
            })
            .collect();
        let mut gone = broken;
        if !gone.is_empty() || !stale.is_empty() {
            // Drop the gang of each partial object and each stale gang as a
            // gang drop does, and tombstone it with its members, so the
            // members cannot come back without it once its leftover pieces
            // are reclaimed.
            let mut members: Vec<Ident> = gone
                .iter()
                .flat_map(|g| st.gangs.get(&g.3).into_iter().flatten().copied())
                .collect();
            members.extend(stale);
            Self::drop_locked(&mut st, members, true, None, Some(&mut gone));
            self.stamp(&mut gone, 0);
        }
        // No listener exists yet: this seeds the usage only; the shell
        // replays `list_keys` to each listener it registers.
        let (keys, sizes): (Vec<Key>, Vec<u64>) =
            st.index.values().map(|e| (e.key.clone(), e.length)).unzip();
        st.charge(&keys, &sizes);
        *self.st.get_mut().unwrap_or_else(|e| e.into_inner()) = st;
        if !gone.is_empty() {
            self.tombstone_drops(gone, None);
        }
    }

    /// `(base, window slot)` of an object; the device is
    /// `perm[(base + slot) % n]`. Piece `i` of `p` of rank `r` is virtual
    /// rank `r * p + i` of `ranks * p`: the slot is piece 0's, piece `i`
    /// takes `slot + i`, and `length` is a piece's. Called with `st` held.
    fn target(
        &self,
        st: &mut State,
        info: &KeyInfo<'_>,
        ident: &Ident,
        length: u64,
        p: usize,
    ) -> (usize, usize) {
        #[cfg(test)]
        if let Some(t) = *lock(&self.force_target) {
            return t;
        }
        let n = self.slots.len();
        let w = self.width;
        if self.cfg.placement == Placement::Hash {
            let h = u64::from_le_bytes(ident[..8].try_into().unwrap());
            return ((h % n as u64) as usize, 0);
        }
        let u_max = self
            .cfg
            .stripe_unit_target_bytes
            .div_ceil(length.max(1))
            .max(1) as usize;
        if let Some(h) = st.hints.pop(ident) {
            if h.made.elapsed().as_secs_f64() <= self.cfg.chain_hint_ttl_sec {
                st.stats.hint_hits += 1;
                return (
                    h.base,
                    stripe_slot(h.rank * p, h.ranks * p, h.pos, u_max, w),
                );
            }
        }
        // No lookup told us the chain position: hash the chunk so all of
        // its ranks agree, and put each rank on its own device.
        st.stats.hint_misses += 1;
        (
            (xxh3_64(&info.chunk_hash) % n as u64) as usize,
            (info.kv_rank & 0xFF) as usize * p % w,
        )
    }

    /// Remember chain position and base for keys the store will bring.
    /// One row per (object group, kv rank), each in chunk order.
    fn record_hints(&self, st: &mut State, keys: &[Key], idents: &[Ident]) {
        let n = self.slots.len();
        let w = self.width;
        type ChainKey<'a> = (&'a str, u64, u64, &'a str);
        let infos: Vec<Option<KeyInfo<'_>>> = keys.iter().map(|k| parse_key(k)).collect();
        let mut chain_ids: HashMap<ChainKey<'_>, usize> = HashMap::new();
        let mut chains: Vec<(u64, BTreeMap<u64, Vec<usize>>)> = Vec::new();
        for (i, info) in infos.iter().enumerate() {
            let Some(k) = info else { continue };
            let world = world_size(k.kv_rank);
            let id = *chain_ids
                .entry((k.model, world, k.group, k.salt))
                .or_insert_with(|| {
                    chains.push((world, BTreeMap::new()));
                    chains.len() - 1
                });
            chains[id].1.entry(k.kv_rank).or_default().push(i);
        }
        // No `now + ttl`: any ttl, however large, cannot overflow `Instant`.
        let made = Instant::now();
        for (ranks, rows) in chains {
            let ranks = ranks as usize;
            let ordered: Vec<&Vec<usize>> = rows.values().collect();
            if ordered.len() != ranks || w < ranks {
                // A suffix lookup or a window narrower than one TP group
                // cannot infer chain positions: hash placement instead.
                st.stats.psp_fallbacks += 1;
                continue;
            }
            let mut base = None;
            'find: for (rank, row) in ordered.iter().enumerate() {
                for (pos, &i) in row.iter().enumerate() {
                    let Some(e) = st.index.get(&idents[i]) else {
                        continue;
                    };
                    // Piece 0 is virtual rank `rank * pieces` (see `target`).
                    let spots = e.spots();
                    // Python divides by entry.length unguarded; max(1)
                    // avoids its ZeroDivisionError on an empty object.
                    let u_max = self
                        .cfg
                        .stripe_unit_target_bytes
                        .div_ceil(spots[0].3.max(1))
                        .max(1);
                    let p = self.slot_pos[e.dev] as i64;
                    let k = spots.len();
                    let s = stripe_slot(rank * k, ranks * k, pos, u_max as usize, w) as i64;
                    base = Some((p - s).rem_euclid(n as i64) as usize);
                    break 'find;
                }
            }
            let base = base.unwrap_or_else(|| {
                let first = infos[ordered[0][0]].as_ref().expect("parsed key");
                (xxh3_64(&first.chunk_hash) % n as u64) as usize
            });
            for (rank, row) in ordered.iter().enumerate() {
                for (pos, &i) in row.iter().enumerate() {
                    if st.index.contains_key(&idents[i]) {
                        continue;
                    }
                    st.hints.insert(
                        idents[i],
                        Hint {
                            base,
                            pos,
                            ranks,
                            rank,
                            made,
                        },
                    );
                }
            }
        }
        st.hints.trim(self.cfg.chain_hint_max);
    }

    /// Group consecutive objects bound for the same device into runs.
    fn group_runs(&self, plans: Vec<Plan>) -> Vec<(usize, Vec<Plan>)> {
        let n = self.slots.len();
        let target_of = |p: &Plan| self.perm[(p.base + p.slot % self.width) % n];
        // Pieces of consecutive chunks go to the same devices: order them by
        // device (stably, so in chunk order) to keep each device's run long.
        let (mut plans, mut pieces): (Vec<Plan>, Vec<Plan>) =
            plans.into_iter().partition(|p| p.group.is_none());
        pieces.sort_by_key(target_of);
        plans.extend(pieces);
        let mut groups: Vec<(usize, Vec<Plan>)> = Vec::new();
        let mut run_bytes = 0;
        for p in plans {
            let target = target_of(&p);
            let span = object_span(p.length, self.cfg.align_bytes);
            match groups.last_mut() {
                Some((t, members))
                    if *t == target
                        && members.len() < MAX_RUN_OBJECTS
                        && run_bytes + span <= self.run_cap =>
                {
                    members.push(p);
                    run_bytes += span;
                }
                _ => {
                    groups.push((target, vec![p]));
                    run_bytes = span;
                }
            }
        }
        groups
    }

    /// Queue one run on device `slot`. Space is allocated when a worker
    /// starts the write, so a slow queue holds no reserved space.
    fn submit_write(self: &Arc<Self>, task: &Arc<Task>, slot: usize, members: Vec<Plan>) {
        self.queue_write(self.write_op(task, slot, members));
    }

    fn write_op(
        self: &Arc<Self>,
        task: &Arc<Task>,
        slot: usize,
        members: Vec<Plan>,
    ) -> Box<WriteOp> {
        let spans: Vec<u64> = members
            .iter()
            .map(|p| object_span(p.length, self.cfg.align_bytes))
            .collect();
        Box::new(WriteOp {
            inner: self.clone(),
            task: task.clone(),
            slot,
            members,
            spans,
            placed: None,
            unplaced: false,
            ticket: {
                let mut o = lock(&self.order[slot]);
                o.next += 1;
                o.next - 1
            },
            unhashed: false,
        })
    }

    /// Queue `op` on its device once every run with an earlier ticket is
    /// queued; a run whose hashes were skipped fails instead.
    fn queue_write(&self, op: Box<WriteOp>) {
        let slot = op.slot;
        let mut o = lock(&self.order[slot]);
        o.ready.insert(op.ticket, op);
        if o.releasing {
            return; // the releasing thread queues it in turn
        }
        o.releasing = true;
        loop {
            let head = o.head;
            let Some(op) = o.ready.remove(&head) else {
                o.releasing = false;
                return;
            };
            o.head += 1;
            drop(o);
            let (nbytes, count) = (op.spans.iter().sum(), op.members.len());
            match &self.slots[slot].dev {
                Some(d) if !op.unhashed => d.submit(op, nbytes, count, false),
                _ => done_safely(op, count, &self.slots[slot].path),
            }
            o = lock(&self.order[slot]);
        }
    }

    /// Hash every payload of `runs` on the hasher pool (one job per
    /// object); each run goes to its device once its last hash is set.
    /// Without a pool (closing) the jobs run here and fail their runs.
    fn hash_then_write(self: &Arc<Self>, task: &Arc<Task>, runs: Vec<(usize, Vec<Plan>)>) {
        let tx = lock(&self.hash_tx);
        for (slot, members) in runs {
            let bufs: Vec<Buf> = members
                .iter()
                .map(|p| Buf {
                    ptr: p.ptr,
                    len: p.length as usize,
                })
                .collect();
            let run = Arc::new(Mutex::new(HashRun {
                failed: false,
                left: bufs.len(),
                op: Some(self.write_op(task, slot, members)),
            }));
            for (member, buf) in bufs.into_iter().enumerate() {
                let job = HashJob {
                    run: run.clone(),
                    member,
                    buf,
                };
                let job = match tx.as_ref() {
                    Some(t) => match t.send(job) {
                        Ok(()) => continue,
                        Err(e) => e.0,
                    },
                    None => job,
                };
                hash_one(job);
            }
        }
    }

    /// Resubmit objects whose device could not take them, one by one.
    /// A piece never goes to a device a sibling piece is bound for.
    fn retry_or_shed(self: &Arc<Self>, task: &Arc<Task>, members: Vec<Plan>) {
        let mut shed = Vec::new();
        let mut objects = 0;
        for p in members {
            let mut devs = p.group.as_ref().map(|g| lock(&g.devs));
            let next = candidate_order(&self.perm, p.base, p.slot, self.width)
                .into_iter()
                .find(|s| {
                    !p.tried.contains(s)
                        && !self.slots[*s].failed()
                        && !devs.as_ref().is_some_and(|d| {
                            d.0.iter().enumerate().any(|(j, x)| j != p.index && x == s)
                        })
                });
            match (next, devs.as_mut()) {
                (Some(s), Some(d)) => d.0[p.index] = s,
                (None, Some(d)) => {
                    // One object, however many of its pieces are shed.
                    objects += u64::from(!d.1);
                    d.1 = true;
                }
                (None, None) => objects += 1,
                _ => {}
            }
            drop(devs);
            match next {
                Some(s) => self.submit_write(task, s, vec![p]),
                None => shed.push(p),
            }
        }
        if objects > 0 {
            // Every device is full or failed: drop the write, as a cache may.
            self.wake_reclaimer();
            lock(&self.st).stats.shed += objects;
        }
        let mut whole = Vec::new();
        for p in shed {
            if p.group.is_some() {
                self.piece_done(task, &p, None);
            } else {
                whole.push((false, Some(p.key), p.length, p.pos, p.ident));
            }
        }
        if !whole.is_empty() && task.finish(whole) {
            self.finish_store(task);
        }
    }

    /// Flag every device before the first piece is written; a device that
    /// cannot take the flag is failed, so no piece lands on a device an
    /// older engine would read without understanding pieces.
    fn mark_pieces(&self) {
        let mut marked = lock(&self.pieces_marked);
        if *marked {
            return;
        }
        for (slot, s) in self.slots.iter().enumerate() {
            let Some(dev) = s.dev.as_ref().filter(|d| !d.failed()) else {
                continue;
            };
            if let Err(e) = dev.mark_pieces() {
                eprintln!("kvlog: cannot flag {} for pieces: {e}", dev.path);
                self.fail_device(slot);
            }
        }
        *marked = true;
    }

    /// Record where piece `p` landed (`None`: it failed). The last piece of
    /// an object indexes all of them at once, or none, then releases the
    /// segments its pieces held and reports the object.
    fn piece_done(&self, task: &Task, p: &Plan, spot: Option<Spot>) {
        let g = p.group.as_ref().expect("a piece");
        let (outcome, spots) = {
            let mut st = lock(&self.st);
            let mut gs = lock(&g.st);
            gs.1[p.index] = spot;
            gs.0 -= 1;
            if gs.0 > 0 {
                return;
            }
            let spots: Vec<Spot> = gs.1.iter().flatten().copied().collect();
            let outcome = if spots.len() == gs.1.len() {
                self.insert_pieces(&mut st, p, g, &spots)
            } else {
                None
            };
            (outcome, spots)
        };
        for (slot, seg, ..) in &spots {
            if let Some(d) = &self.slots[*slot].dev {
                d.write_done(*seg);
            }
        }
        // 0: a duplicate; -1: a later delete covers it; None: failed.
        let done = match outcome {
            Some(1) => (true, Some(g.key.clone()), g.length, p.pos, p.ident),
            Some(0) => (true, None, g.length, p.pos, p.ident),
            _ => (false, Some(g.key.clone()), g.length, p.pos, p.ident),
        };
        if task.finish(vec![done]) {
            self.finish_store(task);
        }
    }

    /// Index a split object: 1, 0 (duplicate), -1 (deleted), None (failed).
    fn insert_pieces(&self, st: &mut State, p: &Plan, g: &Pieces, spots: &[Spot]) -> Option<i8> {
        if spots.iter().any(|s| self.slots[s.0].failed()) {
            return None;
        }
        if spots
            .iter()
            .enumerate()
            .any(|(i, s)| spots[..i].iter().any(|t| t.0 == s.0))
        {
            return None; // pieces never share a device (see retry_or_shed)
        }
        if st.index.contains_key(&p.ident) {
            return Some(0);
        }
        if st.deleted.get(&p.ident).is_some_and(|d| *d >= p.seq) {
            return Some(-1);
        }
        let (dev, seg, off, _, epoch) = spots[0];
        for s in spots {
            st.seg_objects[s.0][s.1].insert(p.ident);
        }
        st.gangs.entry(p.gang).or_default().insert(p.ident);
        st.next_order += 1;
        let order = st.next_order;
        st.index.insert(
            p.ident,
            Entry {
                key: g.key.clone(),
                dev,
                seg,
                off,
                length: g.length,
                gang: p.gang,
                epoch,
                seq: p.seq,
                locks: 0,
                hits: 0,
                last_hit: None,
                verified: true,
                order,
                pieces: spots.to_vec(),
                orphan: false,
            },
        );
        st.charge(std::slice::from_ref(&g.key), &[g.length]);
        Some(1)
    }

    /// Index a finished run's objects under one lock acquisition:
    /// 1 accepted, 0 duplicate, -1 invalidated by a later delete.
    fn insert_batch(
        &self,
        slot: usize,
        seg: usize,
        epoch: u64,
        entries: &[(&Plan, u64)],
    ) -> Vec<i8> {
        let mut st = lock(&self.st);
        let dev = self.slots[slot].dev.as_ref().expect("written device");
        if !entries.is_empty() && dev.failed() {
            // The device failed while this write was in flight.
            return vec![0; entries.len()];
        }
        let mut out = Vec::with_capacity(entries.len());
        let mut keys = Vec::new();
        let mut sizes = Vec::new();
        for (p, off) in entries {
            if st.index.contains_key(&p.ident) {
                out.push(0);
                continue;
            }
            if st.deleted.get(&p.ident).is_some_and(|d| *d >= p.seq) {
                out.push(-1);
                continue;
            }
            st.next_order += 1;
            let order = st.next_order;
            st.index.insert(
                p.ident,
                Entry {
                    key: p.key.clone(),
                    dev: slot,
                    seg,
                    off: *off,
                    length: p.length,
                    gang: p.gang,
                    epoch,
                    seq: p.seq,
                    locks: 0,
                    hits: 0,
                    last_hit: None,
                    verified: true,
                    order,
                    pieces: Vec::new(),
                    orphan: p.orphan,
                },
            );
            st.seg_objects[slot][seg].insert(p.ident);
            st.gangs.entry(p.gang).or_default().insert(p.ident);
            keys.push(p.key.clone());
            sizes.push(p.length);
            out.push(1);
        }
        // Charge the whole run once, while the entries are visible.
        st.charge(&keys, &sizes);
        out
    }

    fn finish_store(&self, task: &Task) {
        let (mut ok, mut bytes, keys, sizes, pos, idents) = {
            let mut t = lock(&task.st);
            (
                t.ok,
                t.bytes,
                std::mem::take(&mut t.keys),
                std::mem::take(&mut t.sizes),
                std::mem::take(&mut t.pos),
                t.idents.take().unwrap_or_default(),
            )
        };
        let mut st = lock(&self.st);
        let mut seq = 0;
        if let Some((s, planned)) = st.inflight.remove(&task.id) {
            seq = s;
            for i in &planned {
                st.storing.remove(i);
            }
        }
        if !st.deleted_log.is_empty() {
            st.prune_deleted();
        }
        // An object a reclaim, failure or delete dropped after it landed,
        // while the task waited for its others (e.g. one rank of a gang
        // whose other rank was still queued), is not stored: the task
        // fails, and only what is still indexed as written is announced.
        let mut kept = (Vec::new(), Vec::new(), Vec::new());
        for (((k, s), p), i) in keys.into_iter().zip(sizes).zip(pos).zip(&idents) {
            if st.index.get(i).is_some_and(|e| e.seq == seq) {
                kept.0.push(k);
                kept.1.push(s);
                kept.2.push(p);
            } else {
                ok = false;
                bytes -= s;
            }
        }
        let (keys, sizes, pos) = kept;
        let n = keys.len() as u64;
        if !keys.is_empty() {
            // Bytes were charged at insert; only the event is published.
            st.events.push(Event {
                kind: EventKind::Stored,
                keys,
                sizes,
                task: Some((task.id, pos)),
            });
        }
        st.stats.stored += n;
        if !ok {
            st.stats.store_failures += 1;
        }
        st.store_results.push((task.id, ok, bytes));
        self.cv.notify_all();
        drop(st);
        notify_fd(self.cfg.store_efd);
    }

    /// Group a task's reads into runs of objects contiguous on a device,
    /// shallowest chunk first.
    fn read_runs(&self, mut reads: Vec<Read>) -> Vec<Vec<Read>> {
        let align = self.cfg.align_bytes;
        reads.sort_by_key(|r| (r.dev, r.seg, r.off));
        let mut runs: Vec<Vec<Read>> = Vec::new();
        let mut run_bytes = 0;
        for r in reads {
            let span = object_span(r.length, align);
            if let Some(last) = runs.last_mut() {
                let p = last.last().expect("non-empty run");
                if p.dev == r.dev
                    && p.seg == r.seg
                    && p.off + object_span(p.length, align) == r.off
                    && last.len() < MAX_RUN_OBJECTS
                    && run_bytes + span <= self.run_cap
                {
                    last.push(r);
                    run_bytes += span;
                    continue;
                }
            }
            runs.push(vec![r]);
            run_bytes = span;
        }
        runs.sort_by_key(|run| run.iter().map(|r| r.j).min());
        runs
    }

    fn finish_load(&self, task: &Task, loaded: Vec<(Ident, bool)>) {
        let (ok, keys, pos, bitmap) = {
            let mut t = lock(&task.st);
            (
                t.ok,
                std::mem::take(&mut t.keys),
                std::mem::take(&mut t.pos),
                std::mem::take(&mut t.bitmap),
            )
        };
        let now = Instant::now();
        let mut st = lock(&self.st);
        for (ident, checked) in loaded {
            if let Some(e) = st.index.get_mut(&ident) {
                e.hits += 1;
                e.last_hit = Some(now);
                if checked {
                    e.verified = true;
                }
            }
        }
        st.stats.loaded += keys.len() as u64;
        if !ok {
            st.stats.load_failures += 1;
        }
        st.load_results.push((task.id, bitmap));
        if !keys.is_empty() {
            st.events.push(Event {
                kind: EventKind::Accessed,
                keys,
                sizes: Vec::new(),
                task: Some((task.id, pos)),
            });
        }
        self.cv.notify_all();
        drop(st);
        notify_fd(self.cfg.load_efd);
    }

    /// Remove unlocked entries (and, with `with_gang`, their whole chunk;
    /// a gang with any locked member is skipped and `blocked` set).
    /// Without `with_gang` the gang table is left as is, as in Python.
    /// `gone` collects `(ident, dev, seg, gang, 0, piece devices)` of every
    /// dropped entry;
    /// the caller stamps the seq (`stamp`).
    fn drop_locked(
        st: &mut State,
        idents: Vec<Ident>,
        with_gang: bool,
        mut blocked: Option<&mut bool>,
        mut gone: Option<&mut Gone>,
    ) -> Vec<(Key, u64)> {
        let mut dropped = Vec::new();
        let mut todo = idents;
        let mut seen = HashSet::new();
        while let Some(ident) = todo.pop() {
            if !seen.insert(ident) {
                continue;
            }
            let Some(e) = st.index.get(&ident) else {
                continue;
            };
            let gang = e.gang;
            if with_gang {
                let index = &st.index;
                let locked = st
                    .gangs
                    .get(&gang)
                    .is_some_and(|m| m.iter().any(|i| index.get(i).is_some_and(|x| x.locks > 0)));
                if locked {
                    if let Some(b) = blocked.as_deref_mut() {
                        *b = true;
                    }
                    continue;
                }
            } else if e.locks > 0 {
                continue;
            }
            let e = st.index.remove(&ident).expect("present entry");
            if let Some(g) = gone.as_deref_mut() {
                // A split object (or one with an orphan copy) always
                // reaches outside one segment: no `released` segment
                // matches `usize::MAX`.
                let seg = if e.pieces.is_empty() && !e.orphan {
                    e.seg
                } else {
                    usize::MAX
                };
                g.push((
                    ident,
                    e.dev,
                    seg,
                    gang,
                    0,
                    e.pieces.iter().map(|s| s.0).collect(),
                ));
            }
            for (d, g, ..) in e.spots() {
                st.seg_objects[d][g].remove(&ident);
            }
            // A single drop must still leave the gang, or the gang table keeps
            // idents that are no longer in the index.
            if let Some(members) = st.gangs.get_mut(&gang) {
                members.remove(&ident);
                if members.is_empty() {
                    st.gangs.remove(&gang);
                } else if with_gang {
                    st.stats.gang_drops += members.len() as u64;
                    todo.extend(members.iter().copied());
                }
            }
            dropped.push((e.key, e.length));
        }
        dropped
    }

    /// Uncharge dropped objects and queue their deletion event.
    fn announce_dropped(&self, dropped: Vec<(Key, u64)>) {
        if dropped.is_empty() {
            return;
        }
        let mut st = lock(&self.st);
        st.uncharge(&dropped);
        let (keys, sizes) = dropped.into_iter().unzip();
        st.events.push(Event {
            kind: EventKind::Deleted,
            keys,
            sizes,
            task: None,
        });
        drop(st);
        notify_fd(self.cfg.event_efd);
    }

    /// Forget recovered objects whose payload failed its first check, if
    /// the index still points at that exact copy.
    fn drop_unverified(&self, bad: Vec<(Ident, usize, usize, u64, u64)>) {
        let mut gone = Vec::new();
        let dropped = {
            let mut st = lock(&self.st);
            let mut idents = Vec::new();
            for (ident, slot, seg, off, epoch) in bad {
                let Some(e) = st.index.get(&ident) else {
                    continue;
                };
                if !e
                    .spots()
                    .iter()
                    .any(|s| (s.0, s.1, s.2, s.4) == (slot, seg, off, epoch))
                {
                    continue;
                }
                // The whole chunk is unusable: release every member's
                // locks so the gang goes together. (Python indexes members
                // unguarded; a stale gang member left by delete would
                // raise there. It is skipped here.)
                let members: Vec<Ident> = st
                    .gangs
                    .get(&e.gang)
                    .map(|m| m.iter().copied().collect())
                    .unwrap_or_default();
                for m in members {
                    if let Some(x) = st.index.get_mut(&m) {
                        x.locks = 0;
                    }
                }
                idents.push(ident);
            }
            let dropped = Self::drop_locked(&mut st, idents, true, None, Some(&mut gone));
            self.stamp(&mut gone, 0);
            st.stats.torn_dropped += dropped.len() as u64;
            dropped
        };
        // The torn copy included: on recovery it would come back alone.
        self.tombstone_drops(gone, None);
        self.announce_dropped(dropped);
    }

    fn check_device(&self, slot: usize) {
        let Some(d) = &self.slots[slot].dev else {
            return;
        };
        if d.failed() || d.consecutive_errors() < self.cfg.fail_threshold {
            return;
        }
        self.fail_device(slot);
    }

    fn fail_device(&self, slot: usize) {
        let Some(d) = &self.slots[slot].dev else {
            return;
        };
        if d.failed() {
            return;
        }
        eprintln!("kvlog: failing {} after repeated I/O errors", d.path);
        d.set_failed();
        let mut gone = Vec::new();
        let dropped = {
            let mut st = lock(&self.st);
            let mine: Vec<Ident> = st
                .index
                .iter()
                .filter(|(_, e)| e.spots().iter().any(|s| s.0 == slot))
                .map(|(i, _)| *i)
                .collect();
            // Release the locks of the whole gang, so the cascade drops
            // locked siblings too; a chunk never survives half present.
            let mut family: HashSet<Ident> = mine.iter().copied().collect();
            for i in &mine {
                if let Some(m) = st.gangs.get(&st.index[i].gang) {
                    family.extend(m.iter().copied());
                }
            }
            for i in family {
                if let Some(e) = st.index.get_mut(&i) {
                    e.locks = 0;
                }
            }
            let dropped = Self::drop_locked(&mut st, mine, true, None, Some(&mut gone));
            self.stamp(&mut gone, 0);
            dropped
        };
        self.tombstone_drops(gone, None);
        self.announce_dropped(dropped);
    }

    fn delete(&self, keys: &[Key]) {
        if keys.is_empty() {
            return;
        }
        // Deletes run one at a time, through their tombstone write or
        // rollback: two deletes of one gang's members must not each see
        // the other's member gone (a rollback restores a gang only whole).
        // Taken before `st`; nothing takes it while holding `st`.
        // The deadline starts before the lock, so a caller waits at most
        // `delete_wait_ms` plus its wait for the lock.
        let deadline = Instant::now() + Duration::from_millis(self.cfg.delete_wait_ms);
        let _one = lock(&self.delete_lock);
        let idents: Vec<Ident> = keys.iter().map(|k| identity_hash(k)).collect();
        let (delete_seq, active, saved, previous, dropped) = {
            let mut st = lock(&self.st);
            let delete_seq = self.new_seq();
            let targets: HashSet<Ident> = idents.iter().copied().collect();
            loop {
                let blocking = st
                    .inflight
                    .values()
                    .any(|(seq, ids)| *seq < delete_seq && !ids.is_disjoint(&targets));
                if !blocking {
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    return; // give up; the controller may retry
                }
                st = self
                    .cv
                    .wait_timeout(st, deadline - now)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
            }
            let mut active = Vec::new();
            let mut saved: Saved = Vec::new();
            for ident in &idents {
                match st.index.get(ident) {
                    Some(e) if e.locks > 0 || e.seq >= delete_seq => continue,
                    Some(e) => {
                        // Its gang now, so a rollback can tell whether
                        // reclaim took a sibling meanwhile.
                        let gang = st.gangs.get(&e.gang).into_iter().flatten().copied();
                        saved.push((*ident, e.clone(), gang.collect()));
                    }
                    None => {}
                }
                active.push(*ident);
            }
            if active.is_empty() {
                return;
            }
            let previous: Vec<(Ident, Option<u64>)> = active
                .iter()
                .map(|i| (*i, st.deleted.get(i).copied()))
                .collect();
            for i in &active {
                st.set_deleted(*i, delete_seq);
            }
            st.delete_seqs.insert(delete_seq);
            let ids = saved.iter().map(|s| s.0).collect();
            let dropped = Self::drop_locked(&mut st, ids, false, None, None);
            (delete_seq, active, saved, previous, dropped)
        };
        // Ends the delete on every return below: `deleted` forgets what no
        // insert or rollback can consult any more.
        let _end = DeleteEnd(self, delete_seq);

        let healthy: Vec<(usize, &Arc<Device>)> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.dev.as_ref().filter(|d| !d.failed()).map(|d| (i, d)))
            .collect();
        let max_per_run = ((self.cfg.segment_bytes - SEGMENT_HEADER_BYTES as u64) / TOMBSTONE_BYTES)
            .clamp(1, 4096) as usize;
        // Reserve all tombstone space first; abort before writing any if a
        // device cannot take its share.
        let mut placements = Vec::new();
        let mut ok = !healthy.is_empty();
        let next = || self.new_seq();
        'reserve: for &(slot, dev) in &healthy {
            for (ci, chunk) in active.chunks(max_per_run).enumerate() {
                let n = chunk.len() as u64;
                match dev.allocate(TOMBSTONE_BYTES * n, &next, n) {
                    Ok(Some((seg, off, epoch))) => {
                        placements.push((slot, dev, seg, off, epoch, ci, chunk))
                    }
                    Ok(None) => {
                        ok = false;
                        break 'reserve;
                    }
                    Err(_) => {
                        // An I/O error (a segment header write) counts
                        // toward the error streak, so a broken device is
                        // failed instead of failing every delete.
                        dev.note_io(true);
                        self.check_device(slot);
                        ok = false;
                        break 'reserve;
                    }
                }
            }
        }
        if !ok {
            // Fill each reservation with padding (no key, seq 0): left
            // unwritten, a clean scan would stop there and lose every
            // record after it in the segment.
            for (slot, dev, seg, off, epoch, _, chunk) in &placements {
                let pad = vec![([0u8; 16], 0, 0); chunk.len()];
                let wrote = dev.write_deletes(dev.segment_offset(*seg) + off, &pad, *epoch);
                dev.write_done(*seg);
                dev.note_io(!wrote);
                if !wrote {
                    self.check_device(*slot);
                }
            }
            self.delete_rollback(delete_seq, previous, saved);
            return;
        }
        // A chunk's delete holds once any device recorded it.
        let mut durable = vec![false; active.len().div_ceil(max_per_run)];
        let mut tombstones = 0u64;
        for (slot, dev, seg, off, epoch, ci, chunk) in placements {
            let items: Vec<(Ident, u64, u64)> = chunk.iter().map(|i| (*i, delete_seq, 0)).collect();
            let wrote = dev.write_deletes(dev.segment_offset(seg) + off, &items, epoch);
            if wrote {
                // Before write_done: reclaim must not take the segment
                // before its tombstones are listed.
                Self::note_delete_seq(dev, seg, &items);
            }
            dev.write_done(seg);
            if wrote {
                durable[ci] = true;
                tombstones += chunk.len() as u64;
            } else {
                // This device cannot record the delete; fail it. Other
                // devices' tombstones still outrank its remaining copies.
                self.fail_device(slot);
            }
        }
        let lost: HashSet<Ident> = active
            .chunks(max_per_run)
            .zip(&durable)
            .filter(|(_, d)| !**d)
            .flat_map(|(c, _)| c.iter().copied())
            .collect();
        if !lost.is_empty() {
            // Undo only the keys no device recorded; the others hold.
            self.delete_rollback(
                delete_seq,
                previous
                    .into_iter()
                    .filter(|p| lost.contains(&p.0))
                    .collect(),
                saved.into_iter().filter(|s| lost.contains(&s.0)).collect(),
            );
        }
        if !durable.contains(&true) {
            return;
        }
        {
            let mut st = lock(&self.st);
            st.stats.deleted_tombstoned += tombstones;
            st.stats.tombstone_bytes += TOMBSTONE_BYTES * tombstones;
        }
        let dropped = dropped
            .into_iter()
            .filter(|(k, _)| !lost.contains(&identity_hash(k)))
            .collect();
        self.announce_dropped(dropped);
    }

    /// Record tombstones `(ident, seq, gang)` written to `seg`; called
    /// before `write_done` of the write.
    fn note_delete_seq(dev: &Device, seg: usize, items: &[(Ident, u64, u64)]) {
        let mut ds = dev.state();
        let s = &mut ds.segments[seg];
        for &(ident, seq, gang) in items {
            // min_seq stays the oldest object record: a tombstone never
            // needs another tombstone kept for it.
            s.max_seq = s.max_seq.max(seq);
            s.delete_seq_max = s.delete_seq_max.max(seq);
            let t = s.tombstones.entry(ident).or_default();
            if seq > *t {
                *t = seq;
                if gang != 0 {
                    s.tomb_gangs.insert(ident, gang);
                } else {
                    s.tomb_gangs.remove(&ident);
                }
            }
        }
    }

    /// Give the entries `gone` gained since `from` one fresh seq. Called
    /// with the state lock held, right after the drop: a store of a
    /// dropped key that follows gets a later seq and outranks the
    /// tombstone on recovery. A drop call takes whole gangs, so one
    /// without a gang of two or more members or a split object needs no
    /// tombstone and no seq (see `tombstone_drops`).
    fn stamp(&self, gone: &mut Gone, from: usize) {
        let mut seen = HashSet::new();
        if gone[from..]
            .iter()
            .any(|g| !seen.insert(g.3) || !g.5.is_empty())
        {
            let seq = self.new_seq();
            for g in &mut gone[from..] {
                g.4 = seq;
            }
        }
    }

    /// Best-effort tombstones for the members a gang drop removed, as
    /// Python's `_tombstone_drops`: each with the seq stamped at its drop
    /// and the gang (recovery drops siblings whose own tombstone never
    /// landed). A whole object gets one only in a gang with more than one
    /// dropped member, on its own device, none for a failed device. A gang
    /// wholly in the `released` `(slot, seg)` needs none (it goes with the
    /// release); one with a member elsewhere gets a tombstone for every
    /// member, the victim's included, so a failed release or a crash
    /// before it cannot bring the victim's members back without their
    /// siblings. A split object always gets one, even alone in its gang:
    /// on the first healthy device holding one of its pieces, or else on
    /// the first healthy device. No space skips silently, a write error
    /// counts toward the error streak; both are returned (`write_tombs`).
    /// Called without the state lock.
    fn tombstone_drops(&self, gone: Gone, released: Option<(usize, usize)>) -> Tombs {
        let mut sizes: HashMap<u64, usize> = HashMap::new();
        let mut outside: HashSet<u64> = HashSet::new();
        for g in &gone {
            *sizes.entry(g.3).or_default() += 1;
            if released != Some((g.1, g.2)) {
                outside.insert(g.3);
            }
        }
        let healthy = |s: &usize| self.slots[*s].dev.as_ref().is_some_and(|d| !d.failed());
        let mut items = Vec::new();
        for (ident, slot, _seg, gang, seq, pieces) in gone {
            let to = if pieces.is_empty() {
                Some(slot).filter(|s| sizes[&gang] > 1 && outside.contains(&gang) && healthy(s))
            } else {
                pieces
                    .iter()
                    .copied()
                    .chain(0..self.slots.len())
                    .find(healthy)
            };
            if let Some(to) = to {
                items.push((to, ident, seq, gang));
            }
        }
        self.write_tombs(items)
    }

    /// Write gang tombstones, each to its device, in runs; return those
    /// that got no space or a write error, less those of a gang one of
    /// whose tombstones landed (recovery's gang rule needs one). A failed
    /// device's need none.
    fn write_tombs(&self, items: Tombs) -> Tombs {
        let mut landed = HashSet::new();
        let mut by_dev: BTreeMap<usize, Vec<(Ident, u64, u64)>> = BTreeMap::new();
        for (slot, ident, seq, gang) in items {
            by_dev.entry(slot).or_default().push((ident, seq, gang));
        }
        let per_run = ((self.cfg.segment_bytes - SEGMENT_HEADER_BYTES as u64) / TOMBSTONE_BYTES)
            .clamp(1, 4096) as usize;
        let next = || self.new_seq();
        let mut left = Vec::new();
        for (slot, mut items) in by_dev {
            let Some(dev) = self.slots[slot].dev.as_ref().filter(|d| !d.failed()) else {
                continue;
            };
            items.sort_unstable();
            let mut done = 0;
            for chunk in items.chunks(per_run) {
                let n = chunk.len() as u64;
                let (seg, off, epoch) = match dev.allocate(TOMBSTONE_BYTES * n, &next, n) {
                    Ok(Some(placed)) => placed,
                    Ok(None) => break, // full or failed: no I/O, the streak stays
                    Err(_) => {
                        dev.note_io(true);
                        self.check_device(slot);
                        break;
                    }
                };
                let wrote = dev.write_deletes(dev.segment_offset(seg) + off, chunk, epoch);
                if wrote {
                    Self::note_delete_seq(dev, seg, chunk);
                }
                dev.write_done(seg);
                dev.note_io(!wrote);
                if !wrote {
                    self.check_device(slot);
                    break;
                }
                done += chunk.len();
                landed.extend(chunk.iter().map(|t| t.2));
                let mut st = lock(&self.st);
                st.stats.gang_tombstoned += n;
                st.stats.tombstone_bytes += TOMBSTONE_BYTES * n;
            }
            left.extend(items[done..].iter().map(|&(i, s, g)| (slot, i, s, g)));
        }
        left.retain(|t| !landed.contains(&t.3));
        left
    }

    /// Keep on victim `seg` the tombstones of `left` (gangs none of whose
    /// tombstones landed) whose gang reaches outside it (`outside`):
    /// released without one, such a gang's other members could come back
    /// alone. Whether it owes any.
    fn owe(dev: &Device, seg: usize, left: Tombs, outside: &HashSet<u64>) -> bool {
        let mut ds = dev.state();
        let owed = &mut ds.segments[seg].owed;
        owed.extend(left.into_iter().filter(|t| outside.contains(&t.3)));
        !owed.is_empty()
    }

    /// Gangs of `gone` with a member outside segment `victim`.
    fn outside_gangs(gone: &Gone, victim: (usize, usize)) -> HashSet<u64> {
        gone.iter()
            .filter(|g| (g.1, g.2) != victim)
            .map(|g| g.3)
            .collect()
    }

    /// Undo a failed delete. A key a newer delete (`deleted` above
    /// `delete_seq`) covers stays deleted. An entry that cannot be put back
    /// (a newer delete covers it, a segment of it was released, is being
    /// released or is on a failed device) is announced deleted and
    /// uncharged, as the delete would have done; one a newer store replaced
    /// meanwhile is only uncharged (that store charged its own copy).
    fn delete_rollback(&self, delete_seq: u64, previous: Vec<(Ident, Option<u64>)>, saved: Saved) {
        let mut dropped = Vec::new();
        let mut st = lock(&self.st);
        for (ident, old) in previous {
            if st.deleted.get(&ident) != Some(&delete_seq) {
                continue;
            }
            match old {
                Some(v) => st.set_deleted(ident, v),
                None => {
                    st.deleted.remove(&ident);
                }
            };
        }
        st.stats.delete_io_errors += 1;
        let mut replaced = Vec::new();
        let mut back = Vec::new();
        for (ident, e, gang) in saved {
            if st.index.contains_key(&ident) {
                replaced.push((e.key, e.length));
                continue;
            }
            let spots = e.spots();
            let intact = !st.deleted.get(&ident).is_some_and(|d| *d >= delete_seq)
                && spots.iter().all(|&(d, g, _, _, epoch)| {
                    self.slots[d]
                        .dev
                        .as_ref()
                        .filter(|d| !d.failed())
                        .is_some_and(|dev| {
                            let ds = dev.state();
                            let s = &ds.segments[g];
                            s.epoch == epoch && s.state != SegState::Free && !s.reclaiming
                        })
                });
            if intact {
                back.push((ident, e, gang));
            } else {
                dropped.push((e.key, e.length));
            }
        }
        // A gang goes back only whole: a member that is neither indexed nor
        // going back with it (reclaim or a failure dropped it meanwhile)
        // would leave half a gang.
        let going: HashSet<Ident> = back.iter().map(|b| b.0).collect();
        for (ident, mut e, gang) in back {
            if !gang
                .iter()
                .all(|m| going.contains(m) || st.index.contains_key(m))
            {
                dropped.push((e.key, e.length));
                continue;
            }
            for (d, g, ..) in e.spots() {
                st.seg_objects[d][g].insert(ident);
            }
            st.gangs.entry(e.gang).or_default().insert(ident);
            st.next_order += 1;
            e.order = st.next_order;
            st.index.insert(ident, e);
        }
        st.uncharge(&replaced);
        drop(st);
        self.announce_dropped(dropped);
    }

    fn reclaim_loop(self: &Arc<Self>) {
        while !self.stopping.load(Ordering::SeqCst) {
            {
                let (m, cv) = &self.wake;
                let g = lock(m);
                let mut g = if *g {
                    g
                } else {
                    cv.wait_timeout(g, Duration::from_millis(50))
                        .unwrap_or_else(|e| e.into_inner())
                        .0
                };
                *g = false;
            }
            let (low, high) = (
                self.cfg.reclaim_low_watermark,
                self.cfg.reclaim_high_watermark,
            );
            if catch_unwind(AssertUnwindSafe(|| self.reclaim_pass(low, high))).is_err() {
                eprintln!("kvlog: reclaim pass panicked");
            }
        }
    }

    /// One reclaim pass over every device (Python's `_reclaim_once`);
    /// whether it freed a segment.
    fn reclaim_pass(&self, low: f64, high: f64) -> bool {
        let _one = lock(&self.reclaim_lock);
        let mut freed = false;
        for (slot, s) in self.slots.iter().enumerate() {
            let Some(dev) = &s.dev else { continue };
            if dev.failed() || dev.free_fraction() >= low {
                continue;
            }
            // Each segment at most once per pass, so the pass is bounded.
            let mut busy = HashSet::new();
            while !self.stopping.load(Ordering::SeqCst) && dev.free_fraction() < high {
                let Some(seg) = dev.oldest_sealed(&busy) else {
                    break;
                };
                busy.insert(seg);
                if !self.carry_gains_space(slot, seg) {
                    // Its needed tombstones fill it: a carry would take all
                    // the space its release frees, on every pass, until the
                    // older record that pins them goes.
                    continue;
                }
                let free = dev.state().free.len();
                let carried = lock(&self.st).stats.tombstones_carried;
                if !self.reclaim_segment(slot, seg) {
                    continue;
                }
                freed = true;
                // The carried tombstones took the space the release gave
                // back. While an older record elsewhere pins them, more
                // victims would only cycle them: yield to other devices.
                if lock(&self.st).stats.tombstones_carried > carried
                    && dev.state().free.len() <= free
                {
                    break;
                }
            }
        }
        freed
    }

    /// Whether reclaiming `seg` frees more than its carry would take.
    fn carry_gains_space(&self, slot: usize, seg: usize) -> bool {
        let dev = self.slots[slot].dev.as_ref().expect("reclaimed device");
        if dev.state().segments[seg].carried {
            return true;
        }
        let needed = self.needed_tombstones(slot, seg).len() as u64 * TOMBSTONE_BYTES;
        let used = dev.state().segments[seg].write_off - SEGMENT_HEADER_BYTES as u64;
        needed == 0 || needed < used
    }

    /// Tombstones of `seg` that erasing it would lose, oldest first (as
    /// Python's `_needed_tombstones`): one is needed while an object record
    /// older than it exists in any other segment, on any device (a
    /// runtime-failed device's media included).
    /// Each comes as `(ident, seq, gang)`.
    fn needed_tombstones(&self, target: usize, seg: usize) -> Vec<(Ident, u64, u64)> {
        let Some(dev) = &self.slots[target].dev else {
            return Vec::new();
        };
        let _st = lock(&self.st);
        if dev.state().segments[seg].tombstones.is_empty() {
            return Vec::new();
        }
        let mut floor = 0;
        for (i, s) in self.slots.iter().enumerate() {
            let Some(d) = &s.dev else { continue };
            let ds = d.state();
            for (j, state) in ds.segments.iter().enumerate() {
                if (i == target && j == seg) || state.state == SegState::Free || state.min_seq == 0
                {
                    continue;
                }
                if floor == 0 || state.min_seq < floor {
                    floor = state.min_seq;
                }
            }
        }
        if floor == 0 {
            return Vec::new();
        }
        let ds = dev.state();
        let gangs = &ds.segments[seg].tomb_gangs;
        let mut out: Vec<(Ident, u64, u64)> = ds.segments[seg]
            .tombstones
            .iter()
            .filter(|&(_, &s)| s > floor)
            .map(|(&i, &s)| (i, s, gangs.get(&i).copied().unwrap_or(0)))
            .collect();
        out.sort_unstable_by_key(|&(i, s, _)| (s, i));
        out
    }

    /// Rewrite the needed tombstones of `seg` into the device's write
    /// segment, same ident and seq (Python's `_carry_tombstones`). `false`
    /// (keep the victim) when there is no space or a write fails; a write
    /// error counts toward the error streak. A crash midway leaves the
    /// victim intact; copies already written are harmless duplicates.
    fn carry_tombstones(&self, slot: usize, seg: usize) -> bool {
        let dev = self.slots[slot].dev.as_ref().expect("reclaimed device");
        if dev.state().segments[seg].carried {
            return true; // an earlier pass did; a sealed segment gains none
        }
        let items = self.needed_tombstones(slot, seg);
        let per_run = ((self.cfg.segment_bytes - SEGMENT_HEADER_BYTES as u64) / TOMBSTONE_BYTES)
            .clamp(1, 4096) as usize;
        let next = || self.new_seq();
        for chunk in items.chunks(per_run) {
            let n = chunk.len() as u64;
            // Never the victim: it is sealed, and allocate only fills the
            // open segment or opens a free one.
            let (to, off, epoch) = match dev.allocate(TOMBSTONE_BYTES * n, &next, n) {
                Ok(Some(placed)) => placed,
                Ok(None) => return false,
                Err(_) => {
                    dev.note_io(true);
                    self.check_device(slot);
                    return false;
                }
            };
            let wrote = dev.write_deletes(dev.segment_offset(to) + off, chunk, epoch);
            if wrote {
                Self::note_delete_seq(dev, to, chunk);
            }
            dev.write_done(to);
            dev.note_io(!wrote);
            if !wrote {
                self.check_device(slot);
                return false;
            }
            let mut st = lock(&self.st);
            st.stats.tombstones_carried += n;
            st.stats.tombstone_bytes += TOMBSTONE_BYTES * n;
        }
        dev.state().segments[seg].carried = true;
        true
    }

    /// Drop every object of `seg` (whole gangs), then release it;
    /// `false` if it must be retried.
    fn reclaim_segment(&self, slot: usize, seg: usize) -> bool {
        // Carry first: if it fails, the victim and its objects stay as is.
        if !self.carry_tombstones(slot, seg) {
            return false;
        }
        let dev = self.slots[slot].dev.as_ref().expect("reclaimed device");
        // Gang tombstones an earlier pass could not write land first.
        let owed = std::mem::take(&mut dev.state().segments[seg].owed);
        if !owed.is_empty() {
            let left = self.write_tombs(owed);
            if !left.is_empty() {
                dev.state().segments[seg].owed = left;
                return false;
            }
        }
        let deadline = Instant::now() + Duration::from_millis(self.cfg.reclaim_lock_wait_ms);
        let mut dropped_all = Vec::new();
        let mut gone = Vec::new();
        loop {
            {
                let mut st = lock(&self.st);
                let objects: Vec<Ident> = st.seg_objects[slot][seg].iter().copied().collect();
                let mut blocked = false;
                let from = gone.len();
                let dropped =
                    Self::drop_locked(&mut st, objects, true, Some(&mut blocked), Some(&mut gone));
                self.stamp(&mut gone, from);
                st.stats.reclaimed_objects += dropped.len() as u64;
                dropped_all.extend(dropped);
                if !blocked {
                    // From here to the release nothing may be put back into
                    // it (a delete rollback checks this).
                    dev.state().segments[seg].reclaiming = true;
                    break;
                }
            }
            if Instant::now() >= deadline {
                // Dropped objects are still announced; the segment stays
                // sealed for a later retry, so its own dropped records need
                // tombstones too; those that did not land are owed by it.
                let outside = Self::outside_gangs(&gone, (slot, seg));
                let left = self.tombstone_drops(gone, None);
                Self::owe(dev, seg, left, &outside);
                self.announce_dropped(dropped_all);
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        // Before the release, as in Python. A gang reaching outside the
        // victim none of whose tombstones landed keeps the victim: released,
        // its other members could come back alone.
        let outside = Self::outside_gangs(&gone, (slot, seg));
        let left = self.tombstone_drops(gone, Some((slot, seg)));
        self.announce_dropped(dropped_all);
        if Self::owe(dev, seg, left, &outside) {
            return false;
        }
        // Reads still on it (`pin`) finish before it can be reused.
        let deadline = Instant::now() + Duration::from_millis(self.cfg.reclaim_lock_wait_ms);
        while dev.pinned(seg) {
            if Instant::now() >= deadline {
                return false; // empty and sealed: a later pass releases it
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        if !dev.release(seg) {
            // A persistent invalidation failure retires the device.
            if dev.release_failures() >= self.cfg.fail_threshold {
                self.fail_device(slot);
            }
            return false;
        }
        // Its membership is already empty (every object was dropped); the
        // allocator may have reused it by now, so leave it alone.
        lock(&self.st).stats.reclaimed_segments += 1;
        true
    }
}

struct WriteOp {
    inner: Arc<Inner>,
    task: Arc<Task>,
    slot: usize,
    members: Vec<Plan>,
    spans: Vec<u64>,
    /// `(seg, epoch, offsets)` once space was allocated.
    placed: Option<(usize, u64, Vec<u64>)>,
    unplaced: bool,
    /// Its place in the device's queue order (`Inner::order`).
    ticket: u64,
    /// A hash was skipped (closing) or panicked: fail it, never write it.
    unhashed: bool,
}

impl WriteOp {
    fn dev(&self) -> &Device {
        self.inner.slots[self.slot]
            .dev
            .as_ref()
            .expect("queued on a device")
    }
}

// SAFETY: the RunIo from `start` points only at buffers this op owns
// (or that outlive it) and does not touch until `finish`.
unsafe impl Op for WriteOp {
    fn start(&mut self) -> Result<RunIo, OpResult> {
        let n = self.members.len();
        let dev = self.inner.slots[self.slot]
            .dev
            .as_ref()
            .expect("queued on a device");
        let total = self.spans.iter().sum();
        let inner = &self.inner;
        let next = || inner.new_seq();
        let (seg, off, epoch) = match dev.allocate(total, &next, 0) {
            Ok(Some(p)) => p,
            Ok(None) => {
                // Full or failed: no I/O was attempted.
                self.unplaced = true;
                return Err((vec![false; n], None));
            }
            Err(e) => {
                eprintln!("kvlog: allocate failed on {}: {e}", dev.path);
                return Err((vec![false; n], Some(true)));
            }
        };
        {
            // Count every record from its reservation on, indexed or not
            // (a duplicate, a rejected or a failed copy can still be read
            // back by recovery): the carry floor must see it.
            let mut ds = dev.state();
            let s = &mut ds.segments[seg];
            for p in &self.members {
                if s.min_seq == 0 || p.seq < s.min_seq {
                    s.min_seq = p.seq;
                }
                s.max_seq = s.max_seq.max(p.seq);
            }
        }
        let mut offsets = Vec::with_capacity(n);
        let mut o = off;
        for s in &self.spans {
            offsets.push(o);
            o += s;
        }
        self.placed = Some((seg, epoch, offsets));
        let items: Vec<WriteItem<'_>> = self
            .members
            .iter()
            .map(|p| WriteItem {
                // SAFETY: `submit_store` keeps each payload valid until the
                // task's result is popped, which is after this op is done.
                payload: unsafe { payload(p.ptr, p.length as usize) },
                payload_hash: p.hash,
                ident: p.ident,
                gang: p.gang,
                storage_key: &p.key,
                seq: p.seq,
            })
            .collect();
        dev.prepare_write(dev.segment_offset(seg) + off, &items, epoch)
            .map_err(|e| {
                eprintln!("kvlog: write failed on {}: {e}", dev.path);
                (vec![false; n], Some(true))
            })
    }

    fn finish(&mut self, io: RunIo, res: io::Result<usize>) -> OpResult {
        let dev = self.dev();
        match dev.finish_write(&io, res) {
            Ok((r, failed)) => (r, Some(failed)),
            Err(e) => {
                eprintln!("kvlog: write failed on {}: {e}", dev.path);
                (vec![false; self.members.len()], Some(true))
            }
        }
    }

    fn done(self: Box<Self>, results: Vec<bool>) {
        let WriteOp {
            inner,
            task,
            slot,
            mut members,
            placed,
            unplaced,
            unhashed,
            ..
        } = *self;
        if placed.is_none() && (unhashed || inner.stopping.load(Ordering::SeqCst)) {
            // Closing, or a payload could not be hashed: the op never ran.
            // Fail it instead of retrying.
            let mut done = Vec::new();
            for p in members {
                if p.group.is_some() {
                    inner.piece_done(&task, &p, None);
                } else {
                    done.push((false, Some(p.key), p.length, p.pos, p.ident));
                }
            }
            if !done.is_empty() && task.finish(done) {
                inner.finish_store(&task);
            }
            return;
        }
        let Some((seg, epoch, offsets)) = placed.filter(|_| !unplaced) else {
            // Full, failed or closed device: try each object elsewhere. An
            // allocate-phase I/O error counts toward fail_threshold.
            inner.check_device(slot);
            for p in &mut members {
                p.tried.push(slot);
            }
            inner.retry_or_shed(&task, members);
            return;
        };
        let dev = inner.slots[slot].dev.as_ref().expect("written device");
        // Index before releasing the pending write: reclaim skips a segment
        // only while it still has pending writes.
        let positions: Vec<usize> = (0..members.len())
            .filter(|&i| results[i] && members[i].group.is_none())
            .collect();
        let held: Vec<usize> = (0..members.len())
            .filter(|&i| results[i] && members[i].group.is_some())
            .collect();
        let entries: Vec<(&Plan, u64)> = positions
            .iter()
            .map(|&i| (&members[i], offsets[i]))
            .collect();
        let accepted: HashMap<usize, i8> = positions
            .iter()
            .copied()
            .zip(inner.insert_batch(slot, seg, epoch, &entries))
            .collect();
        if !held.is_empty() {
            // A piece's segment stays pending until its object is indexed
            // (or given up): reclaim must not take it before.
            dev.state().segments[seg].pending_writes += held.len() as u32;
        }
        dev.write_done(seg);
        inner.check_device(slot);
        // An entry may have vanished since the insert (device failure,
        // reclaim, delete). Report only copies still at this location.
        let live: HashSet<usize> = {
            let st = lock(&inner.st);
            positions
                .iter()
                .copied()
                .filter(|i| accepted.get(i) == Some(&1))
                .filter(|&i| {
                    st.index.get(&members[i].ident).is_some_and(|e| {
                        e.dev == slot && e.seg == seg && e.off == offsets[i] && e.epoch == epoch
                    })
                })
                .collect()
        };
        let failed = dev.failed();
        let mut finished = Vec::new();
        let mut retry = Vec::new();
        // Landed pieces first, then lost ones, as the Python adapter.
        let mut pieces = Vec::new();
        let mut lost = Vec::new();
        for (i, mut p) in members.into_iter().enumerate() {
            let outcome = accepted.get(&i).copied().unwrap_or(0);
            if p.group.is_some() {
                if !results[i] {
                    lost.push((p, None));
                } else if failed {
                    dev.write_done(seg);
                    p.tried.push(slot);
                    retry.push(p);
                } else {
                    let spot = (slot, seg, offsets[i], p.length, epoch);
                    pieces.push((p, Some(spot)));
                }
            } else if !results[i] || outcome == -1 {
                // -1: a delete with a later seq covers this copy.
                finished.push((false, Some(p.key), p.length, p.pos, p.ident));
            } else if outcome == 0 && !failed {
                // A duplicate: another store of this key won.
                finished.push((true, None, p.length, p.pos, p.ident));
            } else if outcome == 1 && live.contains(&i) {
                finished.push((true, Some(p.key), p.length, p.pos, p.ident));
            } else if failed {
                // Its copy here is on the media (`Entry::orphan`).
                p.orphan = true;
                p.tried.push(slot);
                retry.push(p);
            } else {
                // Reclaim or delete dropped it after the insert.
                finished.push((false, Some(p.key), p.length, p.pos, p.ident));
            }
        }
        for (p, spot) in pieces.into_iter().chain(lost) {
            inner.piece_done(&task, &p, spot);
        }
        if !retry.is_empty() {
            inner.retry_or_shed(&task, retry);
        }
        if !finished.is_empty() && task.finish(finished) {
            inner.finish_store(&task);
        }
    }
}

struct ReadOp {
    inner: Arc<Inner>,
    task: Arc<Task>,
    loaded: Arc<Mutex<Vec<(Ident, bool)>>>,
    run: Vec<Read>,
    /// `Some` only when the read returned (an I/O error proves nothing).
    io_failed: Option<bool>,
}

impl ReadOp {
    fn dev(&self) -> &Device {
        self.inner.slots[self.run[0].dev]
            .dev
            .as_ref()
            .expect("queued on a device")
    }

    fn items(&self) -> Vec<ReadItem<'_>> {
        self.run
            .iter()
            .map(|r| ReadItem {
                // SAFETY: `submit_load` keeps each buffer valid, writable and
                // unaliased until the task's result is popped, which is
                // after this op is done; `length` <= the buffer length. The
                // kernel writes it only between `start` and `finish`, while
                // no such slice exists.
                buf: unsafe { payload_mut(r.ptr, r.length as usize) },
                ident: r.ident,
                verify: r.verify,
                check: Some(r.check),
            })
            .collect()
    }
}

// SAFETY: the RunIo from `start` points only at buffers this op owns
// (or that outlive it) and does not touch until `finish`.
unsafe impl Op for ReadOp {
    fn start(&mut self) -> Result<RunIo, OpResult> {
        let first = &self.run[0];
        let dev = self.dev();
        let at = dev.segment_offset(first.seg) + first.off;
        Ok(dev.prepare_read(at, &mut self.items()))
    }

    fn finish(&mut self, io: RunIo, res: io::Result<usize>) -> OpResult {
        let n = self.run.len();
        let dev = self.dev();
        match dev.finish_read(io, &mut self.items(), res) {
            Ok((r, failed)) => {
                self.io_failed = Some(failed);
                (r, Some(failed))
            }
            Err(e) => {
                eprintln!("kvlog: read failed on {}: {e}", dev.path);
                (vec![false; n], Some(true))
            }
        }
    }

    fn done(self: Box<Self>, results: Vec<bool>) {
        let ReadOp {
            inner,
            task,
            loaded,
            run,
            io_failed,
        } = *self;
        for r in &run {
            if let Some(d) = &inner.slots[r.dev].dev {
                d.unpin(r.seg);
            }
        }
        let slot = run[0].dev;
        let mut finished = Vec::new();
        let mut good = Vec::new();
        let mut bad = Vec::new();
        {
            let mut t = lock(&task.st);
            for (mut ok, r) in results.into_iter().zip(run) {
                if !ok && (r.verify || inner.cfg.verify_payload_on_read) && io_failed == Some(false)
                {
                    // The data came back but failed its check: torn or
                    // corrupt. An I/O error proves nothing, so keep it.
                    bad.push((r.ident, r.dev, r.seg, r.off, r.epoch));
                }
                let mut length = r.length;
                if let Some(agg) = &r.agg {
                    let mut a = lock(agg);
                    a.0 -= 1;
                    a.1 &= ok;
                    if a.0 > 0 {
                        continue; // more pieces of this object to come
                    }
                    (ok, length) = (a.1, a.2);
                }
                if ok {
                    t.bitmap[r.i] = true;
                    good.push((r.ident, r.verify));
                }
                finished.push((ok, Some(r.key), length, r.i, r.ident));
            }
        }
        lock(&loaded).extend(good);
        if !bad.is_empty() {
            inner.drop_unverified(bad);
        }
        inner.check_device(slot);
        if task.finish(finished) {
            let loaded = std::mem::take(&mut *lock(&loaded));
            inner.finish_load(&task, loaded);
        }
    }
}

#[cfg(test)]
mod tests;
