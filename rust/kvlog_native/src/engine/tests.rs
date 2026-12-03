// SPDX-License-Identifier: Apache-2.0
//! Engine cases ported from tests/kvlog/test_kvlog_adapter.py, on sparse
//! file-backed devices.

use super::*;
use crate::device::tests::{sparse_file, tmp_dir, TmpDir, SEG};
use crate::device::{AlignedBuf, FAIL_SCAN};
use crate::format::DATA_START;
use std::collections::HashMap;
use std::os::unix::fs::FileExt;
use std::path::Path;

/// Sparse device files; their directory goes with the value, also when
/// the test panics.
struct Pool {
    paths: Vec<String>,
    _dir: TmpDir,
}

impl std::ops::Deref for Pool {
    type Target = Vec<String>;
    fn deref(&self) -> &Vec<String> {
        &self.paths
    }
}

impl std::ops::DerefMut for Pool {
    fn deref_mut(&mut self) -> &mut Vec<String> {
        &mut self.paths
    }
}

fn devices(name: &str, n: usize, segments: u64) -> Pool {
    let d = tmp_dir(&format!("e_{name}"));
    Pool {
        paths: (0..n)
            .map(|i| sparse_file(&d.join(format!("dev{i}")), DATA_START + segments * SEG))
            .collect(),
        _dir: d,
    }
}

fn cfg(paths: &[String]) -> Config {
    Config {
        pool_name: "test".into(),
        devices: paths.to_vec(),
        format_if_empty: true,
        segment_bytes: SEG,
        use_odirect: false,
        io_threads_per_device: 2,
        ..Config::default()
    }
}

fn reopen(paths: &[String]) -> Engine {
    Engine::open(Config {
        format_if_empty: false,
        ..cfg(paths)
    })
    .unwrap()
}

fn key(chunk: u64, rank: u64, world: u64, group: u64) -> Key {
    let mut h = xxhash_rust::xxh3::xxh3_128(&chunk.to_be_bytes())
        .to_be_bytes()
        .to_vec();
    h.extend(xxhash_rust::xxh3::xxh3_128(&chunk.to_le_bytes()).to_be_bytes());
    let hex: String = h.iter().map(|b| format!("{b:02x}")).collect();
    let kv_rank = (world << 24) | (rank << 16) | (world << 8) | rank;
    Key::from(format!("m@{kv_rank:08x}@{group:x}@{hex}").into_bytes())
}

fn k(chunk: u64) -> Key {
    key(chunk, 0, 1, 0)
}

/// A page-aligned payload (`off` shifts it to test unaligned buffers).
struct Obj {
    buf: AlignedBuf,
    off: usize,
    len: usize,
}

impl Obj {
    fn new(len: usize, fill: u64) -> Obj {
        Obj::at(len, fill, 0)
    }

    fn at(len: usize, fill: u64, off: usize) -> Obj {
        let mut buf = AlignedBuf::new(len + off);
        for (i, b) in buf.view(len + off)[off..].iter_mut().enumerate() {
            *b = ((i as u64 + fill) % 251) as u8;
        }
        Obj { buf, off, len }
    }

    fn bytes(&mut self) -> Vec<u8> {
        self.buf.view(self.off + self.len)[self.off..].to_vec()
    }

    fn raw(&mut self) -> Buf {
        let p = self.buf.view(self.off + self.len)[self.off..].as_mut_ptr();
        Buf {
            ptr: p as usize,
            len: self.len,
        }
    }
}

fn wait<T>(e: &Engine, mut take: impl FnMut(&mut State) -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut st = lock(&e.inner.st);
    loop {
        if let Some(r) = take(&mut st) {
            return r;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the engine"
        );
        st = e
            .inner
            .cv
            .wait_timeout(st, Duration::from_millis(50))
            .unwrap()
            .0;
    }
}

fn store_result(e: &Engine, keys: &[Key], objs: &mut [Obj]) -> (bool, u64) {
    let bufs = objs.iter_mut().map(|o| o.raw()).collect();
    let id = e.new_task_id();
    // SAFETY: `objs` outlives the wait for the result below.
    unsafe { e.submit_store(id, keys.to_vec(), bufs) };
    wait(e, |st| {
        let i = st.store_results.iter().position(|r| r.0 == id)?;
        let r = st.store_results.remove(i);
        Some((r.1, r.2))
    })
}

fn store(e: &Engine, keys: &[Key], objs: &mut [Obj]) {
    assert!(store_result(e, keys, objs).0, "store failed");
}

fn lookup(e: &Engine, keys: &[Key]) -> Vec<bool> {
    e.lookup_and_lock(keys).1
}

fn load(e: &Engine, keys: &[Key], objs: &mut [Obj]) -> Vec<bool> {
    let bufs = objs.iter_mut().map(|o| o.raw()).collect();
    let id = e.new_task_id();
    // SAFETY: `objs` outlives the wait for the result below.
    unsafe { e.submit_load(id, keys.to_vec(), bufs) };
    wait(e, |st| {
        let i = st.load_results.iter().position(|r| r.0 == id)?;
        Some(st.load_results.remove(i).1)
    })
}

fn objs(sizes: &[usize], fill0: u64) -> Vec<Obj> {
    sizes
        .iter()
        .enumerate()
        .map(|(c, &s)| Obj::new(s, fill0 + c as u64))
        .collect()
}

fn zeros(sizes: &[usize]) -> Vec<Obj> {
    sizes.iter().map(|&s| Obj::new(s, 0)).collect()
}

fn entry(e: &Engine, key: &Key) -> Option<Entry> {
    lock(&e.inner.st).index.get(&identity_hash(key)).cloned()
}

fn dev(e: &Engine, slot: usize) -> &Arc<Device> {
    e.inner.slots[slot].dev.as_ref().unwrap()
}

fn stats(e: &Engine) -> Stats {
    e.status().stats
}

fn corrupt(path: &str, off: u64, bytes: &[u8]) {
    let f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.write_all_at(bytes, off).unwrap();
}

fn abs_off(e: &Engine, en: &Entry) -> u64 {
    dev(e, en.dev).segment_offset(en.seg) + en.off
}

#[test]
fn parse_key_matches_decode_storage_key() {
    // encode_storage_key of ObjectKey(chunk 5, rank 1 of 2, group 3).
    let s = b"m@02010201@3@3a42e66e46dd7633b57d1f921780a1ac715e6b93c19ee52ab714178eb3a9f673";
    let p = parse_key(s).unwrap();
    assert_eq!(
        (p.model, p.kv_rank, p.group, p.salt),
        ("m", 33620481, 3, "")
    );
    assert_eq!(p.chunk_hash.len(), 32);
    assert_eq!(parse_key(b"m@1@0@aa@salt@x1-tags").unwrap().salt, "salt");
    assert!(parse_key(b"m@1@0").is_none());
    // gang_hash("m", 2, bytes(range(32)), "s") from format.py.
    let chunk: Vec<u8> = (0..32).collect();
    assert_eq!(gang_hash("m", 2, &chunk, "s"), 0xce7cc9ce1a35179e);
}

#[test]
fn round_trip_with_unaligned_sizes() {
    let e = Engine::open(cfg(&devices("rt", 4, 4))).unwrap();
    let keys: Vec<Key> = (0..10).map(k).collect();
    let sizes: Vec<usize> = (0..10).map(|c| (1 << 20) + 123 * c).collect();
    store(&e, &keys, &mut objs(&sizes, 0));
    let mut probe = keys.clone();
    probe.push(k(99));
    let mut want = vec![true; 10];
    want.push(false);
    assert_eq!(lookup(&e, &probe), want);
    // Odd buffer addresses take the scratch path for the whole payload.
    let mut out: Vec<Obj> = sizes.iter().map(|&s| Obj::at(s, 0, 1)).collect();
    assert_eq!(load(&e, &keys, &mut out), vec![true; 10]);
    for (c, o) in out.iter_mut().enumerate() {
        assert_eq!(o.bytes(), Obj::new(sizes[c], c as u64).bytes());
    }
    e.unlock(&keys);
    let ev = e.pop_events();
    assert_eq!(ev[0].kind, EventKind::Stored);
    assert_eq!(ev[0].keys.len(), 10);
    assert_eq!(ev.last().unwrap().kind, EventKind::Accessed);
}

#[test]
fn prefix_striped_placement_balances_any_prefix() {
    let (n, chunks, world) = (4usize, 8u64, 2u64);
    let e = Engine::open(Config {
        stripe_unit_target_bytes: 1,
        ..cfg(&devices("psp", n, 4))
    })
    .unwrap();
    let rows: Vec<Vec<Key>> = (0..world)
        .map(|r| (0..chunks).map(|c| key(c, r, world, 0)).collect())
        .collect();
    let flat: Vec<Key> = rows.concat();
    assert!(!lookup(&e, &flat).iter().any(|x| *x));
    for row in &rows {
        store(&e, row, &mut objs(&[4096; 8], 0));
    }
    let mut placed = HashMap::new();
    for (r, row) in rows.iter().enumerate() {
        for (c, key) in row.iter().enumerate() {
            placed.insert((c, r), entry(&e, key).unwrap().dev);
        }
    }
    for depth in 1..=chunks as usize {
        let mut load = vec![0; n];
        for c in 0..depth {
            for r in 0..world as usize {
                load[placed[&(c, r)]] += 1;
            }
        }
        assert!(load.iter().max().unwrap() - load.iter().min().unwrap() <= 1);
    }
    assert_eq!(stats(&e).hint_hits, chunks * world);
}

/// Review f5: an infinite hint ttl used to panic in lookup (`now + ttl`)
/// after taking locks. Hints now never expire with it.
#[test]
fn infinite_hint_ttl_keeps_hints() {
    let (chunks, world) = (4u64, 2u64);
    let e = Engine::open(Config {
        stripe_unit_target_bytes: 1,
        chain_hint_ttl_sec: f64::INFINITY,
        ..cfg(&devices("psp_inf_ttl", 2, 4))
    })
    .unwrap();
    let rows: Vec<Vec<Key>> = (0..world)
        .map(|r| (0..chunks).map(|c| key(c, r, world, 0)).collect())
        .collect();
    let flat: Vec<Key> = rows.concat();
    assert!(!lookup(&e, &flat).iter().any(|x| *x));
    for row in &rows {
        store(&e, row, &mut objs(&[4096; 4], 0));
    }
    assert_eq!(stats(&e).hint_hits, chunks * world);
    assert!(lookup(&e, &flat).iter().all(|x| *x));
    e.unlock(&flat);
}

#[test]
fn hash_placement_is_available_for_comparison() {
    let e = Engine::open(Config {
        placement: Placement::Hash,
        ..cfg(&devices("hash", 3, 4))
    })
    .unwrap();
    let keys: Vec<Key> = (0..6).map(k).collect();
    store(&e, &keys, &mut objs(&[8192; 6], 0));
    assert_eq!(lookup(&e, &keys), vec![true; 6]);
    for key in &keys {
        let id = identity_hash(key);
        let want = (u64::from_le_bytes(id[..8].try_into().unwrap()) % 3) as usize;
        assert_eq!(entry(&e, key).unwrap().dev, want);
    }
}

#[test]
fn recovery_restores_index_data_and_usage() {
    let paths = devices("recover", 2, 4);
    let keys: Vec<Key> = (0..6).map(k).collect();
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[70000; 6], 0));
        e.close();
    }
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &keys), vec![true; 6]);
    assert_eq!(e.usage().0, 6 * 70000);
    // The listener replay of the shell: every recovered key in order.
    assert_eq!(e.list_keys(None).len(), 6);
    let mut out = zeros(&[70000; 6]);
    assert_eq!(load(&e, &keys, &mut out), vec![true; 6]);
    assert_eq!(out[5].bytes(), Obj::new(70000, 5).bytes());
    // The clock is above every recovered seq and epoch.
    let max_seq = keys
        .iter()
        .map(|k| entry(&e, k).unwrap().seq)
        .max()
        .unwrap();
    assert!(e.inner.clock.load(Ordering::SeqCst) >= max_seq);
}

#[test]
fn refuses_unformatted_or_foreign_devices() {
    let paths = devices("refuse", 1, 2);
    let err = Engine::open(Config {
        format_if_empty: false,
        ..cfg(&paths)
    })
    .err()
    .unwrap();
    assert!(err.contains("format_if_empty"));
    Engine::open(cfg(&paths)).unwrap().close();
    let err = Engine::open(Config {
        pool_name: "other".into(),
        ..cfg(&paths)
    })
    .err()
    .unwrap();
    assert!(err.contains("pool"));
}

#[test]
fn geometry_larger_than_capacity_is_refused() {
    let paths = devices("geom", 1, 4);
    Engine::open(cfg(&paths)).unwrap().close();
    let err = Engine::open(Config {
        capacity_bytes: DATA_START + 2 * SEG,
        ..cfg(&paths)
    })
    .err()
    .unwrap();
    assert!(err.contains("formatted for"));
}

#[test]
fn reclaim_drops_oldest_segments_with_whole_gangs() {
    let e = Engine::open(Config {
        reclaim_low_watermark: 0.3,
        reclaim_high_watermark: 0.6,
        placement: Placement::Hash,
        ..cfg(&devices("reclaim", 2, 4))
    })
    .unwrap();
    let size = 7 << 20; // four objects fill a 32 MiB segment
    let first: Vec<Key> = (0..4)
        .flat_map(|c| (0..2).map(move |r| key(c, r, 2, 0)))
        .collect();
    store(&e, &first, &mut objs(&vec![size; first.len()], 0));
    let later: Vec<Key> = (100..112)
        .flat_map(|c| (0..2).map(move |r| key(c, r, 2, 0)))
        .collect();
    for pair in later.chunks(2) {
        store(&e, pair, &mut objs(&[size; 2], 0));
    }
    assert!(stats(&e).reclaimed_segments > 0);
    let hits = lookup(&e, &first);
    e.unlock(&first);
    // A chunk is either fully present or fully gone: no partial gangs.
    for c in 0..4 {
        assert_eq!(hits[2 * c], hits[2 * c + 1]);
    }
    assert!(!hits.iter().all(|x| *x));
    let ev = e.pop_events();
    assert!(ev.iter().any(|x| x.kind == EventKind::Deleted));
}

#[test]
fn stripe_slot_balances_every_prefix() {
    for ranks in [1usize, 2, 4, 8] {
        for u_max in [1usize, 2, 8] {
            for width in [15usize, 4, 7] {
                let mut load = vec![0usize; width];
                for depth in 0..64 {
                    for r in 0..ranks {
                        load[stripe_slot(r, ranks, depth, u_max, width)] += 1;
                    }
                    let spread = load.iter().max().unwrap() - load.iter().min().unwrap();
                    assert!(spread <= u_max.max(1) + (ranks > width) as usize);
                }
                let per = (width / ranks).max(1);
                let first: HashSet<usize> = (0..ranks)
                    .flat_map(|r| (0..per).map(move |j| stripe_slot(r, ranks, j, u_max, width)))
                    .collect();
                assert_eq!(first.len(), width.min(ranks * per));
            }
        }
    }
}

#[test]
fn stripe_width_limits_devices_per_chain() {
    let e = Engine::open(Config {
        stripe_width: 3,
        stripe_unit_target_bytes: 1,
        ..cfg(&devices("width", 6, 4))
    })
    .unwrap();
    let keys: Vec<Key> = (0..12).map(k).collect();
    assert!(!lookup(&e, &keys).iter().any(|x| *x));
    store(&e, &keys, &mut objs(&[4096; 12], 0));
    let devs: HashSet<usize> = keys.iter().map(|k| entry(&e, k).unwrap().dev).collect();
    assert_eq!(devs.len(), 3);
    assert_eq!(e.status().stripe_width, 3);
}

#[test]
fn shed_store_reports_failure() {
    let e = Engine::open(cfg(&devices("toolarge", 1, 2))).unwrap();
    // 40 MiB never fits a 32 MiB segment: rejected at submit, not an I/O
    // error, so it cannot fail the device.
    let (ok, _) = store_result(&e, &[k(1)], &mut objs(&[40 << 20], 1));
    assert!(!ok);
    let s = stats(&e);
    assert_eq!((s.store_failures, s.shed), (1, 0));
    let d = dev(&e, 0);
    assert!(d.consecutive_errors() == 0 && !d.failed());
    assert_eq!(d.bytes_written.load(Ordering::Relaxed), 0);
    assert_eq!(d.queued(), (0, 0));
    assert_eq!(lookup(&e, &[k(1)]), vec![false]);
}

#[test]
fn first_load_after_recovery_drops_torn_object() {
    let paths = devices("torn", 1, 2);
    let keys = [k(1), k(2)];
    let off = {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[1 << 20; 2], 1));
        let off = abs_off(&e, &entry(&e, &keys[0]).unwrap()) + 4096 + 100;
        e.close();
        off
    };
    corrupt(&paths[0], off, &[0xff; 16]);
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &keys), vec![true, true]);
    let mut out = zeros(&[1 << 20; 2]);
    assert_eq!(load(&e, &keys, &mut out), vec![false, true]);
    e.unlock(&keys);
    assert_eq!(out[1].bytes(), Obj::new(1 << 20, 2).bytes());
    assert_eq!(lookup(&e, &keys), vec![false, true]);
    assert_eq!(stats(&e).torn_dropped, 1);
    assert!(entry(&e, &keys[1]).unwrap().verified);
}

#[test]
fn verify_payload_on_read_catches_corruption() {
    let paths = devices("verify", 1, 2);
    let e = Engine::open(Config {
        verify_payload_on_read: true,
        fail_threshold: 1,
        ..cfg(&paths)
    })
    .unwrap();
    store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
    let off = abs_off(&e, &entry(&e, &k(1)).unwrap()) + 4096 + 100;
    corrupt(&paths[0], off, &[0xff; 16]);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
    assert_eq!(load(&e, &[k(1)], &mut zeros(&[1 << 20])), vec![false]);
    // A payload that fails its check is not an I/O error.
    let d = dev(&e, 0);
    assert!(d.consecutive_errors() == 0 && !d.failed());
}

#[test]
fn runs_coalesce_and_respect_caps() {
    let e = Engine::open(cfg(&devices("runs", 2, 4))).unwrap();
    let keys: Vec<Key> = (0..24).map(k).collect();
    assert!(!lookup(&e, &keys).iter().any(|x| *x));
    store(&e, &keys, &mut objs(&[1 << 20; 24], 0));
    // 8 MiB stripe unit: runs of up to 8 contiguous objects per device.
    let mut by_seg: HashMap<(usize, usize), Vec<u64>> = HashMap::new();
    for key in &keys {
        let en = entry(&e, key).unwrap();
        by_seg.entry((en.dev, en.seg)).or_default().push(en.off);
    }
    assert!(by_seg.len() < 24);
    let mut out = zeros(&[1 << 20; 24]);
    assert_eq!(load(&e, &keys, &mut out), vec![true; 24]);
    for c in [0, 7, 8, 23] {
        assert_eq!(out[c].bytes(), Obj::new(1 << 20, c as u64).bytes());
    }
}

#[test]
fn run_cap_never_exceeds_segment() {
    let e = Engine::open(Config {
        stripe_unit_target_bytes: SEG,
        ..cfg(&devices("runcap", 1, 4))
    })
    .unwrap();
    let keys: Vec<Key> = (0..4).map(k).collect();
    store(&e, &keys, &mut objs(&[8 << 20; 4], 0));
    assert_eq!(load(&e, &keys, &mut zeros(&[8 << 20; 4])), vec![true; 4]);
    assert_eq!(stats(&e).shed, 0);
    assert!(!dev(&e, 0).failed() && dev(&e, 0).consecutive_errors() == 0);
}

#[test]
fn object_larger_than_a_run_but_within_a_segment_is_stored() {
    let seg = 128 << 20;
    let d = tmp_dir("bigobj");
    let paths = vec![sparse_file(&d.join("big0"), DATA_START + 3 * seg)];
    let e = Engine::open(Config {
        segment_bytes: seg,
        ..cfg(&paths)
    })
    .unwrap();
    let keys = [k(1), k(2)];
    store(&e, &keys, &mut objs(&[80 << 20; 2], 1));
    let mut out = zeros(&[80 << 20; 2]);
    assert_eq!(load(&e, &keys, &mut out), vec![true, true]);
    assert_eq!(out[1].bytes(), Obj::new(80 << 20, 2).bytes());
}

#[test]
fn objects_larger_than_inflight_cap_complete() {
    let e = Engine::open(Config {
        max_inflight_bytes_per_device: 1 << 20,
        ..cfg(&devices("inflight", 1, 2))
    })
    .unwrap();
    let keys: Vec<Key> = (0..4).map(k).collect();
    store(&e, &keys, &mut objs(&[3 << 20; 4], 0));
    assert_eq!(load(&e, &keys, &mut zeros(&[3 << 20; 4])), vec![true; 4]);
}

#[test]
fn store_falls_back_when_target_device_cannot_take_it() {
    let e = Engine::open(cfg(&devices("fallback", 2, 4))).unwrap();
    dev(&e, 0).set_failed();
    let keys: Vec<Key> = (0..8).map(k).collect();
    assert!(!lookup(&e, &keys).iter().any(|x| *x));
    store(&e, &keys, &mut objs(&[1 << 20; 8], 0));
    assert!(keys.iter().all(|k| entry(&e, k).unwrap().dev == 1));
    let mut out = zeros(&[1 << 20; 8]);
    assert_eq!(load(&e, &keys, &mut out), vec![true; 8]);
    assert_eq!(out[5].bytes(), Obj::new(1 << 20, 5).bytes());
}

#[test]
fn store_sheds_and_fails_when_no_device_can_take_it() {
    let e = Engine::open(cfg(&devices("shed", 2, 4))).unwrap();
    dev(&e, 0).set_failed();
    dev(&e, 1).set_failed();
    assert!(!store_result(&e, &[k(1)], &mut objs(&[4096], 1)).0);
    assert_eq!(stats(&e).shed, 1);
}

#[test]
fn full_device_is_not_failed() {
    let e = Engine::open(Config {
        fail_threshold: 2,
        ..cfg(&devices("full", 2, 4))
    })
    .unwrap();
    dev(&e, 0).faults.full.store(true, Ordering::SeqCst);
    for c in 0..12 {
        store(&e, &[k(c)], &mut objs(&[4096], c));
    }
    assert!(!dev(&e, 0).failed() && dev(&e, 0).consecutive_errors() == 0);
    assert!((0..12).all(|c| entry(&e, &k(c)).unwrap().dev == 1));
}

#[test]
fn full_device_keeps_error_streak() {
    let e = Engine::open(cfg(&devices("streak", 1, 2))).unwrap();
    let d = dev(&e, 0);
    d.faults.full.store(true, Ordering::SeqCst);
    d.set_consecutive_errors(3);
    assert!(!store_result(&e, &[k(1)], &mut objs(&[4096], 1)).0);
    assert_eq!(d.consecutive_errors(), 3);
    assert!(!d.failed());
}

#[test]
fn io_error_on_first_load_keeps_the_object() {
    let paths = devices("ioload", 1, 2);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
    }
    let e = reopen(&paths);
    let d = dev(&e, 0);
    d.faults.fail_reads.store(true, Ordering::SeqCst);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
    assert_eq!(load(&e, &[k(1)], &mut zeros(&[1 << 20])), vec![false]);
    e.unlock(&[k(1)]);
    d.faults.fail_reads.store(false, Ordering::SeqCst);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
    let mut out = zeros(&[1 << 20]);
    assert_eq!(load(&e, &[k(1)], &mut out), vec![true]);
    assert_eq!(out[0].bytes(), Obj::new(1 << 20, 1).bytes());
}

#[test]
fn segment_header_io_error_fails_device_and_sheds() {
    let e = Engine::open(Config {
        fail_threshold: 2,
        io_threads_per_device: 1,
        ..cfg(&devices("hdrerr", 1, 4))
    })
    .unwrap();
    let d = dev(&e, 0);
    d.faults.fail_writes.store(true, Ordering::SeqCst);
    for c in 0..2 {
        assert!(!store_result(&e, &[k(c)], &mut objs(&[1 << 20], c)).0);
    }
    let st = e.status();
    assert!(d.failed() && d.consecutive_errors() >= 2);
    assert!(st.stats.shed >= 2);
    assert!(!st.is_healthy);
}

#[test]
fn io_error_fails_device_and_drops_entries() {
    let e = Engine::open(Config {
        fail_threshold: 1,
        ..cfg(&devices("ioerr", 1, 2))
    })
    .unwrap();
    store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
    let d = dev(&e, 0);
    d.faults.fail_reads.store(true, Ordering::SeqCst);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
    assert_eq!(load(&e, &[k(1)], &mut zeros(&[1 << 20])), vec![false]);
    assert!(d.failed() && d.consecutive_errors() >= 1);
    assert_eq!(lookup(&e, &[k(1)]), vec![false]);
    assert_eq!(e.usage().0, 0);
}

#[test]
fn scan_error_marks_only_that_device_failed() {
    let paths = devices("scanerr", 2, 2);
    lock(&FAIL_SCAN).push(paths[0].clone());
    let e = Engine::open(cfg(&paths)).unwrap();
    let st = e.status();
    assert_eq!(
        st.devices.iter().map(|d| d.failed).collect::<Vec<_>>(),
        vec![true, false]
    );
    // The failed device contributes no capacity.
    assert_eq!(e.usage().1, 2 * SEG);
    let keys: Vec<Key> = (0..4).map(k).collect();
    store(&e, &keys, &mut objs(&[1 << 20; 4], 0));
    assert!(keys.iter().all(|k| entry(&e, k).unwrap().dev == 1));
    assert_eq!(load(&e, &keys, &mut zeros(&[1 << 20; 4])), vec![true; 4]);
}

#[test]
fn write_landing_after_device_failure_is_retried() {
    let e = Engine::open(Config {
        fail_threshold: 1,
        ..cfg(&devices("landing", 2, 4))
    })
    .unwrap();
    dev(&e, 0)
        .faults
        .fail_during_write
        .store(true, Ordering::SeqCst);
    *lock(&e.inner.force_target) = Some((0, 0)); // always device 0
    let keys: Vec<Key> = (0..4).map(k).collect();
    store(&e, &keys, &mut objs(&[1 << 20; 4], 0));
    assert!(keys.iter().all(|k| entry(&e, k).unwrap().dev == 1));
    assert_eq!(lookup(&e, &keys), vec![true; 4]);
    assert_eq!(load(&e, &keys, &mut zeros(&[1 << 20; 4])), vec![true; 4]);
}

#[test]
fn usage_and_capacity_are_reported() {
    let e = Engine::open(cfg(&devices("usage", 2, 4))).unwrap();
    assert_eq!(e.usage().0, 0);
    assert_eq!(e.usage().1, 2 * 4 * SEG);
    let keys: Vec<Key> = (0..3).map(k).collect();
    let sizes = [4096, 70000, (1 << 20) + 7];
    store(&e, &keys, &mut objs(&sizes, 0));
    let total: usize = sizes.iter().sum();
    assert_eq!(e.usage().0, total as u64);
    assert_eq!(e.usage().2, vec![(String::new(), total as u64)]);
    let st = e.status();
    assert_eq!(
        (st.capacity_bytes, st.bytes_used),
        (2 * 4 * SEG, total as u64)
    );
    // Charged once per run: one stored event for the whole batch.
    let ev = e.pop_events();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].sizes.iter().sum::<u64>(), total as u64);
}

#[test]
fn list_keys_filters_by_model() {
    let e = Engine::open(cfg(&devices("list", 2, 4))).unwrap();
    let keys: Vec<Key> = (0..7).map(k).collect();
    store(&e, &keys, &mut objs(&[4096; 7], 0));
    let other: Vec<Key> = (0..3)
        .map(|c| Key::from(format!("other@01000100@0@{c:064x}").into_bytes()))
        .collect();
    store(&e, &other, &mut objs(&[8192; 3], 0));
    let listed = e.list_keys(Some("m"));
    // Index order follows run completion, as Python's dict order does.
    let got: HashSet<Key> = listed.iter().map(|x| x.0.clone()).collect();
    assert_eq!(got, keys.iter().cloned().collect());
    assert_eq!(listed.iter().map(|x| x.1).sum::<u64>(), 7 * 4096);
    assert_eq!(e.list_keys(None).len(), 10);
}

#[test]
fn psp_falls_back_on_a_suffix_lookup() {
    let e = Engine::open(cfg(&devices("suffix", 4, 2))).unwrap();
    let row: Vec<Key> = (0..4).map(|c| key(c, 0, 8, 0)).collect();
    // Only one rank's row: the others are already in L1.
    assert!(!lookup(&e, &row).iter().any(|x| *x));
    store(&e, &row, &mut objs(&[1 << 20; 4], 0));
    let s = stats(&e);
    assert!(s.psp_fallbacks >= 1 && s.hint_misses >= 4);
}

#[test]
fn psp_falls_back_when_width_is_below_world_size() {
    let e = Engine::open(Config {
        stripe_width: 2,
        ..cfg(&devices("narrow", 4, 2))
    })
    .unwrap();
    let flat: Vec<Key> = (0..8)
        .flat_map(|r| (0..4).map(move |c| key(c, r, 8, 0)))
        .collect();
    assert!(!lookup(&e, &flat).iter().any(|x| *x));
    store(&e, &flat, &mut objs(&[1 << 20; 32], 0));
    let s = stats(&e);
    assert!(s.psp_fallbacks >= 1 && s.hint_misses >= 32);
}

#[test]
fn delete_of_one_rank_leaves_its_gang() {
    // A delete drops one entry, not its chunk; the gang table must forget it.
    let e = Engine::open(cfg(&devices("gangleave", 1, 4))).unwrap();
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    store(&e, &keys, &mut objs(&[1 << 20; 2], 0));
    e.delete(&keys[..1]);
    let st = lock(&e.inner.st);
    assert!(st
        .gangs
        .values()
        .all(|m| m.iter().all(|i| st.index.contains_key(i))));
    assert_eq!(st.gangs.values().map(|m| m.len()).sum::<usize>(), 1);
}

fn marker(path: &str) -> bool {
    let mut b = [0u8; 10];
    std::fs::File::open(path)
        .unwrap()
        .read_exact_at(&mut b, crate::format::CLEAN_OFFSET)
        .unwrap();
    &b == crate::format::CLEAN_MAGIC
}

#[test]
fn only_close_marks_clean_once() {
    // A drop without close is a crash; a closed engine dropped later must not
    // re-mark a device that a newer pool now holds open and dirty.
    let paths = devices("dropclean", 1, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
    }
    assert!(!marker(&paths[0]));
    let old = reopen(&paths);
    old.close();
    assert!(marker(&paths[0]));
    let newer = reopen(&paths);
    assert!(!marker(&paths[0]));
    old.close();
    drop(old);
    assert!(!marker(&paths[0]));
    newer.close();
    assert!(marker(&paths[0]));
}

#[test]
fn delete_writes_tombstones_to_every_device() {
    let paths = devices("deleteall", 2, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
        e.delete(&[k(1)]);
        assert_eq!(stats(&e).deleted_tombstoned, 2);
    }
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &[k(1)]), vec![false]);
    for slot in 0..2 {
        assert!(dev(&e, slot).state().segments.iter().any(|s| s.deletes > 0));
    }
}

#[test]
fn delete_is_durable_and_restore_wins() {
    let paths = devices("durable", 1, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
        e.delete(&[k(1)]);
        assert_eq!(lookup(&e, &[k(1)]), vec![false]);
        let ev = e.pop_events();
        assert_eq!(ev.last().unwrap().kind, EventKind::Deleted);
    }
    {
        let e = reopen(&paths);
        assert_eq!(lookup(&e, &[k(1)]), vec![false]);
        assert_eq!(stats(&e).deleted_tombstoned, 0);
        // Tombstone segment is sealed after reopen.
        assert!(dev(&e, 0)
            .state()
            .segments
            .iter()
            .any(|s| s.deletes > 0 && s.state == SegState::Sealed));
        store(&e, &[k(1)], &mut objs(&[1 << 20], 2));
    }
    let e = reopen(&paths);
    let mut out = zeros(&[1 << 20]);
    assert_eq!(load(&e, &[k(1)], &mut out), vec![true]);
    assert_eq!(out[0].bytes(), Obj::new(1 << 20, 2).bytes());
}

#[test]
fn corrupt_tombstone_does_not_delete() {
    let paths = devices("corrupt", 1, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
        e.delete(&[k(1)]);
    }
    let data = std::fs::read(&paths[0]).unwrap();
    let pos = data.windows(8).position(|w| w == b"KVLOGDL1").unwrap();
    corrupt(&paths[0], pos as u64 + 66 + 2, &[0xff, 0xff]);
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
}

#[test]
fn batch_delete_updates_usage() {
    let paths = devices("batchdel", 1, 8);
    let keys: Vec<Key> = (0..10).map(k).collect();
    let sizes: Vec<usize> = (0..10).map(|c| 4096 + c).collect();
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&sizes, 0));
        e.delete(&keys[..5]);
        assert_eq!(e.usage().0, sizes[5..].iter().sum::<usize>() as u64);
    }
    let e = reopen(&paths);
    let mut want = vec![false; 5];
    want.extend([true; 5]);
    assert_eq!(lookup(&e, &keys), want);
    assert_eq!(e.usage().0, sizes[5..].iter().sum::<usize>() as u64);
}

#[test]
fn delete_rolls_back_when_no_tombstone_space() {
    let e = Engine::open(cfg(&devices("rollback", 1, 4))).unwrap();
    store(&e, &[k(1)], &mut objs(&[4096], 1));
    e.pop_events();
    dev(&e, 0).faults.full.store(true, Ordering::SeqCst);
    e.delete(&[k(1)]);
    assert_eq!(stats(&e).delete_io_errors, 1);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
    assert_eq!(e.usage().0, 4096);
    assert!(e.pop_events().is_empty());
    // A locked key is not deleted.
    dev(&e, 0).faults.full.store(false, Ordering::SeqCst);
    e.delete(&[k(1)]);
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
}

#[test]
fn scan_resyncs_past_a_torn_header_and_stays_dirty() {
    let paths = devices("resync", 1, 4);
    let keys: Vec<Key> = (0..3).map(k).collect();
    let hdr = {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[1 << 20; 3], 0));
        let hdr = abs_off(&e, &entry(&e, &keys[1]).unwrap());
        e.close();
        hdr
    };
    corrupt(&paths[0], hdr, &[0xff; 16]);
    corrupt(&paths[0], 2 * 64 * 1024, &[0; 8]); // a crash: no clean marker
                                                // Sticky dirty: recovered twice, across a clean close in between.
    for _ in 0..2 {
        let e = reopen(&paths);
        assert_eq!(lookup(&e, &keys), vec![true, false, true]);
        assert!(dev(&e, 0).scan_resyncs.load(Ordering::Relaxed) > 0);
        let mut out = zeros(&[1 << 20]);
        assert_eq!(load(&e, &keys[2..], &mut out), vec![true]);
        assert_eq!(out[0].bytes(), Obj::new(1 << 20, 2).bytes());
        e.close();
    }
}

#[test]
fn reclaim_skips_a_gang_with_a_locked_sibling() {
    let e = Engine::open(cfg(&devices("locked", 1, 4))).unwrap();
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    store(&e, &keys, &mut objs(&[1 << 20; 2], 0));
    assert_eq!(lookup(&e, &keys[1..]), vec![true]);
    let mut st = lock(&e.inner.st);
    let mut blocked = false;
    let dropped = Inner::drop_locked(
        &mut st,
        vec![identity_hash(&keys[0])],
        true,
        Some(&mut blocked),
        None,
    );
    assert!(blocked && dropped.is_empty());
    assert!(st.index.contains_key(&identity_hash(&keys[0])));
    // Unlocked, the whole gang goes.
    st.index.get_mut(&identity_hash(&keys[1])).unwrap().locks = 0;
    let dropped = Inner::drop_locked(&mut st, vec![identity_hash(&keys[0])], true, None, None);
    assert_eq!(dropped.len(), 2);
    assert_eq!(st.stats.gang_drops, 1);
}

#[test]
fn released_segment_is_not_resurrected() {
    let paths = devices("released", 1, 4);
    let keys = [k(1), k(2)];
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[20 << 20; 2], 1));
        let (a, b) = (entry(&e, &keys[0]).unwrap(), entry(&e, &keys[1]).unwrap());
        assert_ne!(a.seg, b.seg);
        e.delete(&keys[..1]);
        assert!(dev(&e, 0).release(a.seg));
    }
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &keys), vec![false, true]);
    assert_eq!(load(&e, &keys[1..], &mut zeros(&[20 << 20])), vec![true]);
}

#[test]
fn one_unopenable_device_does_not_abort_pool() {
    let mut paths = devices("unopenable", 1, 2);
    let missing = format!("{}.missing", paths[0]);
    paths.push(missing);
    let e = Engine::open(cfg(&paths)).unwrap();
    let st = e.status();
    assert_eq!(
        st.devices.iter().map(|d| d.failed).collect::<Vec<_>>(),
        vec![false, true]
    );
    assert!(st.is_healthy);
    let keys: Vec<Key> = (0..6).map(k).collect();
    store(&e, &keys, &mut objs(&[1 << 20; 6], 0));
    assert!(keys.iter().all(|k| entry(&e, k).unwrap().dev == 0));
    assert_eq!(load(&e, &keys, &mut zeros(&[1 << 20; 6])), vec![true; 6]);
}

#[test]
fn tombstone_segment_barrier() {
    // Unneeded: no older object record anywhere else.
    let e = Engine::open(cfg(&devices("tombsafe", 1, 4))).unwrap();
    store(&e, &[k(1)], &mut objs(&[1 << 20], 1));
    e.delete(&[k(1)]);
    let tomb = tomb_segments(&e);
    assert!(!tomb.is_empty() && e.inner.needed_tombstones(0, tomb[0]).is_empty());
    let held = dev(&e, 0).state().segments[tomb[0]].tombstones.clone();
    assert_eq!(held.keys().collect::<Vec<_>>(), vec![&identity_hash(&k(1))]);
    drop(e);
    // Needed: the first object lives in an older segment.
    let e = Engine::open(cfg(&devices("tombunsafe", 1, 8))).unwrap();
    let keys: Vec<Key> = (0..3).map(k).collect();
    store(&e, &keys, &mut objs(&[20 << 20; 3], 0));
    e.delete(&keys[..1]);
    let tomb = tomb_segments(&e);
    let ident = identity_hash(&keys[0]);
    let seq = dev(&e, 0).state().segments[tomb[0]].tombstones[&ident];
    assert_eq!(e.inner.needed_tombstones(0, tomb[0]), vec![(ident, seq, 0)]);
}

fn tomb_segments(e: &Engine) -> Vec<usize> {
    dev(e, 0)
        .state()
        .segments
        .iter()
        .enumerate()
        .filter(|(_, s)| s.deletes > 0)
        .map(|(i, _)| i)
        .collect()
}

/// A run that stays in flight until its pipe gets a byte: a stalled I/O.
struct Gate {
    rfd: i32,
    buf: Box<[u8; 1]>,
    started: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
}

// SAFETY: the RunIo from `start` points only at buffers this op owns
// (or that outlive it) and does not touch until `finish`.
unsafe impl Op for Gate {
    fn start(&mut self) -> Result<RunIo, OpResult> {
        self.started.store(true, Ordering::SeqCst);
        Ok(RunIo::read_fd(self.rfd, &mut self.buf[..]))
    }
    fn finish(&mut self, _io: RunIo, res: io::Result<usize>) -> OpResult {
        (vec![res.is_ok()], Some(false))
    }
    fn done(self: Box<Self>, _results: Vec<bool>) {
        self.done.store(true, Ordering::SeqCst);
    }
}

#[test]
fn stalled_io_does_not_block_other_ops() {
    let e = Engine::open(Config {
        max_inflight_bytes_per_device: 1 << 20,
        ..cfg(&devices("stalled", 1, 4))
    })
    .unwrap();
    let mut fds = [0i32; 2];
    // SAFETY: `fds` has room for the two pipe ends.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let released = Arc::new(AtomicBool::new(false));
    dev(&e, 0).submit(
        Box::new(Gate {
            rfd: fds[0],
            buf: Box::new([0]),
            started: Arc::default(),
            done: released.clone(),
        }),
        2 << 20,
        1,
        false,
    );
    // The stalled write holds more than the write budget; a store still
    // completes (each kind keeps two ops in flight) and loads go past it.
    store(&e, &[k(1)], &mut objs(&[8192], 1));
    assert_eq!(load(&e, &[k(1)], &mut zeros(&[8192])), vec![true]);
    assert!(!released.load(Ordering::SeqCst));
    // SAFETY: writes one byte from a valid local to the pipe we own.
    assert_eq!(unsafe { libc::write(fds[1], [1u8].as_ptr().cast(), 1) }, 1);
    while !released.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
    // SAFETY: both fds are ours and no request uses them any more.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
}

struct Boom;

// SAFETY: the RunIo from `start` points only at buffers this op owns
// (or that outlive it) and does not touch until `finish`.
unsafe impl Op for Boom {
    fn start(&mut self) -> Result<RunIo, OpResult> {
        Err((vec![true], Some(false)))
    }
    fn finish(&mut self, _io: RunIo, _res: io::Result<usize>) -> OpResult {
        unreachable!("Boom submits no request")
    }
    fn done(self: Box<Self>, _results: Vec<bool>) {
        panic!("completion callback failed");
    }
}

#[test]
fn panicking_done_callback_does_not_kill_worker() {
    let e = Engine::open(Config {
        io_threads_per_device: 1,
        ..cfg(&devices("boom", 1, 2))
    })
    .unwrap();
    dev(&e, 0).submit(Box::new(Boom), 4096, 1, false);
    store(&e, &[k(1)], &mut objs(&[8192], 1));
    assert_eq!(lookup(&e, &[k(1)]), vec![true]);
}

#[test]
fn delete_waits_for_an_earlier_store() {
    // The tombstone must not land before an earlier-seq store of the key.
    let e = Engine::open(cfg(&devices("delwait", 1, 4))).unwrap();
    let mut o = objs(&[1 << 20], 1);
    let bufs = o.iter_mut().map(|x| x.raw()).collect();
    let id = e.new_task_id();
    // SAFETY: `o` outlives the wait below.
    unsafe { e.submit_store(id, vec![k(1)], bufs) };
    e.delete(&[k(1)]);
    wait(&e, |st| st.store_results.iter().position(|r| r.0 == id));
    assert_eq!(lookup(&e, &[k(1)]), vec![false]);
}

#[test]
fn delete_deadline_counts_the_lock_wait() {
    // A delete that waited delete_wait_ms for the lock has no wait left.
    let e = Engine::open(Config {
        delete_wait_ms: 1000,
        ..cfg(&devices("deldeadline", 1, 4))
    })
    .unwrap();
    // An earlier-seq in-flight store of the key that never finishes.
    let blocker = HashSet::from([identity_hash(&k(1))]);
    lock(&e.inner.st).inflight.insert(u64::MAX, (0, blocker));
    let start = Instant::now();
    std::thread::scope(|s| {
        let held = lock(&e.inner.delete_lock);
        s.spawn(|| e.delete(&[k(1)]));
        std::thread::sleep(Duration::from_millis(1000));
        drop(held);
    });
    let took = start.elapsed();
    // Pre-fix: about 2000 ms (the lock wait, then a whole new wait).
    assert!(took < Duration::from_millis(1500), "delete took {took:?}");
    lock(&e.inner.st).inflight.remove(&u64::MAX);
}

#[test]
fn only_a_store_task_collects_idents() {
    let done = || vec![(true, Some(k(1)), 8, 0, identity_hash(&k(1)))];
    let store = Task::new(1, 1, 0, true);
    assert!(store.finish(done()));
    assert_eq!(
        lock(&store.st).idents.as_deref(),
        Some(&[identity_hash(&k(1))][..])
    );
    let load = Task::new(2, 1, 1, false);
    assert!(load.finish(done()));
    assert!(lock(&load.st).idents.is_none());
}

#[test]
fn odirect_round_trip_when_supported() {
    // tmpfs rejects O_DIRECT; use the build directory's filesystem.
    let d = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/kvlog-odirect-test");
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    let paths = vec![sparse_file(&d.join("dev0"), DATA_START + 2 * SEG)];
    let e = Engine::open(Config {
        use_odirect: true,
        ..cfg(&paths)
    })
    .unwrap();
    if e.status().devices[0].failed {
        eprintln!("O_DIRECT unsupported here; skipped");
        return; // the filesystem rejects O_DIRECT: a failed slot, as in Python
    }
    let keys: Vec<Key> = (0..3).map(k).collect();
    let sizes = [4096 * 7, (1 << 20) + 1, 5000];
    // Unaligned source buffers go through the aligned scratch.
    let mut src: Vec<Obj> = sizes
        .iter()
        .enumerate()
        .map(|(c, &s)| Obj::at(s, c as u64, c * 8))
        .collect();
    store(&e, &keys, &mut src);
    assert_eq!(lookup(&e, &keys), vec![true; 3]);
    let mut out = zeros(&sizes);
    assert_eq!(load(&e, &keys, &mut out), vec![true; 3]);
    assert_eq!(out[1].bytes(), Obj::new(sizes[1], 1).bytes());
    drop(e);
    let e = reopen(&paths);
    let mut out = zeros(&sizes);
    assert_eq!(load(&e, &keys, &mut out), vec![true; 3]);
    assert_eq!(out[2].bytes(), Obj::new(sizes[2], 2).bytes());
    drop(e);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn ring_write_errors_fail_device_after_threshold() {
    let e = Engine::open(Config {
        fail_threshold: 2,
        ..cfg(&devices("ringwerr", 2, 4))
    })
    .unwrap();
    *lock(&e.inner.force_target) = Some((0, 0)); // always device 0
    store(&e, &[k(0)], &mut objs(&[1 << 20], 0)); // opens a segment
    let d = dev(&e, 0);
    // A short write fails the objects, counts an error, never fails yet.
    d.faults.short_writes.store(true, Ordering::SeqCst);
    assert!(!store_result(&e, &[k(1)], &mut objs(&[(1 << 20) + 5], 1)).0);
    assert!(d.consecutive_errors() == 1 && !d.failed());
    assert_eq!(lookup(&e, &[k(1)]), vec![false]);
    d.faults.short_writes.store(false, Ordering::SeqCst);
    // A kernel error from the ring (EBADF) reaches the threshold.
    d.faults.fail_writes.store(true, Ordering::SeqCst);
    assert!(!store_result(&e, &[k(2)], &mut objs(&[1 << 20], 2)).0);
    assert!(d.failed() && d.consecutive_errors() >= 2);
    assert_eq!(lookup(&e, &[k(0)]), vec![false]);
}

/// Reclaim is driven by `reclaim_once`; the background reclaimer stays idle.
fn manual(paths: &[String]) -> Config {
    Config {
        reclaim_low_watermark: 1e-9,
        reclaim_high_watermark: 2e-9,
        ..cfg(paths)
    }
}

#[test]
fn reclaim_once_compares_watermarks_strictly() {
    let e = Engine::open(manual(&devices("reclaim_once", 1, 4))).unwrap();
    for c in 0..6 {
        // Two sealed segments, one open.
        store(&e, &[k(c)], &mut objs(&[14 << 20], c));
    }
    let free = dev(&e, 0).free_fraction();
    assert_eq!(free, 0.25);
    assert!(!e.reclaim_once(Some(free), Some(1.0))); // not below low
    assert!(e.reclaim_once(Some(free + 1e-9), Some(free + 1e-9)));
    assert_eq!(dev(&e, 0).free_fraction(), 0.5);
    assert!(!e.reclaim_once(None, None)); // the configured watermarks
}

/// World 8, 1 MiB objects over 4 devices: siblings of a reclaimed gang on
/// segments that stay get tombstones, so a reopen recovers exactly the live
/// set and no partial gang. Reports the tombstone WAF. Past about 120
/// chunks the devices' tombstone segments used to block each other's
/// reclaim and stores failed; reclaim now carries them forward.
#[test]
fn reclaim_gang_drop_is_durable() {
    let paths = devices("gang_durable", 4, 4);
    let chunks = 200;
    let (live, s, written) = {
        let e = Engine::open(Config {
            placement: Placement::Hash,
            ..manual(&paths)
        })
        .unwrap();
        for c in 0..chunks {
            let keys: Vec<Key> = (0..8).map(|r| key(c, r, 8, 0)).collect();
            store(&e, &keys, &mut objs(&[1 << 20; 8], 0));
            while e.reclaim_once(Some(0.3), Some(0.6)) {}
        }
        let written: u64 = (0..4)
            .map(|i| dev(&e, i).bytes_written.load(Ordering::Relaxed))
            .sum();
        let live: HashSet<Key> = e.list_keys(None).into_iter().map(|x| x.0).collect();
        let s = stats(&e);
        e.close();
        (live, s, written)
    };
    assert!(s.reclaimed_segments > 40 && s.gang_tombstoned > 0 && s.tombstones_carried > 0);
    assert_eq!(
        s.tombstone_bytes,
        TOMBSTONE_BYTES * (s.gang_tombstoned + s.tombstones_carried)
    );
    eprintln!(
        "gang tombstone WAF: {} / {written} = {:.5} (carried {:.5})",
        s.tombstone_bytes,
        s.tombstone_bytes as f64 / written as f64,
        (TOMBSTONE_BYTES * s.tombstones_carried) as f64 / written as f64
    );
    let e = Engine::open(Config {
        format_if_empty: false,
        ..manual(&paths)
    })
    .unwrap();
    let back: HashSet<Key> = e.list_keys(None).into_iter().map(|x| x.0).collect();
    assert_eq!(back, live);
    for c in 0..chunks {
        let n = (0..8)
            .filter(|&r| entry(&e, &key(c, r, 8, 0)).is_some())
            .count();
        assert!(n == 0 || n == 8, "chunk {c} came back with {n} of 8 ranks");
    }
}

/// Deletes write a tombstone to every device, so each device's tombstone
/// segment has an older record on the other one. Reclaim used to wait for
/// that record and the two devices blocked each other until stores failed;
/// it now carries the needed tombstones forward.
#[test]
fn reclaim_carries_delete_tombstones() {
    let paths = devices("carry_deletes", 2, 4);
    let mut deleted = Vec::new();
    let (live, s) = {
        let e = Engine::open(Config {
            placement: Placement::Hash,
            ..manual(&paths)
        })
        .unwrap();
        for c in 0..200 {
            store(&e, &[k(c)], &mut objs(&[4 << 20], c));
            if c % 10 == 5 {
                e.delete(&[k(c - 1)]);
                deleted.push(k(c - 1));
            }
            while e.reclaim_once(Some(0.3), Some(0.6)) {}
        }
        let live: HashSet<Key> = e.list_keys(None).into_iter().map(|x| x.0).collect();
        let s = stats(&e);
        e.close();
        (live, s)
    };
    assert_eq!(s.store_failures, 0);
    assert!(s.reclaimed_segments > 20 && s.tombstones_carried > 0);
    let e = Engine::open(Config {
        format_if_empty: false,
        ..manual(&paths)
    })
    .unwrap();
    let back: HashSet<Key> = e.list_keys(None).into_iter().map(|x| x.0).collect();
    assert_eq!(back, live);
    assert_eq!(lookup(&e, &deleted), vec![false; deleted.len()]);
}

/// No space for the carried tombstones: the victim and its objects stay.
#[test]
fn failed_carry_keeps_the_victim() {
    let paths = devices("carry_fail", 1, 8);
    let keys: Vec<Key> = (0..3).map(k).collect();
    {
        let e = Engine::open(manual(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[20 << 20; 3], 0));
        e.delete(&keys[..1]);
        store(&e, &[k(9)], &mut objs(&[20 << 20], 9)); // seal the tombstone
        let d = dev(&e, 0);
        let tomb = (0..8)
            .find(|&i| !d.state().segments[i].tombstones.is_empty())
            .unwrap();
        assert!(!e.inner.needed_tombstones(0, tomb).is_empty());
        let objects = lock(&e.inner.st).seg_objects[0][tomb].clone();
        d.faults.full.store(true, Ordering::SeqCst);
        assert!(!e.inner.reclaim_segment(0, tomb));
        d.faults.full.store(false, Ordering::SeqCst);
        assert_ne!(d.state().segments[tomb].state, SegState::Free);
        assert_eq!(lock(&e.inner.st).seg_objects[0][tomb], objects);
        assert_eq!(stats(&e).tombstones_carried, 0);
        assert!(e.inner.reclaim_segment(0, tomb));
        assert_eq!(stats(&e).tombstones_carried, 1);
        e.close();
    }
    let e = Engine::open(Config {
        format_if_empty: false,
        ..manual(&paths)
    })
    .unwrap();
    // keys[2] went with the victim; the carried tombstone keeps keys[0]
    // deleted although its record is still in the oldest segment.
    assert_eq!(lookup(&e, &keys), vec![false, true, false]);
}

/// A two-rank gang on one device whose rank 0 payload is torn on disk.
fn torn_gang(name: &str) -> (Pool, [Key; 2]) {
    let paths = devices(name, 1, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    let off = {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[1 << 20; 2], 0));
        let off = abs_off(&e, &entry(&e, &keys[0]).unwrap()) + 4096 + 100;
        e.close();
        off
    };
    corrupt(&paths[0], off, &[0xff; 16]);
    (paths, keys)
}

#[test]
fn torn_gang_drop_is_durable() {
    let (paths, keys) = torn_gang("torn_gang");
    {
        let e = reopen(&paths);
        assert_eq!(lookup(&e, &keys), vec![true, true]);
        load(&e, &keys, &mut zeros(&[1 << 20; 2]));
        e.unlock(&keys);
        assert_eq!(lookup(&e, &keys), vec![false, false]);
        assert_eq!(stats(&e).gang_tombstoned, 2);
        e.close();
    }
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &keys), vec![false, false]);
}

#[test]
fn gang_drop_without_tombstone_space_still_proceeds() {
    let (paths, keys) = torn_gang("gang_nospace");
    let e = reopen(&paths);
    let en = entry(&e, &keys[0]).unwrap();
    let d = dev(&e, 0);
    d.faults.full.store(true, Ordering::SeqCst);
    e.inner.drop_unverified(vec![(
        identity_hash(&keys[0]),
        en.dev,
        en.seg,
        en.off,
        en.epoch,
    )]);
    d.faults.full.store(false, Ordering::SeqCst);
    assert!(keys.iter().all(|x| entry(&e, x).is_none()));
    let s = stats(&e);
    assert_eq!((s.gang_tombstoned, s.tombstone_bytes), (0, 0));
    assert!(!d.failed() && d.consecutive_errors() == 0);
    store(&e, &[k(9)], &mut objs(&[1 << 20], 9));
    assert_eq!(lookup(&e, &[k(9)]), vec![true]);
}

/// An object whose span fills a whole segment.
const FULL: usize = (SEG - 16384 - 4096) as usize;

/// A copy that reached the media but was never indexed (here a short
/// write: its header landed) still counts for the carry floor, or the
/// tombstone that hides it is dropped and recovery brings it back.
#[test]
fn unindexed_copy_keeps_its_tombstone() {
    let paths = devices("unindexed", 1, 6);
    let key = [k(1)];
    {
        let e = Engine::open(manual(&paths)).unwrap();
        let d = dev(&e, 0);
        d.faults.short_writes.store(true, Ordering::SeqCst);
        assert!(!store_result(&e, &key, &mut objs(&[FULL], 1)).0);
        d.faults.short_writes.store(false, Ordering::SeqCst);
        e.delete(&key);
        let tomb = tomb_segments(&e)[0];
        store(&e, &[k(2)], &mut objs(&[FULL], 2)); // seal the tombstone
                                                   // Taken before the older copy's segment, as when that one is busy.
        assert!(e.inner.reclaim_segment(0, tomb));
        e.close();
    }
    let e = reopen(&paths);
    assert!(entry(&e, &key[0]).is_none());
}

/// A delete aborted after reserving space (another device is full) must
/// not leave a hole: a clean scan stops there and loses what follows.
#[test]
fn aborted_delete_leaves_no_hole() {
    let paths = devices("abort_hole", 2, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        dev(&e, 1).faults.full.store(true, Ordering::SeqCst);
        e.delete(&[k(9)]);
        assert_eq!(stats(&e).delete_io_errors, 1);
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1)); // lands on device 0
        dev(&e, 1).faults.full.store(false, Ordering::SeqCst);
        assert_eq!(entry(&e, &k(1)).unwrap().dev, 0);
        e.close();
    }
    let e = reopen(&paths);
    assert!(entry(&e, &k(1)).is_some());
}

/// A failed store write leaves a hole: the device must stay dirty, so the
/// next open resyncs past it to the records written after it.
#[test]
fn failed_write_keeps_device_dirty() {
    let paths = devices("failed_hole", 1, 4);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(0)], &mut objs(&[1 << 20], 0)); // open a segment
        let d = dev(&e, 0);
        d.faults.fail_writes.store(true, Ordering::SeqCst);
        assert!(!store_result(&e, &[k(1)], &mut objs(&[1 << 20], 1)).0);
        d.faults.fail_writes.store(false, Ordering::SeqCst);
        store(&e, &[k(2)], &mut objs(&[1 << 20], 2));
        e.close();
    }
    assert!(!marker(&paths[0]));
    let e = reopen(&paths);
    assert!(entry(&e, &k(2)).is_some());
}

/// A crash with a write still in flight leaves an unwritten reservation in
/// a reused segment, where an older epoch's header may sit. A dirty scan
/// must resync past it to the records written after it.
#[test]
fn dirty_scan_passes_a_stale_header_in_a_hole() {
    let paths = devices("stale_hole", 1, 2);
    {
        let e = Engine::open(manual(&paths)).unwrap();
        // Both segments in use is below any watermark: keep the background
        // reclaimer out, or it can release segment 0 after it reopens.
        let _no_reclaim = lock(&e.inner.reclaim_lock);
        store(&e, &[k(1)], &mut objs(&[1 << 20], 1)); // segment 0, first slot
        store(&e, &[k(2)], &mut objs(&[FULL], 2)); // segment 1
        assert!(e.inner.reclaim_segment(0, 0));
        // Reopens segment 0 and reserves k(1)'s old slot; never written.
        let d = dev(&e, 0);
        let next = || e.inner.new_seq();
        let (seg, off, _) = d
            .allocate(object_span(1 << 20, 16 << 10), &next, 0)
            .unwrap()
            .unwrap();
        assert_eq!((seg, off), (0, 16384));
        d.write_done(seg);
        store(&e, &[k(3)], &mut objs(&[1 << 20], 3));
        assert_eq!(entry(&e, &k(3)).unwrap().seg, 0);
    } // a crash: no clean marker
    let e = reopen(&paths);
    assert!(entry(&e, &k(3)).is_some());
}

/// The background and a manual pass must not reclaim the same victim.
#[test]
fn concurrent_reclaim_passes_take_distinct_victims() {
    let e = Engine::open(manual(&devices("two_passes", 1, 4))).unwrap();
    for c in 0..6 {
        store(&e, &[k(c)], &mut objs(&[14 << 20], c));
    }
    let passes: Vec<_> = {
        // Both passes stop at the state lock, after choosing a victim.
        let _held = lock(&e.inner.st);
        let passes = (0..2)
            .map(|_| {
                let inner = e.inner.clone();
                std::thread::spawn(move || inner.reclaim_pass(0.3, 0.3))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(300));
        passes
    };
    for p in passes {
        p.join().unwrap();
    }
    let free: Vec<usize> = dev(&e, 0).state().free.iter().copied().collect();
    let distinct: HashSet<usize> = free.iter().copied().collect();
    assert_eq!(free.len(), distinct.len(), "free list {free:?}");
    assert_eq!(stats(&e).reclaimed_segments, 1);
}

/// Full tombstone segments pinned by an older record on another device:
/// a carry would take all the space its release frees. Reclaim leaves
/// them alone instead of rewriting them on every pass.
#[test]
fn pinned_tombstones_are_not_rewritten() {
    let (small, big) = (
        devices("carry_loop", 1, 4),
        devices("carry_loop_big", 1, 16),
    );
    let paths: Vec<String> = small.iter().chain(big.iter()).cloned().collect();
    let e = Engine::open(manual(&paths)).unwrap();
    dev(&e, 0).faults.full.store(true, Ordering::SeqCst);
    store(&e, &[k(0)], &mut objs(&[1 << 20], 0)); // the pin, on device 1
    dev(&e, 0).faults.full.store(false, Ordering::SeqCst);
    for b in 0..3u64 {
        let keys: Vec<Key> = (0..4096).map(|i| k(1 + b * 4096 + i)).collect();
        e.delete(&keys);
    }
    assert_eq!(dev(&e, 0).free_fraction(), 0.25);
    let written = dev(&e, 0).bytes_written.load(Ordering::Relaxed);
    for _ in 0..3 {
        assert!(!e.inner.reclaim_pass(0.3, 0.6));
    }
    assert_eq!(stats(&e).tombstones_carried, 0);
    assert_eq!(dev(&e, 0).bytes_written.load(Ordering::Relaxed), written);
}

/// A gang drop whose victim cannot be released (or a crash before the
/// release) must not leave the victim's members without their siblings.
#[test]
fn unreleased_victim_keeps_its_gang_whole() {
    let paths = devices("victim_gang", 1, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    {
        let e = Engine::open(manual(&paths)).unwrap();
        store(&e, &keys[..1], &mut objs(&[20 << 20], 0));
        store(&e, &keys[1..], &mut objs(&[20 << 20], 1)); // another segment
        store(&e, &[k(9)], &mut objs(&[20 << 20], 9));
        let victim = entry(&e, &keys[0]).unwrap().seg;
        assert_ne!(victim, entry(&e, &keys[1]).unwrap().seg);
        dev(&e, 0).faults.fail_release.store(true, Ordering::SeqCst);
        assert!(!e.inner.reclaim_segment(0, victim));
        dev(&e, 0)
            .faults
            .fail_release
            .store(false, Ordering::SeqCst);
    } // a crash
    let e = reopen(&paths);
    let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
    assert!(back[0] == back[1], "half a gang came back: {back:?}");
}

/// A delete whose second chunk fails on every device: only the first
/// chunk's keys are tombstoned; counters count tombstones.
#[test]
fn partly_failed_delete_announces_only_durable_keys() {
    let paths = devices("partial_delete", 1, 4);
    let keys: Vec<Key> = (0..4097).map(k).collect();
    let (first, last) = (keys[0].clone(), keys[4096].clone());
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(
            &e,
            &[first.clone(), last.clone()],
            &mut objs(&[4096, 4096], 1),
        );
        e.pop_events();
        *lock(&dev(&e, 0).faults.tombstone_writes_left) = Some(1);
        e.delete(&keys);
        let deleted: Vec<Key> = e
            .pop_events()
            .into_iter()
            .filter(|ev| matches!(ev.kind, EventKind::Deleted))
            .flat_map(|ev| ev.keys)
            .collect();
        // The failed write fails the only device, so the rolled-back key
        // cannot go back into the index: announced deleted, uncharged.
        assert!(deleted.contains(&first) && deleted.contains(&last));
        assert_eq!(e.usage().0, 0);
        let s = stats(&e);
        assert_eq!((s.deleted_tombstoned, s.delete_io_errors), (4096, 1));
        e.close();
    }
    let e = reopen(&paths);
    assert!(entry(&e, &first).is_none());
    // Back with its device (it was never tombstoned).
    assert!(entry(&e, &last).is_some());
}

/// Tombstone counters count tombstones, not chunks times keys.
#[test]
fn multi_chunk_delete_counts_each_tombstone_once() {
    let e = Engine::open(cfg(&devices("chunk_count", 2, 4))).unwrap();
    let keys: Vec<Key> = (0..4097).map(k).collect();
    e.delete(&keys);
    let s = stats(&e);
    assert_eq!(s.deleted_tombstoned, 2 * 4097);
    assert_eq!(s.tombstone_bytes, TOMBSTONE_BYTES * 2 * 4097);
}

const MIB: usize = 1 << 20;

/// `(object size, world size, pieces)` on 8 devices: the rule's examples.
const PIECE_ROWS: [(usize, u64, usize); 9] = [
    (80 * MIB, 1, 8),
    (40 * MIB, 2, 4),
    (20 * MIB, 4, 2),
    (32 * MIB, 1, 4),
    (16 * MIB, 2, 2),
    (10 * MIB, 8, 1),
    (8 * MIB, 4, 1),
    (4 * MIB, 8, 1),
    (MIB, 8, 1),
];

fn sb_version(path: &str) -> u32 {
    let mut b = [0u8; 12];
    std::fs::File::open(path)
        .unwrap()
        .read_exact_at(&mut b, 0)
        .unwrap();
    u32::from_le_bytes(b[8..12].try_into().unwrap())
}

#[test]
fn piece_rule_matches_the_examples() {
    for (size, world, p) in PIECE_ROWS {
        for n in [size as u64, size as u64 + 4097] {
            let s = piece_sizes(n, world, 8);
            assert_eq!((s.len(), s.iter().sum::<u64>()), (p, n));
            assert!(s[..p - 1].iter().all(|x| x % 4096 == 0));
        }
    }
}

#[test]
fn pieces_round_trip_on_distinct_devices() {
    for (row, (size, world, p)) in PIECE_ROWS.into_iter().enumerate() {
        for extra in [0, 4097] {
            let paths = devices(&format!("pieces_rt{row}_{extra}"), 8, 5);
            let n = size + extra;
            let keys: Vec<Key> = (0..world).map(|r| key(1, r, world, 0)).collect();
            let sizes = vec![n; world as usize];
            {
                let e = Engine::open(cfg(&paths)).unwrap();
                store(&e, &keys, &mut objs(&sizes, 3));
                let mut devs = Vec::new();
                for k in &keys {
                    let en = entry(&e, k).unwrap();
                    assert_eq!((en.spots().len(), en.length), (p, n as u64));
                    devs.extend(en.spots().iter().map(|s| s.0));
                }
                devs.sort_unstable();
                devs.dedup();
                assert_eq!(devs.len(), world as usize * p, "row {row}");
                assert_eq!(e.usage().0, world * n as u64);
                assert!(e.list_keys(None).iter().all(|(_, s)| *s == n as u64));
                assert_eq!(e.status().objects, world as usize);
                e.close();
            }
            let v = if p > 1 { 5 } else { 4 };
            assert!(paths.iter().all(|x| sb_version(x) == v), "row {row}");
            let e = reopen(&paths);
            let mut out = zeros(&sizes);
            assert_eq!(load(&e, &keys, &mut out), vec![true; world as usize]);
            for (o, mut want) in out.iter_mut().zip(objs(&sizes, 3)) {
                assert!(o.bytes() == want.bytes(), "row {row}");
            }
        }
    }
}

/// Four devices; chunk 1 is two ranks of two 8 MiB pieces, chunk 2 one
/// whole 1 MiB object.
fn split_chunk(name: &str) -> (Pool, Engine, Vec<Key>, Key) {
    let paths = devices(name, 4, 5);
    let e = Engine::open(cfg(&paths)).unwrap();
    let keys = vec![key(1, 0, 2, 0), key(1, 1, 2, 0)];
    store(&e, &keys, &mut objs(&[16 * MIB + 4097; 2], 1));
    store(&e, &[k(2)], &mut objs(&[MIB], 2));
    assert_eq!(entry(&e, &keys[0]).unwrap().pieces.len(), 2);
    (paths, e, keys, k(2))
}

/// `ev`'s task id, after checking each key is the submitted one at its
/// position and the positions are `want`.
fn task_of(ev: &Event, keys: &[Key], want: &[usize]) -> u64 {
    let (id, pos) = ev.task.as_ref().expect("a task event");
    assert_eq!(pos.len(), ev.keys.len());
    for (j, &p) in pos.iter().enumerate() {
        assert_eq!(ev.keys[j], keys[p]);
    }
    let mut got = pos.clone();
    got.sort();
    assert_eq!(got, want);
    *id
}

#[test]
fn task_events_carry_their_task_and_key_positions() {
    // In-task duplicates, misses and split objects keep their positions;
    // touches carry no task.
    let paths = devices("task_events", 4, 5);
    let e = Engine::open(cfg(&paths)).unwrap();
    let keys = vec![k(1), key(3, 0, 2, 0), k(1), key(3, 1, 2, 0), k(2)];
    let big = 16 * MIB + 4097;
    store(&e, &keys, &mut objs(&[MIB, big, MIB, big, MIB], 1));
    assert_eq!(entry(&e, &keys[1]).unwrap().pieces.len(), 2);
    let ev = e.pop_events();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].kind, EventKind::Stored);
    let stored = task_of(&ev[0], &keys, &[0, 1, 3, 4]);
    let probe = vec![k(9), keys[3].clone(), k(1), keys[1].clone()];
    let hits = load(&e, &probe, &mut zeros(&[MIB, big, MIB, big]));
    assert_eq!(hits, vec![false, true, true, true]);
    e.touch(&[k(2)]);
    let ev = e.pop_events();
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[0].kind, EventKind::Accessed);
    assert_ne!(task_of(&ev[0], &probe, &[1, 2, 3]), stored);
    assert!(ev[1].task.is_none());
    assert_eq!(ev[1].keys, vec![k(2)]);
}

fn gone_after_reopen(paths: &[String], keys: &[Key], other: &Key) -> Stats {
    let e = reopen(paths);
    assert_eq!(lookup(&e, keys), vec![false; keys.len()]);
    assert_eq!(lookup(&e, std::slice::from_ref(other)), vec![true]);
    stats(&e)
}

#[test]
fn missing_piece_drops_the_object_and_its_gang() {
    let (paths, e, keys, other) = split_chunk("piece_missing");
    let (slot, seg, off, ..) = entry(&e, &keys[0]).unwrap().pieces[1];
    let at = dev(&e, slot).segment_offset(seg) + off;
    e.close();
    drop(e);
    corrupt(&paths[slot], at, &[0u8; 4096]);
    // The partial rank 0 and its sibling rank 1 are tombstoned together.
    assert_eq!(gone_after_reopen(&paths, &keys, &other).gang_tombstoned, 2);
    gone_after_reopen(&paths, &keys, &other);
}

#[test]
fn piece_on_a_failed_device_drops_the_gang() {
    let (paths, e, keys, _) = split_chunk("piece_failed_dev");
    let slot = entry(&e, &keys[0]).unwrap().pieces[1].0;
    e.close();
    drop(e);
    std::fs::rename(&paths[slot], format!("{}.away", paths[slot])).unwrap();
    let e = reopen(&paths);
    assert!(e.inner.slots[slot].failed());
    assert_eq!(lookup(&e, &keys), vec![false, false]);
}

#[test]
fn torn_piece_drops_the_object_and_its_gang() {
    let (paths, e, keys, other) = split_chunk("piece_torn");
    let (slot, seg, off, ..) = entry(&e, &keys[0]).unwrap().pieces[1];
    let at = dev(&e, slot).segment_offset(seg) + off + 2 * 4096;
    e.close();
    drop(e);
    corrupt(&paths[slot], at, &[0xff; 4096]);
    {
        let e = reopen(&paths);
        assert_eq!(lookup(&e, &keys), vec![true, true]);
        let mut out = zeros(&[16 * MIB + 4097; 2]);
        assert!(!load(&e, &keys, &mut out)[0]);
        assert!(keys.iter().all(|k| entry(&e, k).is_none()));
        // The torn piece's run drops the gang; another run may finish the
        // load before that run's tombstones are written.
        let s = wait(&e, |st| {
            (st.stats.gang_tombstoned >= 2).then(|| st.stats.clone())
        });
        assert_eq!((s.torn_dropped, s.gang_tombstoned), (2, 2));
        e.close();
    }
    gone_after_reopen(&paths, &keys, &other);
}

#[test]
fn reclaiming_one_piece_drops_all_pieces_and_the_gang() {
    let (paths, e, keys, other) = split_chunk("piece_reclaim");
    let (slot, seg, ..) = entry(&e, &keys[0]).unwrap().pieces[1];
    {
        let mut ds = dev(&e, slot).state();
        ds.segments[seg].state = SegState::Sealed;
        ds.open_seg = None;
    }
    assert!(e.inner.reclaim_segment(slot, seg));
    assert!(keys.iter().all(|k| entry(&e, k).is_none()));
    let ident = identity_hash(&keys[0]);
    assert!(lock(&e.inner.st)
        .seg_objects
        .iter()
        .flatten()
        .all(|s| !s.contains(&ident)));
    assert_eq!(stats(&e).gang_tombstoned, 2);
    assert_eq!(e.usage().0, MIB as u64);
    e.close();
    drop(e);
    gone_after_reopen(&paths, &keys, &other);
}

#[test]
fn failed_device_drops_every_object_with_a_piece_there() {
    let (_paths, e, keys, _) = split_chunk("piece_fail_dev");
    let slot = entry(&e, &keys[0]).unwrap().pieces[1].0;
    e.inner.fail_device(slot);
    assert!(keys.iter().all(|k| entry(&e, k).is_none()));
}

#[test]
fn delete_and_restore_of_a_split_object() {
    let (paths, e, keys, _) = split_chunk("piece_delete");
    e.delete(&keys[..1]);
    e.close();
    drop(e);
    {
        let e = reopen(&paths);
        assert_eq!(lookup(&e, &keys), vec![false, true]);
        e.unlock(&keys[1..]);
        store(&e, &keys[..1], &mut objs(&[16 * MIB + 4097], 1));
        e.close();
    }
    let e = reopen(&paths);
    let mut out = zeros(&[16 * MIB + 4097; 2]);
    assert_eq!(load(&e, &keys, &mut out), vec![true, true]);
    for (c, o) in out.iter_mut().enumerate() {
        assert!(o.bytes() == Obj::new(16 * MIB + 4097, 1 + c as u64).bytes());
    }
}

// ----------------------------------------------------------------------
// Review fixes: pieces, gangs, rollback, reclaim.
// ----------------------------------------------------------------------

fn read_header(path: &str, at: u64) -> crate::format::RecordHeader {
    let mut b = vec![0u8; OBJECT_HEADER_BYTES];
    std::fs::File::open(path)
        .unwrap()
        .read_exact_at(&mut b, at)
        .unwrap();
    crate::format::decode_record_header(&b).unwrap()
}

fn spot_at(e: &Engine, s: Spot) -> u64 {
    dev(e, s.0).segment_offset(s.1) + s.2
}

/// Superblock copy `copy` (0 or 1) rewritten with format version `v`.
fn set_sb_version(path: &str, copy: u64, v: u32) {
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let at = copy * crate::format::SUPERBLOCK_BYTES as u64;
    let mut b = [0u8; 84];
    f.read_exact_at(&mut b, at).unwrap();
    b[8..12].copy_from_slice(&v.to_le_bytes());
    let crc = crate::format::crc32(&b[..80]);
    b[80..84].copy_from_slice(&crc.to_le_bytes());
    f.write_all_at(&b, at).unwrap();
}

fn sb_version_at(path: &str, copy: u64) -> u32 {
    let mut b = [0u8; 12];
    std::fs::File::open(path)
        .unwrap()
        .read_exact_at(&mut b, copy * crate::format::SUPERBLOCK_BYTES as u64)
        .unwrap();
    u32::from_le_bytes(b[8..12].try_into().unwrap())
}

fn seal(e: &Engine, slot: usize, seg: usize) {
    let mut ds = dev(e, slot).state();
    ds.segments[seg].state = SegState::Sealed;
    if ds.open_seg == Some(seg) {
        ds.open_seg = None;
    }
}

/// The first half of a delete of `key`: the entry leaves the index and
/// its bytes stay charged until the delete is announced or rolled back.
#[allow(clippy::type_complexity)]
fn delete_first_half(e: &Engine, key: &Key) -> (u64, Vec<(Ident, Option<u64>)>, Saved) {
    let ident = identity_hash(key);
    let mut st = lock(&e.inner.st);
    let seq = e.inner.new_seq();
    let en = st.index.get(&ident).unwrap().clone();
    let gang = st.gangs[&en.gang].iter().copied().collect();
    let prev = st.deleted.insert(ident, seq);
    Inner::drop_locked(&mut st, vec![ident], false, None, None);
    (seq, vec![(ident, prev)], vec![(ident, en, gang)])
}

/// Device 1 holds piece 1 of a store at seq S; the engine restarts
/// without it and reissues S for a new store of the same key. When the
/// device returns, recovery must not join the two writes' pieces.
#[test]
fn seq_reuse_never_joins_pieces_of_two_writes() {
    let paths = devices("seq_reuse", 3, 5);
    let x = k(1);
    let n = 16 * MIB + 4097;
    let (seq, seg_at) = {
        let e = Engine::open(cfg(&paths)).unwrap();
        *lock(&e.inner.force_target) = Some((0, 0));
        store(&e, std::slice::from_ref(&x), &mut objs(&[n], 1));
        let en = entry(&e, &x).unwrap();
        assert_eq!((en.pieces[0].0, en.pieces[1].0), (0, 1));
        let at = dev(&e, 0).segment_offset(en.pieces[0].1);
        e.close();
        (en.seq, at)
    };
    // Piece 0's segment was released, and device 1 is away: the clock
    // restarts below the first store's seq.
    corrupt(&paths[0], seg_at, &[0u8; 4096]);
    let away = format!("{}.away", paths[1]);
    std::fs::rename(&paths[1], &away).unwrap();
    {
        let e = reopen(&paths);
        *lock(&e.inner.force_target) = Some((0, 0));
        store(&e, std::slice::from_ref(&x), &mut objs(&[n], 2));
        let en = entry(&e, &x).unwrap();
        assert_eq!(en.seq, seq, "the scenario needs the seq reissued");
        assert_eq!((en.pieces[0].0, en.pieces[1].0), (0, 2));
        e.close();
    }
    std::fs::rename(&away, &paths[1]).unwrap();
    let e = reopen(&paths);
    let mut out = zeros(&[n]);
    let hit = load(&e, std::slice::from_ref(&x), &mut out)[0];
    assert!(hit, "the second write is whole");
    assert!(
        out[0].bytes() == Obj::new(n, 2).bytes(),
        "pieces of two writes joined"
    );
}

/// A whole object whose key ends in bytes that look like a piece suffix
/// is still a whole object after a reopen, and the pool stays v4.
#[test]
fn key_ending_like_a_piece_suffix_is_not_a_piece() {
    let paths = devices("suffix_key", 2, 4);
    let base = String::from_utf8(k(1).to_vec()).unwrap();
    let keys: Vec<Key> = ["\0\0\0\x02\0", "\0\0\0\x02\0abcdefgh"]
        .iter()
        .map(|t| Key::from(format!("{base}@s{t}").into_bytes()))
        .collect();
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[MIB, MIB], 1));
        e.close();
    }
    assert!(paths.iter().all(|p| sb_version(p) == 4));
    let e = reopen(&paths);
    assert_eq!(lookup(&e, &keys), vec![true, true]);
}

/// The v4 to v5 switch stopped after the first superblock copy: the
/// next open repairs the second copy before anything else.
#[test]
fn half_done_v5_switch_is_repaired_at_open() {
    let paths = devices("sb_repair", 2, 5);
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, &[k(1)], &mut objs(&[16 * MIB], 1));
        e.close();
    }
    for p in paths.iter() {
        set_sb_version(p, 1, 4);
        assert_eq!((sb_version_at(p, 0), sb_version_at(p, 1)), (5, 4));
    }
    reopen(&paths).close();
    for p in paths.iter() {
        assert_eq!((sb_version_at(p, 0), sb_version_at(p, 1)), (5, 5));
    }
}

/// A split object dropped at runtime is tombstoned even alone in its
/// gang, and on a healthy device when piece 0's device failed; a failed
/// device that returns cannot bring it back.
#[test]
fn dropped_split_objects_are_always_tombstoned() {
    let paths = devices("split_tomb", 4, 5);
    let x = k(7);
    let n = 16 * MIB + 4097;
    let (paths2, e, keys, _) = split_chunk("split_tomb_gang");
    {
        let e = Engine::open(cfg(&paths)).unwrap();
        store(&e, std::slice::from_ref(&x), &mut objs(&[n], 1));
        let slot = entry(&e, &x).unwrap().pieces[1].0;
        e.inner.fail_device(slot);
        assert!(entry(&e, &x).is_none());
        assert_eq!(stats(&e).gang_tombstoned, 1);
        e.close();
    }
    assert_eq!(lookup(&reopen(&paths), &[x]), vec![false]);
    // Piece 0's device of rank 0 fails: rank 0 is tombstoned elsewhere.
    let slot = entry(&e, &keys[0]).unwrap().pieces[0].0;
    e.inner.fail_device(slot);
    assert_eq!(stats(&e).gang_tombstoned, 2);
    e.close();
    drop(e);
    assert_eq!(lookup(&reopen(&paths2), &keys), vec![false, false]);
}

/// Piece 1's device is full: it must not be retried onto piece 0's
/// device. The object is shed (counted once) and the store fails.
#[test]
fn piece_retry_never_shares_a_device() {
    let paths = devices("piece_dup_dev", 2, 5);
    let e = Engine::open(cfg(&paths)).unwrap();
    *lock(&e.inner.force_target) = Some((0, 0));
    dev(&e, 1).faults.full.store(true, Ordering::SeqCst);
    let (ok, _) = store_result(&e, &[k(1)], &mut objs(&[16 * MIB], 1));
    assert!(!ok);
    assert!(entry(&e, &k(1)).is_none());
    assert_eq!(stats(&e).shed, 1);
    // Both devices full: both pieces are shed, one object.
    dev(&e, 0).faults.full.store(true, Ordering::SeqCst);
    assert!(!store_result(&e, &[k(2)], &mut objs(&[16 * MIB], 2)).0);
    assert_eq!(stats(&e).shed, 2);
}

/// Recovery rejects a piece set whose pieces share a device.
#[test]
fn pieces_sharing_a_device_are_not_recovered() {
    let paths = devices("piece_dup_scan", 2, 5);
    let x = k(1);
    let n = 16 * MIB + 4097;
    let p1 = {
        let e = Engine::open(cfg(&paths)).unwrap();
        *lock(&e.inner.force_target) = Some((0, 0));
        store(&e, std::slice::from_ref(&x), &mut objs(&[n], 1));
        let p1 = entry(&e, &x).unwrap().pieces[1];
        assert_eq!(p1.0, 1);
        // A copy of piece 1 on piece 0's device.
        let at = spot_at(&e, p1);
        let h = read_header(&paths[1], at);
        let mut payload = vec![0u8; p1.3 as usize];
        std::fs::File::open(&paths[1])
            .unwrap()
            .read_exact_at(&mut payload, at + OBJECT_HEADER_BYTES as u64)
            .unwrap();
        let d0 = dev(&e, 0);
        let next = || e.inner.new_seq();
        let span = object_span(p1.3, e.inner.cfg.align_bytes);
        let (seg, off, epoch) = d0.allocate(span, &next, 0).unwrap().unwrap();
        let item = crate::device::WriteItem {
            payload: &payload,
            payload_hash: xxhash_rust::xxh3::xxh3_64(&payload),
            ident: h.ident,
            gang: h.gang,
            storage_key: &h.storage_key,
            seq: h.seq,
        };
        assert!(
            d0.write_run(d0.segment_offset(seg) + off, &[item], epoch)
                .unwrap()
                .0[0]
        );
        d0.write_done(seg);
        e.close();
        at
    };
    corrupt(&paths[1], p1, &[0u8; 4096]); // the real piece 1 is gone
    assert_eq!(lookup(&reopen(&paths), &[x]), vec![false]);
}

/// A piece read checks the header it gets: another version of the object
/// at the piece's location (same identity and length) fails the load.
#[test]
fn piece_read_checks_seq_and_epoch() {
    let paths = devices("piece_hdr", 2, 5);
    let x = k(1);
    let n = 16 * MIB + 4097;
    let e = Engine::open(cfg(&paths)).unwrap();
    *lock(&e.inner.force_target) = Some((0, 0));
    store(&e, std::slice::from_ref(&x), &mut objs(&[n], 1));
    let p1 = entry(&e, &x).unwrap().pieces[1];
    let at = spot_at(&e, p1);
    let h = read_header(&paths[1], at);
    for (epoch, seq) in [(h.epoch, h.seq + 5), (h.epoch + 5, h.seq)] {
        let hdr = crate::format::encode_record_header(
            crate::format::OBJ_MAGIC,
            epoch,
            seq,
            h.payload_len,
            &h.ident,
            h.gang,
            h.payload_hash,
            &h.storage_key,
        )
        .unwrap();
        corrupt(&paths[1], at, &hdr);
        let mut out = zeros(&[n]);
        assert_eq!(load(&e, std::slice::from_ref(&x), &mut out), vec![false]);
    }
}

/// A delete rolled back after reclaim freed one piece's segment cannot
/// restore the object: it is announced deleted and its bytes uncharged.
#[test]
fn rollback_without_a_piece_uncharges_the_object() {
    let paths = devices("rollback_piece", 2, 5);
    let x = k(1);
    let e = Engine::open(manual(&paths)).unwrap();
    *lock(&e.inner.force_target) = Some((0, 0));
    store(
        &e,
        std::slice::from_ref(&x),
        &mut objs(&[16 * MIB + 4097], 1),
    );
    let p1 = entry(&e, &x).unwrap().pieces[1];
    let (seq, previous, saved) = delete_first_half(&e, &x);
    seal(&e, p1.0, p1.1);
    assert!(e.inner.reclaim_segment(p1.0, p1.1));
    e.pop_events();
    e.inner.delete_rollback(seq, previous, saved);
    assert!(entry(&e, &x).is_none());
    assert_eq!(e.usage().0, 0);
    assert!(e.usage().2.is_empty());
    let ev = e.pop_events();
    assert!(ev
        .iter()
        .any(|v| v.kind == EventKind::Deleted && v.keys.contains(&x)));
}

/// A rollback that runs between reclaim's drop and its release must not
/// put the entry back into the segment being released.
#[test]
fn rollback_racing_a_release_does_not_restore() {
    let paths = devices("rollback_race", 1, 4);
    let x = k(1);
    let e = Engine::open(manual(&paths)).unwrap();
    store(&e, std::slice::from_ref(&x), &mut objs(&[20 * MIB], 1));
    store(&e, &[k(9)], &mut objs(&[20 * MIB], 9)); // seals x's segment
    let seg = entry(&e, &x).unwrap().seg;
    let (seq, previous, saved) = delete_first_half(&e, &x);
    let inner = e.inner.clone();
    *lock(&dev(&e, 0).faults.before_release) = Some(Box::new(move || {
        inner.delete_rollback(seq, previous, saved)
    }));
    assert!(e.inner.reclaim_segment(0, seg));
    assert!(entry(&e, &x).is_none(), "restored into a released segment");
    assert_eq!(e.usage().0, 20 * MIB as u64);
}

/// A gang drop whose sibling's tombstone never reached its device (a
/// crash between devices): recovery drops the surviving sibling too.
#[test]
fn half_tombstoned_gang_is_dropped_on_recovery() {
    let paths = devices("half_gang", 2, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    {
        let e = Engine::open(manual(&paths)).unwrap();
        store(&e, &keys, &mut objs(&[MIB; 2], 0));
        let (a, b) = (entry(&e, &keys[0]).unwrap(), entry(&e, &keys[1]).unwrap());
        assert_ne!(a.dev, b.dev);
        *lock(&dev(&e, b.dev).faults.tombstone_writes_left) = Some(0);
        seal(&e, a.dev, a.seg);
        assert!(e.inner.reclaim_segment(a.dev, a.seg));
        assert!(keys.iter().all(|x| entry(&e, x).is_none()));
    } // a crash
    let e = reopen(&paths);
    let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
    assert_eq!(back, vec![false, false], "half a gang came back");
}

/// A run whose hash jobs see the engine closing is failed, never written
/// with a skipped hash.
#[test]
fn store_while_closing_fails_without_writing() {
    let paths = devices("hash_closing", 2, 4);
    let e = Engine::open(cfg(&paths)).unwrap();
    e.inner.stopping.store(true, Ordering::SeqCst);
    assert!(!store_result(&e, &[k(1), k(2)], &mut objs(&[MIB; 2], 0)).0);
    assert!(lookup(&e, &[k(1), k(2)]).iter().all(|x| !x));
    let written: u64 = (0..2)
        .map(|i| dev(&e, i).bytes_written.load(Ordering::Relaxed))
        .sum();
    assert_eq!(written, 0);
    e.close();
}

/// Closing with stores still hashing or queued reports every task, and
/// what landed reads back after a reopen.
#[test]
fn close_with_stores_in_flight_reports_every_task() {
    let paths = devices("hash_inflight", 4, 8);
    let e = Engine::open(cfg(&paths)).unwrap();
    let mut held: Vec<Vec<Obj>> = (0..8).map(|c| objs(&[4 * MIB; 4], c)).collect();
    let ids: Vec<u64> = held
        .iter_mut()
        .enumerate()
        .map(|(c, o)| {
            let keys = (0..4).map(|j| k(c as u64 * 10 + j)).collect();
            let id = e.new_task_id();
            // SAFETY: `held` outlives the close below, which ends every task.
            unsafe { e.submit_store(id, keys, o.iter_mut().map(|x| x.raw()).collect()) };
            id
        })
        .collect();
    e.close();
    let results = e.pop_store_results();
    for id in ids {
        assert!(results.iter().any(|r| r.0 == id), "task {id} never ended");
    }
    let stored = e.list_keys(None).len();
    drop(e);
    let e = reopen(&paths);
    assert_eq!(e.list_keys(None).len(), stored);
    let keys: Vec<Key> = e.list_keys(None).into_iter().map(|x| x.0).collect();
    let mut out = zeros(&vec![4 * MIB; keys.len()]);
    assert!(load(&e, &keys, &mut out).iter().all(|x| *x));
}

/// The bench's 1 MiB tp8 shape: a request of 8 ranks x 16 chunks, stored
/// one row (rank) per call. Each row lands contiguously on one device, so
/// a load of the whole request is one run, one request, per device.
#[test]
fn tp_rows_load_as_one_run_per_device() {
    let paths = devices("tprows", 8, 4);
    let e = Engine::open(cfg(&paths)).unwrap();
    let rows: Vec<Vec<Key>> = (0..8)
        .map(|r| (0..16).map(|c| key(c, r, 8, 0)).collect())
        .collect();
    let flat: Vec<Key> = rows.concat();
    assert!(!lookup(&e, &flat).iter().any(|x| *x));
    for row in &rows {
        store(&e, row, &mut objs(&[MIB; 16], 0));
    }
    let reads: Vec<Read> = flat
        .iter()
        .enumerate()
        .map(|(i, key)| {
            let en = entry(&e, key).unwrap();
            Read {
                dev: en.dev,
                seg: en.seg,
                off: en.off,
                j: i % 16,
                i,
                key: key.clone(),
                ident: identity_hash(key),
                ptr: 0,
                length: en.length,
                verify: false,
                epoch: en.epoch,
                agg: None,
                check: (en.epoch, en.seq, 0, 1),
            }
        })
        .collect();
    let runs = e.inner.read_runs(reads);
    assert_eq!(runs.len(), 8);
    assert!(runs.iter().all(|r| r.len() == 16));
}

/// Two closes at once: neither returns while a request is still in the
/// kernel (the shell frees the buffer exports once close returns).
#[test]
fn concurrent_closes_both_wait_for_the_ring() {
    let e = Arc::new(Engine::open(cfg(&devices("close2", 1, 2))).unwrap());
    let mut fds = [0i32; 2];
    // SAFETY: `fds` has room for the two pipe ends.
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let released = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicBool::new(false));
    dev(&e, 0).submit(
        Box::new(Gate {
            rfd: fds[0],
            buf: Box::new([0]),
            started: started.clone(),
            done: released.clone(),
        }),
        1,
        1,
        true,
    );
    // A close that comes first fails the still-queued op without I/O; the
    // property is about a started op, which the ring loop keeps live (and
    // its stop waits for) until its request completes.
    while !started.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
    let closes: Vec<_> = (0..2)
        .map(|_| {
            let e = e.clone();
            std::thread::spawn(move || e.close())
        })
        .collect();
    std::thread::sleep(Duration::from_millis(300));
    let early = closes.iter().filter(|t| t.is_finished()).count();
    // SAFETY: writes one byte from a valid local to the pipe we own.
    assert_eq!(unsafe { libc::write(fds[1], [1u8].as_ptr().cast(), 1) }, 1);
    for t in closes {
        t.join().unwrap();
    }
    assert!(released.load(Ordering::SeqCst));
    // SAFETY: both fds are ours and no request uses them any more.
    unsafe {
        libc::close(fds[0]);
        libc::close(fds[1]);
    }
    assert_eq!(early, 0, "a close returned while a request was in flight");
}

/// The eventfd counter (0 when nothing was written), without blocking.
fn efd_count(fd: i32) -> u64 {
    let mut v = 0u64;
    // SAFETY: reads 8 bytes into a valid local from our nonblocking eventfd.
    let n = unsafe { libc::read(fd, (&mut v as *mut u64).cast(), 8) };
    if n == 8 {
        v
    } else {
        0
    }
}

/// A submit after close started is refused without touching the
/// eventfds, which the shell closes once close returns.
#[test]
fn submit_after_close_never_notifies() {
    // SAFETY: plain syscalls; the fds are checked below.
    let (sfd, lfd) = unsafe {
        (
            libc::eventfd(0, libc::EFD_NONBLOCK),
            libc::eventfd(0, libc::EFD_NONBLOCK),
        )
    };
    assert!(sfd >= 0 && lfd >= 0);
    let e = Engine::open(Config {
        store_efd: sfd,
        load_efd: lfd,
        ..cfg(&devices("lateclose", 1, 2))
    })
    .unwrap();
    store(&e, &[k(1)], &mut objs(&[8192], 1));
    e.close();
    efd_count(sfd);
    let mut o = objs(&[8192], 2);
    let s = e.new_task_id();
    // SAFETY: `o` outlives the engine's use of it (refused at once).
    unsafe { e.submit_store(s, vec![k(2)], o.iter_mut().map(|x| x.raw()).collect()) };
    let mut z = zeros(&[8192]);
    let l = e.new_task_id();
    // SAFETY: as above.
    unsafe { e.submit_load(l, vec![k(1)], z.iter_mut().map(|x| x.raw()).collect()) };
    assert_eq!((efd_count(sfd), efd_count(lfd)), (0, 0));
    assert!(e.pop_store_results().contains(&(s, false, 0)));
    assert!(e.pop_load_results().contains(&(l, vec![false])));
    // SAFETY: our fds; the engine is closed and refuses to write them.
    unsafe {
        libc::close(sfd);
        libc::close(lfd);
    }
}

/// A hash job that panics fails its run (never retried elsewhere with a
/// missing hash) and the device's run order moves on.
#[test]
fn panicking_hash_job_fails_its_run_and_order_moves_on() {
    let e = Engine::open(cfg(&devices("hashpanic", 2, 4))).unwrap();
    *lock(&e.inner.force_target) = Some((0, 0));
    let r = store_result(&e, &[k(1), k(2)], &mut objs(&[PANIC_HASH_LEN, 8192], 1));
    assert!(!r.0);
    assert_eq!(lookup(&e, &[k(1), k(2)]), vec![false, false]);
    store(&e, &[k(3)], &mut objs(&[8192], 3));
    assert_eq!(lookup(&e, &[k(3)]), vec![true]);
}

// ---- Review round 1 (docs: kvlog_bench/results/review/r1/ledger.md) ----

/// F3: a piece that is not its object's last finishes nothing; only the
/// call that ends the task completes it, once.
#[test]
fn task_completes_once() {
    let t = Task::new(1, 1, 1, false);
    assert!(!t.finish(Vec::new()));
    assert!(t.finish(vec![(true, Some(k(1)), 1, 0, [0; 16])]));
    assert!(
        !t.finish(Vec::new()),
        "an empty finish completed the task again"
    );
}

/// F1: with one of four devices failed, a split store still has a device
/// per piece: the piece count follows the healthy devices.
#[test]
fn degraded_pool_still_splits_objects() {
    let paths = devices("degraded_split", 4, 5);
    let e = Engine::open(cfg(&paths)).unwrap();
    e.inner.fail_device(3);
    let x = k(1);
    let n = 32 * MIB + 4097;
    assert!(
        store_result(&e, std::slice::from_ref(&x), &mut objs(&[n], 1)).0,
        "a split store failed on a degraded pool"
    );
    let en = entry(&e, &x).unwrap();
    assert_eq!(en.pieces.len(), 3);
    assert!(en.pieces.iter().all(|s| s.0 != 3));
    let mut out = zeros(&[n]);
    assert_eq!(load(&e, &[x], &mut out), vec![true]);
    assert!(out[0].bytes() == objs(&[n], 1)[0].bytes());
}

/// F2: a load in flight pins its segment: reclaim may drop the objects
/// but releases the segment only after the read is back.
#[test]
fn reclaim_waits_for_a_pinned_read() {
    let paths = devices("read_pin", 1, 4);
    let e = Engine::open(Config {
        reclaim_lock_wait_ms: 50,
        ..manual(&paths)
    })
    .unwrap();
    let x = k(1);
    store(&e, std::slice::from_ref(&x), &mut objs(&[20 * MIB], 1));
    store(&e, &[k(9)], &mut objs(&[20 * MIB], 9)); // seals x's segment
    let seg = entry(&e, &x).unwrap().seg;
    let d = dev(&e, 0);
    d.faults.stall.set(true);
    let mut out = zeros(&[20 * MIB]);
    let id = e.new_task_id();
    // SAFETY: `out` outlives the wait for the result below.
    unsafe { e.submit_load(id, vec![x.clone()], vec![out[0].raw()]) };
    let released = e.inner.reclaim_segment(0, seg);
    let state = d.state().segments[seg].state;
    d.faults.stall.set(false);
    let hits = wait(&e, |st| {
        let i = st.load_results.iter().position(|r| r.0 == id)?;
        Some(st.load_results.remove(i).1)
    });
    assert!(
        !released && state != SegState::Free,
        "released under a read"
    );
    assert_eq!(hits, vec![true]);
    assert!(out[0].bytes() == objs(&[20 * MIB], 1)[0].bytes());
    assert!(e.inner.reclaim_segment(0, seg));
}

/// F4: a second store of a key whose first store is still in flight
/// writes nothing, so a failed later write cannot hide (or, for a split
/// object, break) the earlier one at recovery. It fails (review r2
/// C-dedup): the first write may still fail.
#[test]
fn store_of_a_key_in_flight_writes_nothing() {
    let paths = devices("inflight_dup", 2, 5);
    let e = Engine::open(cfg(&paths)).unwrap();
    let x = k(1);
    let n = 16 * MIB + 4097;
    let (mut a, mut b) = (objs(&[n], 1), objs(&[n], 1));
    for i in 0..2 {
        dev(&e, i).faults.stall.set(true);
    }
    let ids = [e.new_task_id(), e.new_task_id()];
    // SAFETY: `a` and `b` outlive the waits for the results below.
    unsafe {
        e.submit_store(ids[0], vec![x.clone()], vec![a[0].raw()]);
        e.submit_store(ids[1], vec![x.clone()], vec![b[0].raw()]);
    }
    let inflight = lock(&e.inner.st).inflight.len();
    for i in 0..2 {
        dev(&e, i).faults.stall.set(false);
    }
    let mut oks = Vec::new();
    for id in ids {
        oks.push(wait(&e, |st| {
            let i = st.store_results.iter().position(|r| r.0 == id)?;
            Some(st.store_results.remove(i).1)
        }));
    }
    assert_eq!(inflight, 1, "both stores were written");
    assert_eq!(oks, vec![true, false]);
}

/// F6: a copy that landed on a device failing under it is retried
/// elsewhere with the same seq; its orphan is still on the media, so a
/// gang drop of the indexed copy must tombstone it even when the gang
/// lies wholly in the victim.
#[test]
fn retried_copy_on_a_failed_device_is_tombstoned() {
    let paths = devices("orphan_copy", 2, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    {
        let e = Engine::open(Config {
            fail_threshold: 1,
            ..manual(&paths)
        })
        .unwrap();
        dev(&e, 0)
            .faults
            .fail_during_write
            .store(true, Ordering::SeqCst);
        *lock(&e.inner.force_target) = Some((0, 0));
        store(&e, &keys[..1], &mut objs(&[MIB], 0)); // lands on 0, retried on 1
        store(&e, &keys[1..], &mut objs(&[MIB], 1));
        let (a, b) = (entry(&e, &keys[0]).unwrap(), entry(&e, &keys[1]).unwrap());
        assert_eq!((a.dev, b.dev, a.seg), (1, 1, b.seg));
        seal(&e, 1, a.seg);
        assert!(e.inner.reclaim_segment(1, a.seg));
        e.close();
    }
    let e = reopen(&paths);
    let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
    assert_eq!(back, vec![false, false], "the orphan copy came back");
}

/// F7: a delete rolled back after reclaim dropped a sibling of the
/// deleted key must not restore half a gang.
#[test]
fn rollback_never_restores_half_a_gang() {
    let paths = devices("rollback_gang", 1, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    let e = Engine::open(manual(&paths)).unwrap();
    store(&e, &keys[..1], &mut objs(&[20 * MIB], 0));
    store(&e, &keys[1..], &mut objs(&[20 * MIB], 1));
    store(&e, &[k(9)], &mut objs(&[20 * MIB], 9)); // seals keys[1]'s segment
    let sib = entry(&e, &keys[1]).unwrap().seg;
    let (seq, previous, saved) = delete_first_half(&e, &keys[0]);
    assert!(e.inner.reclaim_segment(0, sib));
    e.inner.delete_rollback(seq, previous, saved);
    assert!(entry(&e, &keys[0]).is_none(), "half a gang restored");
    assert_eq!(e.usage().0, 20 * MIB as u64);
}

/// F10: a victim whose gang reaches another segment is released only
/// once a tombstone of that gang landed; until then it stays, so neither
/// member can come back alone.
#[test]
fn cross_segment_gang_waits_for_its_tombstones() {
    let paths = devices("owed_tombs", 2, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    let e = Engine::open(manual(&paths)).unwrap();
    *lock(&e.inner.force_target) = Some((0, 0));
    store(&e, &keys[..1], &mut objs(&[20 * MIB], 0));
    store(&e, &[k(9)], &mut objs(&[20 * MIB], 9)); // seals the victim
    *lock(&e.inner.force_target) = Some((0, 1));
    store(&e, &keys[1..], &mut objs(&[MIB], 1));
    *lock(&e.inner.force_target) = None;
    let (a, b) = (entry(&e, &keys[0]).unwrap(), entry(&e, &keys[1]).unwrap());
    assert_eq!((a.dev, b.dev), (0, 1));
    for i in 0..2 {
        dev(&e, i).faults.full.store(true, Ordering::SeqCst);
    }
    let first = e.inner.reclaim_segment(0, a.seg);
    let state = dev(&e, 0).state().segments[a.seg].state;
    for i in 0..2 {
        dev(&e, i).faults.full.store(false, Ordering::SeqCst);
    }
    assert!(
        !first && state != SegState::Free,
        "released without a tombstone"
    );
    assert!(e.inner.reclaim_segment(0, a.seg));
    assert!(stats(&e).gang_tombstoned > 0);
    drop(e); // a crash
    let e = reopen(&paths);
    let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
    assert_eq!(back, vec![false, false]);
}

/// F17: a victim whose drop keeps failing (a locked gang) carries its
/// tombstones once, not on every pass.
#[test]
fn blocked_victim_carries_its_tombstones_once() {
    let paths = devices("carry_once", 1, 8);
    let keys: Vec<Key> = (0..3).map(k).collect();
    let e = Engine::open(Config {
        reclaim_lock_wait_ms: 10,
        ..manual(&paths)
    })
    .unwrap();
    store(&e, &keys, &mut objs(&[20 << 20; 3], 0));
    e.delete(&keys[..1]);
    store(&e, &[k(9)], &mut objs(&[20 << 20], 9)); // seal the tombstone
    let d = dev(&e, 0);
    let tomb = (0..8)
        .find(|&i| !d.state().segments[i].tombstones.is_empty())
        .unwrap();
    assert!(!e.inner.needed_tombstones(0, tomb).is_empty());
    let held: Vec<Key> = {
        let st = lock(&e.inner.st);
        st.index
            .values()
            .filter(|x| x.seg == tomb)
            .map(|x| x.key.clone())
            .collect()
    };
    assert!(!held.is_empty());
    assert!(lookup(&e, &held).iter().all(|h| *h));
    assert!(!e.inner.reclaim_segment(0, tomb));
    assert!(!e.inner.reclaim_segment(0, tomb));
    assert_eq!(stats(&e).tombstones_carried, 1);
    e.unlock(&held);
    assert!(e.inner.reclaim_segment(0, tomb));
    assert_eq!(stats(&e).tombstones_carried, 1);
}

/// F18: finished deletes leave no runtime state behind.
#[test]
fn finished_deletes_are_forgotten() {
    let e = Engine::open(cfg(&devices("deleted_gc", 1, 4))).unwrap();
    for c in 0..20 {
        store(&e, &[k(c)], &mut objs(&[4096], c));
        e.delete(&[k(c)]);
    }
    assert_eq!(lock(&e.inner.st).deleted.len(), 0);
}

/// F19: an I/O error while reserving tombstone space counts toward the
/// device's error streak; it does not fail every delete forever.
#[test]
fn delete_io_errors_count_toward_failure() {
    let paths = devices("delete_eio", 2, 4);
    let e = Engine::open(Config {
        fail_threshold: 2,
        ..cfg(&paths)
    })
    .unwrap();
    store(&e, &[k(1)], &mut objs(&[4096], 1));
    let x = entry(&e, &k(1)).unwrap().dev;
    let bad = 1 - x;
    dev(&e, bad)
        .faults
        .fail_writes
        .store(true, Ordering::SeqCst);
    e.delete(&[k(1)]);
    e.delete(&[k(1)]);
    assert!(
        dev(&e, bad).failed(),
        "a device that fails every delete stays healthy"
    );
    e.delete(&[k(1)]);
    assert!(entry(&e, &k(1)).is_none());
}

/// Keys whose identity puts them on device `want` of 2 (hash placement).
fn on_device(want: usize, from: u64) -> Key {
    (from..)
        .map(k)
        .find(|x| u64::from_le_bytes(identity_hash(x)[..8].try_into().unwrap()) % 2 == want as u64)
        .unwrap()
}

/// F5: an object a reclaim dropped while its task waited for another one
/// (one rank of a gang whose other rank is still queued) is not reported
/// stored: the task fails and announces only what is still indexed.
#[test]
fn object_dropped_before_its_task_ends_fails_the_task() {
    let paths = devices("drop_in_task", 2, 4);
    let e = Engine::open(Config {
        placement: Placement::Hash,
        ..manual(&paths)
    })
    .unwrap();
    let (a, b) = (on_device(0, 0), on_device(1, 0));
    dev(&e, 1).faults.stall.set(true);
    let mut data = objs(&[MIB, MIB], 0);
    let id = e.new_task_id();
    // SAFETY: `data` outlives the wait for the result below.
    unsafe {
        e.submit_store(
            id,
            vec![a.clone(), b.clone()],
            data.iter_mut().map(|o| o.raw()).collect(),
        )
    };
    let seg = wait(&e, |st| st.index.get(&identity_hash(&a)).map(|x| x.seg));
    seal(&e, 0, seg);
    assert!(e.inner.reclaim_segment(0, seg));
    dev(&e, 1).faults.stall.set(false);
    let (ok, bytes) = wait(&e, |st| {
        let i = st.store_results.iter().position(|r| r.0 == id)?;
        let r = st.store_results.remove(i);
        Some((r.1, r.2))
    });
    assert!(!ok, "reported success without one of its objects");
    assert_eq!(bytes, MIB as u64);
    let stored: Vec<Key> = e
        .pop_events()
        .into_iter()
        .filter(|v| v.kind == EventKind::Stored)
        .flat_map(|v| v.keys)
        .collect();
    assert_eq!(stored, vec![b]);
}

/// Review r2 C-dedup: a store whose key another task has in flight cannot
/// count that key as stored; the other write may still fail.
#[test]
fn store_deduped_against_a_write_in_flight_fails() {
    let paths = devices("inflight_fail", 2, 4);
    let e = Engine::open(manual(&paths)).unwrap();
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    let (mut a, mut ab) = (objs(&[MIB], 0), objs(&[MIB, MIB], 0));
    *lock(&e.inner.force_target) = Some((0, 0));
    dev(&e, 0).faults.stall.set(true);
    let ids = [e.new_task_id(), e.new_task_id()];
    // SAFETY: `a` and `ab` outlive the waits for the results below.
    unsafe { e.submit_store(ids[0], keys[..1].to_vec(), vec![a[0].raw()]) };
    *lock(&e.inner.force_target) = Some((0, 1));
    // SAFETY: as above.
    unsafe {
        e.submit_store(
            ids[1],
            keys.to_vec(),
            ab.iter_mut().map(|o| o.raw()).collect(),
        )
    };
    let result = |id: u64| {
        wait(&e, |st| {
            let i = st.store_results.iter().position(|r| r.0 == id)?;
            Some(st.store_results.remove(i).1)
        })
    };
    let second = result(ids[1]);
    assert_eq!(entry(&e, &keys[1]).map(|x| x.dev), Some(1));
    // The write fails, and its retry finds no space.
    dev(&e, 0).faults.fail_writes.store(true, Ordering::SeqCst);
    for i in 0..2 {
        dev(&e, i).faults.full.store(true, Ordering::SeqCst);
    }
    dev(&e, 0).faults.stall.set(false);
    assert!(!result(ids[0]), "the first write was meant to fail");
    assert!(!second, "ok reported with only one rank stored");
}

/// Review r2 C-orphan-recovery: a whole object retried after its device
/// failed has two copies of one seq on the media. Recovery must keep the
/// indexed one an orphan, so a gang drop tombstones the other copy.
#[test]
fn recovered_retry_copy_stays_an_orphan() {
    let paths = devices("orphan_reopen", 2, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    {
        let e = Engine::open(Config {
            fail_threshold: 1,
            ..manual(&paths)
        })
        .unwrap();
        dev(&e, 1)
            .faults
            .fail_during_write
            .store(true, Ordering::SeqCst);
        *lock(&e.inner.force_target) = Some((0, 1));
        store(&e, &keys[..1], &mut objs(&[MIB], 0)); // lands on 1, retried on 0
        *lock(&e.inner.force_target) = Some((0, 0));
        store(&e, &keys[1..], &mut objs(&[MIB], 1));
        let (a, b) = (entry(&e, &keys[0]).unwrap(), entry(&e, &keys[1]).unwrap());
        assert_eq!((a.dev, b.dev, a.seg), (0, 0, b.seg));
        e.close();
    }
    {
        let e = reopen(&paths);
        let a = entry(&e, &keys[0]).unwrap();
        assert_eq!(a.dev, 0);
        assert!(a.orphan, "recovery lost the orphan flag");
        seal(&e, 0, a.seg);
        assert!(e.inner.reclaim_segment(0, a.seg));
        e.close();
    }
    let e = reopen(&paths);
    let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
    assert_eq!(back, vec![false, false], "the orphan copy came back");
}

/// Review r2 C-concurrent-delete: two deletes of different ranks of one
/// gang that both fail must bring the whole gang back. Which rollback runs
/// first is up to the scheduler, so the race is tried a few times.
#[test]
fn concurrent_failed_deletes_restore_the_whole_gang() {
    let paths = devices("delete_pair", 1, 4);
    let keys = [key(1, 0, 2, 0), key(1, 1, 2, 0)];
    let e = Engine::open(manual(&paths)).unwrap();
    store(&e, &keys, &mut objs(&[MIB, MIB], 0));
    let d = dev(&e, 0);
    d.faults.full.store(true, Ordering::SeqCst);
    for _ in 0..10 {
        d.faults.alloc_gate.set(true);
        std::thread::scope(|s| {
            let first = s.spawn(|| e.delete(&keys[..1]));
            wait(&e, |st| {
                (!st.index.contains_key(&identity_hash(&keys[0]))).then_some(())
            });
            let second = s.spawn(|| e.delete(&keys[1..]));
            // Before the fix the second delete drops its rank meanwhile.
            let until = Instant::now() + Duration::from_millis(50);
            while Instant::now() < until && entry(&e, &keys[1]).is_some() {
                std::thread::sleep(Duration::from_millis(1));
            }
            d.faults.alloc_gate.set(false);
            first.join().unwrap();
            second.join().unwrap();
        });
        let back: Vec<bool> = keys.iter().map(|x| entry(&e, x).is_some()).collect();
        assert_eq!(
            back,
            vec![true, true],
            "a failed delete lost part of the gang"
        );
    }
    assert_eq!(e.usage().0, 2 * MIB as u64);
}
