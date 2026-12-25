//! A random model test of the space accounting: after every step no range
//! overlaps, leaks or passes the capacity, and every object reads back.

use super::*;
use crate::sys::HookAction;

/// With failing super reads a segment that no DROP names may stay on disk
/// (documented); then only the orphan check is off.
const SUPER: bool = false;

/// More when the space accounting changes.
const SEEDS: u64 = 3;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 11) % n
    }
}

fn key(i: u64) -> (KeyHash, Arc<str>) {
    let s: Arc<str> = Arc::from(format!("m@{i}"));
    (crate::checks::key_hash(s.as_bytes()), s)
}

fn fill(i: u64, fp: u64, buf: &mut [u8]) {
    let mut r = Rng(i.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ fp | 1);
    for c in buf.chunks_mut(8) {
        let v = r.next().to_le_bytes();
        c.copy_from_slice(&v[..c.len()]);
    }
}

/// Every invariant that holds while no call is running.
fn check(p: &OwnerPool, step: &str) {
    let g = p.inner.lock().unwrap();
    assert!(g.writing.is_empty(), "{step}: writing");
    assert!(g.placing.is_empty(), "{step}: placing");
    assert_eq!(
        g.used_bytes,
        g.seg_size.values().sum::<u64>(),
        "{step}: used"
    );
    assert!(g.used_bytes <= p.capacity_bytes, "{step}: over capacity");
    assert_eq!(g.segs.len(), g.seg_size.len(), "{step}: segs");
    assert_eq!(g.segs.len(), g.seg_order.len(), "{step}: order");
    assert!(g.segs.keys().all(|s| g.seg_size.contains_key(s)), "{step}");
    assert!(
        g.seg_fds.keys().all(|s| g.seg_size.contains_key(s)),
        "{step}: fd"
    );
    assert!(
        g.barred.iter().all(|s| g.seg_size.contains_key(s)),
        "{step}: bar"
    );
    // ranges
    let mut r: Vec<(SegId, u64, u64, &str)> = Vec::new();
    for s in g.index.values() {
        r.push((s.e.seg, s.e.off, s.e.alloc(), "live"));
        assert!(!g.segs[&s.e.seg].keys.is_empty());
    }
    assert_eq!(g.holes.len(), g.by_len.len(), "{step}: by_len");
    for (&(s, o), &l) in &g.holes {
        assert!(g.by_len.contains(&(l, s, o)), "{step}: by_len");
        r.push((s, o, l, "hole"));
    }
    r.extend(g.cooling.iter().map(|c| (c.1, c.2, c.3, "cooling")));
    r.extend(g.unlogged.iter().map(|c| (c.0, c.1, c.2, "unlogged")));
    for (s, next) in g.open.iter().flatten() {
        r.push((*s, *next, g.seg_size[s] - next, "tail"));
    }
    r.sort();
    let mut at: HashMap<SegId, (u64, &str)> = HashMap::new();
    for (s, o, l, k) in &r {
        let a = at.entry(*s).or_insert((0, ""));
        assert!(*o >= a.0, "{step}: {k} at {o} overlaps {} to {}", a.1, a.0);
        assert!(o % B == 0 && l % B == 0, "{step}");
        if p.object_reuse && !g.barred.contains(s) {
            assert!(
                *o == a.0,
                "{step}: leak {}..{o} between {} and {k}",
                a.0,
                a.1
            );
        }
        *a = (o + l, k);
    }
    for (s, size) in &g.seg_size {
        let end = at.get(s).map_or(0, |a| a.0);
        assert!(end <= *size, "{step}: past the segment");
        if p.object_reuse && !g.barred.contains(s) {
            assert_eq!(end, *size, "{step}: leak at the end after {:?}", at.get(s));
        }
    }
    if p.object_reuse {
        assert_eq!(g.lru.len(), g.index.len(), "{step}: lru");
        for (t, k) in &g.lru {
            assert_eq!(g.index[k].tick, *t, "{step}: tick");
        }
    }
    let segs: HashSet<String> = g.seg_size.keys().map(|s| format::seg_name(*s)).collect();
    drop(g);
    // No file outlives its segment.
    for n in std::fs::read_dir(&p.dir).unwrap() {
        let n = n.unwrap().file_name().into_string().unwrap();
        if !SUPER && format::is_seg_name(&n) {
            assert!(segs.contains(&n), "{step}: orphan {n}");
        }
    }
}

fn read_all(p: &OwnerPool, step: &str) {
    for (k, s, e) in p.live() {
        let mut b = AlignedBuf::new(e.alloc() as usize);
        let r = p.read(
            &k,
            &e,
            &mut b.as_mut_slice()[..e.length as usize],
            e.fmt_fp,
            None,
        );
        assert_eq!(r, None, "{step}: {s} {e:?}");
        let mut w = vec![0u8; e.length as usize];
        fill(s[2..].parse().unwrap(), e.fmt_fp, &mut w);
        assert!(
            w == b.as_slice()[..e.length as usize],
            "{step}: wrong bytes"
        );
    }
}

fn run(seed: u64, reuse: bool, threads: u64, faults: bool, steps: usize) {
    testing::MIN_SEGMENT_BYTES.set_int(256 << 10);
    testing::ROTATE_RETRY_S.set_float(0.0);
    testing::LOG_MIN_BLOCKS.set_int(8);
    testing::BACKGROUND_ROTATE_KEYS.set_int(if seed.is_multiple_of(2) { 0 } else { 4096 });
    let root = format!(
        "/dev/shm/manifest_fs_test_model_{}_{seed}",
        std::process::id()
    );
    let _ = std::fs::remove_dir_all(&root);
    let mut r = Rng(seed * 7919 + 13);
    let lag = [0.0, 0.003, 0.05, 5.0][r.below(4) as usize];
    let cap = (4 << 20) + r.below(64) * B;
    let streams = 1 + r.below(4) as usize;
    let open = || {
        OwnerPool::open(PoolConfig {
            root: root.clone(),
            pool_id: "a".into(),
            capacity_bytes: cap,
            streams,
            write_threads: Some(6),
            sync_log: false,
            load_priority: true,
            object_reuse: reuse,
            peer_lag_s: lag,
            guard: Arc::new(LocalGuard),
        })
        .unwrap()
    };
    let mut p = open();
    let max = p.max_object_bytes;
    let odds = Arc::new(AtomicU32::new(0));
    if faults {
        let (odds, rng) = (odds.clone(), Mutex::new(Rng(seed + 99)));
        sys::set_hook(Some(Arc::new(move |c| {
            let o = odds.load(Ordering::Relaxed) as u64;
            let seg = c.path.contains("/seg.");
            let hit = matches!(c.op, "pwrite" | "ftruncate" | "fdatasync")
                || (c.op == "open" && seg)
                || (SUPER && c.op == "pread" && c.path.ends_with("super"));
            if o == 0 || !hit {
                return HookAction::Proceed;
            }
            let mut r = rng.lock().unwrap();
            if r.below(1000) >= o {
                return HookAction::Proceed;
            }
            let e = [libc::EIO, libc::ENOSPC, libc::EINTR][r.below(3) as usize];
            match r.below(3) {
                0 => HookAction::Short(4096),
                1 => HookAction::After(OsError::from_errno(e)),
                _ => HookAction::Fail(OsError::from_errno(e)),
            }
        })));
    }
    let next = std::sync::atomic::AtomicU64::new(0);
    for n in 0..steps {
        let step = format!("seed {seed} reuse {reuse} step {n}");
        odds.store(if n % 10 < 6 { 25 } else { 0 }, Ordering::Relaxed);
        let seeds: Vec<u64> = (0..threads).map(|_| r.next() | 1).collect();
        std::thread::scope(|sc| {
            for s in seeds {
                let (p, next) = (&p, &next);
                sc.spawn(move || {
                    let mut r = Rng(s);
                    for _ in 0..3 {
                        let top = next.load(Ordering::Relaxed);
                        match r.below(10) {
                            0 => {
                                let ks: Vec<_> = (0..3).map(|_| key(r.below(top + 1)).0).collect();
                                p.delete(&ks).unwrap();
                            }
                            1 => {
                                let ks: Vec<_> = (0..6).map(|_| key(r.below(top + 1)).0).collect();
                                p.touch(&ks);
                            }
                            2 => {
                                let k = key(r.below(top + 1)).0;
                                if let Some(e) = p.lookup(&k) {
                                    p.discard(&k, &e).unwrap();
                                }
                            }
                            _ => {
                                let m = 1 + r.below(6);
                                let mut v = Vec::new();
                                for _ in 0..m {
                                    let i = if r.below(5) == 0 {
                                        r.below(top + 1) // again, or twice in a batch
                                    } else {
                                        next.fetch_add(1, Ordering::Relaxed)
                                    };
                                    let len = match r.below(12) {
                                        0 => max,
                                        1 => max - r.below(5000),
                                        2 => B * (1 + r.below(20)),
                                        _ => 1 + r.below(100_000),
                                    };
                                    let fp = 7 + r.below(2);
                                    let mut b = AlignedBuf::new(format::round_up(len, B) as usize);
                                    fill(i, fp, &mut b.as_mut_slice()[..len as usize]);
                                    v.push((key(i), b, len as usize, fp));
                                }
                                let it: Vec<StoreItem> = v
                                    .iter()
                                    .map(|(k, b, l, fp)| StoreItem {
                                        khash: k.0,
                                        skey: k.1.clone(),
                                        src: &b.as_slice()[..*l],
                                        fp: *fp,
                                    })
                                    .collect();
                                let d = (r.below(6) == 0)
                                    .then(|| monotonic() + r.below(300) as f64 * 1e-6);
                                p.store(&it, d).unwrap();
                            }
                        }
                    }
                });
            }
        });
        check(&p, &step);
        odds.store(0, Ordering::Relaxed);
        if n % 7 == 0 {
            read_all(&p, &step);
        }
        if n % 40 == 39 {
            odds.store(0, Ordering::Relaxed);
            p.delete(&[key(u64::MAX - n as u64).0]).unwrap();
            p.close();
            p = open();
            check(&p, &format!("{step} restarted"));
        }
    }
    p.close();
    sys::set_hook(None);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_space_accounting_holds_under_random_operations() {
    // One test: the hook and the parameters are global.
    for (threads, faults) in [(1, false), (5, false), (1, true), (5, true)] {
        for seed in 1..=SEEDS {
            for reuse in [true, false] {
                run(seed, reuse, threads, faults, 160);
            }
        }
    }
}
