// SPDX-License-Identifier: Apache-2.0
use crate::io::{read_at, write_blocks, Aligned, BLOCK};
use blake2::{digest::consts::U16, Blake2b, Digest};
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, ErrorKind};
use twox_hash::XxHash3_128;

const VERSION: u32 = 2;
const SUPER_MAGIC: &[u8] = b"DFSPSUP3";
const LOG_MAGIC: &[u8] = b"DFSL";
const BODY: usize = BLOCK - 4;
const HEADER: usize = 26;
const PUT: usize = 79;
pub const MAX_KEY_BYTES: usize = BODY - HEADER - PUT;

pub type Key = [u8; 16];

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Segment(pub u32, pub u64, pub u32);

impl Segment {
    pub fn name(&self, prefix: &str) -> String {
        format!("{prefix}.{}.{:016x}.{}", self.0, self.1, self.2)
    }

    pub fn parse(name: &str, prefix: &str) -> Option<Self> {
        // Only the names `name` writes: one file has one id.
        let (actual, fields) = name.split_once('.')?;
        let (epoch, fields) = fields.split_once('.')?;
        let (nonce, number) = fields.split_once('.')?;
        if actual != prefix || nonce.len() != 16 {
            return None;
        }
        let seg = Self(
            epoch.parse().ok()?,
            u64::from_str_radix(nonce, 16).ok()?,
            number.parse().ok()?,
        );
        (seg.name(prefix) == name).then_some(seg)
    }

    fn encode(self, out: &mut Vec<u8>) {
        out.extend(self.0.to_le_bytes());
        out.extend(self.1.to_le_bytes());
        out.extend(self.2.to_le_bytes());
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub seg: Segment,
    pub offset: u64,
    pub len: u64,
    pub layout: u64,
    pub crc: u32,
    pub digest: [u8; 16],
}

/// Bytes per piece of the payload checks' single pass.
const CHECK_PIECE: usize = 16 << 10;

impl Entry {
    pub fn allocated(&self) -> u64 {
        self.len.div_ceil(BLOCK as u64) * BLOCK as u64
    }

    pub fn checksum(&self, key: Key, payload: &[u8]) -> (u32, [u8; 16]) {
        let mut seed = Vec::with_capacity(64);
        seed.extend(b"MFSOBJ2\0");
        self.seg.encode(&mut seed);
        seed.extend(self.offset.to_le_bytes());
        seed.extend(key);
        seed.extend(self.len.to_le_bytes());
        seed.extend(self.layout.to_le_bytes());
        let mut crc = crc32fast::Hasher::new();
        crc.update(&seed);
        let mut digest = XxHash3_128::new();
        digest.write(&seed);
        // One pass in cache-sized pieces: the second check reads each piece
        // from cache, not memory (a payload is cold: written by the GPU copy
        // or by the read's DMA).
        for piece in payload.chunks(CHECK_PIECE) {
            crc.update(piece);
            digest.write(piece);
        }
        (crc.finalize(), digest.finish_128().to_be_bytes())
    }
}

pub fn key_hash(name: &str) -> Key {
    Blake2b::<U16>::digest(name.as_bytes()).into()
}

#[derive(Clone)]
pub struct Super {
    pub seq: u64,
    pub epoch: u32,
    pub nonce: u64,
    pub log: String,
}

pub fn corrupt(msg: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, msg)
}

fn unseal(block: &[u8]) -> Option<&[u8]> {
    let (body, suffix) = block.split_at(BODY);
    (crc32fast::hash(body).to_le_bytes() == suffix).then_some(body)
}

fn seal(data: &mut Vec<u8>, start: usize) {
    data.resize(start + BODY, 0);
    data.extend(crc32fast::hash(&data[start..]).to_le_bytes());
}

pub fn read_supers(file: &File) -> io::Result<Vec<Super>> {
    let mut blocks = Aligned::new(2 * BLOCK)?;
    let n = read_at(file, blocks.as_mut(), 0)?;
    let mut copies = Vec::with_capacity(2);
    for block in blocks.as_slice()[..n].chunks_exact(BLOCK) {
        let Some(body) = unseal(block) else { continue };
        let mut r = Reader(body);
        if r.take::<8>()? != SUPER_MAGIC {
            continue;
        }
        if r.u32()? != VERSION {
            return Err(corrupt("unsupported manifest_fs format version"));
        }
        let seq = r.u64()?;
        let epoch = r.u32()?;
        let nonce = r.u64()?;
        let name = r.take::<64>()?;
        let end = name.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
        let log = std::str::from_utf8(&name[..end]).map_err(|_| corrupt("invalid log name"))?;
        // A log of another epoch, or a path, is never this pool's.
        if !log.is_empty()
            && Segment::parse(log, "log").is_none_or(|id| (id.0, id.1) != (epoch, nonce))
        {
            return Err(corrupt("invalid log name"));
        }
        copies.push(Super {
            seq,
            epoch,
            nonce,
            log: log.into(),
        });
    }
    copies.sort_unstable_by_key(|sb| std::cmp::Reverse((sb.epoch, sb.seq)));
    Ok(copies)
}

pub fn write_super(file: &File, sb: &Super) -> io::Result<()> {
    let mut data = Vec::with_capacity(BLOCK);
    data.extend(SUPER_MAGIC);
    data.extend(VERSION.to_le_bytes());
    data.extend(sb.seq.to_le_bytes());
    data.extend(sb.epoch.to_le_bytes());
    data.extend(sb.nonce.to_le_bytes());
    data.extend(sb.log.as_bytes());
    seal(&mut data, 0);
    write_blocks(file, &data, (sb.seq % 2) * BLOCK as u64)?;
    file.sync_data()
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let value = self
            .0
            .get(..n)
            .ok_or_else(|| corrupt("truncated log record"))?;
        self.0 = &self.0[n..];
        Ok(value)
    }

    fn take<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        Ok(self.bytes(N)?.try_into().unwrap())
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take()?))
    }

    fn segment(&mut self) -> io::Result<Segment> {
        Ok(Segment(self.u32()?, self.u64()?, self.u32()?))
    }
}

#[derive(Clone)]
pub enum Record {
    Put(Key, Entry, String),
    Drop(Segment),
    Del(Key, Segment, u64),
}

impl Record {
    fn size(&self) -> usize {
        match self {
            Self::Put(_, _, name) => PUT + name.len(),
            Self::Drop(_) => 17,
            Self::Del(..) => 41,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Put(key, entry, name) => {
                out.push(1);
                out.extend(key);
                entry.seg.encode(out);
                out.extend(entry.offset.to_le_bytes());
                out.extend(entry.len.to_le_bytes());
                out.extend(entry.layout.to_le_bytes());
                out.extend(entry.crc.to_le_bytes());
                out.extend(entry.digest);
                out.extend((name.len() as u16).to_le_bytes());
                out.extend(name.as_bytes());
            }
            Self::Drop(seg) => {
                out.push(2);
                seg.encode(out);
            }
            Self::Del(key, seg, off) => {
                out.push(3);
                out.extend(key);
                seg.encode(out);
                out.extend(off.to_le_bytes());
            }
        }
    }

    fn read(r: &mut Reader, names: bool) -> io::Result<Self> {
        match r.take::<1>()?[0] {
            1 => {
                let hash = r.take()?;
                let entry = Entry {
                    seg: r.segment()?,
                    offset: r.u64()?,
                    len: r.u64()?,
                    layout: r.u64()?,
                    crc: r.u32()?,
                    digest: r.take()?,
                };
                let key_len = usize::from(r.u16()?);
                let key = r.bytes(key_len)?;
                if entry.len == 0
                    || entry.offset % BLOCK as u64 != 0
                    || entry
                        .len
                        .checked_next_multiple_of(BLOCK as u64)
                        .and_then(|alloc| entry.offset.checked_add(alloc))
                        .is_none_or(|end| end > i64::MAX as u64)
                {
                    return Err(corrupt("invalid entry geometry"));
                }
                let name = if names {
                    let name =
                        std::str::from_utf8(key).map_err(|_| corrupt("invalid storage key"))?;
                    if key_hash(name) != hash {
                        return Err(corrupt("storage key hash mismatch"));
                    }
                    name.to_owned()
                } else {
                    String::new()
                };
                Ok(Self::Put(hash, entry, name))
            }
            2 => Ok(Self::Drop(r.segment()?)),
            3 => Ok(Self::Del(r.take()?, r.segment()?, r.u64()?)),
            _ => Err(corrupt("unknown manifest record")),
        }
    }
}

pub fn pack(records: &[Record], sb: &Super, first: u64) -> Vec<u8> {
    let mut data = Vec::new();
    let mut rest = records;
    while !rest.is_empty() {
        let start = data.len();
        data.extend(LOG_MAGIC);
        data.extend(sb.epoch.to_le_bytes());
        data.extend(sb.nonce.to_le_bytes());
        data.extend((first + (start / BLOCK) as u64).to_le_bytes());
        data.extend([0; 2]);
        let mut count = 0;
        for record in rest {
            if data.len() - start + record.size() > BODY {
                break;
            }
            record.encode(&mut data);
            count += 1;
        }
        assert!(count > 0, "validated records fit in a block");
        data[start + 24..start + 26].copy_from_slice(&(count as u16).to_le_bytes());
        seal(&mut data, start);
        rest = &rest[count..];
    }
    data
}

/// Blocks per log read at most (64 MiB).
const MAX_WINDOW: usize = 16384;

pub fn replay(
    file: &File,
    sb: &Super,
    mut block: u64,
    names: bool,
    mut apply: impl FnMut(Record),
) -> io::Result<u64> {
    let mut window = 1;
    // The log file's length in blocks, read once a replay reads more than a
    // block (a tail poll that finds nothing new costs one read only).
    let mut blocks = None;
    loop {
        let mut buf = Aligned::new(window * BLOCK)?;
        let n = read_at(file, buf.as_mut(), block * BLOCK as u64)?;
        for raw in buf.as_slice()[..n].chunks_exact(BLOCK) {
            let Some(body) = unseal(raw) else {
                return Ok(block);
            };
            let mut r = Reader(body);
            if r.take::<4>()? != LOG_MAGIC
                || r.u32()? != sb.epoch
                || r.u64()? != sb.nonce
                || r.u64()? != block
            {
                return Ok(block);
            }
            let count = r.u16()?;
            let records = (0..count)
                .map(|_| Record::read(&mut r, names))
                .collect::<io::Result<Vec<_>>>()?;
            records.into_iter().for_each(&mut apply);
            block += 1;
        }
        if n < window * BLOCK {
            return Ok(block);
        }
        // Doubling as Python's read_blocks: a log of n blocks in about
        // log2(n) reads. Capped at 1 MiB, a 17 MiB log (128 GiB of 1 MiB
        // objects) took 24 sequential reads, each a round trip, and a
        // filesystem striping files over servers serves a large read from
        // several at once.
        // Never past the file's end: a short log reads no more than it has.
        let end = match blocks {
            Some(end) => end,
            None => *blocks.insert(file.metadata()?.len() / BLOCK as u64),
        };
        let left = end.saturating_sub(block).max(1) as usize;
        window = (window * 2).min(MAX_WINDOW).min(left);
    }
}

/// One entry, packed with its key: the segment is an index into the
/// segment table. 64 bytes.
#[derive(Clone, Copy)]
struct Slot {
    key: Key,
    seg: u32,
    crc: u32,
    offset: u64,
    len: u64,
    layout: u64,
    digest: [u8; 16],
}

const CHUNK: usize = 1024;

/// A pool's index, compact. Entries are dense 64-byte slots in fixed-size
/// chunks (no growth slack beyond one chunk, no reallocation of the whole),
/// found through a map of key hash to slot number (24-byte buckets); a
/// segment table holds each segment once, with its key hashes for DROP.
/// Storage key names are kept only for the own pool (a peer's replay skips
/// them). Python's index (dicts of bytes and tuples) took about 400 bytes
/// per entry with the own pool's names, and the previous HashMap of full
/// entries and names, plus a HashSet per segment, about 530.
#[derive(Default)]
pub struct Index {
    map: HashMap<Key, u32>,
    slots: Vec<Vec<Slot>>,
    names: HashMap<Key, Box<str>>,
    seg_ids: HashMap<Segment, u32>,
    /// By id: each segment with its key hashes.
    seg_table: Vec<Option<SegKeys>>,
    free_ids: Vec<u32>,
}

/// A segment and the key hashes PUT into it, for DROP. A key deleted or
/// put again elsewhere stays listed (DROP removes only the entries still in
/// the segment) and counts as dead; once more than half the list, and more
/// than 32, are dead, the list is compacted. So a list holds at most about
/// twice its live keys plus 32, with no cost per entry.
struct SegKeys {
    seg: Segment,
    keys: Vec<Key>,
    dead: usize,
}

const MIN_DEAD: usize = 32;

impl Index {
    pub fn apply(&mut self, record: Record) -> Vec<(String, u64)> {
        match record {
            Record::Put(key, entry, name) => {
                let seg = self.seg_id(entry.seg);
                self.seg_table[seg as usize]
                    .as_mut()
                    .unwrap()
                    .keys
                    .push(key);
                let slot = Slot {
                    key,
                    seg,
                    crc: entry.crc,
                    offset: entry.offset,
                    len: entry.len,
                    layout: entry.layout,
                    digest: entry.digest,
                };
                match self.map.get(&key) {
                    Some(&n) => {
                        let old = std::mem::replace(self.slot_mut(n), slot);
                        self.mark_dead(old.seg);
                    }
                    None => {
                        let n = self.map.len();
                        if n % CHUNK == 0 {
                            self.slots.push(Vec::with_capacity(CHUNK));
                        }
                        self.slots.last_mut().unwrap().push(slot);
                        let n = u32::try_from(n).expect("manifest_fs index over 2^32 entries");
                        self.map.insert(key, n);
                    }
                }
                if name.is_empty() {
                    self.names.remove(&key);
                } else {
                    self.names.insert(key, name.into_boxed_str());
                }
                Vec::new()
            }
            Record::Drop(seg) => {
                let Some(id) = self.seg_ids.remove(&seg) else {
                    return Vec::new();
                };
                let listed = self.seg_table[id as usize].take().unwrap();
                self.free_ids.push(id);
                listed
                    .keys
                    .into_iter()
                    .filter_map(|key| {
                        let n = *self.map.get(&key)?;
                        (self.slot(n).seg == id).then(|| self.remove(&key))
                    })
                    .collect()
            }
            Record::Del(key, seg, off) => match self.get(&key) {
                Some(e) if (e.seg, e.offset) == (seg, off) => vec![self.remove(&key)],
                _ => Vec::new(),
            },
        }
    }

    fn seg_id(&mut self, seg: Segment) -> u32 {
        if let Some(&id) = self.seg_ids.get(&seg) {
            return id;
        }
        let id = match self.free_ids.pop() {
            Some(id) => id,
            None => {
                self.seg_table.push(None);
                u32::try_from(self.seg_table.len() - 1)
                    .expect("manifest_fs index over 2^32 segments")
            }
        };
        self.seg_table[id as usize] = Some(SegKeys {
            seg,
            keys: Vec::new(),
            dead: 0,
        });
        self.seg_ids.insert(seg, id);
        id
    }

    /// Count a listed key of segment `id` as dead (its entry left the
    /// segment); compact the list when most of it is dead.
    fn mark_dead(&mut self, id: u32) {
        let Some(listed) = self.seg_table[id as usize].as_mut() else {
            return; // being dropped
        };
        listed.dead += 1;
        if listed.dead <= MIN_DEAD || 2 * listed.dead <= listed.keys.len() {
            return;
        }
        let mut keys = std::mem::take(&mut listed.keys);
        keys.retain(|k| self.map.get(k).is_some_and(|&n| self.slot(n).seg == id));
        keys.sort_unstable();
        keys.dedup();
        keys.shrink_to_fit();
        let listed = self.seg_table[id as usize].as_mut().unwrap();
        listed.keys = keys;
        listed.dead = 0;
    }

    #[cfg(test)]
    fn listed(&self, seg: &Segment) -> usize {
        self.seg_table[self.seg_ids[seg] as usize]
            .as_ref()
            .unwrap()
            .keys
            .len()
    }

    fn slot(&self, n: u32) -> &Slot {
        &self.slots[n as usize / CHUNK][n as usize % CHUNK]
    }

    fn slot_mut(&mut self, n: u32) -> &mut Slot {
        &mut self.slots[n as usize / CHUNK][n as usize % CHUNK]
    }

    fn entry(&self, slot: &Slot) -> Entry {
        Entry {
            seg: self.seg_table[slot.seg as usize].as_ref().unwrap().seg,
            offset: slot.offset,
            len: slot.len,
            layout: slot.layout,
            crc: slot.crc,
            digest: slot.digest,
        }
    }

    /// Remove a present key: the last slot moves into its place.
    fn remove(&mut self, key: &Key) -> (String, u64) {
        let n = self.map.remove(key).unwrap();
        // The slot alone: DROP has already taken its segment out of the table.
        let (seg, len) = (self.slot(n).seg, self.slot(n).len);
        let size = len.div_ceil(BLOCK as u64) * BLOCK as u64;
        let chunk = self.slots.last_mut().unwrap();
        let last = chunk.pop().unwrap();
        if chunk.is_empty() {
            self.slots.pop();
        }
        if last.key != *key {
            *self.slot_mut(n) = last;
            self.map.insert(last.key, n);
        }
        self.mark_dead(seg);
        let name = self.names.remove(key).map(String::from).unwrap_or_default();
        (name, size)
    }

    pub fn get(&self, key: &Key) -> Option<Entry> {
        self.map.get(key).map(|&n| self.entry(self.slot(n)))
    }

    pub fn contains(&self, key: &Key) -> bool {
        self.map.contains_key(key)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn has_segment(&self, seg: &Segment) -> bool {
        self.seg_ids.contains_key(seg)
    }

    pub fn segments(&self) -> impl Iterator<Item = &Segment> {
        self.seg_ids.keys()
    }

    /// Forget an unpublished segment (it holds no entries).
    pub fn forget_segment(&mut self, seg: &Segment) {
        if let Some(id) = self.seg_ids.remove(seg) {
            self.seg_table[id as usize] = None;
            self.free_ids.push(id);
        }
    }

    /// Every entry with its storage key name ("" in a peer's index).
    pub fn iter(&self) -> impl Iterator<Item = (Key, Entry, &str)> {
        self.slots.iter().flatten().map(|slot| {
            let name = self.names.get(&slot.key).map_or("", |n| &**n);
            (slot.key, self.entry(slot), name)
        })
    }

    pub fn ordered(&self) -> Vec<(Key, Entry, &str)> {
        let mut rows: Vec<_> = self.iter().collect();
        rows.sort_unstable_by_key(|(_, e, _)| (e.seg, e.offset));
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn the_compact_index_matches_a_plain_map() {
        type Model = HashMap<Key, (Entry, String)>;
        let mut seed = 0x9e3779b97f4a7c15u64;
        let mut next = |n: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        let mut index = Index::default();
        let mut model = Model::new();
        let mut segs = std::collections::BTreeSet::new();
        for step in 0..200_000 {
            let key = [next(300) as u8; 16];
            let seg = Segment(1, 7, next(12) as u32);
            let (mut got, mut want) = match next(10) {
                0..=6 => {
                    let entry = Entry {
                        seg,
                        offset: next(64) * BLOCK as u64,
                        len: 1 + next(3 * BLOCK as u64),
                        layout: next(4),
                        crc: next(1 << 31) as u32,
                        digest: [next(256) as u8; 16],
                    };
                    let name = if next(2) == 0 {
                        format!("k{}", key[0])
                    } else {
                        String::new()
                    };
                    segs.insert(seg);
                    model.insert(key, (entry.clone(), name.clone()));
                    (index.apply(Record::Put(key, entry, name)), Vec::new())
                }
                7 => {
                    segs.remove(&seg);
                    let gone: Vec<_> = model
                        .iter()
                        .filter(|(_, (e, _))| e.seg == seg)
                        .map(|(k, _)| *k)
                        .collect();
                    let want = gone
                        .iter()
                        .map(|k| model.remove(k).unwrap())
                        .map(|(e, n)| (n, e.allocated()))
                        .collect();
                    (index.apply(Record::Drop(seg)), want)
                }
                _ => {
                    let (seg, off) = match model.get(&key) {
                        Some((e, _)) if next(4) > 0 => (e.seg, e.offset),
                        _ => (seg, next(64) * BLOCK as u64),
                    };
                    let want = match model.get(&key) {
                        Some((e, _)) if (e.seg, e.offset) == (seg, off) => {
                            let (e, n) = model.remove(&key).unwrap();
                            vec![(n, e.allocated())]
                        }
                        _ => Vec::new(),
                    };
                    (index.apply(Record::Del(key, seg, off)), want)
                }
            };
            got.sort();
            want.sort();
            assert_eq!(got, want, "step {step}");
            assert_eq!(index.len(), model.len());
            if step % 1000 == 0 {
                for k in 0..=255u8 {
                    let key = [k; 16];
                    assert_eq!(index.get(&key), model.get(&key).map(|(e, _)| e.clone()));
                }
                let mut rows: Vec<_> = index
                    .iter()
                    .map(|(k, e, n)| (k, e.offset, n.to_owned()))
                    .collect();
                let mut expect: Vec<_> = model
                    .iter()
                    .map(|(k, (e, n))| (*k, e.offset, n.clone()))
                    .collect();
                rows.sort();
                expect.sort();
                assert_eq!(rows, expect);
                assert!(segs.iter().all(|s| index.has_segment(s)));
                for s in &segs {
                    let live = model.values().filter(|(e, _)| e.seg == *s).count();
                    assert!(index.listed(s) <= 2 * live + 2 * MIN_DEAD + 2, "{s:?}");
                }
                assert_eq!(index.segments().count(), segs.len());
            }
        }
    }

    fn temp(name: &str) -> (std::path::PathBuf, File) {
        let path = std::env::temp_dir().join(format!("manifest-fs-{}-{name}", std::process::id()));
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        (path, file)
    }

    #[test]
    fn names_and_entries_no_writer_produces_fail_closed() {
        let nonce = 0x4d;
        assert!(Segment::parse("seg.03.000000000000004d.9", "seg").is_none());
        assert!(Segment::parse("seg.3.000000000000004d.09", "seg").is_none());
        assert_eq!(
            Segment::parse("log.3.000000000000004d.1", "log"),
            Some(Segment(3, nonce, 1))
        );

        let (path, file) = temp("super");
        for log in [
            "log.4.000000000000004d.1",
            "../x",
            "log.03.000000000000004d.1",
        ] {
            let sb = Super {
                seq: 5,
                epoch: 3,
                nonce,
                log: log.into(),
            };
            write_super(&file, &sb).unwrap();
            assert!(read_supers(&file).is_err_and(|e| e.kind() == ErrorKind::InvalidData));
        }
        fs::remove_file(path).unwrap();

        let sb = Super {
            seq: 5,
            epoch: 3,
            nonce,
            log: "log.3.000000000000004d.1".into(),
        };
        let good = Entry {
            seg: Segment(3, nonce, 9),
            offset: 8 * BLOCK as u64,
            len: 12345,
            layout: 7,
            crc: 0,
            digest: [0; 16],
        };
        let name = "m@0@0@00";
        let bad = [
            (
                Entry {
                    len: 0,
                    ..good.clone()
                },
                name,
            ),
            (
                Entry {
                    offset: good.offset + 1,
                    ..good.clone()
                },
                name,
            ),
            (
                Entry {
                    offset: (1 << 63) - BLOCK as u64,
                    ..good.clone()
                },
                name,
            ),
            (good.clone(), "m@0@0@01"),
        ];
        for (entry, stored) in bad {
            let (path, file) = temp("log");
            let put = Record::Put(key_hash(name), entry, stored.into());
            write_blocks(&file, &pack(&[put], &sb, 0), 0).unwrap();
            let replayed = replay(&file, &sb, 0, true, |_| {});
            assert_eq!(replayed.unwrap_err().kind(), ErrorKind::InvalidData);
            fs::remove_file(path).unwrap();
        }
    }
}
