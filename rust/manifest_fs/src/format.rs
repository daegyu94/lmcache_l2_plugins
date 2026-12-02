// SPDX-License-Identifier: Apache-2.0
use crate::io::{read_at, write_blocks, Aligned, BLOCK};
use blake2::{digest::consts::U16, Blake2b, Digest};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{self, ErrorKind};
use xxhash_rust::xxh3::Xxh3;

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
        crc.update(payload);
        let mut digest = Xxh3::new();
        digest.update(&seed);
        digest.update(payload);
        (crc.finalize(), digest.digest128().to_be_bytes())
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

pub fn replay(
    file: &File,
    sb: &Super,
    mut block: u64,
    names: bool,
    mut apply: impl FnMut(Record),
) -> io::Result<u64> {
    let mut window = 1;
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
        window = (window * 2).min(256);
    }
}

#[derive(Default)]
pub struct Index {
    pub keys: HashMap<Key, (Entry, String)>,
    pub segments: BTreeMap<Segment, HashSet<Key>>,
}

impl Index {
    pub fn apply(&mut self, record: Record) -> Vec<(String, u64)> {
        match record {
            Record::Put(key, entry, name) => {
                self.segments.entry(entry.seg).or_default().insert(key);
                if let Some((old, _)) = self.keys.insert(key, (entry.clone(), name)) {
                    if old.seg != entry.seg {
                        self.segments.entry(old.seg).or_default().remove(&key);
                    }
                }
                Vec::new()
            }
            Record::Drop(seg) => self
                .segments
                .remove(&seg)
                .into_iter()
                .flatten()
                .filter_map(|key| self.keys.remove(&key))
                .map(|(entry, name)| (name, entry.allocated()))
                .collect(),
            Record::Del(key, seg, off) => {
                if self
                    .keys
                    .get(&key)
                    .is_some_and(|(e, _)| (e.seg, e.offset) == (seg, off))
                {
                    let (entry, name) = self.keys.remove(&key).unwrap();
                    self.segments.entry(seg).or_default().remove(&key);
                    return vec![(name, entry.allocated())];
                }
                Vec::new()
            }
        }
    }

    pub fn ordered(&self) -> Vec<(Key, &Entry, &str)> {
        let mut rows: Vec<_> = self
            .keys
            .iter()
            .map(|(k, (e, s))| (*k, e, s.as_str()))
            .collect();
        rows.sort_unstable_by_key(|(_, e, _)| (e.seg, e.offset));
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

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
