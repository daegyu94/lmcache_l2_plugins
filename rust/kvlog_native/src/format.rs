// SPDX-License-Identifier: Apache-2.0
//! kvlog on-disk format v4, byte-compatible with the Python engine.
//!
//! Superblock: 64 KiB at offsets 0 and 64 KiB. Segment: 16 KiB header at
//! `DATA_START + seg * segment_bytes`, then object/tombstone records.
//! Every header carries a CRC32; object payloads carry xxh3-64.

pub const SUPERBLOCK_BYTES: usize = 64 * 1024;
pub const SUPERBLOCK_OFFSETS: [u64; 2] = [0, SUPERBLOCK_BYTES as u64];
pub const DATA_START: u64 = 32 * 1024 * 1024;
pub const SEGMENT_HEADER_BYTES: usize = 16 * 1024;
pub const OBJECT_HEADER_BYTES: usize = 4096;
pub const READ_ALIGN: usize = 4096;
pub const CLEAN_OFFSET: u64 = 2 * SUPERBLOCK_BYTES as u64;
pub const CLEAN_BYTES: usize = 4096;
pub const CLEAN_MAGIC: &[u8; 10] = b"KVLOGCLEAN";

pub const SB_MAGIC: &[u8; 8] = b"KVLOGSB1";
pub const SEG_MAGIC: &[u8; 8] = b"KVLOGSG1";
pub const OBJ_MAGIC: &[u8; 8] = b"KVLOGOB1";
pub const DEL_MAGIC: &[u8; 8] = b"KVLOGDL1";
pub const FORMAT_VERSION: u32 = 4;
/// v4 plus the "pieces" feature (Python `PIECES_VERSION`): set on a device
/// before its first piece; v4-only readers reject any version but 4.
pub const PIECES_VERSION: u32 = 5;

/// magic, version, pool name (32 B), device uuid (16 B), segment bytes,
/// segment count, align.
const SB_BODY: usize = 8 + 4 + 32 + 16 + 8 + 8 + 4;
/// magic, device uuid, segment index, epoch.
const SEG_BODY: usize = 8 + 16 + 8 + 8;
/// magic, epoch, payload length, identity (16 B), gang, payload hash,
/// key length, seq.
const OBJ_BODY: usize = 8 + 8 + 8 + 16 + 8 + 8 + 2 + 8;

pub fn crc32(buf: &[u8]) -> u32 {
    crc32fast::hash(buf)
}

pub fn align_up(n: u64, align: u64) -> u64 {
    if align == 0 {
        return n;
    }
    n.div_ceil(align) * align
}

pub fn object_span(payload_len: u64, align: u64) -> u64 {
    align_up(OBJECT_HEADER_BYTES as u64 + payload_len, align)
}

pub fn record_span(is_delete: bool, payload_len: u64, align: u64) -> u64 {
    if is_delete {
        OBJECT_HEADER_BYTES as u64
    } else {
        object_span(payload_len, align)
    }
}

#[derive(Clone)]
pub struct Superblock {
    pub pool_name: String,
    pub device_uuid: [u8; 16],
    pub segment_bytes: u64,
    pub num_segments: u64,
    pub align: u32,
    pub pieces: bool,
}

impl Superblock {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0u8; SUPERBLOCK_BYTES];
        let name = self.pool_name.as_bytes();
        buf[0..8].copy_from_slice(SB_MAGIC);
        let version = if self.pieces {
            PIECES_VERSION
        } else {
            FORMAT_VERSION
        };
        buf[8..12].copy_from_slice(&version.to_le_bytes());
        let n = name.len().min(32);
        buf[12..12 + n].copy_from_slice(&name[..n]);
        buf[44..60].copy_from_slice(&self.device_uuid);
        buf[60..68].copy_from_slice(&self.segment_bytes.to_le_bytes());
        buf[68..76].copy_from_slice(&self.num_segments.to_le_bytes());
        buf[76..80].copy_from_slice(&self.align.to_le_bytes());
        let crc = crc32(&buf[0..SB_BODY]);
        buf[SB_BODY..SB_BODY + 4].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    /// `Ok(None)` for no valid superblock; `Err(version)` for a valid one
    /// of another format version (Python raises ValueError there).
    pub fn decode(buf: &[u8]) -> Result<Option<Superblock>, u32> {
        if buf.len() < SB_BODY + 4 || &buf[0..8] != SB_MAGIC.as_slice() {
            return Ok(None);
        }
        let stored = u32::from_le_bytes(buf[SB_BODY..SB_BODY + 4].try_into().unwrap());
        if stored != crc32(&buf[0..SB_BODY]) {
            return Ok(None);
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if version != FORMAT_VERSION && version != PIECES_VERSION {
            return Err(version);
        }
        let mut name = [0u8; 32];
        name.copy_from_slice(&buf[12..44]);
        let end = name.iter().position(|b| *b == 0).unwrap_or(32);
        let pool_name = String::from_utf8_lossy(&name[..end]).into_owned();
        let mut uuid = [0u8; 16];
        uuid.copy_from_slice(&buf[44..60]);
        Ok(Some(Superblock {
            pool_name,
            device_uuid: uuid,
            segment_bytes: u64::from_le_bytes(buf[60..68].try_into().unwrap()),
            num_segments: u64::from_le_bytes(buf[68..76].try_into().unwrap()),
            align: u32::from_le_bytes(buf[76..80].try_into().unwrap()),
            pieces: version == PIECES_VERSION,
        }))
    }
}

pub fn encode_segment_header(uuid: &[u8; 16], seg: u64, epoch: u64) -> Vec<u8> {
    let mut buf = vec![0u8; SEGMENT_HEADER_BYTES];
    buf[0..8].copy_from_slice(SEG_MAGIC);
    buf[8..24].copy_from_slice(uuid);
    buf[24..32].copy_from_slice(&seg.to_le_bytes());
    buf[32..40].copy_from_slice(&epoch.to_le_bytes());
    let crc = crc32(&buf[0..SEG_BODY]);
    buf[SEG_BODY..SEG_BODY + 4].copy_from_slice(&crc.to_le_bytes());
    buf
}

pub fn decode_segment_header(buf: &[u8], uuid: &[u8; 16], seg: u64) -> Option<u64> {
    if buf.len() < SEG_BODY + 4 || &buf[0..8] != SEG_MAGIC.as_slice() {
        return None;
    }
    let stored = u32::from_le_bytes(buf[SEG_BODY..SEG_BODY + 4].try_into().ok()?);
    if stored != crc32(&buf[0..SEG_BODY]) {
        return None;
    }
    if &buf[8..24] != uuid {
        return None;
    }
    if u64::from_le_bytes(buf[24..32].try_into().ok()?) != seg {
        return None;
    }
    Some(u64::from_le_bytes(buf[32..40].try_into().ok()?))
}

#[derive(Clone)]
pub struct RecordHeader {
    pub is_delete: bool,
    pub epoch: u64,
    pub seq: u64,
    pub payload_len: u64,
    pub ident: [u8; 16],
    pub gang: u64,
    pub payload_hash: u64,
    pub storage_key: Vec<u8>,
}

/// Write a complete record header into `buf` (4 KiB, zeroed by the
/// caller where it matters). Returns false if the key does not fit.
#[allow(clippy::too_many_arguments)]
pub fn write_record_header(
    buf: &mut [u8],
    magic: &[u8; 8],
    epoch: u64,
    seq: u64,
    payload_len: u64,
    ident: &[u8; 16],
    gang: u64,
    payload_hash: u64,
    storage_key: &[u8],
) -> bool {
    if OBJ_BODY + storage_key.len() + 4 > OBJECT_HEADER_BYTES {
        return false;
    }
    buf[0..8].copy_from_slice(magic);
    buf[8..16].copy_from_slice(&epoch.to_le_bytes());
    buf[16..24].copy_from_slice(&payload_len.to_le_bytes());
    buf[24..40].copy_from_slice(ident);
    buf[40..48].copy_from_slice(&gang.to_le_bytes());
    buf[48..56].copy_from_slice(&payload_hash.to_le_bytes());
    buf[56..58].copy_from_slice(&(storage_key.len() as u16).to_le_bytes());
    buf[58..66].copy_from_slice(&seq.to_le_bytes());
    buf[66..66 + storage_key.len()].copy_from_slice(storage_key);
    let body = OBJ_BODY + storage_key.len();
    let crc = crc32(&buf[0..body]);
    buf[body..body + 4].copy_from_slice(&crc.to_le_bytes());
    true
}

#[allow(clippy::too_many_arguments)]
pub fn encode_record_header(
    magic: &[u8; 8],
    epoch: u64,
    seq: u64,
    payload_len: u64,
    ident: &[u8],
    gang: u64,
    payload_hash: u64,
    storage_key: &[u8],
) -> Option<Vec<u8>> {
    let ident: &[u8; 16] = ident.try_into().ok()?;
    let mut buf = vec![0u8; OBJECT_HEADER_BYTES];
    write_record_header(
        &mut buf,
        magic,
        epoch,
        seq,
        payload_len,
        ident,
        gang,
        payload_hash,
        storage_key,
    )
    .then_some(buf)
}

/// Bytes of the piece suffix (Python `_PIECE`).
const PIECE_SUFFIX: usize = 1 + 2 + 2 + 8;

/// Header key of piece `i` of `p` of write `gen` (v5): the storage key,
/// NUL, `i`, `p` (u16 LE), `gen` (u64 LE, random per engine open). The
/// generation tells two writes of one key apart when a device that was
/// away during a restart let the clock reissue a seq.
pub fn piece_key(storage_key: &[u8], i: usize, p: usize, gen: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(storage_key.len() + PIECE_SUFFIX);
    k.extend_from_slice(storage_key);
    k.push(0);
    k.extend_from_slice(&(i as u16).to_le_bytes());
    k.extend_from_slice(&(p as u16).to_le_bytes());
    k.extend_from_slice(&gen.to_le_bytes());
    k
}

/// `(storage key, piece index, piece count, generation)` of a piece
/// record; `None` for a whole object. A header key is a piece's only when
/// it ends in a piece suffix and the rest hashes to the record's identity
/// `ident` (a whole object's identity is the hash of its whole key), so no
/// storage key is ever mistaken for a piece. Callers parse pieces only on
/// v5 devices.
pub fn split_piece_key<'a>(
    key: &'a [u8],
    ident: &[u8; 16],
) -> Option<(&'a [u8], usize, usize, u64)> {
    let n = key.len().checked_sub(PIECE_SUFFIX).filter(|n| *n > 0)?;
    if key[n] != 0 {
        return None;
    }
    let i = u16::from_le_bytes([key[n + 1], key[n + 2]]) as usize;
    let p = u16::from_le_bytes([key[n + 3], key[n + 4]]) as usize;
    let gen = u64::from_le_bytes(key[n + 5..].try_into().ok()?);
    (i < p && p > 1 && identity_hash(&key[..n]) == *ident).then_some((&key[..n], i, p, gen))
}

/// Whether a raw header names record `(epoch, seq, piece i of p)` (Python
/// `header_matches`). A read checks this on top of identity and length, so
/// a location that was released and reused (another epoch) or holds
/// another version of the object (another seq or piece) fails the read.
pub fn header_matches(buf: &[u8], ident: &[u8; 16], check: (u64, u64, usize, usize)) -> bool {
    let (epoch, seq, i, p) = check;
    let key_len = u16::from_le_bytes([buf[56], buf[57]]) as usize;
    let end = OBJ_BODY + key_len;
    if end + 4 > OBJECT_HEADER_BYTES || buf.len() < OBJECT_HEADER_BYTES {
        return false;
    }
    let u64_at = |o: usize| u64::from_le_bytes(buf[o..o + 8].try_into().unwrap());
    if u64_at(8) != epoch || u64_at(58) != seq {
        return false;
    }
    let piece = split_piece_key(&buf[OBJ_BODY..end], ident).map_or((0, 1), |x| (x.1, x.2));
    piece == (i, p)
}

/// The 16-byte name of an object on the device (`xxh3_128_digest`).
pub fn identity_hash(storage_key: &[u8]) -> [u8; 16] {
    xxhash_rust::xxh3::xxh3_128(storage_key).to_be_bytes()
}

/// The hash shared by every rank and group object of a chunk.
pub fn gang_hash(model_name: &str, world_size: u16, chunk_hash: &[u8], salt: &str) -> u64 {
    let mut buf = Vec::with_capacity(model_name.len() + 2 + chunk_hash.len() + salt.len());
    buf.extend_from_slice(model_name.as_bytes());
    buf.extend_from_slice(&world_size.to_le_bytes());
    buf.extend_from_slice(chunk_hash);
    buf.extend_from_slice(salt.as_bytes());
    xxhash_rust::xxh3::xxh3_64(&buf)
}

pub fn decode_record_header(buf: &[u8]) -> Option<RecordHeader> {
    if buf.len() < OBJECT_HEADER_BYTES {
        return None;
    }
    let magic = &buf[0..8];
    let is_delete = magic == DEL_MAGIC.as_slice();
    if magic != OBJ_MAGIC.as_slice() && !is_delete {
        return None;
    }
    let epoch = u64::from_le_bytes(buf[8..16].try_into().ok()?);
    let payload_len = u64::from_le_bytes(buf[16..24].try_into().ok()?);
    let mut ident = [0u8; 16];
    ident.copy_from_slice(&buf[24..40]);
    let gang = u64::from_le_bytes(buf[40..48].try_into().ok()?);
    let payload_hash = u64::from_le_bytes(buf[48..56].try_into().ok()?);
    let key_len = u16::from_le_bytes(buf[56..58].try_into().ok()?) as usize;
    let seq = u64::from_le_bytes(buf[58..66].try_into().ok()?);
    if is_delete && (payload_len != 0 || key_len != 0) {
        return None;
    }
    let body = OBJ_BODY + key_len;
    if body + 4 > OBJECT_HEADER_BYTES {
        return None;
    }
    let stored = u32::from_le_bytes(buf[body..body + 4].try_into().ok()?);
    if stored != crc32(&buf[0..body]) {
        return None;
    }
    Some(RecordHeader {
        is_delete,
        epoch,
        seq,
        payload_len,
        ident,
        gang,
        payload_hash,
        storage_key: buf[66..body].to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn superblock_roundtrip() {
        let sb = Superblock {
            pool_name: "kvbench".into(),
            device_uuid: [3u8; 16],
            segment_bytes: 1 << 30,
            num_segments: 2047,
            align: 16 << 10,
            pieces: false,
        };
        let enc = sb.encode();
        let dec = Superblock::decode(&enc).unwrap().unwrap();
        assert_eq!(dec.pool_name, "kvbench");
        assert_eq!(dec.device_uuid, [3u8; 16]);
        assert_eq!(dec.segment_bytes, 1 << 30);
        assert_eq!(dec.num_segments, 2047);
        assert_eq!(dec.align, 16 << 10);
        let mut v3 = enc.clone();
        v3[8..12].copy_from_slice(&3u32.to_le_bytes());
        let crc = crc32(&v3[0..SB_BODY]);
        v3[SB_BODY..SB_BODY + 4].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(Superblock::decode(&v3).err(), Some(3));
        assert!(!dec.pieces);
        let v5 = Superblock { pieces: true, ..sb }.encode();
        assert_eq!(u32::from_le_bytes(v5[8..12].try_into().unwrap()), 5);
        assert!(Superblock::decode(&v5).unwrap().unwrap().pieces);
    }

    #[test]
    fn piece_key_roundtrip() {
        let ident = identity_hash(b"m@1@0@ab");
        let k = piece_key(b"m@1@0@ab", 2, 8, 99);
        assert_eq!(
            split_piece_key(&k, &ident),
            Some((&b"m@1@0@ab"[..], 2, 8, 99))
        );
        assert_eq!(split_piece_key(b"m@1@0@ab", &ident), None);
        // A whole key that ends like a suffix: its identity is the whole key's.
        let whole = [&b"m@1@0@ab@s"[..], &k[8..]].concat();
        assert_eq!(split_piece_key(&whole, &identity_hash(&whole)), None);
    }

    #[test]
    fn hashes_match_python_xxhash() {
        // xxhash.xxh3_128_digest(b"abc") from the Python oracle.
        assert_eq!(
            identity_hash(b"abc"),
            [
                0x06, 0xb0, 0x5a, 0xb6, 0x73, 0x3a, 0x61, 0x85, 0x78, 0xaf, 0x5f, 0x94, 0x89, 0x2f,
                0x39, 0x50
            ]
        );
    }

    #[test]
    fn segment_header_roundtrip() {
        let uuid = [7u8; 16];
        let enc = encode_segment_header(&uuid, 5, 11);
        assert_eq!(decode_segment_header(&enc, &uuid, 5), Some(11));
        assert_eq!(decode_segment_header(&enc, &uuid, 6), None);
        assert_eq!(decode_segment_header(&enc, &[8u8; 16], 5), None);
    }

    #[test]
    fn record_roundtrip() {
        let ident = [9u8; 16];
        let obj = encode_record_header(OBJ_MAGIC, 11, 21, 100, &ident, 42, 77, b"key").unwrap();
        let rec = decode_record_header(&obj).unwrap();
        assert!(!rec.is_delete);
        assert_eq!(rec.seq, 21);
        assert_eq!(rec.payload_len, 100);
        assert_eq!(rec.storage_key, b"key");
        let del = encode_record_header(DEL_MAGIC, 11, 22, 0, &ident, 0, 0, b"").unwrap();
        let rec = decode_record_header(&del).unwrap();
        assert!(rec.is_delete);
        assert_eq!(rec.seq, 22);
    }
}
