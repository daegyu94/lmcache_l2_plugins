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
}

impl Superblock {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0u8; SUPERBLOCK_BYTES];
        let name = self.pool_name.as_bytes();
        buf[0..8].copy_from_slice(SB_MAGIC);
        buf[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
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

    pub fn decode(buf: &[u8]) -> Option<Superblock> {
        if buf.len() < SB_BODY + 4 || &buf[0..8] != SB_MAGIC.as_slice() {
            return None;
        }
        let stored = u32::from_le_bytes(buf[SB_BODY..SB_BODY + 4].try_into().ok()?);
        if stored != crc32(&buf[0..SB_BODY]) {
            return None;
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().ok()?);
        if version != FORMAT_VERSION {
            return None;
        }
        let mut name = [0u8; 32];
        name.copy_from_slice(&buf[12..44]);
        let end = name.iter().position(|b| *b == 0).unwrap_or(32);
        let pool_name = String::from_utf8_lossy(&name[..end]).into_owned();
        let mut uuid = [0u8; 16];
        uuid.copy_from_slice(&buf[44..60]);
        Some(Superblock {
            pool_name,
            device_uuid: uuid,
            segment_bytes: u64::from_le_bytes(buf[60..68].try_into().ok()?),
            num_segments: u64::from_le_bytes(buf[68..76].try_into().ok()?),
            align: u32::from_le_bytes(buf[76..80].try_into().ok()?),
        })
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
    if ident.len() != 16 || OBJ_BODY + storage_key.len() + 4 > OBJECT_HEADER_BYTES {
        return None;
    }
    let mut buf = vec![0u8; OBJECT_HEADER_BYTES];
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
    Some(buf)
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
        };
        let enc = sb.encode();
        let dec = Superblock::decode(&enc).unwrap();
        assert_eq!(dec.pool_name, "kvbench");
        assert_eq!(dec.device_uuid, [3u8; 16]);
        assert_eq!(dec.segment_bytes, 1 << 30);
        assert_eq!(dec.num_segments, 2047);
        assert_eq!(dec.align, 16 << 10);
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
