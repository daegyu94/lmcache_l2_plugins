// SPDX-License-Identifier: Apache-2.0
//! One kvlog device in the v4 format: superblocks, segment log, records.
//!
//! This is the Rust counterpart of the Python `DeviceLog`; it operates on a
//! whole block device or a file with the same image. Stage 1 uses buffered
//! `pread`/`pwrite`; O_DIRECT and the native engine follow in later slices.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::os::unix::fs::FileExt;
use std::sync::Mutex;

use xxhash_rust::xxh3::xxh3_64;

use crate::format::*;

#[derive(Clone)]
pub struct ScanRecord {
    pub seg: u64,
    pub epoch: u64,
    pub is_delete: bool,
    pub ident: [u8; 16],
    pub seq: u64,
    pub payload_len: u64,
    pub off: u64,
    pub storage_key: Vec<u8>,
}

struct DeviceState {
    free: Vec<bool>,
    open_seg: Option<u64>,
    write_off: u64,
    clock: u64,
    deletes: Vec<u32>,
    min_seq: Vec<u64>,
    max_seq: Vec<u64>,
    delete_seq_max: Vec<u64>,
}

pub struct NativeDevice {
    file: File,
    pub path: String,
    pub uuid: [u8; 16],
    pub segment_bytes: u64,
    pub num_segments: u64,
    pub align: u64,
    pub clean: bool,
    pub failed: bool,
    pub bytes_written: u64,
    pub bytes_read: u64,
    pub scan_resyncs: u64,
    pub scan_skipped_bytes: u64,
    pub release_failures: u32,
    state: Mutex<DeviceState>,
}

impl NativeDevice {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        path: &str,
        pool_name: &str,
        segment_bytes: u64,
        capacity_bytes: u64,
        align: u64,
        format_if_empty: bool,
        _use_odirect: bool,
    ) -> io::Result<Self> {
        let mut opts = OpenOptions::new();
        opts.read(true).write(true);
        opts.create(format_if_empty);
        let mut file = opts.open(path)?;
        let meta_len = file.metadata()?.len();
        let size = if meta_len > 0 {
            meta_len
        } else {
            file.seek(SeekFrom::End(0))?
        };
        let mut sb_buf = vec![0u8; SUPERBLOCK_BYTES];
        let read_ok = file.read_exact_at(&mut sb_buf, 0).is_ok();
        let (num_segments, uuid) = match read_ok.then(|| Superblock::decode(&sb_buf)).flatten() {
            Some(sb) => {
                if sb.pool_name != pool_name
                    || sb.segment_bytes != segment_bytes
                    || sb.align as u64 != align
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "pool geometry does not match the superblock",
                    ));
                }
                (sb.num_segments, sb.device_uuid)
            }
            None => {
                if !format_if_empty {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "device is not formatted for this pool",
                    ));
                }
                let cap = if capacity_bytes > 0 {
                    size.min(capacity_bytes)
                } else {
                    size
                };
                if cap < segment_bytes {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "device is smaller than one segment",
                    ));
                }
                let uuid = derive_uuid(pool_name, path);
                let sb = Superblock {
                    pool_name: pool_name.to_string(),
                    device_uuid: uuid,
                    segment_bytes,
                    num_segments: cap / segment_bytes,
                    align: align as u32,
                };
                let enc = sb.encode();
                file.write_all_at(&enc, SUPERBLOCK_OFFSETS[0])?;
                file.write_all_at(&enc, SUPERBLOCK_OFFSETS[1])?;
                let zero = vec![0u8; CLEAN_BYTES];
                file.write_all_at(&zero, CLEAN_OFFSET)?;
                (cap / segment_bytes, uuid)
            }
        };
        let mut clean_buf = vec![0u8; CLEAN_BYTES];
        let clean = file.read_exact_at(&mut clean_buf, CLEAN_OFFSET).is_ok()
            && clean_buf[..CLEAN_MAGIC.len()] == *CLEAN_MAGIC;
        let zero = vec![0u8; CLEAN_BYTES];
        let _ = file.write_all_at(&zero, CLEAN_OFFSET);
        Ok(NativeDevice {
            file,
            path: path.to_string(),
            uuid,
            segment_bytes,
            num_segments,
            align,
            clean,
            failed: false,
            bytes_written: 0,
            bytes_read: 0,
            scan_resyncs: 0,
            scan_skipped_bytes: 0,
            release_failures: 0,
            state: Mutex::new(DeviceState {
                free: vec![true; num_segments as usize],
                open_seg: None,
                write_off: SEGMENT_HEADER_BYTES as u64,
                clock: 0,
                deletes: vec![0; num_segments as usize],
                min_seq: vec![0; num_segments as usize],
                max_seq: vec![0; num_segments as usize],
                delete_seq_max: vec![0; num_segments as usize],
            }),
        })
    }

    fn segment_offset(&self, seg: u64) -> u64 {
        DATA_START + seg * self.segment_bytes
    }

    pub fn mark_clean(&self) {
        let mut buf = vec![0u8; CLEAN_BYTES];
        buf[..CLEAN_MAGIC.len()].copy_from_slice(CLEAN_MAGIC);
        let _ = self.file.write_all_at(&buf, CLEAN_OFFSET);
    }

    pub fn scan(&mut self) -> io::Result<Vec<ScanRecord>> {
        let mut out = Vec::new();
        let mut st = self.state.lock().unwrap();
        st.free = vec![true; self.num_segments as usize];
        st.open_seg = None;
        st.write_off = SEGMENT_HEADER_BYTES as u64;
        st.deletes = vec![0; self.num_segments as usize];
        st.min_seq = vec![0; self.num_segments as usize];
        st.max_seq = vec![0; self.num_segments as usize];
        st.delete_seq_max = vec![0; self.num_segments as usize];
        self.scan_resyncs = 0;
        self.scan_skipped_bytes = 0;
        for seg in 0..self.num_segments {
            let base = self.segment_offset(seg);
            let mut hdr = vec![0u8; SEGMENT_HEADER_BYTES];
            if self.file.read_exact_at(&mut hdr, base).is_err() {
                continue;
            }
            let Some(epoch) = decode_segment_header(&hdr, &self.uuid, seg) else {
                continue;
            };
            st.clock = st.clock.max(epoch);
            let mut off = SEGMENT_HEADER_BYTES as u64;
            let mut records = 0u64;
            while off + OBJECT_HEADER_BYTES as u64 <= self.segment_bytes {
                let mut hb = vec![0u8; OBJECT_HEADER_BYTES];
                if self.file.read_exact_at(&mut hb, base + off).is_err() {
                    break;
                }
                let Some(rec) = decode_record_header(&hb) else {
                    // Stage 1 stops at the first invalid record; the
                    // native-port slice 2 adds the bounded resync.
                    break;
                };
                if rec.epoch != epoch {
                    break;
                }
                let span = record_span(rec.is_delete, rec.payload_len, self.align);
                if off + span > self.segment_bytes {
                    break;
                }
                st.clock = st.clock.max(rec.seq);
                let idx = seg as usize;
                if st.min_seq[idx] == 0 || rec.seq < st.min_seq[idx] {
                    st.min_seq[idx] = rec.seq;
                }
                st.max_seq[idx] = st.max_seq[idx].max(rec.seq);
                if rec.is_delete {
                    st.deletes[idx] += 1;
                    st.delete_seq_max[idx] = st.delete_seq_max[idx].max(rec.seq);
                }
                out.push(ScanRecord {
                    seg,
                    epoch,
                    is_delete: rec.is_delete,
                    ident: rec.ident,
                    seq: rec.seq,
                    payload_len: rec.payload_len,
                    off,
                    storage_key: rec.storage_key,
                });
                records += 1;
                off += span;
            }
            if records > 0 {
                st.free[seg as usize] = false;
            }
        }
        Ok(out)
    }

    pub fn allocate(&mut self, span: u64, deletes: u32) -> io::Result<Option<(u64, u64, u64)>> {
        let mut st = self.state.lock().unwrap();
        if self.failed {
            return Ok(None);
        }
        if let Some(seg) = st.open_seg {
            if st.write_off + span <= self.segment_bytes {
                let off = st.write_off;
                st.write_off += span;
                st.deletes[seg as usize] += deletes;
                return Ok(Some((seg, off, st.clock)));
            }
            st.open_seg = None;
        }
        let Some(seg) = st.free.iter().position(|free| *free) else {
            return Ok(None);
        };
        let seg = seg as u64;
        st.clock += 1;
        let epoch = st.clock;
        let hdr = encode_segment_header(&self.uuid, seg, epoch);
        self.file.write_all_at(&hdr, self.segment_offset(seg))?;
        st.free[seg as usize] = false;
        st.open_seg = Some(seg);
        st.deletes[seg as usize] += deletes;
        st.write_off = SEGMENT_HEADER_BYTES as u64 + span;
        Ok(Some((seg, SEGMENT_HEADER_BYTES as u64, epoch)))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_object(
        &mut self,
        seg: u64,
        off: u64,
        epoch: u64,
        seq: u64,
        ident: &[u8; 16],
        gang: u64,
        storage_key: &[u8],
        payload: &[u8],
    ) -> io::Result<()> {
        {
            let mut st = self.state.lock().unwrap();
            st.clock = st.clock.max(seq);
        }
        let phash = xxh3_64(payload);
        let hdr = encode_record_header(
            OBJ_MAGIC,
            epoch,
            seq,
            payload.len() as u64,
            ident,
            gang,
            phash,
            storage_key,
        )
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "record too large"))?;
        let base = self.segment_offset(seg) + off;
        self.file.write_all_at(&hdr, base)?;
        self.file
            .write_all_at(payload, base + OBJECT_HEADER_BYTES as u64)?;
        self.bytes_written += hdr.len() as u64 + payload.len() as u64;
        Ok(())
    }

    pub fn write_tombstones(
        &mut self,
        seg: u64,
        off: u64,
        epoch: u64,
        items: &[([u8; 16], u64)],
    ) -> io::Result<()> {
        {
            let mut st = self.state.lock().unwrap();
            for (_, seq) in items.iter() {
                st.clock = st.clock.max(*seq);
            }
        }
        let base = self.segment_offset(seg) + off;
        for (i, (ident, seq)) in items.iter().enumerate() {
            let hdr = encode_record_header(DEL_MAGIC, epoch, *seq, 0, ident, 0, 0, b"")
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "tombstone too large")
                })?;
            self.file
                .write_all_at(&hdr, base + (i * OBJECT_HEADER_BYTES) as u64)?;
            self.bytes_written += hdr.len() as u64;
        }
        Ok(())
    }

    pub fn read_object(&mut self, seg: u64, off: u64, length: u64) -> io::Result<Vec<u8>> {
        let base = self.segment_offset(seg) + off + OBJECT_HEADER_BYTES as u64;
        let mut buf = vec![0u8; length as usize];
        self.file.read_exact_at(&mut buf, base)?;
        self.bytes_read += length;
        Ok(buf)
    }

    pub fn release(&mut self, seg: u64) -> io::Result<bool> {
        let zero = vec![0u8; SEGMENT_HEADER_BYTES];
        let ok = self
            .file
            .write_all_at(&zero, self.segment_offset(seg))
            .is_ok();
        if !ok {
            self.release_failures += 1;
            return Ok(false);
        }
        let mut st = self.state.lock().unwrap();
        if (seg as usize) < st.free.len() {
            st.free[seg as usize] = true;
            st.deletes[seg as usize] = 0;
            st.min_seq[seg as usize] = 0;
            st.max_seq[seg as usize] = 0;
            st.delete_seq_max[seg as usize] = 0;
        }
        if st.open_seg == Some(seg) {
            st.open_seg = None;
            st.write_off = SEGMENT_HEADER_BYTES as u64;
        }
        self.release_failures = 0;
        Ok(true)
    }
}

impl Drop for NativeDevice {
    fn drop(&mut self) {
        self.mark_clean();
    }
}

fn derive_uuid(pool_name: &str, path: &str) -> [u8; 16] {
    let a = xxh3_64(format!("{pool_name}:{path}").as_bytes()).to_le_bytes();
    let b = xxh3_64(format!("{path}:{pool_name}").as_bytes()).to_le_bytes();
    let mut uuid = [0u8; 16];
    uuid[..8].copy_from_slice(&a);
    uuid[8..].copy_from_slice(&b);
    uuid
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    fn tmp_path(name: &str) -> String {
        let p = env::temp_dir().join(format!("kvlog_dev_{name}_{}", std::process::id()));
        let _ = std::fs::remove_file(&p);
        p.to_string_lossy().into_owned()
    }

    #[test]
    fn device_format_write_scan_read_release() {
        let path = tmp_path("a");
        let size = DATA_START + 4 * (1 << 20);
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.set_len(size).unwrap();
        drop(f);

        let mut dev = NativeDevice::open(&path, "p", 1 << 20, 0, 4096, true, false).unwrap();
        let (seg, off, epoch) = dev.allocate(8192, 0).unwrap().unwrap();
        let ident = [7u8; 16];
        dev.write_object(seg, off, epoch, 1, &ident, 42, b"key", &[9u8; 100])
            .unwrap();
        let records = dev.scan().unwrap();
        assert!(records.iter().any(|r| {
            r.seg == seg
                && r.ident == ident
                && r.seq == 1
                && r.payload_len == 100
                && r.storage_key == b"key"
        }));
        assert_eq!(dev.read_object(seg, off, 100).unwrap(), vec![9u8; 100]);
        assert!(dev.release(seg).unwrap());
        assert!(dev.scan().unwrap().is_empty());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn clean_marker_roundtrip() {
        let path = tmp_path("b");
        let size = DATA_START + 2 * (1 << 20);
        let f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .unwrap();
        f.set_len(size).unwrap();
        drop(f);
        {
            let _dev = NativeDevice::open(&path, "p", 1 << 20, 0, 4096, true, false).unwrap();
        }
        let dev = NativeDevice::open(&path, "p", 1 << 20, 0, 4096, false, false).unwrap();
        assert!(dev.clean);
        let _ = std::fs::remove_file(&path);
    }
}
