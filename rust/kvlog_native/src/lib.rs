// SPDX-License-Identifier: Apache-2.0
//! Native segment-log connector for the kvlog L2 adapter.
//!
//! The Python shell owns the LMCache API and placement policy. This crate
//! owns the on-disk bytes: a pool directory with `super`, `log`, and
//! `segment.<idx>` files. Every segment file starts with a 16 KiB segment
//! header and holds object/tombstone records, mirroring the Python v4
//! format. The Python adapter uses the same seq/tombstone rules.
//!
//! This is stage 1 of the transition in docs/design/kvlog/rust_port.md:
//! buffered file I/O first; O_DIRECT and the native index follow.

pub mod device;
pub mod engine;
pub mod format;
mod pyengine;

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use xxhash_rust::xxh3::xxh3_64;

const SUPER_MAGIC: &str = "KVLOGNS1";
const SEG_MAGIC: &[u8; 8] = b"KVLOGSG1";
const OBJ_MAGIC: &[u8; 8] = b"KVLOGOB1";
const DEL_MAGIC: &[u8; 8] = b"KVLOGDL1";
const SEGMENT_HEADER_BYTES: usize = 16 * 1024;
const OBJECT_HEADER_BYTES: usize = 4096;
const FORMAT_VERSION: u32 = 4;

fn io_err(e: std::io::Error) -> PyErr {
    PyOSError::new_err(e.to_string())
}

fn crc32(buf: &[u8]) -> u32 {
    crc32fast::hash(buf)
}

fn align_up(n: u64, align: u64) -> u64 {
    if align == 0 {
        return n;
    }
    n.div_ceil(align) * align
}

fn segment_path(dir: &Path, seg: u64) -> PathBuf {
    dir.join(format!("segment.{seg:06}"))
}

fn encode_segment_header(uuid: u64, seg: u64, epoch: u64) -> Vec<u8> {
    let mut buf = vec![0u8; SEGMENT_HEADER_BYTES];
    buf[0..8].copy_from_slice(SEG_MAGIC);
    buf[8..16].copy_from_slice(&uuid.to_le_bytes());
    buf[16..24].copy_from_slice(&seg.to_le_bytes());
    buf[24..32].copy_from_slice(&epoch.to_le_bytes());
    let crc = crc32(&buf[0..32]);
    buf[32..36].copy_from_slice(&crc.to_le_bytes());
    buf
}

fn decode_segment_header(buf: &[u8], uuid: u64, seg: u64) -> Option<u64> {
    if buf.len() < 36 || &buf[0..8] != SEG_MAGIC.as_slice() {
        return None;
    }
    let stored_crc = u32::from_le_bytes(buf[32..36].try_into().ok()?);
    if stored_crc != crc32(&buf[0..32]) {
        return None;
    }
    if u64::from_le_bytes(buf[8..16].try_into().ok()?) != uuid {
        return None;
    }
    if u64::from_le_bytes(buf[16..24].try_into().ok()?) != seg {
        return None;
    }
    Some(u64::from_le_bytes(buf[24..32].try_into().ok()?))
}

#[allow(dead_code)]
struct RecordHeader {
    is_delete: bool,
    seq: u64,
    payload_len: u64,
    ident: [u8; 16],
    storage_key: Vec<u8>,
}

#[allow(clippy::too_many_arguments)]
fn encode_record_header(
    magic: &[u8; 8],
    epoch: u64,
    seq: u64,
    payload_len: u64,
    ident: &[u8],
    gang: u64,
    payload_hash: u64,
    storage_key: &[u8],
) -> PyResult<Vec<u8>> {
    if ident.len() != 16 {
        return Err(PyValueError::new_err("identity must be 16 bytes"));
    }
    if storage_key.len() > OBJECT_HEADER_BYTES - 128 {
        return Err(PyValueError::new_err("storage key too large"));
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
    let body = 66 + storage_key.len();
    let crc = crc32(&buf[0..body]);
    buf[body..body + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(buf)
}

fn decode_record_header(buf: &[u8], epoch: u64) -> Option<RecordHeader> {
    if buf.len() < OBJECT_HEADER_BYTES {
        return None;
    }
    let magic = &buf[0..8];
    let is_delete = magic == DEL_MAGIC.as_slice();
    if magic != OBJ_MAGIC.as_slice() && !is_delete {
        return None;
    }
    let rec_epoch = u64::from_le_bytes(buf[8..16].try_into().ok()?);
    if rec_epoch != epoch {
        return None;
    }
    let payload_len = u64::from_le_bytes(buf[16..24].try_into().ok()?);
    let mut ident = [0u8; 16];
    ident.copy_from_slice(&buf[24..40]);
    let key_len = u16::from_le_bytes(buf[56..58].try_into().ok()?) as usize;
    if is_delete && (payload_len != 0 || key_len != 0) {
        return None;
    }
    let body = 66 + key_len;
    if body + 4 > OBJECT_HEADER_BYTES {
        return None;
    }
    let stored_crc = u32::from_le_bytes(buf[body..body + 4].try_into().ok()?);
    if stored_crc != crc32(&buf[0..body]) {
        return None;
    }
    Some(RecordHeader {
        is_delete,
        seq: u64::from_le_bytes(buf[58..66].try_into().ok()?),
        payload_len,
        ident,
        storage_key: buf[66..body].to_vec(),
    })
}

struct PoolState {
    clock: u64,
    open_seg: Option<u64>,
    write_off: u64,
    used: Vec<bool>,
    delete_count: Vec<u32>,
}

#[pyclass]
struct NativePool {
    dir: PathBuf,
    uuid: u64,
    pool_name: String,
    segment_bytes: u64,
    segments: u64,
    align: u64,
    use_odirect: bool,
    state: Mutex<PoolState>,
}

impl NativePool {
    fn super_path(&self) -> PathBuf {
        self.dir.join("super")
    }

    fn log_path(&self) -> PathBuf {
        self.dir.join("log")
    }

    fn write_super(&self, clean: bool) -> PyResult<()> {
        let body = format!(
            "{SUPER_MAGIC}\nversion={FORMAT_VERSION}\npool={}\nuuid={}\n\
             segment_bytes={}\nsegments={}\nalign={}\nclean={}\n",
            self.pool_name,
            self.uuid,
            self.segment_bytes,
            self.segments,
            self.align,
            if clean { 1 } else { 0 },
        );
        let crc = crc32(body.as_bytes());
        let text = format!("{body}crc={crc:08x}\n");
        fs::write(self.super_path(), text).map_err(io_err)?;
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn read_super(dir: &Path) -> PyResult<Option<(String, u64, u64, u64, u64, bool)>> {
        let text = match fs::read_to_string(dir.join("super")) {
            Ok(t) => t,
            Err(_) => return Ok(None),
        };
        let mut body = String::new();
        let mut crc_text = None;
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("crc=") {
                crc_text = Some(rest.to_string());
            } else {
                body.push_str(line);
                body.push('\n');
            }
        }
        let Some(crc_text) = crc_text else {
            return Ok(None);
        };
        let Ok(crc) = u32::from_str_radix(&crc_text, 16) else {
            return Ok(None);
        };
        if crc32(body.as_bytes()) != crc {
            return Ok(None);
        }
        let mut pool = String::new();
        let mut uuid = 0u64;
        let mut segment_bytes = 0u64;
        let mut segments = 0u64;
        let mut align = 0u64;
        let mut clean = false;
        for line in body.lines() {
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            match k {
                SUPER_MAGIC => {}
                "pool" => pool = v.to_string(),
                "uuid" => uuid = v.parse().unwrap_or(0),
                "segment_bytes" => segment_bytes = v.parse().unwrap_or(0),
                "segments" => segments = v.parse().unwrap_or(0),
                "align" => align = v.parse().unwrap_or(0),
                "clean" => clean = v == "1",
                _ => {}
            }
        }
        Ok(Some((pool, uuid, segment_bytes, segments, align, clean)))
    }

    fn mark_clean(&self) {
        let _ = self.write_super(true);
    }
}

impl Drop for NativePool {
    fn drop(&mut self) {
        self.mark_clean();
    }
}

#[pymethods]
impl NativePool {
    #[new]
    #[pyo3(signature = (dir, pool_name, segment_bytes, segments, align, format_if_empty=false, use_odirect=false))]
    fn new(
        dir: String,
        pool_name: String,
        segment_bytes: u64,
        segments: u64,
        align: u64,
        format_if_empty: bool,
        use_odirect: bool,
    ) -> PyResult<Self> {
        let path = PathBuf::from(&dir);
        fs::create_dir_all(&path).map_err(io_err)?;
        let existing = Self::read_super(&path)?;
        let (uuid, _clean) = match existing {
            Some((pool, uuid, sb, ns, al, clean)) => {
                if pool != pool_name || sb != segment_bytes || ns != segments || al != align {
                    return Err(PyValueError::new_err(
                        "pool geometry does not match the on-disk superblock",
                    ));
                }
                (uuid, clean)
            }
            None => {
                if !format_if_empty {
                    return Err(PyValueError::new_err(
                        "pool is not formatted; set format_if_empty",
                    ));
                }
                let uuid = xxh3_64(format!("{pool_name}:{dir}").as_bytes());
                (uuid, false)
            }
        };
        let mut used = vec![false; segments as usize];
        let delete_count = vec![0u32; segments as usize];
        for (i, slot) in used.iter_mut().enumerate() {
            let p = segment_path(&path, i as u64);
            if p.exists() {
                *slot = true;
            }
        }
        let pool = NativePool {
            dir: path,
            uuid,
            pool_name,
            segment_bytes,
            segments,
            align,
            use_odirect,
            state: Mutex::new(PoolState {
                clock: 1,
                open_seg: None,
                write_off: SEGMENT_HEADER_BYTES as u64,
                used,
                delete_count,
            }),
        };
        pool.write_super(false)?;
        Ok(pool)
    }

    /// Return every valid record: (segment, epoch, is_delete, ident, seq,
    /// payload_len, offset).
    #[allow(clippy::type_complexity)]
    fn scan(&self) -> PyResult<Vec<(u64, u64, bool, Vec<u8>, u64, u64, u64, Vec<u8>)>> {
        let mut out = Vec::new();
        for seg in 0..self.segments {
            let path = segment_path(&self.dir, seg);
            let file = match File::open(&path) {
                Ok(f) => f,
                Err(_) => continue,
            };
            let mut seg_hdr = vec![0u8; SEGMENT_HEADER_BYTES];
            if file.read_exact_at(&mut seg_hdr, 0).is_err() {
                continue;
            }
            let Some(epoch) = decode_segment_header(&seg_hdr, self.uuid, seg) else {
                continue;
            };
            let mut off = SEGMENT_HEADER_BYTES as u64;
            let mut hdr = vec![0u8; OBJECT_HEADER_BYTES];
            while off + OBJECT_HEADER_BYTES as u64 <= self.segment_bytes {
                if file.read_exact_at(&mut hdr, off).is_err() {
                    break;
                }
                let Some(rec) = decode_record_header(&hdr, epoch) else {
                    break;
                };
                let span = if rec.is_delete {
                    OBJECT_HEADER_BYTES as u64
                } else {
                    align_up(OBJECT_HEADER_BYTES as u64 + rec.payload_len, self.align)
                };
                out.push((
                    seg,
                    epoch,
                    rec.is_delete,
                    rec.ident.to_vec(),
                    rec.seq,
                    rec.payload_len,
                    off,
                    rec.storage_key,
                ));
                off += span;
            }
        }
        Ok(out)
    }

    /// Reserve space: (segment, offset, epoch).
    #[pyo3(signature = (span, deletes=0))]
    fn allocate(&self, span: u64, deletes: u32) -> PyResult<(u64, u64, u64)> {
        let mut st = self.state.lock().unwrap();
        let seg = match st.open_seg {
            Some(seg) if st.write_off + span <= self.segment_bytes => seg,
            _ => {
                let candidate = st
                    .used
                    .iter()
                    .position(|u| !u)
                    .ok_or_else(|| PyValueError::new_err("pool is full"))?
                    as u64;
                st.clock += 1;
                let epoch = st.clock;
                let hdr = encode_segment_header(self.uuid, candidate, epoch);
                let path = segment_path(&self.dir, candidate);
                let file = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&path)
                    .map_err(io_err)?;
                file.write_all_at(&hdr, 0).map_err(io_err)?;
                file.set_len(SEGMENT_HEADER_BYTES as u64).map_err(io_err)?;
                st.used[candidate as usize] = true;
                st.open_seg = Some(candidate);
                st.write_off = SEGMENT_HEADER_BYTES as u64;
                if let Ok(mut log) = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.log_path())
                {
                    let _ = writeln!(log, "open seg={candidate} epoch={epoch}");
                }
                candidate
            }
        };
        if st.write_off + span > self.segment_bytes {
            return Err(PyValueError::new_err("object larger than a segment"));
        }
        let epoch = st.clock;
        let off = st.write_off;
        st.write_off += span;
        if deletes > 0 {
            st.delete_count[seg as usize] += deletes;
        }
        Ok((seg, off, epoch))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (seg, off, epoch, seq, ident, gang, storage_key, payload))]
    fn write_object(
        &self,
        seg: u64,
        off: u64,
        epoch: u64,
        seq: u64,
        ident: &[u8],
        gang: u64,
        storage_key: &[u8],
        payload: &[u8],
    ) -> PyResult<()> {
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
        )?;
        let file = OpenOptions::new()
            .write(true)
            .open(segment_path(&self.dir, seg))
            .map_err(io_err)?;
        file.write_all_at(&hdr, off).map_err(io_err)?;
        file.write_all_at(payload, off + OBJECT_HEADER_BYTES as u64)
            .map_err(io_err)?;
        Ok(())
    }

    fn write_tombstones(
        &self,
        seg: u64,
        off: u64,
        epoch: u64,
        items: Vec<(Vec<u8>, u64)>,
    ) -> PyResult<()> {
        let file = OpenOptions::new()
            .write(true)
            .open(segment_path(&self.dir, seg))
            .map_err(io_err)?;
        for (i, (ident, seq)) in items.iter().enumerate() {
            let hdr = encode_record_header(DEL_MAGIC, epoch, *seq, 0, ident, 0, 0, &[])?;
            file.write_all_at(&hdr, off + (i * OBJECT_HEADER_BYTES) as u64)
                .map_err(io_err)?;
        }
        Ok(())
    }

    fn read_object(&self, seg: u64, off: u64, length: u64) -> PyResult<Vec<u8>> {
        let file = File::open(segment_path(&self.dir, seg)).map_err(io_err)?;
        let mut buf = vec![0u8; length as usize];
        file.read_exact_at(&mut buf, off + OBJECT_HEADER_BYTES as u64)
            .map_err(io_err)?;
        Ok(buf)
    }

    fn release(&self, seg: u64) -> PyResult<()> {
        let mut st = self.state.lock().unwrap();
        let path = segment_path(&self.dir, seg);
        if path.exists() {
            fs::remove_file(&path).map_err(io_err)?;
        }
        if let Ok(mut log) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path())
        {
            let _ = writeln!(log, "release seg={seg}");
        }
        if (seg as usize) < st.used.len() {
            st.used[seg as usize] = false;
            st.delete_count[seg as usize] = 0;
        }
        if st.open_seg == Some(seg) {
            st.open_seg = None;
            st.write_off = SEGMENT_HEADER_BYTES as u64;
        }
        Ok(())
    }

    fn flush(&self) -> PyResult<()> {
        self.write_super(true)
    }

    fn stats(&self, py: Python<'_>) -> PyResult<PyObject> {
        let st = self.state.lock().unwrap();
        let d = PyDict::new(py);
        d.set_item("used_segments", st.used.iter().filter(|u| **u).count())?;
        d.set_item("segments", self.segments)?;
        d.set_item("open_segment", st.open_seg)?;
        d.set_item("write_offset", st.write_off)?;
        d.set_item("use_odirect", self.use_odirect)?;
        Ok(d.into_any().unbind())
    }
}

fn open_err(e: device::OpenError) -> PyErr {
    match e {
        device::OpenError::Value(s) => PyValueError::new_err(s),
        device::OpenError::Io(e) => io_err(e),
    }
}

/// One v4 device without the engine: golden checks and fingerprints.
/// Its own clock gives segment epochs above every scanned seq.
#[pyclass]
struct NativeV4Device {
    dev: std::sync::Arc<device::Device>,
    clock: std::sync::atomic::AtomicU64,
}

#[pymethods]
impl NativeV4Device {
    #[new]
    #[pyo3(signature = (path, pool_name, segment_bytes, capacity_bytes=0, align=16384, format_if_empty=false, use_odirect=false))]
    fn new(
        path: String,
        pool_name: String,
        segment_bytes: u64,
        capacity_bytes: u64,
        align: u64,
        format_if_empty: bool,
        use_odirect: bool,
    ) -> PyResult<Self> {
        let opts = device::DeviceOpts {
            pool_name,
            capacity_bytes,
            segment_bytes,
            align,
            use_odirect,
            format_if_empty,
            io_threads: 0,
            max_inflight_bytes: 64 << 20,
            write_age_ms: 50,
            verify_on_read: false,
        };
        let dev = device::Device::open(0, &path, &opts).map_err(open_err)?;
        Ok(Self {
            dev,
            clock: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Every valid record in the v4 device image:
    /// (seg, epoch, is_delete, ident, seq, payload_len, off, storage_key).
    #[allow(clippy::type_complexity)]
    fn scan(
        &self,
        py: Python<'_>,
    ) -> PyResult<Vec<(u64, u64, bool, Vec<u8>, u64, u64, u64, Vec<u8>)>> {
        let (clock, segs) = py.allow_threads(|| self.dev.scan()).map_err(io_err)?;
        self.clock
            .fetch_max(clock, std::sync::atomic::Ordering::SeqCst);
        let mut out = Vec::new();
        for (seg, epoch, records) in segs {
            for (off, r) in records {
                out.push((
                    seg as u64,
                    epoch,
                    r.is_delete,
                    r.ident.to_vec(),
                    r.seq,
                    r.payload_len,
                    off,
                    r.storage_key,
                ));
            }
        }
        Ok(out)
    }

    /// Per-segment state after `scan`, for fingerprints:
    /// (seg, state 0 free/1 open/2 sealed, epoch, deletes, min_seq,
    /// max_seq, delete_seq_max).
    #[allow(clippy::type_complexity)]
    fn segments(&self) -> Vec<(u64, u8, u64, u64, u64, u64, u64)> {
        self.dev
            .state()
            .segments
            .iter()
            .enumerate()
            .map(|(i, s)| {
                let state = match s.state {
                    device::SegState::Free => 0,
                    device::SegState::Open => 1,
                    device::SegState::Sealed => 2,
                };
                (
                    i as u64,
                    state,
                    s.epoch,
                    s.deletes,
                    s.min_seq,
                    s.max_seq,
                    s.delete_seq_max,
                )
            })
            .collect()
    }

    #[pyo3(signature = (span, deletes=0))]
    fn allocate(&self, span: u64, deletes: u64) -> PyResult<Option<(u64, u64, u64)>> {
        let next = || self.clock.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let placed = self.dev.allocate(span, &next, deletes).map_err(io_err)?;
        Ok(placed.map(|(seg, off, epoch)| {
            // No reclaim runs here, so the reservation is done at once.
            self.dev.write_done(seg);
            (seg as u64, off, epoch)
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn write_object(
        &self,
        seg: u64,
        off: u64,
        epoch: u64,
        seq: u64,
        ident: &[u8],
        gang: u64,
        storage_key: &[u8],
        payload: &[u8],
    ) -> PyResult<()> {
        let ident: [u8; 16] = ident
            .try_into()
            .map_err(|_| PyValueError::new_err("identity must be 16 bytes"))?;
        self.clock
            .fetch_max(seq, std::sync::atomic::Ordering::SeqCst);
        let item = device::WriteItem {
            payload,
            payload_hash: xxh3_64(payload),
            ident,
            gang,
            storage_key,
            seq,
        };
        let at = self.dev.segment_offset(seg as usize) + off;
        let (ok, _) = self.dev.write_run(at, &[item], epoch).map_err(io_err)?;
        if !ok[0] {
            return Err(PyOSError::new_err("short write"));
        }
        Ok(())
    }

    fn read_object(&self, seg: u64, off: u64, length: u64) -> PyResult<Vec<u8>> {
        self.dev
            .read_payload(seg as usize, off, length)
            .map_err(io_err)
    }

    fn release(&self, seg: u64) -> bool {
        self.dev.release(seg as usize)
    }

    /// Write the clean marker, unless a resynced torn record is still live.
    fn mark_clean(&self) {
        self.dev.mark_clean();
    }

    fn stats(&self, py: Python<'_>) -> PyResult<PyObject> {
        use std::sync::atomic::Ordering::Relaxed;
        let d = PyDict::new(py);
        d.set_item("path", &self.dev.path)?;
        d.set_item("num_segments", self.dev.num_segments)?;
        d.set_item("segment_bytes", self.dev.segment_bytes)?;
        d.set_item("bytes_written", self.dev.bytes_written.load(Relaxed))?;
        d.set_item("bytes_read", self.dev.bytes_read.load(Relaxed))?;
        d.set_item("clean", self.dev.clean)?;
        d.set_item("scan_resyncs", self.dev.scan_resyncs.load(Relaxed))?;
        d.set_item(
            "scan_skipped_bytes",
            self.dev.scan_skipped_bytes.load(Relaxed),
        )?;
        d.set_item("release_failures", self.dev.release_failures())?;
        Ok(d.into_any().unbind())
    }
}

#[pymodule]
fn kvlog_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativePool>()?;
    m.add_class::<NativeV4Device>()?;
    m.add_class::<pyengine::NativeEngine>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_header_roundtrip() {
        let hdr = encode_segment_header(9, 3, 7);
        assert_eq!(decode_segment_header(&hdr, 9, 3), Some(7));
        assert_eq!(decode_segment_header(&hdr, 9, 4), None);
        assert_eq!(decode_segment_header(&hdr, 8, 3), None);
    }

    #[test]
    fn record_header_roundtrip() {
        let ident = [5u8; 16];
        let hdr = encode_record_header(OBJ_MAGIC, 3, 11, 100, &ident, 2, 77, b"key").unwrap();
        let rec = decode_record_header(&hdr, 3).unwrap();
        assert!(!rec.is_delete);
        assert_eq!(rec.seq, 11);
        assert_eq!(rec.payload_len, 100);
        assert_eq!(rec.storage_key, b"key");

        let del = encode_record_header(DEL_MAGIC, 3, 12, 0, &ident, 0, 0, b"").unwrap();
        let rec = decode_record_header(&del, 3).unwrap();
        assert!(rec.is_delete);
        assert_eq!(rec.seq, 12);
    }

    #[test]
    fn pool_write_scan_read_release() {
        // NativePool creates the directory; the guard removes it.
        let dir = crate::device::tests::tmp_dir("native_pool");
        let pool = NativePool::new(
            dir.to_string_lossy().into_owned(),
            "p".to_string(),
            1 << 20,
            4,
            4096,
            true,
            false,
        )
        .unwrap();
        let (seg, off, epoch) = pool.allocate(8192, 0).unwrap();
        let ident = [7u8; 16];
        let payload = vec![9u8; 100];
        pool.write_object(seg, off, epoch, 1, &ident, 42, b"key", &payload)
            .unwrap();
        let records = pool.scan().unwrap();
        assert!(records
            .iter()
            .any(|r| r.0 == seg && r.3 == ident.to_vec() && r.5 == 100 && r.7 == b"key"));
        assert_eq!(pool.read_object(seg, off, 100).unwrap(), payload);
        pool.release(seg).unwrap();
        assert!(pool.scan().unwrap().is_empty());
    }
}
