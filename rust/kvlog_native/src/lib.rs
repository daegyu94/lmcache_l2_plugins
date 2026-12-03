// SPDX-License-Identifier: Apache-2.0
//! Rust engine of the kvlog L2 adapter.
//!
//! `format` (on-disk records), `device` (one io_uring segment log per
//! device), `engine` (index, placement, gangs, reclaim, recovery) and the
//! pyo3 binding `NativeEngine` (`pyengine`), which the Python shell uses.
//! See docs/design/kvlog/native-port.md.

pub mod device;
pub mod engine;
pub mod format;
mod pyengine;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;

fn open_err(e: device::OpenError) -> PyErr {
    match e {
        device::OpenError::Value(s) => PyValueError::new_err(s),
        device::OpenError::Io(e) => PyOSError::new_err(e.to_string()),
    }
}

/// One device without the engine, to list its records (crash tests).
#[pyclass]
struct NativeV4Device {
    dev: std::sync::Arc<device::Device>,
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
        Ok(Self { dev })
    }

    /// Every valid record in the device image:
    /// (seg, epoch, is_delete, ident, seq, payload_len, off, storage_key).
    #[allow(clippy::type_complexity)]
    fn scan(
        &self,
        py: Python<'_>,
    ) -> PyResult<Vec<(u64, u64, bool, Vec<u8>, u64, u64, u64, Vec<u8>)>> {
        let (_clock, segs) = py
            .allow_threads(|| self.dev.scan())
            .map_err(|e| PyOSError::new_err(e.to_string()))?;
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
}

#[pymodule]
fn kvlog_native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeV4Device>()?;
    m.add_class::<pyengine::NativeEngine>()?;
    Ok(())
}
