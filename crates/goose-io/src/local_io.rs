// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs::File;
use std::fs::Metadata;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::io::{self};
use std::sync::Arc;

use goose_ir::TenantTag;

use crate::IoError;
use crate::IoGlobalContext;
use crate::io_scheduler::WeightedIoLimiter;
use crate::io_scheduler::WeightedIoPermit;

/// The admission queue of a local device. Spill files also hold the device's reserved spill
/// slots. Under an entered interrupt scope, a queued wait stops when the scope is
/// interrupted.
#[derive(Clone)]
pub struct Device {
    pub shared: Arc<WeightedIoLimiter>,
    pub spill: Option<Arc<WeightedIoLimiter>>,
}

impl std::fmt::Debug for Device {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Device").finish_non_exhaustive()
    }
}

impl Device {
    fn id(metadata: &Metadata) -> u64 {
        #[cfg(unix)]
        let id = std::os::unix::fs::MetadataExt::dev(metadata);
        #[cfg(not(unix))]
        let id = {
            let _ = metadata;
            0
        };
        id
    }

    pub fn for_file(metadata: &Metadata) -> Self {
        Self {
            shared: IoGlobalContext::current().devices.disk(Self::id(metadata)),
            spill: None,
        }
    }

    /// A spill file's device. Its I/O takes a shared slot when one is free and otherwise
    /// waits for a slot reserved for spill, so other traffic cannot stall it.
    pub fn for_spill_file(metadata: &Metadata) -> Self {
        let devices = &IoGlobalContext::current().devices;
        let id = Self::id(metadata);
        Self {
            shared: devices.disk(id),
            spill: Some(devices.spill_reserve(id)),
        }
    }

    pub fn for_parent(path: &std::path::Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        Ok(Self::for_file(&std::fs::metadata(parent)?))
    }
    pub(crate) async fn acquire_async(
        &self,
        bytes: u64,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        crate::object_store::before_deadline(crate::object_store::io_deadline(), async {
            Ok(self.shared.acquire(&TenantTag::current(), bytes).await)
        })
        .await
    }
    pub fn acquire(&self, bytes: usize) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        let tenant = TenantTag::current();
        if let Some(reserve) = &self.spill {
            if let Some(permit) = self.shared.try_acquire(&tenant, bytes as u64) {
                return Ok(permit);
            }
            return Self::wait(reserve, &tenant, bytes);
        }
        Self::wait(&self.shared, &tenant, bytes)
    }

    fn wait<'a>(
        queue: &'a WeightedIoLimiter,
        tenant: &TenantTag,
        bytes: usize,
    ) -> exn::Result<WeightedIoPermit<'a>, IoError> {
        let deadline = crate::object_store::io_deadline();
        if goose_vector::io_scheduler::interruptible() {
            queue.acquire_blocking_interruptible(
                tenant,
                bytes as u64,
                deadline,
                goose_vector::io_scheduler::INTERRUPT_POLL,
                goose_vector::io_scheduler::interrupted,
            )
        } else {
            queue.acquire_blocking(tenant, bytes as u64, deadline)
        }
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn try_acquire_speculative_owned(
        &self,
        bytes: usize,
    ) -> Option<WeightedIoPermit<'static>> {
        self.shared
            .try_acquire_speculative_owned(&TenantTag::current(), bytes as u64)
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn try_acquire_owned(&self, bytes: usize) -> Option<WeightedIoPermit<'static>> {
        self.shared
            .try_acquire_owned(&TenantTag::current(), bytes as u64)
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn acquire_blocking_owned(
        &self,
        bytes: usize,
    ) -> exn::Result<WeightedIoPermit<'static>, IoError> {
        let deadline = crate::object_store::io_deadline();
        self.shared
            .acquire_blocking_owned(&TenantTag::current(), bytes as u64, deadline)
    }
}

/// Release admission before yielding entries so recursive traversal never waits on its parent.
pub fn read_dir(
    path: impl AsRef<std::path::Path>,
) -> io::Result<impl Iterator<Item = io::Result<std::fs::DirEntry>>> {
    let path = path.as_ref();
    let device = Device::for_file(&std::fs::metadata(path)?);
    let mut iter = {
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        std::fs::read_dir(path)?
    };
    let mut entries = std::collections::VecDeque::new();
    let mut done = false;
    Ok(std::iter::from_fn(move || {
        if let Some(entry) = entries.pop_front() {
            return Some(entry);
        }
        if done {
            return None;
        }
        let _permit = match device.acquire(0) {
            Ok(permit) => permit,
            Err(error) => {
                done = true;
                return Some(Err(io::Error::other((*error).clone())));
            }
        };
        const GROUP: usize = 64;
        entries.extend(iter.by_ref().take(GROUP));
        done = entries.len() < GROUP;
        entries.pop_front()
    }))
}

/// Returns a unique hidden path next to `path` for staging an atomic replacement.
pub fn sibling_temp_path(path: &std::path::Path) -> io::Result<std::path::PathBuf> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        )
    })?;
    let mut temp = std::ffi::OsString::from(".");
    temp.push(name);
    temp.push(format!(".{}.tmp", crate::new_run_id()));
    Ok(path.with_file_name(temp))
}

/// Flushes the contents of an existing file to stable storage.
pub fn sync_file(path: &std::path::Path) -> io::Result<()> {
    // Flushing a handle on Windows needs write access; opening for write keeps the contents.
    let mut file = AdmittedFile::new(std::fs::OpenOptions::new().write(true).open(path)?)?;
    file.sync_all()
}

/// Makes a create, rename or hard link of `path` durable by syncing its directory.
/// Platforms without directory handles persist the entry with the file itself.
pub fn sync_parent_dir(path: &std::path::Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Acquires a device slot for each actual file transfer, including BufWriter flushes.
pub struct AdmittedFile {
    file: File,
    device: Device,
}

impl AdmittedFile {
    pub(crate) fn create(path: &std::path::Path) -> io::Result<Self> {
        Self::create_with(path, false)
    }
    pub(crate) fn create_with(path: &std::path::Path, exclusive: bool) -> io::Result<Self> {
        let device = Device::for_parent(path)?;
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        Self::new(if exclusive {
            File::create_new(path)?
        } else {
            File::create(path)?
        })
    }
    pub(crate) fn read_file(path: &std::path::Path) -> io::Result<Vec<u8>> {
        let mut file = Self::open(path)?;
        let mut out = Vec::new();
        file.read_to_end(&mut out)?;
        Ok(out)
    }
    /// Writes `bytes` to `path` and flushes them to stable storage before returning.
    pub fn write_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        let mut file = Self::create(path)?;
        file.write_all(bytes.as_ref())?;
        file.sync_all()
    }
    /// Durably replaces `path` with `bytes`. The data goes to a same-directory temporary
    /// file that is synced and renamed over `path`, so a reader or a crash observes
    /// either the previous file or all of `bytes`, never a truncated mix.
    pub fn replace_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        let temp = sibling_temp_path(path)?;
        let published = Self::create_with(&temp, true).and_then(|mut file| {
            file.write_all(bytes.as_ref())?;
            file.sync_all()?;
            drop(file);
            let device = Device::for_parent(path)?;
            let _permit = device
                .acquire(0)
                .map_err(|e| io::Error::other((*e).clone()))?;
            std::fs::rename(&temp, path)
        });
        if let Err(error) = published {
            let _ = std::fs::remove_file(&temp);
            return Err(error);
        }
        sync_parent_dir(path)
    }
    /// Flushes the file's data and metadata to stable storage.
    pub(crate) fn sync_all(&mut self) -> io::Result<()> {
        let _permit = self
            .device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.sync_all()
    }
    pub fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        Self::new(
            File::open(path)
                .inspect_err(|e| crate::execution_log::resource_error("data_file", "open", e))?,
        )
    }

    pub(crate) fn with_device<T>(
        &mut self,
        bytes: usize,
        operation: impl FnOnce(&mut File) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        let _permit = self.device.acquire(bytes).map_err(|e| (*e).clone())?;
        operation(&mut self.file)
    }

    pub(crate) fn regular_file_version(&self) -> Option<(u64, u64)> {
        crate::caching::regular_file_handle_version(&self.file)
    }

    pub fn metadata(&self) -> io::Result<Metadata> {
        self.file.metadata()
    }

    pub(crate) fn new(file: File) -> io::Result<Self> {
        let device = Device::for_file(&file.metadata()?);
        Ok(Self { file, device })
    }

    /// A spill file, whose I/O may use the device's reserved spill slots.
    pub(crate) fn new_spill(file: File) -> io::Result<Self> {
        let device = Device::for_spill_file(&file.metadata()?);
        Ok(Self { file, device })
    }
}

impl Write for AdmittedFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(bytes.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Read for AdmittedFile {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(dst.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.read(dst)
    }
}

impl Seek for AdmittedFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }
}
