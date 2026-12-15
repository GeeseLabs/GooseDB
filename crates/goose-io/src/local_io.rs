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
pub(crate) struct Device {
    shared: Arc<WeightedIoLimiter>,
    spill: Option<Arc<WeightedIoLimiter>>,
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

    pub(crate) fn for_file(metadata: &Metadata) -> Self {
        Self {
            shared: IoGlobalContext::current().devices.disk(Self::id(metadata)),
            spill: None,
        }
    }

    /// A spill file's device. Its I/O takes a shared slot when one is free and otherwise
    /// waits for a slot reserved for spill, so other traffic cannot stall it.
    pub(crate) fn for_spill_file(metadata: &Metadata) -> Self {
        let devices = &IoGlobalContext::current().devices;
        let id = Self::id(metadata);
        Self {
            shared: devices.disk(id),
            spill: Some(devices.spill_reserve(id)),
        }
    }

    pub(crate) fn for_parent(path: &std::path::Path) -> io::Result<Self> {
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
    pub(crate) fn acquire(&self, bytes: usize) -> exn::Result<WeightedIoPermit<'_>, IoError> {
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
pub(crate) fn read_dir(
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
pub(crate) fn sibling_temp_path(path: &std::path::Path) -> io::Result<std::path::PathBuf> {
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
pub(crate) fn sync_file(path: &std::path::Path) -> io::Result<()> {
    // Flushing a handle on Windows needs write access; opening for write keeps the contents.
    let mut file = AdmittedFile::new(std::fs::OpenOptions::new().write(true).open(path)?)?;
    file.sync_all()
}

/// Makes a create, rename or hard link of `path` durable by syncing its directory.
/// Platforms without directory handles persist the entry with the file itself.
pub(crate) fn sync_parent_dir(path: &std::path::Path) -> io::Result<()> {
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
pub(crate) struct AdmittedFile {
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
    pub(crate) fn write_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        let mut file = Self::create(path)?;
        file.write_all(bytes.as_ref())?;
        file.sync_all()
    }
    /// Durably replaces `path` with `bytes`. The data goes to a same-directory temporary
    /// file that is synced and renamed over `path`, so a reader or a crash observes
    /// either the previous file or all of `bytes`, never a truncated mix.
    pub(crate) fn replace_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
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
    pub(crate) fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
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

    pub(crate) fn metadata(&self) -> io::Result<Metadata> {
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

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;
    use goose_vector::QueryDeadline;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;

    use super::*;

    #[test]
    fn scheduled_file_creation_and_commit_wait_before_mutating_the_destination() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
        host.set_extension(scheduler);
        let _host = host.enter();
        let dir = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let target = dir.join("current");
        let staged = dir.join("staged");
        std::fs::write(&target, b"previous").unwrap();
        std::fs::write(&staged, b"replacement").unwrap();
        let device = Device::for_parent(&target).unwrap();
        {
            let _slot = device.acquire(1).unwrap();
            let _deadline = QueryDeadline::after_ms(Some(50)).enter();
            let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
                "n",
                goose_ir::DataType::Int64,
                false,
            )]);
            let writer =
                crate::AdaptiveParquetWriter::new(&target, &schema, Default::default()).unwrap();
            assert_eq!(writer.finish().err().unwrap().code, ErrorCode::Cancelled);
            let err = AdmittedFile::write_file(&target, b"partial").unwrap_err();
            assert_eq!(
                crate::local_access_error(&target, err).code,
                ErrorCode::Cancelled
            );
            assert_eq!(
                crate::iceberg::writer::move_file(&staged, &target)
                    .unwrap_err()
                    .code,
                ErrorCode::Cancelled
            );
            assert_eq!(std::fs::read(&target).unwrap(), b"previous");
            assert!(staged.exists());
        }
        crate::iceberg::writer::move_file(&staged, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"replacement");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn replace_file_is_durable_and_never_exposes_a_partial_file() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let target = dir.join("version-hint.text");
        AdmittedFile::replace_file(&target, b"1").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"1");
        AdmittedFile::replace_file(&target, b"22").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"22");
        // A replacement that cannot start leaves no temporary file behind.
        assert!(AdmittedFile::replace_file(&dir.join("missing").join("file"), b"x").is_err());
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [std::ffi::OsString::from("version-hint.text")]);
        AdmittedFile::write_file(&dir.join("manifest.avro"), b"avro").unwrap();
        sync_file(&dir.join("manifest.avro")).unwrap();
        sync_parent_dir(&dir.join("manifest.avro")).unwrap();
        assert!(sibling_temp_path(std::path::Path::new("/")).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn independent_spill_and_pread_handles_compete_on_the_same_device() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(IoGlobalContext::default().with_local_io_concurrency(1));
        host.set_extension(io);
        let _host = host.enter();
        let path = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&path).unwrap();
        let source = path.join("input");
        std::fs::write(&source, b"input").unwrap();
        let device = Device::for_file(&std::fs::metadata(&source).unwrap());
        let reader = crate::PreadFile::open(&source).unwrap();
        let runtime = crate::DiskSpillRuntime::new(&path);
        let mut writer = runtime.create_disk_spill_file("quota").unwrap();
        let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            false,
        )]));
        let batch = goose_vector::RowVector::new(
            schema,
            vec![Arc::new(goose_vector::Vector::new_constant(
                goose_ir::ScalarValue::Int64(7),
                3,
            ))],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        let run = writer.finish_disk().unwrap();
        let mut another = runtime.create_disk_spill_file("fails").unwrap();
        another.write_batch(&batch).unwrap();
        let failed_path = another.file_path().to_owned();
        let tag = TenantTag::new("disk", 100).unwrap();
        let _tenant = tag.enter();
        let spill_device = Device::for_spill_file(&std::fs::metadata(&source).unwrap());
        let reserve = spill_device.spill.clone().unwrap();
        {
            let _occupied = device.acquire(1).unwrap();
            {
                let _deadline = QueryDeadline::after_ms(Some(25)).enter();
                assert_eq!(
                    reader.read_exact_at(0, &mut [0; 1]).unwrap_err().code,
                    ErrorCode::Cancelled
                );
            }
            // Spill I/O keeps going on the reserved spill slots while other traffic holds
            // every shared slot of the device.
            assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
            // With the reserve full too, spill I/O waits like any other.
            let _reserved: Vec<_> = std::iter::from_fn(|| reserve.try_acquire(&tag, 1)).collect();
            let _deadline = QueryDeadline::after_ms(Some(25)).enter();
            assert_eq!(run.read_batch(0).unwrap_err().code, ErrorCode::Cancelled);
            assert_eq!(
                another.finish_disk().err().unwrap().code,
                ErrorCode::Cancelled
            );
        }
        assert!(!failed_path.exists());
        assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
        let mut buf = [0; 5];
        reader.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"input");
        assert!(device.shared.snapshot().iter().all(|s| s.active_refs == 0));
        assert!(reserve.snapshot().iter().all(|s| s.active_refs == 0));
        drop(run);
        drop(runtime);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_queued_spill_read_stops_when_its_scope_is_interrupted() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(IoGlobalContext::default().with_local_io_concurrency(1));
        host.set_extension(io);
        let _host = host.enter();
        let path = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&path).unwrap();
        let runtime = crate::DiskSpillRuntime::new(&path);
        let mut writer = runtime.create_disk_spill_file("interrupt").unwrap();
        let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            false,
        )]));
        let batch = goose_vector::RowVector::new(
            schema,
            vec![Arc::new(goose_vector::Vector::new_constant(
                goose_ir::ScalarValue::Int64(7),
                3,
            ))],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        let run = writer.finish_disk().unwrap();
        let device = Device::for_spill_file(&std::fs::metadata(&path).unwrap());
        let reserve = device.spill.clone().unwrap();
        let tenant = TenantTag::default();
        // Every shared and reserved slot is held, and nothing bounds the wait but the scope.
        let shared: Vec<_> = std::iter::from_fn(|| device.shared.try_acquire(&tenant, 1)).collect();
        let reserved: Vec<_> = std::iter::from_fn(|| reserve.try_acquire(&tenant, 1)).collect();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        /// Interrupts the reader and frees the slots when the test ends or fails, so the
        /// scope can always join the reader.
        struct Release<T>(Arc<std::sync::atomic::AtomicBool>, Option<T>);
        impl<T> Drop for Release<T> {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::Release);
                self.1.take();
            }
        }
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let release = Release(Arc::clone(&stop), Some((shared, reserved)));
            let host = host.clone();
            let (run, flag) = (&run, Arc::clone(&stop));
            scope.spawn(move || {
                let _host = host.enter();
                let _scope = goose_vector::io_scheduler::InterruptScope::enter(&[&flag]);
                let _ = tx.send(run.read_batch(0).map(|batch| batch.num_rows));
            });
            let until = fastant::Instant::now() + std::time::Duration::from_secs(30);
            while reserve.statistics().queued == 0 {
                assert!(fastant::Instant::now() < until, "the read never queued");
                std::thread::yield_now();
            }
            stop.store(true, std::sync::atomic::Ordering::Release);
            let read = rx.recv_timeout(std::time::Duration::from_secs(30));
            drop(release);
            let error = read
                .expect("an interrupted spill read must stop waiting")
                .expect_err("the read was interrupted");
            assert_eq!(error.code, ErrorCode::Cancelled);
        });
        assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
        drop(run);
        drop(runtime);
        std::fs::remove_dir_all(path).unwrap();
    }
}
