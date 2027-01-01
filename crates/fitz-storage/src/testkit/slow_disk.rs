//! A simulated disk on which each append can take a set time.

use bytes::Bytes;
use cntryl_midge::__internal::io::{
    open_persistent_handle, DirEntry, Durability, File, Fs, FsPath, FsResult, Metadata,
    OpenOptions, PersistentHandleFs, ReadFile, ReadFs,
};
use cntryl_midge::__internal::simulation::CrashDevice;
use cntryl_midge_core::io::traits::FsLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Default)]
struct Appends {
    time: parking_lot::Mutex<Duration>,
    started: AtomicUsize,
}

impl Appends {
    fn wait(&self) {
        let time = *self.time.lock();
        if !time.is_zero() {
            self.started.fetch_add(1, Ordering::Release);
            std::thread::sleep(time);
        }
    }
}

#[derive(Clone, Default)]
pub struct SlowDisk {
    device: CrashDevice,
    appends: Arc<Appends>,
}

impl SlowDisk {
    /// Make every later append take this long.
    pub fn slow_down(&self, time: Duration) {
        *self.appends.time.lock() = time;
    }

    /// Return once an append has started since [`Self::slow_down`].
    pub fn wait_for_append(&self) {
        while self.appends.started.load(Ordering::Acquire) == 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl ReadFs for SlowDisk {
    fn open_read(&self, path: &FsPath) -> FsResult<Box<dyn ReadFile + '_>> {
        self.device.fs().open_read(path)?;
        let file = self.open_persistent(path, OpenOptions::READ_ONLY)?;
        Ok(file)
    }
    fn exists(&self, path: &FsPath) -> FsResult<bool> {
        self.device.fs().exists(path)
    }
    fn metadata(&self, path: &FsPath) -> FsResult<Metadata> {
        self.device.fs().metadata(path)
    }
    fn list_dir(&self, path: &FsPath) -> FsResult<Vec<DirEntry>> {
        self.device.fs().list_dir(path)
    }
}

impl PersistentHandleFs for SlowDisk {
    fn open_persistent(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File>> {
        let inner = open_persistent_handle(&self.device.fs(), path, options)?;
        Ok(Box::new(SlowFile {
            inner,
            appends: self.appends.clone(),
        }))
    }
}

impl Fs for SlowDisk {
    fn persistent_handle_capability(&self) -> Option<&dyn PersistentHandleFs> {
        Some(self)
    }
    fn coordination_key(&self) -> u64 {
        self.device.fs().coordination_key()
    }
    fn try_lock_exclusive(&self, path: &FsPath) -> FsResult<Box<dyn FsLock>> {
        self.device.fs().try_lock_exclusive(path)
    }
    fn open(&self, path: &FsPath, options: OpenOptions) -> FsResult<Box<dyn File + '_>> {
        self.open_persistent(path, options)
    }
    fn remove_file(&self, path: &FsPath) -> FsResult<()> {
        self.device.fs().remove_file(path)
    }
    fn create_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.device.fs().create_dir_all(path)
    }
    fn remove_dir_all(&self, path: &FsPath) -> FsResult<()> {
        self.device.fs().remove_dir_all(path)
    }
    fn sync_dir(&self, path: &FsPath, durability: Durability) -> FsResult<()> {
        self.device.fs().sync_dir(path, durability)
    }
    fn publish_immutable_if_absent(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.device.fs().publish_immutable_if_absent(from, to)
    }
    fn rename_atomic(&self, from: &FsPath, to: &FsPath) -> FsResult<()> {
        self.device.fs().rename_atomic(from, to)
    }
}

struct SlowFile {
    inner: Box<dyn File>,
    appends: Arc<Appends>,
}

impl ReadFile for SlowFile {
    fn file_identity(&self) -> FsResult<Option<cntryl_midge_core::io::FileIdentity>> {
        self.inner.file_identity()
    }
    fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
        self.inner.read_at(offset, len)
    }
    fn len(&self) -> FsResult<u64> {
        self.inner.len()
    }
}

impl File for SlowFile {
    fn write_at(&mut self, offset: u64, data: Bytes) -> FsResult<()> {
        self.appends.wait();
        self.inner.write_at(offset, data)
    }
    fn truncate(&mut self, len: u64) -> FsResult<()> {
        self.inner.truncate(len)
    }
    fn append(&mut self, data: Bytes) -> FsResult<u64> {
        self.appends.wait();
        self.inner.append(data)
    }
    fn sync(&mut self, durability: Durability) -> FsResult<()> {
        self.inner.sync(durability)
    }
}
