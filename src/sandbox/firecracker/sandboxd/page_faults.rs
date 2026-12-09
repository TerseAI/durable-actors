//! Firecracker can't map a snapshot's file onto 2 MiB guest pages, so it hands over a userfaultfd
//! and the file is copied in.

use std::path::PathBuf;

use anyhow::Result;
use tokio::sync::oneshot;

use super::jail::Jail;

pub(super) const SOCKET: &str = "uffd.sock";

pub(super) struct Loading {
    pub preload: bool,
    pub hot: Option<PathBuf>,
}

pub(super) fn serve(jail: &Jail, loading: Loading) -> Result<oneshot::Receiver<()>> {
    #[cfg(target_os = "linux")]
    return linux::serve(jail, loading);
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!(
        "{} needs userfaultfd (preload {}, hot {:?})",
        jail.id,
        loading.preload,
        loading.hot
    )
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
/// Offsets, relative to a region of `size` bytes, of the `page_size` pages that hold any of the
/// file's `data` ranges (absolute offsets, as SEEK_DATA/SEEK_HOLE report them).
pub(super) fn pages_with_data(
    data: &[(u64, u64)],
    region_offset: u64,
    size: u64,
    page_size: u64,
) -> Vec<u64> {
    let mut pages: Vec<u64> = Vec::new();
    for &(start, end) in data {
        let start = start.max(region_offset);
        let end = end.min(region_offset + size);
        if start >= end {
            continue;
        }
        let first = (start - region_offset) / page_size * page_size;
        for page in (first..end - region_offset).step_by(page_size as usize) {
            if pages.last() != Some(&page) {
                pages.push(page);
            }
        }
    }
    pages
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        fs::File,
        io::IoSliceMut,
        num::NonZeroUsize,
        os::{
            fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd},
            unix::net::{UnixListener, UnixStream},
        },
        path::{Path, PathBuf},
        ptr::NonNull,
        sync::{
            Arc, Condvar, Mutex, OnceLock,
            atomic::{AtomicU64, Ordering},
            mpsc,
        },
        time::{Duration, Instant},
    };

    use anyhow::{Context, Result, bail, ensure};
    use nix::{
        errno::Errno,
        libc,
        poll::{PollFd, PollFlags, PollTimeout, poll},
        sys::{
            mman::{MapFlags, ProtFlags, mmap, munmap},
            socket::{ControlMessageOwned, MsgFlags, recvmsg},
        },
        unistd::{Whence, lseek},
    };
    use serde::Deserialize;

    use tokio::sync::oneshot;

    use super::{Jail, Loading, SOCKET, pages_with_data};

    const CONNECT_TIMEOUT_MS: u16 = 30_000;
    const UFFDIO_COPY: libc::c_ulong = 0xC028_AA03;
    const PAGE_FAULT: u8 = 0x12;
    const MESSAGE_BYTES: usize = 32;
    const FAULT_ADDRESS_AT: usize = 16;
    /// Long enough to cover a VM's restore and its actor's first call.
    const RECORDING: Duration = Duration::from_millis(1500);
    /// Every loader takes CPU from the node's actors; hot pages are the start's critical path, so
    /// they get these threads and full preloads queue behind them.
    const HOT_LOADERS: usize = 4;
    const PRELOADS: usize = 2;

    pub(super) fn serve(jail: &Jail, loading: Loading) -> Result<oneshot::Receiver<()>> {
        let path = jail.path(SOCKET);
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        jail.give(SOCKET)?;
        let memory = File::open(jail.path("memory"))?;
        let vm = jail.id.clone();
        let (started, starts) = oneshot::channel();
        std::thread::spawn(move || {
            if let Err(error) = load(&vm, listener, memory, loading, started) {
                tracing::warn!(vm, error = %format!("{error:#}"), "VM memory not loaded");
            }
        });
        Ok(starts)
    }

    fn load(
        vm: &str,
        listener: UnixListener,
        memory: File,
        loading: Loading,
        started: oneshot::Sender<()>,
    ) -> Result<()> {
        let stream = accept(&listener)?;
        let (uffd, regions) = receive(&stream)?;
        let hot = loading.hot.as_deref().and_then(read_hot);
        let recording = loading.hot.is_some() && hot.is_none();
        let guest = Arc::new(Guest::new(uffd, regions, memory, recording)?);
        let background = guest.clone();
        let vm = vm.to_owned();
        std::thread::spawn(move || {
            match (hot, loading.hot) {
                (Some(hot), _) => background.load_hot(&vm, hot),
                (None, Some(path)) => {
                    let _ = started.send(());
                    background.record(&path);
                    return background.finish(vm, loading.preload);
                }
                (None, None) => {}
            }
            let _ = started.send(());
            background.finish(vm, loading.preload);
        });
        guest.answer_faults(&stream)
    }

    fn read_hot(path: &Path) -> Option<Vec<u64>> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn accept(listener: &UnixListener) -> Result<UnixStream> {
        let mut waiting = [PollFd::new(listener.as_fd(), PollFlags::POLLIN)];
        ensure!(
            poll(&mut waiting, PollTimeout::from(CONNECT_TIMEOUT_MS))? > 0,
            "Firecracker did not connect"
        );
        Ok(listener.accept()?.0)
    }

    #[derive(Deserialize)]
    struct Region {
        base_host_virt_addr: u64,
        size: u64,
        offset: u64,
        page_size: u64,
        #[serde(skip)]
        first_page: usize,
    }

    fn receive(stream: &UnixStream) -> Result<(OwnedFd, Vec<Region>)> {
        let mut body = vec![0; 4096];
        let mut descriptors = nix::cmsg_space!([RawFd; 1]);
        let (length, descriptor) = {
            let mut slices = [IoSliceMut::new(&mut body)];
            let message = recvmsg::<()>(
                stream.as_raw_fd(),
                &mut slices,
                Some(&mut descriptors),
                MsgFlags::empty(),
            )?;
            let descriptor = message.cmsgs()?.find_map(|control| match control {
                ControlMessageOwned::ScmRights(received) => received.first().copied(),
                _ => None,
            });
            (message.bytes, descriptor)
        };
        let uffd = unsafe { OwnedFd::from_raw_fd(descriptor.context("no userfaultfd sent")?) };
        Ok((uffd, serde_json::from_slice(&body[..length])?))
    }

    struct Guest {
        uffd: OwnedFd,
        regions: Vec<Region>,
        memory: File,
        mapped: Mapping,
        loaded: Vec<AtomicU64>,
        waited_on: Mutex<Option<Vec<u64>>>,
    }

    impl Guest {
        fn new(
            uffd: OwnedFd,
            mut regions: Vec<Region>,
            memory: File,
            recording: bool,
        ) -> Result<Self> {
            let mut pages = 0;
            for region in &mut regions {
                ensure!(region.page_size > 0, "guest memory has no page size");
                region.first_page = pages;
                pages += region.size.div_ceil(region.page_size) as usize;
            }
            let mapped = Mapping::of(&memory)?;
            let end = regions
                .iter()
                .map(|region| region.offset + region.size)
                .max();
            ensure!(
                end.unwrap_or(0) <= mapped.length as u64,
                "guest memory is larger than its snapshot file"
            );
            Ok(Self {
                uffd,
                mapped,
                regions,
                memory,
                loaded: (0..pages.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
                waited_on: Mutex::new(recording.then(Vec::new)),
            })
        }

        fn finish(&self, vm: String, preload: bool) {
            if !preload {
                return;
            }
            let _slot = preloads().enter();
            let started = Instant::now();
            let loaded_bytes = self.load_all();
            tracing::info!(
                event = "firecracker_vm_memory_loaded",
                vm,
                loaded_bytes,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        fn load_hot(self: &Arc<Self>, vm: &str, hot: Vec<u64>) {
            let started = Instant::now();
            let pages = hot.len();
            let chunk = pages.div_ceil(HOT_LOADERS).max(1);
            let (done, finished) = mpsc::channel();
            let mut jobs = 0;
            for offsets in hot.chunks(chunk) {
                let (guest, offsets, done) = (self.clone(), offsets.to_vec(), done.clone());
                hot_loaders().run(Box::new(move || {
                    for offset in offsets {
                        if let Some((index, region)) = guest.region_at(offset) {
                            let _ = guest.copy(index, region, offset - region.offset);
                        }
                    }
                    let _ = done.send(());
                }));
                jobs += 1;
            }
            drop(done);
            for _ in 0..jobs {
                let _ = finished.recv();
            }
            tracing::info!(
                event = "firecracker_vm_hot_memory_loaded",
                vm,
                pages,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        fn record(&self, path: &Path) {
            std::thread::sleep(RECORDING);
            let Some(waited_on) = self.waited_on.lock().unwrap().take() else {
                return;
            };
            let pending = PathBuf::from(format!("{}.pending", path.display()));
            let written = serde_json::to_vec(&waited_on)
                .map_err(anyhow::Error::from)
                .and_then(|list| Ok(std::fs::write(&pending, list)?))
                .and_then(|()| Ok(std::fs::rename(&pending, path)?));
            if let Err(error) = written {
                tracing::warn!(error = %format!("{error:#}"), "hot pages not recorded");
            }
        }

        fn region_at(&self, offset: u64) -> Option<(usize, &Region)> {
            self.regions
                .iter()
                .enumerate()
                .find(|(_, region)| (region.offset..region.offset + region.size).contains(&offset))
        }

        /// Holes are left for the guest to ask for, so pages of zeros take no memory until then.
        fn load_all(&self) -> u64 {
            let mut loaded = 0;
            for (index, region) in self.regions.iter().enumerate() {
                let data =
                    match data_ranges(&self.memory, region.offset, region.offset + region.size) {
                        Ok(data) => data,
                        Err(_) => return loaded,
                    };
                for at in pages_with_data(&data, region.offset, region.size, region.page_size) {
                    match self.copy(index, region, at) {
                        Ok(()) => loaded += region.page_size,
                        Err(_) => return loaded,
                    }
                }
            }
            loaded
        }

        fn answer_faults(&self, firecracker: &UnixStream) -> Result<()> {
            loop {
                let mut waiting = [
                    PollFd::new(self.uffd.as_fd(), PollFlags::POLLIN),
                    PollFd::new(firecracker.as_fd(), PollFlags::POLLIN),
                ];
                poll(&mut waiting, PollTimeout::NONE)?;
                if waiting[1]
                    .revents()
                    .is_some_and(|events| !events.is_empty())
                {
                    return Ok(());
                }
                let Some(address) = self.next_fault()? else {
                    continue;
                };
                let (index, region) = self.region_of(address)?;
                let at =
                    (address - region.base_host_virt_addr) / region.page_size * region.page_size;
                self.copy(index, region, at)?;
                if let Some(waited_on) = self.waited_on.lock().unwrap().as_mut() {
                    waited_on.push(region.offset + at);
                }
            }
        }

        fn next_fault(&self) -> Result<Option<u64>> {
            let mut message = [0u8; MESSAGE_BYTES];
            match nix::unistd::read(&self.uffd, &mut message) {
                Ok(MESSAGE_BYTES) if message[0] == PAGE_FAULT => {
                    let address = &message[FAULT_ADDRESS_AT..FAULT_ADDRESS_AT + 8];
                    Ok(Some(u64::from_ne_bytes(address.try_into()?)))
                }
                Ok(_) | Err(Errno::EAGAIN) => Ok(None),
                Err(error) => Err(error.into()),
            }
        }

        fn region_of(&self, address: u64) -> Result<(usize, &Region)> {
            self.regions
                .iter()
                .enumerate()
                .find(|(_, region)| {
                    (region.base_host_virt_addr..region.base_host_virt_addr + region.size)
                        .contains(&address)
                })
                .context("fault outside the guest's memory")
        }

        fn copy(&self, index: usize, region: &Region, at: u64) -> Result<()> {
            let page = region.first_page + (at / region.page_size) as usize;
            let (word, bit) = (page / 64, 1u64 << (page % 64));
            if self.loaded[word].load(Ordering::Relaxed) & bit != 0 {
                return Ok(());
            }
            let mut request = CopyRequest {
                to: region.base_host_virt_addr + at,
                from: self.mapped.address(region.offset + at),
                length: region.page_size,
                mode: 0,
                copied: 0,
            };
            loop {
                match Errno::result(unsafe {
                    libc::ioctl(self.uffd.as_raw_fd(), UFFDIO_COPY, &mut request)
                }) {
                    // Another thread gave the guest this page first.
                    Ok(_) | Err(Errno::EEXIST) => break,
                    Err(Errno::EAGAIN) => std::thread::sleep(Duration::from_micros(100)),
                    Err(error) => bail!("copy page {index}/{at} into the guest: {error}"),
                }
            }
            self.loaded[word].fetch_or(bit, Ordering::Relaxed);
            Ok(())
        }
    }

    /// The snapshot's memory file, mapped read-only so pages are copied from the page cache that
    /// every VM restored from it shares.
    struct Mapping {
        base: NonNull<libc::c_void>,
        length: usize,
    }

    // The mapping is read-only and only ever read through the kernel.
    unsafe impl Send for Mapping {}
    unsafe impl Sync for Mapping {}

    impl Mapping {
        fn of(file: &File) -> Result<Self> {
            let length = NonZeroUsize::new(file.metadata()?.len() as usize)
                .context("empty memory snapshot")?;
            let base = unsafe {
                mmap(
                    None,
                    length,
                    ProtFlags::PROT_READ,
                    MapFlags::MAP_PRIVATE,
                    file,
                    0,
                )?
            };
            Ok(Self {
                base,
                length: length.get(),
            })
        }

        fn address(&self, offset: u64) -> u64 {
            self.base.as_ptr() as u64 + offset
        }
    }

    impl Drop for Mapping {
        fn drop(&mut self) {
            let _ = unsafe { munmap(self.base, self.length) };
        }
    }

    fn data_ranges(file: &File, start: u64, end: u64) -> Result<Vec<(u64, u64)>> {
        let mut ranges = Vec::new();
        let mut at = start as i64;
        while (at as u64) < end {
            let data = match lseek(file, at, Whence::SeekData) {
                Ok(data) => data,
                Err(Errno::ENXIO) => break,
                Err(error) => return Err(error.into()),
            };
            let hole = lseek(file, data, Whence::SeekHole)?;
            ranges.push((data as u64, hole as u64));
            at = hole;
        }
        Ok(ranges)
    }

    type Job = Box<dyn FnOnce() + Send>;

    struct Loaders(Mutex<mpsc::Sender<Job>>);

    impl Loaders {
        fn run(&self, job: Job) {
            let _ = self.0.lock().unwrap().send(job);
        }
    }

    fn hot_loaders() -> &'static Loaders {
        static LOADERS: OnceLock<Loaders> = OnceLock::new();
        LOADERS.get_or_init(|| {
            let (jobs, queue) = mpsc::channel::<Job>();
            let queue = Arc::new(Mutex::new(queue));
            for _ in 0..HOT_LOADERS {
                let queue = queue.clone();
                std::thread::spawn(move || {
                    loop {
                        let job = queue.lock().unwrap().recv();
                        match job {
                            Ok(job) => job(),
                            Err(_) => return,
                        }
                    }
                });
            }
            Loaders(Mutex::new(jobs))
        })
    }

    struct Gate {
        free: Mutex<usize>,
        freed: Condvar,
    }

    struct Entered(&'static Gate);

    impl Gate {
        fn enter(&'static self) -> Entered {
            let mut free = self
                .freed
                .wait_while(self.free.lock().unwrap(), |free| *free == 0)
                .unwrap();
            *free -= 1;
            Entered(self)
        }
    }

    impl Drop for Entered {
        fn drop(&mut self) {
            *self.0.free.lock().unwrap() += 1;
            self.0.freed.notify_one();
        }
    }

    fn preloads() -> &'static Gate {
        static GATE: Gate = Gate {
            free: Mutex::new(PRELOADS),
            freed: Condvar::new(),
        };
        &GATE
    }

    #[repr(C)]
    struct CopyRequest {
        to: u64,
        from: u64,
        length: u64,
        mode: u64,
        copied: i64,
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/page_faults.rs"]
mod tests;
