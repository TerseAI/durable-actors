//! Loads the memory of a VM whose guest memory is 2 MiB pages. Firecracker can't map a snapshot's
//! file onto those, so it hands over a userfaultfd and this copies the file in: first the pages a
//! VM restored from the snapshot waited on before, then the rest in the background, one VM of the
//! node at a time, and whichever page the guest waits on first.

use std::path::PathBuf;

use anyhow::Result;
use tokio::sync::oneshot;

use super::jail::Jail;

pub(super) const SOCKET: &str = "uffd.sock";
/// Every VM of a snapshot is given the recorded pages before it runs, so the one that records
/// them cannot make that all of its memory.
#[cfg(any(target_os = "linux", test))]
const MAX_HOT_BYTES: u64 = 256 << 20;

pub(super) struct Loading {
    /// The snapshot's memory file, which the agent reads where the snapshot is kept: the VM's
    /// jail holds no copy.
    pub memory: PathBuf,
    /// Copy the whole file in the background.
    pub preload: bool,
    /// Where the snapshot keeps the pages its VMs wait on while starting. The first VM restored
    /// writes it; later ones are given those pages before they run.
    pub hot: Option<PathBuf>,
}

/// Starts answering for the snapshot the jail's Firecracker is about to load, from the snapshot's
/// memory file. The receiver resolves once the pages the VM starts with are in.
pub(super) fn serve(jail: &Jail, loading: Loading) -> Result<oneshot::Receiver<()>> {
    #[cfg(target_os = "linux")]
    return linux::serve(jail, loading);
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!(
        "{} needs userfaultfd (preload {})",
        jail.id,
        loading.preload
    )
}

/// File offsets of the pages a guest waited on first, up to [`MAX_HOT_BYTES`] of them.
#[cfg(any(target_os = "linux", test))]
#[derive(Default)]
struct HotPages {
    offsets: Vec<u64>,
    bytes: u64,
}

#[cfg(any(target_os = "linux", test))]
impl HotPages {
    fn add(&mut self, offset: u64, page_bytes: u64) {
        if self.bytes + page_bytes <= MAX_HOT_BYTES {
            self.offsets.push(offset);
            self.bytes += page_bytes;
        }
    }
}

/// Whether `file` holds anything but a hole in the `length` bytes at `offset`. A filesystem that
/// keeps no holes says it does.
#[cfg(any(target_os = "linux", test))]
fn has_data(file: &std::fs::File, offset: u64, length: u64) -> bool {
    use nix::{
        errno::Errno,
        unistd::{Whence, lseek},
    };
    match lseek(file, offset as nix::libc::off_t, Whence::SeekData) {
        Ok(data) => (data as u64) < offset + length,
        Err(Errno::ENXIO) => false,
        Err(_) => true,
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        fs::File,
        io::IoSliceMut,
        os::{
            fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd},
            unix::{
                fs::FileExt,
                net::{UnixListener, UnixStream},
            },
        },
        path::{Path, PathBuf},
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    use anyhow::{Context, Result, bail, ensure};
    use nix::{
        errno::Errno,
        libc,
        poll::{PollFd, PollFlags, PollTimeout, poll},
        sys::socket::{ControlMessageOwned, MsgFlags, recvmsg},
    };
    use serde::Deserialize;

    use tokio::sync::oneshot;

    use super::{HotPages, Jail, Loading, SOCKET, has_data};

    const CONNECT_TIMEOUT_MS: u16 = 30_000;
    const UFFDIO_COPY: libc::c_ulong = 0xC028_AA03;
    const PAGE_FAULT: u8 = 0x12;
    const MESSAGE_BYTES: usize = 32;
    const FAULT_ADDRESS_AT: usize = 16;
    /// Long enough to cover a VM's restore and its actor's first call.
    const RECORDING: Duration = Duration::from_millis(1500);
    /// Held while a VM is given the rest of its memory, so a burst of starts loads one VM at a
    /// time and leaves the node's other cores to the VMs' own threads. The loading thread keeps
    /// its priority: descheduled mid-copy, it would hold a kernel lock that the copies and
    /// faults of any VM on the node can wait on.
    static BACKGROUND: Mutex<()> = Mutex::new(());

    pub(super) fn serve(jail: &Jail, loading: Loading) -> Result<oneshot::Receiver<()>> {
        let path = jail.path(SOCKET);
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        jail.give(SOCKET)?;
        let memory = File::open(&loading.memory)?;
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
        let guest = Arc::new(Guest {
            uffd,
            regions,
            memory,
            waited_on: Mutex::new(recording.then(HotPages::default)),
        });
        let background = guest.clone();
        let vm = vm.to_owned();
        std::thread::spawn(move || {
            match (&hot, &loading.hot) {
                (Some(hot), _) => background.load_hot(&vm, hot),
                (None, Some(path)) => {
                    let _ = started.send(());
                    background.record(path);
                    return background.finish(vm, loading.preload, &[]);
                }
                (None, None) => {}
            }
            let _ = started.send(());
            background.finish(vm, loading.preload, hot.as_deref().unwrap_or_default());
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
    }

    /// Firecracker sends the regions it registered as JSON, with the userfaultfd beside them.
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
        /// The pages the guest waited on, while those are being recorded.
        waited_on: Mutex<Option<HotPages>>,
    }

    impl Guest {
        /// Loads what the guest has yet to get, `given` being the pages it has, once no other
        /// VM on the node is being loaded.
        fn finish(&self, vm: String, preload: bool, given: &[u64]) {
            if !preload {
                return;
            }
            let queued = Instant::now();
            let _turn = BACKGROUND.lock().unwrap();
            let started = Instant::now();
            let loaded_bytes = self.load_all(given);
            tracing::info!(
                event = "firecracker_vm_memory_loaded",
                vm,
                loaded_bytes,
                queued_ms = (started - queued).as_secs_f64() * 1000.0,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        fn load_hot(&self, vm: &str, hot: &[u64]) {
            let started = Instant::now();
            std::thread::scope(|scope| {
                let loaders = std::thread::available_parallelism().map_or(1, usize::from);
                for pages in hot.chunks(hot.len().div_ceil(loaders).max(1)) {
                    scope.spawn(move || {
                        let mut page = Vec::new();
                        for offset in pages {
                            let Some(region) = self.region_at(*offset) else {
                                continue;
                            };
                            page.resize(region.page_size as usize, 0);
                            let _ = self.copy(region, offset - region.offset, &mut page, false);
                        }
                    });
                }
            });
            tracing::info!(
                event = "firecracker_vm_hot_memory_loaded",
                vm,
                pages = hot.len(),
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        /// Keeps what the guest waits on for [`RECORDING`], with nothing loaded ahead of it.
        fn record(&self, path: &Path) {
            std::thread::sleep(RECORDING);
            let Some(waited_on) = self.waited_on.lock().unwrap().take() else {
                return;
            };
            let pending = PathBuf::from(format!("{}.pending", path.display()));
            let written = serde_json::to_vec(&waited_on.offsets)
                .map_err(anyhow::Error::from)
                .and_then(|list| Ok(std::fs::write(&pending, list)?))
                .and_then(|()| Ok(std::fs::rename(&pending, path)?));
            if let Err(error) = written {
                tracing::warn!(error = %format!("{error:#}"), "hot pages not recorded");
            }
        }

        fn region_at(&self, offset: u64) -> Option<&Region> {
            self.regions
                .iter()
                .find(|region| (region.offset..region.offset + region.size).contains(&offset))
        }

        /// Pages of zeros are left for the guest to ask for, so they take no memory until then.
        /// Neither those the file keeps as holes nor the `given` ones are read.
        fn load_all(&self, given: &[u64]) -> u64 {
            let mut loaded = 0;
            for region in &self.regions {
                let mut page = vec![0; region.page_size as usize];
                for at in (0..region.size).step_by(region.page_size as usize) {
                    let offset = region.offset + at;
                    if given.contains(&offset) || !has_data(&self.memory, offset, region.page_size)
                    {
                        continue;
                    }
                    match self.copy(region, at, &mut page, true) {
                        Ok(true) => loaded += region.page_size,
                        Ok(false) => {}
                        Err(_) => return loaded,
                    }
                }
            }
            loaded
        }

        fn answer_faults(&self, firecracker: &UnixStream) -> Result<()> {
            let mut page = Vec::new();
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
                let region = self.region_of(address)?;
                page.resize(region.page_size as usize, 0);
                let at =
                    (address - region.base_host_virt_addr) / region.page_size * region.page_size;
                self.copy(region, at, &mut page, false)?;
                if let Some(waited_on) = self.waited_on.lock().unwrap().as_mut() {
                    waited_on.add(region.offset + at, region.page_size);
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

        fn region_of(&self, address: u64) -> Result<&Region> {
            self.regions
                .iter()
                .find(|region| {
                    (region.base_host_virt_addr..region.base_host_virt_addr + region.size)
                        .contains(&address)
                })
                .context("fault outside the guest's memory")
        }

        /// Whether the page at `at` in `region` was given to the guest; with `skip_zeros`, a page
        /// of zeros is not.
        fn copy(
            &self,
            region: &Region,
            at: u64,
            page: &mut [u8],
            skip_zeros: bool,
        ) -> Result<bool> {
            self.memory.read_exact_at(page, region.offset + at)?;
            if skip_zeros && page.iter().all(|byte| *byte == 0) {
                return Ok(false);
            }
            let mut request = CopyRequest {
                to: region.base_host_virt_addr + at,
                from: page.as_ptr() as u64,
                length: page.len() as u64,
                mode: 0,
                copied: 0,
            };
            loop {
                match Errno::result(unsafe {
                    libc::ioctl(self.uffd.as_raw_fd(), UFFDIO_COPY, &mut request)
                }) {
                    // The other thread gave the guest this page first.
                    Ok(_) | Err(Errno::EEXIST) => return Ok(true),
                    Err(Errno::EAGAIN) => continue,
                    Err(error) => bail!("copy page into the guest: {error}"),
                }
            }
        }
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
