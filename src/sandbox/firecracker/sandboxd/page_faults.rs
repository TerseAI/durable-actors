//! Firecracker can't map a snapshot's file onto 2 MiB guest pages, so it hands over a userfaultfd
//! and the file is copied in.

use std::{fs::File, path::PathBuf, sync::mpsc};

use anyhow::Result;
use tokio::sync::oneshot;

use super::jail::Jail;

pub(super) const SOCKET: &str = "uffd.sock";
/// Every later restore loads the recorded pages before it resumes.
#[cfg(any(target_os = "linux", test))]
const MAX_HOT_BYTES: u64 = 256 << 20;
/// Caps recording when the VM's actor never reports started.
pub(super) const RECORDING: std::time::Duration = std::time::Duration::from_millis(1500);

pub(super) struct Served {
    pub started: oneshot::Receiver<()>,
    /// Fires once this restore has recorded its hot pages.
    pub recorded: oneshot::Receiver<()>,
}

/// Records the pages a restore touches until `started` fires, so later restores load what starting
/// an actor needs and not what its first calls do.
pub(super) fn serve(
    jail: &Jail,
    memory: File,
    hot: Option<PathBuf>,
    started: mpsc::Receiver<()>,
) -> Result<Served> {
    #[cfg(target_os = "linux")]
    return linux::serve(jail, memory, hot, started);
    #[cfg(not(target_os = "linux"))]
    anyhow::bail!(
        "{} needs userfaultfd ({memory:?} {hot:?} {started:?})",
        jail.id
    )
}

#[cfg(any(target_os = "linux", test))]
fn await_started(started: &mpsc::Receiver<()>, limit: std::time::Duration) {
    if let Err(mpsc::RecvTimeoutError::Disconnected) = started.recv_timeout(limit) {
        std::thread::sleep(limit);
    }
}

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
            Arc, Mutex, OnceLock,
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
            signal::{Signal, kill},
            socket::{
                ControlMessageOwned, MsgFlags, getsockopt, recvmsg, sockopt::PeerCredentials,
            },
        },
        unistd::Pid,
    };
    use serde::Deserialize;

    use tokio::sync::oneshot;

    use super::{HotPages, Jail, RECORDING, SOCKET, Served, await_started};

    const CONNECT_TIMEOUT_MS: u16 = 30_000;
    const UFFDIO_COPY: libc::c_ulong = 0xC028_AA03;
    const PAGE_FAULT: u8 = 0x12;
    const MESSAGE_BYTES: usize = 32;
    const FAULT_ADDRESS_AT: usize = 16;
    /// Every loader takes CPU from the node's actors; staging measured 4 faster than 16 in bursts.
    const HOT_LOADERS: usize = 4;

    pub(super) fn serve(
        jail: &Jail,
        memory: File,
        hot: Option<PathBuf>,
        actor_started: mpsc::Receiver<()>,
    ) -> Result<Served> {
        let path = jail.path(SOCKET);
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        jail.give(SOCKET)?;
        let vm = jail.id.clone();
        let (started, starts) = oneshot::channel();
        let (recorded, records) = oneshot::channel();
        let signals = Signals {
            started,
            recorded,
            actor_started,
        };
        std::thread::spawn(move || {
            if let Err(error) = load(&vm, listener, memory, hot, signals) {
                tracing::warn!(vm, error = %format!("{error:#}"), "VM memory not served");
            }
        });
        Ok(Served {
            started: starts,
            recorded: records,
        })
    }

    struct Signals {
        started: oneshot::Sender<()>,
        recorded: oneshot::Sender<()>,
        actor_started: mpsc::Receiver<()>,
    }

    fn load(
        vm: &str,
        listener: UnixListener,
        memory: File,
        hot_file: Option<PathBuf>,
        signals: Signals,
    ) -> Result<()> {
        let stream = accept(&listener)?;
        let served = serve_faults(vm, &stream, memory, hot_file, signals);
        if served.is_err() {
            kill_firecracker(&stream);
        }
        served
    }

    /// Firecracker keeps the userfaultfd, so a guest whose faults go unanswered hangs.
    fn kill_firecracker(firecracker: &UnixStream) {
        if let Ok(peer) = getsockopt(firecracker, PeerCredentials) {
            let _ = kill(Pid::from_raw(peer.pid()), Signal::SIGKILL);
        }
    }

    fn serve_faults(
        vm: &str,
        stream: &UnixStream,
        memory: File,
        hot_file: Option<PathBuf>,
        signals: Signals,
    ) -> Result<()> {
        let Signals {
            started,
            recorded,
            actor_started,
        } = signals;
        let (uffd, regions) = receive(stream)?;
        let hot = hot_file.as_deref().and_then(read_hot);
        let recording = hot_file.is_some() && hot.is_none();
        let guest = Arc::new(Guest::new(uffd, regions, &memory, recording)?);
        let background = guest.clone();
        let loading = vm.to_owned();
        std::thread::spawn(move || {
            if let Some(hot) = hot {
                background.load_hot(&loading, hot);
            }
            let _ = started.send(());
            if let (true, Some(path)) = (recording, hot_file) {
                background.record(&path, &loading, &actor_started, recorded);
            }
        });
        guest.answer_faults(stream)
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
        mapped: Mapping,
        loaded: Vec<AtomicU64>,
        waited_on: Mutex<Option<HotPages>>,
    }

    impl Guest {
        fn new(
            uffd: OwnedFd,
            mut regions: Vec<Region>,
            memory: &File,
            recording: bool,
        ) -> Result<Self> {
            let mut pages = 0;
            for region in &mut regions {
                ensure!(region.page_size > 0, "guest memory has no page size");
                region.first_page = pages;
                pages += region.size.div_ceil(region.page_size) as usize;
            }
            let mapped = Mapping::of(memory)?;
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
                loaded: (0..pages.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
                waited_on: Mutex::new(recording.then(HotPages::default)),
            })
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

        /// First restores of one snapshot can record at once; the last rename wins.
        fn record(
            &self,
            path: &Path,
            vm: &str,
            actor_started: &mpsc::Receiver<()>,
            recorded: oneshot::Sender<()>,
        ) {
            await_started(actor_started, RECORDING);
            let Some(waited_on) = self.waited_on.lock().unwrap().take() else {
                return;
            };
            let pending = PathBuf::from(format!("{}.{vm}.pending", path.display()));
            let written = serde_json::to_vec(&waited_on.offsets)
                .map_err(anyhow::Error::from)
                .and_then(|list| Ok(std::fs::write(&pending, list)?))
                .and_then(|()| Ok(std::fs::rename(&pending, path)?));
            match written {
                Ok(()) => {
                    let _ = recorded.send(());
                }
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "hot pages not recorded")
                }
            }
        }

        fn region_at(&self, offset: u64) -> Option<(usize, &Region)> {
            self.regions
                .iter()
                .enumerate()
                .find(|(_, region)| (region.offset..region.offset + region.size).contains(&offset))
        }

        fn answer_faults(&self, firecracker: &UnixStream) -> Result<()> {
            loop {
                let mut waiting = [
                    PollFd::new(self.uffd.as_fd(), PollFlags::POLLIN),
                    PollFd::new(firecracker.as_fd(), PollFlags::POLLIN),
                ];
                match poll(&mut waiting, PollTimeout::NONE) {
                    Err(Errno::EINTR) => continue,
                    ready => ready?,
                };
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
                Ok(_) | Err(Errno::EAGAIN | Errno::EINTR) => Ok(None),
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
