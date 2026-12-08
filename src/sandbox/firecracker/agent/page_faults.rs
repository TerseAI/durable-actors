//! Loads the memory of a VM the agent fills itself. Firecracker hands over a userfaultfd and this
//! copies the snapshot's file in: first the pages a VM restored from the snapshot waited on
//! before, then, where asked, the rest in the background, one VM of the node at a time, and
//! whichever page the guest waits on first. Guest memory of 2 MiB pages is given page by page.
//! Guest memory of 4 KiB pages is given in runs of pages, with the pages around the one a guest
//! waits on, and its pages of zeros are mapped without memory until the guest writes them. A guest
//! that waits on a page the node cannot give keeps waiting, and its VM is stopped if the wait
//! lasts.

#[cfg(any(target_os = "linux", test))]
use std::ops::Range;
use std::{
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::Result;
use tokio::sync::oneshot;

use super::jail::Jail;

pub(super) const SOCKET: &str = "uffd.sock";
/// Every VM of a snapshot is given the recorded pages before it runs, so the one that records
/// them cannot make that all of its memory.
#[cfg(any(target_os = "linux", test))]
const MAX_HOT_BYTES: u64 = 256 << 20;
/// How long a guest waits on a page the node's pool cannot give before its VM is stopped. The
/// control plane drops a host silent for about as long, so a guest stalled past it serves no call.
#[cfg(any(target_os = "linux", test))]
const STARVED_AFTER: std::time::Duration = std::time::Duration::from_secs(5);
/// What a guest of 4 KiB pages is given around a snapshot page it waits on. Code and data a guest
/// reads sit together, and every page given is memory the VM holds: the kernel reads as much
/// ahead of a file it maps.
#[cfg(any(target_os = "linux", test))]
const READ_AROUND_BYTES: u64 = 64 << 10;
/// Zeros mapped around a page of zeros a guest waits on. They take no memory until written, so
/// a guest that allocates waits on the agent once for this much.
#[cfg(any(target_os = "linux", test))]
const ZERO_AROUND_BYTES: u64 = 1 << 20;
/// The most read from a snapshot and copied into a guest at once.
#[cfg(any(target_os = "linux", test))]
const BATCH_BYTES: u64 = 2 << 20;

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) struct Loading {
    /// The snapshot's memory file, which the agent reads where the snapshot is kept: the VM's
    /// jail holds no copy.
    pub memory: PathBuf,
    /// Copy the whole file in the background.
    pub preload: bool,
    /// Where the snapshot keeps the pages its VMs wait on while starting. The first VM restored
    /// writes it; later ones are given those pages before they run.
    pub hot: Option<PathBuf>,
    /// Where the pages the VM is given are counted.
    pub held: Arc<GuestMemory>,
}

/// The pages the agent copied into one VM, which it keeps until it stops, and why the agent gave
/// up on it, if it did. Whoever runs the VM stops it then. Zeros a guest of 4 KiB pages wrote
/// over are the kernel's to count, in the VM's cgroup.
#[derive(Default)]
pub(super) struct GuestMemory {
    given_bytes: AtomicU64,
    stop: OnceLock<Stop>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) enum Stop {
    /// The guest waited [`STARVED_AFTER`] on a page the node's pool could not give.
    Starved,
    /// The guest's memory can no longer be served, so the pages it waits on never come.
    Unserved,
}

impl GuestMemory {
    pub fn held_mib(&self) -> u64 {
        self.given_bytes.load(Ordering::Relaxed) >> 20
    }

    pub fn stop(&self) -> Option<Stop> {
        self.stop.get().copied()
    }

    #[cfg(any(target_os = "linux", test))]
    pub fn give(&self, bytes: u64) {
        self.given_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The first reason stands.
    #[cfg(any(target_os = "linux", test))]
    pub fn give_up(&self, stop: Stop) {
        let _ = self.stop.set(stop);
    }
}

/// Whether a guest that has `waited` on the node's pool has waited too long.
#[cfg(any(target_os = "linux", test))]
fn starved(waited: std::time::Duration) -> bool {
    waited >= STARVED_AFTER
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

/// The block of `window` bytes that holds `at`, in memory of `size` bytes.
#[cfg(any(target_os = "linux", test))]
fn around(at: u64, window: u64, size: u64) -> Range<u64> {
    let start = at / window * window;
    start..(start + window).min(size)
}

/// `offsets` of pages as sorted runs of adjoining pages, none longer than `most` bytes.
#[cfg(any(target_os = "linux", test))]
fn runs(offsets: &[u64], page: u64, most: u64) -> Vec<Range<u64>> {
    let mut sorted = offsets.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut runs: Vec<Range<u64>> = Vec::new();
    for offset in sorted {
        match runs.last_mut() {
            Some(run) if run.end == offset && offset + page - run.start <= most => {
                run.end = offset + page;
            }
            _ => runs.push(offset..offset + page),
        }
    }
    runs
}

/// A run of pages in a buffer that are all zeros, or none of them.
#[cfg(any(target_os = "linux", test))]
#[derive(Debug, PartialEq, Eq)]
struct Span {
    bytes: Range<usize>,
    zeros: bool,
}

#[cfg(any(target_os = "linux", test))]
fn spans(buffer: &[u8], page: usize) -> Vec<Span> {
    let mut spans: Vec<Span> = Vec::new();
    for (index, bytes) in buffer.chunks(page).enumerate() {
        let (start, zeros) = (index * page, bytes.iter().all(|byte| *byte == 0));
        match spans.last_mut() {
            Some(span) if span.zeros == zeros => span.bytes.end = start + bytes.len(),
            _ => spans.push(Span {
                bytes: start..start + bytes.len(),
                zeros,
            }),
        }
    }
    spans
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
        ops::Range,
        os::{
            fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd},
            unix::{
                fs::FileExt,
                net::{UnixListener, UnixStream},
            },
        },
        path::{Path, PathBuf},
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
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

    use super::{
        BATCH_BYTES, GuestMemory, HotPages, Jail, Loading, READ_AROUND_BYTES, SOCKET, Stop,
        ZERO_AROUND_BYTES, around, has_data, runs, spans, starved,
    };

    const CONNECT_TIMEOUT_MS: u16 = 30_000;
    const UFFDIO_COPY: libc::c_ulong = 0xC028_AA03;
    const UFFDIO_ZEROPAGE: libc::c_ulong = 0xC020_AA04;
    const PAGE_FAULT: u8 = 0x12;
    const MESSAGE_BYTES: usize = 32;
    const FAULT_ADDRESS_AT: usize = 16;
    const HUGE_PAGE_BYTES: u64 = 2 << 20;
    /// Long enough to cover a VM's restore and its actor's first call.
    const RECORDING: Duration = Duration::from_millis(1500);
    /// How often a page the node's pool could not give is asked for again.
    const SHORTAGE_RETRY_MS: u16 = 20;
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
            held: loading.held.clone(),
            faults: AtomicU64::new(0),
        });
        let background = guest.clone();
        let name = vm.to_owned();
        std::thread::spawn(move || {
            match (&hot, &loading.hot) {
                (Some(hot), _) => background.load_hot(&name, hot),
                (None, Some(path)) => {
                    let _ = started.send(());
                    background.record(&name, path);
                    return background.finish(name, loading.preload, &[]);
                }
                (None, None) => {}
            }
            let _ = started.send(());
            background.finish(name, loading.preload, hot.as_deref().unwrap_or_default());
        });
        let served = guest.answer_faults(&stream);
        guest.report(vm);
        if served.is_err() && !gone(&stream, PollTimeout::ZERO) {
            guest.held.give_up(Stop::Unserved);
            await_exit(&stream);
        }
        served
    }

    /// Keeps the userfaultfd open until Firecracker is gone. Closed under a running guest, the
    /// kernel would answer its waits itself, with zeros where the snapshot's memory belongs.
    fn await_exit(firecracker: &UnixStream) {
        while !gone(firecracker, PollTimeout::NONE) {}
    }

    /// Whether Firecracker closed its end within `wait`: it sends nothing after the regions.
    fn gone<T: Into<PollTimeout>>(firecracker: &UnixStream, wait: T) -> bool {
        let mut closed = [PollFd::new(firecracker.as_fd(), PollFlags::POLLIN)];
        matches!(poll(&mut closed, wait), Ok(ready) if ready > 0)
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

    /// What a page of zeros in the snapshot becomes in the guest.
    #[derive(Clone, Copy)]
    enum Zeros {
        Copied,
        /// Mapped without memory until the guest writes it.
        Mapped,
        /// Left for the guest to ask for.
        Left,
    }

    impl Region {
        /// 2 MiB pages cannot be mapped as zeros without memory.
        fn zeros(&self) -> Zeros {
            match self.page_size < HUGE_PAGE_BYTES {
                true => Zeros::Mapped,
                false => Zeros::Copied,
            }
        }

        fn address(&self, at: u64) -> u64 {
            self.base_host_virt_addr + at
        }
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
        held: Arc<GuestMemory>,
        /// How many times the guest waited on the agent for a page.
        faults: AtomicU64,
    }

    /// The bytes copied into a guest, and whether the node had no memory for more.
    #[derive(Default)]
    struct Given {
        bytes: u64,
        short: bool,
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
            let (loaded_bytes, complete) = self.load_all(given);
            tracing::info!(
                event = "firecracker_vm_memory_loaded",
                vm,
                loaded_bytes,
                complete,
                queued_ms = (started - queued).as_secs_f64() * 1000.0,
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        /// Gives the guest the pages VMs of its snapshot waited on, adjoining ones together.
        fn load_hot(&self, vm: &str, hot: &[u64]) {
            let started = Instant::now();
            let page = self.page_bytes();
            let runs = runs(hot, page, BATCH_BYTES.max(page));
            let copied = AtomicU64::new(0);
            std::thread::scope(|scope| {
                let loaders = std::thread::available_parallelism().map_or(1, usize::from);
                for runs in runs.chunks(runs.len().div_ceil(loaders).max(1)) {
                    scope.spawn(|| copied.fetch_add(self.load_runs(runs), Ordering::Relaxed));
                }
            });
            tracing::info!(
                event = "firecracker_vm_hot_memory_loaded",
                vm,
                pages = hot.len(),
                page_bytes = page,
                runs = runs.len(),
                copied_bytes = copied.into_inner(),
                duration_ms = started.elapsed().as_secs_f64() * 1000.0
            );
        }

        /// The bytes copied; loading ends where the node's memory does.
        fn load_runs(&self, runs: &[Range<u64>]) -> u64 {
            let (mut buffer, mut copied) = (Vec::new(), 0);
            for run in runs {
                let Some(region) = self.region_at(run.start) else {
                    continue;
                };
                let within = run.start - region.offset
                    ..run.end.min(region.offset + region.size) - region.offset;
                let Ok(given) = self.give(region, within, &mut buffer, region.zeros()) else {
                    continue;
                };
                copied += given.bytes;
                if given.short {
                    break;
                }
            }
            copied
        }

        /// Keeps what the guest waits on for [`RECORDING`], with nothing loaded ahead of it.
        fn record(&self, vm: &str, path: &Path) {
            std::thread::sleep(RECORDING);
            let Some(waited_on) = self.waited_on.lock().unwrap().take() else {
                return;
            };
            tracing::info!(
                event = "firecracker_vm_hot_memory_recorded",
                vm,
                pages = waited_on.offsets.len(),
                page_bytes = self.page_bytes(),
                bytes = waited_on.bytes,
            );
            let pending = PathBuf::from(format!("{}.pending", path.display()));
            let written = serde_json::to_vec(&waited_on.offsets)
                .map_err(anyhow::Error::from)
                .and_then(|list| Ok(std::fs::write(&pending, list)?))
                .and_then(|()| Ok(std::fs::rename(&pending, path)?));
            if let Err(error) = written {
                tracing::warn!(error = %format!("{error:#}"), "hot pages not recorded");
            }
        }

        /// Says, when the VM is gone, how often its guest waited on the agent and what it held.
        fn report(&self, vm: &str) {
            tracing::info!(
                event = "firecracker_vm_memory_served",
                vm,
                faults = self.faults.load(Ordering::Relaxed),
                page_bytes = self.page_bytes(),
                held_mib = self.held.held_mib(),
            );
        }

        /// Firecracker backs every region of a guest with pages of one size.
        fn page_bytes(&self) -> u64 {
            self.regions.first().map_or(0, |region| region.page_size)
        }

        fn region_at(&self, offset: u64) -> Option<&Region> {
            self.regions
                .iter()
                .find(|region| (region.offset..region.offset + region.size).contains(&offset))
        }

        /// Pages of zeros are left for the guest to ask for, so they take no memory until then.
        /// Neither those the file keeps as holes nor, of 2 MiB pages, the `given` ones are read.
        /// Returns the bytes loaded and whether that was all of them: loading ends where the
        /// node's memory does, and the guest asks for the rest.
        fn load_all(&self, given: &[u64]) -> (u64, bool) {
            let (mut buffer, mut loaded) = (Vec::new(), 0);
            for region in &self.regions {
                let step = region.page_size.max(BATCH_BYTES);
                for at in (0..region.size).step_by(step as usize) {
                    let (offset, bytes) = (region.offset + at, step.min(region.size - at));
                    let has = step == region.page_size && given.contains(&offset);
                    if has || !has_data(&self.memory, offset, bytes) {
                        continue;
                    }
                    let Ok(given) = self.give(region, at..at + bytes, &mut buffer, Zeros::Left)
                    else {
                        return (loaded, false);
                    };
                    loaded += given.bytes;
                    if given.short {
                        return (loaded, false);
                    }
                }
            }
            (loaded, true)
        }

        fn answer_faults(&self, firecracker: &UnixStream) -> Result<()> {
            let mut buffer = Vec::new();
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
                let region = self.region_of(address)?;
                let at =
                    (address - region.base_host_virt_addr) / region.page_size * region.page_size;
                self.faults.fetch_add(1, Ordering::Relaxed);
                let recorded = self.record_wait(region.offset + at, region.page_size);
                self.answer(region, at, recorded, &mut buffer, firecracker)?;
            }
        }

        /// Whether the page was noted as one the guest waited on, which is while those are
        /// being recorded.
        fn record_wait(&self, offset: u64, page: u64) -> bool {
            let mut waited_on = self.waited_on.lock().unwrap();
            if let Some(waited_on) = waited_on.as_mut() {
                waited_on.add(offset, page);
            }
            waited_on.is_some()
        }

        /// Gives the guest the page it waits on. While the node has no memory for it the guest
        /// keeps waiting and the page is asked for again, until it is given or Firecracker is
        /// gone; a guest that waits too long has its VM stopped by whoever runs it.
        fn answer(
            &self,
            region: &Region,
            at: u64,
            alone: bool,
            buffer: &mut Vec<u8>,
            firecracker: &UnixStream,
        ) -> Result<()> {
            let asked = Instant::now();
            while self.give_around(region, at, alone, buffer)?.short {
                if starved(asked.elapsed()) {
                    self.held.give_up(Stop::Starved);
                }
                if gone(firecracker, SHORTAGE_RETRY_MS) {
                    break;
                }
            }
            Ok(())
        }

        /// Gives the guest the page at `at` with those around it: the zeros around a page of
        /// zeros, or the snapshot's pages around one of its own. A page given `alone`, as while
        /// the pages a guest waits on are recorded, brings no other of the snapshot's with it,
        /// so the record holds what a guest touched and no more.
        fn give_around(
            &self,
            region: &Region,
            at: u64,
            alone: bool,
            buffer: &mut Vec<u8>,
        ) -> Result<Given> {
            let page = region.page_size;
            if let Zeros::Mapped = region.zeros() {
                let zeros = around(at, ZERO_AROUND_BYTES, region.size);
                let bytes = zeros.end - zeros.start;
                if !has_data(&self.memory, region.offset + zeros.start, bytes) {
                    return self.fill(region.address(zeros.start), None, bytes, page);
                }
            }
            let window = match alone {
                true => page,
                false => page.max(READ_AROUND_BYTES),
            };
            let pages = around(at, window, region.size);
            self.give(region, pages, buffer, region.zeros())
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

        /// Gives the guest the snapshot's pages at `pages` in `region`, read into `buffer`:
        /// each run of them in one copy, and each run of zeros as `zeros` says.
        fn give(
            &self,
            region: &Region,
            pages: Range<u64>,
            buffer: &mut Vec<u8>,
            zeros: Zeros,
        ) -> Result<Given> {
            buffer.resize((pages.end - pages.start) as usize, 0);
            self.memory
                .read_exact_at(buffer, region.offset + pages.start)?;
            let (page, to) = (region.page_size, region.address(pages.start));
            if let Zeros::Copied = zeros {
                return self.fill(to, Some(buffer), buffer.len() as u64, page);
            }
            let mut given = Given::default();
            for span in spans(buffer, page as usize) {
                let source = match (span.zeros, zeros) {
                    (true, Zeros::Left) => continue,
                    (true, _) => None,
                    (false, _) => Some(&buffer[span.bytes.clone()]),
                };
                let (to, bytes) = (to + span.bytes.start as u64, span.bytes.len() as u64);
                let filled = self.fill(to, source, bytes, page)?;
                given.bytes += filled.bytes;
                if filled.short {
                    given.short = true;
                    break;
                }
            }
            Ok(given)
        }

        /// Fills `length` bytes of the guest's memory at `to` with `source`, or maps zeros
        /// there without one, and counts what was copied. The kernel takes a run of pages in
        /// one call and stops at a page the guest already has, which is passed over.
        fn fill(&self, to: u64, source: Option<&[u8]>, length: u64, page: u64) -> Result<Given> {
            let (mut given, mut done) = (Given::default(), 0);
            while done < length {
                let (result, filled) = match source {
                    Some(source) => self.copy(to + done, &source[done as usize..]),
                    None => self.map_zeros(to + done, length - done),
                };
                let filled = match result {
                    Ok(()) => length - done,
                    Err(Errno::EAGAIN) => filled.max(0) as u64,
                    Err(Errno::EEXIST) => {
                        done += page;
                        continue;
                    }
                    Err(Errno::ENOMEM) => {
                        given.short = true;
                        break;
                    }
                    Err(error) => bail!("fill the guest's memory: {error}"),
                };
                done += filled;
                given.bytes += source.map_or(0, |_| filled);
            }
            self.held.give(given.bytes);
            Ok(given)
        }

        /// The call's result and the bytes the kernel copied before it stopped.
        fn copy(&self, to: u64, source: &[u8]) -> (nix::Result<()>, i64) {
            let mut request = CopyRequest {
                to,
                from: source.as_ptr() as u64,
                length: source.len() as u64,
                mode: 0,
                copied: 0,
            };
            let result = unsafe { libc::ioctl(self.uffd.as_raw_fd(), UFFDIO_COPY, &mut request) };
            (Errno::result(result).map(drop), request.copied)
        }

        /// The call's result and the bytes the kernel mapped before it stopped.
        fn map_zeros(&self, to: u64, length: u64) -> (nix::Result<()>, i64) {
            let mut request = ZeroRequest {
                to,
                length,
                mode: 0,
                mapped: 0,
            };
            let result =
                unsafe { libc::ioctl(self.uffd.as_raw_fd(), UFFDIO_ZEROPAGE, &mut request) };
            (Errno::result(result).map(drop), request.mapped)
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

    #[repr(C)]
    struct ZeroRequest {
        to: u64,
        length: u64,
        mode: u64,
        mapped: i64,
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/sandbox/firecracker/page_faults.rs"]
mod tests;
