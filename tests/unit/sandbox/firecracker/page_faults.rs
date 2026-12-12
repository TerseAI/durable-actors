use super::*;

const PAGE: u64 = 2 << 20;

#[test]
fn a_guest_that_touches_all_its_memory_records_only_its_first_pages() {
    let mut hot = HotPages::default();
    for page in 0..1024 {
        hot.add(page * PAGE, PAGE);
    }
    let first: Vec<u64> = (0..MAX_HOT_BYTES / PAGE).map(|page| page * PAGE).collect();
    assert_eq!(hot.offsets, first);
}

#[test]
fn recording_stops_when_the_actor_starts_before_the_limit() {
    let (started, starts) = std::sync::mpsc::channel();
    let signal = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        started.send(()).unwrap();
    });
    let waiting = std::time::Instant::now();
    await_started(&starts, std::time::Duration::from_secs(30));
    assert!(waiting.elapsed() < std::time::Duration::from_secs(5));
    signal.join().unwrap();
}
