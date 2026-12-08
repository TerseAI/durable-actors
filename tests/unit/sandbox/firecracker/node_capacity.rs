use super::*;

#[test]
fn reads_a_line_of_meminfo() {
    let memory =
        "MemTotal:       65843088 kB\nMemFree:          123 kB\nMemAvailable:   31457280 kB\n";
    assert_eq!(kib(memory, "MemTotal"), Some(65_843_088));
    assert_eq!(kib(memory, "MemAvailable"), Some(31_457_280));
    assert_eq!(kib(memory, "HugePages_Total"), None);
}

#[test]
fn counts_what_vms_wrote_to_their_scratch_disks() -> anyhow::Result<()> {
    let jails = tempfile::tempdir()?;
    assert_eq!(scratch_bytes(jails.path()), 0);
    for (jail, bytes) in [("vm1", 1 << 20), ("vm2", 0)] {
        let root = jails.path().join("firecracker").join(jail).join("root");
        std::fs::create_dir_all(&root)?;
        let disk = std::fs::File::create(root.join(SCRATCH))?;
        disk.set_len(10 << 30)?;
        std::os::unix::fs::FileExt::write_all_at(&disk, &vec![1; bytes], 0)?;
    }
    let written = scratch_bytes(jails.path());
    assert!((1 << 20..2 << 20).contains(&written), "{written}");
    Ok(())
}
