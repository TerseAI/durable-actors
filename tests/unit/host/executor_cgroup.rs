use super::*;

#[test]
fn counts_the_kills_in_a_cgroup() -> Result<()> {
    let cgroup = tempfile::tempdir()?;
    assert_eq!(oom_kills(cgroup.path()), 0);
    std::fs::write(
        cgroup.path().join("memory.events"),
        "low 0\nmax 7\noom 1\noom_kill 2\noom_group_kill 1\n",
    )?;
    assert_eq!(oom_kills(cgroup.path()), 2);
    Ok(())
}
