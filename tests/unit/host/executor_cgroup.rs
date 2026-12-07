use super::*;

#[tokio::test]
async fn a_held_process_joins_the_cgroup_before_it_runs() -> Result<()> {
    let cgroup = tempfile::tempdir()?;
    let members = cgroup.path().join("cgroup.procs");
    std::fs::write(&members, "")?;
    let mut command = Command::new("true");
    ExecutorCgroup(cgroup.path().into()).hold(&mut command)?;
    assert!(command.status().await?.success());
    assert_eq!(std::fs::read_to_string(members)?, "0");
    Ok(())
}

#[tokio::test]
async fn a_process_that_cannot_join_does_not_start() -> Result<()> {
    let missing = tempfile::tempdir()?.path().join("gone");
    let mut command = Command::new("true");
    ExecutorCgroup(missing).hold(&mut command)?;
    assert!(command.status().await.is_err());
    Ok(())
}
