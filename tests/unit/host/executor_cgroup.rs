use super::*;

fn executor() -> Result<Child> {
    Ok(tokio::process::Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()?)
}

#[tokio::test]
async fn an_admitted_executor_is_written_to_the_member_list() -> Result<()> {
    let cgroup = tempfile::tempdir()?;
    let executor = executor()?;
    ExecutorCgroup(cgroup.path().into()).admit(&executor)?;
    let members = std::fs::read_to_string(cgroup.path().join("cgroup.procs"))?;
    assert_eq!(Some(members.parse()?), executor.id());
    Ok(())
}

#[tokio::test]
async fn an_executor_that_cannot_be_moved_is_an_error() -> Result<()> {
    let missing = tempfile::tempdir()?.path().join("gone");
    assert!(ExecutorCgroup(missing).admit(&executor()?).is_err());
    Ok(())
}
