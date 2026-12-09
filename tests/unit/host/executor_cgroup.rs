use super::*;

#[tokio::test]
async fn an_admitted_executor_is_written_to_the_member_list() -> Result<()> {
    let cgroup = tempfile::tempdir()?;
    let executor = tokio::process::Command::new("sleep")
        .arg("30")
        .kill_on_drop(true)
        .spawn()?;
    ExecutorCgroup(cgroup.path().into()).admit(&executor)?;
    let members = std::fs::read_to_string(cgroup.path().join("cgroup.procs"))?;
    assert_eq!(Some(members.parse()?), executor.id());
    Ok(())
}
