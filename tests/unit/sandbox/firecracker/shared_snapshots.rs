use super::*;

#[test]
fn a_snapshot_is_built_by_the_same_sandboxd_while_the_fleet_stays() {
    let snapshot = WantedSnapshot {
        project_id: "project".into(),
        bundle_key: "bundle".into(),
        secret_refs: vec!["ta-one".into()],
        resources: Default::default(),
    };
    let daemons: Vec<String> = ["a:7200", "b:7200", "c:7200"].map(String::from).into();
    let chosen = builder(&daemons, &snapshot).to_owned();
    assert_eq!(builder(&daemons, &snapshot), chosen);

    let others: Vec<String> = daemons.iter().filter(|d| **d != chosen).cloned().collect();
    let remaining: Vec<String> = daemons
        .iter()
        .filter(|d| **d != others[0])
        .cloned()
        .collect();
    assert_eq!(builder(&remaining, &snapshot), chosen);
}
