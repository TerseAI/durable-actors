use super::*;

fn sandboxd(node: &str, memory_mib: u64, used_mib: u64) -> Inventory {
    Inventory {
        node: node.into(),
        memory_mib,
        used_mib,
        cpu_millis: 16000,
        ..Default::default()
    }
}

fn size(memory_mib: u64, cpu_millis: u64) -> Size {
    Size {
        memory_mib,
        cpu_millis,
    }
}

#[test]
fn a_sandboxd_without_cpu_for_a_vms_request_gets_no_vm() {
    let reserved = |reserved_cpu_millis| Inventory {
        reserved_cpu_millis,
        ..sandboxd("node-a", 1000, 0)
    };
    let daemons = HashMap::from([
        ("a:7200".to_owned(), reserved(15800)),
        ("b:7200".to_owned(), reserved(15750)),
    ]);
    assert_eq!(order(&daemons, None, size(384, 250)), ["b:7200"]);
}

#[test]
fn a_draining_sandboxd_gets_no_vm() {
    let draining = Inventory {
        draining: true,
        ..sandboxd("node-a", 1000, 0)
    };
    let daemons = HashMap::from([
        ("a:7200".to_owned(), draining),
        ("c:7200".to_owned(), sandboxd("node-c", 1000, 900)),
    ]);
    assert_eq!(order(&daemons, Some("node-a"), size(100, 0)), ["c:7200"]);
}

#[test]
fn the_actors_last_node_comes_first_when_it_has_room() {
    let daemons = HashMap::from([
        ("a:7200".to_owned(), sandboxd("node-a", 1000, 900)),
        ("b:7200".to_owned(), sandboxd("node-b", 1000, 0)),
    ]);
    assert_eq!(
        order(&daemons, Some("node-a"), size(100, 0)),
        ["a:7200", "b:7200"]
    );
}

#[test]
fn full_daemons_are_skipped_and_the_emptiest_leads() {
    let daemons = HashMap::from([
        ("a:7200".to_owned(), sandboxd("node-a", 1000, 950)),
        ("b:7200".to_owned(), sandboxd("node-b", 1000, 500)),
        ("c:7200".to_owned(), sandboxd("node-c", 1000, 100)),
    ]);
    assert_eq!(
        order(&daemons, Some("node-a"), size(384, 0)),
        ["c:7200", "b:7200"]
    );
}

#[test]
fn a_vm_request_carries_a_projects_secrets_and_does_not_show_their_values() -> Result<()> {
    let mut request = CreateVm {
        name: "do-actor-one".into(),
        actor: crate::actor::ActorKey {
            project_id: "project".into(),
            actor_name: "Counter".into(),
            actor_id: "one".into(),
        },
        resources: Default::default(),
        reserve_cpu: false,
        code: None,
        secrets: Default::default(),
        secret_refs: Vec::new(),
    };
    assert!(serde_json::to_value(&request)?.get("secrets").is_none());

    request.secrets = serde_json::from_value(serde_json::json!({"API_KEY": "secret-value"}))?;

    let sent = serde_json::to_value(&request)?;
    assert_eq!(sent["secrets"]["API_KEY"], "secret-value");
    assert!(!format!("{request:?}").contains("secret-value"));
    Ok(())
}

fn vm(sandboxd: &str, name: &str) -> SpareHandle {
    SpareHandle {
        node: String::new(),
        name: name.into(),
        resource_id: format!("{sandboxd}/{name}"),
        route: String::new(),
        canonical_region: String::new(),
        control_route: String::new(),
        control_token: String::new(),
    }
}

#[test]
fn only_a_vm_missing_from_its_daemons_inventory_stopped() -> Result<()> {
    let spares = [
        vm("a:7200", "do-actor-live"),
        vm("a:7200", "do-actor-dead"),
        vm("gone:7200", "do-actor-unknown"),
    ];
    let running = HashMap::from([("a:7200", HashSet::from(["do-actor-live".to_owned()]))]);
    assert_eq!(stopped(&spares, &running)?, ["a:7200/do-actor-dead"]);
    Ok(())
}
