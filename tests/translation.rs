use granit::{
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal, VERSION},
    contract::Postgres,
    status,
};
use k8s_openapi::jiff::Timestamp;
use kube::api::DynamicObject;
use serde_json::json;

fn example() -> Postgres {
    serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap()
}

fn existing(version: &str) -> DynamicObject {
    let mut cluster = DynamicObject::new("boutique-db", &cluster::resource());
    let labels = [(MANAGED_BY, MANAGER), (VERSION, version)];
    cluster.metadata.labels = Some(labels.map(|(k, v)| (k.into(), v.into())).into());
    cluster
}

fn observed(ready: &str) -> Observed {
    let mut cluster = existing("18");
    cluster.data = json!({ "status": {
        "phase": "Setting up primary",
        "readyInstances": 1,
        "conditions": [{ "type": "Ready", "status": ready }],
    }});
    Observed::read(&cluster)
}

fn find(status: &granit::contract::PostgresStatus, kind: &str) -> (String, String) {
    let found = status.conditions.iter().find(|c| c.type_ == kind).unwrap();
    (found.status.clone(), found.reason.clone())
}

fn pair(status: &str, reason: &str) -> (String, String) {
    (status.into(), reason.into())
}

#[test]
fn a_cluster_never_belongs_to_its_postgres() {
    let cluster = cluster::desired(&example(), None).unwrap();
    assert!(cluster["metadata"].get("ownerReferences").is_none());
}

#[test]
fn every_version_of_the_contract_has_a_pinned_image() {
    let crd: serde_json::Value =
        serde_yaml_ng::from_str(include_str!("../contract/postgres.yaml")).unwrap();
    let versions = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        ["version"]["enum"];
    for version in versions.as_array().unwrap() {
        let mut postgres = example();
        postgres.spec.version = version.as_str().unwrap().into();
        let cluster = cluster::desired(&postgres, None).unwrap();
        let image = cluster["spec"]["imageName"].as_str().unwrap();
        assert!(image.contains(&format!("postgresql:{}.", postgres.spec.version)));
        assert!(image.contains("@sha256:"));
    }
}

#[test]
fn a_restore_is_refused_even_next_to_leftover_data() {
    let mut postgres = example();
    postgres.spec.restore_from = Some(granit::contract::RestoreFrom {
        name: "other".into(),
    });
    let refusal = Refusal::RestoreNotSupported("other".into());
    assert_eq!(cluster::desired(&postgres, None), Err(refusal.clone()));
    assert_eq!(
        cluster::desired(&postgres, Some(&existing("18"))),
        Err(refusal)
    );
}

#[test]
fn the_status_follows_the_database() {
    let now = Timestamp::UNIX_EPOCH;
    let starting = status::build(&example(), Some(&observed("False")), None, now);
    assert_eq!(find(&starting, "Ready"), pair("False", "Starting"));
    assert_eq!(starting.version, None);

    let running = status::build(&example(), Some(&observed("True")), None, now);
    assert_eq!(find(&running, "Ready"), pair("True", "Running"));
    assert_eq!(
        running.endpoint.unwrap().host,
        "boutique-db-rw.boutique.svc"
    );
}

#[test]
fn a_refused_upgrade_leaves_the_database_ready() {
    let refusal = cluster::desired(&example(), Some(&existing("17"))).unwrap_err();
    let status = status::build(
        &example(),
        Some(&observed("True")),
        Some(&refusal),
        Timestamp::UNIX_EPOCH,
    );
    assert_eq!(
        find(&status, "Accepted"),
        pair("False", "UpgradeNotSupported")
    );
    assert_eq!(find(&status, "Ready"), pair("True", "Running"));
    assert_eq!(status.version.as_deref(), Some("17"));
}

#[test]
fn a_condition_keeps_its_date_until_it_changes() {
    let (first, later) = (Timestamp::UNIX_EPOCH, Timestamp::from_second(60).unwrap());
    let mut postgres = example();
    let status = status::build(&postgres, Some(&observed("False")), None, first);
    postgres.status = Some(status.clone());
    let same = status::build(&postgres, Some(&observed("False")), None, later);
    assert_eq!(same, status);
    let changed = status::build(&postgres, Some(&observed("True")), None, later);
    let ready = changed
        .conditions
        .iter()
        .find(|c| c.type_ == "Ready")
        .unwrap();
    assert_eq!(ready.last_transition_time.0, later);
}
