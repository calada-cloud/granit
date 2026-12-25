use granit::{
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal, VERSION},
    contract::Postgres,
    status,
    usage::{self, Compute, Disk},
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
    observed_at(ready, 1, 1)
}

fn observed_at(ready: &str, generation: i64, seen: i64) -> Observed {
    let mut cluster = existing("18");
    cluster.metadata.generation = Some(generation);
    let status = if ready == "True" {
        json!({ "phase": "Cluster in healthy state", "readyInstances": 1 })
    } else {
        json!({ "phase": "Setting up primary" })
    };
    cluster.data = json!({ "status": status });
    cluster.data["status"]["conditions"] =
        json!([{ "type": "Ready", "status": ready, "observedGeneration": seen }]);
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
fn ready_names_the_last_request_the_engine_has_handled() {
    let ready_for = |postgres: &Postgres, observed: &Observed| {
        let status = status::build(postgres, Some(observed), None, Timestamp::UNIX_EPOCH);
        assert_eq!(find(&status, "Ready"), pair("True", "Running"));
        assert_eq!(status.observed_generation, postgres.metadata.generation);
        let ready = status.conditions.iter().find(|c| c.type_ == "Ready");
        (ready.unwrap().observed_generation, status)
    };
    let mut postgres = example();
    postgres.metadata.generation = Some(1);
    let (seen, status) = ready_for(&postgres, &observed_at("True", 1, 1));
    assert_eq!(seen, Some(1));

    postgres.metadata.generation = Some(2);
    postgres.status = Some(status);
    assert_eq!(ready_for(&postgres, &observed_at("True", 2, 1)).0, Some(1));
    assert_eq!(ready_for(&postgres, &observed_at("True", 2, 2)).0, Some(2));

    let mut again = example();
    again.metadata.generation = Some(1);
    assert_eq!(ready_for(&again, &observed_at("True", 3, 2)).0, Some(0));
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

const MEBIBYTE: u64 = 1024 * 1024;

fn copies(count: usize) -> Vec<String> {
    (1..=count).map(|n| format!("boutique-db-{n}")).collect()
}

fn second(second: i64) -> Timestamp {
    Timestamp::from_second(second).unwrap()
}

fn compute(copy: &str, millicores: u64, mebibytes: u64, at: i64) -> Compute {
    Compute {
        copy: copy.into(),
        nanocores: Some(millicores * 1_000_000),
        memory_bytes: Some(mebibytes * MEBIBYTE),
        at: second(at),
    }
}

fn disk(copy: &str, mebibytes: u64, at: i64) -> Disk {
    Disk {
        copy: copy.into(),
        bytes: mebibytes * MEBIBYTE,
        at: second(at),
    }
}

#[test]
fn usage_is_the_sum_of_the_copies_at_the_oldest_measure() {
    let usage = usage::total(
        &copies(2),
        &[
            compute("boutique-db-1", 60, 46, 100),
            compute("boutique-db-2", 15, 30, 90),
        ],
        &[
            disk("boutique-db-1", 73, 110),
            disk("boutique-db-2", 73, 111),
        ],
    )
    .unwrap();
    assert_eq!(usage.cpu.as_deref(), Some("75m"));
    assert_eq!(usage.memory.as_deref(), Some("76Mi"));
    assert_eq!(usage.storage.as_deref(), Some("146Mi"));
    assert_eq!(usage.measured_at.0, second(90));
}

#[test]
fn a_value_missing_for_one_copy_is_left_out() {
    let both = [
        compute("boutique-db-1", 60, 46, 100),
        compute("boutique-db-2", 15, 30, 90),
    ];
    let usage = usage::total(&copies(2), &both, &[disk("boutique-db-1", 73, 80)]).unwrap();
    assert_eq!(usage.storage, None);
    assert_eq!(usage.memory.as_deref(), Some("76Mi"));
    assert_eq!(usage.measured_at.0, second(90));

    let mut without_cpu = both.clone();
    without_cpu[1].nanocores = None;
    let usage = usage::total(&copies(2), &without_cpu, &[]).unwrap();
    assert_eq!(usage.cpu, None);
    assert_eq!(usage.memory.as_deref(), Some("76Mi"));

    let disks = [
        disk("boutique-db-1", 73, 110),
        disk("boutique-db-2", 73, 111),
    ];
    let usage = usage::total(&copies(2), &both[..1], &disks).unwrap();
    assert_eq!((usage.cpu, usage.memory), (None, None));
    assert_eq!(usage.measured_at.0, second(110));
}

#[test]
fn no_measure_means_no_usage() {
    assert_eq!(usage::total(&copies(1), &[], &[]), None);
    assert_eq!(usage::total(&[], &[], &[]), None);
    let status = status::build(
        &example(),
        Some(&observed("True")),
        None,
        Timestamp::UNIX_EPOCH,
    );
    let status = serde_json::to_value(status).unwrap();
    assert!(status.get("usage").is_none());
}

#[test]
fn pod_metrics_add_up_their_containers() {
    let pod = |containers: serde_json::Value| -> DynamicObject {
        serde_json::from_value(json!({
            "apiVersion": "metrics.k8s.io/v1beta1",
            "kind": "PodMetrics",
            "metadata": { "name": "boutique-db-1" },
            "timestamp": "1970-01-01T00:01:40Z",
            "containers": containers,
        }))
        .unwrap()
    };
    let measured = usage::read_compute(pod(json!([
        { "name": "postgres", "usage": { "cpu": "59437473n", "memory": "46688Ki" } },
        { "name": "sidecar", "usage": { "cpu": "2m", "memory": "1024" } },
    ])))
    .unwrap();
    assert_eq!(measured.nanocores, Some(61_437_473));
    assert_eq!(measured.memory_bytes, Some(46_689 * 1024));
    assert_eq!(measured.at, second(100));

    let unreadable = json!([{ "name": "postgres", "usage": { "cpu": "?", "memory": "1Ki" } }]);
    let measured = usage::read_compute(pod(unreadable)).unwrap();
    assert_eq!(
        (measured.nanocores, measured.memory_bytes),
        (None, Some(1024))
    );
}

#[test]
fn disk_use_is_the_databases_and_the_wal() {
    let exporter = r#"# HELP cnpg_pg_database_size_bytes Disk space used by the database
cnpg_collector_last_collection_error 0
cnpg_collector_pg_wal{value="count"} 3
cnpg_collector_pg_wal{value="size"} 5.0331648e+07
cnpg_collector_pg_wal{value="volume_size"} NaN
cnpg_pg_database_size_bytes{datname="app"} 8.124095e+06
cnpg_pg_database_size_bytes{datname="post gres"} 8.099519e+06
"#;
    assert_eq!(usage::read_disk(exporter), Some(66_555_262));

    let failed = exporter.replace("collection_error 0", "collection_error 1");
    assert_eq!(usage::read_disk(&failed), None);
    let without_wal = exporter.replace(r#"value="size""#, r#"value="other""#);
    assert_eq!(usage::read_disk(&without_wal), None);
    assert_eq!(usage::read_disk(""), None);
}

#[test]
fn an_instance_without_an_address_does_not_hide_the_status() {
    let mut cluster = existing("18");
    cluster.data = json!({ "status": {
        "phase": "Cluster in healthy state",
        "instanceNames": ["boutique-db-1"],
        "instancesReportedState": { "boutique-db-1": { "ip": "", "isPrimary": false } },
    } });
    let observed = Observed::read(&cluster);
    assert_eq!(observed.phase.as_deref(), Some("Cluster in healthy state"));
    assert_eq!(observed.instance_names, copies(1));
}
