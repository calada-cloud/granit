use granit::{
    backup::{self, ARCHIVE, PLUGIN},
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal, VERSION},
    contract::{DeletedService, Postgres},
    deletion::{self, ERASING, HIBERNATION, RECOVERED_FROM, Step},
};
use k8s_openapi::{apimachinery::pkg::apis::meta::v1::Time, jiff::Timestamp};
use kube::{ResourceExt, api::DynamicObject};
use serde_json::{Value, json};

const DELETED_AT: &str = "2026-12-22T14:05:31Z";

fn time(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn object(value: Value) -> DynamicObject {
    serde_json::from_value(value).unwrap()
}

fn cluster(annotations: Value) -> DynamicObject {
    object(json!({ "metadata": {
        "name": "boutique-db",
        "labels": { MANAGED_BY: MANAGER, VERSION: "18" },
        "annotations": annotations,
    } }))
}

fn stopped() -> DynamicObject {
    cluster(json!({ HIBERNATION: "on" }))
}

fn service(deletion: Value, recover: bool) -> DeletedService {
    serde_json::from_value(json!({
        "apiVersion": "calada.cloud/v1alpha1",
        "kind": "DeletedService",
        "metadata": { "name": "postgres-boutique-db", "namespace": "boutique", "uid": "a-uid" },
        "spec": {
            "recover": recover,
            "deletedAt": DELETED_AT,
            "source": {
                "kind": "Postgres",
                "name": "boutique-db",
                "spec": { "version": "18", "deletion": deletion },
            },
        },
    }))
    .unwrap()
}

fn step(service: &DeletedService, cluster: Option<&DynamicObject>, now: &str) -> Step {
    deletion::next(service, cluster, time(now)).unwrap()
}

#[test]
fn data_is_erased_at_the_end_of_the_retention_and_not_a_second_earlier() {
    for (deletion, before, end) in [
        (
            json!({ "retainDays": 7 }),
            "2026-12-29T14:05:30Z",
            "2026-12-29T14:05:31Z",
        ),
        (
            json!({ "retainDays": 90 }),
            "2027-03-22T14:05:30Z",
            "2027-03-22T14:05:31Z",
        ),
        (json!({}), "2026-12-29T14:05:30Z", "2026-12-29T14:05:31Z"),
    ] {
        let service = service(deletion, false);
        let held = Step::Hold(time(end));
        assert_eq!(step(&service, Some(&stopped()), DELETED_AT), held);
        assert_eq!(step(&service, Some(&stopped()), before), held);
        assert_eq!(step(&service, Some(&stopped()), end), Step::Erase);
        assert_eq!(step(&service, None, before), held);
        assert_eq!(step(&service, None, end), Step::Erase);
    }
}

#[test]
fn a_retention_that_cannot_be_read_erases_nothing() {
    for deletion in [
        json!(null),
        json!({ "retainDays": -1 }),
        json!({ "retainDays": "7" }),
    ] {
        let service = service(deletion, false);
        let far = time("2099-01-01T00:00:00Z");
        assert!(deletion::next(&service, Some(&stopped()), far).is_err());
    }
}

#[test]
fn a_database_is_recovered_as_long_as_its_erasing_has_not_started() {
    let service = service(json!({ "retainDays": 7 }), true);
    let late = "2027-01-15T00:00:00Z";
    assert_eq!(step(&service, Some(&stopped()), DELETED_AT), Step::Recover);
    assert_eq!(step(&service, Some(&stopped()), late), Step::Recover);

    let erasing = cluster(json!({ HIBERNATION: "on", ERASING: "true" }));
    assert_eq!(step(&service, Some(&erasing), DELETED_AT), Step::Erase);
}

#[test]
fn a_database_without_a_cluster_is_not_recovered_empty() {
    let service = service(json!({ "retainDays": 7 }), true);
    let mut leaving = stopped();
    leaving.metadata.deletion_timestamp = Some(Time(time(DELETED_AT)));
    let held = Step::Hold(time("2026-12-29T14:05:31Z"));
    assert_eq!(step(&service, None, DELETED_AT), held);
    assert_eq!(step(&service, Some(&leaving), DELETED_AT), held);
    assert_eq!(step(&service, None, "2026-12-29T14:05:31Z"), Step::Erase);
}

#[test]
fn a_deleted_service_keeps_everything_but_the_access() {
    let mut example: Value =
        serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap();
    example["spec"]["deletion"] = json!({ "retainDays": 3 });
    example["spec"]["aFieldOfTomorrow"] = json!("kept");
    assert!(example["spec"].get("access").is_some());
    let deleted_at = Time(time(DELETED_AT));
    let record = deletion::record(
        &object(example.clone()),
        &stopped(),
        &deleted_at,
        Some("boutique-db-1766000000"),
    );

    assert_eq!(record["metadata"]["name"], "postgres-boutique-db");
    assert_eq!(
        record["metadata"]["annotations"][ARCHIVE],
        "boutique-db-1766000000"
    );
    assert_eq!(record["spec"]["deletedAt"], DELETED_AT);
    let mut expected = example["spec"].clone();
    expected.as_object_mut().unwrap().remove("access");
    assert_eq!(record["spec"]["source"]["spec"], expected);

    let mut service: DeletedService = serde_json::from_value(record).unwrap();
    service.metadata.uid = Some("a-uid".into());
    service.spec.recover = true;
    let recovered = deletion::recovered(&service);
    assert_eq!(recovered["spec"], expected);
    let postgres: Postgres = serde_json::from_value(recovered).unwrap();
    assert!(postgres.spec.access.is_empty());
    assert!(deletion::is_recovery_of(&postgres, &service));
}

#[test]
fn a_refused_upgrade_does_not_prevent_a_recovery() {
    let example = include_str!("../examples/postgres.yaml");
    let postgres: DynamicObject = serde_yaml_ng::from_str(example).unwrap();
    assert_eq!(postgres.data["spec"]["version"], "18");
    let mut running = stopped();
    running.labels_mut().insert(VERSION.into(), "17".into());
    let record = deletion::record(&postgres, &running, &Time(time(DELETED_AT)), None);
    let mut service: DeletedService = serde_json::from_value(record).unwrap();
    service.metadata.uid = Some("a-uid".into());
    let recovered: Postgres = serde_json::from_value(deletion::recovered(&service)).unwrap();
    assert!(cluster::desired(&recovered, Some(&running)).is_ok());
}

#[test]
fn credentials_are_renewed_until_the_database_is_really_stopped() {
    let mut cluster = stopped();
    cluster.data = json!({
        "spec": { "backup": { "barmanObjectStore": {} } },
        "status": { "conditions": [
            { "type": HIBERNATION, "status": "False", "reason": "WaitingForHealthy" },
        ] },
    });
    assert!(backup::needs_storage(&cluster));
    cluster.data["status"]["conditions"][0]["status"] = json!("True");
    assert!(!backup::needs_storage(&cluster));
}

#[test]
fn an_archive_is_in_use_until_the_copy_that_reads_it_is_ready() {
    let mut copy = cluster(json!({}));
    assert!(!backup::is_restoring(&copy, "shop-1"));
    copy.data = json!({ "spec": { "externalClusters": [
        { "name": "source", "barmanObjectStore": { "serverName": "shop-1" } },
    ] } });
    assert!(backup::is_restoring(&copy, "shop-1"));
    copy.data = json!({ "spec": { "externalClusters": [
        { "name": "source", "plugin": { "name": PLUGIN, "parameters": { "serverName": "shop-1" } } },
    ] } });
    assert!(backup::is_restoring(&copy, "shop-1"));
    assert!(!backup::is_restoring(&copy, "shop-2"));
    copy.data["status"] =
        json!({ "readyInstances": 1, "conditions": [{ "type": "Ready", "status": "True" }] });
    assert!(!backup::is_restoring(&copy, "shop-1"));
}

#[test]
fn only_the_recovered_postgres_takes_the_name_back() {
    let example = include_str!("../examples/postgres.yaml");
    let mut postgres: Postgres = serde_yaml_ng::from_str(example).unwrap();
    let asked = service(json!({}), true);
    assert!(!deletion::is_recovery_of(&postgres, &asked));
    let mark = |uid: &str| Some([(RECOVERED_FROM.into(), uid.into())].into());
    postgres.metadata.annotations = mark("another-uid");
    assert!(!deletion::is_recovery_of(&postgres, &asked));
    postgres.metadata.annotations = mark("a-uid");
    assert!(deletion::is_recovery_of(&postgres, &asked));
    assert!(!deletion::is_recovery_of(
        &postgres,
        &service(json!({}), false)
    ));
}

#[test]
fn a_cluster_is_erased_once_marked_and_without_pods() {
    for (annotations, status, reason, erased) in [
        (json!({ ERASING: "true" }), "True", "Hibernated", true),
        (
            json!({ ERASING: "true" }),
            "False",
            "WaitingForHealthy",
            true,
        ),
        (
            json!({ ERASING: "true" }),
            "False",
            "WaitingPodsDeletion",
            false,
        ),
        (json!({ ERASING: "true" }), "False", "DeletingPods", false),
        (json!({}), "True", "Hibernated", false),
    ] {
        let mut cluster = cluster(annotations);
        assert!(!deletion::can_be_erased(&cluster));
        cluster.data = json!({ "status": { "conditions": [
            { "type": HIBERNATION, "status": status, "reason": reason },
        ] } });
        assert_eq!(deletion::can_be_erased(&cluster), erased, "{reason}");
    }
}

#[test]
fn a_name_only_erases_its_own_archives() {
    for (archive, own) in [
        ("shop-1766000000", true),
        ("shop-eu-1766000000", false),
        ("shop-1766000000-1766000001", false),
        ("shop-", false),
        ("shop", false),
        ("", false),
        ("shop-1766000000/../other", false),
    ] {
        assert_eq!(deletion::is_archive_of("shop", archive), own, "{archive}");
    }
}

#[test]
fn an_archive_is_left_by_a_cluster_that_was_backed_up() {
    let mut cluster = cluster(json!({ ARCHIVE: "boutique-db-1766000000" }));
    assert_eq!(backup::left_by(&cluster, &[]), None);
    let backup = object(json!({
        "metadata": { "name": "one", "creationTimestamp": DELETED_AT },
        "spec": { "cluster": { "name": "boutique-db" } },
    }));
    let left = Some("boutique-db-1766000000".to_owned());
    assert_eq!(backup::left_by(&cluster, &[backup]), left);
    cluster.data = json!({ "spec": { "backup": { "barmanObjectStore": {} } } });
    assert_eq!(backup::left_by(&cluster, &[]), left);
    cluster.data = json!({ "spec": { "plugins": [{ "name": PLUGIN }] } });
    assert_eq!(backup::left_by(&cluster, &[]), left);
}

#[test]
fn data_being_erased_is_never_attached() {
    let example = include_str!("../examples/postgres.yaml");
    let postgres: Postgres = serde_yaml_ng::from_str(example).unwrap();
    let erasing = cluster(json!({ ERASING: "true" }));
    let refused = cluster::desired(&postgres, Some(&erasing));
    assert_eq!(refused, Err(Refusal::NameTakenByDeleted));
    let recovered = cluster::desired(&postgres, Some(&stopped())).unwrap();
    assert_eq!(recovered["metadata"]["annotations"][HIBERNATION], "off");
}

#[test]
fn a_stopped_database_is_not_ready() {
    let mut cluster = stopped();
    cluster.data = json!({ "status": { "conditions": [{ "type": "Ready", "status": "True" }] } });
    assert!(!Observed::read(&cluster).is_ready());
    cluster.data["status"]["readyInstances"] = json!(1);
    assert!(Observed::read(&cluster).is_ready());
}
