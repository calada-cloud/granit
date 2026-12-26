use granit::{
    backup::{self, ARCHIVE, PLUGIN, Success},
    cluster::{self, MANAGED_BY, MANAGER, Refusal, VERSION},
    contract::{Postgres, RestoreFrom},
    restore::{self, RESTORED_FROM},
};
use k8s_openapi::{apimachinery::pkg::apis::meta::v1::Time, jiff::Timestamp};
use kube::api::DynamicObject;
use serde_json::{Value, json};

const FOLDER: &str = "s3://backups/boutique/";

fn time(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn copy_of(name: &str, at: Option<&str>) -> Postgres {
    let mut postgres: Postgres =
        serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap();
    postgres.metadata.name = Some("boutique-db-copy".into());
    postgres.spec.restore_from = Some(RestoreFrom {
        name: name.into(),
        at: at.map(|at| Time(time(at))),
    });
    postgres
}

fn object(value: Value) -> DynamicObject {
    serde_json::from_value(value).unwrap()
}

fn source(version: &str) -> DynamicObject {
    object(json!({ "metadata": {
        "name": "boutique-db",
        "creationTimestamp": "2026-12-20T00:00:00Z",
        "labels": { MANAGED_BY: MANAGER, VERSION: version },
    } }))
}

fn taken(id: &str, phase: &str, ended_at: &str) -> DynamicObject {
    object(json!({
        "metadata": { "name": id, "creationTimestamp": "2026-12-21T00:00:00Z" },
        "spec": { "cluster": { "name": "boutique-db" } },
        "status": {
            "phase": phase,
            "backupId": id,
            "serverName": "boutique-db-1",
            "destinationPath": FOLDER,
            "stoppedAt": ended_at,
        },
    }))
}

fn backups() -> [DynamicObject; 3] {
    [
        taken("monday", "completed", "2026-12-21T03:05:00Z"),
        taken("tuesday", "completed", "2026-12-22T03:05:00Z"),
        taken("wednesday", "failed", "2026-12-23T03:05:00Z"),
    ]
}

fn choose(postgres: &Postgres, cluster: Option<&DynamicObject>) -> Result<String, Refusal> {
    let from = postgres.spec.restore_from.as_ref().unwrap();
    restore::choose(postgres, from, cluster, &backups(), FOLDER, None).map(|success| success.id)
}

#[test]
fn the_last_backup_that_succeeded_is_restored() {
    let chosen = choose(&copy_of("boutique-db", None), Some(&source("18")));
    assert_eq!(chosen.as_deref(), Ok("tuesday"));
}

#[test]
fn a_date_gives_the_last_backup_before_it() {
    for (at, id) in [
        ("2026-12-22T03:05:00Z", "tuesday"),
        ("2026-12-22T03:04:59Z", "monday"),
    ] {
        let chosen = choose(&copy_of("boutique-db", Some(at)), Some(&source("18")));
        assert_eq!(chosen.as_deref(), Ok(id));
    }
}

#[test]
fn a_date_before_the_first_backup_is_refused() {
    let postgres = copy_of("boutique-db", Some("2026-12-21T03:04:59Z"));
    let refusal = choose(&postgres, Some(&source("18"))).unwrap_err();
    assert_eq!(refusal.reason(), "NoBackupToRestore");
}

#[test]
fn a_source_that_cannot_be_restored_is_refused() {
    let postgres = copy_of("boutique-db", None);
    let reason = |cluster| choose(&postgres, cluster).unwrap_err().reason();
    assert_eq!(reason(None), "RestoreSourceNotFound");
    let older = source("17");
    assert_eq!(reason(Some(&older)), "RestoreVersionMismatch");
    let mut theirs = source("18");
    theirs.metadata.labels = None;
    assert_eq!(reason(Some(&theirs)), "RestoreSourceNotFound");
}

#[test]
fn a_backup_of_another_folder_is_not_used() {
    let postgres = copy_of("boutique-db", None);
    let from = postgres.spec.restore_from.as_ref().unwrap();
    let refusal = restore::choose(
        &postgres,
        from,
        Some(&source("18")),
        &backups(),
        "s3://backups/other/",
        None,
    );
    assert_eq!(refusal.unwrap_err().reason(), "NoBackupToRestore");
}

#[test]
fn a_backup_of_the_plugin_is_in_the_archive_of_its_cluster() {
    let postgres = copy_of("boutique-db", None);
    let from = postgres.spec.restore_from.as_ref().unwrap();
    let mut cluster = source("18");
    cluster.metadata.annotations = Some([(ARCHIVE.into(), "boutique-db-1".into())].into());
    let by_plugin = object(json!({
        "metadata": { "name": "thursday", "creationTimestamp": "2026-12-24T03:00:00Z" },
        "spec": { "cluster": { "name": "boutique-db" }, "method": "plugin" },
        "status": {
            "method": "plugin",
            "phase": "completed",
            "backupId": "thursday",
            "stoppedAt": "2026-12-24T03:05:00Z",
        },
    }));
    let [monday, ..] = backups();
    let taken = [monday, by_plugin];
    let chosen = restore::choose(&postgres, from, Some(&cluster), &taken, FOLDER, None).unwrap();
    assert_eq!(
        (chosen.id.as_str(), chosen.archive.as_str()),
        ("thursday", "boutique-db-1")
    );
}

#[test]
fn a_backup_that_expired_is_not_restored() {
    let store = object(json!({
        "metadata": { "name": "boutique-db" },
        "status": { "serverRecoveryWindow": {
            "boutique-db-1": { "firstRecoverabilityPoint": "2026-12-22T03:05:00Z" },
        } },
    }));
    let oldest = backup::oldest(&store, "boutique-db-1");
    assert_eq!(oldest, Some(time("2026-12-22T03:05:00Z")));
    assert_eq!(backup::oldest(&store, "boutique-db-2"), None);

    let choose = |at| {
        let postgres = copy_of("boutique-db", Some(at));
        let from = postgres.spec.restore_from.as_ref().unwrap();
        let source = source("18");
        restore::choose(&postgres, from, Some(&source), &backups(), FOLDER, oldest)
            .map(|success| success.id)
    };
    assert_eq!(choose("2026-12-22T03:05:00Z").as_deref(), Ok("tuesday"));
    let refusal = choose("2026-12-22T03:04:59Z").unwrap_err();
    assert_eq!(refusal.reason(), "NoBackupToRestore");
}

fn restored(at: Option<&str>) -> Value {
    let postgres = copy_of("boutique-db", at);
    let mut desired = cluster::desired(&postgres, None).unwrap();
    let chosen = Success {
        id: "tuesday".into(),
        archive: "boutique-db-1".into(),
        folder: None,
        ended_at: time("2026-12-22T03:05:00Z"),
    };
    restore::attach(&mut desired, "boutique-db-copy", &chosen);
    desired
}

#[test]
fn the_engine_is_asked_for_exactly_that_backup() {
    for (at, mark) in [
        (None, "boutique-db"),
        (
            Some("2026-12-22T04:00:00Z"),
            "boutique-db@2026-12-22T04:00:00Z",
        ),
    ] {
        let desired = restored(at);
        assert_eq!(desired["metadata"]["name"], "boutique-db-copy");
        assert_eq!(desired["metadata"]["annotations"][RESTORED_FROM], mark);
        let recovery = &desired["spec"]["bootstrap"]["recovery"];
        assert_eq!(
            recovery["recoveryTarget"],
            json!({ "backupID": "tuesday", "targetImmediate": true })
        );
        let external = &desired["spec"]["externalClusters"][0];
        assert_eq!(external["name"], recovery["source"]);
        assert_eq!(external["plugin"]["name"], PLUGIN);
        assert_eq!(
            external["plugin"]["parameters"],
            json!({ "barmanObjectName": "boutique-db-copy", "serverName": "boutique-db-1" })
        );
        assert!(backup::needs_store(&desired["spec"]));
    }
}

fn running(annotations: Value) -> DynamicObject {
    let desired = restored(None);
    object(json!({
        "metadata": {
            "name": "boutique-db-copy",
            "labels": { MANAGED_BY: MANAGER, VERSION: "18" },
            "annotations": annotations,
        },
        "spec": desired["spec"],
    }))
}

#[test]
fn a_restore_never_overwrites_what_is_there() {
    for annotations in [json!({}), json!({ RESTORED_FROM: "another-db" })] {
        let refusal = cluster::desired(&copy_of("boutique-db", None), Some(&running(annotations)));
        assert_eq!(refusal, Err(Refusal::RestoreWouldOverwrite));
    }
}

#[test]
fn a_restored_database_lives_on_without_its_source() {
    let cluster = running(json!({ RESTORED_FROM: "boutique-db" }));
    let mut without_restore = copy_of("boutique-db", None);
    without_restore.spec.restore_from = None;
    for postgres in [copy_of("boutique-db", None), without_restore] {
        let desired = cluster::desired(&postgres, Some(&cluster)).unwrap();
        for field in ["bootstrap", "externalClusters"] {
            assert_eq!(desired["spec"][field], cluster.data["spec"][field]);
        }
        assert_eq!(
            desired["metadata"]["annotations"][RESTORED_FROM],
            "boutique-db"
        );
    }
}
