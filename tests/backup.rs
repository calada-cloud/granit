use aws_sdk_sts::{error::SdkError, operation::assume_role::AssumeRoleError};
use granit::{
    backup::{self, ARCHIVE, Access, PLUGIN, Report, State},
    cluster::{self, Observed},
    contract::{Postgres, PostgresStatus},
    status,
    storage::{self, Location},
};
use k8s_openapi::jiff::Timestamp;
use kube::api::DynamicObject;
use serde_json::{Value, json};

fn example() -> Postgres {
    serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap()
}

fn object(value: Value) -> DynamicObject {
    serde_json::from_value(value).unwrap()
}

fn running_cluster() -> DynamicObject {
    object(json!({
        "metadata": {
            "name": "boutique-db",
            "namespace": "boutique",
            "uid": "c1",
            "creationTimestamp": "2026-12-25T10:00:00Z",
            "annotations": { ARCHIVE: "boutique-db-1" },
        },
        "status": { "conditions": [{ "type": "Ready", "status": "True" }] },
    }))
}

fn taken(cluster: &str, created_at: &str, status: Value) -> DynamicObject {
    object(json!({
        "metadata": { "name": created_at, "creationTimestamp": created_at },
        "spec": { "cluster": { "name": cluster } },
        "status": status,
    }))
}

fn succeeded(created_at: &str, stopped_at: &str) -> DynamicObject {
    let status = json!({ "phase": "completed", "stoppedAt": stopped_at });
    taken("boutique-db", created_at, status)
}

fn failed(created_at: &str) -> DynamicObject {
    let status = json!({ "phase": "failed", "error": "bucket is gone" });
    taken("boutique-db", created_at, status)
}

fn time(text: &str) -> Timestamp {
    text.parse().unwrap()
}

fn published(postgres: &Postgres, report: Report) -> PostgresStatus {
    let observed = Observed {
        backups: report,
        ..Observed::read(&running_cluster())
    };
    status::build(postgres, Some(&observed), None, Timestamp::UNIX_EPOCH)
}

fn backed_up(status: &PostgresStatus) -> (&str, &str, &str) {
    let condition = status.conditions.iter().find(|c| c.type_ == "BackedUp");
    let condition = condition.unwrap();
    (&condition.status, &condition.reason, &condition.message)
}

#[test]
fn a_schedule_or_a_running_backup_is_not_a_backup() {
    let running = taken(
        "boutique-db",
        "2026-12-25T10:01:00Z",
        json!({ "phase": "running" }),
    );
    let created = taken("boutique-db", "2026-12-25T10:02:00Z", json!(null));
    for backups in [vec![], vec![running, created]] {
        let report = backup::report(&running_cluster(), &backups);
        assert_eq!(report.state, State::Waiting);
        let status = published(&example(), report);
        assert_eq!(backed_up(&status).0, "False");
        assert_eq!(status.last_backup_at, None);
    }
}

#[test]
fn a_backup_that_succeeded_gives_its_end() {
    let backups = [
        succeeded("2026-12-25T10:01:00Z", "2026-12-25T10:05:00Z"),
        succeeded("2026-12-26T03:00:00Z", "2026-12-26T03:07:00Z"),
        taken(
            "boutique-db",
            "2026-12-27T03:00:00Z",
            json!({ "phase": "running" }),
        ),
    ];
    let status = published(&example(), backup::report(&running_cluster(), &backups));
    assert_eq!(backed_up(&status).0, "True");
    assert_eq!(
        status.last_backup_at.unwrap().0,
        time("2026-12-26T03:07:00Z")
    );
}

#[test]
fn a_failed_backup_says_why_and_does_not_move_the_last_one() {
    let backups = [
        succeeded("2026-12-25T10:01:00Z", "2026-12-25T10:05:00Z"),
        failed("2026-12-26T03:00:00Z"),
    ];
    let status = published(&example(), backup::report(&running_cluster(), &backups));
    let (value, reason, message) = backed_up(&status);
    assert_eq!((value, reason), ("False", "Failed"));
    assert!(message.contains("bucket is gone"));
    assert_eq!(
        status.last_backup_at.unwrap().0,
        time("2026-12-25T10:05:00Z")
    );
}

#[test]
fn the_last_backup_stays_known_when_the_engine_forgets_it() {
    let mut postgres = example();
    let known = backup::report(
        &running_cluster(),
        &[succeeded("2026-12-25T10:01:00Z", "2026-12-25T10:05:00Z")],
    );
    postgres.status = Some(published(&postgres, known));
    let status = published(&postgres, backup::report(&running_cluster(), &[]));
    assert_eq!(
        status.last_backup_at.unwrap().0,
        time("2026-12-25T10:05:00Z")
    );
}

#[test]
fn backups_of_other_databases_do_not_count() {
    let status = json!({ "phase": "completed", "stoppedAt": "2026-12-25T10:05:00Z" });
    let of_another = taken("other-db", "2026-12-25T10:01:00Z", status.clone());
    let of_an_erased_one = taken("boutique-db", "2026-12-25T09:59:59Z", status);
    let report = backup::report(&running_cluster(), &[of_another, of_an_erased_one]);
    assert_eq!(report.state, State::Waiting);
    assert_eq!(report.last_success, None);
}

#[test]
fn a_missing_storage_is_said_out_loud() {
    for (state, reason) in [
        (State::NotConfigured, "NotConfigured"),
        (State::PluginMissing, "PluginNotInstalled"),
        (State::StorageUnavailable, "StorageUnavailable"),
        (State::Refused("bad cron".into()), "ScheduleRefused"),
    ] {
        let report = Report {
            state,
            last_success: None,
        };
        let status = published(&example(), report);
        assert_eq!(
            (backed_up(&status).0, backed_up(&status).1),
            ("False", reason)
        );
    }
}

#[test]
fn the_schedule_and_the_retention_reach_the_engine() {
    let mut postgres = example();
    let nightly = backup::schedule(&postgres, &running_cluster(), Access::Open);
    assert_eq!(nightly["spec"]["schedule"], "0 0 3 * * *");
    assert_eq!(nightly["spec"]["immediate"], true);
    assert_eq!(nightly["spec"]["method"], "plugin");
    assert_eq!(nightly["spec"]["pluginConfiguration"]["name"], PLUGIN);
    assert_eq!(nightly["spec"]["suspend"], false);

    postgres.spec.backup.schedule = "30 1 * * 0".into();
    postgres.spec.backup.retention_days = 30;
    let weekly = backup::schedule(&postgres, &running_cluster(), Access::Open);
    assert_eq!(weekly["spec"]["schedule"], "0 30 1 * * 0");

    let mut desired = cluster::desired(&postgres, None).unwrap();
    backup::attach(&mut desired, &postgres, "boutique-db-1");
    assert!(desired["spec"].get("backup").is_none());
    let store = backup::store(&postgres, &running_cluster(), &location());
    assert_eq!(store["spec"]["retentionPolicy"], "30d");
}

#[test]
fn backups_turned_off_are_suspended_not_deleted() {
    let schedule = backup::schedule(&example(), &running_cluster(), Access::Disabled);
    assert_eq!(schedule["spec"]["suspend"], true);
}

#[test]
fn a_new_cluster_never_writes_into_the_archive_of_an_old_one() {
    let (first, later) = (time("2026-12-25T10:00:00Z"), time("2026-12-25T10:00:01Z"));
    let new = backup::archive_of(&example(), None, first);
    assert_ne!(new, backup::archive_of(&example(), None, later));
    let kept = backup::archive_of(&example(), Some(&running_cluster()), later);
    assert_eq!(kept, "boutique-db-1");
}

fn location() -> Location {
    Location {
        endpoint: "http://storage:9000".into(),
        bucket: "backups".into(),
    }
}

#[test]
fn a_project_only_opens_its_own_folder() {
    let store = backup::store(&example(), &running_cluster(), &location());
    let configuration = &store["spec"]["configuration"];
    assert_eq!(configuration["destinationPath"], "s3://backups/boutique/");

    let policy = location().policy("boutique");
    for statement in policy["Statement"].as_array().unwrap() {
        if statement["Action"] == "s3:ListBucket" {
            assert!(statement["Condition"].is_object());
        } else {
            assert_eq!(statement["Resource"], "arn:aws:s3:::backups/boutique/*");
        }
    }
}

#[test]
fn the_store_names_the_credentials_and_never_holds_them() {
    let store = backup::store(&example(), &running_cluster(), &location());
    let credentials = &store["spec"]["configuration"]["s3Credentials"];
    for (_, reference) in credentials.as_object().unwrap() {
        assert_eq!(reference["name"], "granit-backup");
        assert_eq!(reference.as_object().unwrap().len(), 2);
    }
}

#[test]
fn the_store_leaves_with_its_cluster() {
    let store = backup::store(&example(), &running_cluster(), &location());
    assert_eq!(store["metadata"]["name"], "boutique-db");
    assert_eq!(store["metadata"]["ownerReferences"][0]["uid"], "c1");
}

#[test]
fn the_archive_keeps_its_name_in_the_plugin() {
    let postgres = example();
    let mut desired = cluster::desired(&postgres, None).unwrap();
    assert!(!backup::needs_store(&desired["spec"]));
    backup::attach(&mut desired, &postgres, "boutique-db-1");
    assert!(backup::needs_store(&desired["spec"]));
    assert_eq!(
        desired["spec"]["plugins"],
        json!([{
            "name": PLUGIN,
            "isWALArchiver": true,
            "parameters": { "barmanObjectName": "boutique-db", "serverName": "boutique-db-1" },
        }])
    );
}

#[test]
fn credentials_are_renewed_while_a_backup_is_written_or_read() {
    let cluster = |spec: Value, ready: &str| {
        let conditions = json!([{ "type": "Ready", "status": ready }]);
        object(json!({
            "metadata": { "name": "boutique-db" },
            "spec": spec,
            "status": { "readyInstances": 1, "conditions": conditions },
        }))
    };
    let by_engine = json!({ "backup": { "barmanObjectStore": {} } });
    let by_plugin = json!({ "plugins": [{ "name": PLUGIN }] });
    let restored = json!({ "externalClusters": [] });
    assert!(backup::needs_storage(&cluster(by_engine, "True")));
    assert!(backup::needs_storage(&cluster(by_plugin, "True")));
    assert!(backup::needs_storage(&cluster(restored.clone(), "False")));
    assert!(!backup::needs_storage(&cluster(restored, "True")));
    assert!(!backup::needs_storage(&cluster(json!({}), "False")));
}

#[test]
fn an_unreadable_answer_never_reaches_the_logs() {
    let error: SdkError<AssumeRoleError, &str> =
        SdkError::response_error("SecretAccessKey", "SecretAccessKey");
    assert!(!storage::describe(&error).contains("SecretAccessKey"));
}
