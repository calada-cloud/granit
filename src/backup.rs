use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use futures::future::join_all;
use k8s_openapi::{apimachinery::pkg::apis::meta::v1::Time, jiff::Timestamp};
use kube::{
    Api, Client, ResourceExt,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams, Patch, PatchParams},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal},
    contract::{Postgres, RestoreFrom},
    deletion, restore,
    storage::{ACCESS_KEY_ID, Location, REGION, SECRET, SECRET_ACCESS_KEY, SESSION_TOKEN, Storage},
};

pub const ARCHIVE: &str = "calada.cloud/backup-archive";
pub const CREDENTIALS: &str = "calada.cloud/backup-credentials";

#[derive(Clone, Debug, Default, PartialEq)]
pub enum State {
    #[default]
    NotConfigured,
    StorageUnavailable,
    Refused(String),
    Waiting,
    Succeeded,
    Failed(String),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Access {
    Disabled,
    NotConfigured,
    Unavailable,
    Open(i64),
}

impl Access {
    fn is_off(self) -> bool {
        matches!(self, Self::Disabled | Self::NotConfigured)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Report {
    pub state: State,
    pub last_success: Option<Timestamp>,
}

pub fn resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk("postgresql.cnpg.io", "v1", "Backup"))
}

fn schedule_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        "postgresql.cnpg.io",
        "v1",
        "ScheduledBackup",
    ))
}

pub fn cluster_of(backup: &DynamicObject) -> Option<&str> {
    backup.data.pointer("/spec/cluster/name")?.as_str()
}

pub fn is_archived(cluster: &DynamicObject) -> bool {
    cluster
        .data
        .pointer("/spec/backup/barmanObjectStore")
        .is_some()
}

pub fn archive_of(postgres: &Postgres, existing: Option<&DynamicObject>, now: Timestamp) -> String {
    existing
        .and_then(|cluster| cluster.annotations().get(ARCHIVE).cloned())
        .unwrap_or_else(|| format!("{}-{}", postgres.name_any(), now.as_second()))
}

pub fn credentials(access: Access, existing: Option<&DynamicObject>) -> Option<String> {
    match access {
        Access::Open(issued_at) => Some(issued_at.to_string()),
        _ => existing?.annotations().get(CREDENTIALS).cloned(),
    }
}

pub fn needs_storage(cluster: &DynamicObject) -> bool {
    let reads_a_backup = cluster.data.pointer("/spec/externalClusters").is_some();
    !deletion::is_stopped(cluster)
        && (is_archived(cluster) || (reads_a_backup && !Observed::read(cluster).is_ready()))
}

pub fn is_restoring(cluster: &DynamicObject, archive: &str) -> bool {
    let sources = cluster.data["spec"]["externalClusters"].as_array();
    let reads_it = |source: &Value| source["barmanObjectStore"]["serverName"] == archive;
    sources.is_some_and(|sources| sources.iter().any(reads_it))
        && !Observed::read(cluster).is_ready()
}

pub fn left_by(cluster: &DynamicObject, backups: &[DynamicObject]) -> Option<String> {
    let has_backups = is_archived(cluster) || of(cluster, backups).next().is_some();
    has_backups.then(|| cluster.annotations().get(ARCHIVE).cloned())?
}

pub fn store(location: &Location, namespace: &str, archive: &str) -> Value {
    let key = |key: &str| json!({ "name": SECRET, "key": key });
    json!({
        "destinationPath": location.project(namespace),
        "endpointURL": location.endpoint,
        "serverName": archive,
        "s3Credentials": {
            "accessKeyId": key(ACCESS_KEY_ID),
            "secretAccessKey": key(SECRET_ACCESS_KEY),
            "sessionToken": key(SESSION_TOKEN),
            "region": key(REGION),
        },
        "wal": { "compression": "gzip" },
        "data": { "compression": "gzip" },
    })
}

pub fn attach(cluster: &mut Value, postgres: &Postgres, location: &Location, archive: &str) {
    let namespace = postgres.namespace().unwrap_or_default();
    cluster["spec"]["backup"] = json!({
        "retentionPolicy": format!("{}d", postgres.spec.backup.retention_days),
        "barmanObjectStore": store(location, &namespace, archive),
    });
}

pub fn schedule(postgres: &Postgres, cluster: &DynamicObject, access: Access) -> Value {
    json!({
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "ScheduledBackup",
        "metadata": {
            "name": postgres.name_any(),
            "namespace": postgres.namespace(),
            "labels": { MANAGED_BY: MANAGER },
            "ownerReferences": [{
                "apiVersion": "postgresql.cnpg.io/v1",
                "kind": "Cluster",
                "name": cluster.name_any(),
                "uid": cluster.uid(),
            }],
        },
        "spec": {
            "cluster": { "name": cluster.name_any() },
            "method": "barmanObjectStore",
            "schedule": format!("0 {}", postgres.spec.backup.schedule),
            "immediate": true,
            "suspend": access.is_off(),
            "backupOwnerReference": "cluster",
        },
    })
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct BackupStatus {
    phase: String,
    error: Option<String>,
    stopped_at: Option<Time>,
    backup_id: String,
    server_name: String,
    destination_path: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Success {
    pub id: String,
    pub archive: String,
    pub folder: String,
    pub ended_at: Timestamp,
}

pub fn successes<'a>(
    cluster: &'a DynamicObject,
    backups: &'a [DynamicObject],
) -> impl Iterator<Item = Success> + 'a {
    of(cluster, backups).filter_map(|backup| {
        let status = read(backup);
        (status.phase == "completed").then_some(())?;
        Some(Success {
            id: status.backup_id,
            archive: status.server_name,
            folder: status.destination_path,
            ended_at: status.stopped_at?.0,
        })
    })
}

fn of<'a>(
    cluster: &'a DynamicObject,
    backups: &'a [DynamicObject],
) -> impl Iterator<Item = &'a DynamicObject> {
    backups.iter().filter(|backup| {
        cluster_of(backup) == cluster.metadata.name.as_deref()
            && backup.creation_timestamp() >= cluster.creation_timestamp()
    })
}

pub fn report(cluster: &DynamicObject, objects: &[DynamicObject]) -> Report {
    let mut backups: Vec<_> = of(cluster, objects)
        .map(|backup| (backup.creation_timestamp(), backup.name_any(), read(backup)))
        .collect();
    backups.sort_by(|(left, ..), (right, ..)| right.cmp(left));

    let state = backups
        .iter()
        .find_map(|(_, name, backup)| match backup.phase.as_str() {
            "completed" => Some(State::Succeeded),
            "failed" | "walArchivingFailing" => {
                let error = backup.error.as_deref().unwrap_or("no reason was given");
                Some(State::Failed(format!("{name}: {error}")))
            }
            _ => None,
        });
    let last_success = successes(cluster, objects)
        .map(|success| success.ended_at)
        .max();
    Report {
        state: state.unwrap_or(State::Waiting),
        last_success,
    }
}

fn read(backup: &DynamicObject) -> BackupStatus {
    backup
        .data
        .get("status")
        .and_then(|status| serde_json::from_value(status.clone()).ok())
        .unwrap_or_default()
}

pub async fn list(client: &Client, namespace: &str) -> kube::Result<Vec<DynamicObject>> {
    let backups = Api::<DynamicObject>::namespaced_with(client.clone(), namespace, &resource());
    Ok(backups.list(&ListParams::default()).await?.items)
}

pub struct Backups {
    client: Client,
    storage: Option<Storage>,
}

impl Backups {
    pub fn new(client: Client, storage: Option<Storage>) -> Self {
        Self { client, storage }
    }

    pub async fn open(&self, postgres: &Postgres) -> Access {
        if !postgres.spec.backup.enabled {
            return Access::Disabled;
        }
        let Some(storage) = &self.storage else {
            return Access::NotConfigured;
        };
        let namespace = postgres.namespace().unwrap_or_default();
        match storage.open(&namespace).await {
            Some(issued_at) => Access::Open(issued_at),
            None => Access::Unavailable,
        }
    }

    pub async fn restore(
        &self,
        postgres: &Postgres,
        source: &RestoreFrom,
        desired: &mut Value,
    ) -> kube::Result<Option<Refusal>> {
        let namespace = postgres.namespace().unwrap_or_default();
        let Some(storage) = &self.storage else {
            return Ok(Some(Refusal::RestoreStorageUnavailable));
        };
        let chosen = restore::find(&self.client, postgres, source, &storage.location).await?;
        let chosen = match chosen {
            Ok(chosen) => chosen,
            Err(refusal) => return Ok(Some(refusal)),
        };
        if storage.open(&namespace).await.is_none() {
            return Ok(Some(Refusal::RestoreStorageUnavailable));
        }
        restore::attach(desired, &storage.location, &namespace, &chosen);
        Ok(None)
    }

    pub async fn prepare(
        &self,
        postgres: &Postgres,
        existing: Option<&DynamicObject>,
        access: Access,
        desired: &mut Value,
    ) -> kube::Result<()> {
        let archive = archive_of(postgres, existing, Timestamp::now());
        desired["metadata"]["annotations"][ARCHIVE] = json!(archive);
        let archived = existing.filter(|cluster| is_archived(cluster));
        if access.is_off() {
            if let Some(cluster) = archived {
                self.apply_schedule(postgres, cluster, access).await?;
            }
            return Ok(());
        }
        if let Some(storage) = &self.storage
            && (matches!(access, Access::Open(_)) || archived.is_some())
        {
            attach(desired, postgres, &storage.location, &archive);
            desired["metadata"]["annotations"][CREDENTIALS] = json!(credentials(access, existing));
        }
        Ok(())
    }

    pub async fn schedule(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        access: Access,
    ) -> kube::Result<Option<String>> {
        if !matches!(access, Access::Open(_)) {
            return Ok(None);
        }
        match self.apply_schedule(postgres, cluster, access).await {
            Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 422) => {
                Ok(Some(error.message.clone()))
            }
            result => result.map(|()| None),
        }
    }

    pub async fn report(
        &self,
        cluster: &DynamicObject,
        access: Access,
        refused: Option<String>,
    ) -> kube::Result<Report> {
        let namespace = cluster.namespace().unwrap_or_default();
        let backups = list(&self.client, &namespace).await?;
        let report = report(cluster, &backups);
        let state = match (access, refused) {
            (Access::NotConfigured, _) => State::NotConfigured,
            (Access::Unavailable, _) => State::StorageUnavailable,
            (_, Some(message)) => State::Refused(message),
            _ => report.state,
        };
        Ok(Report { state, ..report })
    }

    async fn apply_schedule(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        access: Access,
    ) -> kube::Result<()> {
        let namespace = postgres.namespace().unwrap_or_default();
        Api::<DynamicObject>::namespaced_with(
            self.client.clone(),
            &namespace,
            &schedule_resource(),
        )
        .patch(
            &postgres.name_any(),
            &PatchParams::apply(MANAGER).force(),
            &Patch::Apply(schedule(postgres, cluster, access)),
        )
        .await?;
        Ok(())
    }

    pub async fn suspend(&self, namespace: &str, name: &str) -> kube::Result<()> {
        let schedules = Api::<DynamicObject>::namespaced_with(
            self.client.clone(),
            namespace,
            &schedule_resource(),
        );
        let patch = Patch::Merge(json!({ "spec": { "suspend": true } }));
        match schedules.patch(name, &PatchParams::default(), &patch).await {
            Err(kube::Error::Api(error)) if error.code == 404 => Ok(()),
            result => result.map(drop),
        }
    }

    pub async fn erase(&self, namespace: &str, archive: &str) -> anyhow::Result<usize> {
        let storage = self.storage.as_ref().context("no backup storage")?;
        storage.erase(namespace, archive).await
    }

    pub async fn renew(&self) -> kube::Result<()> {
        let Some(storage) = &self.storage else {
            return Ok(());
        };
        let clusters = Api::<DynamicObject>::all_with(self.client.clone(), &cluster::resource());
        let managed = ListParams::default().labels(&format!("{MANAGED_BY}={MANAGER}"));
        let clusters = clusters.list(&managed).await?;
        let clusters: Vec<_> = clusters.items.into_iter().filter(needs_storage).collect();
        let projects: BTreeSet<_> = clusters.iter().filter_map(ResourceExt::namespace).collect();
        let renewals = projects.iter().map(|project| async {
            let issued_at = storage.open(project).await?.to_string();
            Some((project.as_str(), issued_at))
        });
        let renewed: BTreeMap<_, _> = join_all(renewals).await.into_iter().flatten().collect();
        for cluster in &clusters {
            let namespace = cluster.namespace().unwrap_or_default();
            let Some(issued_at) = renewed.get(namespace.as_str()) else {
                continue;
            };
            if cluster.annotations().get(CREDENTIALS) != Some(issued_at) {
                self.announce(cluster, &namespace, issued_at).await?;
            }
        }
        Ok(())
    }

    async fn announce(
        &self,
        cluster: &DynamicObject,
        namespace: &str,
        issued_at: &str,
    ) -> kube::Result<()> {
        let patch = json!({ "metadata": { "annotations": { CREDENTIALS: issued_at } } });
        Api::<DynamicObject>::namespaced_with(self.client.clone(), namespace, &cluster::resource())
            .patch(
                &cluster.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await?;
        Ok(())
    }
}
