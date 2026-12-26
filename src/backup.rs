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

pub const PLUGIN: &str = "barman-cloud.cloudnative-pg.io";

pub const ARCHIVE: &str = "calada.cloud/backup-archive";
pub const CREDENTIALS: &str = "calada.cloud/backup-credentials";

#[derive(Clone, Debug, Default, PartialEq)]
pub enum State {
    #[default]
    NotConfigured,
    PluginMissing,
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
    PluginMissing,
    Unavailable,
    Open,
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

pub fn store_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        "barmancloud.cnpg.io",
        "v1",
        "ObjectStore",
    ))
}

pub fn cluster_of(backup: &DynamicObject) -> Option<&str> {
    backup.data.pointer("/spec/cluster/name")?.as_str()
}

/// Before 1.32, CloudNativePG could write the backups itself.
fn is_archived_by_engine(cluster: &DynamicObject) -> bool {
    cluster
        .data
        .pointer("/spec/backup/barmanObjectStore")
        .is_some()
}

fn is_archived_by_plugin(spec: &Value) -> bool {
    let plugins = spec["plugins"].as_array();
    plugins.is_some_and(|plugins| plugins.iter().any(|plugin| plugin["name"] == PLUGIN))
}

pub fn is_archived(cluster: &DynamicObject) -> bool {
    is_archived_by_engine(cluster) || is_archived_by_plugin(&cluster.data["spec"])
}

pub fn needs_store(spec: &Value) -> bool {
    let sources = spec["externalClusters"].as_array();
    let is_read = |source: &Value| source["plugin"]["name"] == PLUGIN;
    is_archived_by_plugin(spec) || sources.is_some_and(|sources| sources.iter().any(is_read))
}

pub fn archive_of(postgres: &Postgres, existing: Option<&DynamicObject>, now: Timestamp) -> String {
    existing
        .and_then(|cluster| cluster.annotations().get(ARCHIVE).cloned())
        .unwrap_or_else(|| format!("{}-{}", postgres.name_any(), now.as_second()))
}

pub fn needs_storage(cluster: &DynamicObject) -> bool {
    let reads_a_backup = cluster.data.pointer("/spec/externalClusters").is_some();
    !deletion::is_stopped(cluster)
        && (is_archived(cluster) || (reads_a_backup && !Observed::read(cluster).is_ready()))
}

pub fn is_restoring(cluster: &DynamicObject, archive: &str) -> bool {
    let sources = cluster.data["spec"]["externalClusters"].as_array();
    let reads_it = |source: &Value| {
        source["plugin"]["parameters"]["serverName"] == archive
            || source["barmanObjectStore"]["serverName"] == archive
    };
    sources.is_some_and(|sources| sources.iter().any(reads_it))
        && !Observed::read(cluster).is_ready()
}

pub fn left_by(cluster: &DynamicObject, backups: &[DynamicObject]) -> Option<String> {
    let has_backups = is_archived(cluster) || of(cluster, backups).next().is_some();
    has_backups.then(|| cluster.annotations().get(ARCHIVE).cloned())?
}

pub fn store(postgres: &Postgres, cluster: &DynamicObject, location: &Location) -> Value {
    let key = |key: &str| json!({ "name": SECRET, "key": key });
    json!({
        "apiVersion": "barmancloud.cnpg.io/v1",
        "kind": "ObjectStore",
        "metadata": owned_by(postgres, cluster),
        "spec": {
            "retentionPolicy": format!("{}d", postgres.spec.backup.retention_days),
            "configuration": {
                "destinationPath": location.project(&postgres.namespace().unwrap_or_default()),
                "endpointURL": location.endpoint,
                "s3Credentials": {
                    "accessKeyId": key(ACCESS_KEY_ID),
                    "secretAccessKey": key(SECRET_ACCESS_KEY),
                    "sessionToken": key(SESSION_TOKEN),
                    "region": key(REGION),
                },
                "wal": { "compression": "gzip" },
                "data": { "compression": "gzip" },
            },
            "instanceSidecarConfiguration": {
                "resources": { "requests": { "cpu": "10m", "memory": "128Mi" } },
            },
        },
    })
}

pub fn parameters(store: &str, archive: &str) -> Value {
    json!({ "barmanObjectName": store, "serverName": archive })
}

pub fn attach(cluster: &mut Value, postgres: &Postgres, archive: &str) {
    cluster["spec"]["plugins"] = json!([{
        "name": PLUGIN,
        "isWALArchiver": true,
        "parameters": parameters(&postgres.name_any(), archive),
    }]);
}

fn keep(desired: &mut Value, existing: &DynamicObject) {
    desired["spec"]["backup"] = existing.data["spec"]["backup"].clone();
    if let Some(issued_at) = existing.annotations().get(CREDENTIALS) {
        desired["metadata"]["annotations"][CREDENTIALS] = json!(issued_at);
    }
}

fn owned_by(postgres: &Postgres, cluster: &DynamicObject) -> Value {
    json!({
        "name": postgres.name_any(),
        "namespace": postgres.namespace(),
        "labels": { MANAGED_BY: MANAGER },
        "ownerReferences": [{
            "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Cluster",
            "name": cluster.name_any(),
            "uid": cluster.uid(),
        }],
    })
}

pub fn schedule(postgres: &Postgres, cluster: &DynamicObject, access: Access) -> Value {
    json!({
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "ScheduledBackup",
        "metadata": owned_by(postgres, cluster),
        "spec": {
            "cluster": { "name": cluster.name_any() },
            "method": "plugin",
            "pluginConfiguration": { "name": PLUGIN },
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
    method: String,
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
    /// Only told by the backups that CloudNativePG wrote itself.
    pub folder: Option<String>,
    pub ended_at: Timestamp,
}

pub fn successes<'a>(
    cluster: &'a DynamicObject,
    backups: &'a [DynamicObject],
) -> impl Iterator<Item = Success> + 'a {
    of(cluster, backups).filter_map(|backup| {
        let status = read(backup);
        (status.phase == "completed").then_some(())?;
        let (archive, folder) = if status.method == "plugin" {
            (cluster.annotations().get(ARCHIVE)?.clone(), None)
        } else {
            (status.server_name, Some(status.destination_path))
        };
        Some(Success {
            id: status.backup_id,
            archive,
            folder,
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

/// The end of the oldest backup that the storage still has.
pub fn oldest(store: &DynamicObject, archive: &str) -> Option<Timestamp> {
    let windows = &store.data["status"]["serverRecoveryWindow"];
    let first = &windows[archive]["firstRecoverabilityPoint"];
    first.as_str()?.parse().ok()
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

    pub async fn open(&self, postgres: &Postgres) -> kube::Result<Access> {
        if !postgres.spec.backup.enabled {
            return Ok(Access::Disabled);
        }
        let Some(storage) = &self.storage else {
            return Ok(Access::NotConfigured);
        };
        let namespace = postgres.namespace().unwrap_or_default();
        if !self.has_plugin(&namespace).await? {
            return Ok(Access::PluginMissing);
        }
        Ok(match storage.open(&namespace).await {
            Some(_) => Access::Open,
            None => Access::Unavailable,
        })
    }

    async fn has_plugin(&self, namespace: &str) -> kube::Result<bool> {
        let any = ListParams::default().limit(1);
        match self.stores(namespace).list(&any).await {
            Ok(_) => Ok(true),
            Err(kube::Error::Api(error)) if error.code == 404 => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn stores(&self, namespace: &str) -> Api<DynamicObject> {
        Api::namespaced_with(self.client.clone(), namespace, &store_resource())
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
        if !self.has_plugin(&namespace).await? {
            return Ok(Some(Refusal::RestorePluginMissing));
        }
        let chosen = restore::find(&self.client, postgres, source, &storage.location).await?;
        let chosen = match chosen {
            Ok(chosen) => chosen,
            Err(refusal) => return Ok(Some(refusal)),
        };
        if storage.open(&namespace).await.is_none() {
            return Ok(Some(Refusal::RestoreStorageUnavailable));
        }
        restore::attach(desired, &postgres.name_any(), &chosen);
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
        match archived {
            Some(cluster) if access == Access::PluginMissing && is_archived_by_engine(cluster) => {
                keep(desired, cluster);
            }
            None if access != Access::Open => {}
            _ => attach(desired, postgres, &archive),
        }
        Ok(())
    }

    pub async fn apply_store(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        spec: &Value,
    ) -> kube::Result<()> {
        let Some(storage) = self.storage.as_ref().filter(|_| needs_store(spec)) else {
            return Ok(());
        };
        let applied = self
            .stores(&postgres.namespace().unwrap_or_default())
            .patch(
                &postgres.name_any(),
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(store(postgres, cluster, &storage.location)),
            )
            .await;
        match applied {
            Err(kube::Error::Api(error)) if error.code == 404 => Ok(()),
            result => result.map(drop),
        }
    }

    pub async fn schedule(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        access: Access,
    ) -> kube::Result<Option<String>> {
        if access != Access::Open {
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
            (Access::PluginMissing, _) => State::PluginMissing,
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
        // The plugin reads the Secret each time, CloudNativePG only when the cluster changes.
        for cluster in clusters.iter().filter(|c| is_archived_by_engine(c)) {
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
