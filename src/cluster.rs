//! From a `Postgres` to the CloudNativePG `Cluster` that runs it.

use std::collections::BTreeMap;

use kube::{
    ResourceExt,
    api::{ApiResource, DynamicObject, GroupVersionKind},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    backup::Report,
    contract::Postgres,
    deletion::{self, HIBERNATION},
    external::Reach,
    identity::Granted,
    restore::{self, RESTORED_FROM},
};

pub const MANAGED_BY: &str = "app.kubernetes.io/managed-by";
pub const MANAGER: &str = "granit";
pub const VERSION: &str = "calada.cloud/postgres-version";
pub const CLUSTER: &str = "cnpg.io/cluster";

/// Exact images, so that two installations of the same granit run the same
/// PostgreSQL. They come from the CloudNativePG catalog (system, trixie).
const IMAGES: [(&str, &str); 2] = [
    (
        "17",
        "ghcr.io/cloudnative-pg/postgresql:17.12-202612210809-system-trixie@sha256:9031753b7f53a7a5196ad877cf1f11daf13139a64e49244264c8ba032afede3c",
    ),
    (
        "18",
        "ghcr.io/cloudnative-pg/postgresql:18.7-202612210809-system-trixie@sha256:c3c5892ccc22ed7767e3ba27dedfe6befe460d4b2a8aaa4b0371c1041b2dc701",
    ),
];

/// Why granit leaves a request alone instead of acting on it.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Refusal {
    #[error("PostgreSQL {0} is not available in this version of granit")]
    VersionNotSupported(String),
    #[error("there is no database named {0} in this project to restore from, nothing was created")]
    RestoreSourceNotFound(String),
    #[error("no backup of {0} has succeeded in time, nothing was created")]
    NoBackupToRestore(String),
    #[error("a PostgreSQL {from} backup cannot become PostgreSQL {to}, nothing was created")]
    RestoreVersionMismatch { from: String, to: String },
    #[error("granit cannot open the backup storage, nothing was created")]
    RestoreStorageUnavailable,
    #[error("the Barman Cloud plugin of CloudNativePG is not installed, nothing was created")]
    RestorePluginMissing,
    #[error("another database left its data under this name, it was not overwritten")]
    RestoreWouldOverwrite,
    #[error(
        "moving from PostgreSQL {from} to {to} is not available yet, the database is unchanged"
    )]
    UpgradeNotSupported { from: String, to: String },
    #[error("a CloudNativePG cluster with this name exists and does not belong to granit")]
    NameTaken,
    #[error("a deleted database still has this name: recover it, or wait until its data is erased")]
    NameTakenByDeleted,
    #[error("CloudNativePG refused the request: {0}")]
    RefusedByEngine(String),
}

impl Refusal {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::VersionNotSupported(_) => "VersionNotSupported",
            Self::RestoreSourceNotFound(_) => "RestoreSourceNotFound",
            Self::NoBackupToRestore(_) => "NoBackupToRestore",
            Self::RestoreVersionMismatch { .. } => "RestoreVersionMismatch",
            Self::RestoreStorageUnavailable => "RestoreStorageUnavailable",
            Self::RestorePluginMissing => "RestorePluginMissing",
            Self::RestoreWouldOverwrite => "RestoreWouldOverwrite",
            Self::UpgradeNotSupported { .. } => "UpgradeNotSupported",
            Self::NameTaken | Self::NameTakenByDeleted => "NameTaken",
            Self::RefusedByEngine(_) => "RefusedByEngine",
        }
    }

    pub fn is_about_another_database(&self) -> bool {
        match self {
            Self::NameTaken
            | Self::NameTakenByDeleted
            | Self::RestoreSourceNotFound(_)
            | Self::NoBackupToRestore(_)
            | Self::RestoreVersionMismatch { .. }
            | Self::RestoreStorageUnavailable
            | Self::RestorePluginMissing
            | Self::RestoreWouldOverwrite => true,
            Self::VersionNotSupported(_)
            | Self::UpgradeNotSupported { .. }
            | Self::RefusedByEngine(_) => false,
        }
    }
}

pub fn resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        "postgresql.cnpg.io",
        "v1",
        "Cluster",
    ))
}

/// The cluster that `postgres` asks for, given the one that exists.
pub fn desired(postgres: &Postgres, existing: Option<&DynamicObject>) -> Result<Value, Refusal> {
    let spec = &postgres.spec;
    let image = IMAGES
        .iter()
        .find(|(version, _)| *version == spec.version)
        .map(|(_, image)| *image)
        .ok_or_else(|| Refusal::VersionNotSupported(spec.version.clone()))?;

    let mut restore = spec.restore_from.as_ref().map(restore::mark);
    if let Some(cluster) = existing {
        check_owner(postgres, cluster)?;
        restore = cluster.annotations().get(RESTORED_FROM).cloned();
        let running = cluster.labels().get(VERSION).cloned().unwrap_or_default();
        if running != spec.version {
            return Err(Refusal::UpgradeNotSupported {
                from: running,
                to: spec.version.clone(),
            });
        }
    }

    let reserved = json!({ "cpu": spec.resources.cpu, "memory": spec.resources.memory });
    // No owner reference on purpose: deleting a Postgres must never delete its
    // data before the deadline. See "Deleting a database" in the README.
    let mut desired = json!({
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "Cluster",
        "metadata": {
            "name": postgres.name_any(),
            "namespace": postgres.namespace(),
            "labels": { MANAGED_BY: MANAGER, VERSION: spec.version },
            "annotations": { HIBERNATION: "off" },
        },
        "spec": {
            "instances": spec.replicas,
            "imageName": image,
            "storage": { "size": spec.resources.storage },
            "resources": { "requests": reserved, "limits": reserved },
            // With a single copy, a disruption budget would block every node drain.
            "enablePDB": spec.replicas > 1,
            "enableSuperuserAccess": false,
        },
    });
    if let Some(restore) = restore {
        desired["metadata"]["annotations"][RESTORED_FROM] = json!(restore);
        if let Some(cluster) = existing {
            restore::keep(&mut desired, cluster);
        }
    }
    Ok(desired)
}

pub fn check_owner(postgres: &Postgres, cluster: &DynamicObject) -> Result<(), Refusal> {
    if !is_managed(cluster) {
        return Err(Refusal::NameTaken);
    }
    if deletion::is_erasing(cluster) {
        return Err(Refusal::NameTakenByDeleted);
    }
    // It could be the data of a deleted database with the same name, not
    // the copy that was asked for.
    let restore = postgres.spec.restore_from.as_ref().map(restore::mark);
    if restore.is_some() && restore.as_ref() != cluster.annotations().get(RESTORED_FROM) {
        return Err(Refusal::RestoreWouldOverwrite);
    }
    Ok(())
}

pub fn is_managed(cluster: &DynamicObject) -> bool {
    cluster.labels().get(MANAGED_BY).map(String::as_str) == Some(MANAGER)
}

/// The part of a cluster's status that granit reads.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct Observed {
    pub phase: Option<String>,
    pub ready_instances: Option<i32>,
    pub instance_names: Vec<String>,
    pub instances_reported_state: BTreeMap<String, ReportedInstance>,
    pub conditions: Vec<ObservedCondition>,
    #[serde(skip)]
    pub outdated: bool,
    #[serde(skip)]
    pub backups: Report,
    #[serde(skip)]
    pub access: Granted,
    #[serde(skip)]
    pub reach: Reach,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ReportedInstance {
    pub ip: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ObservedCondition {
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    #[serde(default)]
    pub reason: String,
    pub observed_generation: Option<i64>,
}

impl Observed {
    pub fn read(cluster: &DynamicObject) -> Self {
        let mut observed: Self = cluster
            .data
            .get("status")
            .and_then(|status| serde_json::from_value(status.clone()).ok())
            .unwrap_or_default();
        observed.outdated = observed
            .ready()
            .and_then(|ready| ready.observed_generation)
            .is_some_and(|seen| Some(seen) < cluster.metadata.generation);
        observed
    }

    pub fn is_ready(&self) -> bool {
        self.ready_instances.is_some_and(|ready| ready > 0)
            && self.ready().is_some_and(|ready| ready.status == "True")
    }

    fn ready(&self) -> Option<&ObservedCondition> {
        self.conditions
            .iter()
            .find(|condition| condition.kind == "Ready")
    }
}
