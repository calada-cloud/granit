//! The `Postgres` resource, as defined by the `contracts` repository.
//!
//! The CRD in `contract/postgres.yaml` is the reference. These types only read
//! and write what granit uses today.

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kube::CustomResource;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(CustomResource, Clone, Debug, Deserialize, Serialize)]
#[kube(
    group = "calada.cloud",
    version = "v1alpha1",
    kind = "Postgres",
    plural = "postgreses",
    namespaced,
    status = "PostgresStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct PostgresSpec {
    pub version: String,
    #[serde(default = "one")]
    pub replicas: i32,
    pub resources: Resources,
    #[serde(default)]
    pub backup: Backup,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_from: Option<RestoreFrom>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub access: Vec<Access>,
    #[serde(default)]
    pub deletion: Deletion,
}

fn one() -> i32 {
    1
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Resources {
    pub cpu: String,
    pub memory: String,
    pub storage: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Backup {
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default = "every_night")]
    pub schedule: String,
    #[serde(default = "two_weeks")]
    pub retention_days: u16,
}

fn every_night() -> String {
    "0 3 * * *".into()
}

fn two_weeks() -> u16 {
    14
}

fn yes() -> bool {
    true
}

impl Default for Backup {
    fn default() -> Self {
        Self {
            enabled: yes(),
            schedule: every_night(),
            retention_days: two_weeks(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RestoreFrom {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<Time>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Deletion {
    #[serde(default = "one_week")]
    pub retain_days: u16,
}

fn one_week() -> u16 {
    7
}

impl Default for Deletion {
    fn default() -> Self {
        Self {
            retain_days: one_week(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Access {
    pub kind: String,
    pub name: String,
    pub role: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PostgresStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<Endpoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_endpoint: Option<Endpoint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready_replicas: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_backup_at: Option<Time>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<String>,
    pub measured_at: Time,
}

impl Usage {
    pub fn is_complete(&self) -> bool {
        self.cpu.is_some() && self.memory.is_some() && self.storage.is_some()
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Endpoint {
    pub host: String,
    pub port: i32,
}

#[derive(CustomResource, Clone, Debug, Deserialize, Serialize)]
#[kube(
    group = "calada.cloud",
    version = "v1alpha1",
    kind = "DeletedService",
    plural = "deletedservices",
    namespaced,
    status = "DeletedServiceStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct DeletedServiceSpec {
    #[serde(default)]
    pub recover: bool,
    pub deleted_at: Time,
    pub source: Source,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Source {
    pub kind: String,
    pub name: String,
    pub spec: Value,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletedServiceStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub erase_at: Option<Time>,
}
