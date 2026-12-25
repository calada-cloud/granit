use k8s_openapi::jiff::Timestamp;
use kube::{Api, Client, ResourceExt, api::DynamicObject};
use serde_json::{Value, json};

use crate::{
    backup::{self, Success},
    cluster::{self, Refusal, VERSION},
    contract::{Postgres, RestoreFrom},
    deletion,
    storage::Location,
};

pub const RESTORED_FROM: &str = "calada.cloud/restored-from";

const SOURCE: &str = "source";

pub fn mark(source: &RestoreFrom) -> String {
    match &source.at {
        Some(at) => format!("{}@{}", source.name, at.0),
        None => source.name.clone(),
    }
}

pub fn choose(
    postgres: &Postgres,
    source: &RestoreFrom,
    cluster: Option<&DynamicObject>,
    backups: &[DynamicObject],
    folder: &str,
) -> Result<Success, Refusal> {
    let cluster = cluster
        .filter(|cluster| cluster::is_managed(cluster) && !deletion::is_erasing(cluster))
        .ok_or_else(|| Refusal::RestoreSourceNotFound(source.name.clone()))?;
    let from = cluster.labels().get(VERSION).cloned().unwrap_or_default();
    if from != postgres.spec.version {
        return Err(Refusal::RestoreVersionMismatch {
            from,
            to: postgres.spec.version.clone(),
        });
    }
    let limit = source.at.as_ref().map_or(Timestamp::MAX, |at| at.0);
    backup::successes(cluster, backups)
        .filter(|success| success.folder == folder && success.ended_at <= limit)
        .max_by_key(|success| success.ended_at)
        .ok_or_else(|| Refusal::NoBackupToRestore(mark(source)))
}

pub fn attach(desired: &mut Value, location: &Location, namespace: &str, chosen: &Success) {
    desired["spec"]["bootstrap"] = json!({
        "recovery": {
            "source": SOURCE,
            "database": "app",
            "owner": "app",
            "recoveryTarget": { "backupID": chosen.id, "targetImmediate": true },
        },
    });
    desired["spec"]["externalClusters"] = json!([{
        "name": SOURCE,
        "barmanObjectStore": backup::store(location, namespace, &chosen.archive),
    }]);
}

pub fn keep(desired: &mut Value, existing: &DynamicObject) {
    for field in ["bootstrap", "externalClusters"] {
        if let Some(value) = existing.data["spec"].get(field) {
            desired["spec"][field] = value.clone();
        }
    }
}

pub async fn find(
    client: &Client,
    postgres: &Postgres,
    source: &RestoreFrom,
    location: &Location,
) -> kube::Result<Result<Success, Refusal>> {
    let namespace = postgres.namespace().unwrap_or_default();
    let clusters =
        Api::<DynamicObject>::namespaced_with(client.clone(), &namespace, &cluster::resource());
    let cluster = clusters.get_opt(&source.name).await?;
    let backups = backup::list(client, &namespace).await?;
    let folder = location.project(&namespace);
    Ok(choose(
        postgres,
        source,
        cluster.as_ref(),
        &backups,
        &folder,
    ))
}
