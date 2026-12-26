use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
};

use futures::{channel::mpsc::UnboundedSender, future::join_all};
use kube::{
    Api, Client, ResourceExt,
    api::{ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams},
};
use serde_json::{Value, json};
use tokio::time::sleep;
use tracing::{info, warn};

use crate::{
    RESYNC, RETRY,
    cluster::{self, MANAGED_BY, MANAGER, Observed, VERSION},
    contract::{Access, Postgres},
    exporter::Exporter,
    realm::{Issuer, Realm},
};

const MODULE: &str = "granit_oauth";
const MODULES: [(&str, &str); 1] = [(
    "18",
    "ghcr.io/calada-cloud/granit-oauth:6d3793e42dd14bca53218b5b3e4dccab8937139e@sha256:18dde0258f09d23eb5076562c9f68da1158c8a8515a6867a019e77cb4c243956",
)];
const FIELDS: &str = "granit-identity";
const NO_KEYS: &str = r#"{"keys":[]}"#;
const DATABASE: &str = "app";
const OWNER: &str = "app";
const READ: &str = "read";
const WRITE: &str = "write";
const NO_PASSWORDS: &str = "host all app,read,write all reject";
const KEYS: &str = "granit_oauth.keys";
const REVISION: &str = "granit_oauth.revision";

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Granted {
    #[default]
    NotConfigured,
    VersionNotSupported,
    IssuerUnavailable,
    Unknown(Vec<String>),
    Refused(String),
    Waiting,
    InForce,
}

fn module(version: &str) -> Option<&'static str> {
    MODULES
        .iter()
        .find(|(supported, _)| *supported == version)
        .map(|(_, image)| *image)
}

fn rule(access: &Access) -> Option<Value> {
    let role = match access.role.as_str() {
        "read" => READ,
        "write" => WRITE,
        "admin" => OWNER,
        _ => return None,
    };
    let claim = match access.kind.as_str() {
        "User" | "Application" | "Agent" if is_account(&access.name) => "sub",
        "Group" if is_group(&access.name) => "groups",
        _ => return None,
    };
    Some(json!({ "role": role, "claim": claim, "value": access.name }))
}

fn rules(postgres: &Postgres) -> String {
    let rules: Vec<_> = postgres.spec.access.iter().filter_map(rule).collect();
    json!(rules).to_string()
}

fn is_account(name: &str) -> bool {
    name.len() == 36
        && name.bytes().enumerate().all(|(i, byte)| match i {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

fn is_group(name: &str) -> bool {
    name.strip_prefix('/').is_some_and(|path| {
        path.contains('/') && path.split('/').all(|segment| !segment.is_empty())
    })
}

pub fn unknown(postgres: &Postgres) -> Vec<String> {
    let access = postgres.spec.access.iter();
    access
        .filter(|access| rule(access).is_none())
        .map(|access| format!("{} {}", access.kind, access.name))
        .collect()
}

pub fn settings(
    postgres: &Postgres,
    existing: Option<&DynamicObject>,
    issuer: &Issuer,
    keys: Option<&str>,
) -> Option<Value> {
    let running = existing.map(|cluster| cluster.labels().get(VERSION).map(String::as_str));
    let image = module(running.unwrap_or(Some(&postgres.spec.version))?)?;
    let keys = match existing {
        Some(cluster) => keys.or(parameter(cluster, KEYS))?,
        None => keys.unwrap_or(NO_KEYS),
    };
    let mut hba = Vec::new();
    if !postgres.spec.access.is_empty() || existing.is_some_and(is_closed_to_passwords) {
        hba.push(format!(
            r#"hostssl {DATABASE} {OWNER},{READ},{WRITE} all oauth issuer="{}" scope="openid {}" delegate_ident_mapping=1"#,
            issuer.url(),
            issuer.audience(),
        ));
        hba.push(NO_PASSWORDS.to_owned());
    }
    let mut parameters = json!({
        "oauth_validator_libraries": MODULE,
        "granit_oauth.issuer": issuer.url(),
        "granit_oauth.audience": issuer.audience(),
        KEYS: keys,
        "granit_oauth.access": rules(postgres),
    });
    let revision = revision(&json!([postgres.metadata.generation, parameters, hba]));
    parameters[REVISION] = json!(revision.to_string());
    Some(json!({
        "postgresql": {
            "extensions": [{ "name": "granit-oauth", "image": { "reference": image } }],
            "shared_preload_libraries": [MODULE],
            "parameters": parameters,
            "pg_hba": hba,
        },
        "managed": {
            "roles": [
                role(READ, &["pg_read_all_data"]),
                role(WRITE, &["pg_read_all_data", "pg_write_all_data"]),
            ],
        },
    }))
}

pub fn is_closed_to_passwords(cluster: &DynamicObject) -> bool {
    let rules = cluster.data["spec"]["postgresql"]["pg_hba"].as_array();
    rules.is_some_and(|rules| rules.iter().any(|rule| rule == NO_PASSWORDS))
}

fn role(name: &str, groups: &[&str]) -> Value {
    json!({
        "name": name,
        "ensure": "present",
        "login": true,
        "disablePassword": true,
        "inRoles": groups,
    })
}

fn revision(settings: &Value) -> u32 {
    let settings = settings.to_string();
    let hash = settings.bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    (hash >> 1).max(1)
}

pub fn database(postgres: &Postgres, cluster: &DynamicObject) -> Value {
    let connect = [READ, WRITE].map(|role| json!({ "name": role, "type": "grant" }));
    json!({
        "apiVersion": "postgresql.cnpg.io/v1",
        "kind": "Database",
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
            "name": DATABASE,
            "owner": OWNER,
            "databaseReclaimPolicy": "retain",
            "permissions": { "connect": connect },
        },
    })
}

fn database_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        "postgresql.cnpg.io",
        "v1",
        "Database",
    ))
}

fn is_applied(database: &DynamicObject) -> bool {
    let status = &database.data["status"];
    status["applied"] == true
        && status["observedGeneration"].as_i64() == database.metadata.generation
}

fn has_roles(cluster: &DynamicObject) -> bool {
    let reconciled = &cluster.data["status"]["managedRolesStatus"]["byStatus"]["reconciled"];
    reconciled.as_array().is_some_and(|roles| {
        [READ, WRITE]
            .iter()
            .all(|role| roles.contains(&json!(role)))
    })
}

fn parameter<'a>(cluster: &'a DynamicObject, name: &str) -> Option<&'a str> {
    cluster.data["spec"]["postgresql"]["parameters"][name].as_str()
}

pub fn read_revision(exporter: &str) -> Option<u32> {
    let series = format!(r#"cnpg_pg_settings_setting{{name="{REVISION}"}} "#);
    let value: f64 = exporter
        .lines()
        .find_map(|line| line.strip_prefix(&series))?
        .parse()
        .ok()?;
    Some(value as u32)
}

pub struct Identity {
    client: Client,
    realm: Option<Realm>,
    exporter: Exporter,
    in_force: Mutex<HashMap<String, u32>>,
}

impl Identity {
    pub fn new(client: Client, realm: Option<Realm>, exporter: Exporter) -> Self {
        Self {
            client,
            realm,
            exporter,
            in_force: Mutex::default(),
        }
    }

    pub async fn follow_keys(&self, changed: UnboundedSender<()>) {
        let Some(realm) = &self.realm else {
            return;
        };
        loop {
            match realm.refresh().await {
                Ok(true) => {
                    info!("the keys of the identity provider changed");
                    if changed.unbounded_send(()).is_err() {
                        return;
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    warn!(error = %format!("{error:#}"), "the keys of the identity provider were not read");
                    sleep(RETRY).await;
                    continue;
                }
            }
            sleep(RESYNC).await;
        }
    }

    fn settings(&self, postgres: &Postgres, existing: Option<&DynamicObject>) -> Option<Value> {
        let realm = self.realm.as_ref()?;
        settings(postgres, existing, &realm.issuer, realm.keys().as_deref())
    }

    pub fn prepare(&self, postgres: &Postgres, desired: &mut Value) {
        if let Some(Value::Object(settings)) = self.settings(postgres, None)
            && let Some(spec) = desired["spec"].as_object_mut()
        {
            spec.extend(settings);
        }
    }

    pub fn gives_passwords_back(&self, cluster: &DynamicObject) -> bool {
        self.realm.is_none() && is_closed_to_passwords(cluster)
    }

    pub async fn apply(
        &self,
        postgres: &Postgres,
        cluster: DynamicObject,
    ) -> kube::Result<(DynamicObject, Option<String>)> {
        let settings = self.settings(postgres, Some(&cluster));
        let is_applied = cluster
            .managed_fields()
            .iter()
            .any(|entry| entry.manager.as_deref() == Some(FIELDS));
        if settings.is_none() && (self.realm.is_some() || !is_applied) {
            return Ok((cluster, None));
        }
        let patch = json!({
            "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Cluster",
            "metadata": { "uid": cluster.uid() },
            "spec": settings.unwrap_or_else(|| json!({})),
        });
        let namespace = postgres.namespace().unwrap_or_default();
        let applied = Api::<DynamicObject>::namespaced_with(
            self.client.clone(),
            &namespace,
            &cluster::resource(),
        )
        .patch(
            &cluster.name_any(),
            &PatchParams::apply(FIELDS).force(),
            &Patch::Apply(patch),
        )
        .await;
        match applied {
            Ok(applied) => Ok((applied, None)),
            Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 422) => {
                Ok((cluster, Some(error.message.clone())))
            }
            Err(error) => Err(error),
        }
    }

    pub async fn report(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        observed: &Observed,
        refused: Option<String>,
    ) -> kube::Result<Granted> {
        if self.realm.is_none() {
            return Ok(Granted::NotConfigured);
        }
        let running = cluster.labels().get(VERSION);
        if running.is_none_or(|version| module(version).is_none()) {
            return Ok(Granted::VersionNotSupported);
        }
        if let Some(message) = refused {
            return Ok(Granted::Refused(message));
        }
        let keys = parameter(cluster, KEYS);
        let Some(wanted) = parameter(cluster, REVISION).and_then(|value| value.parse().ok()) else {
            return Ok(Granted::IssuerUnavailable);
        };
        let database = match self.open_database(postgres, cluster).await {
            Ok(database) => database,
            Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 422) => {
                return Ok(Granted::Refused(error.message.clone()));
            }
            Err(error) => return Err(error),
        };
        if keys == Some(NO_KEYS) {
            return Ok(Granted::IssuerUnavailable);
        }
        if !has_roles(cluster)
            || !is_applied(&database)
            || !self.is_loaded(cluster, observed, wanted).await
        {
            return Ok(Granted::Waiting);
        }
        Ok(match unknown(postgres) {
            unknown if unknown.is_empty() => Granted::InForce,
            unknown => Granted::Unknown(unknown),
        })
    }

    async fn open_database(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
    ) -> kube::Result<DynamicObject> {
        let namespace = postgres.namespace().unwrap_or_default();
        Api::<DynamicObject>::namespaced_with(self.client.clone(), &namespace, &database_resource())
            .patch(
                &postgres.name_any(),
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(database(postgres, cluster)),
            )
            .await
    }

    async fn is_loaded(&self, cluster: &DynamicObject, observed: &Observed, wanted: u32) -> bool {
        let uid = cluster.uid().unwrap_or_default();
        let known = |in_force: &Mutex<HashMap<String, u32>>| {
            let in_force = in_force.lock().unwrap_or_else(PoisonError::into_inner);
            in_force.get(&uid) == Some(&wanted)
        };
        if known(&self.in_force) {
            return true;
        }
        let loaded = observed.instance_names.iter().map(|copy| async {
            let state = observed.instances_reported_state.get(copy)?;
            read_revision(&self.exporter.read(state.ip.as_deref()?).await?)
        });
        let loaded = join_all(loaded).await;
        let everywhere =
            !loaded.is_empty() && loaded.iter().all(|revision| *revision == Some(wanted));
        if everywhere {
            let mut in_force = self.in_force.lock().unwrap_or_else(PoisonError::into_inner);
            in_force.insert(uid, wanted);
        }
        everywhere
    }
}
