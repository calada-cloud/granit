use std::env;

use anyhow::{Context, ensure};
use k8s_openapi::api::core::v1::{Secret, Service};
use kube::{
    Api, Client, ResourceExt,
    api::{ApiResource, DynamicObject, GroupVersionKind, Patch, PatchParams},
};
use reqwest::Certificate;
use serde_json::{Value, json};

use crate::{
    cluster::{self, CLUSTER, MANAGED_BY, MANAGER},
    contract::Postgres,
    identity::{self, Granted},
};

pub const AUTHORITY: &str = "granit-authority";
const FIELDS: &str = "granit-external";
const RELOAD: &str = "cnpg.io/reload";
const HOSTNAME: &str = "external-dns.alpha.kubernetes.io/hostname";

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Reach {
    #[default]
    Disabled,
    AccessNotInForce,
    CertificatePending(String),
    Refused(String),
    AddressPending,
    Open(String),
}

impl Reach {
    pub fn is_pending(&self) -> bool {
        matches!(self, Self::CertificatePending(_) | Self::AddressPending)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Zone {
    domain: String,
    issuer: String,
    authority: String,
}

impl Zone {
    pub fn new(domain: &str, issuer: &str, authority: &str) -> anyhow::Result<Self> {
        ensure!(
            domain.split('.').all(is_label),
            "EXTERNAL_DOMAIN has to be a domain name in lowercase"
        );
        ensure!(!issuer.is_empty(), "EXTERNAL_ISSUER is missing");
        let authorities = Certificate::from_pem_bundle(authority.as_bytes())
            .context("EXTERNAL_CA cannot be read")?;
        ensure!(!authorities.is_empty(), "EXTERNAL_CA has no certificate");
        Ok(Self {
            domain: domain.to_owned(),
            issuer: issuer.to_owned(),
            authority: authority.to_owned(),
        })
    }

    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let read = |name| env::var(name).unwrap_or_default();
        let domain = read("EXTERNAL_DOMAIN");
        if domain.is_empty() {
            return Ok(None);
        }
        Self::new(&domain, &read("EXTERNAL_ISSUER"), &read("EXTERNAL_CA")).map(Some)
    }

    pub fn host(&self, postgres: &Postgres) -> String {
        let namespace = postgres.namespace().unwrap_or_default();
        format!("{}.{namespace}.{}", postgres.name_any(), self.domain)
    }

    pub fn certificate(&self, postgres: &Postgres, cluster: &DynamicObject) -> Value {
        let name = postgres.name_any();
        json!({
            "apiVersion": "cert-manager.io/v1",
            "kind": "Certificate",
            "metadata": {
                "name": service_name(&name),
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
                "secretName": secret_name(&name),
                "secretTemplate": { "labels": { MANAGED_BY: MANAGER, RELOAD: "" } },
                "dnsNames": [self.host(postgres)],
                "usages": ["digital signature", "key encipherment", "server auth"],
                "issuerRef": {
                    "group": "cert-manager.io",
                    "kind": "ClusterIssuer",
                    "name": self.issuer,
                },
            },
        })
    }

    pub fn settings(&self, postgres: &Postgres) -> Value {
        let name = postgres.name_any();
        json!({
            "certificates": {
                "serverTLSSecret": secret_name(&name),
                "serverCASecret": AUTHORITY,
            },
            "managed": {
                "services": {
                    "additional": [{
                        "selectorType": "rw",
                        "serviceTemplate": {
                            "metadata": {
                                "name": service_name(&name),
                                "annotations": { HOSTNAME: self.host(postgres) },
                            },
                            "spec": { "type": "LoadBalancer" },
                        },
                    }],
                },
            },
        })
    }

    fn secret(&self) -> Value {
        json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": AUTHORITY,
                "labels": { MANAGED_BY: MANAGER, RELOAD: "" },
            },
            "stringData": { "ca.crt": self.authority },
        })
    }
}

fn is_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

fn service_name(database: &str) -> String {
    format!("{database}-external")
}

fn secret_name(database: &str) -> String {
    format!("{database}-external-tls")
}

pub fn is_exposed(cluster: &DynamicObject) -> bool {
    let services = cluster.data["spec"]["managed"]["services"]["additional"].as_array();
    let name = service_name(&cluster.name_any());
    services.is_some_and(|services| {
        services
            .iter()
            .any(|service| service["serviceTemplate"]["metadata"]["name"] == name)
    })
}

pub fn may_open(cluster: &DynamicObject, access: &Granted) -> bool {
    identity::is_closed_to_passwords(cluster)
        && (is_exposed(cluster) || matches!(access, Granted::InForce | Granted::Unknown(_)))
}

pub fn is_issued(certificate: &DynamicObject) -> Result<(), String> {
    let conditions = certificate.data["status"]["conditions"].as_array();
    let ready = conditions
        .into_iter()
        .flatten()
        .find(|condition| condition["type"] == "Ready");
    match ready {
        Some(ready)
            if ready["status"] == "True"
                && ready["observedGeneration"].as_i64() == certificate.metadata.generation =>
        {
            Ok(())
        }
        Some(ready) if ready["status"] != "True" => {
            Err(ready["message"].as_str().unwrap_or_default().to_owned())
        }
        _ => Err("waiting for cert-manager".to_owned()),
    }
}

fn is_served(cluster: &DynamicObject) -> bool {
    cluster.data["status"]["certificates"]["serverTLSSecret"] == secret_name(&cluster.name_any())
}

fn has_address(service: &Service) -> bool {
    let balancer = service
        .status
        .as_ref()
        .and_then(|s| s.load_balancer.as_ref());
    balancer
        .and_then(|balancer| balancer.ingress.as_ref())
        .is_some_and(|ingress| !ingress.is_empty())
}

fn certificate_resource() -> ApiResource {
    ApiResource::from_gvk(&GroupVersionKind::gvk(
        "cert-manager.io",
        "v1",
        "Certificate",
    ))
}

pub struct External {
    client: Client,
    zone: Option<Zone>,
}

impl External {
    pub fn new(client: Client, zone: Option<Zone>) -> Self {
        Self { client, zone }
    }

    pub async fn withdraw(&self, cluster: DynamicObject) -> kube::Result<DynamicObject> {
        if self.zone.is_some() || !is_exposed(&cluster) {
            return Ok(cluster);
        }
        self.configure(&cluster, json!({})).await
    }

    pub async fn is_withdrawn(&self, cluster: &DynamicObject) -> kube::Result<bool> {
        let service = self.service(cluster).await?;
        Ok(!is_exposed(cluster) && service.is_none())
    }

    pub async fn open(
        &self,
        postgres: &Postgres,
        cluster: &DynamicObject,
        access: &Granted,
    ) -> kube::Result<Reach> {
        let Some(zone) = &self.zone else {
            return Ok(Reach::Disabled);
        };
        if !may_open(cluster, access) {
            return Ok(Reach::AccessNotInForce);
        }
        match self.expose(zone, postgres, cluster).await {
            Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 404 | 422) => {
                Ok(Reach::Refused(error.message.clone()))
            }
            reach => reach,
        }
    }

    async fn expose(
        &self,
        zone: &Zone,
        postgres: &Postgres,
        cluster: &DynamicObject,
    ) -> kube::Result<Reach> {
        let namespace = cluster.namespace().unwrap_or_default();
        let apply = PatchParams::apply(MANAGER).force();
        let certificate = Api::<DynamicObject>::namespaced_with(
            self.client.clone(),
            &namespace,
            &certificate_resource(),
        )
        .patch(
            &service_name(&postgres.name_any()),
            &apply,
            &Patch::Apply(zone.certificate(postgres, cluster)),
        )
        .await?;
        if let Err(message) = is_issued(&certificate) {
            return Ok(Reach::CertificatePending(message));
        }
        Api::<Secret>::namespaced(self.client.clone(), &namespace)
            .patch(AUTHORITY, &apply, &Patch::Apply(zone.secret()))
            .await?;
        let cluster = self.configure(cluster, zone.settings(postgres)).await?;
        let service = self.service(&cluster).await?;
        Ok(
            if is_served(&cluster) && service.is_some_and(|service| has_address(&service)) {
                Reach::Open(zone.host(postgres))
            } else {
                Reach::AddressPending
            },
        )
    }

    async fn configure(&self, cluster: &DynamicObject, spec: Value) -> kube::Result<DynamicObject> {
        let namespace = cluster.namespace().unwrap_or_default();
        let patch = json!({
            "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Cluster",
            "metadata": { "uid": cluster.uid() },
            "spec": spec,
        });
        Api::<DynamicObject>::namespaced_with(self.client.clone(), &namespace, &cluster::resource())
            .patch(
                &cluster.name_any(),
                &PatchParams::apply(FIELDS).force(),
                &Patch::Apply(patch),
            )
            .await
    }

    async fn service(&self, cluster: &DynamicObject) -> kube::Result<Option<Service>> {
        let name = cluster.name_any();
        let namespace = cluster.namespace().unwrap_or_default();
        let service = Api::<Service>::namespaced(self.client.clone(), &namespace)
            .get_opt(&service_name(&name))
            .await?;
        Ok(service.filter(|service| service.labels().get(CLUSTER) == Some(&name)))
    }
}
