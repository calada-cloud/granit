use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use futures::future::join_all;
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::{
    client::legacy::{Client as HttpClient, connect::HttpConnector},
    rt::TokioExecutor,
};
use k8s_openapi::{apimachinery::pkg::apis::meta::v1::Time, jiff::Timestamp};
use kube::{
    Api, Client,
    api::{ApiResource, DynamicObject, GroupVersionKind, ListParams},
};
use serde::Deserialize;
use tokio::time::timeout;
use tracing::debug;

use crate::{
    cluster::{CLUSTER, Observed},
    contract::Usage,
};

const EXPORTER_PORT: u16 = 9187;
const SOURCE_TIMEOUT: Duration = Duration::from_secs(2);
const EXPORTER_LIMIT: usize = 4 * 1024 * 1024;
const NANOCORES_PER_MILLICORE: u64 = 1_000_000;
const BYTES_PER_MEBIBYTE: u64 = 1024 * 1024;
const WARM_UP: Duration = Duration::from_secs(90);

#[derive(Clone, Debug, PartialEq)]
pub struct Compute {
    pub copy: String,
    pub nanocores: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub at: Timestamp,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Disk {
    pub copy: String,
    pub bytes: u64,
    pub at: Timestamp,
}

pub fn total(copies: &[String], compute: &[Compute], disks: &[Disk]) -> Option<Usage> {
    let compute: Option<Vec<_>> = copies
        .iter()
        .map(|copy| compute.iter().find(|measure| measure.copy == *copy))
        .collect();
    let disks: Option<Vec<_>> = copies
        .iter()
        .map(|copy| disks.iter().find(|measure| measure.copy == *copy))
        .collect();
    let compute = compute.unwrap_or_default();
    let disks = disks.unwrap_or_default();

    let nanocores = sum(compute.iter().map(|measure| measure.nanocores));
    let memory = sum(compute.iter().map(|measure| measure.memory_bytes));
    let storage = sum(disks.iter().map(|measure| Some(measure.bytes)));

    let compute_dates = compute
        .iter()
        .filter(|_| nanocores.is_some() || memory.is_some())
        .map(|measure| measure.at);
    let oldest = compute_dates
        .chain(disks.iter().map(|measure| measure.at))
        .min()?;
    Some(Usage {
        cpu: nanocores.map(|amount| format!("{}m", amount.div_ceil(NANOCORES_PER_MILLICORE))),
        memory: memory.map(mebibytes),
        storage: storage.map(mebibytes),
        measured_at: Time(Timestamp::from_second(oldest.as_second()).unwrap_or_default()),
    })
}

fn sum(mut amounts: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    let first = amounts.next()??;
    amounts.try_fold(first, |total, amount| total.checked_add(amount?))
}

fn mebibytes(bytes: u64) -> String {
    format!("{}Mi", bytes.div_ceil(BYTES_PER_MEBIBYTE))
}

#[derive(Deserialize)]
struct PodMetrics {
    timestamp: Time,
    containers: Vec<ContainerMetrics>,
}

#[derive(Deserialize)]
struct ContainerMetrics {
    usage: ContainerUsage,
}

#[derive(Deserialize)]
struct ContainerUsage {
    cpu: Option<String>,
    memory: Option<String>,
}

pub fn read_compute(pod: DynamicObject) -> Option<Compute> {
    let metrics: PodMetrics = serde_json::from_value(pod.data).ok()?;
    let containers = || metrics.containers.iter().map(|container| &container.usage);
    Some(Compute {
        copy: pod.metadata.name?,
        nanocores: sum(containers().map(|usage| nanocores(usage.cpu.as_deref()?))),
        memory_bytes: sum(containers().map(|usage| bytes(usage.memory.as_deref()?))),
        at: metrics.timestamp.0,
    })
}

fn nanocores(quantity: &str) -> Option<u64> {
    scaled(
        quantity,
        &[
            ("n", 1),
            ("u", 1_000),
            ("m", 1_000_000),
            ("", 1_000_000_000),
        ],
    )
}

fn bytes(quantity: &str) -> Option<u64> {
    scaled(
        quantity,
        &[
            ("Ki", 1 << 10),
            ("Mi", 1 << 20),
            ("Gi", 1 << 30),
            ("k", 1_000),
            ("M", 1_000_000),
            ("G", 1_000_000_000),
            ("", 1),
        ],
    )
}

fn scaled(quantity: &str, units: &[(&str, u64)]) -> Option<u64> {
    units.iter().find_map(|(unit, factor)| {
        let amount: u64 = quantity.strip_suffix(unit)?.parse().ok()?;
        amount.checked_mul(*factor)
    })
}

pub fn read_disk(exporter: &str) -> Option<u64> {
    let mut databases = None;
    let mut wal = None;
    for line in exporter.lines().filter(|line| !line.starts_with('#')) {
        let Some((series, value)) = line.rsplit_once(' ') else {
            continue;
        };
        if series == "cnpg_collector_last_collection_error" && value != "0" {
            return None;
        }
        if series.starts_with("cnpg_pg_database_size_bytes{") {
            databases = Some(databases.unwrap_or(0) + size(value)?);
        }
        if series == r#"cnpg_collector_pg_wal{value="size"}"# {
            wal = Some(size(value)?);
        }
    }
    databases?.checked_add(wal?)
}

fn size(value: &str) -> Option<u64> {
    let size: f64 = value.parse().ok()?;
    (size.is_finite() && size >= 0.0).then_some(size as u64)
}

#[derive(Debug)]
pub enum Measure {
    Done(Usage),
    NotNow,
    WarmingUp,
}

pub struct Meter {
    client: Client,
    http: HttpClient<HttpConnector, Empty<&'static [u8]>>,
    interval: Duration,
    measured: Mutex<HashMap<String, Instant>>,
    warming_up: Mutex<HashMap<String, Instant>>,
}

impl Meter {
    pub fn new(client: Client, interval: Duration) -> Self {
        Self {
            client,
            http: HttpClient::builder(TokioExecutor::new()).build_http(),
            interval,
            measured: Mutex::default(),
            warming_up: Mutex::default(),
        }
    }

    pub async fn measure(
        &self,
        uid: &str,
        namespace: &str,
        name: &str,
        observed: &Observed,
    ) -> Measure {
        if !observed.is_ready() || self.is_recent(uid) {
            return Measure::NotNow;
        }
        let (compute, disks) = futures::join!(self.compute(namespace, name), self.disks(observed));
        let usage = total(&observed.instance_names, &compute, &disks);
        if !usage.as_ref().is_some_and(Usage::is_complete) && self.is_warming_up(uid) {
            return Measure::WarmingUp;
        }
        let Some(usage) = usage else {
            return Measure::NotNow;
        };
        self.remember(uid);
        Measure::Done(usage)
    }

    fn is_warming_up(&self, uid: &str) -> bool {
        let mut warming_up = self
            .warming_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let since = warming_up.entry(uid.into()).or_insert_with(Instant::now);
        since.elapsed() < WARM_UP
    }

    fn is_recent(&self, uid: &str) -> bool {
        let measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        measured
            .get(uid)
            .is_some_and(|at| at.elapsed() < self.interval)
    }

    fn remember(&self, uid: &str) {
        let mut measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        measured.retain(|_, at| at.elapsed() < self.interval);
        measured.insert(uid.into(), Instant::now());
    }

    async fn compute(&self, namespace: &str, name: &str) -> Vec<Compute> {
        let kind = GroupVersionKind::gvk("metrics.k8s.io", "v1beta1", "PodMetrics");
        let resource = ApiResource::from_gvk_with_plural(&kind, "pods");
        let pods = Api::<DynamicObject>::namespaced_with(self.client.clone(), namespace, &resource);
        let copies = ListParams::default().labels(&format!("{CLUSTER}={name}"));
        match timeout(SOURCE_TIMEOUT, pods.list(&copies)).await {
            Ok(Ok(pods)) => pods.items.into_iter().filter_map(read_compute).collect(),
            Err(_) => {
                debug!(namespace, name, "the metrics API did not answer");
                Vec::new()
            }
            Ok(Err(error)) => {
                debug!(namespace, name, %error, "no pod metrics");
                Vec::new()
            }
        }
    }

    async fn disks(&self, observed: &Observed) -> Vec<Disk> {
        let copies = observed.instances_reported_state.iter();
        let disks = copies.map(|(copy, state)| async move {
            let ip = state.ip.as_deref()?.parse().ok()?;
            let bytes = timeout(SOURCE_TIMEOUT, self.disk(ip)).await.ok()??;
            Some(Disk {
                copy: copy.clone(),
                bytes,
                at: Timestamp::now(),
            })
        });
        join_all(disks).await.into_iter().flatten().collect()
    }

    async fn disk(&self, ip: IpAddr) -> Option<u64> {
        let address = SocketAddr::new(ip, EXPORTER_PORT);
        let uri = format!("http://{address}/metrics").parse().ok()?;
        let response = self.http.get(uri).await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let body = Limited::new(response.into_body(), EXPORTER_LIMIT);
        let body = body.collect().await.ok()?.to_bytes();
        read_disk(std::str::from_utf8(&body).ok()?)
    }
}
