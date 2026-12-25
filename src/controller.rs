//! Keeps every `Postgres` in line with the cluster that runs it.

use std::{sync::Arc, time::Duration};

use futures::StreamExt;
use k8s_openapi::jiff::Timestamp;
use kube::{
    Api, Client, ResourceExt,
    api::{DynamicObject, Patch, PatchParams},
    runtime::{
        controller::{Action, Controller},
        reflector::ObjectRef,
        watcher,
    },
};
use serde_json::json;
use tracing::{info, warn};

use crate::{
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal},
    contract::{Postgres, PostgresStatus},
    status,
    usage::{Measure, Meter},
};

const RESYNC: Duration = Duration::from_secs(300);
const RETRY: Duration = Duration::from_secs(10);

pub struct Operator {
    client: Client,
    meter: Meter,
}

pub async fn run(client: Client) -> anyhow::Result<()> {
    let databases = Api::<Postgres>::all(client.clone());
    let clusters = Api::<DynamicObject>::all_with(client.clone(), &cluster::resource());
    let managed = watcher::Config::default().labels(&format!("{MANAGED_BY}={MANAGER}"));

    let operator = Operator {
        meter: Meter::new(client.clone(), RESYNC),
        client,
    };

    info!("granit is watching");
    Controller::new(databases, watcher::Config::default())
        .watches_with(clusters, cluster::resource(), managed, |cluster| {
            let namespace = cluster.namespace()?;
            Some(ObjectRef::<Postgres>::new(&cluster.name_any()).within(&namespace))
        })
        .shutdown_on_signal()
        .run(reconcile, on_error, Arc::new(operator))
        .for_each(|result| async move {
            if let Err(error) = result {
                warn!(%error, "reconciliation failed");
            }
        })
        .await;
    Ok(())
}

pub async fn reconcile(postgres: Arc<Postgres>, operator: Arc<Operator>) -> kube::Result<Action> {
    if postgres.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let name = postgres.name_any();
    let namespace = postgres.namespace().unwrap_or_default();
    let clusters = Api::<DynamicObject>::namespaced_with(
        operator.client.clone(),
        &namespace,
        &cluster::resource(),
    );

    let existing = clusters.get_opt(&name).await?;
    let (current, refusal) = match cluster::desired(&postgres, existing.as_ref()) {
        Ok(desired) => {
            // Forced only on a cluster already known to be ours.
            let mut params = PatchParams::apply(MANAGER);
            params.force = existing.is_some();
            match clusters
                .patch(&name, &params, &Patch::Apply(&desired))
                .await
            {
                Ok(applied) => (Some(applied), None),
                Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 422) => (
                    existing,
                    Some(Refusal::RefusedByEngine(error.message.clone())),
                ),
                Err(error) => return Err(error),
            }
        }
        // The existing cluster, if any, is not the database that was asked for.
        Err(refusal @ (Refusal::NameTaken | Refusal::RestoreNotSupported(_))) => {
            (None, Some(refusal))
        }
        Err(refusal) => (existing, Some(refusal)),
    };

    let observed = current.as_ref().map(Observed::read);
    let now = Timestamp::from_second(Timestamp::now().as_second()).unwrap_or_default();
    let mut next = RESYNC;
    let usage = match &observed {
        Some(observed) => {
            let uid = postgres.uid().unwrap_or_default();
            let measured = operator.meter.measure(&uid, &namespace, &name, observed);
            let published = postgres
                .status
                .as_ref()
                .and_then(|status| status.usage.clone());
            match measured.await {
                Measure::Done(usage) => Some(usage),
                Measure::NotNow => published,
                Measure::WarmingUp => {
                    next = RETRY;
                    published
                }
            }
        }
        None => None,
    };
    let wanted = PostgresStatus {
        usage,
        ..status::build(&postgres, observed.as_ref(), refusal.as_ref(), now)
    };
    if postgres.status.as_ref() != Some(&wanted) {
        let patch = json!({
            "apiVersion": "calada.cloud/v1alpha1",
            "kind": "Postgres",
            "status": wanted,
        });
        Api::<Postgres>::namespaced(operator.client.clone(), &namespace)
            .patch_status(
                &name,
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(patch),
            )
            .await?;
        info!(namespace, name, "status updated");
    }
    Ok(Action::requeue(next))
}

fn on_error(_: Arc<Postgres>, _: &kube::Error, _: Arc<Operator>) -> Action {
    Action::requeue(RETRY)
}
