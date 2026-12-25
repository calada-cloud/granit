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
use tokio::time::interval;
use tracing::{info, warn};

use crate::{
    backup::{self, Access, Backups},
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal},
    contract::{Postgres, PostgresStatus},
    status,
    storage::Storage,
    usage::{Measure, Meter},
};

const RESYNC: Duration = Duration::from_secs(300);
const RETRY: Duration = Duration::from_secs(10);
const STORAGE_RETRY: Duration = Duration::from_secs(60);

pub struct Operator {
    client: Client,
    meter: Meter,
    backups: Backups,
}

pub async fn run(client: Client) -> anyhow::Result<()> {
    let storage = Storage::from_env(client.clone())?;
    if storage.is_none() {
        warn!("no backup storage: databases are not backed up");
    }
    let databases = Api::<Postgres>::all(client.clone());
    let clusters = Api::<DynamicObject>::all_with(client.clone(), &cluster::resource());
    let managed = watcher::Config::default().labels(&format!("{MANAGED_BY}={MANAGER}"));

    let operator = Arc::new(Operator {
        meter: Meter::new(client.clone(), RESYNC),
        backups: Backups::new(client.clone(), storage),
        client,
    });
    let backups = Api::<DynamicObject>::all_with(operator.client.clone(), &backup::resource());

    info!("granit is watching");
    let controller = Controller::new(databases, watcher::Config::default())
        .watches_with(clusters, cluster::resource(), managed, |cluster| {
            let namespace = cluster.namespace()?;
            Some(ObjectRef::<Postgres>::new(&cluster.name_any()).within(&namespace))
        })
        .watches_with(
            backups,
            backup::resource(),
            watcher::Config::default(),
            |backup| {
                let namespace = backup.namespace()?;
                let cluster = backup::cluster_of(&backup)?;
                Some(ObjectRef::<Postgres>::new(cluster).within(&namespace))
            },
        )
        .shutdown_on_signal()
        .run(reconcile, on_error, Arc::clone(&operator))
        .for_each(|result| async move {
            if let Err(error) = result {
                warn!(%error, "reconciliation failed");
            }
        });
    tokio::select! {
        () = controller => {}
        () = keep_backups_open(&operator.backups) => {}
    }
    Ok(())
}

async fn keep_backups_open(backups: &Backups) {
    let mut ticks = interval(RESYNC);
    loop {
        ticks.tick().await;
        if let Err(error) = backups.renew().await {
            warn!(%error, "backup credentials were not renewed");
        }
    }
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
    let mut desired = cluster::desired(&postgres, existing.as_ref());
    let source = postgres.spec.restore_from.as_ref();
    let to_restore = source.filter(|_| existing.is_none());
    if let (Ok(cluster), Some(source)) = (&mut desired, to_restore)
        && let Some(refusal) = operator.backups.restore(&postgres, source, cluster).await?
    {
        desired = Err(refusal);
    }
    let access = match &desired {
        Err(refusal) if refusal.is_about_another_database() => Access::Disabled,
        Err(_) if existing.is_none() => Access::Disabled,
        _ => operator.backups.open(&postgres).await,
    };
    let is_restoring = to_restore.is_some();
    let mut schedule_refused = None;
    let (current, refusal) = match desired {
        Ok(mut desired) => {
            operator
                .backups
                .prepare(&postgres, existing.as_ref(), access, &mut desired)
                .await?;
            // Forced only on a cluster already known to be ours.
            let mut params = PatchParams::apply(MANAGER);
            params.force = existing.is_some();
            match clusters
                .patch(&name, &params, &Patch::Apply(&desired))
                .await
            {
                Ok(applied) => {
                    schedule_refused = operator
                        .backups
                        .schedule(&postgres, &applied, access)
                        .await?;
                    (Some(applied), None)
                }
                Err(kube::Error::Api(error)) if matches!(error.code, 400 | 403 | 422) => (
                    existing,
                    Some(Refusal::RefusedByEngine(error.message.clone())),
                ),
                Err(error) => return Err(error),
            }
        }
        // The existing cluster, if any, is not the database that was asked for.
        Err(refusal) if refusal.is_about_another_database() => (None, Some(refusal)),
        Err(refusal) => (existing, Some(refusal)),
    };

    let observed = match &current {
        Some(cluster) => {
            let backups = operator.backups.report(cluster, access, schedule_refused);
            Some(Observed {
                backups: backups.await?,
                ..Observed::read(cluster)
            })
        }
        None => None,
    };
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
    if access == Access::Unavailable || is_restoring {
        next = next.min(STORAGE_RETRY);
    }
    Ok(Action::requeue(next))
}

fn on_error(_: Arc<Postgres>, _: &kube::Error, _: Arc<Operator>) -> Action {
    Action::requeue(RETRY)
}
