//! Keeps every `Postgres` in line with the cluster that runs it.

use std::sync::Arc;

use futures::{
    StreamExt,
    channel::mpsc,
    future::{join, try_join},
};
use k8s_openapi::jiff::Timestamp;
use kube::{
    Api, Client, ResourceExt,
    api::{DynamicObject, Patch, PatchParams},
    runtime::{
        controller::{self, Action, Controller},
        reflector::ObjectRef,
        watcher,
    },
};
use serde_json::json;
use tokio::time::interval;
use tracing::{info, warn};

use crate::{
    RESYNC, RETRY, STORAGE_RETRY,
    backup::{self, Access, Backups},
    cluster::{self, MANAGED_BY, MANAGER, Observed, Refusal},
    contract::{DeletedService, Postgres, PostgresStatus},
    deletion::{self, Deletions},
    exporter::Exporter,
    external::{External, Zone},
    identity::{Granted, Identity},
    realm::Realm,
    status,
    storage::Storage,
    usage::{Measure, Meter},
};

pub struct Operator {
    client: Client,
    meter: Meter,
    backups: Backups,
    deletions: Deletions,
    identity: Identity,
    external: External,
}

pub async fn run(client: Client) -> anyhow::Result<()> {
    let storage = Storage::from_env(client.clone())?;
    if storage.is_none() {
        warn!("no backup storage: databases are not backed up");
    }
    let realm = Realm::from_env()?;
    if realm.is_none() {
        warn!("no identity provider: databases are opened with a password");
    }
    let mut zone = Zone::from_env()?;
    if realm.is_none() && zone.take().is_some() {
        warn!("no identity provider: databases do not open from outside the cluster");
    }
    let exporter = Exporter::new();
    let databases = Api::<Postgres>::all(client.clone());
    let clusters = Api::<DynamicObject>::all_with(client.clone(), &cluster::resource());
    let managed = watcher::Config::default().labels(&format!("{MANAGED_BY}={MANAGER}"));

    let operator = Arc::new(Operator {
        meter: Meter::new(client.clone(), exporter.clone(), RESYNC),
        backups: Backups::new(client.clone(), storage),
        deletions: Deletions::new(client.clone()),
        identity: Identity::new(client.clone(), realm, exporter),
        external: External::new(client.clone(), zone),
        client,
    });
    let backups = Api::<DynamicObject>::all_with(operator.client.clone(), &backup::resource());

    let (keys_changed, new_keys) = mpsc::unbounded();

    info!("granit is watching");
    let services = Api::<DeletedService>::all(operator.client.clone());
    let controller = Controller::new(databases.clone(), watcher::Config::default())
        .watches_with(
            clusters.clone(),
            cluster::resource(),
            managed.clone(),
            |cluster| {
                let namespace = cluster.namespace()?;
                Some(ObjectRef::<Postgres>::new(&cluster.name_any()).within(&namespace))
            },
        )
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
        .watches(services.clone(), watcher::Config::default(), |service| {
            let namespace = service.namespace()?;
            let name = deletion::source_of(&service)?;
            Some(ObjectRef::<Postgres>::new(name).within(&namespace))
        })
        .reconcile_all_on(new_keys)
        .shutdown_on_signal()
        .run(reconcile, on_error, Arc::clone(&operator))
        .for_each(report);
    let deletions = Controller::new(services, watcher::Config::default())
        .watches_with(clusters, cluster::resource(), managed, |cluster| {
            deleted(&cluster)
        })
        .watches(databases, watcher::Config::default(), |postgres| {
            deleted(&postgres)
        })
        .shutdown_on_signal()
        .run(reconcile_deleted, on_error, Arc::clone(&operator))
        .for_each(report);
    tokio::select! {
        _ = join(controller, deletions) => {}
        _ = join(keep_backups_open(&operator.backups), operator.identity.follow_keys(keys_changed)) => {}
    }
    Ok(())
}

fn deleted(service: &impl ResourceExt) -> Option<ObjectRef<DeletedService>> {
    let name = deletion::name_of(&service.name_any());
    Some(ObjectRef::new(&name).within(&service.namespace()?))
}

async fn report<T>(result: Result<T, controller::Error<kube::Error, watcher::Error>>) {
    match result {
        Ok(_) | Err(controller::Error::ObjectNotFound(_)) => {}
        Err(error) => warn!(%error, "reconciliation failed"),
    }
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
        return operator
            .deletions
            .release(&postgres, &operator.backups)
            .await;
    }
    operator.deletions.guard(&postgres).await?;
    let name = postgres.name_any();
    let namespace = postgres.namespace().unwrap_or_default();
    let clusters = Api::<DynamicObject>::namespaced_with(
        operator.client.clone(),
        &namespace,
        &cluster::resource(),
    );

    let existing = clusters.get_opt(&name).await?;
    let mut desired = if operator.deletions.keeps_name_of(&postgres).await? {
        Err(Refusal::NameTakenByDeleted)
    } else {
        cluster::desired(&postgres, existing.as_ref())
    };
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
        _ => operator.backups.open(&postgres).await?,
    };
    let is_restoring = to_restore.is_some();
    let mut access_refused = None;
    let mut is_withdrawing = false;
    let existing = match existing {
        Some(cluster)
            if desired != Err(Refusal::NameTakenByDeleted)
                && cluster::check_owner(&postgres, &cluster).is_ok() =>
        {
            let cluster = operator.external.withdraw(cluster).await?;
            is_withdrawing = operator.identity.gives_passwords_back(&cluster)
                && !operator.external.is_withdrawn(&cluster).await?;
            if is_withdrawing {
                Some(cluster)
            } else {
                let (cluster, refused) = operator.identity.apply(&postgres, cluster).await?;
                access_refused = refused;
                Some(cluster)
            }
        }
        existing => existing,
    };
    let mut schedule_refused = None;
    let (current, refusal) = match desired {
        Ok(mut desired) => {
            operator
                .backups
                .prepare(&postgres, existing.as_ref(), access, &mut desired)
                .await?;
            match &existing {
                Some(cluster) => {
                    let backups = &operator.backups;
                    backups
                        .apply_store(&postgres, cluster, &desired["spec"])
                        .await?;
                }
                None => operator.identity.prepare(&postgres, &mut desired),
            }
            // Forced only on a cluster already known to be ours.
            let mut params = PatchParams::apply(MANAGER);
            params.force = existing.is_some();
            match clusters
                .patch(&name, &params, &Patch::Apply(&desired))
                .await
            {
                Ok(applied) => {
                    if existing.is_none() {
                        // Its owner has to exist first. The plugin waits for it.
                        let backups = &operator.backups;
                        backups
                            .apply_store(&postgres, &applied, &desired["spec"])
                            .await?;
                    }
                    schedule_refused = operator
                        .backups
                        .schedule(&postgres, &applied, access)
                        .await?;
                    let applied = if existing.is_none() {
                        operator.identity.apply(&postgres, applied).await?.0
                    } else {
                        applied
                    };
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
            let observed = Observed::read(cluster);
            let access = operator
                .identity
                .report(&postgres, cluster, &observed, access_refused);
            let (backups, access) = try_join(backups, access).await?;
            let reach = operator.external.open(&postgres, cluster, &access).await?;
            Some(Observed {
                backups,
                access,
                reach,
                ..observed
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
    if matches!(access, Access::Unavailable | Access::PluginMissing) || is_restoring {
        next = next.min(STORAGE_RETRY);
    }
    let is_waiting =
        |observed: Observed| observed.access == Granted::Waiting || observed.reach.is_pending();
    if is_withdrawing || observed.is_some_and(is_waiting) {
        next = next.min(RETRY);
    }
    Ok(Action::requeue(next))
}

async fn reconcile_deleted(
    service: Arc<DeletedService>,
    operator: Arc<Operator>,
) -> kube::Result<Action> {
    operator.deletions.follow(&service, &operator.backups).await
}

fn on_error<K>(_: Arc<K>, _: &kube::Error, _: Arc<Operator>) -> Action {
    Action::requeue(RETRY)
}
