use std::time::Duration;

use k8s_openapi::{
    apimachinery::pkg::apis::meta::v1::Time,
    jiff::{SignedDuration, Timestamp},
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{
        ApiResource, DeleteParams, DynamicObject, ListParams, Patch, PatchParams, PostParams,
        Preconditions,
    },
    core::Status,
    runtime::controller::Action,
};
use serde_json::{Value, json};
use tracing::{info, warn};

use crate::{
    RESYNC, RETRY, STORAGE_RETRY,
    backup::{self, ARCHIVE, Backups},
    cluster::{self, MANAGED_BY, MANAGER, Observed, ObservedCondition, VERSION},
    contract::{DeletedService, Deletion, Postgres},
};

pub const FINALIZER: &str = "calada.cloud/granit";
pub const ERASING: &str = "calada.cloud/erasing";
pub const RECOVERED_FROM: &str = "calada.cloud/recovered-from";
pub const HIBERNATION: &str = "cnpg.io/hibernation";

const KIND: &str = "Postgres";
const HOURS_PER_DAY: i64 = 24;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Step {
    Hold(Timestamp),
    Recover,
    Erase,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Erasure {
    Done,
    Pending,
    Blocked,
}

pub fn name_of(postgres: &str) -> String {
    format!("{}-{postgres}", KIND.to_lowercase())
}

pub fn source_of(service: &DeletedService) -> Option<&str> {
    let source = &service.spec.source;
    (source.kind == KIND).then_some(source.name.as_str())
}

pub fn is_erasing(cluster: &DynamicObject) -> bool {
    cluster.annotations().contains_key(ERASING)
}

fn is_asked_to_stop(cluster: &DynamicObject) -> bool {
    cluster.annotations().get(HIBERNATION).map(String::as_str) == Some("on")
}

pub fn is_stopped(cluster: &DynamicObject) -> bool {
    hibernation(cluster).is_some_and(|condition| condition.status == "True")
}

fn hibernation(cluster: &DynamicObject) -> Option<ObservedCondition> {
    let mut conditions = Observed::read(cluster).conditions.into_iter();
    conditions.find(|condition| condition.kind == HIBERNATION)
}

pub fn can_be_erased(cluster: &DynamicObject) -> bool {
    is_erasing(cluster)
        && hibernation(cluster).is_some_and(|condition| {
            condition.status == "True" || condition.reason == "WaitingForHealthy"
        })
}

pub fn is_archive_of(name: &str, archive: &str) -> bool {
    archive
        .strip_prefix(name)
        .and_then(|rest| rest.strip_prefix('-'))
        .is_some_and(|date| !date.is_empty() && date.bytes().all(|byte| byte.is_ascii_digit()))
}

pub fn erase_at(service: &DeletedService) -> serde_json::Result<Timestamp> {
    let deletion = service.spec.source.spec["deletion"].clone();
    let deletion: Deletion = serde_json::from_value(deletion)?;
    let retention = SignedDuration::from_hours(HOURS_PER_DAY * i64::from(deletion.retain_days));
    let deleted_at = service.spec.deleted_at.0;
    Ok(deleted_at.checked_add(retention).unwrap_or(Timestamp::MAX))
}

pub fn next(
    service: &DeletedService,
    cluster: Option<&DynamicObject>,
    now: Timestamp,
) -> serde_json::Result<Step> {
    let recoverable = cluster.is_some_and(|c| c.metadata.deletion_timestamp.is_none());
    let erase_at = erase_at(service)?;
    Ok(if cluster.is_some_and(is_erasing) {
        Step::Erase
    } else if service.spec.recover && recoverable {
        Step::Recover
    } else if now >= erase_at {
        Step::Erase
    } else {
        Step::Hold(erase_at)
    })
}

pub fn record(
    postgres: &DynamicObject,
    cluster: &DynamicObject,
    deleted_at: &Time,
    archive: Option<&str>,
) -> Value {
    let mut spec = postgres.data["spec"].clone();
    if let Some(spec) = spec.as_object_mut() {
        spec.remove("access");
    }
    if let Some(version) = cluster.labels().get(VERSION) {
        spec["version"] = json!(version);
    }
    let name = postgres.name_any();
    let mut service = json!({
        "apiVersion": DeletedService::api_version(&()),
        "kind": DeletedService::kind(&()),
        "metadata": {
            "name": name_of(&name),
            "namespace": postgres.namespace(),
            "labels": { MANAGED_BY: MANAGER },
        },
        "spec": {
            "deletedAt": deleted_at,
            "source": { "kind": KIND, "name": name, "spec": spec },
        },
    });
    if let Some(archive) = archive {
        service["metadata"]["annotations"] = json!({ ARCHIVE: archive });
    }
    service
}

pub fn recovered(service: &DeletedService) -> Value {
    json!({
        "apiVersion": Postgres::api_version(&()),
        "kind": KIND,
        "metadata": {
            "name": service.spec.source.name,
            "namespace": service.namespace(),
            "annotations": { RECOVERED_FROM: service.uid() },
            "finalizers": [FINALIZER],
        },
        "spec": service.spec.source.spec,
    })
}

pub fn is_recovery_of(postgres: &impl ResourceExt, service: &DeletedService) -> bool {
    let recovered_from = postgres.annotations().get(RECOVERED_FROM);
    service.spec.recover && recovered_from.is_some() && recovered_from == service.uid().as_ref()
}

fn is_namespace_terminating(status: &Status) -> bool {
    let causes = status.details.iter().flat_map(|details| &details.causes);
    causes
        .map(|cause| cause.reason.as_str())
        .any(|reason| reason == "NamespaceTerminating")
}

fn postgres_resource() -> ApiResource {
    ApiResource::erase::<Postgres>(&())
}

pub struct Deletions {
    client: Client,
}

impl Deletions {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn keeps_name_of(&self, postgres: &Postgres) -> kube::Result<bool> {
        let service = self
            .services(&postgres.namespace().unwrap_or_default())
            .get_opt(&name_of(&postgres.name_any()))
            .await?;
        Ok(service.is_some_and(|service| !is_recovery_of(postgres, &service)))
    }

    pub async fn guard(&self, postgres: &Postgres) -> kube::Result<()> {
        if postgres.finalizers().iter().any(|name| name == FINALIZER) {
            return Ok(());
        }
        let mut finalizers = postgres.finalizers().to_vec();
        finalizers.push(FINALIZER.into());
        self.set_finalizers(postgres, finalizers).await
    }

    pub async fn release(&self, seen: &Postgres, backups: &Backups) -> kube::Result<Action> {
        let name = seen.name_any();
        let namespace = seen.namespace().unwrap_or_default();
        let postgreses = self.dynamic(&namespace, &postgres_resource());
        let live = postgreses.get_opt(&name).await?;
        let Some(postgres) = live.filter(|live| live.uid() == seen.uid()) else {
            return Ok(Action::await_change());
        };
        let guarded = postgres.finalizers().iter().any(|name| name == FINALIZER);
        let Some(deleted_at) = postgres.metadata.deletion_timestamp.clone() else {
            return Ok(Action::requeue(RETRY));
        };
        if !guarded {
            return Ok(Action::await_change());
        }

        let service = self.services(&namespace).get_opt(&name_of(&name)).await?;
        if let Some(service) = service {
            if is_recovery_of(&postgres, &service) {
                return Ok(Action::requeue(RETRY));
            }
            return self.let_go(&postgres).await;
        }

        let cluster = self.cluster(&namespace, &name).await?;
        let mut committed = postgres.annotations().get(ERASING).cloned();
        if committed.is_none() {
            let owned = cluster
                .as_ref()
                .filter(|cluster| cluster::check_owner(seen, cluster).is_ok());
            let Some(cluster) = owned else {
                return self.let_go(&postgres).await;
            };
            let archive = backup::left_by(cluster, &backup::list(&self.client, &namespace).await?);
            if seen.spec.deletion.retain_days > 0 {
                let service = record(&postgres, cluster, &deleted_at, archive.as_deref());
                let resource = ApiResource::erase::<DeletedService>(&());
                match self.create(&namespace, &resource, service).await {
                    Err(kube::Error::Api(status)) if is_namespace_terminating(&status) => {
                        info!(namespace, name, "deleted with its namespace");
                    }
                    result => {
                        result?;
                        info!(namespace, name, "deleted, its data is kept");
                    }
                }
                return self.let_go(&postgres).await;
            }
            let archive = archive.unwrap_or_default();
            annotate(&postgreses, &postgres, ERASING, &archive).await?;
            committed = Some(archive);
        }
        let is_other = |c: &DynamicObject| !is_erasing(c) && cluster::check_owner(seen, c).is_err();
        if cluster.as_ref().is_some_and(is_other) {
            return self.let_go(&postgres).await;
        }

        let archive = committed.as_deref();
        match self
            .erase(&namespace, &name, cluster, archive, backups)
            .await?
        {
            Erasure::Done => {
                info!(namespace, name, "deleted, its data is erased");
                let live = postgreses.get(&name).await?;
                self.let_go(&live).await
            }
            Erasure::Pending => Ok(Action::requeue(RETRY)),
            Erasure::Blocked => Ok(Action::requeue(STORAGE_RETRY)),
        }
    }

    pub async fn follow(&self, seen: &DeletedService, backups: &Backups) -> kube::Result<Action> {
        let Some(name) = source_of(seen) else {
            return Ok(Action::await_change());
        };
        let namespace = seen.namespace().unwrap_or_default();
        let live = self.services(&namespace).get_opt(&seen.name_any()).await?;
        let Some(service) = live.filter(|live| live.uid() == seen.uid()) else {
            return Ok(Action::await_change());
        };
        let cluster = self.cluster(&namespace, name).await?;
        let step = match next(&service, cluster.as_ref(), Timestamp::now()) {
            Ok(step) => step,
            Err(error) => {
                warn!(namespace, name, %error, "no readable retention: the data is kept");
                return Ok(Action::requeue(RESYNC));
            }
        };
        match step {
            Step::Hold(erase_at) => {
                if let Some(cluster) = cluster.filter(|cluster| !is_asked_to_stop(cluster)) {
                    backups.suspend(&namespace, name).await?;
                    annotate(&self.clusters(&namespace), &cluster, HIBERNATION, "on").await?;
                    info!(namespace, name, %erase_at, "the database stops, its data is kept");
                }
                self.confirm(&service, erase_at).await?;
                let left = erase_at.duration_since(Timestamp::now()).unsigned_abs();
                Ok(Action::requeue(left.clamp(Duration::from_secs(1), RESYNC)))
            }
            Step::Recover => self.recover(&service).await,
            Step::Erase => {
                let archive = service.annotations().get(ARCHIVE).map(String::as_str);
                match self
                    .erase(&namespace, name, cluster, archive, backups)
                    .await?
                {
                    Erasure::Done => {
                        self.forget(&service).await?;
                        info!(namespace, name, "the retention is over, the data is erased");
                        Ok(Action::await_change())
                    }
                    Erasure::Pending => Ok(Action::requeue(RETRY)),
                    Erasure::Blocked => Ok(Action::requeue(STORAGE_RETRY)),
                }
            }
        }
    }

    async fn recover(&self, service: &DeletedService) -> kube::Result<Action> {
        let name = &service.spec.source.name;
        let namespace = service.namespace().unwrap_or_default();
        let postgreses = Api::<Postgres>::namespaced(self.client.clone(), &namespace);
        match postgreses.get_opt(name).await? {
            None => {
                self.create(&namespace, &postgres_resource(), recovered(service))
                    .await?;
            }
            Some(postgres) if is_recovery_of(&postgres, service) => {}
            Some(_) => {
                warn!(namespace, name, "another Postgres has the name to recover");
                return Ok(Action::requeue(RESYNC));
            }
        }
        self.forget(service).await?;
        info!(namespace, name, "recovered");
        Ok(Action::await_change())
    }

    async fn erase(
        &self,
        namespace: &str,
        name: &str,
        cluster: Option<DynamicObject>,
        archive: Option<&str>,
        backups: &Backups,
    ) -> kube::Result<Erasure> {
        if let Some(cluster) = cluster {
            let clusters = self.clusters(namespace);
            if cluster.metadata.deletion_timestamp.is_some() {
                return Ok(Erasure::Pending);
            }
            if !is_erasing(&cluster) {
                let patch = json!({
                    "metadata": {
                        "resourceVersion": cluster.resource_version(),
                        "annotations": { ERASING: "true", HIBERNATION: "on" },
                    },
                    "spec": { "backup": null, "plugins": null },
                });
                clusters
                    .patch(name, &PatchParams::default(), &Patch::Merge(patch))
                    .await?;
            } else if can_be_erased(&cluster) {
                clusters.delete(name, &exactly(&cluster)).await?;
                info!(namespace, name, "cluster deleted");
            }
            return Ok(Erasure::Pending);
        }
        let Some(archive) = archive.filter(|archive| is_archive_of(name, archive)) else {
            return Ok(Erasure::Done);
        };
        let managed = ListParams::default().labels(&format!("{MANAGED_BY}={MANAGER}"));
        let clusters = self.clusters(namespace).list(&managed).await?;
        if let Some(copy) = clusters.iter().find(|c| backup::is_restoring(c, archive)) {
            let copy = copy.name_any();
            warn!(namespace, name, copy, "backups are kept: a copy reads them");
            return Ok(Erasure::Blocked);
        }
        match backups.erase(namespace, archive).await {
            Ok(0) => Ok(Erasure::Done),
            Ok(count) => {
                info!(namespace, name, count, "backups erased");
                Ok(Erasure::Pending)
            }
            Err(error) => {
                warn!(namespace, name, error = %format!("{error:#}"), "backups were not erased");
                Ok(Erasure::Blocked)
            }
        }
    }

    async fn confirm(&self, service: &DeletedService, erase_at: Timestamp) -> kube::Result<()> {
        let erase_at = Some(Time(erase_at));
        let confirmed = service.status.as_ref().map(|status| &status.erase_at);
        if confirmed == Some(&erase_at) {
            return Ok(());
        }
        let patch = json!({
            "apiVersion": DeletedService::api_version(&()),
            "kind": DeletedService::kind(&()),
            "metadata": { "uid": service.uid() },
            "status": { "eraseAt": erase_at },
        });
        self.services(&service.namespace().unwrap_or_default())
            .patch_status(
                &service.name_any(),
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(patch),
            )
            .await?;
        Ok(())
    }

    async fn forget(&self, service: &DeletedService) -> kube::Result<()> {
        let only = DeleteParams::default().preconditions(Preconditions {
            uid: service.uid(),
            resource_version: None,
        });
        let services = self.services(&service.namespace().unwrap_or_default());
        match services.delete(&service.name_any(), &only).await {
            Err(kube::Error::Api(status)) if status.code == 404 => Ok(()),
            result => result.map(drop),
        }
    }

    async fn let_go(&self, postgres: &DynamicObject) -> kube::Result<Action> {
        let mut finalizers = postgres.finalizers().to_vec();
        finalizers.retain(|name| name != FINALIZER);
        self.set_finalizers(postgres, finalizers).await?;
        Ok(Action::await_change())
    }

    async fn set_finalizers(
        &self,
        postgres: &impl ResourceExt,
        finalizers: Vec<String>,
    ) -> kube::Result<()> {
        let patch = json!({ "metadata": {
            "resourceVersion": postgres.resource_version(),
            "finalizers": finalizers,
        } });
        let namespace = postgres.namespace().unwrap_or_default();
        self.dynamic(&namespace, &postgres_resource())
            .patch(
                &postgres.name_any(),
                &PatchParams::default(),
                &Patch::Merge(patch),
            )
            .await?;
        Ok(())
    }

    async fn create(
        &self,
        namespace: &str,
        resource: &ApiResource,
        object: Value,
    ) -> kube::Result<()> {
        let object: DynamicObject =
            serde_json::from_value(object).map_err(kube::Error::SerdeError)?;
        let params = PostParams {
            field_manager: Some(MANAGER.into()),
            ..PostParams::default()
        };
        self.dynamic(namespace, resource)
            .create(&params, &object)
            .await?;
        Ok(())
    }

    async fn cluster(&self, namespace: &str, name: &str) -> kube::Result<Option<DynamicObject>> {
        let cluster = self.clusters(namespace).get_opt(name).await?;
        Ok(cluster.filter(cluster::is_managed))
    }

    fn clusters(&self, namespace: &str) -> Api<DynamicObject> {
        self.dynamic(namespace, &cluster::resource())
    }

    fn services(&self, namespace: &str) -> Api<DeletedService> {
        Api::namespaced(self.client.clone(), namespace)
    }

    fn dynamic(&self, namespace: &str, resource: &ApiResource) -> Api<DynamicObject> {
        Api::namespaced_with(self.client.clone(), namespace, resource)
    }
}

async fn annotate(
    objects: &Api<DynamicObject>,
    object: &DynamicObject,
    key: &str,
    value: &str,
) -> kube::Result<()> {
    let patch = json!({ "metadata": {
        "resourceVersion": object.resource_version(),
        "annotations": { key: value },
    } });
    objects
        .patch(
            &object.name_any(),
            &PatchParams::default(),
            &Patch::Merge(patch),
        )
        .await?;
    Ok(())
}

fn exactly(object: &DynamicObject) -> DeleteParams {
    DeleteParams::default().preconditions(Preconditions {
        uid: object.uid(),
        resource_version: object.resource_version(),
    })
}
