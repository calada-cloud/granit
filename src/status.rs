//! What granit reports back on a `Postgres`.

use k8s_openapi::{
    apimachinery::pkg::apis::meta::v1::{Condition, Time},
    jiff::Timestamp,
};
use kube::{Resource, ResourceExt};

use crate::{
    backup::State,
    cluster::{Observed, Refusal},
    contract::{Endpoint, Postgres, PostgresStatus},
    external::Reach,
    identity::Granted,
};

const PORT: i32 = 5432;

/// The status of `postgres`, once granit has acted or refused to.
///
/// `observed` is the cluster behind the database, when granit manages one.
pub fn build(
    postgres: &Postgres,
    observed: Option<&Observed>,
    refusal: Option<&Refusal>,
    now: Timestamp,
) -> PostgresStatus {
    let running = observed.is_some_and(Observed::is_ready);
    let mut conditions = Vec::new();
    let mut set = |kind: &str, status: bool, reason: &str, message: String| {
        conditions.push(condition(postgres, kind, status, reason, message, now));
    };

    // Ready is about the database, Accepted about the last request: a refused
    // change does not make a running database unreachable.
    match refusal {
        None => set(
            "Accepted",
            true,
            "Applied",
            "the request was applied".into(),
        ),
        Some(refusal) => set("Accepted", false, refusal.reason(), refusal.to_string()),
    }
    match (observed, refusal) {
        (Some(_), _) if running => set("Ready", true, "Running", "the database is running".into()),
        (None, Some(refusal)) => set("Ready", false, refusal.reason(), refusal.to_string()),
        (observed, _) => {
            let phase = observed.and_then(|observed| observed.phase.clone());
            let message = phase.unwrap_or_else(|| "waiting for the database to start".into());
            set("Ready", false, "Starting", message);
        }
    }

    if let Some(observed) = observed
        && postgres.spec.backup.enabled
    {
        let (reason, message) = backed_up(&observed.backups.state);
        let succeeded = observed.backups.state == State::Succeeded;
        set("BackedUp", succeeded, reason, message);
    }
    if let Some(observed) = observed
        && !postgres.spec.access.is_empty()
    {
        let (reason, message) = access_granted(&observed.access);
        let in_force = observed.access == Granted::InForce;
        set("AccessGranted", in_force, reason, message);
    }
    if let Some((reason, message)) = observed.and_then(|observed| reachable(&observed.reach)) {
        set("Reachable", reason == "Open", reason, message);
    }

    if observed.is_some_and(|observed| observed.outdated) {
        let seen = previous(postgres, "Ready").and_then(|ready| ready.observed_generation);
        if let Some(ready) = conditions.iter_mut().find(|c| c.type_ == "Ready") {
            ready.observed_generation = Some(seen.unwrap_or(0));
        }
    }

    PostgresStatus {
        observed_generation: postgres.meta().generation,
        conditions,
        endpoint: observed.map(|_| Endpoint {
            host: format!(
                "{}-rw.{}.svc",
                postgres.name_any(),
                postgres.namespace().unwrap_or_default()
            ),
            port: PORT,
        }),
        external_endpoint: observed.and_then(|observed| match &observed.reach {
            Reach::Open(host) => Some(Endpoint {
                host: host.clone(),
                port: PORT,
            }),
            _ => None,
        }),
        version: running.then(|| running_version(postgres, refusal)),
        ready_replicas: observed.map(|observed| observed.ready_instances.unwrap_or(0)),
        last_backup_at: last_backup_at(postgres, observed),
        usage: None,
    }
}

fn reachable(reach: &Reach) -> Option<(&'static str, String)> {
    Some(match reach {
        Reach::Disabled => return None,
        Reach::AccessNotInForce => (
            "AccessNotInForce",
            "the database opens from outside the platform once its access list is in force".into(),
        ),
        Reach::CertificatePending(message) => ("CertificatePending", message.clone()),
        Reach::Refused(message) => ("Refused", message.clone()),
        Reach::AddressPending => (
            "AddressPending",
            "waiting for the address of the database".into(),
        ),
        Reach::Open(host) => ("Open", format!("the database answers at {host}")),
    })
}

fn backed_up(state: &State) -> (&'static str, String) {
    match state {
        State::NotConfigured => (
            "NotConfigured",
            "granit has no backup storage: this database is NOT backed up".into(),
        ),
        State::PluginMissing => (
            "PluginNotInstalled",
            "the Barman Cloud plugin of CloudNativePG is not installed: install it to keep backups working".into(),
        ),
        State::StorageUnavailable => (
            "StorageUnavailable",
            "granit cannot open the backup storage: new backups will fail".into(),
        ),
        State::Refused(error) => (
            "ScheduleRefused",
            format!("CloudNativePG refused the backup schedule: {error}"),
        ),
        State::Waiting => ("Waiting", "the first backup has not finished yet".into()),
        State::Succeeded => ("Succeeded", "the last backup succeeded".into()),
        State::Failed(error) => (
            "Failed",
            format!("the last backup failed, the logs of the database say why. {error}"),
        ),
    }
}

fn access_granted(access: &Granted) -> (&'static str, String) {
    match access {
        Granted::NotConfigured => (
            "NotConfigured",
            "granit does not know the identity provider: these accesses have no effect".into(),
        ),
        Granted::VersionNotSupported => (
            "VersionNotSupported",
            "access by identity needs PostgreSQL 18: these accesses have no effect".into(),
        ),
        Granted::IssuerUnavailable => (
            "IssuerUnavailable",
            "granit has not been able to read the keys of the identity provider yet".into(),
        ),
        Granted::Unknown(names) => (
            "UnknownIdentity",
            format!(
                "these names cannot be an identity: {}. The others are in force",
                names.join(", ")
            ),
        ),
        Granted::Refused(error) => (
            "RefusedByEngine",
            format!("CloudNativePG refused the permissions: {error}"),
        ),
        Granted::Waiting => (
            "Waiting",
            "the database has not loaded the last access list yet".into(),
        ),
        Granted::InForce => (
            "InForce",
            "every copy of the database applies this access list".into(),
        ),
    }
}

fn last_backup_at(postgres: &Postgres, observed: Option<&Observed>) -> Option<Time> {
    let published = postgres
        .status
        .as_ref()
        .and_then(|status| status.last_backup_at.as_ref());
    let published = published.map(|time| time.0);
    observed?.backups.last_success.max(published).map(Time)
}

fn running_version(postgres: &Postgres, refusal: Option<&Refusal>) -> String {
    match refusal {
        Some(Refusal::UpgradeNotSupported { from, .. }) => from.clone(),
        _ => postgres.spec.version.clone(),
    }
}

fn previous<'a>(postgres: &'a Postgres, kind: &str) -> Option<&'a Condition> {
    let status = postgres.status.as_ref()?;
    status.conditions.iter().find(|c| c.type_ == kind)
}

fn condition(
    postgres: &Postgres,
    kind: &str,
    status: bool,
    reason: &str,
    message: String,
    now: Timestamp,
) -> Condition {
    let status = if status { "True" } else { "False" };
    let since = previous(postgres, kind)
        .filter(|previous| previous.status == status)
        .map(|previous| previous.last_transition_time.clone());
    Condition {
        type_: kind.into(),
        status: status.into(),
        reason: reason.into(),
        message,
        observed_generation: postgres.meta().generation,
        last_transition_time: since.unwrap_or(Time(now)),
    }
}
