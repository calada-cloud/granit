use granit::{
    cluster::{self, Observed},
    contract::Postgres,
    external::{self, Reach, Zone},
    identity::{self, Granted},
    realm::Issuer,
    status,
};
use k8s_openapi::jiff::Timestamp;
use kube::api::DynamicObject;
use serde_json::{Value, json};

const AUTHORITY: &str = include_str!("authority.pem");
const HOST: &str = "boutique-db.boutique.db.example.org";

fn postgres() -> Postgres {
    serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap()
}

fn zone() -> Zone {
    Zone::new("db.example.org", "public", AUTHORITY).unwrap()
}

fn running(spec: Value) -> DynamicObject {
    let mut cluster = DynamicObject::new("boutique-db", &cluster::resource());
    cluster.metadata.labels = Some([(cluster::VERSION.into(), "18".into())].into());
    cluster.data = json!({ "spec": spec });
    cluster
}

fn closed_to_passwords() -> Value {
    let issuer = Issuer::new("https://id.example.org/realms/calada", "granit").unwrap();
    identity::settings(&postgres(), None, &issuer, Some("{}")).unwrap()
}

#[test]
fn a_database_that_accepts_a_password_never_opens() {
    let with_password = running(json!({}));
    assert!(!external::may_open(&with_password, &Granted::InForce));
    let already_exposed = running(zone().settings(&postgres()));
    assert!(!external::may_open(&already_exposed, &Granted::InForce));
}

#[test]
fn a_database_opens_once_every_copy_refuses_passwords() {
    let cluster = running(closed_to_passwords());
    for access in [
        Granted::NotConfigured,
        Granted::VersionNotSupported,
        Granted::IssuerUnavailable,
        Granted::Refused(String::new()),
        Granted::Waiting,
    ] {
        assert!(!external::may_open(&cluster, &access), "{access:?}");
    }
    assert!(external::may_open(&cluster, &Granted::InForce));
    assert!(external::may_open(&cluster, &Granted::Unknown(vec![])));
}

#[test]
fn a_new_access_list_does_not_close_a_database_that_is_open() {
    let mut spec = closed_to_passwords();
    let exposed = zone().settings(&postgres());
    spec["managed"]["services"] = exposed["managed"]["services"].clone();
    assert!(external::may_open(&running(spec), &Granted::Waiting));
}

#[test]
fn the_certificate_names_only_the_outside_address() {
    let certificate = zone().certificate(&postgres(), &running(json!({})));
    assert_eq!(certificate["spec"]["dnsNames"], json!([HOST]));
    let settings = zone().settings(&postgres());
    assert_eq!(
        certificate["spec"]["secretName"],
        settings["certificates"]["serverTLSSecret"]
    );
}

#[test]
fn a_certificate_counts_once_it_is_issued_for_the_last_request() {
    let certificate = |status: &str, seen: i64| {
        let mut certificate = running(json!({}));
        certificate.metadata.generation = Some(2);
        certificate.data["status"]["conditions"] = json!([{
            "type": "Ready", "status": status, "observedGeneration": seen, "message": "no such issuer",
        }]);
        certificate
    };
    assert_eq!(external::is_issued(&certificate("True", 2)), Ok(()));
    assert!(external::is_issued(&certificate("True", 1)).is_err());
    assert_eq!(
        external::is_issued(&certificate("False", 2)),
        Err("no such issuer".into())
    );
    assert!(external::is_issued(&running(json!({}))).is_err());
}

#[test]
fn only_an_open_database_has_an_outside_address() {
    let report = |reach| {
        let observed = Observed {
            reach,
            ..Observed::default()
        };
        let status = status::build(&postgres(), Some(&observed), None, Timestamp::UNIX_EPOCH);
        let condition = status
            .conditions
            .into_iter()
            .find(|c| c.type_ == "Reachable");
        (
            status.external_endpoint.map(|endpoint| endpoint.host),
            condition.map(|condition| condition.status),
        )
    };
    assert_eq!(report(Reach::Disabled), (None, None));
    assert_eq!(
        report(Reach::AccessNotInForce),
        (None, Some("False".into()))
    );
    assert_eq!(report(Reach::AddressPending), (None, Some("False".into())));
    assert_eq!(
        report(Reach::Open(HOST.into())),
        (Some(HOST.into()), Some("True".into()))
    );
}

#[test]
fn unusable_settings_are_refused() {
    for domain in [
        "",
        ".example.org",
        "DB.example.org",
        "db_1.example.org",
        "db.example.org.",
    ] {
        assert!(Zone::new(domain, "public", AUTHORITY).is_err(), "{domain}");
    }
    assert!(Zone::new("db.example.org", "", AUTHORITY).is_err());
    assert!(Zone::new("db.example.org", "public", "").is_err());
}
