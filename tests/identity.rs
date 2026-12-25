use granit::{
    cluster::{self, Observed},
    contract::{Access, Postgres},
    identity::{self, Granted},
    realm::{self, Issuer},
    status,
};
use k8s_openapi::jiff::Timestamp;
use kube::api::DynamicObject;
use serde_json::{Value, json};

const LEA: &str = "01a2ab61-5748-787a-9830-0658b4b66348";

fn postgres(access: &[(&str, &str, &str)]) -> Postgres {
    let mut postgres: Postgres =
        serde_yaml_ng::from_str(include_str!("../examples/postgres.yaml")).unwrap();
    postgres.spec.access = access
        .iter()
        .map(|(kind, name, role)| Access {
            kind: (*kind).into(),
            name: (*name).into(),
            role: (*role).into(),
        })
        .collect();
    postgres
}

fn issuer() -> Issuer {
    Issuer::new("https://id.example.org/realms/calada", "granit").unwrap()
}

fn new(postgres: &Postgres, keys: &str) -> Value {
    identity::settings(postgres, None, &issuer(), Some(keys)).unwrap()
}

fn running(version: &str, spec: Value) -> DynamicObject {
    let mut cluster = DynamicObject::new("boutique-db", &cluster::resource());
    cluster.metadata.labels = Some([(cluster::VERSION.into(), version.into())].into());
    cluster.data = json!({ "spec": spec });
    cluster
}

fn parameter(settings: &Value, name: &str) -> String {
    let parameters = &settings["postgresql"]["parameters"];
    parameters[name].as_str().unwrap().into()
}

fn rules(access: &[(&str, &str, &str)]) -> Value {
    let settings = new(&postgres(access), "{}");
    serde_json::from_str(&parameter(&settings, "granit_oauth.access")).unwrap()
}

#[test]
fn every_kind_and_role_of_the_contract_becomes_a_rule() {
    assert_eq!(
        rules(&[
            ("User", LEA, "read"),
            ("Application", LEA, "write"),
            ("Agent", LEA, "write"),
            ("Group", "/example/web", "admin"),
        ]),
        json!([
            { "role": "read", "claim": "sub", "value": LEA },
            { "role": "write", "claim": "sub", "value": LEA },
            { "role": "write", "claim": "sub", "value": LEA },
            { "role": "app", "claim": "groups", "value": "/example/web" },
        ])
    );
}

#[test]
fn a_name_that_cannot_be_an_identity_opens_nothing_and_is_reported() {
    let access = [
        ("User", "lea.martin@example.org", "read"),
        ("Application", "boutique-api", "write"),
        ("User", "01A2AB61-5748-787A-9830-0658B4B66348", "read"),
        ("Group", "web", "admin"),
        ("Group", "/web", "admin"),
        ("Group", "/example//web", "admin"),
        ("Group", LEA, "admin"),
        ("User", "/example/web", "admin"),
        ("Robot", LEA, "read"),
        ("User", LEA, "owner"),
    ];
    assert_eq!(rules(&access), json!([]));
    assert_eq!(identity::unknown(&postgres(&access)).len(), access.len());
    assert!(identity::unknown(&postgres(&[("User", LEA, "read")])).is_empty());
}

#[test]
fn a_listed_access_ends_passwords_for_good() {
    let hba = |settings: &Value| settings["postgresql"]["pg_hba"].clone();
    let nobody = new(&postgres(&[]), "{}");
    assert_eq!(hba(&nobody), json!([]));
    let lea = new(&postgres(&[("User", LEA, "read")]), "{}");
    assert_eq!(
        hba(&lea),
        json!([
            r#"hostssl app app,read,write all oauth issuer="https://id.example.org/realms/calada" scope="openid granit" delegate_ident_mapping=1"#,
            "host all app,read,write all reject",
        ])
    );
    let unusable = new(
        &postgres(&[("User", "lea.martin@example.org", "read")]),
        "{}",
    );
    assert_eq!(hba(&unusable), hba(&lea));

    let emptied = |before: Value| {
        let cluster = running("18", before);
        identity::settings(&postgres(&[]), Some(&cluster), &issuer(), Some("{}")).unwrap()
    };
    assert_eq!(hba(&emptied(lea.clone())), hba(&lea));
    assert_eq!(parameter(&emptied(lea), "granit_oauth.access"), "[]");
    assert_eq!(hba(&emptied(nobody)), json!([]));
}

#[test]
fn without_the_keys_of_the_provider_only_a_new_database_is_closed() {
    let lea = postgres(&[("User", LEA, "read")]);
    let created = identity::settings(&lea, None, &issuer(), None).unwrap();
    assert_eq!(parameter(&created, "granit_oauth.keys"), r#"{"keys":[]}"#);
    assert_eq!(created["postgresql"]["pg_hba"].as_array().unwrap().len(), 2);

    let opened_by_password = running("18", json!({}));
    assert_eq!(
        identity::settings(&lea, Some(&opened_by_password), &issuer(), None),
        None
    );

    let opened_by_identity = running("18", new(&lea, "known"));
    let kept = identity::settings(&postgres(&[]), Some(&opened_by_identity), &issuer(), None);
    let kept = kept.unwrap();
    assert_eq!(parameter(&kept, "granit_oauth.keys"), "known");
    assert_eq!(parameter(&kept, "granit_oauth.access"), "[]");
}

#[test]
fn the_version_that_runs_decides_not_the_one_that_is_asked_for() {
    let mut asked = postgres(&[("User", LEA, "read")]);
    asked.spec.version = "17".into();
    let settings = |cluster| identity::settings(&asked, cluster, &issuer(), Some("{}"));
    assert_eq!(settings(None), None);
    let (old, current) = (running("17", json!({})), running("18", json!({})));
    assert_eq!(settings(Some(&old)), None);
    assert!(settings(Some(&current)).is_some());
}

#[test]
fn no_two_requests_have_the_same_revision() {
    let revision = |generation, access: &[_], keys| -> i32 {
        let mut postgres = postgres(access);
        postgres.metadata.generation = Some(generation);
        let revision = parameter(&new(&postgres, keys), "granit_oauth.revision");
        revision.parse().unwrap()
    };
    let (lea, nobody) = ([("User", LEA, "read")], []);
    let first = revision(1, &lea, "{}");
    assert!(first > 0);
    assert_eq!(first, revision(1, &lea, "{}"));
    assert_ne!(first, revision(1, &lea, r#"{"keys":[]}"#));
    assert_ne!(first, revision(2, &nobody, "{}"));
    assert_ne!(first, revision(3, &lea, "{}"));
}

#[test]
fn the_revision_is_read_from_the_metrics() {
    let metrics = "# TYPE cnpg_pg_settings_setting gauge\n\
        cnpg_pg_settings_setting{name=\"granit_oauth.max_session\"} 3600\n\
        cnpg_pg_settings_setting{name=\"granit_oauth.revision\"} 2.147483647e+09\n";
    assert_eq!(identity::read_revision(metrics), Some(2_147_483_647));
    assert_eq!(identity::read_revision(""), None);
}

#[test]
fn only_the_signing_keys_of_the_provider_are_kept() {
    let key = |kid: &str, more: Value| {
        let mut key =
            json!({ "kid": kid, "kty": "RSA", "n": "AQAB", "e": "AQAB", "x5c": ["long"] });
        let fields = key.as_object_mut().unwrap();
        fields.extend(more.as_object().unwrap().clone());
        key
    };
    let published = json!({ "keys": [
        key("b", json!({ "use": "sig", "alg": "RS256" })),
        key("a", json!({})),
        key("encryption", json!({ "use": "enc" })),
        key("other", json!({ "alg": "PS512" })),
        json!({ "kid": "curve", "kty": "EC", "x": "AQAB", "y": "AQAB" }),
    ] });
    let kept: Value = serde_json::from_str(&realm::signing_keys(&published).unwrap()).unwrap();
    let kept = kept["keys"].as_array().unwrap();
    let names: Vec<_> = kept
        .iter()
        .map(|key| key["kid"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert!(kept.iter().all(|key| key.get("x5c").is_none()));
    for nothing in [
        json!({}),
        json!({ "keys": [] }),
        json!({ "keys": [{ "kty": "RSA" }] }),
    ] {
        assert_eq!(realm::signing_keys(&nothing), None);
    }
}

#[test]
fn an_issuer_that_could_change_the_access_rules_is_refused() {
    for url in [
        "http://id.example.org",
        "id.example.org",
        "https://id.example.org\" trust",
        "https://id.example.org\nhost all all all trust",
    ] {
        assert!(Issuer::new(url, "granit").is_err(), "{url}");
    }
    for audience in ["", "a b", "a\"b"] {
        assert!(Issuer::new("https://id.example.org", audience).is_err());
    }
}

#[test]
fn access_is_granted_only_when_it_is_in_force() {
    let postgres = postgres(&[("User", LEA, "read")]);
    let granted = |access| {
        let observed = Observed {
            access,
            ..Observed::default()
        };
        let status = status::build(&postgres, Some(&observed), None, Timestamp::UNIX_EPOCH);
        let conditions = status.conditions.into_iter();
        let mut found = conditions.filter(|condition| condition.type_ == "AccessGranted");
        found.next().unwrap().status
    };
    assert_eq!(granted(Granted::InForce), "True");
    for state in [
        Granted::NotConfigured,
        Granted::VersionNotSupported,
        Granted::IssuerUnavailable,
        Granted::Unknown(vec!["User lea".into()]),
        Granted::Refused("no".into()),
        Granted::Waiting,
    ] {
        assert_eq!(granted(state), "False");
    }
}
