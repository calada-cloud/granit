use std::{
    collections::HashMap,
    env,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use aws_sdk_sts::{
    Client as StsClient,
    config::{BehaviorVersion, Credentials, Region},
    error::DisplayErrorContext,
};
use aws_smithy_http_client::{
    Builder,
    tls::{Provider, rustls_provider::CryptoMode},
};
use k8s_openapi::{ByteString, api::core::v1::Secret};
use kube::{
    Api, Client,
    api::{ObjectMeta, Patch, PatchParams},
};
use serde_json::{Value, json};
use tracing::{info, warn};

use crate::cluster::{MANAGED_BY, MANAGER};

pub const SECRET: &str = "granit-backup";
pub const ACCESS_KEY_ID: &str = "ACCESS_KEY_ID";
pub const SECRET_ACCESS_KEY: &str = "SECRET_ACCESS_KEY";
pub const SESSION_TOKEN: &str = "SESSION_TOKEN";
pub const REGION: &str = "REGION";

const RELOAD: &str = "cnpg.io/reload";
const DEFAULT_REGION: &str = "us-east-1";
const DEFAULT_ROLE: &str = "arn:aws:iam::000000000000:role/granit";
const DEFAULT_SESSION: Duration = Duration::from_secs(12 * 60 * 60);
const SHORTEST_SESSION: Duration = Duration::from_secs(15 * 60);
const STS_TIMEOUT: Duration = Duration::from_secs(10);
const LONGEST_SESSION_NAME: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub struct Location {
    pub endpoint: String,
    pub bucket: String,
}

impl Location {
    pub fn project(&self, namespace: &str) -> String {
        format!("s3://{}/{namespace}/", self.bucket)
    }

    pub fn policy(&self, namespace: &str) -> Value {
        let bucket = format!("arn:aws:s3:::{}", self.bucket);
        json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:GetObject",
                        "s3:PutObject",
                        "s3:DeleteObject",
                        "s3:AbortMultipartUpload",
                        "s3:ListMultipartUploadParts",
                    ],
                    "Resource": format!("{bucket}/{namespace}/*"),
                },
                {
                    "Effect": "Allow",
                    "Action": "s3:ListBucket",
                    "Resource": bucket,
                    "Condition": { "StringLike": { "s3:prefix": format!("{namespace}/*") } },
                },
                {
                    "Effect": "Allow",
                    "Action": "s3:ListBucket",
                    "Resource": bucket,
                    "Condition": { "Null": { "s3:prefix": "true" } },
                },
            ],
        })
    }
}

pub struct Storage {
    pub location: Location,
    region: String,
    role: String,
    session: Duration,
    sts: StsClient,
    client: Client,
    issued: Mutex<HashMap<String, Instant>>,
}

impl Storage {
    pub fn from_env(client: Client) -> anyhow::Result<Option<Self>> {
        let Some(endpoint) = variable("BACKUP_ENDPOINT") else {
            return Ok(None);
        };
        let bucket = required("BACKUP_BUCKET")?;
        let key = required("BACKUP_ACCESS_KEY_ID")?;
        let secret = required("BACKUP_SECRET_ACCESS_KEY")?;
        let region = variable("BACKUP_REGION").unwrap_or_else(|| DEFAULT_REGION.into());
        let session = match variable("BACKUP_SESSION_SECONDS") {
            Some(seconds) => Duration::from_secs(
                seconds
                    .parse()
                    .context("BACKUP_SESSION_SECONDS is not a number")?,
            ),
            None => DEFAULT_SESSION,
        };
        if session < SHORTEST_SESSION {
            bail!(
                "BACKUP_SESSION_SECONDS is below {}",
                SHORTEST_SESSION.as_secs()
            );
        }
        let http = Builder::new()
            .tls_provider(Provider::Rustls(CryptoMode::Ring))
            .build_https();
        let config = aws_sdk_sts::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .http_client(http)
            .region(Region::new(region.clone()))
            .endpoint_url(variable("BACKUP_STS_ENDPOINT").unwrap_or_else(|| endpoint.clone()))
            .credentials_provider(Credentials::new(key, secret, None, None, "granit"))
            .build();
        Ok(Some(Self {
            location: Location { endpoint, bucket },
            region,
            role: variable("BACKUP_ROLE_ARN").unwrap_or_else(|| DEFAULT_ROLE.into()),
            session,
            sts: StsClient::from_conf(config),
            client,
            issued: Mutex::default(),
        }))
    }

    pub async fn open(&self, namespace: &str) -> bool {
        let age = self.age(namespace);
        if age.is_some_and(|age| age < self.session / 2) {
            return true;
        }
        match self.issue(namespace).await {
            Ok(()) => {
                info!(namespace, "backup credentials renewed");
                true
            }
            Err(error) => {
                warn!(namespace, error = %format!("{error:#}"), "no backup credentials");
                age.is_some_and(|age| age < self.session)
            }
        }
    }

    fn age(&self, namespace: &str) -> Option<Duration> {
        let issued = self.issued.lock().unwrap_or_else(PoisonError::into_inner);
        issued.get(namespace).map(Instant::elapsed)
    }

    async fn issue(&self, namespace: &str) -> anyhow::Result<()> {
        let asked_at = Instant::now();
        let mut session_name = format!("granit-{namespace}");
        session_name.truncate(LONGEST_SESSION_NAME);
        let request = self
            .sts
            .assume_role()
            .role_arn(&self.role)
            .role_session_name(session_name)
            .duration_seconds(i32::try_from(self.session.as_secs())?)
            .policy(self.location.policy(namespace).to_string())
            .send();
        let answer = tokio::time::timeout(STS_TIMEOUT, request)
            .await
            .context("the storage did not answer")?
            .map_err(|error| anyhow::anyhow!("{}", DisplayErrorContext(error)))?;
        let credentials = answer.credentials.context("the storage gave nothing")?;
        self.write(
            namespace,
            [
                (ACCESS_KEY_ID, credentials.access_key_id.as_str()),
                (SECRET_ACCESS_KEY, credentials.secret_access_key.as_str()),
                (SESSION_TOKEN, credentials.session_token.as_str()),
                (REGION, self.region.as_str()),
            ],
        )
        .await?;
        let mut issued = self.issued.lock().unwrap_or_else(PoisonError::into_inner);
        issued.insert(namespace.into(), asked_at);
        Ok(())
    }

    async fn write(&self, namespace: &str, values: [(&str, &str); 4]) -> kube::Result<()> {
        let labels = [(MANAGED_BY, MANAGER), (RELOAD, "true")];
        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(SECRET.into()),
                labels: Some(labels.map(|(key, value)| (key.into(), value.into())).into()),
                ..ObjectMeta::default()
            },
            data: Some(
                values
                    .map(|(key, value)| (key.into(), ByteString(value.into())))
                    .into(),
            ),
            ..Secret::default()
        };
        Api::<Secret>::namespaced(self.client.clone(), namespace)
            .patch(
                SECRET,
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(secret),
            )
            .await?;
        Ok(())
    }
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn required(name: &str) -> anyhow::Result<String> {
    variable(name).with_context(|| format!("{name} is missing: BACKUP_ENDPOINT is set"))
}
