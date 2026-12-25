use std::{
    collections::{BTreeMap, HashMap},
    env,
    error::Error,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow, bail};
use aws_sdk_s3::{
    Client as S3Client,
    types::{Delete, ObjectIdentifier},
};
use aws_sdk_sts::{
    Client as StsClient,
    config::{BehaviorVersion, Credentials, Region, SharedHttpClient, timeout::TimeoutConfig},
    error::{ProvideErrorMetadata, SdkError},
};
use aws_smithy_http_client::{
    Builder,
    tls::{Provider, rustls_provider::CryptoMode},
};
use k8s_openapi::{ByteString, api::core::v1::Secret, jiff::Timestamp};
use kube::{
    Api, Client,
    api::{ObjectMeta, Patch, PatchParams},
};
use serde_json::{Value, json};
use tokio::time::timeout;
use tracing::{info, warn};

use crate::cluster::{MANAGED_BY, MANAGER};

pub const SECRET: &str = "granit-backup";
pub const ACCESS_KEY_ID: &str = "ACCESS_KEY_ID";
pub const SECRET_ACCESS_KEY: &str = "SECRET_ACCESS_KEY";
pub const SESSION_TOKEN: &str = "SESSION_TOKEN";
pub const REGION: &str = "REGION";

const DEFAULT_REGION: &str = "us-east-1";
const DEFAULT_ROLE: &str = "arn:aws:iam::000000000000:role/granit";
const DEFAULT_SESSION: Duration = Duration::from_secs(12 * 60 * 60);
const SHORTEST_SESSION: Duration = Duration::from_secs(15 * 60);
const STS_TIMEOUT: Duration = Duration::from_secs(10);
const S3_TIMEOUT: Duration = Duration::from_secs(30);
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

#[derive(Clone)]
struct Session {
    asked_at: Instant,
    issued_at: i64,
    values: BTreeMap<String, ByteString>,
    credentials: Credentials,
}

pub struct Storage {
    pub location: Location,
    region: String,
    role: String,
    lifetime: Duration,
    http: SharedHttpClient,
    sts: StsClient,
    client: Client,
    sessions: Mutex<HashMap<String, Session>>,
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
        let lifetime = match variable("BACKUP_SESSION_SECONDS") {
            Some(seconds) => Duration::from_secs(
                seconds
                    .parse()
                    .context("BACKUP_SESSION_SECONDS is not a number")?,
            ),
            None => DEFAULT_SESSION,
        };
        if lifetime < SHORTEST_SESSION {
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
            .http_client(http.clone())
            .region(Region::new(region.clone()))
            .endpoint_url(variable("BACKUP_STS_ENDPOINT").unwrap_or_else(|| endpoint.clone()))
            .credentials_provider(Credentials::new(key, secret, None, None, "granit"))
            .build();
        Ok(Some(Self {
            location: Location { endpoint, bucket },
            region,
            role: variable("BACKUP_ROLE_ARN").unwrap_or_else(|| DEFAULT_ROLE.into()),
            lifetime,
            http,
            sts: StsClient::from_conf(config),
            client,
            sessions: Mutex::default(),
        }))
    }

    pub async fn open(&self, namespace: &str) -> Option<i64> {
        let session = self.session(namespace).await?;
        if let Err(error) = self.write(namespace, &session).await {
            warn!(namespace, %error, "backup credentials were not written");
            return None;
        }
        Some(session.issued_at)
    }

    pub async fn erase(&self, namespace: &str, archive: &str) -> anyhow::Result<usize> {
        let session = self
            .session(namespace)
            .await
            .context("the storage gave no credentials")?;
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .http_client(self.http.clone())
            .region(Region::new(self.region.clone()))
            .endpoint_url(&self.location.endpoint)
            .force_path_style(true)
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(S3_TIMEOUT)
                    .build(),
            )
            .credentials_provider(session.credentials)
            .build();
        let s3 = S3Client::from_conf(config);
        let mut erased = 0;
        let mut next = None;
        loop {
            let page = s3
                .list_objects_v2()
                .bucket(&self.location.bucket)
                .prefix(format!("{namespace}/{archive}/"))
                .set_continuation_token(next)
                .send()
                .await
                .map_err(|error| anyhow!(describe(&error)))?;
            let objects = page
                .contents()
                .iter()
                .filter_map(|object| object.key())
                .map(|key| ObjectIdentifier::builder().key(key).build())
                .collect::<Result<Vec<_>, _>>()?;
            if objects.is_empty() {
                return Ok(erased);
            }
            let count = objects.len();
            let answer = s3
                .delete_objects()
                .bucket(&self.location.bucket)
                .delete(Delete::builder().set_objects(Some(objects)).build()?)
                .send()
                .await
                .map_err(|error| anyhow!(describe(&error)))?;
            if let Some(refused) = answer.errors().first() {
                bail!(
                    "the storage kept {} of {count} objects: {}",
                    answer.errors().len(),
                    refused.code().unwrap_or("no code")
                );
            }
            erased += count;
            next = page.next_continuation_token;
            if next.is_none() {
                return Ok(erased);
            }
        }
    }

    async fn session(&self, namespace: &str) -> Option<Session> {
        let known = self.known(namespace);
        let fresh = known
            .clone()
            .filter(|session| session.asked_at.elapsed() < self.lifetime / 2);
        match fresh {
            Some(session) => Some(session),
            None => match self.issue(namespace).await {
                Ok(session) => {
                    info!(namespace, "backup credentials renewed");
                    Some(session)
                }
                Err(error) => {
                    warn!(namespace, error = %format!("{error:#}"), "no new backup credentials");
                    known.filter(|session| session.asked_at.elapsed() < self.lifetime)
                }
            },
        }
    }

    fn known(&self, namespace: &str) -> Option<Session> {
        let sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.get(namespace).cloned()
    }

    async fn issue(&self, namespace: &str) -> anyhow::Result<Session> {
        let asked_at = Instant::now();
        let mut session_name = format!("granit-{namespace}");
        session_name.truncate(LONGEST_SESSION_NAME);
        let request = self
            .sts
            .assume_role()
            .role_arn(&self.role)
            .role_session_name(session_name)
            .duration_seconds(i32::try_from(self.lifetime.as_secs())?)
            .policy(self.location.policy(namespace).to_string())
            .send();
        let answer = timeout(STS_TIMEOUT, request)
            .await
            .context("the storage did not answer")?
            .map_err(|error| anyhow!(describe(&error)))?;
        let credentials = answer.credentials.context("the storage gave nothing")?;
        let session = Session {
            asked_at,
            issued_at: Timestamp::now().as_second(),
            values: [
                (ACCESS_KEY_ID, credentials.access_key_id.as_str()),
                (SECRET_ACCESS_KEY, credentials.secret_access_key.as_str()),
                (SESSION_TOKEN, credentials.session_token.as_str()),
                (REGION, self.region.as_str()),
            ]
            .map(|(key, value)| (key.into(), ByteString(value.into())))
            .into(),
            credentials: Credentials::new(
                credentials.access_key_id,
                credentials.secret_access_key,
                Some(credentials.session_token),
                None,
                "granit",
            ),
        };
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        sessions.retain(|_, session| session.asked_at.elapsed() < self.lifetime);
        sessions.insert(namespace.into(), session.clone());
        Ok(session)
    }

    async fn write(&self, namespace: &str, session: &Session) -> kube::Result<()> {
        let labels = [(MANAGED_BY, MANAGER)];
        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(SECRET.into()),
                labels: Some(labels.map(|(key, value)| (key.into(), value.into())).into()),
                ..ObjectMeta::default()
            },
            data: Some(session.values.clone()),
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

pub fn describe<E: ProvideErrorMetadata, R>(error: &SdkError<E, R>) -> String {
    match error {
        SdkError::ServiceError(refusal) => {
            let refusal = refusal.err();
            let code = refusal.code().unwrap_or("no code");
            let message = refusal.message().unwrap_or("no message");
            format!("the storage refused: {code}: {message}")
        }
        SdkError::DispatchFailure(failure) => {
            let source = failure.as_connector_error().and_then(Error::source);
            let reason = source.map_or_else(|| "no reason".into(), ToString::to_string);
            format!("the storage cannot be reached: {reason}")
        }
        SdkError::ResponseError(_) => "the answer of the storage cannot be read".into(),
        other => other.to_string(),
    }
}

fn variable(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn required(name: &str) -> anyhow::Result<String> {
    variable(name).with_context(|| format!("{name} is missing: BACKUP_ENDPOINT is set"))
}
