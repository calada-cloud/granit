use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::time::timeout;

const PORT: u16 = 9187;
const TIMEOUT: Duration = Duration::from_secs(2);
const LIMIT: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct Exporter(Client<HttpConnector, Empty<&'static [u8]>>);

impl Exporter {
    pub fn new() -> Self {
        Self(Client::builder(TokioExecutor::new()).build_http())
    }

    pub async fn read(&self, ip: &str) -> Option<String> {
        let ip = ip.parse().ok()?;
        timeout(TIMEOUT, self.fetch(ip)).await.ok()?
    }

    async fn fetch(&self, ip: IpAddr) -> Option<String> {
        let address = SocketAddr::new(ip, PORT);
        let uri = format!("http://{address}/metrics").parse().ok()?;
        let response = self.0.get(uri).await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let body = Limited::new(response.into_body(), LIMIT);
        let body = body.collect().await.ok()?.to_bytes();
        String::from_utf8(body.into()).ok()
    }
}

impl Default for Exporter {
    fn default() -> Self {
        Self::new()
    }
}
