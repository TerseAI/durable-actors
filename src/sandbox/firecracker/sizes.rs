use super::{Fleet, api::PrepareSizes};
use crate::sandbox::ResourceLimits;

impl Fleet {
    /// A node that joins later builds each size as its first VM of that size arrives.
    pub(super) async fn prepare_sizes_everywhere(&self, resources: Vec<ResourceLimits>) {
        let daemons = match self.daemons().await {
            Ok(daemons) => daemons,
            Err(error) => {
                return tracing::warn!(error = %format!("{error:#}"), "Firecracker sizes not prepared");
            }
        };
        let body = match serde_json::to_vec(&PrepareSizes { resources }) {
            Ok(body) => bytes::Bytes::from(body),
            Err(error) => return tracing::warn!(%error, "Firecracker sizes not encoded"),
        };
        let requests = daemons
            .iter()
            .map(|sandboxd| self.request_sizes(sandboxd, body.clone()));
        futures_util::future::join_all(requests).await;
    }

    async fn request_sizes(&self, sandboxd: &str, body: bytes::Bytes) {
        let sent = async {
            self.http
                .post(format!("http://{sandboxd}/size_snapshots"))
                .bearer_auth(self.credentials.current()?)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send()
                .await?
                .error_for_status()?;
            anyhow::Ok(())
        };
        if let Err(error) = sent.await {
            tracing::warn!(error = %format!("{error:#}"), sandboxd, "sandboxd not asked for sizes");
        }
    }
}
