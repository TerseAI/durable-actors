//! The Compute Engine side of Firecracker hosts: bare-metal instances in one managed instance
//! group, outside the GKE cluster.

use anyhow::{Context, Result, ensure};
use google_cloud_auth::credentials::{CacheableResource, Credentials};
use serde::Deserialize;
use serde_json::json;

const API: &str = "https://compute.googleapis.com/compute/v1";

/// The managed instance group of Firecracker hosts, whose instances carry `label=true`.
#[derive(Clone, Debug)]
pub(crate) struct HostGroup {
    pub project: String,
    pub zone: String,
    pub group: String,
    pub label: String,
}

pub(crate) struct Compute {
    http: reqwest::Client,
    credentials: Credentials,
    hosts: HostGroup,
}

/// A host's instance name and internal address.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Host {
    pub name: String,
    pub address: String,
}

impl Compute {
    pub fn new(hosts: HostGroup) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            credentials: google_cloud_auth::credentials::Builder::default().build()?,
            hosts,
        })
    }

    /// Running hosts of the group.
    pub async fn hosts(&self) -> Result<Vec<Host>> {
        #[derive(Deserialize)]
        struct Instances {
            #[serde(default)]
            items: Vec<Instance>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Instance {
            name: String,
            status: String,
            #[serde(default)]
            network_interfaces: Vec<Interface>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Interface {
            network_i_p: Option<String>,
        }
        let url = format!("{}/instances", self.zone_url());
        let filter = format!("labels.{}=true", self.hosts.label);
        let instances: Instances = self
            .request(self.http.get(url).query(&[("filter", filter.as_str())]))
            .await?
            .json()
            .await?;
        Ok(instances
            .items
            .into_iter()
            .filter(|instance| instance.status == "RUNNING")
            .filter_map(|instance| {
                Some(Host {
                    address: instance.network_interfaces.first()?.network_i_p.clone()?,
                    name: instance.name,
                })
            })
            .collect())
    }

    pub async fn target_size(&self) -> Result<u32> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Manager {
            target_size: u32,
        }
        let manager: Manager = self
            .request(self.http.get(self.group_url()))
            .await?
            .json()
            .await?;
        Ok(manager.target_size)
    }

    pub async fn resize(&self, size: u32) -> Result<()> {
        let url = format!("{}/resize", self.group_url());
        self.request(self.http.post(url).query(&[("size", size)]))
            .await?;
        Ok(())
    }

    /// Deletes one host, which also lowers the group's target size by one.
    pub async fn delete(&self, host: &str) -> Result<()> {
        let url = format!("{}/deleteInstances", self.group_url());
        let instance = format!("zones/{}/instances/{host}", self.hosts.zone);
        self.request(self.http.post(url).json(&json!({"instances": [instance]})))
            .await?;
        Ok(())
    }

    async fn request(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let headers = match self
            .credentials
            .headers(Default::default())
            .await
            .context("Compute Engine credentials")?
        {
            CacheableResource::New { data, .. } => data,
            CacheableResource::NotModified => anyhow::bail!("Compute Engine credentials missing"),
        };
        let response = request.headers(headers).send().await?;
        let status = response.status();
        ensure!(
            status.is_success(),
            "Compute Engine: {status} {}",
            response.text().await.unwrap_or_default()
        );
        Ok(response)
    }

    fn zone_url(&self) -> String {
        format!(
            "{API}/projects/{}/zones/{}",
            self.hosts.project, self.hosts.zone
        )
    }

    fn group_url(&self) -> String {
        format!(
            "{}/instanceGroupManagers/{}",
            self.zone_url(),
            self.hosts.group
        )
    }
}
