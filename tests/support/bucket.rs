use super::{FileBucket, RuntimeStorageReader};
use crate::{
    actor::ActorKey,
    clock::SystemClock,
    host::HostId,
    ownership::{ActorClaim, BucketOwnership, Claim, Ownerships},
};
use anyhow::Result;
use std::sync::Arc;

/// A host's storage and its control plane's ownership over one directory.
pub(crate) struct RuntimeFixture {
    pub directory: tempfile::TempDir,
    pub ownerships: Arc<Ownerships>,
}
impl RuntimeFixture {
    pub fn new() -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let bucket = Arc::new(FileBucket::new(directory.path().into())?);
        let reader = RuntimeStorageReader::new(bucket.clone(), Arc::new(SystemClock))?;
        let ownerships = Arc::new(Ownerships::new(
            Arc::new(BucketOwnership::new(bucket)),
            Arc::new(reader),
        ));
        Ok(Self {
            directory,
            ownerships,
        })
    }

    pub async fn claim(
        &self,
        actor: &ActorKey,
        host: &HostId,
        session: &str,
        region: &str,
    ) -> Result<ActorClaim> {
        match self
            .ownerships
            .claim(actor, host, session, region, None)
            .await?
        {
            Claim::Won(claim) => Ok(claim),
            Claim::Held => anyhow::bail!("actor is held by another host"),
        }
    }
}
