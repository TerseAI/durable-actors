use std::path::Path;

use anyhow::{Context, Result, anyhow, ensure};
use aws_lc_rs::aead::{AES_256_GCM, Aad, NONCE_LEN, Nonce, RandomizedNonceKey};

/// The control plane's AES-256-GCM key for secrets it keeps outside its own memory.
pub(crate) struct SecretKey(RandomizedNonceKey);

impl SecretKey {
    pub(crate) async fn from_file(path: &Path) -> Result<Self> {
        let key = tokio::fs::read(path)
            .await
            .with_context(|| format!("read secret key file {}", path.display()))?;
        Self::new(&key)
    }

    pub(crate) fn new(key: &[u8]) -> Result<Self> {
        ensure!(key.len() == 32, "secret key must be 32 bytes");
        let key = RandomizedNonceKey::new(&AES_256_GCM, key)
            .map_err(|_| anyhow!("secret key is unusable"))?;
        Ok(Self(key))
    }

    /// Encrypts `plaintext` to open only with the same `context`. The nonce follows the tag.
    pub(crate) fn seal(&self, context: &str, mut plaintext: Vec<u8>) -> Result<Vec<u8>> {
        let nonce = self
            .0
            .seal_in_place_append_tag(Aad::from(context.as_bytes()), &mut plaintext)
            .map_err(|_| anyhow!("secrets were not encrypted"))?;
        plaintext.extend_from_slice(nonce.as_ref());
        Ok(plaintext)
    }

    pub(crate) fn open(&self, context: &str, mut sealed: Vec<u8>) -> Result<Vec<u8>> {
        ensure!(sealed.len() >= NONCE_LEN, "encrypted secrets are truncated");
        let nonce = sealed.split_off(sealed.len() - NONCE_LEN);
        let nonce = Nonce::try_assume_unique_for_key(&nonce)
            .map_err(|_| anyhow!("encrypted secrets are truncated"))?;
        let opened = self
            .0
            .open_in_place(nonce, Aad::from(context.as_bytes()), &mut sealed)
            .map_err(|_| anyhow!("secrets do not decrypt for {context}"))?
            .len();
        sealed.truncate(opened);
        Ok(sealed)
    }
}
