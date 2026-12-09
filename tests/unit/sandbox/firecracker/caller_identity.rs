use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct Counting(AtomicUsize);

#[async_trait]
impl Verifier for Counting {
    async fn allows(&self, token: &str) -> Result<bool> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(token == "good")
    }
}

#[tokio::test]
async fn a_cached_verdict_does_not_ask_the_verifier_again() -> Result<()> {
    let cached = Cached::new(Counting(AtomicUsize::new(0)));
    for _ in 0..2 {
        assert!(cached.allows("good").await?);
        assert!(!cached.allows("bad").await?);
    }
    assert_eq!(cached.verifier.0.load(Ordering::SeqCst), 2);
    Ok(())
}
