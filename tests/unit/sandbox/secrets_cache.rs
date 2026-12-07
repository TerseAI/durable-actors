use super::*;
use crate::redis_client::RedisConfig;

#[tokio::test]
async fn redis_keeps_an_entry_under_its_namespace() -> Result<()> {
    let Ok(url) = std::env::var("DURABLE_ACTORS_TEST_REDIS_URL") else {
        return Ok(());
    };
    let namespace = format!("test-secrets:{}", uuid::Uuid::new_v4());
    let cache = RedisSecretCache::new(&redis(url)?, &namespace)?;

    assert_eq!(cache.get("project:revision").await?, None);
    cache.put("project:revision", vec![0, 159, 255]).await?;

    assert_eq!(
        cache.get("project:revision").await?,
        Some(vec![0, 159, 255])
    );
    assert_eq!(cache.get("project:other").await?, None);
    Ok(())
}

#[tokio::test]
async fn an_unreachable_redis_reports_an_error() -> Result<()> {
    let cache = RedisSecretCache::new(&redis("redis://127.0.0.1:1".into())?, "test-secrets")?;

    assert!(cache.get("project:revision").await.is_err());
    assert!(cache.put("project:revision", vec![1]).await.is_err());
    Ok(())
}

fn redis(url: String) -> Result<Redis> {
    Redis::connect(&RedisConfig { url, ca_cert: None })
}
