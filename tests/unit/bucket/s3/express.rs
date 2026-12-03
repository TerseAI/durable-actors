use super::super::tests::FakeS3;
use super::*;

fn actor() -> crate::actor::ActorKey {
    crate::actor::ActorKey {
        project_id: "tenant".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

fn config() -> SnapshotStoreConfig {
    serde_json::from_value(
        serde_json::json!({"type": "rapid", "archive_bucket": "archive",
        "buckets": [{"bucket": "logs--usw2-az1--x-s3", "zone": "usw2-az1"}]}),
    )
    .unwrap()
}

#[test]
fn hosts_reach_only_their_own_segments() -> Result<()> {
    let segment = format!("{}abc.segment", log_prefix(&actor())?);
    let request = |bucket: &str, segment: &str| ExpressLogRequest::Chunks {
        bucket: bucket.into(),
        segment: segment.into(),
        fence: false,
    };
    authorize(
        &request("logs--usw2-az1--x-s3", &segment),
        &actor(),
        &config(),
    )?;
    assert!(
        authorize(
            &request("other--usw2-az1--x-s3", &segment),
            &actor(),
            &config()
        )
        .is_err()
    );
    let mut other = actor();
    other.actor_id = "two".into();
    assert!(
        authorize(
            &request("logs--usw2-az1--x-s3", &segment),
            &other,
            &config()
        )
        .is_err()
    );
    assert!(
        authorize(
            &request("logs--usw2-az1--x-s3", &format!("{segment}/x")),
            &actor(),
            &config()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn express_buckets_name_their_zone_and_take_every_write() {
    let zone = |bucket: &str, zone: &str| RapidBucket {
        bucket: bucket.into(),
        zone: zone.into(),
    };
    assert!(validate_zone(&zone("logs--usw2-az1--x-s3", "usw2-az1")).is_ok());
    assert!(validate_zone(&zone("logs--usw2-az1--x-s3", "usw2-az2")).is_err());
    assert!(validate_zone(&zone("standard-bucket", "usw2-az1")).is_err());
    let mut nearest = config();
    if let SnapshotStoreConfig::Rapid { placement, .. } = &mut nearest {
        *placement = RapidPlacement::Nearest;
    }
    assert!(validate_zones(&config()).is_ok());
    assert!(validate_zones(&nearest).is_err());
}

#[tokio::test]
async fn appended_chunks_read_back_whole_and_in_ranges() -> Result<()> {
    let s3 = FakeS3::start().await?;
    let zone = zone(&s3);
    let (replica, mut writer) = zone.open("segment").await?;
    assert_eq!(replica.generation, 0);
    writer
        .append_and_flush(Bytes::from_static(b"ab"), Payload::from(b"cd".as_slice()))
        .await?;
    let size = writer
        .append_and_flush(Bytes::from_static(b"ef"), Payload::default())
        .await?;
    assert_eq!(size, 6);

    assert_eq!(zone.read(&replica, false).await?.to_bytes()?, "abcdef");
    assert_eq!(zone.read_range(&replica, 3, 2).await?.to_bytes()?, "de");
    Ok(())
}

#[tokio::test]
async fn a_fence_ends_the_log_for_its_writer_and_new_uploads() -> Result<()> {
    let s3 = FakeS3::start().await?;
    let zone = zone(&s3);
    let (replica, mut writer) = zone.open("segment").await?;
    writer
        .append_and_flush(Bytes::from_static(b"ab"), Payload::default())
        .await?;

    assert_eq!(zone.read(&replica, true).await?.to_bytes()?, "ab");
    assert!(
        writer
            .append_and_flush(Bytes::from_static(b"cd"), Payload::default())
            .await
            .is_err()
    );
    assert_eq!(zone.read(&replica, true).await?.to_bytes()?, "ab");
    assert!(issue(zone.clone(), "segment".into(), 3, 1).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_fence_counts_an_upload_that_lands_after_its_listing() -> Result<()> {
    let s3 = FakeS3::start().await?;
    let logs = S3ExpressLogs(s3.client());
    for seq in [1, 2] {
        logs.0
            .put_object()
            .bucket("bucket")
            .key(chunk("segment", seq))
            .body(b"ab".to_vec().into())
            .if_none_match("*")
            .send()
            .await?;
    }
    let mut listed = BTreeMap::from([(1, 2)]);

    logs.end("bucket", "segment", &mut listed).await?;

    assert_eq!(listed, BTreeMap::from([(1, 2), (2, 2)]));
    assert_eq!(logs.size("bucket", &chunk("segment", 3)).await?, 0);
    Ok(())
}

fn zone(s3: &FakeS3) -> ExpressZone {
    ExpressZone {
        bucket: "bucket".into(),
        logs: Arc::new(S3ExpressLogs(s3.client())),
        http: reqwest::Client::new(),
    }
}
