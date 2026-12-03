use super::super::tests::FakeS3;
use super::*;

#[tokio::test]
async fn lists_the_archive_and_deletes_objects_and_whole_segments() -> Result<()> {
    let s3 = FakeS3::start().await?;
    let client = s3.client();
    let archive = "durable-actors-v3-snapshots-actor~base.sqlite";
    for key in [
        archive,
        "logs-actor~one.segment/0000000001",
        "logs-actor~one.segment/sealed",
        "logs-actor~two.segment/0000000001",
    ] {
        client
            .put_object()
            .bucket("bucket")
            .key(key)
            .body(b"ab".to_vec().into())
            .if_none_match("*")
            .send()
            .await?;
    }
    let placements = [crate::bucket::RapidBucket {
        bucket: "bucket".into(),
        zone: "usw2-az1".into(),
    }];
    let sweep = S3Sweep::with_client(client.clone(), "bucket", &placements, None)?;

    let (listed, next) = sweep.page("durable-actors-v3-snapshots-", "").await?;
    assert_eq!(
        listed
            .iter()
            .map(|object| (object.name.as_str(), object.bytes))
            .collect::<Vec<_>>(),
        [(archive, 2)]
    );
    assert!(next.is_empty());
    assert!(sweep.allows_replica("bucket") && !sweep.allows_replica("other"));

    sweep
        .delete(Some("bucket"), "logs-actor~one.segment", None)
        .await?;
    sweep.delete(None, archive, None).await?;

    let left = crate::bucket::Bucket::list(&S3Bucket::new("bucket", &client)?, "").await?;
    assert_eq!(left, ["logs-actor~two.segment/0000000001"]);
    Ok(())
}
