use super::*;

fn actor() -> ActorKey {
    ActorKey {
        project_id: "tenant".into(),
        actor_name: "Counter".into(),
        actor_id: "one".into(),
    }
}

struct Recorded(std::sync::Mutex<Vec<String>>);

#[async_trait]
impl AssumeRole for Recorded {
    async fn assume_role(&self, request: AssumeRoleRequest) -> Result<TemporaryCredentials> {
        self.0.lock().unwrap().push(request.policy);
        Ok(TemporaryCredentials {
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            session_token: "session".into(),
            expires_at_ms: crate::clock::SystemClock.now_ms()? + 900_000,
        })
    }
}

struct NoLogs;

#[async_trait]
impl ExpressLogs for NoLogs {
    async fn handle(&self, _: ExpressLogRequest) -> Result<ExpressLogReply> {
        anyhow::bail!("unused")
    }
}

#[tokio::test]
async fn one_session_covers_the_actors_state_and_its_deployments_code() -> Result<()> {
    let sts = Arc::new(Recorded(Default::default()));
    let access = AwsAccess::new(
        "state-bucket".into(),
        "us-west-2".into(),
        "arn:aws:iam::123456789012:role/actors".into(),
        sts.clone(),
        Arc::new(NoLogs),
    )?;
    let artifacts = "durable-actors/v3/artifacts/12345678-1234-4234-8234-123456789012/";
    access
        .issue(
            &actor(),
            &SnapshotStoreConfig::Local,
            Some(("code-bucket", artifacts)),
        )
        .await?;

    let policy: serde_json::Value = serde_json::from_str(&sts.0.lock().unwrap()[0])?;
    let prefix = crate::storage_paths::snapshots(&actor())?;
    assert_eq!(
        policy["Statement"],
        json!([
            {"Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"],
                "Resource": format!("arn:aws:s3:::state-bucket/{prefix}*")},
            {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::state-bucket",
                "Condition": {"StringLike": {"s3:prefix": format!("{prefix}*")}}},
            {"Effect": "Allow", "Action": "s3:GetObject",
                "Resource": format!("arn:aws:s3:::code-bucket/{artifacts}*")},
        ])
    );
    Ok(())
}

#[test]
fn rapid_state_is_scoped_to_the_archive_prefix() -> Result<()> {
    let config: SnapshotStoreConfig = serde_json::from_value(json!({"type": "rapid",
        "archive_bucket": "archive", "buckets": [{"bucket": "logs--usw2-az1--x-s3", "zone": "usw2-az1"}]}))?;
    let prefix = crate::bucket::rapid::object_name(&crate::storage_paths::snapshots(&actor())?)?;
    let (_, archive) = config.rapid_settings().unwrap();
    let policy = session_policy(archive, &prefix, None)?;
    assert!(policy.contains(&format!("arn:aws:s3:::archive/{prefix}*")));
    assert!(session_policy("archive", "a*b", None).is_err());
    assert!(validate_role("arn:aws:iam::12345:role/actors").is_err());
    Ok(())
}
