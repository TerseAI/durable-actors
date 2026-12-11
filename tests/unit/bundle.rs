use super::*;
use futures_util::stream;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[tokio::test]
async fn bundle_downloads_are_bounded_until_their_bodies_finish() -> Result<()> {
    use axum::{Router, body::Body};
    use google_cloud_auth::credentials::anonymous;
    use tokio_util::task::AbortOnDropHandle;

    let requests = Arc::new(AtomicUsize::new(0));
    let bodies = Arc::new(tokio::sync::Semaphore::new(0));
    let routes = Router::new().fallback({
        let requests = requests.clone();
        let bodies = bodies.clone();
        move || {
            requests.fetch_add(1, Ordering::SeqCst);
            let bodies = bodies.clone();
            async move {
                let body = Body::from_stream(stream::once(async move {
                    let _ = bodies.acquire().await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b"code"))
                }));
                (
                    [("x-goog-generation", "123"), ("content-length", "4")],
                    body,
                )
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let storage = Storage::builder()
        .with_endpoint(format!("http://{}", listener.local_addr()?))
        .with_credentials(anonymous::Builder::new().build())
        .build()
        .await?;
    let _server =
        AbortOnDropHandle::new(tokio::spawn(async { axum::serve(listener, routes).await }));
    let bundle = ActorBundle {
        bucket: "code-bucket".into(),
        files: std::iter::once(artifact("actors.mjs", b"code"))
            .chain((1..12).map(|index| artifact(&format!("python/{index}.py"), b"code")))
            .collect(),
        disk: None,
    };
    let root = tempfile::tempdir()?;
    let directory = root.path().to_owned();
    let install = AbortOnDropHandle::new(tokio::spawn(async move {
        bundle.install(&directory, &storage, None).await
    }));
    tokio::time::timeout(Duration::from_secs(5), async {
        while requests.load(Ordering::SeqCst) < MAX_CONCURRENT_DOWNLOADS {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(requests.load(Ordering::SeqCst), MAX_CONCURRENT_DOWNLOADS);
    bodies.close();
    tokio::time::timeout(Duration::from_secs(5), install).await???;
    assert_eq!(requests.load(Ordering::SeqCst), 12);
    assert_eq!(
        tokio::fs::read(root.path().join("actors.mjs")).await?,
        b"code"
    );
    for index in 1..12 {
        assert_eq!(
            tokio::fs::read(root.path().join(format!("python/{index}.py"))).await?,
            b"code"
        );
    }
    Ok(())
}

fn artifact(path: &str, bytes: &[u8]) -> BundleFile {
    BundleFile {
        path: path.into(),
        object: "compiled/actors.mjs".into(),
        generation: 123,
        sha256: checksum(bytes),
    }
}

#[tokio::test]
async fn streamed_code_is_published_only_after_its_digest_matches() -> Result<()> {
    let root = tempfile::tempdir()?;
    tokio::fs::write(root.path().join("actors.mjs"), b"old").await?;
    let file = artifact("actors.mjs", b"new code");
    assert!(
        install_file(
            root.path(),
            &file,
            stream::iter([Ok(Bytes::from_static(b"wrong"))])
        )
        .await
        .is_err()
    );
    assert_eq!(
        tokio::fs::read(root.path().join("actors.mjs")).await?,
        b"old"
    );
    install_file(
        root.path(),
        &file,
        stream::iter([
            Ok(Bytes::from_static(b"new ")),
            Ok(Bytes::from_static(b"code")),
        ]),
    )
    .await?;
    assert_eq!(
        tokio::fs::read(root.path().join("actors.mjs")).await?,
        b"new code"
    );
    Ok(())
}

#[tokio::test]
async fn a_root_marked_with_its_bundle_is_not_downloaded_again() -> Result<()> {
    use google_cloud_auth::credentials::anonymous;

    let root = tempfile::tempdir()?;
    let bundle = ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![artifact("actors.mjs", b"code")],
        disk: None,
    };
    tokio::fs::write(root.path().join(MARKER), bundle.key()).await?;
    let unreachable = Storage::builder()
        .with_endpoint("http://127.0.0.1:1")
        .with_credentials(anonymous::Builder::new().build())
        .build()
        .await?;

    bundle.install(root.path(), &unreachable, None).await?;

    tokio::fs::write(root.path().join(MARKER), "another bundle").await?;
    assert!(!bundle.installed_in(root.path()).await);
    Ok(())
}

#[tokio::test]
async fn interrupted_code_downloads_preserve_existing_files_and_remove_staging() -> Result<()> {
    let root = tempfile::tempdir()?;
    tokio::fs::write(root.path().join("actors.mjs"), b"old").await?;
    let result = install_file(
        root.path(),
        &artifact("actors.mjs", b"new code"),
        stream::iter([
            Ok(Bytes::from_static(b"new ")),
            Err(anyhow::anyhow!("download interrupted")),
        ]),
    )
    .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("download interrupted")
    );
    assert_eq!(
        tokio::fs::read(root.path().join("actors.mjs")).await?,
        b"old"
    );
    assert_eq!(std::fs::read_dir(root.path())?.count(), 1);
    Ok(())
}

#[tokio::test]
async fn artifact_paths_cannot_escape_the_sandbox_code_directory() -> Result<()> {
    let root = tempfile::tempdir()?;
    for path in [
        "../outside.mjs",
        "/outside.mjs",
        "nested/../../outside.mjs",
        MARKER,
    ] {
        assert!(
            install_file(
                root.path(),
                &artifact(path, b"code"),
                stream::iter([Ok(Bytes::from_static(b"code"))])
            )
            .await
            .is_err()
        );
    }
    Ok(())
}

fn checksum(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(aws_lc_rs::digest::digest(&SHA256, bytes).as_ref())
}

#[test]
fn python_code_manifests_include_the_entrypoint_and_installed_dependencies() -> Result<()> {
    let manifest = ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![
            artifact("actors.pyz", b"code"),
            artifact("python/dependency/module.so", b"native"),
        ],
        disk: None,
    };
    let decoded = ActorBundle::decode(&manifest.encode()?)?;
    assert_eq!(decoded.entrypoint()?, "actors.pyz");
    assert_eq!(decoded.files.len(), 2);
    Ok(())
}

#[tokio::test]
async fn node_cache_hits_skip_gcs_and_misses_fill_the_cache() -> Result<()> {
    use axum::{Router, extract::Path as UrlPath, http::StatusCode, routing::get};
    use google_cloud_auth::credentials::anonymous;

    let cached = artifact("actors.mjs", b"cached");
    let missing = artifact("python/1.py", b"code");
    let gcs_requests = Arc::new(AtomicUsize::new(0));
    let gcs = Router::new().fallback({
        let gcs_requests = gcs_requests.clone();
        move || {
            gcs_requests.fetch_add(1, Ordering::SeqCst);
            async { ([("x-goog-generation", "123")], "code") }
        }
    });
    let uploads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let hit = cached.sha256.clone();
    let cache = Router::new().route(
        "/code/{digest}",
        get(move |UrlPath(digest): UrlPath<String>| {
            let found = digest == hit;
            async move {
                if found {
                    Ok("cached")
                } else {
                    Err(StatusCode::NOT_FOUND)
                }
            }
        })
        .put({
            let uploads = uploads.clone();
            move |UrlPath(digest): UrlPath<String>, body: Bytes| {
                uploads.lock().unwrap().push((digest, body));
                async { StatusCode::CREATED }
            }
        }),
    );
    let (gcs_url, _gcs) = serve(gcs).await?;
    let (cache_url, _cache) = serve(cache).await?;
    let storage = Storage::builder()
        .with_endpoint(gcs_url)
        .with_credentials(anonymous::Builder::new().build())
        .build()
        .await?;
    let client = crate::node_cache::NodeCacheConnection::new(&cache_url)?
        .authorize(crate::control_plane::HostAuthorization::fixed("token")?);
    let bundle = ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![cached, missing.clone()],
        disk: None,
    };
    let root = tempfile::tempdir()?;

    assert_eq!(
        bundle.install(root.path(), &storage, Some(&client)).await?,
        1
    );

    assert_eq!(gcs_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        tokio::fs::read(root.path().join("actors.mjs")).await?,
        b"cached"
    );
    assert_eq!(
        tokio::fs::read(root.path().join("python/1.py")).await?,
        b"code"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while uploads.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(
        *uploads.lock().unwrap(),
        vec![(missing.sha256, Bytes::from_static(b"code"))]
    );
    Ok(())
}

async fn serve(
    routes: axum::Router,
) -> Result<(
    String,
    tokio_util::task::AbortOnDropHandle<std::io::Result<()>>,
)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, routes).await });
    Ok((url, tokio_util::task::AbortOnDropHandle::new(server)))
}

#[test]
fn a_disk_travels_with_the_bundle_and_its_absence_changes_no_encoding() -> Result<()> {
    let mut bundle = ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![artifact("actors.mjs", b"code")],
        disk: None,
    };
    let encoded = bundle.encode()?;
    assert!(!String::from_utf8(URL_SAFE_NO_PAD.decode(&encoded[4..])?)?.contains("disk"));
    bundle.disk = Some(DeploymentDisk {
        bucket: "code-bucket".into(),
        object: "artifacts/1/disk.squashfs".into(),
        generation: 7,
        sha256: checksum(b"disk"),
    });
    let decoded = ActorBundle::decode(&bundle.encode()?)?;
    assert_eq!(decoded.disk.map(|disk| disk.generation), Some(7));
    bundle.disk.as_mut().unwrap().generation = 0;
    assert!(bundle.encode().is_err());
    assert!(validate_path(".environment/usr/bin/git").is_err());
    Ok(())
}

#[test]
fn the_key_matches_the_one_the_sdk_writes_on_a_disk() {
    let bundle = ActorBundle {
        bucket: "code-bucket".into(),
        files: vec![artifact("lib/a.js", b"a"), artifact("actors.mjs", b"code")],
        disk: None,
    };
    assert_eq!(bundle.key(), "e77wCUqVgxPEpHWSTAcwI7sFgHg--YsRXzwnEM9EKkc");
}
