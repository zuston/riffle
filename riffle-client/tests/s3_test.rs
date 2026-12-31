//! Run with `cargo test -p riffle-client --features s3-test --test s3_test --locked`.
//! s3s-fs, the coordinator, the worker and the client share this test process.

use std::collections::{HashMap, HashSet};
use std::env;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use aws_sdk_s3::config::{Credentials, Region};
use bytes::Bytes;
use futures::{TryFutureExt, TryStreamExt};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as HttpServer;
use riffle_client::{
    Endpoint, ManagerRpcService, ReadTaskInfo, ShuffleKey, ShuffleManager,
    ShuffleManagerServiceServer, ShuffleReader, ShuffleWriter, WriteTaskInfo,
};
use riffle_coordinator::config::Config as CoordinatorConfig;
use riffle_coordinator::coordinator::Coordinator;
use riffle_server::app_manager::application_identifier::ApplicationId;
use riffle_server::config::{Config, RuntimeConfig, S3StoreConfig, StorageType};
use riffle_server::grpc::protobuf::uniffle::{
    shuffle_server_client::ShuffleServerClient, GetLocalShuffleIndexRequest,
    ListRemoteFileSetRequest, StatusCode,
};
use riffle_server::server::Server;
use s3s::auth::SimpleAuth;
use s3s::service::S3ServiceBuilder;
use s3s_fs::FileSystem;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Mutex};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::TcpListenerStream;

const BUCKET: &str = "riffle-test";
const APP_ID: &str = "memory-localfile-s3-test";
const ACCESS_KEY: &str = "RIFFLETEST";
const SECRET_KEY: &str = "riffle-test-only-secret";
const REGION: &str = "us-east-1";
const SPILL_BYTES: u64 = 128;
const S3_SPILL_BYTES: u64 = 512;

#[derive(Clone, Copy)]
enum SpillMode {
    Direct,
    Async,
}

#[tokio::test]
async fn memory_localfile_s3_test() -> Result<()> {
    run_s3_test(SpillMode::Direct).await
}

#[tokio::test]
async fn memory_localfile_s3_test_async_spill() -> Result<()> {
    run_s3_test(SpillMode::Async).await
}

async fn run_s3_test(mode: SpillMode) -> Result<()> {
    // Each cluster has its own S3 endpoint, but OpenDAL reads it from the process environment.
    static S3_TEST_LOCK: Mutex<()> = Mutex::const_new(());
    let _guard = S3_TEST_LOCK.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);

    env::set_var("WORKER_IP", "127.0.0.1");
    env::set_var("AWS_ENDPOINT_URL_S3", &endpoint);
    env::set_var("AWS_ACCESS_KEY_ID", ACCESS_KEY);
    env::set_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY);
    env::set_var("AWS_REGION", REGION);
    env::set_var("AWS_CONFIG_FILE", "/dev/null");
    env::set_var("AWS_SHARED_CREDENTIALS_FILE", "/dev/null");
    env::set_var("AWS_EC2_METADATA_DISABLED", "true");
    env::remove_var("AWS_SESSION_TOKEN");

    let direct_s3_client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .endpoint_url(endpoint)
            .credentials_provider(Credentials::new(ACCESS_KEY, SECRET_KEY, None, None, "test"))
            .region(Region::new(REGION))
            .force_path_style(true)
            .build(),
    );
    // Dropping the server future closes the listener and all active connections.
    tokio::select! {
        result = serve_s3(listener) => {
            result.context("serving S3 requests")?;
            bail!("S3 server stopped before the test finished")
        }
        result = timeout(Duration::from_secs(45), write_read(&direct_s3_client, mode)) => {
            result.context("MEMORY_LOCALFILE_S3 <write + read> timed out")?
        }
    }
}

async fn serve_s3(listener: TcpListener) -> Result<()> {
    let root = tempfile::tempdir()?;
    let fs = FileSystem::new(root.path()).map_err(s3s::S3Error::from)?;
    let mut builder = S3ServiceBuilder::new(fs);
    builder.set_auth(SimpleAuth::from_single(ACCESS_KEY, SECRET_KEY));
    let service = builder.build();
    let http = HttpServer::new(TokioExecutor::new());
    TcpListenerStream::new(listener)
        .try_for_each_concurrent(None, |socket| {
            http.serve_connection(TokioIo::new(socket), service.clone())
                .map_err(std::io::Error::other)
        })
        .await?;
    Ok(())
}

async fn start_cluster(local_path: String, mode: SpillMode) -> Result<(Coordinator, Server)> {
    let coordinator = Coordinator::start(CoordinatorConfig {
        grpc_port: 0,
        http_port: 0,
        max_assignment_servers: 1,
        ..Default::default()
    })
    .await?;
    let quorum = format!("127.0.0.1:{}", coordinator.grpc_addr().port());
    let mut config = Config::create_mem_localfile_config(0, "1M".into(), local_path);
    config.http_port = 0;
    config.coordinator_quorum = vec![quorum];
    config.heartbeat_interval_seconds = 1;
    config.runtime_config = RuntimeConfig {
        read_thread_num: 1,
        localfile_write_thread_num: 1,
        remote_store_thread_num: 1,
        http_thread_num: 1,
        default_thread_num: 1,
        dispatch_thread_num: 1,
        read_ahead_thread_number: 1,
    };
    config.store_type = StorageType::MEMORY_LOCALFILE_S3;
    config.s3_store = Some(S3StoreConfig {
        root: format!("s3://{BUCKET}/shuffle"),
        max_concurrency: 2,
        io_timeout_sec: 5,
        multipart_upload: Default::default(),
    });
    config.hybrid_store.memory_single_buffer_max_spill_size = Some(format!("{SPILL_BYTES}B"));
    match mode {
        SpillMode::Direct => {
            config.hybrid_store.memory_spill_to_cold_threshold_size =
                Some(format!("{S3_SPILL_BYTES}B"));
        }
        SpillMode::Async => {
            config.hybrid_store.memory_spill_to_cold_threshold_size = None;
            let local = config
                .localfile_store
                .as_mut()
                .context("missing local store")?;
            local.single_partition_file_size_threshold = Some(
                format!("{S3_SPILL_BYTES}B")
                    .parse()
                    .map_err(anyhow::Error::msg)?,
            );
            local.async_spill = Some(Default::default());
        }
    }
    let server = Server::start(config).await?;
    while coordinator.cluster_manager().list_available(&[]).is_empty() {
        sleep(Duration::from_millis(50)).await;
    }

    Ok((coordinator, server))
}

async fn write_read(direct_s3_client: &aws_sdk_s3::Client, mode: SpillMode) -> Result<()> {
    direct_s3_client
        .create_bucket()
        .bucket(BUCKET)
        .send()
        .await?;
    let local_dir = tempfile::tempdir()?;
    let (coordinator, server) = start_cluster(local_dir.path().display().to_string(), mode).await?;
    let quorum = format!("127.0.0.1:{}", coordinator.grpc_addr().port());
    let service = ManagerRpcService::new();
    let manager = service
        .create_shuffle_manager(
            APP_ID,
            "test",
            HashMap::from([
                ("riffle.client.coordinator.quorum".into(), quorum),
                ("riffle.client.assignment.serverNumber".into(), "1".into()),
            ]),
        )
        .await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint: Endpoint = listener.local_addr()?.to_string().parse()?;
    let (shutdown, stopped) = oneshot::channel();
    let rpc = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(ShuffleManagerServiceServer::new(service))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });

    let local_app_dir = local_dir.path().join(APP_ID);
    let result = do_write_and_read(
        endpoint,
        &manager,
        &server,
        direct_s3_client,
        mode,
        &local_app_dir,
    )
    .await;
    manager.close().await?;
    // App cleanup runs asynchronously after unregistration.
    while local_app_dir.try_exists()?
        || !direct_s3_client
            .list_objects_v2()
            .bucket(BUCKET)
            .send()
            .await?
            .contents()
            .is_empty()
    {
        sleep(Duration::from_millis(50)).await;
    }
    let _ = shutdown.send(());
    rpc.await??;
    server.shutdown().await?;
    coordinator.shutdown().await?;
    result
}

async fn do_write_and_read(
    endpoint: Endpoint,
    manager: &ShuffleManager,
    server: &Server,
    s3_client: &aws_sdk_s3::Client,
    mode: SpillMode,
    local_app_dir: &Path,
) -> Result<()> {
    // The first two blocks exceed 512 B after compression. Each goes straight to S3
    // or fills a local file first. The last two stay on disk and in memory respectively.
    let mut expected = vec![
        (0..512u16).flat_map(u16::to_le_bytes).collect::<Bytes>(),
        (0..512u16).rev().flat_map(u16::to_le_bytes).collect(),
        (0..=255u8).collect(),
        Bytes::from_static(b"in memory"),
    ];
    let apps = server.app_manager();
    for (map_id, data) in expected.iter().enumerate() {
        let mut writer = ShuffleWriter::new(
            APP_ID.into(),
            endpoint.clone(),
            WriteTaskInfo {
                job_id: 1,
                stage_id: 1,
                map_id,
                attempt_id: 0,
                num_mappers: expected.len(),
                num_partitions: 1,
            },
        )
        .await?;
        writer.write(0, data.clone()).await?;
        writer.finish().await?;
        // Commit each memory spill before starting the next mapper so file IDs are deterministic.
        while apps.store_memory_spill_event_num()? != 0 {
            sleep(Duration::from_millis(20)).await;
        }
    }

    let app = apps
        .get_app(&ApplicationId::from(APP_ID))
        .context("missing shuffle app")?;
    if matches!(mode, SpillMode::Async) {
        // The local spill callback decrements localfile_bytes after deleting data and index.
        timeout(Duration::from_secs(15), async {
            while app.stats_snapshot().localfile_bytes > S3_SPILL_BYTES {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .with_context(|| {
            format!(
                "local files did not finish spilling: {:?}",
                app.stats_snapshot()
            )
        })?;
    }
    let stats = app.stats_snapshot();
    ensure!(
        (1..=SPILL_BYTES).contains(&stats.memory_bytes)
            && (SPILL_BYTES + 1..=S3_SPILL_BYTES).contains(&stats.localfile_bytes)
            && stats.object_bytes > 2 * S3_SPILL_BYTES,
        "expected data in memory, on local disk and in S3: {stats:?}"
    );
    let files = s3_client
        .list_objects_v2()
        .bucket(BUCKET)
        .prefix(format!("shuffle/{APP_ID}/"))
        .send()
        .await?;
    ensure!(
        files.contents().len() == 2
            && files
                .contents()
                .iter()
                .all(|o| o.key().is_some_and(|key| key.ends_with(".rfl"))),
        "expected two spills in S3, got {:?}",
        files.contents()
    );

    let shuffle_id = manager
        .find_shuffle_id(ShuffleKey::JobIdAndStageId(1, 1))
        .context("missing shuffle ID")?;
    let mut worker =
        ShuffleServerClient::connect(format!("http://127.0.0.1:{}", server.config().grpc_port))
            .await?;
    let index = worker
        .get_local_shuffle_index(GetLocalShuffleIndexRequest {
            app_id: APP_ID.into(),
            shuffle_id: shuffle_id as i32,
            partition_id: 0,
            partition_num: 1,
            partition_num_per_range: 1,
        })
        .await?
        .into_inner();
    let remaining_id = match mode {
        SpillMode::Direct => 0,
        SpillMode::Async => 2,
    };
    ensure!(
        index.status == StatusCode::Success as i32,
        "{}",
        index.ret_msg
    );
    assert_eq!(index.storage_ids, [remaining_id]);
    assert_eq!(index.data_file_len, stats.localfile_bytes as i64);
    let partition = local_app_dir.join(format!("{shuffle_id}/partition-0"));
    for id in 0..=remaining_id {
        for ext in ["data", "index"] {
            let path = partition.join(format!("{id}.{ext}"));
            assert_eq!(path.try_exists()?, id == remaining_id, "{}", path.display());
        }
    }

    let listing = worker
        .list_remote_file_set(ListRemoteFileSetRequest {
            app_id: APP_ID.into(),
            shuffle_id: shuffle_id as i32,
            partition_id: 0,
        })
        .await?
        .into_inner();
    ensure!(
        listing.status == StatusCode::Success as i32
            && listing.root == format!("s3://{BUCKET}/shuffle")
            && listing.files.len() == files.contents().len(),
        "unexpected remote file listing: {listing:?}"
    );
    let relative_keys: HashSet<_> = files
        .contents()
        .iter()
        .filter_map(|object| object.key()?.strip_prefix("shuffle/"))
        .collect();
    let listed_keys: HashSet<_> = listing
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect();
    ensure!(
        listed_keys == relative_keys,
        "expected {relative_keys:?}, got {listed_keys:?}"
    );
    assert_eq!(
        listing
            .files
            .iter()
            .map(|file| file.data_length)
            .sum::<i64>(),
        stats.object_bytes as i64
    );

    let reader = ShuffleReader::new(
        APP_ID.into(),
        endpoint,
        ReadTaskInfo {
            job_id: 1,
            upstream_stage_id: 1,
            partitions: vec![0],
        },
    )
    .await?;
    let mut actual: Vec<_> = reader
        .stream()
        .map_ok(|record| record.data)
        .try_collect()
        .await?;
    actual.sort_unstable();
    expected.sort_unstable();
    ensure!(actual == expected, "shuffle records did not round-trip");

    Ok(())
}
