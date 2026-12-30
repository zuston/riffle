// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use bytes::{Buf, Bytes, BytesMut};
use bytesize::ByteSize;
use croaring::{JvmLegacy, Treemap};
use riffle_server::app_manager::application_identifier::ApplicationId;
use riffle_server::app_manager::partition_identifier::PartitionUId;
use riffle_server::app_manager::request_context::{ReadingOptions, ReadingViewContext, RpcType};
use riffle_server::app_manager::AppManagerRef;
use riffle_server::config::{Config, RuntimeConfig};
use riffle_server::grpc::protobuf::uniffle::shuffle_server_client::ShuffleServerClient;
use riffle_server::grpc::protobuf::uniffle::{
    GetLocalShuffleDataRequest, GetLocalShuffleIndexRequest, GetMemoryShuffleDataRequest,
    GetShuffleResultRequest, PartitionToBlockIds, ReportShuffleResultRequest, RequireBufferRequest,
    SendShuffleDataRequest, ShuffleBlock, ShuffleData, ShuffleRegisterRequest,
};
use riffle_server::id_layout::DEFAULT_BLOCK_ID_LAYOUT;
use riffle_server::store::index_codec::{IndexCodec, INDEX_BLOCK_SIZE};
use riffle_server::urpc::client::UrpcClient;
use riffle_server::urpc::command::GetLocalDataRequestCommand;
use std::collections::HashSet;
use std::time::Duration;

async fn shuffle_testing(config: &Config, app_ref: AppManagerRef) -> anyhow::Result<()> {
    let grpc_port = config.grpc_port;
    let urpc_port = config.urpc_port;

    let mut grpc_client =
        match ShuffleServerClient::connect(format!("http://{}:{}", "0.0.0.0", grpc_port)).await {
            Ok(client) => client,
            Err(e) => {
                // Handle the error, e.g., by panicking or logging it.
                panic!("Failed to connect: {}", e);
            }
        };
    let mut urpc_client = match urpc_port {
        None => None,
        Some(port) => Some(UrpcClient::connect("0.0.0.0", port as usize).await?),
    };

    let app_id = ApplicationId::mock();
    let raw_app_id = app_id.to_string();
    let register_response = grpc_client
        .register_shuffle(ShuffleRegisterRequest {
            app_id: raw_app_id.clone(),
            shuffle_id: 0,
            partition_ranges: vec![],
            remote_storage: None,
            user: "".to_string(),
            shuffle_data_distribution: 1,
            max_concurrency_per_partition_to_write: 10,
            merge_context: None,
            properties: Default::default(),
        })
        .await?
        .into_inner();
    assert_eq!(register_response.status, 0);

    let mut all_bytes_data = BytesMut::new();
    let mut block_ids = vec![];

    let batch_size = 30;
    let data = b"hello world";
    for idx in 0..batch_size {
        block_ids.push(idx as i64);

        let len = data.len();

        all_bytes_data.extend_from_slice(data);

        let buffer_required_resp = grpc_client
            .require_buffer(RequireBufferRequest {
                require_size: len as i32,
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                partition_ids: vec![],
            })
            .await?
            .into_inner();

        assert_eq!(0, buffer_required_resp.status);

        let response = grpc_client
            .send_shuffle_data(SendShuffleDataRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                require_buffer_id: buffer_required_resp.require_buffer_id,
                shuffle_data: vec![ShuffleData {
                    partition_id: idx,
                    block: vec![ShuffleBlock {
                        block_id: idx as i64,
                        length: len as i32,
                        uncompress_length: 0,
                        crc: 0,
                        data: Bytes::copy_from_slice(data),
                        task_attempt_id: 0,
                    }],
                }],
                timestamp: 0,
                stage_attempt_number: 0,
                combined_shuffle_data: None,
            })
            .await?;

        let response = response.into_inner();
        assert_eq!(0, response.status);

        // report the finished block ids
        let partition_id = idx;
        let block_id = DEFAULT_BLOCK_ID_LAYOUT.get_block_id(1, partition_id as i64, 1);
        grpc_client
            .report_shuffle_result(ReportShuffleResultRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                task_attempt_id: 0,
                bitmap_num: 0,
                partition_to_block_ids: vec![PartitionToBlockIds {
                    partition_id: idx,
                    block_ids: vec![block_id],
                }],
                partition_stats: vec![],
            })
            .await?;
    }

    tokio::time::sleep(Duration::from_secs(1)).await;

    // check from the riffle-server point
    assert_eq!(1, app_ref.get_app_count());
    let app = app_ref.get_app(&app_id).unwrap();
    let uid = PartitionUId::new(&app_id, 0, 0);
    let response = app
        .select(ReadingViewContext {
            uid: uid.clone(),
            storage_id: 0,
            reading_options: ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(-1, 10000000),
            task_ids_filter: None,
            rpc_source: RpcType::GRPC,
            read_ahead_client_enabled: false,
            sequential: false,
            read_ahead_batch_number: None,
            read_ahead_batch_size: None,
            localfile_next_read_segments: vec![],
            task_id: 0,
            io_mode: Default::default(),
        })
        .await?;
    let mut total_partition_len = 0;
    let xdata = response.from_memory();
    total_partition_len += xdata.data.len();
    let response = app
        .select(ReadingViewContext {
            uid: uid.clone(),
            storage_id: 0,
            reading_options: ReadingOptions::FILE_OFFSET_AND_LEN(0, data.len() as i64),
            task_ids_filter: None,
            rpc_source: RpcType::GRPC,
            read_ahead_client_enabled: false,
            sequential: false,
            read_ahead_batch_number: None,
            read_ahead_batch_size: None,
            localfile_next_read_segments: vec![],
            task_id: 0,
            io_mode: Default::default(),
        })
        .await?;
    let xdata = response.from_local();
    total_partition_len += xdata.len();
    assert_eq!(data.len(), total_partition_len);

    let mut accepted_block_ids = HashSet::new();
    let mut accepted_data_bytes = BytesMut::new();

    let mut grpc_accepted_data_bytes_from_localfile = BytesMut::new();
    let mut urpc_accepted_data_bytes_from_localfile = BytesMut::new();

    // firstly. read from the memory
    for idx in 0..batch_size {
        let block_id_result = grpc_client
            .get_shuffle_result(GetShuffleResultRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                partition_id: idx,
                block_id_layout: None,
            })
            .await?
            .into_inner();

        assert_eq!(0, block_id_result.status);

        let block_id_bitmap =
            Treemap::deserialize::<JvmLegacy>(&*block_id_result.serialized_bitmap);
        assert_eq!(1, block_id_bitmap.iter().count());
        for entry in block_id_bitmap.iter() {
            assert_eq!(
                idx as i64,
                DEFAULT_BLOCK_ID_LAYOUT.get_partition_id(entry as i64)
            );
        }

        let response_data = grpc_client
            .get_memory_shuffle_data(GetMemoryShuffleDataRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                partition_id: idx,
                last_block_id: -1,
                read_buffer_size: 10000000,
                timestamp: 0,
                serialized_expected_task_ids_bitmap: Default::default(),
            })
            .await?;
        let response = response_data.into_inner();
        let segments = response.shuffle_data_block_segments;
        for segment in segments {
            accepted_block_ids.insert(segment.block_id);
        }
        let data = response.data;
        accepted_data_bytes.extend_from_slice(&data);
    }

    // secondly, read from the localfile
    for idx in 0..batch_size {
        let local_index_data = grpc_client
            .get_local_shuffle_index(GetLocalShuffleIndexRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                partition_id: idx,
                partition_num_per_range: 1,
                partition_num: 0,
            })
            .await?;

        let index = local_index_data.into_inner();
        let mut bytes = index.index_data;
        if bytes.is_empty() {
            assert!(index.storage_ids.is_empty());
            continue;
        }
        assert_eq!(index.storage_ids, [0]);
        // index_bytes_holder.put_i64(next_offset);
        // index_bytes_holder.put_i32(length);
        // index_bytes_holder.put_i32(uncompress_len);
        // index_bytes_holder.put_i64(crc);
        // index_bytes_holder.put_i64(block_id);
        // index_bytes_holder.put_i64(task_attempt_id);
        bytes.get_i64();
        let len = bytes.get_i32();
        bytes.get_i32();
        bytes.get_i64();
        let id = bytes.get_i64();
        accepted_block_ids.insert(id);

        // getting the localfile data from the grpc
        let partitioned_local_data = grpc_client
            .get_local_shuffle_data(GetLocalShuffleDataRequest {
                app_id: raw_app_id.clone(),
                shuffle_id: 0,
                partition_id: idx,
                partition_num_per_range: 0,
                partition_num: 0,
                offset: 0,
                length: len,
                timestamp: 0,
                storage_id: index.storage_ids[0],
            })
            .await?;
        let data = partitioned_local_data.into_inner().data;
        accepted_data_bytes.extend_from_slice(&data);
        grpc_accepted_data_bytes_from_localfile.extend_from_slice(&data);

        if let Some(u_client) = &mut urpc_client {
            let data = u_client
                .get_local_shuffle_data(GetLocalDataRequestCommand {
                    request_id: 0,
                    app_id: raw_app_id.clone(),
                    shuffle_id: 0,
                    partition_id: idx,
                    partition_num_per_range: 0,
                    partition_num: 0,
                    offset: 0,
                    length: len,
                    timestamp: 0,
                })
                .await?;

            // split the getting request into 2 requests
            let data_1 = u_client
                .get_local_shuffle_data(GetLocalDataRequestCommand {
                    request_id: 0,
                    app_id: raw_app_id.clone(),
                    shuffle_id: 0,
                    partition_id: idx,
                    partition_num_per_range: 0,
                    partition_num: 0,
                    offset: 0,
                    length: len - 1,
                    timestamp: 0,
                })
                .await?;
            let data_2 = u_client
                .get_local_shuffle_data(GetLocalDataRequestCommand {
                    request_id: 0,
                    app_id: raw_app_id.clone(),
                    shuffle_id: 0,
                    partition_id: idx,
                    partition_num_per_range: 0,
                    partition_num: 0,
                    offset: (len - 1) as i64,
                    length: 1,
                    timestamp: 0,
                })
                .await?;
            assert_eq!(len - 1, data_1.len() as i32);
            assert_eq!(1, data_2.len() as i32);
            urpc_accepted_data_bytes_from_localfile.extend_from_slice(&data);
        }
    }

    // check the block ids
    assert_eq!(batch_size as usize, accepted_block_ids.len());
    // assert_eq!(block_ids, accepted_block_ids.iter().collect());

    // check the shuffle data
    assert_eq!(all_bytes_data.freeze(), accepted_data_bytes.freeze());

    // check the grpc and urpc data from the localfile
    if !urpc_accepted_data_bytes_from_localfile.is_empty() {
        assert_eq!(
            grpc_accepted_data_bytes_from_localfile.freeze(),
            urpc_accepted_data_bytes_from_localfile.freeze()
        );
    }

    Ok(())
}

#[tokio::test]
async fn grpc_reads_multiple_files_for_one_partition() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config =
        Config::create_mem_localfile_config(0, "1M".into(), dir.path().display().to_string());
    config.coordinator_quorum.clear();
    config.http_port = 0;
    config.runtime_config = RuntimeConfig {
        read_thread_num: 1,
        localfile_write_thread_num: 1,
        remote_store_thread_num: 1,
        http_thread_num: 1,
        default_thread_num: 1,
        dispatch_thread_num: 1,
        read_ahead_thread_number: 1,
    };
    config.hybrid_store.memory_single_buffer_max_spill_size = Some("1B".into());
    let local = config.localfile_store.as_mut().unwrap();
    local.single_partition_file_size_threshold = Some(ByteSize::b(4));
    local.disk_high_watermark = 1.0;
    local.direct_io_append_enable = false;
    let server = riffle_server::server::Server::start(config).await?;
    let mut client =
        ShuffleServerClient::connect(format!("http://127.0.0.1:{}", server.config().grpc_port))
            .await?;
    let app_id = "multi-file";
    let registration = client
        .register_shuffle(ShuffleRegisterRequest {
            app_id: app_id.into(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(registration.status, 0);

    // Each request triggers a separate memory spill. Wait for its index before the next write.
    for (i, data) in [b"aa", b"bb", b"cc", b"dd", b"ee"].into_iter().enumerate() {
        let ticket = client
            .require_buffer(RequireBufferRequest {
                app_id: app_id.into(),
                require_size: 2,
                ..Default::default()
            })
            .await?
            .into_inner();
        assert_eq!(ticket.status, 0);
        let sent = client
            .send_shuffle_data(SendShuffleDataRequest {
                app_id: app_id.into(),
                require_buffer_id: ticket.require_buffer_id,
                shuffle_data: vec![ShuffleData {
                    partition_id: 0,
                    block: vec![ShuffleBlock {
                        block_id: i as i64,
                        data: Bytes::from_static(data),
                        length: 2,
                        uncompress_length: 2,
                        ..Default::default()
                    }],
                }],
                ..Default::default()
            })
            .await?
            .into_inner();
        assert_eq!(sent.status, 0);
        let expected_len = (i as i64 + 1) * 2;
        let mut index = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let index = client
                    .get_local_shuffle_index(GetLocalShuffleIndexRequest {
                        app_id: app_id.into(),
                        partition_num_per_range: 1,
                        partition_num: 1,
                        ..Default::default()
                    })
                    .await?
                    .into_inner();
                assert_eq!(index.status, 0);
                if index.data_file_len >= expected_len {
                    return Ok::<_, tonic::Status>(index);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        assert_eq!(index.data_file_len, expected_len);
        assert_eq!(index.storage_ids, [0, 1, 2][..=i / 2]);
        assert_eq!(index.index_data.len(), (i + 1) * INDEX_BLOCK_SIZE);
        for block in 0..=i {
            let entry = IndexCodec::decode(index.index_data.split_to(INDEX_BLOCK_SIZE))?;
            assert_eq!(entry.block_id, block as i64);
            assert_eq!(entry.offset, (block % 2 * 2) as i64);
        }
    }

    let read = |storage_id, length| GetLocalShuffleDataRequest {
        app_id: app_id.into(),
        storage_id,
        length,
        partition_num_per_range: 1,
        partition_num: 1,
        ..Default::default()
    };
    for (id, expected) in [(0, &b"aabb"[..]), (1, b"ccdd"), (2, b"ee")] {
        let response = client
            .get_local_shuffle_data(read(id, expected.len() as i32))
            .await?
            .into_inner();
        assert_eq!(response.status, 0);
        assert_eq!(response.data, expected);
    }
    for request in [read(-1, 2), read(3, 2), read(0, 5)] {
        let response = client.get_local_shuffle_data(request).await?.into_inner();
        assert_ne!(response.status, 0);
        assert!(response.data.is_empty());
    }
    drop(client);
    server.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::shuffle_testing;
    use anyhow::Result;
    use log::info;
    use riffle_server::config::{Config, RpcVersion, UrpcConfig, UrpcNetEngine};
    use riffle_server::server::Server;

    fn init_logger() {
        let _ = env_logger::builder().is_test(true).try_init();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shuffle_write_read_testing() -> Result<()> {
        run_shuffle_write_read_test(UrpcNetEngine::TOKIO).await
    }

    #[cfg(all(feature = "io-uring", target_os = "linux"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shuffle_write_read_with_uring_net_engine_testing() -> Result<()> {
        run_shuffle_write_read_test(UrpcNetEngine::URING).await
    }

    async fn run_shuffle_write_read_test(net_engine: UrpcNetEngine) -> Result<()> {
        init_logger();
        let temp_dir = tempfile::tempdir()?;
        let temp_path = temp_dir.path().to_str().unwrap().to_string();
        info!("temp file path: {} created", &temp_path);

        let mut config = Config::create_mem_localfile_config(0, "1G".to_string(), temp_path);
        config.urpc_port = Some(0);
        config.urpc_config = Some(UrpcConfig {
            get_index_rpc_version: RpcVersion::V1,
            streaming_parse_enabled: true,
            write_mode: Default::default(),
            net_engine,
        });
        config.hybrid_store.memory_single_buffer_max_spill_size = Some("1B".to_string());
        config.localfile_store.as_mut().unwrap().disk_high_watermark = 1.0;

        config.coordinator_quorum.clear();
        config.http_port = 0;
        let server = Server::start(config).await?;

        let app_manager = server.app_manager();
        assert_eq!(0, app_manager.store_memory_snapshot().await?.allocated());

        let result = shuffle_testing(server.config(), app_manager).await;
        server.shutdown().await?;
        result
    }
}
