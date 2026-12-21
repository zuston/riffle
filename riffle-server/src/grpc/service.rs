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

use crate::app_manager::app_configs::{AppConfigOptions, DataDistribution, RemoteStorageConfig};
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::{
    AcquireTicketContext, GetShuffleResultContext, ReadingIndexViewContext, ReadingOptions,
    ReadingViewContext, ReportShuffleResultContext, RpcType, WritingViewContext,
};
use crate::app_manager::AppManagerRef;
use crate::client_configs::ClientRssConf;
use crate::constant::StatusCode;
use crate::error::WorkerError;
use crate::grpc::protobuf::uniffle::shuffle_server_internal_server::ShuffleServerInternal;
use crate::grpc::protobuf::uniffle::shuffle_server_server::ShuffleServer;
use crate::grpc::protobuf::uniffle::{
    AppHeartBeatRequest, AppHeartBeatResponse, CancelDecommissionRequest,
    CancelDecommissionResponse, CombinedShuffleData, DecommissionRequest, DecommissionResponse,
    FinishShuffleRequest, FinishShuffleResponse, GetLocalShuffleDataRequest,
    GetLocalShuffleDataResponse, GetLocalShuffleIndexRequest, GetLocalShuffleIndexResponse,
    GetMemoryShuffleDataRequest, GetMemoryShuffleDataResponse, GetShuffleResultForMultiPartRequest,
    GetShuffleResultForMultiPartResponse, GetShuffleResultRequest, GetShuffleResultResponse,
    ListRemoteFileSetRequest, ListRemoteFileSetResponse, ReportShuffleResultRequest,
    ReportShuffleResultResponse, RequireBufferRequest, RequireBufferResponse,
    SendShuffleDataRequest, SendShuffleDataResponse, SetWorkerDrainRequest, SetWorkerDrainResponse,
    ShuffleCommitRequest, ShuffleCommitResponse, ShuffleData, ShuffleRegisterRequest,
    ShuffleRegisterResponse, ShuffleUnregisterByAppIdRequest,
    ShuffleUnregisterByAppIdResponse, ShuffleUnregisterRequest, ShuffleUnregisterResponse,
    TaskAttemptIdToRecords,
};
use crate::id_layout::to_layout;
use crate::metric::{
    GRPC_BUFFER_REQUIRE_PROCESS_TIME, GRPC_GET_LOCALFILE_DATA_LATENCY,
    GRPC_GET_LOCALFILE_DATA_PROCESS_TIME, GRPC_GET_LOCALFILE_DATA_TRANSPORT_TIME,
    GRPC_GET_LOCALFILE_INDEX_LATENCY, GRPC_GET_MEMORY_DATA_FREEZE_PROCESS_TIME,
    GRPC_GET_MEMORY_DATA_PROCESS_TIME, GRPC_GET_MEMORY_DATA_TRANSPORT_TIME,
    GRPC_SEND_DATA_PROCESS_TIME, GRPC_SEND_DATA_TRANSPORT_TIME, RPC_BATCH_BYTES_OPERATION,
    RPC_BATCH_DATA_BYTES_HISTOGRAM, TOTAL_MEMORY_USED,
};
use crate::server_state_manager::{ServerState, ServerStateManager, TransitionReason};
use crate::store::{Block, PartitionedData, ResponseDataIndex};
use crate::util;
use await_tree::{span, InstrumentAwait};
use bytes::Bytes;
use croaring::{JvmLegacy, Treemap};
use fastrace::future::FutureExt;
use fastrace::trace;
use log::{debug, error, info, warn};
use std::collections::HashMap;
use tokio::time::Instant;
use tonic::{Request, Response, Status};

/// Use the maximum value for HTTP/2 connection window size to avoid deadlock among multiplexed
/// streams on the same connection.
pub const MAX_CONNECTION_WINDOW_SIZE: u32 = (1 << 31) - 1;
/// Use a large value for HTTP/2 stream window size to improve the performance of remote exchange,
/// as we don't rely on this for back-pressure.
pub const STREAM_WINDOW_SIZE: u32 = 32 * 1024 * 1024; // 32 MB

#[derive(Clone)]
pub struct DefaultShuffleServer {
    app_manager_ref: AppManagerRef,
    server_state_manager: ServerStateManager,
}

impl DefaultShuffleServer {
    pub fn from(
        app_manager_ref: AppManagerRef,
        server_state_manager: &ServerStateManager,
    ) -> DefaultShuffleServer {
        DefaultShuffleServer {
            app_manager_ref,
            server_state_manager: server_state_manager.clone(),
        }
    }

    fn unpack_shuffle_data(req: SendShuffleDataRequest) -> anyhow::Result<Vec<PartitionedData>> {
        match req.combined_shuffle_data {
            None => Ok(req
                .shuffle_data
                .into_iter()
                .map(PartitionedData::from)
                .collect::<Vec<PartitionedData>>()),
            Some(combined) => {
                let CombinedShuffleData {
                    partition_ids,
                    partition_block_counts,
                    block_ids,
                    lengths,
                    uncompress_lengths,
                    crcs,
                    task_attempt_ids,
                    combined_data,
                } = combined;

                let total_blocks = block_ids.len();
                if lengths.len() != total_blocks
                    || uncompress_lengths.len() != total_blocks
                    || crcs.len() != total_blocks
                    || task_attempt_ids.len() != total_blocks
                {
                    anyhow::bail!("Inconsistent block-level lengths");
                }

                if partition_ids.len() != partition_block_counts.len() {
                    anyhow::bail!("Mismatch between partition_ids and partition_block_counts");
                }

                let mut offset = 0;
                let mut block_idx = 0;
                let mut result = Vec::with_capacity(partition_ids.len());

                for (i, &pid) in partition_ids.iter().enumerate() {
                    let block_count = partition_block_counts[i] as usize;
                    let mut blocks = Vec::with_capacity(block_count);

                    for _ in 0..block_count {
                        if block_idx >= total_blocks {
                            anyhow::bail!("block index out of bounds");
                        }

                        let len = lengths[block_idx] as usize;
                        let end = offset + len;
                        if end > combined_data.len() {
                            anyhow::bail!("combined_data out of bounds");
                        }

                        let block = Block {
                            block_id: block_ids[block_idx],
                            length: len as i32,
                            uncompress_length: uncompress_lengths[block_idx],
                            crc: crcs[block_idx],
                            task_attempt_id: task_attempt_ids[block_idx],
                            data: combined_data.slice(offset..end),
                        };

                        blocks.push(block);
                        offset = end;
                        block_idx += 1;
                    }

                    result.push(PartitionedData {
                        partition_id: pid,
                        blocks,
                    });
                }

                if block_idx != total_blocks {
                    anyhow::bail!("Not all blocks were consumed");
                }

                Ok(result)
            }
        }
    }

    fn unpack_to_shuffle_result(
        req: ReportShuffleResultRequest,
    ) -> anyhow::Result<ReportShuffleResultContext> {
        let app_id = req.app_id.as_str();
        let shuffle_id = req.shuffle_id;

        let mut block_ids = HashMap::new();
        for partition_to_block_id in req.partition_to_block_ids {
            block_ids.insert(
                partition_to_block_id.partition_id,
                partition_to_block_id.block_ids,
            );
        }

        let mut record_numbers = HashMap::new();
        let mut client_task_attempt_id = -1i64;
        for partition_stat in req.partition_stats {
            let pid = partition_stat.partition_id;
            // 1. assume only having one record_number for one partition in this request
            // 2. assume the task_attempt_ids are all same for the same request
            let len = partition_stat.task_attempt_id_to_records.len();
            if len != 1 {
                return Err(anyhow::anyhow!(
                    "Unexcepted {} task_attempt_id_to_records for app: {}",
                    len,
                    app_id
                ));
            }
            let record = partition_stat.task_attempt_id_to_records.first().unwrap();
            client_task_attempt_id = record.task_attempt_id;
            record_numbers.insert(pid, record.record_number);
        }

        Ok(ReportShuffleResultContext::new(
            shuffle_id,
            client_task_attempt_id,
            block_ids,
            record_numbers,
        ))
    }
}

#[tonic::async_trait]
impl ShuffleServerInternal for DefaultShuffleServer {
    async fn set_worker_drain(
        &self,
        request: Request<SetWorkerDrainRequest>,
    ) -> Result<Response<SetWorkerDrainResponse>, Status> {
        let req = request.into_inner();
        if req.pod_uid.is_empty()
            || std::env::var("RIFFLE_POD_UID").ok().as_ref() != Some(&req.pod_uid)
        {
            return Err(Status::failed_precondition("Worker Pod UID does not match"));
        }
        let count = self.server_state_manager.set_operator_drain(req.draining);
        Ok(Response::new(SetWorkerDrainResponse {
            active_applications: count as u64,
        }))
    }

    async fn decommission(
        &self,
        request: Request<DecommissionRequest>,
    ) -> Result<Response<DecommissionResponse>, Status> {
        self.server_state_manager
            .as_state(ServerState::DECOMMISSIONING, TransitionReason::ADMIN_GRPC);
        Ok(Response::new(DecommissionResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }

    async fn cancel_decommission(
        &self,
        request: Request<CancelDecommissionRequest>,
    ) -> Result<Response<CancelDecommissionResponse>, Status> {
        self.server_state_manager.as_state(
            ServerState::CANCEL_DECOMMISSION,
            TransitionReason::ADMIN_GRPC,
        );
        Ok(Response::new(CancelDecommissionResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }
}

#[tonic::async_trait]
impl ShuffleServer for DefaultShuffleServer {
    async fn register_shuffle(
        &self,
        request: Request<ShuffleRegisterRequest>,
    ) -> Result<Response<ShuffleRegisterResponse>, Status> {
        let inner = request.into_inner();
        // todo: fast fail when hdfs is enabled but empty remote storage info.
        let remote_storage_info = inner.remote_storage.map(|x| RemoteStorageConfig::from(x));
        // todo: add more options: huge_partition_threshold. and so on...
        let rss_config = ClientRssConf::from(inner.properties);
        let app_config_option = AppConfigOptions::new(
            DataDistribution::LOCAL_ORDER,
            inner.max_concurrency_per_partition_to_write,
            remote_storage_info,
            rss_config,
        );

        let Some(registration) = self.server_state_manager.admit_registration(|| {
            self.app_manager_ref
                .register(inner.app_id.clone(), inner.shuffle_id, app_config_option)
        }) else {
            return Ok(Response::new(ShuffleRegisterResponse {
                status: StatusCode::ACCESS_DENIED.into(),
                ret_msg: "Worker is draining, request a new assignment".into(),
            }));
        };
        let status = match registration {
            Err(e) => {
                error!(
                    "Errors on registering for app:{:?}, shuffle:{:?}. error:{:#?}",
                    &inner.app_id, &inner.shuffle_id, e
                );
                StatusCode::INTERNAL_ERROR
            }
            _ => StatusCode::SUCCESS,
        }
        .into();
        Ok(Response::new(ShuffleRegisterResponse {
            status,
            ret_msg: "".to_string(),
        }))
    }

    async fn unregister_shuffle(
        &self,
        request: Request<ShuffleUnregisterRequest>,
    ) -> Result<Response<ShuffleUnregisterResponse>, Status> {
        let request = request.into_inner();
        let shuffle_id = request.shuffle_id;
        let app_id = request.app_id;

        info!(
            "Accepted unregister shuffle info for [app:{:?}, shuffle_id:{:?}]",
            &app_id, shuffle_id
        );
        let status_code = self
            .app_manager_ref
            .unregister_shuffle(app_id.clone(), shuffle_id)
            .await
            .map_or_else(
                |e| {
                    warn!(
                        "Errors on unregister shuffle for appId:{}. shuffleId:{}. err: {:#?}",
                        &app_id, shuffle_id, e
                    );
                    StatusCode::INTERNAL_ERROR
                },
                |_| StatusCode::SUCCESS,
            );

        Ok(Response::new(ShuffleUnregisterResponse {
            status: status_code.into(),
            ret_msg: "".to_string(),
        }))
    }

    // Once unregister app accepted, the data could be purged.
    async fn unregister_shuffle_by_app_id(
        &self,
        request: Request<ShuffleUnregisterByAppIdRequest>,
    ) -> Result<Response<ShuffleUnregisterByAppIdResponse>, Status> {
        let request = request.into_inner();
        let app_id = request.app_id;

        info!("Accepted unregister app rpc. app_id: {:?}", &app_id);

        let code = self
            .app_manager_ref
            .unregister_app(app_id.clone())
            .await
            .map_or_else(
                |e| {
                    warn!(
                        "Errors on unregister shuffle for appId:{}. err: {:#?}",
                        &app_id, e
                    );
                    StatusCode::INTERNAL_ERROR
                },
                |_| StatusCode::SUCCESS,
            );

        Ok(Response::new(ShuffleUnregisterByAppIdResponse {
            status: code.into(),
            ret_msg: "".to_string(),
        }))
    }

    async fn send_shuffle_data(
        &self,
        request: Request<SendShuffleDataRequest>,
    ) -> Result<Response<SendShuffleDataResponse>, Status> {
        let timer = GRPC_SEND_DATA_PROCESS_TIME.start_timer();
        let req = request.into_inner();

        let raw_app_id = &req.app_id;
        let app_id = ApplicationId::from(raw_app_id);

        let shuffle_id: i32 = req.shuffle_id;
        let ticket_id = req.require_buffer_id;

        let now = util::now_timestamp_as_millis();
        let created = req.timestamp as u128;
        if now > created {
            let transport_seconds = (now - created) / 1000;
            GRPC_SEND_DATA_TRANSPORT_TIME.observe(transport_seconds as f64);
            if transport_seconds > 60 {
                warn!(
                    "Potential long tail latency of transport time {}(seconds) when \
                sending shuffleData for app:{}, shuffleId:{}. This should not happen",
                    transport_seconds, &raw_app_id, shuffle_id
                );
            }
        }

        let app_option = self.app_manager_ref.get_app(&app_id);
        if app_option.is_none() {
            warn!(
                "Reject the NO_REGISTER app: {}. This should not happen",
                &raw_app_id
            );
            return Ok(Response::new(SendShuffleDataResponse {
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "The app is not found".to_string(),
            }));
        }

        let app = app_option.unwrap();

        let release_result = app
            .release_ticket(ticket_id)
            .instrument_await(span!(
                "releasing buffer for appId: {:?}. shuffleId: {}.",
                &raw_app_id,
                shuffle_id
            ))
            .await;
        if release_result.is_err() {
            warn!(
                "No such buffer ticketId: {} for app:{} that may be evicted due to the timeout.",
                ticket_id, &raw_app_id
            );
            return Ok(Response::new(SendShuffleDataResponse {
                status: StatusCode::NO_BUFFER.into(),
                ret_msg: "No such buffer ticket id, it may be discarded due to timeout".to_string(),
            }));
        }
        let required_len_with_ticket = release_result.unwrap();
        let partition_blocks = match DefaultShuffleServer::unpack_shuffle_data(req) {
            Ok(data) => data,
            Err(e) => {
                return Ok(Response::new(SendShuffleDataResponse {
                    status: StatusCode::INTERNAL_ERROR.into(),
                    ret_msg: e.to_string(),
                }));
            }
        };

        let mut inserted_failure_occurs = false;
        let mut inserted_failure_error = None;
        let mut inserted_total_size = 0;

        let insert_start = util::now_timestamp_as_millis();
        for partition_block in partition_blocks {
            let partition_id = partition_block.partition_id;
            let blocks = partition_block.blocks;

            if inserted_failure_occurs {
                continue;
            }
            let app_id_ref = app_id.clone();
            let uid = PartitionUId::new(&app_id, shuffle_id, partition_id);
            let ctx = WritingViewContext::new(uid, blocks, app.stats());
            let inserted = app.insert(ctx).await;

            if inserted.is_err() {
                let err = format!(
                    "Errors on putting data. app_id: {}, err: {:?}",
                    &app_id,
                    inserted.err()
                );
                error!("{}", &err);

                inserted_failure_error = Some(err);
                inserted_failure_occurs = true;
                continue;
            }

            let inserted_size = inserted.unwrap();
            inserted_total_size += inserted_size as i64;
        }

        let _ = app.move_allocated_used_from_budget(inserted_total_size);

        let unused_allocated_size = required_len_with_ticket - inserted_total_size;
        if unused_allocated_size != 0 {
            debug!("The required buffer size:[{:?}] has remaining allocated size:[{:?}] of unused, this should not happen",
                required_len_with_ticket, unused_allocated_size);
            if let Err(e) = app.dec_allocated_from_budget(unused_allocated_size) {
                warn!(
                    "Errors on free allocated size: {:?} for app: {:?}. err: {:#?}",
                    unused_allocated_size, &app_id, e
                );
            }
        }

        if inserted_failure_occurs {
            return Ok(Response::new(SendShuffleDataResponse {
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: inserted_failure_error.unwrap(),
            }));
        }

        TOTAL_MEMORY_USED.inc_by(inserted_total_size as u64);

        RPC_BATCH_DATA_BYTES_HISTOGRAM
            .with_label_values(&[&RPC_BATCH_BYTES_OPERATION::SEND_DATA.to_string()])
            .observe(inserted_total_size as f64);

        timer.observe_duration();
        Ok(Response::new(SendShuffleDataResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }

    async fn list_remote_file_set(
        &self,
        request: Request<ListRemoteFileSetRequest>,
    ) -> Result<Response<ListRemoteFileSetResponse>, Status> {
        #[cfg(any(feature = "gcs", feature = "s3"))]
        if let Some((_, config)) = self.app_manager_ref.get_config().object_store_config() {
            let req = request.into_inner();
            let app_id = ApplicationId::from(&req.app_id);
            let uid = PartitionUId::new(&app_id, req.shuffle_id, req.partition_id);
            let result = match self.app_manager_ref.get_app(&app_id) {
                Some(app) => app.list_remote_files(&uid),
                None => Ok(None),
            };
            let response = match result {
                Ok(Some(files)) => ListRemoteFileSetResponse {
                    status: StatusCode::SUCCESS.into(),
                    root: config.root.clone(),
                    files,
                    ..Default::default()
                },
                Ok(None) => ListRemoteFileSetResponse {
                    status: StatusCode::NO_REGISTER.into(),
                    ret_msg: "Application is not registered on this worker".to_string(),
                    ..Default::default()
                },
                Err(err) => ListRemoteFileSetResponse {
                    status: StatusCode::INTERNAL_ERROR.into(),
                    ret_msg: err.to_string(),
                    ..Default::default()
                },
            };
            return Ok(Response::new(response));
        }
        Ok(Response::new(ListRemoteFileSetResponse {
            status: StatusCode::INVALID_STORAGE.into(),
            ret_msg: "Object storage is disabled".to_string(),
            ..Default::default()
        }))
    }

    async fn get_local_shuffle_index(
        &self,
        request: Request<GetLocalShuffleIndexRequest>,
    ) -> Result<Response<GetLocalShuffleIndexResponse>, Status> {
        let start = tokio::time::Instant::now();
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(&raw_app_id);
        let shuffle_id: i32 = req.shuffle_id;
        let partition_id = req.partition_id;
        let _partition_num = req.partition_num;
        let _partition_per_range = req.partition_num_per_range;

        let app_option = self.app_manager_ref.get_app(&app_id);
        if app_option.is_none() {
            warn!("Reject the NO_REGISTER app: {} when getting localShuffleIndex. This should not happen", &raw_app_id);
            return Ok(Response::new(GetLocalShuffleIndexResponse {
                index_data: Default::default(),
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "App not found".to_string(),
                data_file_len: 0,
                storage_ids: vec![],
            }));
        }

        let app = app_option.unwrap();
        let partition_id = PartitionUId::new(&app_id, shuffle_id, partition_id);
        let data_index_wrapper = app
            .list_index(ReadingIndexViewContext {
                partition_id: partition_id.clone(),
            })
            .instrument_await(format!(
                "get index from localfile. uid: {:?}",
                &partition_id
            ))
            .await;

        if data_index_wrapper.is_err() {
            let error_msg = data_index_wrapper.err();
            error!(
                "Errors on getting localfile data index for app:[{}], error: {:?}",
                &raw_app_id, error_msg
            );
            return Ok(Response::new(GetLocalShuffleIndexResponse {
                index_data: Default::default(),
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("{:?}", error_msg),
                data_file_len: 0,
                storage_ids: vec![],
            }));
        }

        let duration = start.elapsed().as_millis() as u64;
        GRPC_GET_LOCALFILE_INDEX_LATENCY.record(duration);

        match data_index_wrapper.unwrap() {
            ResponseDataIndex::Local(data_index) => {
                info!("[get_local_shuffle_index] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}",
                    duration, data_index.data_file_len, &raw_app_id, shuffle_id, &partition_id.partition_id);
                Ok(Response::new(GetLocalShuffleIndexResponse {
                    index_data: data_index.index_data.freeze(),
                    status: StatusCode::SUCCESS.into(),
                    ret_msg: "".to_string(),
                    data_file_len: data_index.data_file_len,
                    storage_ids: vec![],
                }))
            }
        }
    }

    async fn get_local_shuffle_data(
        &self,
        request: Request<GetLocalShuffleDataRequest>,
    ) -> Result<Response<GetLocalShuffleDataResponse>, Status> {
        let start = tokio::time::Instant::now();
        let timer = GRPC_GET_LOCALFILE_DATA_PROCESS_TIME.start_timer();
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(&raw_app_id);
        let shuffle_id: i32 = req.shuffle_id;
        let partition_id = req.partition_id;

        let now = util::now_timestamp_as_millis();
        let created = req.timestamp as u128;
        if now > created {
            GRPC_GET_LOCALFILE_DATA_TRANSPORT_TIME.observe(((now - created) / 1000) as f64);
        }

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            warn!("Reject the NO_REGISTER app: {} when getting localShuffleData. This should not happen", &raw_app_id);
            return Ok(Response::new(GetLocalShuffleDataResponse {
                data: Default::default(),
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
            }));
        }

        let partition_id = PartitionUId::new(&app_id, shuffle_id, partition_id);
        let data_fetched_result = app
            .unwrap()
            .select(ReadingViewContext::new(
                partition_id.clone(),
                ReadingOptions::FILE_OFFSET_AND_LEN(req.offset, req.length as i64),
                RpcType::GRPC,
            ))
            .instrument_await(format!(
                "select data from localfile. uid: {:?}",
                &partition_id
            ))
            .await;

        if data_fetched_result.is_err() {
            let err_msg = data_fetched_result.err();
            error!(
                "Errors on getting localfile index for app:[{}], error: {:?}",
                &raw_app_id, err_msg
            );
            return Ok(Response::new(GetLocalShuffleDataResponse {
                data: Default::default(),
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("{:?}", err_msg),
            }));
        }

        timer.observe_duration();

        let duration = start.elapsed().as_millis() as u64;
        GRPC_GET_LOCALFILE_DATA_LATENCY.record(duration);

        let data = data_fetched_result.unwrap().from_local();
        info!("[get_local_shuffle_data] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}",
            duration, data.len(), &raw_app_id, shuffle_id, &partition_id.partition_id);

        Ok(Response::new(GetLocalShuffleDataResponse {
            data: data.freeze(),
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }

    async fn get_memory_shuffle_data(
        &self,
        request: Request<GetMemoryShuffleDataRequest>,
    ) -> Result<Response<GetMemoryShuffleDataResponse>, Status> {
        let timer = GRPC_GET_MEMORY_DATA_PROCESS_TIME.start_timer();
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(&raw_app_id);
        let shuffle_id: i32 = req.shuffle_id;
        let partition_id = req.partition_id;

        let now = util::now_timestamp_as_millis();
        let created = req.timestamp as u128;
        if now > created {
            let transport_seconds = (now - created) / 1000;
            GRPC_GET_MEMORY_DATA_TRANSPORT_TIME.observe(transport_seconds as f64);
            if transport_seconds > 60 {
                warn!("Potential long tail latency of transport time {}(seconds) when getting \
                memory shuffleData for app:{}, shuffleId:{}, partitionId:{}. This should not happen",
                    transport_seconds, &raw_app_id, shuffle_id, partition_id);
            }
        }

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            warn!("Reject the NO_REGISTER app: {} when getting memoryShuffleData. This should not happen", &raw_app_id);
            return Ok(Response::new(GetMemoryShuffleDataResponse {
                shuffle_data_block_segments: Default::default(),
                data: Default::default(),
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
                is_end: None,
            }));
        }

        let partition_id = PartitionUId::new(&app_id, shuffle_id, partition_id);

        let reading_options = ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(
            req.last_block_id,
            req.read_buffer_size as i64,
        );
        let ctx = ReadingViewContext::new(partition_id.clone(), reading_options, RpcType::GRPC);
        let reading_ctx = if !req.serialized_expected_task_ids_bitmap.is_empty() {
            let bitmap =
                Treemap::deserialize::<JvmLegacy>(&req.serialized_expected_task_ids_bitmap);
            ctx.with_task_ids_filter(bitmap)
        } else {
            ctx
        };

        let data_fetched_result = app
            .unwrap()
            .select(reading_ctx)
            .instrument_await(format!("select data from memory. uid: {:?}", &partition_id))
            .await;

        if data_fetched_result.is_err() {
            let error_msg = data_fetched_result.err();
            error!(
                "Errors on getting data from memory for [{}], error: {:?}",
                &raw_app_id, error_msg
            );
            return Ok(Response::new(GetMemoryShuffleDataResponse {
                shuffle_data_block_segments: vec![],
                data: Default::default(),
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("{:?}", error_msg),
                is_end: None,
            }));
        }

        let freeze_timer = GRPC_GET_MEMORY_DATA_FREEZE_PROCESS_TIME.start_timer();
        let data = data_fetched_result.unwrap().from_memory();
        let bytes = data.data.freeze();
        freeze_timer.observe_duration();

        timer.observe_duration();

        Ok(Response::new(GetMemoryShuffleDataResponse {
            shuffle_data_block_segments: data
                .shuffle_data_block_segments
                .into_iter()
                .map(|x| x.into())
                .collect(),
            data: bytes,
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
            is_end: Some(data.is_end),
        }))
    }

    async fn commit_shuffle_task(
        &self,
        _request: Request<ShuffleCommitRequest>,
    ) -> Result<Response<ShuffleCommitResponse>, Status> {
        warn!("It has not been supported of committing shuffle data");
        Ok(Response::new(ShuffleCommitResponse {
            commit_count: 0,
            status: StatusCode::INTERNAL_ERROR.into(),
            ret_msg: "Not supported".to_string(),
        }))
    }

    async fn report_shuffle_result(
        &self,
        request: Request<ReportShuffleResultRequest>,
    ) -> Result<Response<ReportShuffleResultResponse>, Status> {
        let req = request.into_inner();
        let app_id = ApplicationId::from(req.app_id.as_str());
        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            return Ok(Response::new(ReportShuffleResultResponse {
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
            }));
        }
        let app = app.unwrap();
        match Self::unpack_to_shuffle_result(req) {
            Ok(ctx) => match app.report_shuffle_result(ctx).await {
                Err(e) => Ok(Response::new(ReportShuffleResultResponse {
                    status: StatusCode::INTERNAL_ERROR.into(),
                    ret_msg: e.to_string(),
                })),
                _ => Ok(Response::new(ReportShuffleResultResponse {
                    status: StatusCode::SUCCESS.into(),
                    ret_msg: "".to_string(),
                })),
            },
            Err(e) => Ok(Response::new(ReportShuffleResultResponse {
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: e.to_string(),
            })),
        }
    }

    async fn get_shuffle_result(
        &self,
        request: Request<GetShuffleResultRequest>,
    ) -> Result<Response<GetShuffleResultResponse>, Status> {
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(raw_app_id.as_str());
        let shuffle_id = req.shuffle_id;
        let partition_id = req.partition_id;
        let layout = req.block_id_layout;

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            return Ok(Response::new(GetShuffleResultResponse {
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
                serialized_bitmap: Default::default(),
            }));
        }
        let ctx = GetShuffleResultContext {
            shuffle_id,
            partition_ids: vec![partition_id],
            layout: to_layout(layout),
        };
        let shuffle_result = app
            .unwrap()
            .get_shuffle_result(ctx)
            .instrument_await(format!(
                "getting the block_id bitmap for app[{}]/shuffle_id[{}]/partition[{}]",
                &raw_app_id, shuffle_id, partition_id
            ))
            .await;
        if shuffle_result.is_err() {
            let err_msg = shuffle_result.err();
            error!(
                "Errors on getting shuffle block ids for app:[{}], error: {:?}",
                &raw_app_id, err_msg
            );
            return Ok(Response::new(GetShuffleResultResponse {
                status: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("{:?}", err_msg),
                serialized_bitmap: Default::default(),
            }));
        }

        Ok(Response::new(GetShuffleResultResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
            serialized_bitmap: shuffle_result.unwrap().serialized_block_ids,
        }))
    }

    async fn get_shuffle_result_for_multi_part(
        &self,
        request: Request<GetShuffleResultForMultiPartRequest>,
    ) -> Result<Response<GetShuffleResultForMultiPartResponse>, Status> {
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(raw_app_id.as_str());
        let shuffle_id = req.shuffle_id;
        // todo: handle the empty layout
        let layout = req.block_id_layout;
        let partitions = req.partitions;

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            warn!(
                "The app of {:?} has not been registered or been removed that should not happen!",
                &raw_app_id
            );
            return Ok(Response::new(GetShuffleResultForMultiPartResponse {
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
                ..Default::default()
            }));
        }
        let app = app.unwrap();
        let ctx = GetShuffleResultContext {
            shuffle_id,
            partition_ids: partitions,
            layout: to_layout(layout),
        };
        match app
            .get_shuffle_result(ctx)
            .instrument_await(format!(
                "getting the block_id bitmap for app[{}]/shuffle_id[{}]",
                &raw_app_id, shuffle_id
            ))
            .await
        {
            Err(e) => {
                error!(
                    "Errors on getting shuffle block ids by multipart way of app:[{}], error: {:?}",
                    &raw_app_id, &e
                );
                Ok(Response::new(GetShuffleResultForMultiPartResponse {
                    status: StatusCode::INTERNAL_ERROR.into(),
                    ret_msg: format!("{:?}", &e),
                    ..Default::default()
                }))
            }
            Ok(shuffle_result) => Ok(Response::new(GetShuffleResultForMultiPartResponse {
                status: 0,
                ret_msg: "".to_string(),
                serialized_bitmap: shuffle_result.serialized_block_ids,
                partition_stats: shuffle_result
                    .partition_stats
                    .into_iter()
                    .map(|x| x.into())
                    .collect(),
            })),
        }
    }

    async fn finish_shuffle(
        &self,
        _request: Request<FinishShuffleRequest>,
    ) -> Result<Response<FinishShuffleResponse>, Status> {
        info!("Accepted unregister shuffle info....");
        Ok(Response::new(FinishShuffleResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }

    async fn require_buffer(
        &self,
        request: Request<RequireBufferRequest>,
    ) -> Result<Response<RequireBufferResponse>, Status> {
        let timer = GRPC_BUFFER_REQUIRE_PROCESS_TIME.start_timer();
        let req = request.into_inner();
        let raw_app_id = req.app_id;
        let app_id = ApplicationId::from(raw_app_id.as_str());
        let shuffle_id = req.shuffle_id;

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            return Ok(Response::new(RequireBufferResponse {
                require_buffer_id: 0,
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
                need_split_partition_ids: vec![],
            }));
        }
        let partition_id = PartitionUId::new(&app_id, shuffle_id, 1);
        let app = app
            .unwrap()
            .require_buffer(AcquireTicketContext {
                uid: partition_id.clone(),
                size: req.require_size as i64,
                partition_ids: req.partition_ids.clone(),
            })
            .instrument_await(span!("require buffer. uid: {:?}", &partition_id))
            .await;

        let res = match app {
            Ok(required_buffer_res) => (
                StatusCode::SUCCESS,
                required_buffer_res.ticket_id,
                "".to_string(),
                required_buffer_res.split_partitions,
            ),
            Err(WorkerError::MEMORY_USAGE_LIMITED_BY_HUGE_PARTITION) => (
                StatusCode::NO_BUFFER_FOR_HUGE_PARTITION,
                -1i64,
                "".to_string(),
                vec![],
            ),
            Err(WorkerError::HARD_SPLIT_BY_UNHEALTHY_STORAGE) => (
                StatusCode::HARD_SPLIT_FROM_SERVER,
                -1i64,
                "".to_string(),
                vec![],
            ),
            Err(err) => (StatusCode::NO_BUFFER, -1i64, format!("{:?}", err), vec![]),
        };

        timer.observe_duration();

        Ok(Response::new(RequireBufferResponse {
            require_buffer_id: res.1,
            status: res.0.into(),
            ret_msg: res.2,
            need_split_partition_ids: res.3,
        }))
    }

    async fn app_heartbeat(
        &self,
        request: Request<AppHeartBeatRequest>,
    ) -> Result<Response<AppHeartBeatResponse>, Status> {
        let raw_app_id = request.into_inner().app_id;
        let app_id = ApplicationId::from(raw_app_id.as_str());
        info!("Accepted heartbeat for app: {:?}", &raw_app_id);

        let app = self.app_manager_ref.get_app(&app_id);
        if app.is_none() {
            return Ok(Response::new(AppHeartBeatResponse {
                status: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in this shuffle server".to_string(),
            }));
        }

        let app = app.unwrap();
        let _ = app.heartbeat();

        Ok(Response::new(AppHeartBeatResponse {
            status: StatusCode::SUCCESS.into(),
            ret_msg: "".to_string(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::grpc::protobuf::uniffle::{
        CombinedShuffleData, PartitionStats, PartitionToBlockIds, ReportShuffleResultRequest,
        SendShuffleDataRequest, ShuffleData, TaskAttemptIdToRecords,
    };
    use crate::grpc::service::DefaultShuffleServer;
    use crate::store::PartitionedData;
    use bytes::Bytes;

    #[test]
    fn test_unpack_shuffle_result() {
        let task_id = 1000;
        let mut req = ReportShuffleResultRequest {
            app_id: "app".to_string(),
            shuffle_id: 1,
            task_attempt_id: 123,
            bitmap_num: 0,
            partition_to_block_ids: vec![
                PartitionToBlockIds {
                    partition_id: 1,
                    block_ids: vec![10, 11],
                },
                PartitionToBlockIds {
                    partition_id: 2,
                    block_ids: vec![20],
                },
            ],
            partition_stats: vec![
                PartitionStats {
                    partition_id: 1,
                    task_attempt_id_to_records: vec![TaskAttemptIdToRecords {
                        task_attempt_id: task_id,
                        record_number: 100,
                    }],
                },
                PartitionStats {
                    partition_id: 2,
                    task_attempt_id_to_records: vec![TaskAttemptIdToRecords {
                        task_attempt_id: task_id,
                        record_number: 200,
                    }],
                },
            ],
        };
        let shuffle_result = DefaultShuffleServer::unpack_to_shuffle_result(req).unwrap();

        // validate block_ids
        let block_ids = shuffle_result.block_ids;
        assert_eq!(block_ids.get(&1), Some(&vec![10, 11]));
        assert_eq!(block_ids.get(&2), Some(&vec![20]));

        // validation record numbers
        let record_numbers = shuffle_result.record_numbers;
        assert_eq!(100, *record_numbers.get(&1).unwrap());
        assert_eq!(200, *record_numbers.get(&2).unwrap());
    }

    fn build_combined_data() -> SendShuffleDataRequest {
        let combined_data = Bytes::from(vec![1, 2, 3, 4, 5, 6, 7, 8]);

        SendShuffleDataRequest {
            app_id: "app".into(),
            shuffle_id: 1,
            timestamp: 456,
            stage_attempt_number: 1,
            shuffle_data: vec![],
            combined_shuffle_data: Some(CombinedShuffleData {
                partition_ids: vec![1, 2],
                partition_block_counts: vec![1, 1],
                block_ids: vec![10, 20],
                lengths: vec![3, 5],
                uncompress_lengths: vec![3, 5],
                crcs: vec![111, 222],
                task_attempt_ids: vec![1000, 2000],
                combined_data,
            }),
            require_buffer_id: 0,
        }
    }

    #[test]
    fn test_unpack_combined_shuffle_data_success() {
        let req = build_combined_data();
        let result = DefaultShuffleServer::unpack_shuffle_data(req).unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].partition_id, 1);
        assert_eq!(result[0].blocks.len(), 1);
        assert_eq!(result[0].blocks[0].block_id, 10);
        assert_eq!(result[0].blocks[0].data, Bytes::from(vec![1, 2, 3]));

        assert_eq!(result[1].partition_id, 2);
        assert_eq!(result[1].blocks.len(), 1);
        assert_eq!(result[1].blocks[0].block_id, 20);
        assert_eq!(result[1].blocks[0].data, Bytes::from(vec![4, 5, 6, 7, 8]));
    }

    #[test]
    fn test_unpack_combined_shuffle_data_inconsistent_lengths() {
        let mut req = build_combined_data();
        if let Some(ref mut data) = req.combined_shuffle_data {
            data.block_ids.pop(); // make block_ids shorter
        }
        let err = DefaultShuffleServer::unpack_shuffle_data(req).unwrap_err();
        assert!(err.to_string().contains("Inconsistent block-level lengths"));
    }

    #[test]
    fn test_unpack_legacy_shuffle_data() {
        let legacy = SendShuffleDataRequest {
            app_id: "app".into(),
            shuffle_id: 1,
            timestamp: 456,
            stage_attempt_number: 1,
            combined_shuffle_data: None,
            shuffle_data: vec![
                ShuffleData {
                    partition_id: 1,
                    block: vec![],
                },
                ShuffleData {
                    partition_id: 2,
                    block: vec![],
                },
            ],
            require_buffer_id: 0,
        };

        let result = DefaultShuffleServer::unpack_shuffle_data(legacy).unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].partition_id, 1);
        assert_eq!(result[1].partition_id, 2);
    }
}
