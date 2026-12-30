use crate::app_manager::app::App;
use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::partition_identifier::PartitionUId;
use crate::app_manager::request_context::{
    ReadingIndexViewContext, ReadingOptions, ReadingViewContext, RpcType, WritingViewContext,
};
use crate::app_manager::AppManagerRef;
use crate::config::{RpcVersion, UrpcNetEngine};
use crate::constant::StatusCode;
use crate::error::WorkerError;
use crate::metric::{
    RPC_BATCH_BYTES_OPERATION, RPC_BATCH_DATA_BYTES_HISTOGRAM, URPC_SEND_DATA_TRANSPORT_TIME,
};
use crate::store::ResponseDataIndex::Local;
use crate::store::{Block, DataBytes, LocalDataIndex, ResponseData, ResponseDataIndex};
use crate::urpc::connection::Connection;
use crate::urpc::frame::Frame;
use crate::urpc::shutdown::Shutdown;
use crate::util;
use anyhow::Result;
use await_tree::InstrumentAwait;
use bytes::Bytes;
use croaring::{JvmLegacy, Treemap};
use log::{debug, error, info};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::time::Instant;

#[derive(Debug)]
pub enum Command {
    Send(SendDataRequestCommand),
    GetMem(GetMemoryDataRequestCommand),
    GetLocalIndex(GetLocalDataIndexRequestCommand),
    GetLocalData(GetLocalDataRequestCommand),
    GetLocalDataV2(GetLocalDataRequestV2Command),
    GetLocalDataV3(GetLocalDataRequestV3Command),
}

impl Command {
    pub fn from_frame(frame: Frame) -> Result<Command> {
        match frame {
            Frame::SendShuffleData(req) => Ok(Command::Send(req)),
            Frame::GetMemoryData(req) => Ok(Command::GetMem(req)),
            Frame::GetLocalDataIndex(req) => Ok(Command::GetLocalIndex(req)),
            Frame::GetLocalData(req) => Ok(Command::GetLocalData(req)),
            Frame::GetLocalDataV2(req) => Ok(Command::GetLocalDataV2(req)),
            Frame::GetLocalDataV3(req) => Ok(Command::GetLocalDataV3(req)),
            _ => todo!(),
        }
    }

    /// Computes the response frame of this command. This is the net-engine
    /// agnostic part shared by the default tokio server and the io_uring
    /// engine bridge.
    pub async fn process(
        self,
        app_manager_ref: AppManagerRef,
        urpc_engine: UrpcNetEngine,
    ) -> Result<Frame> {
        match self {
            Command::Send(req) => {
                req.process(app_manager_ref)
                    .instrument_await("applying the command of [Send]")
                    .await
            }
            Command::GetMem(req) => {
                req.process(app_manager_ref, urpc_engine)
                    .instrument_await("applying the command of [GetMemory]")
                    .await
            }
            Command::GetLocalIndex(req) => {
                req.process(app_manager_ref)
                    .instrument_await("applying the command of [GetLocalIndex]")
                    .await
            }
            Command::GetLocalData(req) => {
                req.process(app_manager_ref, urpc_engine)
                    .instrument_await("applying the command of [GetLocalData]")
                    .await
            }
            Command::GetLocalDataV2(req) => {
                req.process(app_manager_ref, urpc_engine)
                    .instrument_await("applying the command of [GetLocalDataV2]")
                    .await
            }
            Command::GetLocalDataV3(req) => {
                req.process(app_manager_ref, urpc_engine)
                    .instrument_await("applying the command of [GetLocalDataV3]")
                    .await
            }
        }
    }

    pub async fn apply(
        self,
        app_manager_ref: AppManagerRef,
        conn: &mut Connection,
        _shutdown: &mut Shutdown,
    ) -> Result<()> {
        let frame = self.process(app_manager_ref, UrpcNetEngine::TOKIO).await?;
        conn.write_frame(&frame)
            .instrument_await("writing the response...")
            .await?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct GetMemoryDataRequestCommand {
    pub(crate) request_id: i64,
    pub(crate) app_id: String,
    pub(crate) shuffle_id: i32,
    pub(crate) partition_id: i32,
    pub(crate) last_block_id: i64,
    pub(crate) read_buffer_size: i32,
    pub(crate) expected_tasks_bitmap_raw: Option<Bytes>,
    pub(crate) timestamp: i64,
}

impl GetMemoryDataRequestCommand {
    pub(crate) async fn process(
        &self,
        app_manager_ref: AppManagerRef,
        urpc_engine: UrpcNetEngine,
    ) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let app_id = self.app_id.as_str();
        let shuffle_id = self.shuffle_id;
        let partition_id = self.partition_id;
        let last_block_id = self.last_block_id;
        let read_buffer_size = self.read_buffer_size;
        let application_id = ApplicationId::from(app_id);

        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            return Ok(Frame::RpcResponse(RpcResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
            }));
        }

        let app = app.unwrap();
        let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);

        let ctx = ReadingViewContext::new(
            uid,
            ReadingOptions::MEMORY_LAST_BLOCK_ID_AND_MAX_SIZE(
                last_block_id,
                read_buffer_size as i64,
            ),
            RpcType::URPC(urpc_engine),
        );
        let ctx = match &self.expected_tasks_bitmap_raw {
            Some(raw) => {
                let bitmap = Treemap::deserialize::<JvmLegacy>(raw);
                ctx.with_task_ids_filter(bitmap)
            }
            _ => ctx,
        };

        let read_timer = Instant::now();
        let result = app.select(ctx).instrument_await("selecting...").await;
        let read_elapsed = read_timer.elapsed().as_millis();

        let mut read_length = 0;
        let rpc_version = &app.app_config_options.get_memory_data_urpc_version;
        let frame = match rpc_version {
            RpcVersion::V1 => {
                let response = match result {
                    Err(e) => GetMemoryDataResponseCommand {
                        request_id,
                        status_code: StatusCode::INTERNAL_ERROR.into(),
                        ret_msg: format!("Errors on getting memory data. err: {:#?}", e),
                        data: ResponseData::Mem(Default::default()),
                    },
                    Ok(res) => {
                        read_length = res.len();
                        GetMemoryDataResponseCommand {
                            request_id,
                            status_code: StatusCode::SUCCESS.into(),
                            ret_msg: "".to_string(),
                            data: res,
                        }
                    }
                };
                Frame::GetMemoryDataResponse(response)
            }
            _ => {
                let response = match result {
                    Err(e) => GetMemoryDataResponseV2Command {
                        request_id,
                        status_code: StatusCode::INTERNAL_ERROR.into(),
                        ret_msg: format!("Errors on getting memory data. err: {:#?}", e),
                        data: ResponseData::Mem(Default::default()),
                    },
                    Ok(res) => {
                        read_length = res.len();
                        GetMemoryDataResponseV2Command {
                            request_id,
                            status_code: StatusCode::SUCCESS.into(),
                            ret_msg: "".to_string(),
                            data: res,
                        }
                    }
                };
                Frame::GetMemoryDataV2Response(response)
            }
        };
        let thread_label = util::current_thread_label();
        info!(
            "[get_memory_data][{:?}] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}. read cost {}(ms), thread_label: {}",
            rpc_version,
            timer.elapsed().as_millis(),
            read_length,
            app_id,
            shuffle_id,
            partition_id,
            read_elapsed,
            thread_label,
        );
        Ok(frame)
    }
}

#[derive(Debug)]
pub struct GetLocalDataResponseCommand {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
    pub(crate) data: DataBytes,
}

#[derive(Debug, Default)]
pub struct GetLocalDataRequestCommand {
    pub request_id: i64,
    pub app_id: String,
    pub shuffle_id: i32,
    pub partition_id: i32,
    pub partition_num_per_range: i32,
    pub partition_num: i32,
    pub offset: i64,
    pub length: i32,
    pub timestamp: i64,
}

#[derive(Debug, Default)]
pub struct GetLocalDataRequestV2Command {
    pub(crate) request_id: i64,
    pub(crate) app_id: String,
    pub(crate) shuffle_id: i32,
    pub(crate) partition_id: i32,
    pub(crate) partition_num_per_range: i32,
    pub(crate) partition_num: i32,
    pub(crate) offset: i64,
    pub(crate) length: i32,
    pub(crate) timestamp: i64,
    pub(crate) storage_id: i32,
}

#[derive(Debug, Default)]
pub struct GetLocalDataRequestV3Command {
    pub(crate) request_id: i64,
    pub(crate) app_id: String,
    pub(crate) shuffle_id: i32,
    pub(crate) partition_id: i32,
    pub(crate) partition_num_per_range: i32,
    pub(crate) partition_num: i32,
    pub(crate) offset: i64,
    pub(crate) length: i32,
    pub(crate) timestamp: i64,
    pub(crate) storage_id: i32,
    pub(crate) next_read_segments: Vec<ReadSegment>,
    pub(crate) task_id: i64,
}

#[derive(Debug, Default, Clone)]
pub struct ReadSegment {
    pub offset: i64,
    pub length: i64,
}

impl GetLocalDataRequestV2Command {
    fn read_context(&self, uid: PartitionUId, engine: UrpcNetEngine) -> ReadingViewContext {
        ReadingViewContext::new(
            uid,
            ReadingOptions::FILE_OFFSET_AND_LEN(self.offset, i64::from(self.length)),
            RpcType::URPC(engine),
        )
        .with_storage_id(self.storage_id)
    }

    pub(crate) async fn process(
        &self,
        app_manager_ref: AppManagerRef,
        urpc_engine: UrpcNetEngine,
    ) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let app_id = self.app_id.as_str();
        let shuffle_id = self.shuffle_id;
        let partition_id = self.partition_id;
        let application_id = ApplicationId::from(app_id);

        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            let command = GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
                data: Default::default(),
            };
            return Ok(Frame::GetLocalDataResponse(command));
        }

        let app = app.unwrap();
        let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);
        let ctx = self.read_context(uid, urpc_engine);
        let mut len = 0;
        let read_timer = Instant::now();
        let command = match app
            .select(ctx)
            .instrument_await(format!("getting local shuffle data for app:{}", &app_id))
            .await
        {
            Err(e) => GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("Errors on getting file data. err: {:#?}", e),
                data: Default::default(),
            },
            Ok(result) => {
                if let ResponseData::Local(data) = result {
                    len = data.data.len();
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::SUCCESS.into(),
                        ret_msg: "".to_string(),
                        data: data.data,
                    }
                } else {
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::INTERNAL_ERROR.into(),
                        ret_msg: "Incorrect local data type.".to_string(),
                        data: Default::default(),
                    }
                }
            }
        };
        let read_elapsed = read_timer.elapsed().as_millis();

        info!(
            "[get_local_data_v2] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}. read cost {}(ms)",
            timer.elapsed().as_millis(),
            len,
            app_id,
            shuffle_id,
            partition_id,
            read_elapsed,
        );
        Ok(Frame::GetLocalDataResponse(command))
    }
}

impl GetLocalDataRequestV3Command {
    fn read_context(&self, uid: PartitionUId, engine: UrpcNetEngine) -> ReadingViewContext {
        ReadingViewContext::new(
            uid,
            ReadingOptions::FILE_OFFSET_AND_LEN(self.offset, i64::from(self.length)),
            RpcType::URPC(engine),
        )
        .with_storage_id(self.storage_id)
        .with_localfile_next_read_segments(self.next_read_segments.clone())
        .with_task_id(self.task_id)
    }

    pub(crate) async fn process(
        &self,
        app_manager_ref: AppManagerRef,
        urpc_engine: UrpcNetEngine,
    ) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let app_id = self.app_id.as_str();
        let shuffle_id = self.shuffle_id;
        let partition_id = self.partition_id;
        let application_id = ApplicationId::from(app_id);

        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            let command = GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
                data: Default::default(),
            };
            return Ok(Frame::GetLocalDataResponse(command));
        }

        let app = app.unwrap();
        let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);
        let ctx = self.read_context(uid, urpc_engine);
        let mut len = 0;
        let command = match app
            .select(ctx)
            .instrument_await(format!("getting local shuffle data for app:{}", &app_id))
            .await
        {
            Err(e) => GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("Errors on getting file data. err: {:#?}", e),
                data: Default::default(),
            },
            Ok(result) => {
                if let ResponseData::Local(data) = result {
                    len = data.data.len();
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::SUCCESS.into(),
                        ret_msg: "".to_string(),
                        data: data.data,
                    }
                } else {
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::INTERNAL_ERROR.into(),
                        ret_msg: "Incorrect local data type.".to_string(),
                        data: Default::default(),
                    }
                }
            }
        };

        info!(
            "[get_local_data_v3] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}",
            timer.elapsed().as_millis(),
            len,
            app_id,
            shuffle_id,
            partition_id,
        );
        Ok(Frame::GetLocalDataResponse(command))
    }
}

impl GetLocalDataRequestCommand {
    pub(crate) async fn process(
        &self,
        app_manager_ref: AppManagerRef,
        urpc_engine: UrpcNetEngine,
    ) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let app_id = self.app_id.as_str();
        let shuffle_id = self.shuffle_id;
        let partition_id = self.partition_id;
        let offset = self.offset;
        let length = self.length;
        let application_id = ApplicationId::from(app_id);

        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            let command = GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
                data: Default::default(),
            };
            return Ok(Frame::GetLocalDataResponse(command));
        }

        let app = app.unwrap();
        let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);
        let ctx = ReadingViewContext::new(
            uid,
            ReadingOptions::FILE_OFFSET_AND_LEN(offset, length as i64),
            RpcType::URPC(urpc_engine),
        );
        let mut len = 0;
        let command = match app
            .select(ctx)
            .instrument_await(format!("getting local shuffle data for app:{}", &app_id))
            .await
        {
            Err(e) => GetLocalDataResponseCommand {
                request_id,
                status_code: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: format!("Errors on getting file data. err: {:#?}", e),
                data: Default::default(),
            },
            Ok(result) => {
                if let ResponseData::Local(data) = result {
                    len = data.data.len();
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::SUCCESS.into(),
                        ret_msg: "".to_string(),
                        data: data.data,
                    }
                } else {
                    GetLocalDataResponseCommand {
                        request_id,
                        status_code: StatusCode::INTERNAL_ERROR.into(),
                        ret_msg: "Incorrect local data type.".to_string(),
                        data: Default::default(),
                    }
                }
            }
        };

        info!(
            "[get_local_data] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}",
            timer.elapsed().as_millis(),
            len,
            app_id,
            shuffle_id,
            partition_id,
        );
        Ok(Frame::GetLocalDataResponse(command))
    }
}

#[derive(Debug)]
pub struct GetLocalDataIndexResponseCommand {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
    pub(crate) data_index: LocalDataIndex,
}

#[derive(Debug)]
pub struct GetLocalDataIndexV2ResponseCommand {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
    pub(crate) data_index: LocalDataIndex,
}

#[derive(Debug)]
pub struct GetLocalDataIndexRequestCommand {
    pub(crate) request_id: i64,
    pub(crate) app_id: String,
    pub(crate) shuffle_id: i32,
    pub(crate) partition_id: i32,
    pub(crate) partition_num_per_range: i32,
    pub(crate) partition_num: i32,
}

impl GetLocalDataIndexRequestCommand {
    pub(crate) async fn process(&self, app_manager_ref: AppManagerRef) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let app_id = self.app_id.as_str();
        let shuffle_id = self.shuffle_id;
        let partition_id = self.partition_id;
        let application_id = ApplicationId::from(app_id);

        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            let command = GetLocalDataIndexResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
                data_index: Default::default(),
            };
            return Ok(Frame::GetLocalDataIndexResponse(command));
        }

        let app = app.unwrap();
        let application_id = ApplicationId::from(app_id);
        let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);
        let ctx = ReadingIndexViewContext { partition_id: uid };

        let config = app_manager_ref.get_config();
        let rpc_version = if let Some(c) = &config.urpc_config {
            c.get_index_rpc_version.clone()
        } else {
            RpcVersion::V1
        };

        let result = app
            .list_index(ctx)
            .instrument_await(format!("listing localfile index for app:{}", &app_id))
            .await;
        let len = result
            .as_ref()
            .map_or(0, |Local(index)| index.index_data.len());
        info!(
            "[get_local_index] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}, partition_id: {}",
            timer.elapsed().as_millis(),
            len,
            app_id,
            shuffle_id,
            partition_id,
        );
        Ok(Self::response(request_id, rpc_version, result))
    }

    fn response(
        request_id: i64,
        rpc_version: RpcVersion,
        result: Result<ResponseDataIndex, WorkerError>,
    ) -> Frame {
        let (status, ret_msg, mut data_index) = match result {
            Ok(Local(index))
                if rpc_version == RpcVersion::V1
                    && !matches!(index.storage_ids.as_slice(), [] | [0]) =>
            {
                (
                    StatusCode::INVALID_REQUEST,
                    "Multiple local files require uRPC index V2 and data V2 or newer".to_owned(),
                    LocalDataIndex::default(),
                )
            }
            Ok(Local(index)) => (StatusCode::SUCCESS, String::new(), index),
            Err(e) => (
                StatusCode::INTERNAL_ERROR,
                format!("Errors on listing local index. err: {e:#?}"),
                LocalDataIndex::default(),
            ),
        };
        if rpc_version == RpcVersion::V1 {
            return Frame::GetLocalDataIndexResponse(GetLocalDataIndexResponseCommand {
                request_id,
                status_code: status.into(),
                ret_msg,
                data_index,
            });
        }
        // Legacy uRPC V2 clients expect a single storage ID even for an empty index.
        if matches!(status, StatusCode::SUCCESS) && data_index.storage_ids.is_empty() {
            data_index.storage_ids.push(0);
        }
        Frame::GetLocalDataIndexV2Response(GetLocalDataIndexV2ResponseCommand {
            request_id,
            status_code: status.into(),
            ret_msg,
            data_index,
        })
    }
}

#[derive(Debug)]
pub struct GetMemoryDataResponseCommand {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
    pub(crate) data: ResponseData,
}

#[derive(Debug)]
pub struct GetMemoryDataResponseV2Command {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
    pub(crate) data: ResponseData,
}

#[derive(Debug, Clone)]
pub struct SendDataRequestCommand {
    pub(crate) request_id: i64,
    pub(crate) app_id: String,
    pub(crate) shuffle_id: i32,
    pub(crate) blocks: HashMap<i32, Vec<Block>>,
    pub(crate) ticket_id: i64,
    pub(crate) timestamp: i64,
}

impl SendDataRequestCommand {
    pub fn new(
        request_id: i64,
        app_id: String,
        shuffle_id: i32,
        blocks: HashMap<i32, Vec<Block>>,
        ticket_id: i64,
        timestamp: i64,
    ) -> Self {
        Self {
            request_id,
            app_id,
            shuffle_id,
            blocks,
            ticket_id,
            timestamp,
        }
    }

    pub fn request_id(&self) -> i64 {
        self.request_id
    }

    pub fn data_len(&self) -> usize {
        self.blocks
            .values()
            .flatten()
            .map(|block| block.data.len())
            .sum()
    }
}

#[derive(Debug, Clone)]
pub struct RpcResponseCommand {
    pub(crate) request_id: i64,
    pub(crate) status_code: i32,
    pub(crate) ret_msg: String,
}

impl RpcResponseCommand {
    pub fn new(request_id: i64, status_code: i32, ret_msg: String) -> Self {
        Self {
            request_id,
            status_code,
            ret_msg,
        }
    }
}

impl SendDataRequestCommand {
    async fn process(self, app_manager_ref: AppManagerRef) -> Result<Frame> {
        let timer = Instant::now();

        let request_id = self.request_id;
        let ticket_id = self.ticket_id;
        let shuffle_id = self.shuffle_id;
        let app_id = self.app_id.as_str();
        let timestamp = self.timestamp;
        let application_id = ApplicationId::from(app_id);

        let now = util::now_timestamp_as_millis();
        // Skip samples where the potential client timestamp exceeds the riffle timestamp to avoid underflow.
        if let Some(elapsed_ms) = now.checked_sub(timestamp as u128) {
            URPC_SEND_DATA_TRANSPORT_TIME.observe(elapsed_ms as f64 / 1000.0);
        }
        let app = app_manager_ref.get_app(&application_id);
        if app.is_none() {
            return Ok(Frame::RpcResponse(RpcResponseCommand {
                request_id,
                status_code: StatusCode::NO_REGISTER.into(),
                ret_msg: "No such app in server side".to_string(),
            }));
        }

        let app = app.unwrap();
        let ticket_len = match app
            .release_ticket(ticket_id)
            .instrument_await(format!("releasing allocated ticket for app:{}", &app_id))
            .await
        {
            Err(e) => {
                return Ok(Frame::RpcResponse(RpcResponseCommand {
                    request_id,
                    status_code: StatusCode::INTERNAL_ERROR.into(),
                    ret_msg: "No such ticket id. Maybe it has been out of date".to_string(),
                }));
            }
            Ok(len) => len,
        };

        let (insert_len, insert_failure_occur, insert_failure_message) = Self::send_data_insert(
            Arc::clone(&app),
            application_id,
            shuffle_id,
            app_id,
            self.blocks,
        )
        .instrument_await(format!("inserting partition blocks for app:{}", app_id))
        .await;
        let _ = app.move_allocated_used_from_budget(insert_len);
        let unused = ticket_len - insert_len;
        if unused > 0 {
            debug!("Has remaining {} allocated buffer.", &unused);
            let _ = app.dec_allocated_from_budget(unused);
        }

        let response = match insert_failure_occur {
            true => RpcResponseCommand {
                request_id,
                status_code: StatusCode::INTERNAL_ERROR.into(),
                ret_msg: insert_failure_message.unwrap(),
            },
            _ => RpcResponseCommand {
                request_id,
                status_code: StatusCode::SUCCESS.into(),
                ret_msg: "".to_string(),
            },
        };
        if !insert_failure_occur {
            RPC_BATCH_DATA_BYTES_HISTOGRAM
                .with_label_values(&[&RPC_BATCH_BYTES_OPERATION::SEND_DATA.to_string()])
                .observe(insert_len as f64);
        }
        debug!(
            "[send_data] duration {}(ms) with {} bytes. app_id: {}, shuffle_id: {}",
            timer.elapsed().as_millis(),
            insert_len,
            app_id,
            shuffle_id,
        );
        Ok(Frame::RpcResponse(response))
    }

    /// Inserts all partition blocks for send_data; isolated for await-tree visibility.
    async fn send_data_insert(
        app: Arc<App>,
        application_id: ApplicationId,
        shuffle_id: i32,
        app_id: &str,
        blocks: HashMap<i32, Vec<Block>>,
    ) -> (i64, bool, Option<String>) {
        let mut insert_failure_occur = false;
        let mut insert_failure_message = None;
        let mut insert_len = 0i64;

        for (partition_id, partition_blocks) in blocks {
            let uid = PartitionUId::new(&application_id, shuffle_id, partition_id);
            let ctx = WritingViewContext::new(uid, partition_blocks, app.stats());
            match app.insert(ctx).await {
                Ok(size) => insert_len += size as i64,
                Err(e) => {
                    let msg = format!(
                        "Errors on inserting data for app: {:?}. error:{:#?}",
                        &app_id, e
                    );
                    error!("{}", &msg);
                    insert_failure_occur = true;
                    insert_failure_message = Some(msg);
                }
            }
        }

        (insert_len, insert_failure_occur, insert_failure_message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_data_requests_forward_storage_id() {
        let v2 = GetLocalDataRequestV2Command {
            storage_id: 7,
            ..Default::default()
        };
        let v3 = GetLocalDataRequestV3Command {
            storage_id: 12,
            task_id: 5,
            next_read_segments: vec![ReadSegment {
                offset: 16,
                length: 4,
            }],
            ..Default::default()
        };
        let ctx = v2.read_context(PartitionUId::default(), UrpcNetEngine::TOKIO);
        assert_eq!(ctx.storage_id, 7);
        let ctx = v3.read_context(PartitionUId::default(), UrpcNetEngine::URING);
        assert_eq!(ctx.storage_id, 12);
        assert_eq!(ctx.task_id, 5);
        assert_eq!(ctx.localfile_next_read_segments[0].offset, 16);
    }

    fn local_index(version: RpcVersion, storage_ids: Vec<i32>) -> Frame {
        let index = LocalDataIndex {
            storage_ids,
            index_data: Bytes::from_static(b"index").into(),
            data_file_len: 32,
        };
        GetLocalDataIndexRequestCommand::response(1, version, Ok(Local(index)))
    }

    #[test]
    fn local_index_v1_rejects_even_one_numbered_file() {
        let Frame::GetLocalDataIndexResponse(single) = local_index(RpcVersion::V1, vec![0]) else {
            panic!("expected V1 response");
        };
        assert_eq!(single.status_code, StatusCode::SUCCESS as i32);
        let Frame::GetLocalDataIndexResponse(rejected) = local_index(RpcVersion::V1, vec![7])
        else {
            panic!("expected V1 response");
        };
        assert_eq!(rejected.status_code, StatusCode::INVALID_REQUEST as i32);
        assert_eq!(rejected.data_index.index_data.len(), 0);
    }

    #[test]
    fn local_index_v2_preserves_file_ids_in_order() {
        use crate::urpc::frame::MessageType;
        use bytes::{Buf, BytesMut};

        for expected in [vec![0], vec![7, 12]] {
            let frame = local_index(RpcVersion::V2, expected.clone());
            let mut head = BytesMut::new();
            let body = frame.encode_head(&mut head).unwrap().unwrap();
            assert_eq!(head.get_i32(), 28 + 4 * expected.len() as i32);
            assert_eq!(
                head.get_u8(),
                MessageType::GetLocalDataIndexV2Response as u8
            );
            assert_eq!(head.get_i32(), body.len() as i32);
            assert_eq!(head.get_i64(), 1);
            assert_eq!(head.get_i32(), StatusCode::SUCCESS as i32);
            assert_eq!(head.get_i32(), 0);
            assert_eq!(head.get_i64(), 32);
            assert_eq!(head.get_i32(), expected.len() as i32);
            for id in expected {
                assert_eq!(head.get_i32(), id);
            }
            assert!(head.is_empty());
        }
    }

    #[test]
    fn empty_local_index_succeeds_for_both_versions() {
        let response = |version| {
            GetLocalDataIndexRequestCommand::response(
                1,
                version,
                Ok(Local(LocalDataIndex::default())),
            )
        };
        let Frame::GetLocalDataIndexResponse(v1) = response(RpcVersion::V1) else {
            panic!("expected V1 response");
        };
        assert_eq!(v1.status_code, StatusCode::SUCCESS as i32);
        let Frame::GetLocalDataIndexV2Response(v2) = response(RpcVersion::V2) else {
            panic!("expected V2 response");
        };
        assert_eq!(v2.status_code, StatusCode::SUCCESS as i32);
        assert_eq!(v2.data_index.storage_ids, [0]);
    }
}
