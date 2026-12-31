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

use crate::block_id_manager::BlockIdManagerType;
use crate::store::mem::buffer::BufferType;
use crate::store::ResponseDataIndex::Local;
use bytesize::ByteSize;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use strum_macros::EnumString;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MemoryStoreConfig {
    pub capacity: String,

    #[serde(default = "as_default_buffer_ticket_timeout_sec")]
    pub buffer_ticket_timeout_sec: i64,
    #[serde(default = "as_default_buffer_ticket_timeout_check_interval_sec")]
    pub buffer_ticket_check_interval_sec: i64,

    // Disabled when omitted. Allocated memory must stay above the ratio for this duration.
    pub allocated_buffer_high_watermark_duration_sec: Option<u64>,
    #[serde(default = "as_default_allocated_buffer_high_watermark_ratio")]
    pub allocated_buffer_high_watermark_ratio: f64,

    #[serde(default = "as_default_buffer_type")]
    pub buffer_type: BufferType,
}

fn as_default_buffer_type() -> BufferType {
    BufferType::DEFAULT
}

fn as_default_buffer_ticket_timeout_check_interval_sec() -> i64 {
    10
}

fn as_default_buffer_ticket_timeout_sec() -> i64 {
    5 * 60
}

fn as_default_allocated_buffer_high_watermark_ratio() -> f64 {
    0.5
}

impl MemoryStoreConfig {
    pub fn new(capacity: String) -> Self {
        Self {
            capacity,
            buffer_ticket_timeout_sec: as_default_buffer_ticket_timeout_sec(),
            buffer_ticket_check_interval_sec: as_default_buffer_ticket_timeout_check_interval_sec(),
            allocated_buffer_high_watermark_duration_sec: None,
            allocated_buffer_high_watermark_ratio: as_default_allocated_buffer_high_watermark_ratio(
            ),
            buffer_type: BufferType::DEFAULT,
        }
    }

    pub fn from(capacity: String, buffer_ticket_timeout_sec: i64) -> Self {
        Self {
            capacity,
            buffer_ticket_timeout_sec,
            buffer_ticket_check_interval_sec: as_default_buffer_ticket_timeout_check_interval_sec(),
            allocated_buffer_high_watermark_duration_sec: None,
            allocated_buffer_high_watermark_ratio: as_default_allocated_buffer_high_watermark_ratio(
            ),
            buffer_type: BufferType::DEFAULT,
        }
    }
}

// =========================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ObjectStoreConfig {
    /// Bucket and optional key prefix, e.g. gs://bucket/shuffle or s3://bucket/shuffle.
    pub root: String,
    #[serde(default = "default_object_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "default_object_io_timeout_sec")]
    pub io_timeout_sec: u64,
    #[serde(default)]
    pub multipart_upload: MultipartUploadOptions,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct MultipartUploadOptions {
    /// Use multipart uploads by default for objects larger than chunk_size.
    pub enabled: bool,
    /// Objects up to this size (data plus index) use a single request.
    pub chunk_size: ByteSize,
    /// Maximum number of parts uploaded concurrently per object.
    pub concurrency: usize,
}

impl Default for MultipartUploadOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            chunk_size: ByteSize::mib(8),
            concurrency: 2,
        }
    }
}

pub type GcsStoreConfig = ObjectStoreConfig;
pub type S3StoreConfig = ObjectStoreConfig;

fn default_object_concurrency() -> usize {
    8
}

fn default_object_io_timeout_sec() -> u64 {
    120
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HdfsStoreConfig {
    #[serde(default = "as_default_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "as_default_partition_write_max_concurrency")]
    pub partition_write_max_concurrency: usize,

    pub kerberos_security_config: Option<KerberosSecurityConfig>,

    #[serde(default = "bool::default")]
    pub precheck_enable: bool,
}
fn as_default_max_concurrency() -> usize {
    50
}
fn as_default_partition_write_max_concurrency() -> usize {
    20
}

impl Default for HdfsStoreConfig {
    fn default() -> Self {
        Self {
            max_concurrency: as_default_max_concurrency(),
            partition_write_max_concurrency: as_default_partition_write_max_concurrency(),
            kerberos_security_config: None,
            precheck_enable: false,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct KerberosSecurityConfig {
    pub keytab_path: String,
    pub principal: String,
}

// =========================================================

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct FileSpillOptions {
    // spill based on the single partition file size
    pub spill_on_file_size: bool,

    // spill based on the disk capacity pressure
    pub spill_on_disk_pressure: bool,
    pub disk_spill_high_watermark_ratio: Option<f64>,
    pub disk_spill_low_watermark_ratio: Option<f64>,

    // generic options for the async spill manager
    pub max_concurrency: usize,
    pub max_attempts: usize,
    pub retry_interval_ms: u64,
}

impl Default for FileSpillOptions {
    fn default() -> Self {
        Self {
            spill_on_file_size: true,
            spill_on_disk_pressure: false,
            disk_spill_high_watermark_ratio: None,
            disk_spill_low_watermark_ratio: None,
            max_concurrency: 4,
            max_attempts: 3,
            retry_interval_ms: 1000,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LocalfileStoreConfig {
    pub data_paths: Vec<String>,
    pub min_number_of_available_disks: Option<i32>,
    /// Rotate at this size even when uploads are disabled. Disk pressure can also force rotation.
    pub single_partition_file_size_threshold: Option<ByteSize>,
    /// Upload rotated files to the remote store. Omit to keep them on local disk.
    pub async_spill: Option<FileSpillOptions>,

    #[serde(
        default = "as_default_write_concurrency_per_disk",
        deserialize_with = "deserialize_write_concurrency_per_disk"
    )]
    pub write_concurrency_per_disk: usize,

    #[serde(default = "bool::default")]
    pub launch_purge_enable: bool,

    #[serde(default = "as_default_disk_high_watermark")]
    pub disk_high_watermark: f32,
    #[serde(default = "as_default_disk_low_watermark")]
    pub disk_low_watermark: f32,
    #[serde(default = "as_default_disk_write_buf_capacity")]
    pub disk_write_buf_capacity: String,
    #[serde(default = "as_default_disk_read_buf_capacity")]
    pub disk_read_buf_capacity: String,
    #[serde(default = "as_default_disk_healthy_check_interval_sec")]
    pub disk_healthy_check_interval_sec: u64,

    #[serde(default = "as_default_direct_io_append_enable")]
    pub direct_io_append_enable: bool,

    #[serde(default = "as_default_io_duration_threshold_sec")]
    pub io_duration_threshold_sec: usize,

    // default is false!
    #[serde(default = "bool::default")]
    pub index_consistency_detection_enable: bool,

    pub io_limiter: Option<IoLimiterConfig>,

    pub read_ahead_options: Option<ReadAheadConfig>,

    pub io_uring_options: Option<IoUringConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct IoUringConfig {
    #[serde(default = "as_default_io_uring_threads")]
    pub threads: usize,
    #[serde(default = "as_default_io_uring_io_depth")]
    pub io_depth: usize,
}

fn as_default_io_uring_io_depth() -> usize {
    64
}

fn as_default_io_uring_threads() -> usize {
    2
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ReadAheadConfig {
    #[serde(default = "as_default_read_ahead_batch_size")]
    pub batch_size: String,
    #[serde(default = "as_default_read_ahead_batch_number")]
    pub batch_number: usize,

    #[serde(default = "bool::default")]
    pub read_plan_enable: bool,
    #[serde(default = "as_default_read_plan_concurrency")]
    pub read_plan_concurrency: usize,
}

fn as_default_read_plan_concurrency() -> usize {
    100
}

impl Default for ReadAheadConfig {
    fn default() -> Self {
        Self {
            batch_size: as_default_read_ahead_batch_size(),
            batch_number: as_default_read_ahead_batch_number(),
            read_plan_enable: false,
            read_plan_concurrency: as_default_read_plan_concurrency(),
        }
    }
}

fn as_default_read_ahead_batch_number() -> usize {
    4
}

fn as_default_read_ahead_batch_size() -> String {
    "14M".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct IoLimiterConfig {
    pub capacity: String,
    #[serde(default = "as_default_io_limit_read_enable")]
    pub read_enable: bool,
    #[serde(default = "as_default_io_limit_write_enable")]
    pub write_enable: bool,
}

fn as_default_io_limit_read_enable() -> bool {
    true
}
fn as_default_io_limit_write_enable() -> bool {
    true
}

impl Default for LocalfileStoreConfig {
    fn default() -> Self {
        LocalfileStoreConfig::new(Vec::new())
    }
}

fn as_default_io_duration_threshold_sec() -> usize {
    5 * 60
}

fn as_default_write_concurrency_per_disk() -> usize {
    4
}

fn deserialize_write_concurrency_per_disk<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: Deserializer<'de>,
{
    let value = usize::deserialize(deserializer)?;
    if value == 0 {
        return Err(serde::de::Error::custom(
            "write_concurrency_per_disk must be greater than 0",
        ));
    }
    if value > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(serde::de::Error::custom(format!(
            "write_concurrency_per_disk must not exceed {}",
            tokio::sync::Semaphore::MAX_PERMITS
        )));
    }
    Ok(value)
}

fn as_default_direct_io_append_enable() -> bool {
    true
}

fn as_default_disk_healthy_check_interval_sec() -> u64 {
    60
}
fn as_default_disk_low_watermark() -> f32 {
    0.7
}
fn as_default_disk_high_watermark() -> f32 {
    0.8
}
fn as_default_disk_write_buf_capacity() -> String {
    "1M".to_string()
}
fn as_default_disk_read_buf_capacity() -> String {
    "1M".to_string()
}

impl LocalfileStoreConfig {
    pub fn new(data_paths: Vec<String>) -> Self {
        LocalfileStoreConfig {
            data_paths,
            min_number_of_available_disks: Some(1),
            single_partition_file_size_threshold: None,
            async_spill: None,
            write_concurrency_per_disk: as_default_write_concurrency_per_disk(),
            launch_purge_enable: false,
            disk_high_watermark: as_default_disk_high_watermark(),
            disk_low_watermark: as_default_disk_low_watermark(),
            disk_write_buf_capacity: as_default_disk_write_buf_capacity(),
            disk_read_buf_capacity: as_default_disk_read_buf_capacity(),
            disk_healthy_check_interval_sec: as_default_disk_healthy_check_interval_sec(),
            direct_io_append_enable: as_default_direct_io_append_enable(),
            io_duration_threshold_sec: as_default_io_duration_threshold_sec(),
            index_consistency_detection_enable: false,
            io_limiter: None,
            read_ahead_options: None,
            io_uring_options: None,
        }
    }
}

// =========================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct RuntimeConfig {
    pub read_thread_num: usize,
    pub localfile_write_thread_num: usize,
    /// Worker threads for HDFS, GCS, and S3 spills.
    #[serde(alias = "hdfs_write_thread_num")]
    pub remote_store_thread_num: usize,
    /// Worker threads for the HTTP monitoring service.
    pub http_thread_num: usize,
    pub default_thread_num: usize,
    pub dispatch_thread_num: usize,
    pub read_ahead_thread_number: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        RuntimeConfig {
            read_thread_num: 100,
            localfile_write_thread_num: 100,
            remote_store_thread_num: 20,
            http_thread_num: 2,
            default_thread_num: 10,
            dispatch_thread_num: 100,
            read_ahead_thread_number: 100,
        }
    }
}

// =========================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct HealthServiceConfig {
    pub alive_app_number_max_limit: Option<usize>,
    pub disk_used_ratio_health_threshold: Option<f64>,
    // the threshold of the memory allocated from allocator
    pub memory_allocated_threshold: Option<String>,

    pub service_hang_of_mem_continuous_unchange_sec: Option<usize>,
    pub service_hang_of_app_valid_number: Option<usize>,
}

// =========================================================

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SpillSchedulingPolicy {
    #[default]
    Fifo,
    PartitionPriority,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HybridStoreConfig {
    #[serde(default = "as_default_memory_spill_high_watermark")]
    pub memory_spill_high_watermark: f32,
    #[serde(default = "as_default_memory_spill_low_watermark")]
    pub memory_spill_low_watermark: f32,

    pub memory_single_buffer_max_spill_size: Option<String>,
    pub memory_spill_to_cold_threshold_size: Option<String>,

    pub memory_spill_to_hdfs_concurrency: Option<i32>,

    // Selected when the localfile spill event bus starts.
    #[serde(default)]
    pub localfile_spill_scheduling_policy: SpillSchedulingPolicy,

    pub huge_partition_memory_single_buffer_max_spill_size: Option<String>,
    pub huge_partition_memory_spill_to_hdfs_threshold_size: Option<String>,
    #[serde(default = "as_default_huge_partition_fallback_enable")]
    pub huge_partition_fallback_enable: bool,

    #[serde(default = "as_default_sensitive_watermark_spill_enable")]
    pub sensitive_watermark_spill_enable: bool,

    #[serde(default = "as_default_async_watermark_spill_trigger_enable")]
    pub async_watermark_spill_trigger_enable: bool,
    #[serde(default = "as_default_async_watermark_spill_trigger_interval_ms")]
    pub async_watermark_spill_trigger_interval_ms: u64,
}

fn as_default_huge_partition_fallback_enable() -> bool {
    false
}

fn as_default_async_watermark_spill_trigger_interval_ms() -> u64 {
    500
}

fn as_default_async_watermark_spill_trigger_enable() -> bool {
    false
}

fn as_default_sensitive_watermark_spill_enable() -> bool {
    false
}

fn as_default_memory_spill_high_watermark() -> f32 {
    0.8
}
fn as_default_memory_spill_low_watermark() -> f32 {
    0.2
}

impl HybridStoreConfig {
    pub fn new(
        memory_spill_high_watermark: f32,
        memory_spill_low_watermark: f32,
        memory_single_buffer_max_spill_size: Option<String>,
    ) -> Self {
        HybridStoreConfig {
            memory_spill_high_watermark,
            memory_spill_low_watermark,
            memory_single_buffer_max_spill_size,
            memory_spill_to_cold_threshold_size: None,
            memory_spill_to_hdfs_concurrency: None,
            localfile_spill_scheduling_policy: SpillSchedulingPolicy::default(),
            huge_partition_memory_single_buffer_max_spill_size: None,
            huge_partition_memory_spill_to_hdfs_threshold_size: None,
            huge_partition_fallback_enable: as_default_huge_partition_fallback_enable(),
            sensitive_watermark_spill_enable: as_default_sensitive_watermark_spill_enable(),
            async_watermark_spill_trigger_enable: as_default_async_watermark_spill_trigger_enable(),
            async_watermark_spill_trigger_interval_ms:
                as_default_async_watermark_spill_trigger_interval_ms(),
        }
    }
}

impl Default for HybridStoreConfig {
    fn default() -> Self {
        HybridStoreConfig {
            memory_spill_high_watermark: as_default_memory_spill_high_watermark(),
            memory_spill_low_watermark: as_default_memory_spill_low_watermark(),
            memory_single_buffer_max_spill_size: None,
            memory_spill_to_cold_threshold_size: None,
            memory_spill_to_hdfs_concurrency: None,
            localfile_spill_scheduling_policy: SpillSchedulingPolicy::default(),
            huge_partition_memory_single_buffer_max_spill_size: None,
            huge_partition_memory_spill_to_hdfs_threshold_size: None,
            huge_partition_fallback_enable: as_default_huge_partition_fallback_enable(),
            sensitive_watermark_spill_enable: as_default_sensitive_watermark_spill_enable(),
            async_watermark_spill_trigger_enable: as_default_async_watermark_spill_trigger_enable(),
            async_watermark_spill_trigger_interval_ms:
                as_default_async_watermark_spill_trigger_interval_ms(),
        }
    }
}

fn as_default_runtime_config() -> RuntimeConfig {
    RuntimeConfig::default()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct HistoricalAppStoreConfig {
    pub retention_days: usize,
    pub backend: HistoricalAppStoreBackend,
    pub db_path: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum HistoricalAppStoreBackend {
    MEM,
    SLED,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
pub struct Config {
    /// Source file used for configuration reloads, when loaded from disk.
    #[serde(skip)]
    pub config_path: Option<String>,

    #[serde(default = "as_default_hybrid_store_config")]
    pub hybrid_store: HybridStoreConfig,

    pub memory_store: Option<MemoryStoreConfig>,
    pub localfile_store: Option<LocalfileStoreConfig>,
    pub hdfs_store: Option<HdfsStoreConfig>,
    pub gcs_store: Option<GcsStoreConfig>,
    /// Configure AWS_REGION and credentials on both workers and clients.
    /// Set AWS_ENDPOINT_URL_S3 to use a custom S3-compatible endpoint.
    pub s3_store: Option<S3StoreConfig>,

    #[serde(default = "as_default_storage_type")]
    pub store_type: StorageType,

    #[serde(default = "as_default_runtime_config")]
    pub runtime_config: RuntimeConfig,

    pub metrics: Option<MetricsConfig>,

    #[serde(default = "as_default_grpc_port")]
    pub grpc_port: u16,
    pub urpc_port: Option<u16>,
    /// Enable CPU affinity for gRPC and both uRPC engines.
    #[serde(default = "as_default_rpc_cpu_affinity_enabled")]
    pub rpc_cpu_affinity_enabled: bool,
    #[serde(default = "as_default_http_port")]
    pub http_port: u16,

    pub coordinator_quorum: Vec<String>,
    pub tags: Option<Vec<String>>,

    pub log: Option<LogConfig>,

    #[serde(default = "as_default_app_config")]
    pub app_config: AppConfig,

    pub tracing: Option<TracingConfig>,

    #[serde(default = "as_default_health_service_config")]
    pub health_service_config: HealthServiceConfig,

    #[serde(default = "as_default_heartbeat_interval_seconds")]
    pub heartbeat_interval_seconds: u32,

    #[serde(default = "as_default_fallback_random_ports_enable")]
    pub fallback_random_ports_enable: bool,

    #[serde(default = "as_default_initial_unhealthy_status_enable")]
    pub initial_unhealthy_status_enable: bool,

    pub historical_apps_config: Option<HistoricalAppStoreConfig>,

    #[serde(default = "as_default_conf_reload_enable")]
    pub conf_reload_enable: bool,

    pub urpc_config: Option<UrpcConfig>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct UrpcConfig {
    pub get_index_rpc_version: RpcVersion,

    #[serde(default = "as_default_streaming_parse_enabled")]
    pub streaming_parse_enabled: bool,

    #[serde(default)]
    pub write_mode: UrpcWriteMode,

    /// The pluggable network engine serving the urpc protocol.
    /// URING requires the `io-uring` cargo feature on linux, otherwise it
    /// falls back to TOKIO with a warning.
    #[serde(default)]
    pub net_engine: UrpcNetEngine,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum UrpcNetEngine {
    #[default]
    TOKIO,
    URING,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum UrpcWriteMode {
    VECTORED,
    FREEZE,
    CHUNKED,
}

impl Default for UrpcWriteMode {
    fn default() -> Self {
        UrpcWriteMode::VECTORED
    }
}

pub fn as_default_streaming_parse_enabled() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum RpcVersion {
    V1,
    V2,
    V3,
}

impl Default for RpcVersion {
    fn default() -> Self {
        RpcVersion::V1
    }
}

impl FromStr for RpcVersion {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "V1" => Ok(RpcVersion::V1),
            "V2" => Ok(RpcVersion::V2),
            "V3" => Ok(RpcVersion::V3),
            _ => Ok(RpcVersion::V1),
        }
    }
}

fn as_default_conf_reload_enable() -> bool {
    true
}

fn as_default_initial_unhealthy_status_enable() -> bool {
    false
}

fn as_default_fallback_random_ports_enable() -> bool {
    true
}

// ====
fn as_default_heartbeat_interval_seconds() -> u32 {
    2
}
fn as_default_health_service_config() -> HealthServiceConfig {
    Default::default()
}
fn as_default_hybrid_store_config() -> HybridStoreConfig {
    HybridStoreConfig::default()
}
fn as_default_http_port() -> u16 {
    20010
}

fn as_default_storage_type() -> StorageType {
    StorageType::MEMORY
}

fn as_default_grpc_port() -> u16 {
    19999
}

fn as_default_rpc_cpu_affinity_enabled() -> bool {
    true
}

// ===========

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct AppConfig {
    #[serde(default = "as_default_app_heartbeat_timeout_min")]
    pub app_heartbeat_timeout_min: u32,

    // for the partition limit mechanism
    #[serde(default = "bool::default")]
    pub partition_limit_enable: bool,

    #[serde(default = "as_default_partition_limit_threshold")]
    pub partition_limit_threshold: String,

    #[serde(default = "as_default_partition_limit_memory_backpressure_ratio")]
    pub partition_limit_memory_backpressure_ratio: f64,

    #[serde(default = "as_default_block_id_manager_type")]
    pub block_id_manager_type: BlockIdManagerType,

    // for the partition split mechanism
    #[serde(default = "bool::default")]
    pub partition_split_enable: bool,

    #[serde(default = "as_default_partition_split_threshold")]
    pub partition_split_threshold: String,
}

fn as_default_partition_limit_memory_backpressure_ratio() -> f64 {
    0.2
}

fn as_default_partition_limit_threshold() -> String {
    "20G".to_owned()
}

impl Default for AppConfig {
    fn default() -> Self {
        as_default_app_config()
    }
}

fn as_default_partition_split_threshold() -> String {
    "40G".to_owned()
}

fn as_default_block_id_manager_type() -> BlockIdManagerType {
    BlockIdManagerType::DEFAULT
}

fn as_default_app_config() -> AppConfig {
    AppConfig {
        app_heartbeat_timeout_min: as_default_app_heartbeat_timeout_min(),
        partition_limit_enable: false,
        partition_limit_threshold: as_default_partition_limit_threshold(),
        partition_limit_memory_backpressure_ratio:
            as_default_partition_limit_memory_backpressure_ratio(),
        block_id_manager_type: as_default_block_id_manager_type(),
        partition_split_enable: false,
        partition_split_threshold: as_default_partition_split_threshold(),
    }
}

fn as_default_app_heartbeat_timeout_min() -> u32 {
    10
}

// =========================================================
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TracingConfig {
    pub jaeger_reporter_endpoint: String,
    pub jaeger_service_name: String,
}

// =========================================================
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MetricsConfig {
    pub push_gateway_endpoint: Option<String>,

    #[serde(default = "as_default_push_interval_sec")]
    pub push_interval_sec: u32,

    pub labels: Option<HashMap<String, String>>,
}

fn as_default_push_interval_sec() -> u32 {
    10
}

// =========================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct LogConfig {
    pub path: String,
    #[serde(default = "as_default_rotation_config")]
    pub rotation: RotationConfig,

    #[serde(default = "as_default_max_file_size")]
    pub max_file_size: String,
    #[serde(default = "as_default_max_log_files")]
    pub max_log_files: usize,
    #[serde(default = "as_default_log_level")]
    pub log_level: LogLevel,
}

fn as_default_log_level() -> LogLevel {
    LogLevel::INFO
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum LogLevel {
    DEBUG,
    INFO,
    WARN,
}

fn as_default_max_file_size() -> String {
    "512M".to_string()
}

fn as_default_max_log_files() -> usize {
    10
}

fn as_default_rotation_config() -> RotationConfig {
    RotationConfig::Daily
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            path: "/tmp/".to_string(),
            rotation: RotationConfig::Hourly,
            max_file_size: as_default_max_file_size(),
            max_log_files: as_default_max_log_files(),
            log_level: as_default_log_level(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum RotationConfig {
    Hourly,
    Daily,
    Never,
}

// =========================================================

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Copy, Eq, Hash, EnumString)]
#[allow(non_camel_case_types)]
pub enum StorageType {
    MEMORY = 1,
    LOCALFILE = 2,
    MEMORY_LOCALFILE = 3,
    HDFS = 4,
    MEMORY_HDFS = 5,
    MEMORY_LOCALFILE_HDFS = 7,
    #[strum(serialize = "GCS", serialize = "gcs", serialize = "gs")]
    GCS = 8,
    MEMORY_GCS = 9,
    MEMORY_LOCALFILE_GCS = 11,
    #[strum(serialize = "S3", serialize = "s3")]
    S3 = 16,
    MEMORY_S3 = 17,
    MEMORY_LOCALFILE_S3 = 19,
}

impl Default for StorageType {
    fn default() -> Self {
        StorageType::MEMORY
    }
}

impl StorageType {
    /// Whether a concrete spill target is remote.
    pub fn is_remote(&self) -> bool {
        matches!(self, Self::HDFS | Self::GCS | Self::S3)
    }

    pub fn contains_localfile(storage_type: &StorageType) -> bool {
        let val = *storage_type as u8;
        val & *&StorageType::LOCALFILE as u8 != 0
    }

    pub fn contains_memory(storage_type: &StorageType) -> bool {
        let val = *storage_type as u8;
        val & *&StorageType::MEMORY as u8 != 0
    }

    pub fn contains_gcs(&self) -> bool {
        *self as u8 & Self::GCS as u8 != 0
    }

    pub fn contains_s3(&self) -> bool {
        *self as u8 & Self::S3 as u8 != 0
    }

    pub fn contains_hdfs(storage_type: &StorageType) -> bool {
        let val = *storage_type as u8;
        val & *&StorageType::HDFS as u8 != 0
    }
}

const CONFIG_FILE_PATH_KEY: &str = "WORKER_CONFIG_PATH";

impl Config {
    pub(crate) fn object_store_config(&self) -> Option<(StorageType, &ObjectStoreConfig)> {
        let (backend, config) = if self.store_type.contains_gcs() {
            (StorageType::GCS, &self.gcs_store)
        } else if self.store_type.contains_s3() {
            (StorageType::S3, &self.s3_store)
        } else {
            return None;
        };
        let config = config
            .as_ref()
            .unwrap_or_else(|| panic!("Missing {backend:?} store configuration"));
        Some((backend, config))
    }

    pub fn from(cfg_path: &str) -> Self {
        let path = Path::new(cfg_path);

        // Read the file content as a string
        let file_content = fs::read_to_string(path).expect("Failed to read file");

        let mut config: Self = toml::from_str(&file_content).unwrap();
        config.config_path = Some(cfg_path.to_string());
        config
    }

    pub fn create_from_env() -> Config {
        let path = match std::env::var(CONFIG_FILE_PATH_KEY) {
            Ok(val) => val,
            _ => panic!(
                "config path must be set in env args. key: {}",
                CONFIG_FILE_PATH_KEY
            ),
        };

        Config::from(&path)
    }

    pub fn create_mem_localfile_config(
        grpc_port: i32,
        capacity: String,
        local_data_path: String,
    ) -> Config {
        let toml_str = format!(
            r#"
        store_type = "MEMORY_LOCALFILE"
        coordinator_quorum = [""]
        grpc_port = {:?}

        [memory_store]
        capacity = {:?}

        [localfile_store]
        data_paths = [{:?}]
        "#,
            grpc_port, capacity, local_data_path
        );

        toml::from_str(toml_str.as_str()).unwrap()
    }

    pub fn create_simple_config() -> Config {
        let toml_str = r#"
        store_type = "MEMORY"
        coordinator_quorum = [""]
        grpc_port = 19999

        [memory_store]
        capacity = "1M"

        [hybrid_store]
        memory_spill_high_watermark = 0.8
        memory_spill_low_watermark = 0.2
        memory_single_buffer_max_spill_size = "256M"
        "#;

        toml::from_str(toml_str).unwrap()
    }
}

#[cfg(test)]
mod test {
    use crate::config::{
        as_default_app_heartbeat_timeout_min, as_default_write_concurrency_per_disk, Config,
        GcsStoreConfig, MemoryStoreConfig, RpcVersion, RuntimeConfig, StorageType, UrpcConfig,
        UrpcWriteMode,
    };
    use crate::store::mem::buffer::BufferType;
    use bytesize::ByteSize;
    use std::str::FromStr;

    #[test]
    fn storage_type_test() {
        let stype = StorageType::MEMORY_LOCALFILE;
        assert_eq!(true, StorageType::contains_localfile(&stype));

        let stype = StorageType::MEMORY_LOCALFILE;
        assert_eq!(true, StorageType::contains_memory(&stype));
        assert_eq!(false, StorageType::contains_hdfs(&stype));

        let stype = StorageType::MEMORY_LOCALFILE_HDFS;
        assert_eq!(true, StorageType::contains_hdfs(&stype));

        assert!(StorageType::HDFS.is_remote());
        assert!(StorageType::GCS.is_remote());
        assert!(StorageType::S3.is_remote());
        assert!(!StorageType::MEMORY.is_remote());
        assert!(!StorageType::LOCALFILE.is_remote());
    }

    #[test]
    fn storage_type_from_str() {
        assert_eq!(StorageType::from_str("gs").unwrap(), StorageType::GCS);
        assert_eq!(StorageType::from_str("s3").unwrap(), StorageType::S3);
        assert_eq!(StorageType::from_str("GCS").unwrap(), StorageType::GCS);
        assert_eq!(StorageType::from_str("S3").unwrap(), StorageType::S3);
        assert!(StorageType::from_str("unknown").is_err());
    }

    #[test]
    fn s3_storage_modes_select_the_s3_config() {
        for (mode, localfile) in [("MEMORY_S3", false), ("MEMORY_LOCALFILE_S3", true)] {
            let config: Config = toml::from_str(&format!(
                r#"
                store_type = "{mode}"
                coordinator_quorum = []
                [gcs_store]
                root = "gs://other"
                [s3_store]
                root = "s3://bucket/shuffle"
            "#
            ))
            .unwrap();
            assert!(StorageType::contains_memory(&config.store_type));
            assert_eq!(
                StorageType::contains_localfile(&config.store_type),
                localfile
            );
            let (backend, conf) = config.object_store_config().unwrap();
            assert_eq!(backend, StorageType::S3);
            assert_eq!(conf.root, "s3://bucket/shuffle");
            assert_eq!(conf.max_concurrency, 8);
            assert_eq!(conf.io_timeout_sec, 120);
        }
    }

    #[test]
    fn config_create() {
        let config =
            Config::create_mem_localfile_config(100, "20g".to_string(), "/tmp/a".to_string());
        println!("{:#?}", config);
    }

    #[test]
    fn gcs_io_timeout_defaults_to_120_seconds_and_can_be_overridden() {
        let root = r#"root = "gs://my-bucket/shuffle""#;
        let default: GcsStoreConfig = toml::from_str(root).unwrap();
        let custom: GcsStoreConfig =
            toml::from_str(&format!("{root}\nio_timeout_sec = 30")).unwrap();

        assert_eq!(default.io_timeout_sec, 120);
        assert_eq!(custom.io_timeout_sec, 30);
    }

    #[test]
    fn indexed_memory_buffer_config_supports_legacy_name() {
        let indexed: MemoryStoreConfig =
            toml::from_str("capacity = \"1M\"\nbuffer_type = \"INDEXED\"").unwrap();
        let legacy: MemoryStoreConfig =
            toml::from_str("capacity = \"1M\"\nbuffer_type = \"EXPERIMENTAL\"").unwrap();

        assert_eq!(BufferType::INDEXED, indexed.buffer_type);
        assert_eq!(BufferType::INDEXED, legacy.buffer_type);

        let encoded = toml::to_string(&indexed).unwrap();
        assert!(encoded.contains("buffer_type = \"INDEXED\""));
        assert!(!encoded.contains("EXPERIMENTAL"));
    }

    #[test]
    fn remote_store_threads_accept_legacy_name_and_keep_http_independent() {
        let legacy: RuntimeConfig =
            toml::from_str("hdfs_write_thread_num = 7\nhttp_thread_num = 3").unwrap();
        let current: RuntimeConfig =
            toml::from_str("remote_store_thread_num = 7\nhttp_thread_num = 3").unwrap();
        assert_eq!(legacy, current);
        assert_eq!(current.remote_store_thread_num, 7);
        assert_eq!(current.http_thread_num, 3);

        let http_only: RuntimeConfig = toml::from_str("http_thread_num = 3").unwrap();
        assert_eq!(http_only.remote_store_thread_num, 20);
        let encoded = toml::to_string(&legacy).unwrap();
        assert!(encoded.contains("remote_store_thread_num = 7"));
        assert!(!encoded.contains("hdfs_write_thread_num"));
    }

    #[test]
    fn config_test() {
        let toml_str = r#"
        store_type = "MEMORY_LOCALFILE"
        coordinator_quorum = ["xxxxxxx"]

        [urpc_config]
        get_index_rpc_version = "V2"
        streaming_parse_enabled = true
        write_mode = "FREEZE"

        [memory_store]
        capacity = "1024M"

        [localfile_store]
        data_paths = ["/data1/uniffle"]

        [hybrid_store]
        memory_spill_high_watermark = 0.8
        memory_spill_low_watermark = 0.2
        memory_single_buffer_max_spill_size = "256M"
        huge_partition_memory_single_buffer_max_spill_size = "128M"

        [hdfs_store]
        max_concurrency = 10

        [hdfs_store.kerberos_security_config]
        keytab_path = "/tmp/a.keytab"
        principal = "a@xxx"

        [metrics]
        push_gateway_endpoint = "http://localhost:5000"
        labels = { l1 = "k1", l2 = "k2" }

        [runtime_config]
        read_thread_num = 512
        localfile_write_thread_num = 60
        remote_store_thread_num = 40
        http_thread_num = 2
        default_thread_num = 4
        dispatch_thread_num = 4
        "#;

        let decoded: Config = toml::from_str(toml_str).unwrap();
        println!("{:#?}", decoded);

        assert_eq!(
            Some("128M"),
            decoded
                .hybrid_store
                .huge_partition_memory_single_buffer_max_spill_size
                .as_deref()
        );

        let capacity = ByteSize::from_str(&decoded.memory_store.unwrap().capacity).unwrap();
        assert_eq!(ByteSize::from_str("1024M").unwrap(), capacity);

        assert_eq!(
            RpcVersion::V2,
            decoded.urpc_config.as_ref().unwrap().get_index_rpc_version
        );
        assert_eq!(
            true,
            decoded
                .urpc_config
                .as_ref()
                .unwrap()
                .streaming_parse_enabled
        );
        assert_eq!(
            as_default_write_concurrency_per_disk(),
            decoded
                .localfile_store
                .as_ref()
                .unwrap()
                .write_concurrency_per_disk
        );
        assert_eq!(
            UrpcWriteMode::FREEZE,
            decoded.urpc_config.as_ref().unwrap().write_mode
        );

        // check the app config.
        assert_eq!(
            decoded.app_config.app_heartbeat_timeout_min,
            as_default_app_heartbeat_timeout_min(),
        );

        // check the runtime config
        // the read_ahead_thread_number is missing, it will be as the default value
        assert_eq!(
            decoded.runtime_config.read_ahead_thread_number,
            RuntimeConfig::default().read_ahead_thread_number,
        );

        // check kerberos config
        let hdfs = decoded.hdfs_store.unwrap();
        let kerberos_config = hdfs.kerberos_security_config.unwrap();
        assert_eq!(kerberos_config.principal, "a@xxx");

        // check labels of metrics
        let metrics_labels = decoded.metrics.unwrap().labels;
        assert_eq!(2, metrics_labels.unwrap().len());
    }

    #[test]
    fn single_partition_file_size_threshold_is_optional() {
        let parse = |toml| toml::from_str::<super::LocalfileStoreConfig>(toml);
        let config = parse("data_paths = []").unwrap();
        assert_eq!(config.single_partition_file_size_threshold, None);

        let config =
            parse("data_paths = []\nsingle_partition_file_size_threshold = \"128MiB\"").unwrap();
        assert_eq!(
            config.single_partition_file_size_threshold,
            Some(ByteSize::mib(128))
        );
        assert!(
            parse("data_paths = []\nsingle_partition_file_size_threshold = \"invalid\"").is_err()
        );
    }

    #[test]
    fn localfile_write_concurrency_must_be_positive() {
        let toml_str = r#"
        data_paths = ["/data1/uniffle"]
        write_concurrency_per_disk = 0
        "#;

        assert!(toml::from_str::<super::LocalfileStoreConfig>(toml_str).is_err());
    }

    #[test]
    fn localfile_write_concurrency_accepts_positive_value() {
        let toml_str = r#"
        data_paths = ["/data1/uniffle"]
        write_concurrency_per_disk = 7
        "#;

        let config = toml::from_str::<super::LocalfileStoreConfig>(toml_str).unwrap();
        assert_eq!(7, config.write_concurrency_per_disk);
    }

    #[test]
    fn localfile_write_concurrency_must_not_exceed_semaphore_limit() {
        let toml_str = format!(
            r#"
            data_paths = ["/data1/uniffle"]
            write_concurrency_per_disk = {}
            "#,
            tokio::sync::Semaphore::MAX_PERMITS + 1
        );

        assert!(toml::from_str::<super::LocalfileStoreConfig>(&toml_str).is_err());
    }

    #[test]
    fn legacy_localfile_spill_concurrency_is_ignored() {
        let toml_str = r#"
        store_type = "MEMORY_LOCALFILE"
        coordinator_quorum = [""]

        [memory_store]
        capacity = "1M"

        [localfile_store]
        data_paths = ["/data1/uniffle"]

        [hybrid_store]
        memory_spill_to_localfile_concurrency = 4000
        "#;

        let config: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(
            as_default_write_concurrency_per_disk(),
            config
                .localfile_store
                .as_ref()
                .unwrap()
                .write_concurrency_per_disk
        );
        assert!(!serde_json::to_value(config)
            .unwrap()
            .get("hybrid_store")
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("memory_spill_to_localfile_concurrency"));
    }

    #[test]
    fn rpc_cpu_affinity_defaults_to_enabled_when_loading_config() {
        let config: Config = toml::from_str("coordinator_quorum = []").unwrap();
        assert!(config.rpc_cpu_affinity_enabled);
    }

    #[test]
    fn urpc_write_mode_defaults_to_vectored() {
        let config: UrpcConfig = toml::from_str("get_index_rpc_version = \"V1\"").unwrap();
        assert_eq!(UrpcWriteMode::VECTORED, config.write_mode);
    }

    #[test]
    fn urpc_streaming_parse_defaults_to_enabled() {
        let config: UrpcConfig = toml::from_str("get_index_rpc_version = \"V1\"").unwrap();
        assert!(config.streaming_parse_enabled);
    }
}
