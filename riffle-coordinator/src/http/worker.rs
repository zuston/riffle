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

use crate::cluster::server_node::{ServerStatus, ShuffleServerNode, StorageInfo};
use crate::cluster::ClusterManagerRef;
use chrono::{DateTime, Utc};
use poem::web::{Data, Json};
use poem::{handler, Response};
use serde::Serialize;
use std::time::Instant;

#[derive(Serialize)]
pub(super) struct WorkerSnapshot {
    id: String,
    ip: String,
    grpc_port: usize,
    urpc_port: usize,
    http_port: usize,
    status: &'static str,
    is_healthy: bool,
    available: bool,
    version: Option<String>,
    git_commit_id: Option<String>,
    tags: Vec<String>,
    server_start_time: DateTime<Utc>,
    last_heartbeat_age_ms: u128,
    memory: MemorySnapshot,
    event_num_in_flush: usize,
    storage: Vec<StorageInfo>,
}

#[derive(Serialize)]
struct MemorySnapshot {
    used_bytes: usize,
    free_bytes: usize,
    reserved_bytes: usize,
}

impl WorkerSnapshot {
    fn new(node: ShuffleServerNode, last_heartbeat: Instant) -> Self {
        let available = node.is_available();
        let mut storage: Vec<_> = node.storage_info.into_values().collect();
        storage.sort_unstable_by(|a, b| a.mount_point.cmp(&b.mount_point));
        Self {
            id: node.id,
            ip: node.ip,
            grpc_port: node.grpc_port,
            urpc_port: node.netty_port,
            http_port: node.http_port,
            status: match node.status {
                ServerStatus::Active => "ACTIVE",
                ServerStatus::Decommissioning => "DECOMMISSIONING",
                ServerStatus::Decommissioned => "DECOMMISSIONED",
                ServerStatus::Unhealthy => "UNHEALTHY",
                ServerStatus::Excluded => "EXCLUDED",
                ServerStatus::Lost => "LOST",
            },
            is_healthy: node.is_healthy,
            available,
            version: node.version,
            git_commit_id: node.git_commit_id,
            tags: node.tags,
            server_start_time: node.server_start_time,
            last_heartbeat_age_ms: last_heartbeat.elapsed().as_millis(),
            memory: MemorySnapshot {
                used_bytes: node.used_memory,
                free_bytes: node.free_memory,
                reserved_bytes: node.reserved_memory,
            },
            event_num_in_flush: node.event_num_in_flush,
            storage,
        }
    }
}

#[handler]
pub(super) async fn workers(Data(manager): Data<&ClusterManagerRef>) -> Json<Vec<WorkerSnapshot>> {
    let mut workers: Vec<_> = manager
        .live_nodes()
        .map(|(node, last_heartbeat)| WorkerSnapshot::new(node, last_heartbeat))
        .collect();
    workers.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Json(workers)
}

#[handler]
pub(super) async fn metrics(Data(manager): Data<&ClusterManagerRef>) -> Response {
    let (registered, available) = manager.worker_counts();
    Response::builder()
        .content_type("text/plain; version=0.0.4; charset=utf-8")
        .body(format!(
            "# HELP riffle_coordinator_registered_workers Workers with a live heartbeat.\n\
             # TYPE riffle_coordinator_registered_workers gauge\n\
             riffle_coordinator_registered_workers {registered}\n\
             # HELP riffle_coordinator_available_workers Live workers available for new assignments.\n\
             # TYPE riffle_coordinator_available_workers gauge\n\
             riffle_coordinator_available_workers {available}\n"
        ))
}
