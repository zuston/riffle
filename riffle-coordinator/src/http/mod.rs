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

mod application;
mod worker;

use crate::application::ApplicationManager;
use crate::cluster::ClusterManagerRef;
use application::ApplicationHandler;
use log::info;
use poem::listener::TcpAcceptor;
use poem::{get, EndpointExt, Route, Server};
use riffle_server::http::Handler;
use std::future::Future;
use tokio::net::TcpListener;

fn routes(application_manager: ApplicationManager, cluster_manager: ClusterManagerRef) -> Route {
    let handler = ApplicationHandler::new(application_manager.clone());
    Route::new()
        .at(
            "/metrics",
            get(worker::metrics).data(cluster_manager.clone()),
        )
        .at("/workers", get(worker::workers).data(cluster_manager))
        .at(handler.get_route_path(), handler.get_route_method())
        .at(
            "/apps/:app_id",
            get(application::application).data(application_manager),
        )
}

pub async fn serve(
    application_manager: ApplicationManager,
    cluster_manager: ClusterManagerRef,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    info!("Starting HTTP server on {}", listener.local_addr()?);
    Server::new_with_acceptor(TcpAcceptor::from_tokio(listener)?)
        .run_with_graceful_shutdown(routes(application_manager, cluster_manager), shutdown, None)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ClusterManager;
    use crate::config::Config;
    use crate::grpc::service::DefaultCoordinatorServer;
    use poem::{Endpoint, Request};
    use riffle_proto::uniffle::coordinator_server_server::CoordinatorServer;
    use riffle_proto::uniffle::{ApplicationInfo, ShuffleServerHeartBeatRequest, ShuffleServerId};
    use serde_json::json;

    async fn get_workers(endpoint: &Route) -> serde_json::Value {
        let response = endpoint
            .call(Request::builder().uri("/workers".parse().unwrap()).finish())
            .await
            .unwrap();
        assert_eq!(response.status(), poem::http::StatusCode::OK);
        assert_eq!(
            response.content_type(),
            Some("application/json; charset=utf-8")
        );
        response.into_body().into_json().await.unwrap()
    }

    async fn assert_metrics(endpoint: &Route, registered: usize, available: usize) {
        let response = endpoint
            .call(Request::builder().uri("/metrics".parse().unwrap()).finish())
            .await
            .unwrap();
        assert_eq!(response.status(), poem::http::StatusCode::OK);
        assert_eq!(
            response.content_type(),
            Some("text/plain; version=0.0.4; charset=utf-8")
        );
        let metrics = response.into_body().into_string().await.unwrap();
        assert!(metrics.contains(&format!(
            "riffle_coordinator_registered_workers {registered}\n"
        )));
        assert!(metrics.contains(&format!(
            "riffle_coordinator_available_workers {available}\n"
        )));
    }

    #[tokio::test]
    async fn workers_endpoint_reflects_heartbeat_updates() {
        use riffle_proto::uniffle::{ServerStatus, StorageInfo};
        let apps = ApplicationManager::default();
        let cluster = ClusterManager::new(&Config::default());
        let coordinator = DefaultCoordinatorServer::new(&cluster, &apps);
        let endpoint = routes(apps, cluster);
        assert_eq!(get_workers(&endpoint).await, json!([]));
        assert_metrics(&endpoint, 0, 0).await;

        let mut heartbeat = ShuffleServerHeartBeatRequest {
            server_id: Some(ShuffleServerId {
                id: "worker-b".into(),
                ip: "10.0.0.2".into(),
                port: 21100,
                netty_port: 22200,
                jetty_port: 19998,
            }),
            tags: vec!["GRPC_NETTY".into()],
            start_time_ms: Some(1_000),
            available_memory: 4096,
            used_memory: 512,
            pre_allocated_memory: 16,
            event_num_in_flush: 2,
            version: Some("0.30.0".into()),
            git_commit_id: Some("abc".into()),
            ..Default::default()
        };
        coordinator
            .heartbeat(tonic::Request::new(heartbeat.clone()))
            .await
            .unwrap();
        let workers = get_workers(&endpoint).await;
        assert_metrics(&endpoint, 1, 1).await;
        let age = workers[0]["last_heartbeat_age_ms"].as_u64().unwrap();
        assert_eq!(
            workers,
            json!([{
                "id": "worker-b", "ip": "10.0.0.2", "grpc_port": 21100, "urpc_port": 22200,
                "http_port": 19998, "tags": ["GRPC_NETTY"], "is_healthy": true,
                "available": true, "status": "ACTIVE", "server_start_time": "1970-01-01T00:00:01Z",
                "last_heartbeat_age_ms": age, "version": "0.30.0", "git_commit_id": "abc",
                "memory": {"used_bytes": 512, "reserved_bytes": 16, "free_bytes": 4096},
                "event_num_in_flush": 2, "storage": []
            }])
        );

        heartbeat.status = ServerStatus::Decommissioning.into();
        coordinator
            .heartbeat(tonic::Request::new(heartbeat.clone()))
            .await
            .unwrap();
        heartbeat.server_id.as_mut().unwrap().id = "worker-a".into();
        heartbeat.status = ServerStatus::Active.into();
        heartbeat.available_memory = 0;
        heartbeat.storage_info.insert(
            "/data".into(),
            StorageInfo {
                mount_point: "/data".into(),
                capacity: 1024,
                used_bytes: 64,
                ..Default::default()
            },
        );
        coordinator
            .heartbeat(tonic::Request::new(heartbeat))
            .await
            .unwrap();
        let workers = get_workers(&endpoint).await;
        assert_eq!(workers.as_array().unwrap().len(), 2);
        assert_metrics(&endpoint, 2, 0).await;
        assert_eq!(workers[0]["id"], "worker-a");
        assert_eq!(workers[0]["available"], false);
        assert_eq!(workers[0]["storage"][0]["mount_point"], "/data");
        assert_eq!(workers[0]["storage"][0]["used_bytes"], 64);
        assert_eq!(workers[1]["status"], "DECOMMISSIONING");
        assert_eq!(workers[1]["available"], false);
    }

    #[tokio::test]
    async fn apps_endpoint_returns_aggregated_usage() {
        let manager = ApplicationManager::default();
        let cluster = ClusterManager::new(&Config::default());
        let endpoint = routes(manager.clone(), cluster.clone());
        let coordinator = DefaultCoordinatorServer::new(&cluster, &manager);
        let response = endpoint
            .call(Request::builder().uri("/apps".parse().unwrap()).finish())
            .await
            .unwrap();
        assert_eq!(response.status(), poem::http::StatusCode::OK);
        assert_eq!(response.into_body().into_string().await.unwrap(), "[]");

        manager.register("app-b".to_string(), "user-b".to_string());
        manager.register("app-a".to_string(), "user-a".to_string());
        for (server_id, total_size) in [("server-b", 100), ("server-a", 200)] {
            coordinator
                .heartbeat(tonic::Request::new(ShuffleServerHeartBeatRequest {
                    server_id: Some(ShuffleServerId {
                        id: server_id.to_string(),
                        ip: "127.0.0.1".to_string(),
                        port: 1,
                        ..Default::default()
                    }),
                    application_info: vec![ApplicationInfo {
                        app_id: "app-a".to_string(),
                        total_size,
                        memory_size: 10,
                        local_total_size: 20,
                        hadoop_total_size: 30,
                        ..Default::default()
                    }],
                    ..Default::default()
                }))
                .await
                .unwrap();
        }

        let response = endpoint
            .call(Request::builder().uri("/apps".parse().unwrap()).finish())
            .await
            .unwrap();
        assert_eq!(response.status(), poem::http::StatusCode::OK);
        assert_eq!(
            response.content_type(),
            Some("application/json; charset=utf-8")
        );
        let apps: serde_json::Value = response.into_body().into_json().await.unwrap();
        assert_eq!(apps.as_array().unwrap().len(), 2);
        assert_eq!(apps[0]["app_id"], "app-a");
        assert_eq!(apps[0]["user"], "user-a");
        assert!(apps[0]["start_time"].as_str().is_some());
        assert!(apps[0]["last_heartbeat_time"].as_str().is_some());
        assert!(apps[0].get("server_ids").is_none());
        assert_eq!(
            apps[0]["stats"],
            json!({
                "received_bytes": 300,
                "resident_bytes": 120,
                "memory_bytes": 20,
                "localfile_bytes": 40,
                "hdfs_bytes": 60,
                "object_bytes": 0,
            })
        );
        assert_eq!(apps[1]["app_id"], "app-b");
        assert_eq!(apps[1]["stats"]["received_bytes"], 0);

        let response = endpoint
            .call(
                Request::builder()
                    .uri("/apps/app-a".parse().unwrap())
                    .finish(),
            )
            .await
            .unwrap();
        let app: serde_json::Value = response.into_body().into_json().await.unwrap();
        assert_eq!(app, apps[0]);

        let error = endpoint
            .call(
                Request::builder()
                    .uri("/apps/unknown".parse().unwrap())
                    .finish(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.status(), poem::http::StatusCode::NOT_FOUND);
    }
}
