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

use crate::http::Handler;
use crate::metric::{ensure_custom_metrics, REGISTRY};
use log::error;
use poem::endpoint::make_sync;
use poem::{get, Response, RouteMethod};

pub struct MetricsHTTPHandler {}

impl Default for MetricsHTTPHandler {
    fn default() -> Self {
        Self {}
    }
}

impl Handler for MetricsHTTPHandler {
    fn get_route_method(&self) -> RouteMethod {
        get(make_sync(|_| {
            use prometheus::Encoder;
            ensure_custom_metrics();
            let encoder = prometheus::TextEncoder::new();

            let mut buffer = Vec::new();
            if let Err(e) = encoder.encode(&REGISTRY.gather(), &mut buffer) {
                error!("could not encode custom metrics: {:?}", e);
            };
            if let Err(e) = encoder.encode(&prometheus::gather(), &mut buffer) {
                error!("could not encode prometheus metrics: {:?}", e);
            };
            Response::builder()
                .content_type(encoder.format_type())
                .body(buffer)
        }))
    }

    fn get_route_path(&self) -> String {
        "/metrics".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use poem::{Endpoint, Request};

    #[tokio::test]
    async fn repeated_scrapes_expose_traffic_without_a_push_reporter() {
        let endpoint = MetricsHTTPHandler::default().get_route_method();
        for _ in 0..2 {
            let response = endpoint.call(Request::default()).await.unwrap();
            assert_eq!(response.status(), poem::http::StatusCode::OK);
            assert!(response.content_type().unwrap().starts_with("text/plain"));
            let text = response.into_body().into_string().await.unwrap();
            for name in ["total_received_data", "total_read_data"] {
                let prefix = format!("{name} ");
                assert_eq!(
                    text.lines()
                        .filter(|line| line.starts_with(&prefix))
                        .count(),
                    1
                );
            }
        }
    }
}
