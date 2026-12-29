mod cluster;
mod quantity;
mod worker;

pub use cluster::{ClusterMeta, Component, ComponentSpec, DesiredCluster};
pub use worker::{DecommissionSettings, Storage, WorkerSpec};

pub const REVISION: &str = "riffle.io/revision";
pub const COORDINATOR_PORT: u16 = 21000;
pub const COORDINATOR_HTTP_PORT: u16 = 20020;
pub const WORKER_PORT: u16 = 21100;
pub const WORKER_HTTP_PORT: u16 = 19998;
pub const URPC_PORT: u16 = 22200;
