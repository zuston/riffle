use crate::app_manager::application_identifier::ApplicationId;
use crate::app_manager::purge_event::PurgeReason;
use crate::app_manager::AppManagerRef;
use crate::config::Config;
use crate::grpc::protobuf::uniffle::ServerStatus;
use crate::metric::{
    GAUGE_GRPC_REQUEST_QUEUE_SIZE, GAUGE_URPC_REQUEST_QUEUE_SIZE, TOTAL_READ_DATA,
    TOTAL_RECEIVED_DATA,
};
use crate::util;
use clap::ValueEnum;
use log::{info, warn};
use once_cell::sync::OnceCell;
use parking_lot::{RwLock, RwLockReadGuard};
use serde::{Deserialize, Serialize};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::Arc;
use strum_macros::{Display, EnumString};
use tokio::time::Instant;

const INTERVAL: u64 = 60 * 10;

pub static SERVER_STATE_MANAGER_REF: OnceCell<ServerStateManager> = OnceCell::new();

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, EnumString, Display, ValueEnum)]
pub enum ServerState {
    ACTIVE,
    DECOMMISSIONING,
    CANCEL_DECOMMISSION,
    DECOMMISSIONED,
    UNHEALTHY,
    HEALTHY,
}

impl Default for ServerState {
    fn default() -> Self {
        ServerState::ACTIVE
    }
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, PartialEq, Deserialize, EnumString, Display)]
pub enum TransitionReason {
    ADMIN_HTTP_API,
    ADMIN_GRPC,
    INTERNAL_HEALTH_CHECK,
    IGNORE,
}

#[derive(Clone)]
pub struct ServerStateManager {
    state: Arc<RwLock<ServerState>>,
    auto_shutdown: bool,
    state_time: Arc<AtomicU64>,
    app_manager_ref: AppManagerRef,

    kill_interval: Arc<AtomicU64>,
    kill_signal_send_enable: Arc<AtomicBool>,
}

#[derive(Serialize)]
pub(crate) struct DecommissionStatus {
    state: ServerState,
    active_applications: usize,
    inflight_requests: i64,
    received_bytes: u64,
    read_bytes: u64,
    safe_to_delete: bool,
}

impl ServerStateManager {
    pub fn new(app_manager: &AppManagerRef, config: &Config) -> ServerStateManager {
        let initial_status = if config.initial_unhealthy_status_enable {
            info!("Making server as unhealthy status due to the implicit setting");
            ServerState::UNHEALTHY
        } else {
            ServerState::ACTIVE
        };
        ServerStateManager {
            state: Arc::new(RwLock::new(initial_status)),
            auto_shutdown: config.decommission_auto_shutdown_enable.unwrap_or(true),
            state_time: Arc::new(AtomicU64::new(util::now_timestamp_as_sec())),
            app_manager_ref: app_manager.clone(),
            kill_interval: Arc::new(AtomicU64::new(INTERVAL)),
            kill_signal_send_enable: Arc::new(AtomicBool::new(true)),
        }
    }

    pub async fn shutdown(&self, force: bool) -> anyhow::Result<()> {
        if !force {
            let count = self.app_manager_ref.get_app_count();
            if count > 0 {
                return anyhow::bail!("Still {} apps", count);
            }
            info!("Shutting down server...");
            send_sigterm_to_self();
            return Ok(());
        }

        // force kill
        let apps = self.app_manager_ref.get_apps();
        for app in apps {
            // best effort to do this.
            let _ = self.app_manager_ref.kill_app(&app.app_id).await;
        }

        // wait all apps purged until timeout reached
        let app_manager = self.app_manager_ref.clone();
        tokio::spawn(async move {
            let timer = Instant::now();
            loop {
                let app_cnt = app_manager.get_app_count();
                if app_cnt <= 0 {
                    info!("Shutting down server since apps have been purged");
                    send_sigterm_to_self();
                    return;
                }
                // 5 min
                if timer.elapsed() > tokio::time::Duration::from_secs(5 * 60) {
                    info!(
                        "Shutting down server due to exceeding 5 minutes ({} apps remain)",
                        app_cnt
                    );
                    send_sigterm_to_self();
                    return;
                }

                tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;
            }
        });

        info!("Waiting all apps purged due to the force kill command.");
        Ok(())
    }

    pub fn as_state(&self, state: ServerState, reason: TransitionReason) {
        let mut internal_state = self.state.write();
        if *internal_state == ServerState::DECOMMISSIONED && state == ServerState::DECOMMISSIONING {
            return;
        }
        if *internal_state == state {
            warn!("Same with internal server status. Ignoring");
            return;
        }
        info!(
            "Transition from {} to {}. reason: {}",
            internal_state, state, reason
        );
        *internal_state = state;
        self.state_time.store(util::now_timestamp_as_sec(), SeqCst);
    }

    pub fn get_state(&self) -> ServerState {
        self.state.read().clone()
    }

    // Hold this guard through registration so an accepted application cannot appear
    // after the heartbeat has observed zero applications and finished decommission.
    pub(crate) fn registration_guard(&self) -> Option<RwLockReadGuard<'_, ServerState>> {
        let state = self.state.read();
        if !self.auto_shutdown
            && matches!(
                *state,
                ServerState::DECOMMISSIONING | ServerState::DECOMMISSIONED
            )
        {
            return None;
        }
        Some(state)
    }

    fn idle(&self) -> bool {
        self.app_manager_ref.get_app_count() == 0
            && GAUGE_GRPC_REQUEST_QUEUE_SIZE.get() == 0
            && GAUGE_URPC_REQUEST_QUEUE_SIZE.get() == 0
            && matches!(self.app_manager_ref.store_memory_spill_event_num(), Ok(0))
    }

    pub(crate) fn decommission_status(&self) -> DecommissionStatus {
        let state = self.state.read();
        DecommissionStatus {
            state: state.clone(),
            active_applications: self.app_manager_ref.get_app_count(),
            inflight_requests: GAUGE_GRPC_REQUEST_QUEUE_SIZE.get()
                + GAUGE_URPC_REQUEST_QUEUE_SIZE.get(),
            received_bytes: TOTAL_RECEIVED_DATA.get(),
            read_bytes: TOTAL_READ_DATA.get(),
            safe_to_delete: !self.auto_shutdown
                && *state == ServerState::DECOMMISSIONED
                && self.idle(),
        }
    }

    /// This method will be invoked periodically by heartbeat task
    pub fn get_server_status(&self) -> ServerStatus {
        // In Kubernetes only the operator can retire a Pod. Exiting here would
        // cause the kubelet to restart the old Worker and lose its state.
        if !self.auto_shutdown {
            let mut state = self.state.write();
            if *state == ServerState::DECOMMISSIONING && self.idle() {
                *state = ServerState::DECOMMISSIONED;
                info!("Decommission completed, waiting for the operator to retire this Worker");
            }
            return match *state {
                ServerState::DECOMMISSIONING => ServerStatus::Decommissioning,
                ServerState::DECOMMISSIONED => ServerStatus::Decommissioned,
                ServerState::UNHEALTHY => ServerStatus::Unhealthy,
                _ => ServerStatus::Active,
            };
        }
        let internal_state = self.get_state();

        // Due to the bug of uniffle coordinator, the decommissioning status is not valid.
        // So we have to set it as unhealthy. Tracking this problem in
        // https://github.com/apache/uniffle/issues/2443
        let server_status = match internal_state {
            ServerState::ACTIVE => ServerStatus::Active,
            ServerState::DECOMMISSIONING => ServerStatus::Unhealthy,
            ServerState::DECOMMISSIONED => ServerStatus::Unhealthy,
            ServerState::CANCEL_DECOMMISSION => ServerStatus::Active,
            ServerState::UNHEALTHY => ServerStatus::Unhealthy,
            ServerState::HEALTHY => ServerStatus::Active,
        };

        if internal_state == ServerState::DECOMMISSIONING
            && self.app_manager_ref.get_app_count() <= 0
            && util::now_timestamp_as_sec() - self.state_time.load(SeqCst)
                > self.kill_interval.load(SeqCst)
        {
            self.as_state(ServerState::DECOMMISSIONED, TransitionReason::IGNORE);
            info!("Decommission success and then to kill");

            if self.kill_signal_send_enable.load(SeqCst) {
                send_sigterm_to_self();
            }
        }

        server_status
    }

    fn set_kill_interval(&self, interval: u64) {
        self.kill_interval.store(interval, SeqCst);
    }

    fn disable_kill_signal(&self) {
        self.kill_signal_send_enable.store(false, SeqCst);
    }
}

fn send_sigterm_to_self() {
    unsafe {
        libc::kill(libc::getpid(), libc::SIGTERM);
    }
}

#[cfg(test)]
mod tests {
    use crate::app_manager::test::mock_config;
    use crate::app_manager::AppManager;
    use crate::config_reconfigure::ReconfigurableConfManager;
    use crate::grpc::protobuf::uniffle::ServerStatus;
    use crate::runtime::manager::RuntimeManager;
    use crate::server_state_manager::{ServerState, ServerStateManager, TransitionReason};
    use crate::storage::StorageService;
    use anyhow::Result;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_macro() -> Result<()> {
        let status = ServerState::CANCEL_DECOMMISSION;
        assert_eq!("CANCEL_DECOMMISSION", status.to_string());
        Ok(())
    }

    #[test]
    fn operator_controls_decommission_until_cancelled() -> Result<()> {
        use crate::app_manager::application_identifier::ApplicationId;
        use crate::app_manager::purge_event::PurgeReason;
        use crate::grpc::protobuf::uniffle::shuffle_server_server::ShuffleServer;
        use crate::grpc::protobuf::uniffle::ShuffleRegisterRequest;
        use crate::grpc::service::DefaultShuffleServer;
        use tonic::Request;

        let runtime = RuntimeManager::default();
        let mut config = mock_config();
        config.decommission_auto_shutdown_enable = Some(false);
        let reconf = ReconfigurableConfManager::new(&config, None)?;
        let storage = StorageService::init(&runtime, &config, &reconf)?;
        let apps = AppManager::get_ref(runtime.clone(), config.clone(), &storage, &reconf);
        let manager = ServerStateManager::new(&apps, &config);
        let service = DefaultShuffleServer::from(apps.clone(), &manager);
        let register = |id: &str| {
            runtime
                .wait(
                    service.register_shuffle(Request::new(ShuffleRegisterRequest {
                        app_id: id.into(),
                        shuffle_id: 1,
                        ..Default::default()
                    })),
                )
                .unwrap()
                .into_inner()
                .status
        };

        assert_eq!(register("existing"), 0);
        manager.as_state(ServerState::DECOMMISSIONING, TransitionReason::ADMIN_GRPC);
        assert_eq!(manager.get_server_status(), ServerStatus::Decommissioning);
        assert_ne!(register("late"), 0);
        let status = manager.decommission_status();
        assert_eq!(status.active_applications, 1);
        assert!(!status.safe_to_delete);

        runtime.wait(apps.purge(&PurgeReason::APP_LEVEL_EXPLICIT_UNREGISTER(
            ApplicationId::from("existing"),
        )))?;
        assert_eq!(manager.get_server_status(), ServerStatus::Decommissioned);
        manager.as_state(ServerState::DECOMMISSIONING, TransitionReason::ADMIN_GRPC);
        assert_eq!(manager.get_state(), ServerState::DECOMMISSIONED);
        assert!(manager.decommission_status().safe_to_delete);
        assert_ne!(register("late"), 0);
        manager.as_state(
            ServerState::CANCEL_DECOMMISSION,
            TransitionReason::ADMIN_GRPC,
        );
        assert_eq!(manager.get_server_status(), ServerStatus::Active);
        assert!(!manager.decommission_status().safe_to_delete);
        assert_eq!(register("new"), 0);
        Ok(())
    }

    #[test]
    fn test_decommission() -> Result<()> {
        let app_id = "test_decommission-----id".to_string();

        let runtime_manager: RuntimeManager = Default::default();
        let config = mock_config();
        let reconf_manager = ReconfigurableConfManager::new(&config, None).unwrap();

        let storage = StorageService::init(&runtime_manager, &config, &reconf_manager)?;
        let app_manager_ref = AppManager::get_ref(
            runtime_manager.clone(),
            config.clone(),
            &storage,
            &reconf_manager,
        )
        .clone();

        let server_state_manager = ServerStateManager::new(&app_manager_ref, &config);

        // case1
        server_state_manager.as_state(ServerState::DECOMMISSIONING, TransitionReason::IGNORE);
        assert_eq!(
            ServerState::DECOMMISSIONING,
            server_state_manager.get_state()
        );
        // due to the uniffle's bug
        assert_eq!(
            ServerStatus::Unhealthy,
            server_state_manager.get_server_status()
        );

        // case2
        server_state_manager.set_kill_interval(1);
        server_state_manager.disable_kill_signal();
        awaitility::at_most(Duration::from_secs(2)).until(|| {
            assert_eq!(
                server_state_manager.get_server_status(),
                ServerStatus::Unhealthy
            );
            server_state_manager.get_state() == ServerState::DECOMMISSIONED
        });

        Ok(())
    }
}
