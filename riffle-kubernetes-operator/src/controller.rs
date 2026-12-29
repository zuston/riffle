use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures::StreamExt;
use kube::{ResourceExt, api::DynamicObject, runtime::controller::Action};
use serde::Deserialize;

use crate::{
    api::{ClusterMeta, DesiredCluster},
    clients::{RiffleAdminClient, RiffleClusters},
    reconciler::ClusterReconciler,
    status::ClusterStatus,
};

const POLL: Duration = Duration::from_secs(5);

struct ControllerContext {
    clusters: RiffleClusters,
    admin: RiffleAdminClient,
    // Suppress only the watch echo of our own status writes.
    status_writes: Mutex<HashMap<String, (String, Instant)>>,
}

#[derive(Debug, thiserror::Error)]
#[error("{0:#}")]
struct ReconcileError(#[from] anyhow::Error);

pub async fn run(namespace: &str) -> Result<()> {
    let clusters = RiffleClusters::connect(namespace).await?;
    let controller = clusters.controller();
    let ctx = Arc::new(ControllerContext {
        clusters,
        admin: RiffleAdminClient::new()?,
        status_writes: Mutex::default(),
    });
    controller
        .shutdown_on_signal()
        .run(reconcile, |_, _, _| Action::requeue(POLL), ctx)
        .for_each(|result| async move {
            if let Err(error) = result {
                eprintln!("Controller error: {error}");
            }
        })
        .await;
    Ok(())
}

async fn reconcile(
    event: Arc<DynamicObject>,
    ctx: Arc<ControllerContext>,
) -> Result<Action, ReconcileError> {
    let Some(live) = ctx.clusters.current(&event).await? else {
        return Ok(Action::await_change());
    };
    let meta = ClusterMeta::read(&live.metadata)?;
    let version = live
        .resource_version()
        .context("missing resource version")?;
    {
        let mut writes = ctx.status_writes.lock().expect("status writes");
        writes.retain(|_, (_, at)| at.elapsed() < POLL);
        if let Some((saved, at)) = writes.get(&meta.uid)
            && *saved == version
        {
            return Ok(Action::requeue(POLL.saturating_sub(at.elapsed())));
        }
    }

    let cluster = ClusterReconciler::new(ctx.clusters.resources(&meta), &ctx.admin);
    let spec = &live.data["spec"];
    let previous = ClusterStatus::new(&live.data["status"]);
    let status = async {
        let desired = DesiredCluster::deserialize(spec).context("invalid RiffleCluster spec")?;
        desired.validate()?;
        let progress = previous.progress()?;
        let (result, revisions) = cluster.reconcile(&desired, &progress).await?;
        previous.render(&meta, spec, &result, &revisions)
    }
    .await
    .unwrap_or_else(|error| previous.blocked(&meta, spec, &error));
    if previous.differs(&status)
        && let Some(saved) = ctx
            .clusters
            .update_status(&meta.name, &version, status)
            .await?
    {
        ctx.status_writes
            .lock()
            .expect("status writes")
            .insert(meta.uid, (saved, Instant::now()));
    }
    Ok(Action::requeue(POLL))
}
