//! Grow the current revision. New Pods become eligible for activation on a later pass.
use super::{Action, Next, WorkerPlanner};
use crate::observer::WorkerRevision;

impl<'a> WorkerPlanner<'a> {
    pub(super) fn plan_scale_up(mut self, live: &WorkerRevision, to: i32) -> Next<'a> {
        self.actions.push(Action::ScaleUp {
            revision: live.clone(),
            from: live.replicas,
            to,
        });
        self.activate_ready(live)
    }
}
