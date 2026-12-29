use kube::{Resource, ResourceExt};

pub(crate) trait ControllerOwnership {
    fn is_controlled_by(&self, uid: &str) -> bool;
}

impl<T: Resource> ControllerOwnership for T {
    fn is_controlled_by(&self, uid: &str) -> bool {
        self.owner_references()
            .iter()
            .any(|owner| owner.controller == Some(true) && owner.uid == uid)
    }
}
