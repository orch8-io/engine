//! Narrow deactivation of a claimed physical instance behind observed ownership.
use chrono::{DateTime, Utc};
use orch8_types::{
    continuity::{ContinuityExecution, OwnershipState},
    ids::{InstanceId, TenantId},
    instance::InstanceState,
};

#[derive(Debug, Clone)]
pub struct OwnershipPark {
    pub tenant_id: TenantId,
    pub instance_id: InstanceId,
    pub claim_token: DateTime<Utc>,
    pub run_id: Option<String>,
    pub observed_owner: ContinuityExecution,
    pub recheck_at: DateTime<Utc>,
}

impl OwnershipPark {
    pub(crate) fn destination(&self) -> Option<(InstanceState, Option<DateTime<Utc>>)> {
        if self.tenant_id != self.observed_owner.tenant_id {
            return None;
        }
        if self.observed_owner.current_instance_id != self.instance_id {
            return Some((InstanceState::Waiting, None));
        }
        match self.observed_owner.state {
            OwnershipState::Transferring if self.recheck_at > Utc::now() => {
                Some((InstanceState::Scheduled, Some(self.recheck_at)))
            }
            OwnershipState::Compensating => Some((InstanceState::Paused, None)),
            _ => None,
        }
    }
}
