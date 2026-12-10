use o3::{base::num::Step, depot};

use crate::table::permit;

/// Generation-exact registration storage selected by the native backend.
pub trait Queue: Sized {
    type Generation: Step;
    type Index: depot::raw::Compact;
    type Capability;

    fn try_acquire() -> Result<Self::Capability, permit::Absent>;
    /// Arms a vacant slot or observes its existing registration, consuming an exact grant.
    fn arm(
        &self,
        permit: &Self::Capability,
        index: Self::Index,
        epoch: Self::Generation,
    ) -> Result<(), permit::State>;
    fn cancel(
        &self,
        permit: &Self::Capability,
        index: Self::Index,
        epoch: Self::Generation,
    ) -> permit::State;
    fn take(
        &self,
        permit: &Self::Capability,
        index: Self::Index,
        epoch: Self::Generation,
    ) -> permit::State;
    fn grant_one(&self, permit: &Self::Capability) -> Option<(Self::Index, Self::Generation)>;
}
