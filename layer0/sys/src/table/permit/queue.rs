use o3::{
    base::num::Step,
    depot::{self, queue::resident::fifo::State},
};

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
    ) -> Result<(), State>;
    fn cancel(
        &self,
        permit: &Self::Capability,
        index: Self::Index,
        epoch: Self::Generation,
    ) -> State;
    fn take(&self, permit: &Self::Capability, index: Self::Index, epoch: Self::Generation)
    -> State;
    fn grant_one(&self, permit: &Self::Capability) -> Option<(Self::Index, Self::Generation)>;
}
