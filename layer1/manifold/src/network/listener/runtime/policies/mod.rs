use crate::network::wire::{self, receive};
use dope_core::driver::schedule::{self, app};
use o3::mem::{
    self, Lease,
    quota::{Ledger, Return},
};

mod sealed;
pub(in crate::network::listener) use sealed::Input;

pub(in crate::network::listener) trait Budget<'turn, 'd: 'turn, W: wire::Spec + 'd>:
    Sized
{
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self>;
}

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Budget<'turn, 'd, W> for () {
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self> {
        if prior && work.permit().is_none() {
            schedule::Capacity::Exhausted
        } else {
            schedule::Capacity::Available(())
        }
    }
}

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Budget<'turn, 'd, W>
    for Lease<Return<'turn, schedule::Domain<'d>, Ledger<schedule::Domain<'d>>>, mem::raw::Batch>
{
    fn reserve(work: app::Work<'turn, 'd>, prior: bool) -> schedule::Capacity<Self> {
        let max = const {
            let max = <<W::Receive as receive::Policy<W>>::Batch<'d> as receive::Batch>::MAX_ITEMS;
            assert!(max.get() <= 32);
            max
        };
        work.reserve(max, prior)
    }
}
