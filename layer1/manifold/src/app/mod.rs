use dope_core::driver::schedule::app::Work;
use o3::base::cell::region;
use std::convert::Infallible;

pub mod creation;
pub mod env;
pub mod receive;

/// Executor-owned scheduling capabilities lent to one application callback.
pub struct Park<'turn, 'r, 'd> {
    pub work: Work<'turn, 'd>,
    pub regions: &'r mut (
        region::Token<region::Identity<'d>>,
        region::Token<region::Identity<'d, 1>>,
    ),
}

const _: () = assert!(size_of::<Park<'static, 'static, 'static>>() == 2 * size_of::<usize>());

pub trait Maintain<'d> {
    fn park(self, park: Park<'_, '_, 'd>);
}

impl<'d> Maintain<'d> for Infallible {
    fn park(self, _: Park<'_, '_, 'd>) {
        match self {}
    }
}
