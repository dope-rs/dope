//! Fiber client round-trip scenarios.
use dope::{
    core::driver::settings::{Config, Resource, claim::Needs, errors::Claim},
    manifold::{
        network::wire::{Spec, terminal},
        timing::Balanced,
    },
};
use dope_fiber::net::error::{self, read};
use o3::buffer::write::consume;

pub mod fault;
pub mod gated;
pub mod shutdown;

pub const MAX_CONN: usize = 8;

pub trait Runtime {
    fn try_config(&self) -> Result<Config, Claim>;
}

impl<R: Resource> Runtime for R {
    fn try_config(&self) -> Result<Config, Claim> {
        Needs::from_tree(self)?.resolve::<Balanced>()
    }
}

pub enum Exchange<'d, W: Spec + 'd> {
    Write(error::Write<'d>),
    Read(read::Read<terminal::Error<'d, W>>),
    Consume(consume::Error),
}
