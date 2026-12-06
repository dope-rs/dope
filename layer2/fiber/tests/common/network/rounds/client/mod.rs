//! Fiber client round-trip scenarios.
use dope::{
    core::driver::{
        route::Id,
        settings::{claim::Needs, errors::Claim},
    },
    manifold::{
        network::wire::{Spec, terminal},
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use dope_fiber::net::{
    client::Plan,
    error::{self, read},
};
use dope_test::{harness::Executor, reclaim::Reports};
use o3::buffer::write::consume;

pub mod fault;
pub mod gated;
pub mod shutdown;

pub const MAX_CONN: usize = 8;

pub struct Runtime(pub Executor<()>, pub Reports<1>);

impl Runtime {
    pub fn try_new<W: Spec>(plan: &Plan<Tcp, W>) -> Result<Self, Claim> {
        let config = Needs::from_tree(plan)?.resolve::<Balanced>()?;
        Ok(Self(
            Executor((), config),
            Reports::new(config, [Id::fixed::<0>()]),
        ))
    }
}

pub enum Exchange<'d, W: Spec + 'd> {
    Write(error::Write<'d>),
    Read(read::Read<terminal::Error<'d, W>>),
    Consume(consume::Error),
}
