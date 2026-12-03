//! Fiber client round-trip scenarios.
use dope::manifold::network::wire::{Spec, terminal};
use dope_fiber::net::error::{self, read};
use o3::buffer::write::consume;

pub mod fault;
pub mod gated;
pub mod shutdown;

pub const MAX_CONN: usize = 8;

pub enum Exchange<'d, W: Spec + 'd> {
    Write(error::Write<'d>),
    Read(read::Read<terminal::Error<'d, W>>),
    Consume(consume::Error),
}
