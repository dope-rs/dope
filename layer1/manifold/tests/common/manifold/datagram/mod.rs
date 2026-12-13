use dope_core::io::datagram;
use dope_manifold::network::datagram::{RejectCause, packet};
use o3::{
    buffer::{
        storage::provided::{self, Frozen},
        write::consume,
    },
    depot::queue::ring,
};

use crate::common::{Path, Received, Shared};

pub mod budget;
pub mod expected;
pub mod group;
pub mod owners;
pub mod senders;
pub mod terminal;

pub mod handler;

mod receive;

pub use receive::Receive;

type Packet<'turn, 'd, const ID: u8 = 0> =
    provided::raw::Turn<'turn, 'd, Received<'d, provided::raw::Paid<Path<ID>>>, packet::Dispatch>;
type Retained<'d, const ID: u8 = 0> =
    <Shared<'d, provided::raw::Paid<Path<ID>>> as Frozen<'d>>::Account;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Receive(datagram::ReceiveError),
    Pool,
    Write(consume::Error),
    Accepted,
    Retain(packet::Cause),
    Backlog(ring::Full),
    Gso(datagram::GsoError),
    Rejected(RejectCause),
    Length(usize),
    Index(usize),
    Flight,
    Clock,
}
