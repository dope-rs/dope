use dope_core::io::datagram;
use dope_manifold::network::datagram::{RejectCause, packet};
use o3::{buffer::write::consume, depot::queue::ring};

pub mod budget;
pub mod expected;
pub mod group;
pub mod owners;
pub mod senders;
pub mod terminal;

pub mod handler;

mod receive;

pub use receive::Receive;

type Retained<'d> =
    <crate::common::Shared<'d> as o3::buffer::storage::provided::Frozen<'d>>::Account;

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
