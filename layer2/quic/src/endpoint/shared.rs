use crate::{
    endpoint::{line, names, seats},
    packet,
};
use dope_manifold::conn;

/// what all connections of an endpoint share
pub(super) struct Shared<'d> {
    pub(super) names: names::Names,
    pub(super) seal: packet::Seal,
    /// where the connections stand in the worker's purse, by row
    pub(super) purse: conn::Ranks<'d>,
    pub(super) pages: line::Pages<'d>,
    pub(super) knocks: line::Line<1>,
    pub(super) links: line::Links,
    pub(super) seats: seats::Seats,
    pub(super) resets: u32,
}
