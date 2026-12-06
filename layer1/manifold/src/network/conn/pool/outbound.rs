use dope_core::{
    driver::{retained::flight, route::Identity},
    io::{fd::outbound::Reserved, socket},
};

use crate::network::conn::pool;

pub(crate) struct Prepared<'d, ID: Identity, A: socket::Prepared, S> {
    pub(crate) prepared: S,
    pub(crate) flights: flight::raw::Slots<'d, ID>,
    pub(crate) reservation: Reserved<'d, ID>,
    pub(crate) addresses: pool::raw::AddressTable<'d, ID, A>,
}
