use crate::wire::packet::header;

use o3::buffer::bytes::scope;

pub(crate) struct Plain<P> {
    pub(super) packet: scope::Selection<P>,
    pub(super) packet_number: header::Number,
    pub(super) first: u8,
}
