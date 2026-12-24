mod ack;
mod cid;
mod frame;
mod head;
mod ids;
mod level;
mod limit;
pub(crate) mod number;
mod params;

use dope_quic::codec;

pub(crate) use ack::Ack;
pub(crate) use cid::Cid;
pub(crate) use frame::Frame;
pub(crate) use head::Head;
pub(crate) use ids::Ids;
pub(crate) use level::Level;
pub(crate) use limit::Limit;
pub(crate) use params::Params;

/// size of a short header with a 12-byte ID
pub(crate) const SHORT: usize = 13;

fn varint(input: &mut &[u8]) -> codec::Varint {
    use crate::common::rfc::number::short;
    codec::Varint::new(short(input)).expect("62 bits")
}
