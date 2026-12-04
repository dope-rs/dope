use crate::{errors::Code, wire::varint::VarInt};
use o3::alloc::Error;

/// The first admitted local or peer close, retained until the connection is dropped.
#[derive(Debug)]
pub enum Close {
    LocalApplication {
        error_code: Code,
        reason: Vec<u8>,
    },
    LocalTransport(VarInt),
    PeerApplication {
        error_code: Code,
        reason: Result<Vec<u8>, Error>,
    },
    PeerTransport {
        error_code: VarInt,
        frame_type: VarInt,
        reason: Result<Vec<u8>, Error>,
    },
}
