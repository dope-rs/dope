/// The first admitted local or peer close, retained until the connection is dropped.
#[derive(Debug)]
pub enum Close {
    LocalApplication {
        error_code: crate::errors::Code,
        reason: Vec<u8>,
    },
    LocalTransport(crate::wire::varint::VarInt),
    PeerApplication {
        error_code: crate::errors::Code,
        reason: Result<Vec<u8>, o3::alloc::Error>,
    },
    PeerTransport {
        error_code: crate::wire::varint::VarInt,
        frame_type: crate::wire::varint::VarInt,
        reason: Result<Vec<u8>, o3::alloc::Error>,
    },
}
