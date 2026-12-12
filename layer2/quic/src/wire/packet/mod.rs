pub mod cid;
pub mod decode;
pub mod header;
pub mod kind;
pub mod long;
pub(crate) mod raw;
pub mod short;
pub mod version;

use std::ops::Range;

pub const FORM_LONG: u8 = 0x80;
pub const FIXED_BIT: u8 = 0x40;
pub const LONG_TYPE_MASK: u8 = 0x30;
pub const LONG_INITIAL: u8 = 0x00;
pub const LONG_ZERO_RTT: u8 = 0x10;
pub const LONG_HANDSHAKE: u8 = 0x20;
pub const LONG_RETRY: u8 = 0x30;
pub(crate) const OPENING: Range<u8> = (FORM_LONG | FIXED_BIT)..(FORM_LONG | FIXED_BIT | LONG_RETRY);

pub const QUIC_V1: u32 = 0x0000_0001;
pub const MAX_CONNECTION_ID_LEN: usize = 20;
pub(crate) const TAG_LEN: usize = 16;
