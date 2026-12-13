use std::mem;

use crate::{ServerIndex, config, storage::queries::Index};

mod branch;
mod layout;

pub(in crate::storage) use branch::Branch;
pub(crate) use branch::Retirement;
pub(in crate::storage) use layout::Layout;

pub(in crate::storage) enum LaneTag {}

const _: () = {
    assert!(config::MAX_SERVERS == 4);
    assert!(mem::size_of::<Index>() == mem::size_of::<u16>());
    assert!(mem::size_of::<ServerIndex>() == mem::size_of::<u8>());
    assert!(mem::size_of::<Option<ServerIndex>>() == mem::size_of::<u8>());
};
