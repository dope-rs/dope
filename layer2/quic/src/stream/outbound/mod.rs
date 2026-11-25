pub(crate) use cache::BufferCache;
pub(crate) use capacity::Charge;
pub(crate) use sender::{Acked, Append, Open, Prepared, Range, Sender, Written};

mod cache;
mod capacity;
pub(crate) mod chunk;
mod sender;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Finish {
    #[default]
    More,
    Marked,
    Sent,
    Acked,
}

const _: () = assert!(std::mem::size_of::<Finish>() == std::mem::size_of::<bool>());
const _: () = assert!(std::mem::align_of::<Finish>() == std::mem::align_of::<bool>());
