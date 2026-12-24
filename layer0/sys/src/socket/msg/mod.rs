mod sealed;

pub use sealed::{
    bytes::{Recv, Send},
    message::{Message, View},
    segment::Segment,
};

pub const MAX: usize = 1024;
