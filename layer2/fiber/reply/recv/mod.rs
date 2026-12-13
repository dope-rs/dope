use std::mem;
pub mod attach;
pub mod groups;
#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Accepted {
    Payload,
    Unit,
    Collected,
    First,
    Complete,
}

const _: [(); mem::size_of::<Accepted>()] = [(); mem::size_of::<u8>()];
const _: [(); mem::size_of::<Option<Accepted>>()] = [(); mem::size_of::<u8>()];
