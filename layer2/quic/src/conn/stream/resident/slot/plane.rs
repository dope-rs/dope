use std::mem;

#[derive(Default)]
pub(in crate::conn) struct HeadOnly {
    pub(super) remaining: u32,
    pub(super) dirty: bool,
}

#[derive(Default)]
pub(in crate::conn) struct RoundRobin;

const _: () = {
    assert!(mem::size_of::<HeadOnly>() == 2 * mem::size_of::<u32>());
    assert!(mem::size_of::<RoundRobin>() == 0);
};
