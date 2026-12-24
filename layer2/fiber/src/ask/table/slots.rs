use crate::sealed::id;

#[derive(Clone, Copy)]
pub struct Slot {
    pub(in crate::ask) port: *const (),
    pub(in crate::ask) id: id::Id,
    pub(in crate::ask) from: u16,
    pub(in crate::ask) count: u16,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Pair<A, B>(pub(super) A, pub(super) B);

pub trait Slots: Copy {
    const COUNT: usize;
}

impl Slots for () {
    const COUNT: usize = 0;
}

impl Slots for Slot {
    const COUNT: usize = 1;
}

impl<A: Slots, B: Slots> Slots for Pair<A, B> {
    const COUNT: usize = A::COUNT + B::COUNT;
}
