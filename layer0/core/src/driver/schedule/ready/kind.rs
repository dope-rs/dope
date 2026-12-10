#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(in crate::driver::schedule::ready) enum Kind {
    Free,
    Reserved,
    Dispatch,
    Stream,
    Task,
    Topology,
    Retired,
}
