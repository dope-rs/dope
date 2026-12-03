#![deny(unsafe_code)]

pub(in crate::runtime) mod buffers;

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Net {
    Output,
    Transport,
}

#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(in crate::runtime) enum Work {
    Application,
    Output,
    Transport,
}
