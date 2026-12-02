use crate::conn::output::control::revision;
use std::num::NonZero;

pub(in crate::conn) mod storage;

#[derive(Clone, Copy)]
pub(in crate::conn) enum State {
    Ready,
    Probe { carriers: NonZero<u16>, round: u32 },
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) enum Error {
    Vacant,
    Revision(revision::Key),
}

const _: () = {
    assert!(std::mem::size_of::<Error>() == 16);
    assert!(std::mem::size_of::<State>() == 8);
};
