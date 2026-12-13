use std::mem;

use dope_sys::io::reactor::event::fault::{Dispatch, Echo, Raw, Subject};

use crate::{
    Observed,
    driver::{
        receive,
        retained::flight,
        route::{self, indices::SlotIndex},
    },
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Observation(Observed);

impl From<&Observed> for Observation {
    fn from(observed: &Observed) -> Self {
        Self(*observed)
    }
}

const _: () = {
    assert!(mem::size_of::<Echo<flight::Echo>>() == mem::size_of::<usize>());
    assert!(
        mem::size_of::<Raw<receive::Selection>>() == mem::size_of::<(u8, receive::Selection)>()
    );
    assert!(
        mem::align_of::<Raw<receive::Selection>>() == mem::align_of::<(u8, receive::Selection)>()
    );
    assert!(
        mem::size_of::<Subject<route::Token, route::Control, Echo<flight::Echo>, SlotIndex>>()
            == 3 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<crate::Fault>()
            == mem::size_of::<Observation>() + 5 * mem::size_of::<usize>()
    );
    assert!(mem::align_of::<crate::Fault>() == mem::align_of::<usize>());
    assert!(
        mem::size_of::<Dispatch<crate::Fault>>()
            == mem::size_of::<crate::Fault>() + mem::size_of::<usize>()
    );
};
