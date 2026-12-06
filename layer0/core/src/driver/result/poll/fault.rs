use std::mem;

use dope_sys::{
    io::reactor::{
        complete,
        event::fault::{Dispatch, Echo, Raw, Subject},
    },
    probe::receive::Partial,
};
use o3::base::num::bounded;

use crate::{
    Backend, Engine,
    driver::{
        receive,
        result::poll,
        retained::flight,
        route::{self, indices::SlotIndex},
    },
};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Observation(<Backend as poll::Native>::Observation);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Pending(bounded::raw::U32<0, { u32::MAX }>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Available(bounded::raw::U32<0, { u32::MAX }>);

impl From<bounded::raw::U32<0, { u32::MAX }>> for Pending {
    fn from(value: bounded::raw::U32<0, { u32::MAX }>) -> Self {
        Self(value)
    }
}

impl From<bounded::raw::U32<0, { u32::MAX }>> for Available {
    fn from(value: bounded::raw::U32<0, { u32::MAX }>) -> Self {
        Self(value)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Send {
    actual: usize,
    expected: usize,
}

impl Send {
    pub(crate) fn from_partial(partial: Partial) -> Self {
        let (actual, expected) = partial.into();
        Self { actual, expected }
    }
}

impl<O: Copy> From<&O> for Observation
where
    Engine: complete::Observe<Observation = O>,
{
    fn from(observed: &O) -> Self {
        Self(*observed)
    }
}

const _: () = {
    assert!(mem::size_of::<Echo<flight::Echo>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Pending>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Pending>() == mem::align_of::<u32>());
    assert!(mem::size_of::<Available>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Available>() == mem::align_of::<u32>());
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
