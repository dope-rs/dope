use std::{
    mem::{self, MaybeUninit},
    ptr,
};

use o3::mem::slot;

use crate::{
    driver::route::{self, kind},
    io::{
        event::{
            Entry,
            batch::{Flow, Item},
            net::accept::{Failure, Outcome},
        },
        fd::handles,
    },
};

#[repr(transparent)]
pub struct Completion<'d>(Entry<'d, kind::Accept, Item<Outcome<handles::Descriptor<'d>>>>);

impl<'d> Completion<'d> {
    pub(in crate::io) const fn new(
        target: route::Erased<'d, kind::Accept>,
        flow: Flow,
        outcome: Outcome<handles::Descriptor<'d>>,
    ) -> Self {
        Self(Entry::new(target, Item::new(flow, outcome)))
    }

    pub const fn token(&self) -> route::Erased<'d, kind::Accept> {
        self.0.token()
    }

    pub const fn outcome(&self) -> &Outcome<handles::Descriptor<'d>> {
        self.0.value().value()
    }

    pub fn into_parts(
        self,
    ) -> (
        route::Erased<'d, kind::Accept>,
        Flow,
        Outcome<handles::Descriptor<'d>>,
    ) {
        let (target, batch) = self.0.split();
        let (flow, outcome) = batch.into_parts();
        (target, flow, outcome)
    }
    pub fn consume<'event>(
        mut owner: slot::Occupied<'event, Self>,
    ) -> (
        route::Erased<'d, kind::Accept>,
        Flow,
        Outcome<slot::Occupied<'event, handles::Descriptor<'d>>>,
    ) {
        let target = owner.0.target;
        let flow = owner.0.value.flow;
        match &mut owner.get_mut().0.value.value {
            Outcome::Accepted(fd) => {
                let value = ptr::from_mut(fd);
                drop(owner.into_uninit());
                // SAFETY: the selected descriptor is the only owning field.
                // The consumed completion can no longer drop or replace it.
                let fd = unsafe {
                    slot::raw::Vacant::new(
                        &mut *value.cast::<MaybeUninit<handles::Descriptor<'d>>>(),
                    )
                    .assume_init()
                };
                (target, flow, Outcome::Accepted(fd))
            }
            Outcome::Failed(cause) => (target, flow, Outcome::Failed(*cause)),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Failure>() == 2 * mem::size_of::<dope_sys::Errno>());
    assert!(mem::align_of::<Failure>() == mem::align_of::<dope_sys::Errno>());
    assert!(mem::size_of::<Outcome<handles::Descriptor<'_>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Outcome<handles::Descriptor<'_>>>() == mem::align_of::<usize>());
    assert!(
        mem::size_of::<Completion<'_>>()
            == mem::size_of::<(
                route::Erased<'_, kind::Accept>,
                Flow,
                Outcome<handles::Descriptor<'_>>
            )>()
    );
    assert!(
        mem::align_of::<Completion<'_>>()
            == mem::align_of::<(
                route::Erased<'_, kind::Accept>,
                Flow,
                Outcome<handles::Descriptor<'_>>
            )>()
    );
};
