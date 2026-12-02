use std::{mem::MaybeUninit, ptr};

use o3::mem::slot;

use crate::{
    driver::route::{self, kind},
    io::{event::batch::Flow, fd::handles},
};

use super::{Completion, Outcome};

impl<'d> Completion<'d> {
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
                    slot::raw::Vacant::new(&mut *value.cast::<MaybeUninit<handles::Descriptor<'d>>>())
                        .assume_init()
                };
                (target, flow, Outcome::Accepted(fd))
            }
            Outcome::Failed(cause) => (target, flow, Outcome::Failed(*cause)),
        }
    }
}
