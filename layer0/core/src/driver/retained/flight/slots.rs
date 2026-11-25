use std::marker;

use dope_sys::engine::admit::Guard;
use o3::depot::arena::slab;

use crate::{
    Backend, driver,
    driver::{
        life::native::{host::Host, request::permits},
        result,
        retained::{
            flight,
            flight::{GENERATION_BITS, INDEX_BITS, Target, storage},
        },
        route,
        route::kind,
    },
    io::fd::handles,
};

#[doc(hidden)]
#[repr(transparent)]
pub struct Slots<'d, Tag: route::Tag> {
    slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    tag: marker::PhantomData<Tag>,
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub(super) fn new(
        slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            slots,
            driver,
            tag: marker::PhantomData,
        }
    }

    pub(crate) fn try_vacancy<C: kind::Flight>(
        &self,
        target: route::Operation<'d, Tag, C>,
    ) -> Result<flight::Vacant<'_, 'd, Tag, C>, slab::Vacancy> {
        Ok(self.bind(self.slots.try_vacancy()?, target))
    }

    fn bind<'slot, C: kind::Flight>(
        &self,
        vacancy: storage::Vacant<'slot, 'd, Target, INDEX_BITS, GENERATION_BITS>,
        target: route::Operation<'d, Tag, C>,
    ) -> flight::Vacant<'slot, 'd, Tag, C> {
        flight::Vacant {
            vacancy,
            target: Target::new(target),
            driver: self.driver,
            class: marker::PhantomData,
        }
    }

    pub(crate) fn with_admission<'slot, 'a, C: kind::Flight, R>(
        &'slot self,
        driver: &'a mut driver::Context<'_, 'd>,
        target: route::Operation<'d, Tag, C>,
        admitted: impl FnOnce(permits::Admission<'a, 'd>, flight::Vacant<'slot, 'd, Tag, C>) -> R,
    ) -> Result<R, result::SubmitError> {
        // SAFETY: neither backend touches the free list while testing capacity.
        // The callback receives the detached vacancy only after take has run.
        let take = unsafe { self.slots.front()? };
        driver
            .native()
            .with_admission(|permit| admitted(permit, self.bind(take(), target)))
            .map_err(result::SubmitError::from)
    }

    pub(in crate::driver::retained) fn try_submit<C: kind::Flight>(
        &self,
        mut driver: driver::Context<'_, 'd>,
        target: route::Operation<'d, Tag, C>,
        submit: impl FnOnce(permits::Guard<'_>, flight::raw::Echo),
    ) -> Result<flight::Flight<'d, C>, result::SubmitError> {
        self.with_admission(&mut driver, target, |permit, space| {
            permit.submit(space, submit)
        })
    }
}
impl<'d, Tag: route::Tag + route::Select<kind::Recv>> Slots<'d, Tag> {
    pub fn recv(
        &self,
        driver: driver::Context<'_, 'd>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Recv>, result::SubmitError> {
        self.try_submit(driver, target.operation::<kind::Recv>(), |native, key| {
            Guard::<Host<Backend>>::recv(native, fd.slot(), key);
        })
    }
}

impl<'d, Tag: route::Tag + route::Select<kind::Send>> Slots<'d, Tag> {
    pub fn shutdown(
        &self,
        driver: driver::Context<'_, 'd>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, result::SubmitError> {
        self.try_submit(driver, target.operation::<kind::Send>(), |native, key| {
            Guard::<Host<Backend>>::shutdown(native, fd.slot(), key);
        })
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn recv_dgram(
        &self,
        driver: driver::Context<'_, 'd>,
        fd: &handles::Datagram<'d>,
        target: route::Operation<'d, Tag, kind::Recv>,
    ) -> Result<flight::Flight<'d, kind::Recv>, result::SubmitError> {
        self.try_submit(driver, target, |native, key| {
            Guard::<Host<Backend>>::recv_msg(native, fd, key);
        })
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn accept(
        &self,
        driver: driver::Context<'_, 'd>,
        fd: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept>, result::SubmitError> {
        self.try_submit(driver, target, |native, key| {
            Guard::<Host<Backend>>::accept_multi(native, fd.slot(), key);
        })
    }
}
