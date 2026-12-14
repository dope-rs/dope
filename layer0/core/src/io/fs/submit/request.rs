use std::os::fd::{AsFd as _, BorrowedFd};

use dope_sys::{
    engine::admit,
    io::{file, reactor::event::kind},
};
use o3::{
    base::num::Epoch,
    buffer::bytes::bounded::Value,
    mem::{Rejected, slot::Borrow},
};

use crate::driver::route::indices::SlotIndex;
use crate::{
    driver::{self, life::native::Context, result::SubmitError, retained::flight, route},
    executor::session::Permit,
    io::fs::{Offset, OpenRequest, Pending, path, submit::Grant},
};

pub enum Request<'a> {
    Idle,
    Open(&'a OpenRequest),
    Write(BorrowedFd<'a>, Value<&'a [u8]>, Offset),
    Sync(BorrowedFd<'a>, file::Sync),
    Rename(path::Rename<'a>),
    Unlink(path::Entry<'a>),
}

#[must_use]
pub enum Submitted<'d, G> {
    Idle(G),
    Open(Pending<'d, G, kind::Open>),
    Write(Pending<'d, G, kind::Write>),
    Sync(Pending<'d, G, kind::Sync>),
}

type Attempt<'d, G> = Result<Submitted<'d, G>, Rejected<G, SubmitError>>;

impl<'a> From<&'a OpenRequest> for Request<'a> {
    fn from(request: &'a OpenRequest) -> Self {
        Self::Open(request)
    }
}

impl Request<'_> {
    pub fn try_submit<'p: 'i, 'i, 'd, B, O, W, S>(
        driver: &mut driver::Local<'d>,
        grant: Borrow<'p, B>,
        _: Permit<'i, 'd>,
        (index, epoch): (SlotIndex, Epoch),
        open: &flight::raw::Slots<'d, O>,
        write: &flight::raw::Slots<'d, W>,
        sync: &flight::raw::Slots<'d, S>,
    ) -> Attempt<'d, Borrow<'p, B>>
    where
        for<'a> Request<'a>: From<&'a B>,
        O: route::Select<kind::Open>,
        W: route::Select<kind::Write>,
        S: route::Select<kind::Sync>,
    {
        let id = driver.driver_ref();
        Ok(match Request::from(grant.get()) {
            Request::Idle => Submitted::Idle(grant),
            Request::Open(request) => {
                let (slot, reserved) =
                    match open.admit(driver, id.targets().bind(index, epoch).operation()) {
                        Ok(pair) => pair,
                        Err(error) => return Err(Rejected::new(grant, error)),
                    };
                let (entry, host) = reserved.retain(Grant(slot, request.native()));
                admit::Retain::<Context>::open(entry);
                Submitted::Open(Pending::new(reserved, host, grant))
            }
            Request::Write(file, bytes, offset) => {
                let (slot, reserved) =
                    match write.admit(driver, id.targets().bind(index, epoch).operation()) {
                        Ok(pair) => pair,
                        Err(error) => return Err(Rejected::new(grant, error)),
                    };
                let (entry, host) = reserved.retain(Grant(slot, (file, bytes, offset.0)));
                admit::Retain::<Context>::write_at(entry);
                Submitted::Write(Pending::new(reserved, host, grant))
            }
            Request::Sync(file, mode) => {
                let (slot, reserved) =
                    match sync.admit(driver, id.targets().bind(index, epoch).operation()) {
                        Ok(pair) => pair,
                        Err(error) => return Err(Rejected::new(grant, error)),
                    };
                let (entry, host) = reserved.retain(Grant(slot, (file, mode)));
                admit::Retain::<Context>::sync(entry);
                Submitted::Sync(Pending::new(reserved, host, grant))
            }
            Request::Rename(rename) => {
                let (slot, reserved) =
                    match sync.admit(driver, id.targets().bind(index, epoch).operation()) {
                        Ok(pair) => pair,
                        Err(error) => return Err(Rejected::new(grant, error)),
                    };
                let args = (rename.directory().as_fd(), rename.old(), rename.new_name());
                let (entry, host) = reserved.retain(Grant(slot, args));
                admit::Retain::<Context>::rename(entry);
                Submitted::Sync(Pending::new(reserved, host, grant))
            }
            Request::Unlink(name) => {
                let (slot, reserved) =
                    match sync.admit(driver, id.targets().bind(index, epoch).operation()) {
                        Ok(pair) => pair,
                        Err(error) => return Err(Rejected::new(grant, error)),
                    };
                let (entry, host) =
                    reserved.retain(Grant(slot, (name.directory().as_fd(), name.name())));
                admit::Retain::<Context>::unlink(entry);
                Submitted::Sync(Pending::new(reserved, host, grant))
            }
        })
    }
}
