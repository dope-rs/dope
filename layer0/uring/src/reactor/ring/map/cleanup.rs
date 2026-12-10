use dope_sys::{
    io::{Close as _, Retry as _},
    memory,
};
use o3::mem::slot::Occupied;

use crate::{
    Unmap,
    reactor::ring::{self, map, map::Cause},
};

#[derive(Debug)]
pub struct Cleanup {
    fd: Option<ring::ffi::Fd>,
    failure: Cause,
    maps: map::Closing,
}
impl Cleanup {
    pub(in crate::reactor::ring) fn finish(
        fd: Option<ring::ffi::Fd>,
        failure: Cause,
        close: Result<(), map::Closing>,
    ) -> ring::Error {
        match close {
            Ok(()) => ring::Error::Refused(failure),
            Err(maps) => ring::Error::Cleanup(Self { fd, failure, maps }),
        }
    }

    pub(crate) const fn new(fd: Option<ring::ffi::Fd>, failure: Cause, maps: map::Closing) -> Self {
        Self { fd, failure, maps }
    }

    pub(in crate::reactor::ring) fn retry(
        self,
        mut report: impl FnMut(Unmap),
    ) -> Result<Cause, Self> {
        let Self { fd, failure, maps } = self;
        let (maps, cause) = maps.recover().into_parts();
        report(cause);
        match maps.try_close() {
            Ok(()) => Ok(failure),
            Err(maps) => Err(Self { fd, failure, maps }),
        }
    }
}
impl memory::Cleanup<Cause> for Cleanup {
    type Error = Unmap;

    fn primary(&self) -> Cause {
        self.failure
    }

    fn failure(&self) -> Unmap {
        self.maps.failure()
    }

    fn try_close<'p>(
        state: Occupied<'p, Self>,
        report: impl FnMut(Unmap),
    ) -> Result<Cause, Occupied<'p, Self>> {
        let (state, slot) = state.take();
        state.retry(report).map_err(|state| slot.insert(state))
    }
}
