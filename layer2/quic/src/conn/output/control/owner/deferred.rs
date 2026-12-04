use std::mem;

use crate::conn::output::control::{self, owner};
use crate::conn::output::delivery;
use crate::errors::Code;
use crate::wire::stream;

/// One deferred signal retained through admission and publication.
#[must_use]
pub(in crate::conn) struct Deferred<'a> {
    pub(in crate::conn::output::control::owner) signal: &'a mut owner::Signal,
    pub(in crate::conn::output::control::owner) code: Code,
}

impl Deferred<'_> {
    pub(in crate::conn) fn try_queue(
        self,
        pending: &mut control::State,
        id: stream::Id,
    ) -> Result<(), control::Admission> {
        let record = delivery::Control::StopSending(id, self.code);
        let owner = pending.storage.try_insert(record)?;
        self.signal.set_owner(owner);
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Deferred<'static>>() == 16);
    assert!(mem::size_of::<Option<Deferred<'static>>>() == 16);
};
