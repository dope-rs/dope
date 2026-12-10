use crate::{Backend, Key, Slot, reactor::Engine, sockets::Handle};
use dope_sys::{
    engine::admit,
    io::{
        reactor::{complete::Queue as _, read, ready},
        request,
    },
};

impl<C> admit::Backend<C> for Engine<C>
where
    C: ready::Driver<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
    <C as admit::Context>::Failure: From<C::PollFailure>,
{
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        _slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Result<
        admit::Cancelled,
        admit::Error<(C::Key, admit::Cause<<C as admit::Context>::Failure>)>,
    > {
        const { assert!(FAMILY < 4) };
        if self.pending.is_terminal(key) {
            return Ok(admit::Cancelled::Queued);
        }
        if !pending {
            return Ok(admit::Cancelled::Completed);
        }
        let result = if FAMILY == 3 {
            Err(admit::Error::Rejected(admit::Cause::Absent(admit::Absent)))
        } else if FAMILY == 2 {
            self.state
                .write()
                .try_cancel::<<C as admit::Context>::Failure>(key, &mut self.pending)
        } else {
            let family = if FAMILY == 0 {
                read::Family::Accept
            } else {
                read::Family::Recv
            };
            self.state
                .read()
                .try_cancel::<<C as admit::Context>::Failure>(key, family, &mut self.pending)
        };
        match result {
            Ok(()) => Ok(admit::Cancelled::Submitted),
            Err(admit::Error::Full(full)) => Err(admit::Error::Full(full)),
            Err(admit::Error::Rejected(cause)) => Err(admit::Error::Rejected((key, cause))),
        }
    }
}
