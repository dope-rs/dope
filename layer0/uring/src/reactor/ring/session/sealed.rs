use dope_sys::{
    io::reactor::complete::flags::Flow,
    memory, probe,
    probe::{Cause, receive, receive::Receive as _, session::Checked},
    table::token,
};

use crate::reactor::{
    buffers::probe::{Canary, Payload},
    register::owned::Occupied,
    ring::{
        Session,
        wait::{self, Owner as _},
    },
};
use crate::{Identity, Inspected, ProbeFault};

type Inspection<T, L> = Result<(), Inspected<T, L>>;

pub(super) fn receive<T: token::Codec<Context: probe::Context>, L: memory::raw::Canary>(
    session: &mut Session<T, Canary<L>, Occupied>,
    probe: Identity<T>,
    mode: receive::Mode,
    expected: &[u8],
) -> Result<(Flow, Inspection<T, L>), ProbeFault<T>> {
    use dope_sys::memory::buffer::canary::raw::Storage as _;

    let done = wait::next(session.ring(), probe)?;
    let meta = done.meta();
    let result = match (done.success(), meta.buffer()) {
        (Err(cause), _) => Err(Checked::Wait(Cause::Check(cause))),
        (Ok(_), None) => Err(Checked::MissingBuffer(probe)),
        (Ok(len), Some(buffer)) => {
            // SAFETY: this session consumed its probe's completion and still owns the buffer.
            unsafe {
                session
                    .owner
                    .storage_mut()
                    .inspect(buffer, len.into(), |bytes| match mode {
                        receive::Mode::Data => {
                            Payload::bytes(bytes, expected).map_err(receive::Failure::Payload)
                        }
                        receive::Mode::Message => Payload::message(bytes, expected),
                    })
            }
            .map_err(|failure| Checked::Buffer { probe, failure })
        }
    };
    Ok((meta.flow(), result))
}
