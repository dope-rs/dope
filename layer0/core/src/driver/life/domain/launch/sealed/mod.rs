use std::{convert::Infallible, mem::MaybeUninit, num::NonZero};

use dope_sys::{io::reactor::event, thread};
use o3::{base::Either, buffer::storage::provided, mem::slot};

use crate::{
    driver::{
        life::domain::{
            Closing, Place,
            launch::{Error, Joined, Outcome, Start, Stores},
            sealed::Retired,
        },
        settings,
    },
    ring::sealed::host,
};

mod frame;
use frame::Frame;

pub(super) fn spawn<I: Send, A: provided::Arenas, R: Send, Report, F>(
    stores: &mut Stores<I, A>,
    place: &mut Place,
    stack: NonZero<usize>,
    config: settings::Config,
    input: I,
    entry: F,
) -> Result<Outcome<R>, Error<I, R>>
where
    Report: Default + event::Report<Event = crate::Reported>,
    F: for<'a, 'd> FnOnce(I, Start<'a, 'd, A, Report>) -> R + Send,
{
    let mut report = MaybeUninit::uninit();
    let mut owner = (&mut *place, &mut report, &mut stores.domain);
    let joined = stores.arena.scope(&mut owner, |seed, roots, fields| {
        let (place, report, domain) = fields;
        let frame = Frame {
            place,
            report,
            roots,
            domain,
            config,
            seed,
        };
        // SAFETY: the frame and all its fields are retained by the launching scope.
        unsafe {
            thread::raw::Ended::stage((input, entry), stack, move |(input, entry)| {
                frame.run(input, entry)
            })
        }
    });
    let (ended, (result, status)) =
        joined.map_err(|(cause, (input, _entry))| Error::Thread { cause, input })?;
    let Some(retired) = status else {
        return Err(Error::Refused(result));
    };
    // SAFETY: the ready arm was detached for this slot, all worker borrows
    // ended at join, and only the launching owner consumes it.
    let ready = unsafe { slot::raw::Guard::assume_init(place.0.ready()) };
    let (backend, flights, shared, source) = Retired::split(ready, Either::Right(&ended));
    let closed = host::try_end(Joined((backend, shared, ended)));
    drop(flights);
    drop(source);
    Ok(Closing::<Infallible, _, (), _>::retire(
        Ok(result),
        (),
        closed,
        retired.err(),
    ))
}
