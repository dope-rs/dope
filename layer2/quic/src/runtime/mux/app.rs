use std::{convert::Infallible, num, pin};

use crate::conn::id;
use crate::runtime::mux::{self, auth, handler, router};
use crate::{conn, stream};
use app::step;
use dope::core::driver::{
    self,
    schedule::{app, clock, ready},
};
use o3::mem::quota;

pub const BATCH_QUANTUM: num::NonZero<u16> = num::NonZero::<u16>::MIN.saturating_add(63);

/// Optional app scheduler installed beside a protocol handler.
pub trait Driver<
    'd,
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    const DOMAIN: u8,
    B: stream::Recv,
>
{
    fn admission(&mut self) -> Option<impl handler::Observe<()>> {
        None::<Infallible>
    }

    fn has_work(&self, handler: pin::Pin<&H>) -> bool;

    /// Drives at most one app transition.
    fn drive<'scope, 'turn, A>(
        &mut self,
        handler: pin::Pin<&'scope mut H>,
        conns: router::Set<'scope, 'd, A, H::Connection, DOMAIN, B>,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>;
}

const _: () = assert!(BATCH_QUANTUM.get() as usize == conn::MAX_BATCH_PACKETS);

pub(in crate::runtime) fn has_work<'d, H, B, T, A, const ID: u8>(
    app: &T,
    handler: pin::Pin<&H>,
    state: &router::State<'d, A, H::Connection, ID, B>,
) -> bool
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    T: Driver<'d, H, ID, B>,
    A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    !state.table.registry.entries.state()[mux::APPLICATION_QUEUE].is_empty()
        || app.has_work(handler)
}

pub(in crate::runtime) fn drive<'d, H, B, T, A, const ID: u8>(
    app: &mut T,
    mut handler: pin::Pin<&mut H>,
    state: &mut router::State<'d, A, H::Connection, ID, B>,
    parent: ready::Target<'d>,
    now: clock::Moment<'d>,
    work: app::Work<'_, 'd>,
    driver: &mut driver::Local<'d>,
) -> quota::Admission<bool>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    T: Driver<'d, H, ID, B>,
    A: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
{
    for driven in 0..usize::from(BATCH_QUANTUM.get()) {
        match app.drive(
            handler.as_mut(),
            router::Set::new(state, now.into()),
            parent,
            work,
            driver,
        ) {
            quota::Admission::Empty if driven == 0 => return quota::Admission::Empty,
            quota::Admission::Exhausted if driven == 0 => return quota::Admission::Exhausted,
            quota::Admission::Exhausted => return quota::Admission::Item(true),
            quota::Admission::Empty | quota::Admission::Item(step::Flow::Yield) => break,
            quota::Admission::Item(step::Flow::Batch) => {}
        }
    }
    quota::Admission::Item(false)
}
