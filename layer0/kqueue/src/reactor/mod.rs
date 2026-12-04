use dope_sys::{
    io::reactor::{
        event::{self, fault},
        ready::{self, store},
    },
    table::{self, change, token::host},
};
pub(crate) use engine::Engine;
pub(crate) use guard::Guard;
pub(crate) use state::State;
pub(crate) use trace::Trace;
pub(crate) use watch::Poll;
use watch::{Events, Kernel};

mod engine;
pub mod entry;
mod guard;
pub(crate) mod input;
mod state;
mod trace;
mod watch;

const CAPACITY: usize = 64;

type Key<C> = <<C as ready::Driver>::Context as store::Exec>::Key;
type Slot<C> =
    <<<C as ready::Driver>::Context as store::Context>::Slots as change::raw::Slots>::Physical;
type Slots<C> = <<C as ready::Driver>::Context as store::Context>::Slots;
type Owned<C> = <Slots<C> as table::raw::Slots>::Owned;
type NativeFault<C, F, A, Control, Selection, Limit, Returned, Overflow, Class> = fault::Fault<
    <F as host::Flight>::Observation,
    fault::Subject<
        <F as host::Flight>::Token,
        Control,
        fault::Echo<Key<C>>,
        <A as table::Slots<F>>::Index,
    >,
    fault::Violation<
        Selection,
        fault::Echo<Key<C>>,
        <F as host::Flight>::Length,
        Limit,
        Returned,
        <A as table::Slots<F>>::Index,
        Overflow,
        <A as table::Slots<F>>::Capacity,
        Class,
    >,
>;
type NativeReport<C, F, A, PollCause, CancelFailure, Missing, Create> = event::Reclaimed<
    <F as host::Flight>::Fault,
    PollCause,
    CancelFailure,
    <F as host::Flight>::Token,
    <A as table::Slots<F>>::Physical,
    <F as host::Flight>::AcceptFailure,
    fault::Echo<Key<C>>,
    <F as host::Flight>::Length,
    Missing,
    <A as table::Slots<F>>::Reclaimed,
    Create,
>;
