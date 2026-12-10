use dope_sys::{
    io::reactor::{
        event::{self, fault},
        ready::store::Layout,
    },
    kernel,
    table::{self, closed, reclaim, token::host},
};
pub(crate) use engine::Engine;
pub(crate) use guard::Guard;
pub(crate) use state::State;
pub(crate) use trace::Trace;

mod engine;
pub mod entry;
mod guard;
pub mod input;
mod state;
mod trace;
pub mod watch;

const CAPACITY: usize = 64;
const LANES: u8 = 4;

use crate::{
    Backend, Key, Slot, Slots,
    store::{
        buffer::{Buffer, ReceivePool},
        done,
    },
};
use dope_sys::memory::buffer;
use entry::event::Event;

type Context<L> = <ReceivePool<L> as buffer::Pool>::Context;
type Closed<C> = closed::Completed<
    Slot<C>,
    <Slots<C> as table::raw::Slots>::Missing,
    <C as Layout>::PollFailure,
>;
type Queue<C> = done::Queue<Event<C, Buffer>, <C as Layout>::Capacity>;
type Owned<C> = <Slots<C> as table::raw::Slots>::Owned;
type NativeFault<C, F, A, Control, Selection, Limit, Overflow> = fault::Fault<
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
        <Backend as kernel::Source>::Returned,
        <A as table::Slots<F>>::Index,
        Overflow,
        <A as table::Slots<F>>::Capacity,
        <<A as table::Slots<F>>::Retirement as reclaim::Queue>::Class,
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
