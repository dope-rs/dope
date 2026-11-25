use std::mem::ManuallyDrop;

use dope_core::driver::{self, receive::Stale, retained::flight, route::Identity, schedule};
use crate::network::{
    connection::{egress, event, pool::{pending, recv::{self, input, storage::tail}}, slot::types},
    wire::{self, terminal::{self, Receive as Terminal}},
};

use crate::app::receive::{End, Failure, Outcome};
mod batched;
mod dispatch;
mod policy;
mod retain;
mod scope;
mod strategy;

pub(crate) use batched::Batched;
pub(crate) use dispatch::Dispatch;
pub(crate) use policy::Policy;
pub(crate) use retain::Retain;
pub(crate) use scope::Scope;
pub(crate) use strategy::{Admission, Single, Strategy};

pub(crate) type Resident<'a, 'w, 'd, ID, P> = tail::Slot<
    'a,
    ManuallyDrop<types::Connection<'w, 'd, ID, <P as Policy<'w, 'd, ID>>::Wire, <P as Policy<'w, 'd, ID>>::State>>,
    ID,
    input::Tail<'w, 'd, <P as Policy<'w, 'd, ID>>::Wire, <P as Policy<'w, 'd, ID>>::Input>,
>;

pub(crate) type Receive<'a, 'w, 'd, ID, P> = recv::Borrow<
    'a, 'd, ID,
    <<P as Policy<'w, 'd, ID>>::Input as input::Mode<<P as Policy<'w, 'd, ID>>::Wire>>::Ingress,
    input::Receipt<<P as Policy<'w, 'd, ID>>::Wire, <P as Policy<'w, 'd, ID>>::Input>,
>;

pub(crate) type Egress<'w, 'd, ID, P> = egress::Storage<
    'd, ID, <P as Policy<'w, 'd, ID>>::Payload, <P as Policy<'w, 'd, ID>>::Tag,
    IOV_CAP, <P as Policy<'w, 'd, ID>>::Reserve,
>;

pub(crate) const IOV_CAP: usize = 32;

#[derive(Clone, Copy)]
pub(crate) enum Empty {
    /// The wire emitted no application chunk and did not report a discard.
    NoChunk,
    /// The wire consumed input without emitting an application chunk.
    Discarded { finished: bool },
}

#[derive(Clone, Copy)]
pub(crate) enum Finish {
    /// No application chunk was delivered; the wire distinction is preserved.
    Empty(Empty),
    /// The application accepted a delivered chunk or batch.
    Chunk,
    /// The application requested closure after pending egress drains.
    CloseAfter,
}

pub(crate) enum CloseCause {
    /// The local driver cancelled the receive.
    Local,
    /// Transport input failed, starved, or ended during a data transition.
    Transport,
    /// The receive syscall failed with its exact platform error.
    Io(dope_core::Errno),
    /// Application ingress rejected the transition with an exact failure kind.
    Application(Failure),
    /// A deferred receive transition failed at its exact storage or credit leaf.
    Receive(event::ParkError),
}

enum Control {
    Eof,
    Cancelled,
    Empty(Empty),
}

fn terminal<'w, 'd: 'w, ID, P>(
    resident: &mut Resident<'_, 'w, 'd, ID, P>,
) -> Terminal<terminal::Error<'w, P::Wire>>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID>,
{
    let source = &mut resident.get_mut().control;
    if P::DEFER_HELD_TERMINAL && source.terminal.is_pending() && source.is_app_held() {
        return Terminal::Pending;
    }
    source.terminal.finish_recv()
}

fn prepare_terminal<'w, 'd: 'w, ID, P>(
    resident: &Resident<'_, 'w, 'd, ID, P>,
    pending: &pending::Queue<'d, ID>,
)
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID>,
{
    if resident.get().control.terminal.has_send() {
        pending.bound(resident.get().control.key()).wake();
    }
}

fn finish_eof<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    end: End,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
{
    if resident.get().control.is_discarded() {
        P::close(context, resident, recv, CloseCause::Transport, flights, egress, runtime, pending, turn, driver)
    } else {
        let (resident, recv) = P::eof(context, resident, recv, end, flights, egress, runtime, pending, turn, driver)?;
        prepare_terminal::<ID, P>(&resident, pending);
        Some((resident, recv))
    }
}

fn discard_with_cause<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    mut resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    cause: CloseCause,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
{
    prepare_terminal::<ID, P>(&resident, pending);
    match terminal::<ID, P>(&mut resident) {
        Terminal::Failed(cause) => P::wire_failed(context, resident, recv, cause, flights, egress, runtime, pending, turn, driver),
        Terminal::Pending => Some((resident, recv)),
        Terminal::Ended(_) | Terminal::Idle => {
            resident.get_mut().control.discard();
            P::close(context, resident, recv, cause, flights, egress, runtime, pending, turn, driver)
        }
    }
}

fn finish_chunk<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    mut resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    done: Outcome,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
{
    match done {
        done @ (Outcome::Continue | Outcome::CloseAfter) => match terminal::<ID, P>(&mut resident) {
            Terminal::Ended(end) => finish_eof::<ID, P>(context, resident, recv, end, flights, egress, runtime, pending, turn, driver),
            Terminal::Failed(cause) => P::wire_failed(context, resident, recv, cause, flights, egress, runtime, pending, turn, driver),
            Terminal::Idle if matches!(done, Outcome::CloseAfter) => {
                resident.get_mut().control.close_after();
                P::finish(context, resident, recv, Finish::CloseAfter, flights, egress, runtime, pending, turn, driver)
            }
            Terminal::Pending | Terminal::Idle =>
                P::finish(context, resident, recv, Finish::Chunk, flights, egress, runtime, pending, turn, driver),
        },
        Outcome::Failed(cause) => discard_with_cause::<ID, P>(
            context, resident, recv, CloseCause::Application(cause), flights, egress, runtime, pending, turn, driver,
        ),
    }
}

fn apply_control<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    mut resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    next: event::ControlRecv,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
{
    let end = match next {
        event::ControlRecv::Eof => Control::Eof,
        event::ControlRecv::Cancelled => Control::Cancelled,
        event::ControlRecv::Failed(cause) => {
            return P::close(context, resident, recv, CloseCause::Io(cause), flights, egress, runtime, pending, turn, driver);
        }
        event::ControlRecv::Credit(cause) => {
            return P::close(context, resident, recv,
                CloseCause::Receive(event::ParkError::Credit(cause)), flights, egress, runtime, pending, turn, driver);
        }
        event::ControlRecv::NoChunk => Control::Empty(Empty::NoChunk),
        event::ControlRecv::Discarded { finished } => Control::Empty(Empty::Discarded { finished }),
    };
    prepare_terminal::<ID, P>(&resident, pending);
    match terminal::<ID, P>(&mut resident) {
        Terminal::Ended(end) => finish_eof::<ID, P>(context, resident, recv, end, flights, egress, runtime, pending, turn, driver),
        Terminal::Failed(cause) => P::wire_failed(context, resident, recv, cause, flights, egress, runtime, pending, turn, driver),
        Terminal::Pending => Some((resident, recv)),
        Terminal::Idle => match end {
            Control::Eof => {
                let source = &resident.get().control;
                if !source.is_discarded() && !source.terminal.is_done() {
                    P::eof(context, resident, recv, End::Read, flights, egress, runtime, pending, turn, driver)
                } else {
                    P::close(context, resident, recv, CloseCause::Transport, flights, egress, runtime, pending, turn, driver)
                }
            }
            Control::Cancelled => P::close(context, resident, recv, CloseCause::Local, flights, egress, runtime, pending, turn, driver),
            Control::Empty(empty) => P::finish(context, resident, recv, Finish::Empty(empty), flights, egress, runtime, pending, turn, driver),
        },
    }
}

fn disposition<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    next: event::Disposition,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
{
    match next {
        event::Disposition::Control(next) => apply_control::<ID, P>(
            context, resident, recv, next, flights, egress, runtime, pending, turn, driver,
        ),
        event::Disposition::Parked(event::ParkRecv::Closing) =>
            P::close(context, resident, recv, CloseCause::Transport, flights, egress, runtime, pending, turn, driver),
        event::Disposition::Parked(event::ParkRecv::Failed(cause)) => discard_with_cause::<ID, P>(
            context, resident, recv, CloseCause::Receive(cause), flights, egress, runtime, pending, turn, driver,
        ),
        event::Disposition::Parked(event::ParkRecv::Deferred)
        | event::Disposition::Stale(Stale) | event::Disposition::Drop => Some((resident, recv)),
    }
}

fn deliver<'ctx, 'a, 'input, 'w: 'input, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    resident: Resident<'a, 'w, 'd, ID, P>,
    recv: Receive<'a, 'w, 'd, ID, P>,
    input: crate::Incoming<'input, 'w, 'd, P::Wire, P::Input>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(Resident<'a, 'w, 'd, ID, P>, Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: Policy<'w, 'd, ID> + 'ctx,
    crate::Ingress<P::Wire, P::Input>: Strategy<P::Wire, P::Input, Completion = Outcome>,
{
    prepare_terminal::<ID, P>(&resident, pending);
    let (live, done) = P::receive(
        context, resident, recv, input, flights, egress, runtime, pending, turn.reborrow(), driver,
    );
    let (resident, recv) = live?;
    finish_chunk::<ID, P>(context, resident, recv, done, flights, egress, runtime, pending, turn, driver)
}
