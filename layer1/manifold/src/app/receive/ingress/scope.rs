use std::ops::ControlFlow;

use dope_core::driver::{self, retained::flight, route::{self, Identity}, schedule};
use crate::network::{
    connection::{duplex, event, pool::{pending, recv::{arrival, delivery, input, reserve, storage::queue::Ops as _}}},
    wire::{self, receive::{Chunk, mode::Disabled}},
};
use crate::app::receive::{Outcome, ingress::{self, Admission as _, Dispatch, Strategy}};

pub(crate) struct Scope;

impl<W, M> Strategy<W, M> for Scope
where
    W: wire::Spec,
    M: Dispatch<W, Strategy = Scope>,
    M::Kind: delivery::ScopedData + input::Replay<W>,
{
    type Value<'input, 'w, 'd> = &'input mut Chunk<'w, 'd, W, Disabled>
    where 'd: 'w, 'w: 'input, W: 'w + 'd;
    type Completion = Option<Outcome>;
    type Admission<'turn, 'd> = ingress::Single<'turn, 'd>
    where 'd: 'turn, W: 'd;

    fn drive_data<'ctx, 'a, 'turn, 'w, 'd: 'w, ID, P, A, K>(
        context: &mut P::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, P>,
        mut recv: ingress::Receive<'a, 'w, 'd, ID, P>,
        data: A,
        work: Self::Admission<'turn, 'd>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, P>,
        runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    where
        ID: Identity + 'd,
        P: ingress::Policy<'w, 'd, ID, Wire = W, Input = M> + 'ctx,
        A: arrival::Arrival<'d, input::Receipt<W, M>, Observed = event::Data<'d, (), K>>,
        K: route::Selection,
        'd: 'turn,
        W: 'w + 'd,
{
        let _ = work;
        let input = reserve::observe::<ID, P, _, _>(
            context, &mut resident, &mut recv, runtime, data, driver.region_token(),
        ).and_then(|data| data.scoped().map_err(event::Disposition::Control));
        drop(match input {
            Ok(input) => deliver::<ID, P>(
                context, resident, recv, input, flights, egress, runtime, pending, turn, driver,
            ),
            Err(cause) => ingress::disposition::<ID, P>(
                context, resident, recv, cause, flights, egress, runtime, pending, turn, driver,
            ),
        });
    }

    fn resume_tail<'ctx, 'a, 'w, 'd: 'w, ID, P>(
        context: &mut P::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, P>,
        recv: ingress::Receive<'a, 'w, 'd, ID, P>,
        ready: schedule::ready::Key<'d>,
        first: bool,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, P>,
        runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ControlFlow<(), Option<(ingress::Resident<'a, 'w, 'd, ID, P>, ingress::Receive<'a, 'w, 'd, ID, P>)>>
    where
        ID: Identity + 'd,
        P: ingress::Policy<'w, 'd, ID, Wire = W, Input = M> + 'ctx,
        W: 'w + 'd,
    {
        let occupied = {
            let (connection, storage) = <M::Kind as input::Replay<W>>::split(&mut resident);
            let Some(occupied) = storage.occupied() else {
                return ControlFlow::Continue(Some((resident, recv)));
            };
            if connection.control.is_app_held() {
                return ControlFlow::Break(());
            }
            occupied
        };
        let Some(_) = <Self as Strategy<W, M>>::Admission::replay(first, ready, turn, driver) else {
            return ControlFlow::Break(());
        };
        let chunk = occupied.take().0;
        let Some((mut resident, mut recv)) = deliver::<ID, P>(
            context, resident, recv, chunk, flights, egress, runtime, pending, turn, driver,
        ) else {
            return ControlFlow::Break(());
        };
        let key = recv.rearm.key();
        let source = &mut resident.get_mut().control;
        let queued = recv.storage.has_queued();
        let closing = source.engine.operations.lifecycle.is_closing();
        let arm = if source.terminal.is_read_done() {
            None
        } else {
            source.engine.operations.recv.resume(closing)
        };
        if arm.is_some_and(duplex::Rearm::is_needed) && !queued {
            recv.rearm.queue();
        }
        if queued && !closing
            && (source.terminal.is_read_done() || !source.engine.operations.recv.is_paused())
        {
            source.io().ready_handle().activate();
        }
        if closing {
            pending.bound(key).wake();
        }
        ControlFlow::Continue(None)
    }
}

fn deliver<'ctx, 'a, 'w, 'd: 'w, ID, P>(
    context: &mut P::Context<'ctx>,
    resident: ingress::Resident<'a, 'w, 'd, ID, P>,
    recv: ingress::Receive<'a, 'w, 'd, ID, P>,
    chunk: Chunk<'w, 'd, P::Wire, Disabled>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut ingress::Egress<'w, 'd, ID, P>,
    runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Option<(ingress::Resident<'a, 'w, 'd, ID, P>, ingress::Receive<'a, 'w, 'd, ID, P>)>
where
    ID: Identity + 'd,
    P: ingress::Policy<'w, 'd, ID> + 'ctx,
    P::Input: Dispatch<P::Wire, Strategy = Scope>,
    <P::Input as input::Mode<P::Wire>>::Kind: delivery::ScopedData + input::Replay<P::Wire>,
{
    ingress::prepare_terminal::<ID, P>(&resident, pending);
    let (resident, recv, done) = {
        let mut chunk = chunk;
        let (live, done) = P::receive(
            context, resident, recv, &mut chunk,
            flights, egress, runtime, pending, turn.reborrow(), driver,
        );
        let (mut resident, mut recv) = live?;
        if done.is_none() {
            let (connection, storage) = <<P::Input as input::Mode<P::Wire>>::Kind as input::Replay<P::Wire>>::split(&mut resident);
            if let Some(tail) = storage.vacant() {
                tail.insert(chunk);
                let source = &mut connection.control;
                source.engine.operations.recv.pause();
                if source.terminal.is_read_done() && source.engine.operations.recv.has_cancel() {
                    recv.rearm.queue();
                } else {
                    recv.rearm.remove();
                }
                source.io().ready_handle().activate();
                drop(P::finish(
                    context, resident, recv, ingress::Finish::Chunk, flights, egress, runtime, pending, turn, driver,
                ));
                return None;
            }
        }
        (resident, recv, done)
    };
    match done {
        Some(done) => ingress::finish_chunk::<ID, P>(
            context, resident, recv, done, flights, egress, runtime, pending, turn, driver,
        ),
        None => ingress::discard_with_cause::<ID, P>(
            context, resident, recv, ingress::CloseCause::Receive(event::ParkError::Occupied),
            flights, egress, runtime, pending, turn, driver,
        ),
    }
}
