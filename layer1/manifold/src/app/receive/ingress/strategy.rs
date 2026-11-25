use std::{marker::PhantomData, ops::ControlFlow, pin};

use dope_core::driver::{
    self, route,
    route::Identity,
    schedule::{self, ready},
};
use crate::network::{
    connection::{event, pool::{self, pending, recv::{arrival, input, receiver::observed, storage::queue::Ops as _}}},
    wire::{self, terminal::Receive},
};
use dope_core::driver::retained::flight;

use crate::app::receive::{Mode, ingress};

pub(crate) trait Admission<'turn, 'd: 'turn>: Sized {
    fn reserve(
        work: schedule::app::Work<'turn, 'd>,
        charge_first: bool,
    ) -> schedule::Capacity<Self>;

    fn control(self);

    fn replay(
        first: bool,
        ready: ready::Key<'d>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<Self> {
        match Self::reserve(turn.app(), !first) {
            schedule::Capacity::Available(work) => Some(work),
            schedule::Capacity::Exhausted => {
                driver.driver_ref().ready().activate(ready);
                None
            }
        }
    }
}

pub(crate) struct Single<'turn, 'd>(PhantomData<schedule::Turn<'turn, 'd>>);

impl<'turn, 'd: 'turn> Admission<'turn, 'd> for Single<'turn, 'd> {
    fn reserve(work: schedule::app::Work<'turn, 'd>, charge_first: bool) -> schedule::Capacity<Self> {
        if charge_first && work.permit().is_none() {
            return schedule::Capacity::Exhausted;
        }
        schedule::Capacity::Available(Self(PhantomData))
    }

    fn control(self) {}
}

const _: () = assert!(size_of::<Single<'static, 'static>>() == 0);

pub(crate) trait Strategy<W: wire::Spec, M: Mode<W>> {
    type Value<'input, 'w, 'd>
    where 'd: 'w, 'w: 'input, W: 'w + 'd;
    type Completion: From<crate::app::receive::Outcome>;
    type Admission<'turn, 'd>: Admission<'turn, 'd>
    where 'd: 'turn, W: 'd;

    fn drive_data<'ctx, 'a, 'turn, 'w, 'd: 'w, ID, P, A, K>(
        context: &mut P::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, P>,
        recv: ingress::Receive<'a, 'w, 'd, ID, P>,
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
        W: 'w + 'd;

    fn resume_tail<'ctx, 'a, 'w, 'd: 'w, ID, P>(
        _: &mut P::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, P>,
        recv: ingress::Receive<'a, 'w, 'd, ID, P>,
        _: ready::Key<'d>,
        _: bool,
        _: &flight::Slots<'d, ID>,
        _: &mut ingress::Egress<'w, 'd, ID, P>,
        _: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        _: &pending::Queue<'d, ID>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Context<'_, 'd>,
    ) -> ControlFlow<(), Option<(ingress::Resident<'a, 'w, 'd, ID, P>, ingress::Receive<'a, 'w, 'd, ID, P>)>>
    where
        ID: Identity + 'd,
        P: ingress::Policy<'w, 'd, ID, Wire = W, Input = M> + 'ctx,
        W: 'w + 'd,
    {
        ControlFlow::Continue(Some((resident, recv)))
    }

    fn resume<'w, 'd: 'w, ID, P>(
        mut policy: pin::Pin<&mut P>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    where
        ID: Identity + 'd,
        P: ingress::Policy<'w, 'd, ID, Wire = W, Input = M>,
        W: 'w + 'd,
    {
        let Ok(ready) = P::parts(policy.as_mut()).0.resume_recv(target) else { return };
        let key = pool::Key::from_target(target);
        let mut first = true;
        loop {
            if let ControlFlow::Break(wake) = P::admit(
                policy.as_mut(), Some(target), turn.reborrow(), driver,
            ) {
                wake.wake();
                break;
            }
            let (pool, mut context) = P::parts(policy.as_mut());
            let Ok((resident, recv)) = pool.slab.try_entry(key) else { break };
            let (mut resident, mut recv) = match Self::resume_tail::<ID, P>(
                &mut context, resident, recv, ready, first,
                &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
            ) {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(None) => { first = false; continue; }
                ControlFlow::Continue(Some(live)) => live,
            };
            let source = &resident.get().control;
            if !source.terminal.has_eof()
                && !(source.engine.operations.recv.is_paused() && !source.terminal.is_read_done())
                && let Some(front) = recv.storage.prepare_pop()
            {
                let Some(work) = Self::Admission::replay(first, ready, turn, driver) else { break };
                let item = front.pop();
                first = false;
                match item {
                    event::Kind::Data(data) => Self::drive_data::<ID, P, _, _>(
                        &mut context, resident, recv, data, work,
                        &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                    ),
                    event::Kind::Control(ctrl) => {
                        work.control();
                        let next = observed::dispatch::<ID, W, M>(
                            &mut resident.get_mut().control, &mut recv, pool.pending.bound(key),
                            ctrl.into_inner(), arrival::Timing::Replay(()), driver,
                        );
                        match next {
                            Ok(Some(next)) => { drop(ingress::apply_control::<ID, P>(
                                &mut context, resident, recv, next,
                                &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                            )); }
                            Err(cause) => { drop(ingress::disposition::<ID, P>(
                                &mut context, resident, recv, cause,
                                &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                            )); }
                            Ok(None) => {}
                        }
                    }
                }
                continue;
            }
            if resident.get().control.terminal.is_pending() {
                ingress::prepare_terminal::<ID, P>(&resident, &pool.pending);
                match ingress::terminal::<ID, P>(&mut resident) {
                    Receive::Ended(end) => {
                        if ingress::finish_eof::<ID, P>(
                            &mut context, resident, recv, end,
                            &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                        ).is_some() {
                            first = false;
                            continue;
                        }
                    }
                    Receive::Failed(cause) => { drop(P::wire_failed(
                        &mut context, resident, recv, cause,
                        &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                    )); }
                    Receive::Pending | Receive::Idle => {}
                }
            }
            break;
        }
        P::flush(policy, turn, driver);
    }
}
