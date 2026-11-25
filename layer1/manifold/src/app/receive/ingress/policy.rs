use std::{ops, pin};
use dope_core::{
    driver::{self, retained::flight, route, route::Identity, schedule},
    io::event::net::recv,
};
use o3::base::cell::region;
use crate::app::receive::{End, Mode, ingress};
use crate::app::receive::ingress::{Admission as _, Dispatch, Strategy};
use dope_net::link::egress::data;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::pool;
use crate::network::connection::pool::pending;
use crate::network::connection::pool::recv::{arrival, input};
use crate::network::connection::pool::recv::receiver::observed;
use crate::network::wire;

pub(crate) trait Policy<'w, 'd: 'w, ID: Identity + 'd>: Sized {
    type Wire: wire::Spec + 'w + 'd;
    type State;
    type Payload: data::raw::Payload<'d>;
    type Tag: Copy + 'd;
    type Reserve: demand::Mode;
    type Input: Mode<Self::Wire> + Dispatch<Self::Wire>;
    const DEFER_HELD_TERMINAL: bool = false;
    type Context<'a> where Self: 'a;

    fn parts<'a>(self: pin::Pin<&'a mut Self>)
        -> (&'a mut crate::Inbound<'w, 'd, ID, Self>, Self::Context<'a>);

    fn receipt<'ctx>(
        context: &mut Self::Context<'ctx>,
        key: pool::Key<'d, ID>,
        state: &Self::State,
        token: &region::Token<region::Identity<'d>>,
    ) -> input::Receipt<Self::Wire, Self::Input>
    where Self: 'ctx;

    fn admit(
        self: pin::Pin<&mut Self>,
        _: Option<route::Target<'d, ID>>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<schedule::ready::Target<'d>> {
        ops::ControlFlow::Continue(())
    }

    fn admit_input<K: route::Selection>(
        self: pin::Pin<&mut Self>,
        _: route::Erased<'d, route::kind::Recv, K>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<schedule::ready::Target<'d>> {
        ops::ControlFlow::Continue(())
    }

    fn receive<'ctx, 'a, 'input>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        input: crate::Incoming<'input, 'w, 'd, Self::Wire, Self::Input>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>, crate::Receiving<Self::Wire, Self::Input>)
    where Self: 'ctx, 'w: 'input;

    fn finish<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        finish: ingress::Finish,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx;

    fn wire_failed<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: wire::terminal::Error<'w, Self::Wire>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx;

    fn eof<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        end: End,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx;

    fn close<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: ingress::CloseCause,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx;

    fn rearm_failed<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: dope_core::driver::result::SubmitError,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    where Self: 'ctx;

    fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        use dope_core::driver::route::table::Slab;
        use o3::depot::raw::Proof;
        use crate::network::{
            connection::pool::recv::storage::tail,
            wire::open::Runtime as _,
        };
        let (pool, mut context) = Self::parts(self);
        let pool::Connections { slab, keys, flights, egress, runtime, pending } = pool;
        let work = turn.reborrow().maint();
        if runtime.is_ready() {
            let Some(lease) = work.lease() else { return };
            if let Some(guard) = runtime.take_ready() {
                guard.retry();
                let () = lease.into_parts().1;
            }
        }
        let passes = slab.pending();
        let tail::Table { slab, tail, storage } = slab;
        for _ in 0..passes {
            let Some(lease) = work.lease() else { break };
            let Some((head, ())) = storage.rearm.pop() else { break };
            let () = lease.into_parts().1;
            let index = *head.key();
            // SAFETY: rearm only contains initialized residents from this paired table.
            // Retirement unlinks before releasing the same exclusive table loan.
            let (mut entry, mut head) = Slab::occupied(unsafe {
                Proof::new(((&mut *slab, head.into()), index))
            });
            let key = keys.bind_table(entry.key());
            match entry.get_mut().submit_recv::<true>(key.target(), flights, driver) {
                Ok(retry) => {
                    if retry.is_needed() {
                        head.schedule(());
                    }
                }
                Err(cause) => {
                    drop(head);
                    // SAFETY: the occupied entry still belongs to this unchanged paired storage.
                    let recv = unsafe { Proof::new((&mut *storage, key)) }.into();
                    Self::rearm_failed(
                        &mut context, tail::Slot { entry, tail }, recv, cause,
                        flights, egress, runtime, pending, turn, driver,
                    );
                    return;
                }
            }
        }
    }

    fn dispatch<K: route::Selection>(
        mut self: pin::Pin<&mut Self>,
        item: recv::Completion<'d, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ops::ControlFlow<recv::Completion<'d, K>>
    {
        let token = item.token();
        match item.classify() {
            recv::Kind::Data(data) => {
                if Self::admit_input(self.as_mut(), token, turn.reborrow(), driver).is_break() {
                    return ops::ControlFlow::Break(data.rejoin());
                }
                let work = match <crate::Ingress<Self::Wire, Self::Input> as Strategy<
                    Self::Wire, Self::Input,
                >>::Admission::reserve(turn.app(), false) {
                    schedule::Capacity::Available(work) => work,
                    schedule::Capacity::Exhausted => return ops::ControlFlow::Break(data.rejoin()),
                };
                let (pool, mut context) = Self::parts(self.as_mut());
                'data: {
                    let Ok(key) = pool.keys.parse(token) else { work.control(); break 'data };
                    let Ok((resident, recv)) = pool.slab.try_entry(key.connection()) else {
                        work.control(); break 'data;
                    };
                    <crate::Ingress<Self::Wire, Self::Input> as Strategy<Self::Wire, Self::Input>>::drive_data::<ID, Self, _, _>(
                        &mut context, resident, recv, data, work,
                        &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                    );
                }
            }
            recv::Kind::Control(ctrl) => {
                let (pool, mut context) = Self::parts(self.as_mut());
                'control: {
                    let Ok(key) = pool.keys.parse(token) else {
                        driver.reclaim(ctrl.rejoin()); break 'control;
                    };
                    let key = key.connection();
                    let Ok((mut resident, mut recv)) = pool.slab.try_entry(key) else {
                        driver.reclaim(ctrl.rejoin()); break 'control;
                    };
                    let phase = arrival::Timing::Fresh(ctrl.flow());
                    let next = observed::dispatch::<ID, Self::Wire, Self::Input>(
                        &mut resident.get_mut().control, &mut recv, pool.pending.bound(key),
                        ctrl.erase_route(), phase, driver,
                    );
                    match next {
                        Ok(Some(next)) => { drop(ingress::apply_control::<ID, Self>(
                            &mut context, resident, recv, next,
                            &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                        )); }
                        Err(cause) => { drop(ingress::disposition::<ID, Self>(
                            &mut context, resident, recv, cause,
                            &pool.flights, &mut pool.egress, &mut pool.runtime, &pool.pending, turn, driver,
                        )); }
                        Ok(None) => {}
                    }
                }
            }
        }
        Self::flush(self, turn, driver);
        ops::ControlFlow::Continue(())
    }

    fn resume(
        self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    {
        <crate::Ingress<Self::Wire, Self::Input> as Strategy<Self::Wire, Self::Input>>::resume(
            self, target, turn, driver,
        );
    }
}
