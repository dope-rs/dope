use std::{ops::ControlFlow, pin};

use dope_core::driver::{self, retained::flight, route, route::Identity, schedule};
use o3::base::cell::region;
use crate::{
    app::{env, receive::{self, ingress}},
    network::{
        connection::{event::ParkError, pool::{self, pending, recv::input}, slot::types},
        wire::{self, terminal},
        listener::{
            self, conn, handler::{self, failures, policy::Policy},
            runtime::control, writer::{self, deadline, memory, phase},
        },
    },
};

pub(crate) struct Context<'a, 'watch, 'd, ID: Identity, A: handler::Application<'d, ID>> {
    app: pin::Pin<&'a mut A>,
    accept: pin::Pin<&'a mut listener::Accept<'watch, 'd, ID>>,
    deadlines: &'a mut deadline::Schedule<'d, ID>,
    writes: &'a mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    authority: &'a mut <A::Input as receive::Resources>::Authority<'d>,
}

impl<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E> ingress::Policy<'w, 'd, ID>
    for listener::Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    A::Input: Policy<'w, 'd, ID, A>,
    E: env::Spec<Wire = A::Wire>,
{
    type Wire = A::Wire;
    type State = conn::State<'d, ID, A::Conn, A::Egress, A::EgressTag>;
    type Payload = writer::Payload<A::Egress>;
    type Tag = A::EgressTag;
    type Reserve = writer::Reserve<A::EgressMode>;
    type Input = A::Input;
    type Context<'a> = Context<'a, 'watch, 'd, ID, A> where Self: 'a;

    fn parts<'a>(self: pin::Pin<&'a mut Self>)
        -> (&'a mut crate::Inbound<'w, 'd, ID, Self>, Self::Context<'a>)
    {
        let this = self.project();
        let writer::Owner { pool, writes, deadlines } = this.owner;
        (&mut **pool, Context {
            app: this.app, accept: this.accept, deadlines, writes,
            authority: this.receive_authority,
        })
    }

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
    where Self: 'ctx {
        drop(<Self as ingress::Policy<'w, 'd, ID>>::close(
            context, resident, recv, ingress::CloseCause::Receive(ParkError::Submit(cause)),
            flights, egress, runtime, pending, turn, driver,
        ));
    }

    fn receipt<'ctx>(
        _: &mut Self::Context<'ctx>,
        _: pool::Key<'d, ID>,
        _: &Self::State,
        _: &region::Token<region::Identity<'d>>,
    ) -> input::Receipt<Self::Wire, Self::Input>
    where Self: 'ctx {
        Default::default()
    }

    fn admit(
        mut self: pin::Pin<&mut Self>,
        target: Option<route::Target<'d, ID>>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ControlFlow<schedule::ready::Target<'d>> {
        let Some(now) = control::due(self.as_ref(), driver) else {
            return ControlFlow::Continue(());
        };
        control::admit_deadline(self.as_mut(), target, now, turn, driver)
    }

    fn admit_input<K: route::Selection>(
        mut self: pin::Pin<&mut Self>,
        token: route::Erased<'d, route::kind::Recv, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> ControlFlow<schedule::ready::Target<'d>> {
        let Some(now) = control::due(self.as_ref(), driver) else {
            return ControlFlow::Continue(());
        };
        let target = self.as_ref().project_ref().owner.pool.keys.parse(token)
            .ok().map(|key| key.target());
        control::admit_deadline(self.as_mut(), target, now, turn, driver)
    }

    fn receive<'ctx, 'a, 'input>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        input: crate::Incoming<'input, 'w, 'd, Self::Wire, Self::Input>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        _runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>, crate::Receiving<Self::Wire, Self::Input>)
    where Self: 'ctx, 'w: 'input {
        let key = recv.rearm.key();
        let (_, queue) = egress.lanes.bind_mut(key);
        let progress = {
            let types::Connection { control: source, state } = &mut **resident.get_mut();
            let conn::State { conn: app_state, admission: _, control: state } = state;
            let mut scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *context.deadlines),
                source, state, writes: &mut *context.writes, slots: flights,
                pending: pending.bound(key), queue, work: turn.reborrow().app(),
            };
            if let Some(schedule) = scope.schedule.as_deref_mut() {
                schedule.progress(scope.source, driver.driver_ref().clock().now());
            }
            <A::Input as Policy<'w, 'd, ID, A>>::receive(
                context.app.as_mut(), app_state, scope, context.authority, input, driver,
            )
        };
        (Some((resident, recv)), progress)
    }

    fn finish<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        mut recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        finish: ingress::Finish,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let key = recv.rearm.key();
        let close = {
            let (lane, queue) = egress.lanes.bind_mut(key);
            let unheld = match finish {
                ingress::Finish::CloseAfter => None,
                _ => {
            let types::Connection { control: source, state } = &mut **resident.get_mut();
            let conn::State { conn: app_state, admission: _, control: state } = state;
            let mut scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *context.deadlines),
                source, state, writes: &mut *context.writes, slots: flights,
                pending: pending.bound(key), queue, work: turn.reborrow().app(),
            };
                    let wake = match finish {
                        ingress::Finish::Empty(ingress::Empty::Discarded { finished }) => {
                            if finished {
                                A::discarded(context.app.as_mut(), app_state, scope.reborrow(), driver);
                            }
                            phase::Wake::Progress
                        }
                        ingress::Finish::Empty(ingress::Empty::NoChunk)
                        | ingress::Finish::Chunk | ingress::Finish::CloseAfter => phase::Wake::Io,
                    };
                    phase::advance(
                        context.app.as_mut(), app_state, scope, lane, &egress.flights, wake, driver,
                    )
                }
            };
            phase::current(
                &mut resident, &mut recv, context.app.as_ref(), queue, pending.bound(key), unheld,
            )
        };
        if close {
            writer::close(
            resident, recv, context.writes, context.app.as_mut(), context.accept.as_mut(),
            context.deadlines, flights, egress, runtime, pending, turn, driver,
        )
        } else {
            Some((resident, recv))
        }
    }

    fn wire_failed<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, Self::Wire>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let key = recv.rearm.key();
        {
            let (_, queue) = egress.lanes.bind_mut(key);
            let types::Connection { control: source, state } = &mut **resident.get_mut();
            let conn::State { conn: app_state, admission: _, control: state } = state;
            let scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *context.deadlines),
                source, state, writes: &mut *context.writes, slots: flights,
                pending: pending.bound(key), queue, work: turn.reborrow().app(),
            };
            <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::wire_failed(
                context.app.as_mut(), app_state, scope, cause,
            );
        }
        writer::close(
            resident, recv, context.writes, context.app.as_mut(), context.accept.as_mut(),
            context.deadlines, flights, egress, runtime, pending, turn, driver,
        )
    }

    fn eof<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        end: receive::End,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let key = recv.rearm.key();
        {
            let (_, queue) = egress.lanes.bind_mut(key);
            let types::Connection { control: source, state } = &mut **resident.get_mut();
            let conn::State { conn: app_state, admission: _, control: state } = state;
            let mut scope = conn::Ctx {
                schedule: source.has_owner().then_some(&mut *context.deadlines),
                source, state, writes: &mut *context.writes, slots: flights,
                pending: pending.bound(key), queue, work: turn.reborrow().app(),
            };
            scope.source.end_discard();
            scope.close_after();
            A::eof(context.app.as_mut(), app_state, scope, end, driver);
        }
        Self::finish(
            context, resident, recv, ingress::Finish::Chunk,
            flights, egress, runtime, pending, turn, driver,
        )
    }

    fn close<'ctx, 'a>(
        context: &mut Self::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, Self>,
        recv: ingress::Receive<'a, 'w, 'd, ID, Self>,
        cause: ingress::CloseCause,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, Self>,
        runtime: &mut <Self::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Option<(ingress::Resident<'a, 'w, 'd, ID, Self>, ingress::Receive<'a, 'w, 'd, ID, Self>)>
    where Self: 'ctx {
        let connection = &mut **resident.get_mut();
        match cause {
            ingress::CloseCause::Io(error) => connection.state.control.fail(conn::Failure::Receive(error)),
            ingress::CloseCause::Receive(ParkError::Submit(error)) => {
                connection.state.control.fail(conn::Failure::Submit(error));
            }
            ingress::CloseCause::Receive(error) => connection.state.control.fail(conn::Failure::Park(error)),
            ingress::CloseCause::Application(error) => connection.state.control.fail(conn::Failure::Application(error)),
            ingress::CloseCause::Local | ingress::CloseCause::Transport => {}
        }
        writer::close(
            resident, recv, context.writes, context.app.as_mut(), context.accept.as_mut(),
            context.deadlines, flights, egress, runtime, pending, turn, driver,
        )
    }
}
