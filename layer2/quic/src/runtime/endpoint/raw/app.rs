use crate::{
    conn::{id, wire::ingress::events},
    runtime::{
        endpoint::{Host, Schedule, owner, udp},
        mux::{
            handler::{self, Observe, SocketEvent},
            output::quantum::Quantum,
        },
        receive::Storage,
    },
};
use dope::core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{Install, Lifecycle, finish::Finish},
        route::{self, Tag as _, kind},
        schedule, settings,
    },
    executor,
    io::{
        datagram::ReceiveError,
        event::{Dispatch, Selected},
    },
};
use dope::manifold::network::datagram::{
    send,
    socket::{Complete as _, Step},
};
use o3::buffer;
use std::{net, ops::ControlFlow, pin};

// SAFETY: the native input, router, and tail retain their exact pinned root until retirement.
unsafe impl<
    'd,
    const ID: u8,
    H,
    B,
    A,
    M,
    Q: buffer::Residency + buffer::raw::Source,
    U: udp::Protocol,
> executor::raw::App<'d> for Host<'d, ID, H, B, A, M, Q, U>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: Schedule<'d, Context = Quantum>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();
    const WAKE_ROUTES: settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: both passes retain this exact installed root and the same turn.
        unsafe { drive_socket(owner.as_mut(), turn.reborrow(), &mut *driver) };
        let now = driver.driver_ref().clock().now().into_raw();
        let started = {
            let mut host = owner.as_mut().project();
            host.mux
                .as_mut()
                .project()
                .state
                .rotate(&mut host.transport.rotation, now)
        };
        if started != 0 {
            // SAFETY: CID maintenance leaves the same socket and storage pinned.
            unsafe { drive_socket(owner, turn, &mut *driver) };
        }
    }

    fn shutdown(
        mut owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let mut this = owner.as_mut().project();
        let now = driver.driver_ref().clock().now();
        this.input.as_mut().stop(&mut *driver);
        this.transport.stop(this.mux.as_mut());
        owner.retire(turn.maint(), now);
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        let socket = this.input.progress(&view.regions().0, state.as_deref_mut());
        let state = {
            if this.mux.state.lifecycle.shutting_down {
                if this.mux.is_done() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            } else {
                let writable = this.mux.handler().has_writable();
                let output = this.transport.has_output(&this.mux.state.outgoing.pending);
                let now = view.clock().now();
                let native = this.mux.state.schedule(now.into_raw());
                let app = <Self as Schedule<'d>>::has_work(owner);
                if writable || output || native.is_break() || app {
                    ControlFlow::Break(())
                } else {
                    if socket.is_continue()
                        && let Some(waits) = state
                    {
                        if let ControlFlow::Continue(Some(at)) = native {
                            waits.until(now.deadline_at(at));
                        }
                        if let Some(until) = this.transport.rotation.deadline() {
                            waits.until(view.clock().deadline_at(until));
                        }
                    }
                    ControlFlow::Continue(())
                }
            }
        };
        socket?;
        state
    }

    fn install(owner: pin::Pin<&mut Self>, _: Install<'_, 'd>) {
        owner.project().mux.opened();
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if target.route() != route::KeyTag::<ID>::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().input.receive().resume();
        ControlFlow::Break(())
    }

    fn dispatch<'event>(
        owner: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        let receive = this.input.as_mut().receive();
        let received = match event.select() {
            Selected::RecvData(member) => member.complete::<false>(receive, driver)?,
            Selected::RecvEof(member) => member.complete::<true>(receive, driver)?,
            Selected::RecvCancelled(member) => member.complete::<false>(receive, driver)?,
            Selected::RecvExhausted(member) => member.complete::<false>(receive, driver)?,
            Selected::RecvStarved(member) => member.complete::<false>(receive, driver)?,
            Selected::RecvFailed(member) => member.complete::<false>(receive, driver)?,
            Selected::SendOwned(member) => {
                let owner = member.operation();
                if let Some((outcome, done)) = this.input.settle(member)? {
                    this.transport.settle(
                        this.mux.as_mut(),
                        send::Owner::Flight(owner),
                        outcome,
                        done,
                        now,
                    );
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(packet) = received {
            this.transport.packet(this.mux, packet, this.input, now);
        }
        ControlFlow::Continue(())
    }

    fn finish(
        owner: pin::Pin<&mut Self>,
        _: Install<'_, 'd>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let mut this = owner.project();
        this.transport.rotation.seal();
        this.mux.as_mut().finish(proof);
        if proof.is_forced() || !this.input.sender().is_empty() {
            let mut sends = this.input.as_mut().sender_mut().finish(proof);
            let at = proof.clock().now();
            while let Some((owner, outcome, done)) = sends.pop() {
                this.transport
                    .settle(this.mux.as_mut(), owner, outcome, done, at);
            }
        }
        this.input.as_mut().receive().finish(proof);
        let resident = this.input.retainer().residency();
        this.mux.as_mut().finalized(resident);
        this.mux.finish(proof);
    }
}

unsafe fn drive_socket<'d, const ID: u8, H, B, A, M, Q, U: udp::Protocol>(
    mut endpoint: pin::Pin<&mut Host<'d, ID, H, B, A, M, Q, U>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: buffer::Residency + buffer::raw::Source,
    Host<'d, ID, H, B, A, M, Q, U>: Schedule<'d, Context = Quantum>,
    for<'h, 'peer> pin::Pin<&'h mut H>:
        events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
{
    let now = driver.driver_ref().clock().now();
    if !endpoint
        .as_ref()
        .project_ref()
        .input
        .sender()
        .is_accepting()
    {
        endpoint.as_mut().retire(turn.maint(), now);
        endpoint
            .as_mut()
            .drive_native(now, turn.app(), driver.context());
        endpoint.project().input.receive().retry_stop(&mut *driver);
        return;
    }
    for step in endpoint.as_mut().project().input.steps(turn.app()) {
        let result = match step {
            Step::Application => {
                endpoint
                    .as_mut()
                    .drive_native(now, turn.app(), driver.context());
                Ok(())
            }
            Step::Receive => {
                // SAFETY: this installed root retains the exact socket through finish.
                unsafe {
                    endpoint
                        .as_mut()
                        .project()
                        .input
                        .arm(turn.app(), &mut *driver)
                }
            }
            Step::Send => loop {
                let mut this = endpoint.as_mut().project();
                // SAFETY: every submitted payload remains owned until completion or finish.
                match unsafe { this.input.as_mut().send(turn.app(), &mut *driver) } {
                    Ok(Some(sent)) => {
                        let mux = this.mux.project();
                        if let Some(observer) = H::observer(mux.handler, handler::Interest::Flight)
                        {
                            observer.observe(SocketEvent::Transferred(
                                mux.state.domain(),
                                sent.queued(),
                                sent.flight(),
                            ));
                        }
                    }
                    Ok(None) => break Ok(()),
                    Err(error) => break Err(error),
                }
            },
        };
        if let Err(error) = result {
            let this = endpoint.project();
            this.transport
                .packet(this.mux, Err(ReceiveError::Submit(error)), this.input, now);
            return;
        }
    }
}
