use crate::{
    conn::{id, wire::ingress::events},
    runtime::{
        endpoint::{Endpoint, Native, Schedule, owner, udp},
        mux::{handler, output::quantum::Quantum},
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
    io::event::{Dispatch, Selected},
};
use dope::manifold::network::datagram::{send, socket::Complete as _};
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
> executor::raw::App<'d> for Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q, U>>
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
        unsafe { owner.as_mut().drive_socket(turn.reborrow(), &mut *driver) };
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
            unsafe { owner.drive_socket(turn, &mut *driver) };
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
        let received = match event.select() {
            Selected::RecvData(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvEof(member) => {
                member.complete::<true>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvCancelled(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvStarved(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvFailed(member) => {
                member.complete::<false>(this.input.as_mut().receive(), &mut *driver)?
            }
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
            while let Some((owner, outcome, done)) = sends.next() {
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
