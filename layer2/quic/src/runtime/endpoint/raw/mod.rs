use crate::wire::packet::long::retry;
use o3::buffer;
use o3::buffer::Residency;
use reactor::buffers::Entry;
use std::{marker::PhantomData, ops::ControlFlow, pin};

use core::driver;
use core::io::{self, datagram::ReceiveError, event::Selected};
use core::{control as app, executor};
use dope::core;
use dope::manifold::network::datagram::Step;
use driver::route::{self, Tag as _};
use driver::schedule;
use endpoint::Schedule as _;

use crate::conn::id;
use crate::runtime::endpoint;
use crate::runtime::endpoint::control;
use crate::runtime::endpoint::owner;
use crate::runtime::endpoint::reactor;
use crate::runtime::mux::{handler, protocol};
use crate::runtime::receive::Storage;
use handler::hook::{
    set::Dispatch,
    wire::{cert, packet::Mode},
};

/// # Safety
/// `View` retains the exact installed handler within its exclusive pinned borrow.
pub unsafe trait Control<'d, const ID: u8, B: crate::stream::Recv = Vec<u8>>:
    handler::Handler<'d, ID, B, id::Driver<'d>>
{
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

impl<'d, const ID: u8, H, B, A, M, Q: Residency + buffer::raw::Source> executor::raw::Layout<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: crate::stream::Recv,
    M: owner::Binding<'d, ID>,
{
    type Scope = PhantomData<route::KeyTag<ID>>;
    type ParkPlan = ();
}

impl<'d, const ID: u8, H, B, A, M, Q: Residency + buffer::raw::Source>
    endpoint::Endpoint<'d, ID, H, B, A, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>> + cert::Sink<ID, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    reactor::Engine<'d, H, ID, B, A, M::Mode, Q>: endpoint::Schedule<'d, ID, Q>,
    <H::Events as Dispatch<'d, H, ID, B, id::Driver<'d>>>::Packet:
        Mode<'d, H, ID, B, id::Driver<'d>, Output = ()>,
{
    unsafe fn drive_socket(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) {
        let now = driver.driver_ref().clock().now();
        let mut this = self.project();
        if !this.socket.is_accepting() {
            while let Some(done) = this.socket.as_mut().retire(turn.maint(), now) {
                this.engine.as_mut().settle(done);
            }
            this.engine
                .drive(this.socket.as_mut(), now, turn.app(), driver.context());
            this.socket.retry_stop(&mut *driver);
            return;
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    this.engine
                        .as_mut()
                        .drive(this.socket.as_mut(), now, turn.app(), driver.context());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: this installed root retains its exact socket through finish.
                    unsafe { this.socket.as_mut().arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    // SAFETY: this root retains every submitted payload through completion or finish.
                    match unsafe { this.socket.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(sent)) => this.engine.as_mut().transferred(sent),
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                this.engine
                    .packet(Err(ReceiveError::Submit(error)), this.socket, now);
                return;
            }
        }
    }
}

// SAFETY: every operation retains the same structurally pinned socket, engine and route.
unsafe impl<'d, const ID: u8, H, B, A, M, Q: Residency + buffer::raw::Source> executor::raw::App<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>> + cert::Sink<ID, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    reactor::Engine<'d, H, ID, B, A, M::Mode, Q>: endpoint::Schedule<'d, ID, Q>,
    <H::Events as Dispatch<'d, H, ID, B, id::Driver<'d>>>::Packet:
        Mode<'d, H, ID, B, id::Driver<'d>, Output = ()>,
{
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<ID>>();
    const WAKE_ROUTES: driver::settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: both passes retain this exact installed root and the same turn.
        unsafe {
            owner
                .as_mut()
                .drive_socket(turn.reborrow(), &mut *driver)
        };
        let now = driver.driver_ref().clock().now().into_raw();
        let started = {
            let host = owner.as_mut().project().engine.project();
            host.rotation
                .maintain_at(now, &mut protocol::Io::new(host.mux))
                .started()
        };
        if started != 0 {
            // SAFETY: CID maintenance leaves the same socket and storage pinned.
            unsafe { owner.drive_socket(turn, &mut *driver) };
        }
    }

    fn shutdown(
        owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) {
        let mut this = owner.project();
        let now = driver.driver_ref().clock().now();
        this.socket.as_mut().stop(&mut *driver);
        let host = this.engine.as_mut().project();
        host.io.stop(host.mux, host.rotation);
        while let Some(done) = this.socket.as_mut().retire(turn.maint(), now) {
            this.engine.as_mut().settle(done);
        }
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        let socket = this
            .socket
            .progress(&view.regions().0, state.as_deref_mut());
        let engine = this.engine.progress(
            view.clock(),
            if socket.is_continue() { state } else { None },
        );
        socket?;
        engine
    }

    fn install(owner: pin::Pin<&mut Self>, _: driver::life::Install<'_, 'd>) {
        owner.project().engine.mux_mut().opened();
    }

    unsafe fn activate<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        if target.route() != route::KeyTag::<ID>::ROUTE {
            return false;
        }
        owner.project().socket.resume();
        true
    }

    fn dispatch<'event>(
        owner: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<executor::raw::Dispatch<'event, 'd, Self::Scope>> {
        let now = driver.driver_ref().clock().now();
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                this.socket.as_mut().receive().data(member, &mut *driver)?
            }
            Selected::RecvEof(member) => this.socket.as_mut().receive().eof(member, &mut *driver)?,
            Selected::RecvCancelled(member) => this
                .socket
                .as_mut()
                .receive()
                .cancelled(member, &mut *driver)?,
            Selected::RecvExhausted(member) => this
                .socket
                .as_mut()
                .receive()
                .exhausted(member, &mut *driver)?,
            Selected::RecvStarved(member) => this
                .socket
                .as_mut()
                .receive()
                .starved(member, &mut *driver)?,
            Selected::RecvFailed(member) => {
                this.socket.as_mut().receive().failed(member, &mut *driver)?
            }
            Selected::SendOwned(member) => {
                if let Some(done) = this.socket.settle(member, now)? {
                    this.engine.settle(done);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        if let Some(packet) = received {
            this.engine.packet(packet, this.socket, now);
        }
        ControlFlow::Continue(())
    }

    fn finish(
        mut owner: pin::Pin<&mut Self>,
        _: driver::life::Install<'_, 'd>,
        proof: &mut driver::life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        use crate::runtime::{endpoint::udp, mux::manage};
        use udp::Storage as _;

        let mut this = owner.as_mut().project();
        let host = this.engine.as_mut().project();
        host.rotation.seal();
        if let Some(input) = endpoint::Udp::<'d, H, ID, B>::state::<ID>(&mut host.io.input) {
            input.clear();
        }
        manage::Shutdown::new(host.mux).finish(proof);
        if proof.is_forced() || !this.socket.is_empty() {
            for done in this.socket.as_mut().finish_sends(proof) {
                this.engine.as_mut().settle(done);
            }
        }
        this.socket.as_mut().finish_receive(proof);
        let residency = this.socket.residency();
        this.engine.as_mut().mux_mut().finalized(residency);
        manage::Shutdown::new(this.engine.mux_mut()).finish(proof);
    }
}

unsafe impl<'d, const ID: u8, H, B, A, M, Q: Residency + buffer::raw::Source> app::Control<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    endpoint::Endpoint<'d, ID, H, B, A, M, Q>: executor::raw::App<'d>,
{
    type View<'step>
        = control::Control<'step, 'd, ID, H, B, A, M, Q>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        control::Control::new(owner)
    }
}

// SAFETY: both variants retain their exact source extent and resident owner.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for endpoint::Payload<Q> {}

// SAFETY: admission consumes the original Retry suffix and allocation together.
unsafe impl<Q> buffer::raw::Convert<endpoint::Payload<Q>> for retry::Suffix {
    fn into(self) -> endpoint::Payload<Q> {
        endpoint::Payload::Retry(self)
    }
}

// SAFETY: the pending entry retains the exact stable source through shared access.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Entry<Q> {}

// SAFETY: the transparent entry's original packet, visible range, residency and
// lifetime move unchanged after admission succeeds.
unsafe impl<Q> buffer::raw::Convert<endpoint::Payload<Q>> for Entry<Q> {
    fn into(self) -> endpoint::Payload<Q> {
        endpoint::Payload::Pooled(self.packet)
    }
}
