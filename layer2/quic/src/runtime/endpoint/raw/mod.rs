use crate::wire::packet::long::retry;
use o3::buffer;
use o3::buffer::Residency;
use reactor::buffers::Entry;
use std::{ops::ControlFlow, pin};

use crate::runtime::mux::output::quantum::Quantum;
use core::driver;
use core::io::{self, datagram::ReceiveError, event::Selected};
use core::{control as app, executor};
use dope::core;
use dope::manifold::network::datagram::{Step, send};
use driver::route::{self, Tag as _};
use driver::schedule;
use endpoint::{Native, Schedule, Transport};

use crate::conn::id;
use crate::runtime::endpoint;
use crate::runtime::endpoint::control;
use crate::runtime::endpoint::owner;
use crate::runtime::endpoint::reactor;
use crate::runtime::mux::handler;
use crate::runtime::mux::router::routing::issuer;
use crate::runtime::mux::{auth, router};
use crate::runtime::receive::Storage;
use o3::mem::slot;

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

impl<'d, const ID: u8, H, B, T, A, M> executor::raw::Layout<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, T>
where
    B: crate::stream::Recv,
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    M: owner::Binding<'d, ID>,
{
    type Scope = T::Scope;
    type ParkPlan = ();
}

impl<'d, const ID: u8, H, B, A, M, Q>
    endpoint::Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Q: Residency + buffer::raw::Source,
    for<'h, 'peer> pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
            id::Handle<id::Driver<'d>, ID>,
            &'peer std::net::SocketAddr,
        >,
{
    unsafe fn drive_socket(
        mut self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl io::Report>,
    ) where
        Self: Schedule<'d, Context = Quantum>,
    {
        let now = driver.driver_ref().clock().now();
        if !self.as_ref().project_ref().input.is_accepting() {
            {
                let mut this = self.as_mut().project();
                while let Some((owner, outcome, done)) = this.input.as_mut().retire(turn.maint()) {
                    this.transport.settle(
                        this.mux.as_mut(),
                        send::Owner::Queued(owner),
                        outcome,
                        done,
                        now,
                    );
                }
            }
            self.as_mut()
                .drive_native(now, turn.app(), driver.context());
            self.project().input.retry_stop(&mut *driver);
            return;
        }
        for step in self.as_mut().project().input.steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    self.as_mut()
                        .drive_native(now, turn.app(), driver.context());
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: this installed root retains the exact socket through finish.
                    unsafe { self.as_mut().project().input.arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    let mut this = self.as_mut().project();
                    // SAFETY: every submitted payload remains owned until completion or finish.
                    match unsafe { this.input.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(sent)) => {
                            if H::SOCKET {
                                let mux = this.mux.project();
                                let domain = mux.state.domain();
                                H::transferred(mux.handler, domain, sent.queued(), sent.flight());
                            }
                        }
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                let this = self.project();
                this.transport
                    .packet(this.mux, Err(ReceiveError::Submit(error)), this.input, now);
                return;
            }
        }
    }
}

// SAFETY: the native input, router, and tail retain their exact pinned root until retirement.
unsafe impl<'d, const ID: u8, H, B, A, M, Q: Residency + buffer::raw::Source> executor::raw::App<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, Native<'d, ID, H, B, Q>>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: Schedule<'d, Context = Quantum>,
    for<'h, 'peer> std::pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
            id::Handle<id::Driver<'d>, ID>,
            &'peer std::net::SocketAddr,
        >,
{
    const ROUTES: driver::settings::Routes =
        driver::settings::Routes::singleton::<route::KeyTag<ID>>();
    const WAKE_ROUTES: driver::settings::Routes = <Self as Schedule<'d>>::ROUTES;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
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
                .maintain_rotation(&mut host.transport.rotation, now)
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
        this.input.as_mut().stop(&mut *driver);
        this.transport.stop(this.mux.as_mut());
        while let Some((owner, outcome, done)) = this.input.as_mut().retire(turn.maint()) {
            this.transport.settle(
                this.mux.as_mut(),
                send::Owner::Queued(owner),
                outcome,
                done,
                now,
            );
        }
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = owner.project_ref();
        let socket = this.input.progress(&view.regions().0, state.as_deref_mut());
        let state = owner.native_progress(
            view.clock(),
            if socket.is_continue() { state } else { None },
        );
        socket?;
        state
    }

    fn install(owner: pin::Pin<&mut Self>, _: driver::life::Install<'_, 'd>) {
        owner.project().mux.opened();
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
        owner.project().input.resume();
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
                this.input.as_mut().receive().data(member, &mut *driver)?
            }
            Selected::RecvEof(member) => this.input.as_mut().receive().eof(member, &mut *driver)?,
            Selected::RecvCancelled(member) => this
                .input
                .as_mut()
                .receive()
                .cancelled(member, &mut *driver)?,
            Selected::RecvExhausted(member) => this
                .input
                .as_mut()
                .receive()
                .exhausted(member, &mut *driver)?,
            Selected::RecvStarved(member) => this
                .input
                .as_mut()
                .receive()
                .starved(member, &mut *driver)?,
            Selected::RecvFailed(member) => {
                this.input.as_mut().receive().failed(member, &mut *driver)?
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
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        if let Some(packet) = received {
            this.transport.packet(this.mux, packet, this.input, now);
        }
        ControlFlow::Continue(())
    }

    fn finish(
        owner: pin::Pin<&mut Self>,
        _: driver::life::Install<'_, 'd>,
        proof: &mut driver::life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        this.transport.rotation.seal();
        this.mux.as_mut().finish_shutdown(proof);
        if proof.is_forced() || !this.input.is_empty() {
            let mut sends = this.input.as_mut().finish_sends(proof);
            let at = proof.clock().now();
            while let Some((owner, outcome, done)) = sends.next() {
                this.transport
                    .settle(this.mux.as_mut(), owner, outcome, done, at);
            }
        }
        this.input.as_mut().finish_receive(proof);
        let residency = this.input.residency();
        this.mux.as_mut().finalized(residency);
        this.mux.finish_shutdown(proof);
    }
}

// SAFETY: the private view retains this exact installed root and grants no replacement authority.
unsafe impl<'d, const ID: u8, H, B, T, A, M> app::Control<'d>
    for endpoint::Endpoint<'d, ID, H, B, A, M, T>
where
    T: Transport<'d, ID, Buffer = B>,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    M: owner::Binding<'d, ID>,
    Self: executor::raw::App<'d>,
{
    type View<'step>
        = control::Control<'step, 'd, ID, H, B, A, M, T>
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

// SAFETY: every variant retains its exact source extent and resident owner.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for endpoint::Payload<Q> {}

// SAFETY: admission consumes the original Retry suffix and allocation together.
unsafe impl<Q> o3::mem::raw::Convert<endpoint::Payload<Q>> for retry::Suffix {
    fn into(self) -> endpoint::Payload<Q> {
        endpoint::Payload::Retry(self)
    }
}

// SAFETY: the pending entry retains the exact stable source through shared access.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Entry<Q> {}

// SAFETY: the transparent entry's original packet, visible range, residency and
// lifetime move unchanged after admission succeeds.
unsafe impl<Q> o3::mem::raw::Convert<endpoint::Payload<Q>> for Entry<Q> {
    fn into(self) -> endpoint::Payload<Q> {
        endpoint::Payload::Pooled(self.packet)
    }
}

// SAFETY: the Vec's source extent and resident allocation move unchanged after admission.
unsafe impl<Q> o3::mem::raw::Convert<endpoint::Payload<Q>> for Vec<u8> {
    fn into(self) -> endpoint::Payload<Q> {
        endpoint::Payload::Owned(self)
    }
}

impl<'d, const ID: u8, H, B, Q> Native<'d, ID, H, B, Q>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: Storage<'d>,
    Q: Residency + buffer::raw::Source,
{
    pub(super) fn settle<M>(
        &mut self,
        mut mux: pin::Pin<&mut router::Router<'d, H, ID, B, M>>,
        owner: send::Owner<'d, route::KeyTag<ID>>,
        outcome: send::Outcome,
        done: slot::Occupied<'_, send::Payload<endpoint::Payload<Q>>>,
        now: schedule::clock::Moment<'d>,
    ) where
        M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
        for<'h, 'peer> pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
                id::Handle<id::Driver<'d>, ID>,
                &'peer std::net::SocketAddr,
            >,
    {
        let failed = matches!(&outcome, send::Outcome::Submit(error)
            if error.cause() == driver::result::SubmitCause::IdentityExhausted);
        let gso_failed = matches!(&outcome, send::Outcome::GsoFailed(_));
        if H::SOCKET {
            let domain = mux.as_ref().get_ref().domain();
            let handler = mux.as_mut().handler_mut();
            match owner {
                send::Owner::Queued(owner) => H::settled_queued(
                    handler,
                    domain,
                    owner,
                    done.destination,
                    &outcome,
                    done.as_ref(),
                    now,
                ),
                send::Owner::Flight(owner) => H::settled_flight(
                    handler,
                    domain,
                    owner,
                    done.destination,
                    &outcome,
                    done.as_ref(),
                    now,
                ),
            }
        }
        'reclaim: {
            let value: &endpoint::Payload<Q> = std::borrow::Borrow::borrow(&done.value);
            let mut packet = match value {
                endpoint::Payload::Owned(bytes) => {
                    // SAFETY: read the active owner while this loan is valid; the next
                    // infallible transition disarms its old destructor before any observation.
                    let bytes = unsafe { std::ptr::read(bytes) };
                    let _ = done.into_uninit();
                    bytes
                }
                endpoint::Payload::Retry(suffix) => {
                    // SAFETY: read the active owner before ending this loan; no observer
                    // or fallible operation can run before its old destructor is disarmed.
                    let suffix = unsafe { std::ptr::read(suffix) };
                    let _ = done.into_uninit();
                    suffix.into_storage()
                }
                endpoint::Payload::Pooled(_) => {
                    drop(done);
                    break 'reclaim;
                }
            };
            let state = mux.as_mut().project().state;
            if gso_failed {
                let domain = state.domain();
                for (position, generation, path) in crate::runtime::raw::participants(&mut packet) {
                    state.reject_gso(domain.handle(position, generation), path);
                }
            }
            state.outgoing.cache.recycle(packet);
        }
        if failed && !mux.state.lifecycle.shutting_down {
            self.stop(mux);
        }
    }
}

impl<const ID: u8, R: crate::runtime::receive::Policy> endpoint::Plan<ID, R> {
    pub(super) fn open<'d, 'g: 'd, H, M, Q>(
        self,
        source: dope::manifold::network::datagram::Source<'g>,
        driver: &mut driver::Local<'d>,
        route: <M::Mode as auth::Mode<'d, ID>>::LocalRoute,
        server: Option<<M::Mode as auth::Mode<'d, ID>>::Server>,
    ) -> Result<owner::Socket<'d, ID, H, R::Buffer<'d>, M, Q>, endpoint::BindError>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        M: owner::Binding<'d, ID>,
        M::Mode: auth::Mode<'d, ID, Random = <id::Driver<'d> as issuer::Binding>::Authority>,
        Q: Residency + buffer::raw::Source,
    {
        let Self {
            config, datagram, ..
        } = self;
        let (state, retry) =
            router::State::<'d, M::Mode, H::Connection, ID, R::Buffer<'d>>::try_new(
                config.capacity(),
                driver,
                route,
                server.as_ref(),
            )
            .map_err(endpoint::BindError::Mux)?;
        let rotation;
        Ok(owner::Socket {
            state,
            server,
            retry,
            datagram: {
                let datagram = datagram
                    .prepare(driver)
                    .map_err(endpoint::BindError::Datagram)?;
                let now = driver.driver_ref().clock().now().into_raw();
                rotation = config.cid_rotation().schedule_at(now);
                datagram
                    .open(source, driver)
                    .map_err(endpoint::BindError::Datagram)?
            },
            rotation,
            packet: config.packet(),
        })
    }
}
