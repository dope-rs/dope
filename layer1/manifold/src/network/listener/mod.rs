use crate::{
    app::{env, receive},
    network::{
        conn::{
            Stated,
            egress::{self, credit, exec, metadata, reserve::error, storage::Storage},
            pool::{self, recv::storage, send},
            setup::Native as _,
            slot::types::Access as _,
        },
        listener::{runtime::accept::Accept, writer::memory},
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life, result,
        route::{self, Identity},
        schedule::{
            self,
            ready::{
                self,
                wake::{self, store, stream},
            },
        },
    },
    executor::{self, drive, root, session},
    io::{
        event::net::accept,
        socket::{self, msg},
    },
};
use dope_net::Transport;
use dope_runtime::random;
use egress::IOV_CAP;
use o3::{
    base::{Either, cell::region},
    buffer::write,
    depot::{
        arena::{linked::row, pool::recycle},
        capacity,
    },
    mem::slot,
};
use runtime::{Dispatch, Owner, accept::Admission, control};
use std::{
    cell::Cell, convert::Infallible, marker::PhantomData, ops::ControlFlow, pin, task::Poll,
};

pub mod config;

pub mod conn;
pub mod handler;
pub mod native;
mod runtime;
mod sealed;
pub mod topology;
pub(in crate::network) mod writer;

use handler::{Application, events::Select};
use topology::Spec;

pub(crate) use runtime::accept::capture::Limits;

type Socket<E> = <<E as env::Spec>::Transport as Transport>::Prepared;
type Send<'w, 'd, ID, A> = <<A as Application<'w, 'd, ID>>::Activity as Select<A>>::Send;
type Local<E> = <Socket<E> as socket::Prepared>::Local;
type Id<'w, 'd, P> = <P as Spec<'w, 'd>>::Id;
type App<'w, 'd, P> = <P as Spec<'w, 'd>>::App;
type Wire<'w, 'd, P> = <App<'w, 'd, P> as Application<'w, 'd, Id<'w, 'd, P>>>::Wire;
type Native<'w, 'd, P> = <App<'w, 'd, P> as Application<'w, 'd, Id<'w, 'd, P>>>::Native;
type Input<'w, 'd, P> = <App<'w, 'd, P> as Application<'w, 'd, Id<'w, 'd, P>>>::Input;
type Output<'w, 'd, P> = <App<'w, 'd, P> as Application<'w, 'd, Id<'w, 'd, P>>>::Egress;
type Path<ID> = ((<ID as Identity>::Path, ()), ((),));
type Inline = write::Retained<{ memory::WRITE_BUF_CAP }>;
type Frame = (Inline, msg::Storage<IOV_CAP>);
type DirectHome<'d, ID, B, K> = recycle::Home<'d, Path<ID>, Frame, (B, K)>;
type Home<'d, ID, B, K> =
    Either<recycle::Ticket<'d, Path<ID>, Frame, (B, K)>, DirectHome<'d, ID, B, K>>;
type Tag<ID> = (Path<ID>, ());
type HeaderId<'d, ID> = region::Identity<'d, 0, (Tag<ID>, ())>;
type Field<'d, ID> = (region::Value<HeaderId<'d, ID>, Inline>, ());
type Prefix<'d, ID, S = recycle::Staged> = recycle::Home<'d, Tag<ID>, (), Field<'d, ID>, S>;
type Payload<'d, ID, B, K> = row::Item<Prefix<'d, ID>, B, K>;
type OutputRow<'w, 'd, ID, A> = Payload<
    'd,
    ID,
    <A as Application<'w, 'd, ID>>::Egress,
    <A as Application<'w, 'd, ID>>::EgressTag,
>;
type Body<'a, B, K> = slot::Occupied<'a, (B, K)>;
type Reserve<M> = <M as exec::Mode>::Reserve<{ memory::WRITE_BUF_CAP }>;
type Connection<'w, 'd, ID, A> =
    <<A as Application<'w, 'd, ID>>::Native as native::Policy>::Connection<'d>;

type Connections<'w, 'd, ID, A> = pool::Connections<
    'w,
    'd,
    ID,
    <A as handler::Application<'w, 'd, ID>>::Wire,
    Record<'w, 'd, A, ID>,
    <A as handler::Application<'w, 'd, ID>>::Input,
    OutputRow<'w, 'd, ID, A>,
    (),
    { IOV_CAP },
    Reserve<<A as handler::Application<'w, 'd, ID>>::EgressMode>,
    conn::Control<
        'd,
        ID,
        <A as handler::Application<'w, 'd, ID>>::Egress,
        <A as handler::Application<'w, 'd, ID>>::EgressTag,
    >,
    (),
    Connection<'w, 'd, ID, A>,
>;

type Write<'w, 'd, ID, A> = conn::Bundle<
    'd,
    ID,
    <A as Application<'w, 'd, ID>>::Wire,
    <A as Application<'w, 'd, ID>>::Egress,
    <A as Application<'w, 'd, ID>>::EgressTag,
    <A as Application<'w, 'd, ID>>::EgressMode,
    Connection<'w, 'd, ID, A>,
>;
type Context<'a, 'w, 'd, ID, A> = conn::Ctx<'a, 'w, 'd, Write<'w, 'd, ID, A>>;

type Record<'w, 'd, A, ID> = (
    <A as handler::Application<'w, 'd, ID>>::Conn,
    Option<Admission<'d, ID>>,
);

type Resident<'a, 'w, 'd, ID, A> = crate::network::Slot<
    'a,
    'w,
    'd,
    ID,
    <A as handler::Application<'w, 'd, ID>>::Wire,
    Record<'w, 'd, A, ID>,
    <A as handler::Application<'w, 'd, ID>>::Input,
    Connection<'w, 'd, ID, A>,
>;
type Receive<'a, 'w, 'd, ID, A> = crate::network::Receive<
    'a,
    'd,
    ID,
    <A as handler::Application<'w, 'd, ID>>::Wire,
    <A as handler::Application<'w, 'd, ID>>::Input,
>;
type Selected<'a, 'w, 'd, ID, A> = (Resident<'a, 'w, 'd, ID, A>, Receive<'a, 'w, 'd, ID, A>);

type Egress<'w, 'd, ID, A> = Storage<
    'd,
    ID,
    OutputRow<'w, 'd, ID, A>,
    (),
    IOV_CAP,
    Reserve<<A as handler::Application<'w, 'd, ID>>::EgressMode>,
    conn::Control<
        'd,
        ID,
        <A as handler::Application<'w, 'd, ID>>::Egress,
        <A as handler::Application<'w, 'd, ID>>::EgressTag,
    >,
>;

type Queue<'a, 'd, ID, B, K, M> =
    metadata::Queue<'a, 'd, Payload<'d, ID, B, K>, (), credit::Ready<'d>, Reserve<M>>;

const HASH_NAMESPACE: random::Namespace = random::Namespace::new(*b"\0\0accept");
pub enum Domain {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcceptError {
    Submit(result::SubmitError),
    Completion(accept::Failure),
    Poll(dope_core::Errno),
    Stream(stream::Error),
    Ready(ready::Capacity),
    IdentityExhausted,
}

impl Domain {
    pub const DEFAULT: random::Domain = HASH_NAMESPACE.fixed();

    pub fn for_listener(id: u8) -> random::Domain {
        HASH_NAMESPACE.instance(u64::from(id))
    }
}

#[pin_project::pin_project(!Unpin, project = Fields)]
pub struct Listener<'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> {
    owner: Owner<'w, 'd, P::Id, P::App>,
    #[pin]
    app: P::App,
    receive_authority:
        <Input<'w, 'd, P> as receive::Resources>::Authority<'d, <P::Id as Identity>::Path>,
    #[pin]
    accept: Accept<'watch, 'd, P::Id, Native<'w, 'd, P>, P::Capture>,
    bound_addr: Local<P::Env>,
    schedule: runtime::Schedule,
}

// SAFETY: Listener owns accept, ingress, send, and deadline phases through finish.
impl<'w, 'd: 'w, P: Spec<'w, 'd>> executor::raw::Layout<'d> for Listener<'_, 'w, 'd, P> {
    type Scope = PhantomData<P::Id>;
    type ParkPlan = ();
}

impl<'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> Listener<'watch, 'w, 'd, P> {
    pub(crate) fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let fields = self.project();
        let (slab, egress, mut call) = Dispatch::parts(fields, turn);
        if let Err(((resident, recv), cause)) = storage::flush(
            slab,
            call.writer.flights,
            call.runtime,
            turn.reborrow(),
            driver,
        ) {
            let (output, queue) = egress.lanes.bind_mut(recv.rearm.key());
            output.fail(conn::Failure::Submit(cause));
            let _ = sealed::finish::<false, P::Id, P::App>(
                resident,
                recv,
                (true, false),
                &mut call,
                output,
                queue,
                driver,
            );
        }
    }

    pub const fn local_addr(&self) -> Local<P::Env> {
        self.bound_addr
    }

    pub const fn watch(&self) -> &'watch Watch<'d> {
        self.accept.watch
    }

    pub fn handler(&self) -> &P::App {
        &self.app
    }

    pub fn capacity(&self) -> capacity::Count {
        self.owner.pool.slab.capacity().count()
    }

    pub fn len(&self) -> capacity::Count {
        self.owner.pool.slab.len()
    }

    /// Stops new accepts; the descriptor retires after native accept completion.
    /// Existing slots enter close-after in bounded steps and retain application gates.
    pub fn seal(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        if this.schedule.is_open() {
            this.schedule.seal();
            P::App::seal(this.app);
            this.accept.stop_accept(driver);
        }
    }

    pub fn id(&self, target: route::Target<'d, P::Id>) -> Option<conn::Id<'d, P::Id>> {
        let (source, _) = self.owner.pool.slab.get(target.parts())?;
        Some(conn::Id::from_key(source.fields().key))
    }

    pub fn mark_send(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        id: conn::Id<'d, P::Id>,
        load: egress::NonEmpty<Output<'w, 'd, P>>,
    ) -> Result<(), send::Rejected<Output<'w, 'd, P>>>
    where
        P::App: Application<'w, 'd, P::Id, EgressTag = ()>,
    {
        let pool = &self.owner.pool;
        let key = id.key();
        match pool.slab.get(key.parts()) {
            Some((source, _)) if !source.send_status().is_closed() => {}
            _ => return Err(send::Rejected::ConnectionUnavailable(load)),
        }
        let queue = pool.egress.lanes.queue(key);
        let geometry = load.geometry();
        let taken = match queue.try_one(region, geometry) {
            Ok(taken) => taken,
            Err(cause) => {
                return Err(send::Rejected::Egress(error::Capacity { load, cause }));
            }
        };
        let body = row::Item::new(load.into_inner(), ());
        taken.commit(region, body, (), geometry);
        pool.pending.bound(key).wake();
        Ok(())
    }

    pub fn close(&self, id: conn::Id<'d, P::Id>, cause: Stated) {
        let pool = &self.owner.pool;
        let key = id.key();
        if let Some((source, _)) = pool.slab.get(key.parts()) {
            source.fields().engine.close(cause.into());
            pool.pending.bound(key).wake();
        }
    }
}

type Observed<T, X> = Result<(T, Option<session::Shutdown>), session::Error<Infallible, X>>;
type DriveResult<T> = Result<ControlFlow<AcceptError, T>, drive::Error>;

pub struct Watch<'d> {
    error: Cell<Option<AcceptError>>,
    wake: store::Slot<'d>,
}

#[must_use]
pub struct Wait<'a, 'd>(&'a Watch<'d>);

#[derive(Debug)]
pub enum ExecutionError {
    Accept {
        cause: AcceptError,
        drive: Option<drive::Error>,
    },
    Drive(drive::Error),
}

impl Default for Watch<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'d> Watch<'d> {
    pub const fn new() -> Self {
        Self {
            error: Cell::new(None),
            wake: store::Slot::empty(),
        }
    }

    pub fn split(&mut self) -> (&Self, Wait<'_, 'd>) {
        let watch: &Self = self;
        (watch, Wait(watch))
    }

    fn record(&self, cause: AcceptError) {
        if self.error.get().is_none() {
            self.error.set(Some(cause));
            self.wake.wake_once();
        }
    }

    pub fn error(&self) -> Option<AcceptError> {
        self.error.get()
    }

    pub fn finish<T, X>(
        &self,
        result: Observed<DriveResult<T>, X>,
    ) -> Observed<Result<T, ExecutionError>, X> {
        let (output, shutdown) = result?;
        let output = match (self.error(), output) {
            (Some(cause), Err(drive)) => Err(ExecutionError::Accept {
                cause,
                drive: Some(drive),
            }),
            (Some(cause), Ok(_)) | (None, Ok(ControlFlow::Break(cause))) => {
                Err(ExecutionError::Accept { cause, drive: None })
            }
            (None, Ok(ControlFlow::Continue(output))) => Ok(output),
            (None, Err(drive)) => Err(ExecutionError::Drive(drive)),
        };
        Ok((output, shutdown))
    }
}

impl<'a, 'd> Wait<'a, 'd> {
    pub fn poll(&mut self, wake: wake::Address<'d>) -> Poll<AcceptError> {
        match self.0.error() {
            Some(cause) => Poll::Ready(cause),
            None => {
                self.0.wake.set(wake);
                Poll::Pending
            }
        }
    }
}

impl<'d> root::Root<'d> for Wait<'_, 'd> {
    type Output = AcceptError;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, target, _, _) = context.into_parts();
        root.get_mut().poll(wake::Address::from(target))
    }
}

impl Drop for Wait<'_, '_> {
    fn drop(&mut self) {
        self.0.wake.clear();
    }
}

use crate::network::{wire, wire::domain};
#[repr(transparent)]
pub struct Control<'step, 'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> {
    pub(in crate::network::listener) inner: pin::Pin<&'step mut Listener<'watch, 'w, 'd, P>>,
}

impl<'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> Control<'_, 'watch, 'w, 'd, P> {
    pub fn local_addr(&self) -> Local<P::Env> {
        self.inner.local_addr()
    }

    pub fn seal(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        self.inner.as_mut().seal(driver);
    }

    pub fn shutdown(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let fields = self.inner.as_mut().project();
        fields.schedule.shutdown();
        fields.accept.stop_accept(driver);
        control::sweep::<false, _>(self.inner.as_mut(), turn, driver);
    }

    pub fn watch(&self) -> &'watch Watch<'d> {
        self.inner.watch()
    }

    pub fn reconfigure(
        &mut self,
        config: <<Wire<'w,'d,P> as wire::Spec>::Runtime<'w, 'd, P::Id> as domain::Reconfigure>::Config,
    ) where
        <Wire<'w, 'd, P> as wire::Spec>::Runtime<'w, 'd, P::Id>: domain::Reconfigure,
    {
        let this = self.inner.as_mut().project();
        domain::Reconfigure::reconfigure(&mut this.owner.pool.runtime, config);
    }

    pub fn handler_mut(&mut self) -> <P::App as handler::Control<'d, P::Id>>::View<'_>
    where
        P::App: handler::Control<'d, P::Id>,
    {
        handler::Control::<'d, P::Id>::root(self.inner.as_mut().project().app)
    }

    pub fn close_after(&mut self, id: conn::Id<'d, P::Id>, cause: Stated) {
        let this = self.inner.as_mut().project();
        if let Some(((native, (_, fields)), _)) =
            this.owner.pool.slab.access().get(id.key().parts())
        {
            fields.close_after(cause.into());
            native.wake_target().wake();
        }
    }

    pub fn len(&self) -> capacity::Count {
        self.inner.len()
    }

    pub fn conn_mut(
        &mut self,
        id: conn::Id<'d, P::Id>,
    ) -> Option<&mut <P::App as Application<'w, 'd, P::Id>>::Conn> {
        let this = self.inner.as_mut().project();
        let (_, (conn, _)) = this.owner.pool.slab.access().get(id.key().parts())?;
        Some(conn)
    }

    pub fn wake(&mut self, id: conn::Id<'d, P::Id>) {
        let this = self.inner.as_mut().project();
        let Some(((native, _), _)) = this.owner.pool.slab.access().get(id.key().parts()) else {
            return;
        };
        native.wake_target().wake();
    }

    pub fn close(&self, id: conn::Id<'d, P::Id>, cause: Stated) {
        self.inner.as_ref().get_ref().close(id, cause);
    }
}
