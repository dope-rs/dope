use crate::{
    app::{env, receive},
    network::{
        conn::{
            Stated,
            egress::{self, credit, exec, metadata, reserve::error, storage::Storage},
            pool::{self, recv::storage, send},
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
    io::{event::net::accept, socket},
};
use dope_net::{
    Transport,
    link::egress::{data, lane},
};
use dope_runtime::random;
use egress::IOV_CAP;
use o3::{
    base::{Either, cell::region},
    depot::capacity,
    mem::slot,
};
use runtime::{Dispatch, Owner};
use std::{
    cell::Cell, convert::Infallible, marker::PhantomData, mem::MaybeUninit, ops::ControlFlow, pin,
    task::Poll,
};

pub use runtime::install::Install;
pub use runtime::prepared::Prepared;

pub mod config;

pub mod conn;
pub mod handler;
pub mod native;
pub mod raw;
mod runtime;
pub mod topology;
mod writer;

use handler::{Application, events::Select};
use runtime::accept::capture::Capture;

pub(crate) use runtime::accept::capture::Limits;

type Socket<E> = <<E as env::Spec>::Transport as Transport>::Prepared;
type Send<'w, 'd, ID, A> = <<A as Application<'w, 'd, ID>>::Activity as Select<A>>::Send;
type Local<E> = <Socket<E> as socket::Prepared>::Local;
type Captured<'w, 'd, ID, A, E> =
    <<A as Application<'w, 'd, ID>>::Peer as handler::For<Socket<E>>>::Capture;
type Payload<B> = Either<raw::Owned, B>;
type Body<'a, B, K> = slot::Occupied<'a, (B, MaybeUninit<K>)>;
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
    Payload<<A as handler::Application<'w, 'd, ID>>::Egress>,
    <A as handler::Application<'w, 'd, ID>>::EgressTag,
    { IOV_CAP },
    Reserve<<A as handler::Application<'w, 'd, ID>>::EgressMode>,
    conn::Control<
        'd,
        <A as handler::Application<'w, 'd, ID>>::Egress,
        <A as handler::Application<'w, 'd, ID>>::EgressTag,
    >,
    (),
    Connection<'w, 'd, ID, A>,
>;

type Context<'a, 'w, 'd, ID, A> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<
        'd,
        ID,
        <A as handler::Application<'w, 'd, ID>>::Wire,
        <A as handler::Application<'w, 'd, ID>>::Egress,
        <A as handler::Application<'w, 'd, ID>>::EgressTag,
        <A as handler::Application<'w, 'd, ID>>::EgressMode,
        Connection<'w, 'd, ID, A>,
    >,
>;

type Record<'w, 'd, A, ID> = conn::State<'d, ID, <A as handler::Application<'w, 'd, ID>>::Conn>;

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
    Payload<<A as handler::Application<'w, 'd, ID>>::Egress>,
    <A as handler::Application<'w, 'd, ID>>::EgressTag,
    IOV_CAP,
    Reserve<<A as handler::Application<'w, 'd, ID>>::EgressMode>,
    conn::Control<
        'd,
        <A as handler::Application<'w, 'd, ID>>::Egress,
        <A as handler::Application<'w, 'd, ID>>::EgressTag,
    >,
>;

type Queue<'a, 'd, B, K, M> = metadata::Queue<
    'a,
    'd,
    Payload<B>,
    K,
    credit::Ready<'d>,
    Reserve<M>,
    <Payload<B> as data::raw::Payload<'d>>::Position,
>;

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
pub struct Listener<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<Socket<E>>,
{
    owner: Owner<'w, 'd, ID, A>,
    #[pin]
    pub(crate) app: A,
    receive_authority: <A::Input as receive::Resources>::Authority<'d, ID::Path>,
    #[pin]
    accept: Accept<'watch, 'd, ID, A::Native, Captured<'w, 'd, ID, A, E>>,
    bound_addr: Local<E>,
    schedule: runtime::Schedule,
    env: crate::Family<(E, ID)>,
}

// SAFETY: Listener owns accept, ingress, send, and deadline phases through finish.
impl<'w, 'd, ID: Identity, A, E> executor::raw::Layout<'d> for Listener<'_, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<Socket<E>>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

impl<'watch, 'w, 'd, ID: Identity, A, E> Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<Socket<E>>,
{
    pub(crate) fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let fields = self.project();
        let (slab, egress, mut call) = Dispatch::parts(fields, turn);
        if let Err(((resident, recv), cause)) = storage::raw::flush(
            slab,
            call.writer.flights,
            call.runtime,
            turn.reborrow(),
            driver,
        ) {
            let (output, queue) = egress.lanes.bind_mut(recv.rearm.key());
            output.fail(conn::Failure::Submit(cause));
            let _ = raw::finish::<false, ID, A>(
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

    pub const fn local_addr(&self) -> Local<E> {
        self.bound_addr
    }

    pub const fn watch(&self) -> &'watch Watch<'d> {
        self.accept.watch
    }

    pub fn handler(&self) -> &A {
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
            A::seal(this.app);
            this.accept.stop_accept(driver);
        }
    }

    pub fn id(&self, target: route::Target<'d, ID>) -> Option<conn::Id<'d, ID>> {
        let key = pool::Key::from_target(target);
        self.owner
            .pool
            .slab
            .contains(key.parts())
            .then_some(conn::Id::from_key(key))
    }

    pub fn mark_send(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        id: conn::Id<'d, ID>,
        load: egress::NonEmpty<A::Egress>,
    ) -> Result<(), send::Rejected<A::Egress>>
    where
        A: handler::Application<'w, 'd, ID, EgressTag = ()>,
    {
        let pool = &self.owner.pool;
        let key = id.key();
        match pool.slab.get(key.parts()) {
            Some(conn) if !conn.send_status().is_closed() => {}
            _ => return Err(send::Rejected::ConnectionUnavailable(load)),
        }
        let queue = metadata::Queue {
            pool: &pool.egress.lanes.pool,
            lane: lane::Lane::from_slot(key.lane()),
        };
        let geometry = load.geometry();
        let taken = match queue.try_one(region, geometry) {
            Ok(taken) => taken,
            Err(cause) => {
                return Err(send::Rejected::Egress(error::Capacity { load, cause }));
            }
        };
        let body = Either::Right(load.into_inner());
        queue.commit(region, taken, body, (), geometry);
        pool.pending.bound(key).wake();
        Ok(())
    }

    pub fn close(&self, id: conn::Id<'d, ID>, cause: Stated) {
        let pool = &self.owner.pool;
        let key = id.key();
        if let Some(conn) = pool.slab.get(key.parts()) {
            conn.io().close(cause.into());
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
    pub fn poll(&mut self, wake: wake::Waker<'d>) -> Poll<AcceptError> {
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
        root.get_mut().poll(wake::Waker::from(target))
    }
}

impl Drop for Wait<'_, '_> {
    fn drop(&mut self) {
        self.0.wake.clear();
    }
}

use crate::network::{wire, wire::domain};
#[repr(transparent)]
pub struct Control<'step, 'watch, 'w, 'd: 'w, ID: Identity, A, E>
where
    'd: 'step,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<Socket<E>>,
{
    pub(in crate::network::listener) inner: pin::Pin<&'step mut Listener<'watch, 'w, 'd, ID, A, E>>,
}

impl<'watch, 'w, 'd, ID: Identity, A, E> Control<'_, 'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<Socket<E>>,
{
    pub fn watch(&self) -> &'watch Watch<'d> {
        self.inner.watch()
    }

    pub fn reconfigure(
        &mut self,
        config: <<A::Wire as wire::Spec>::Runtime<'w, 'd, ID> as domain::Reconfigure>::Config,
    ) where
        <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>: domain::Reconfigure,
    {
        let this = self.inner.as_mut().project();
        domain::Reconfigure::reconfigure(&mut this.owner.pool.runtime, config);
    }

    pub fn handler_mut(&mut self) -> <A as raw::Control<'d, ID>>::View<'_>
    where
        A: raw::Control<'d, ID>,
    {
        raw::view(self)
    }

    pub fn close_after(&mut self, id: conn::Id<'d, ID>, cause: Stated) {
        let this = self.inner.as_mut().project();
        if let Some(entry) = this.owner.pool.slab.access().get(id.key().parts()) {
            entry.close_after(cause.into());
            entry.io().wake_target().wake();
        }
    }

    pub fn len(&self) -> capacity::Count {
        self.inner.len()
    }

    pub fn conn_mut(&mut self, id: conn::Id<'d, ID>) -> Option<&mut A::Conn> {
        let this = self.inner.as_mut().project();
        let entry = this.owner.pool.slab.access().get(id.key().parts())?;
        Some(&mut entry.state.conn)
    }

    pub fn wake(&mut self, id: conn::Id<'d, ID>) {
        let this = self.inner.as_mut().project();
        let Some(entry) = this.owner.pool.slab.access().get(id.key().parts()) else {
            return;
        };
        entry.io().wake_target().wake();
    }

    pub fn close(&self, id: conn::Id<'d, ID>, cause: Stated) {
        self.inner.as_ref().get_ref().close(id, cause);
    }
}
