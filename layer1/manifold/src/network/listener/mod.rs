use crate::{
    app::{env, receive},
    network::{
        conn::{
            egress::{self, credit, exec, metadata, reserve::error, storage::Storage},
            pool::{
                self,
                recv::{Borrow, input, storage::tail},
                send,
            },
            slot::types,
        },
        listener::{runtime::accept::Accept, writer::memory},
        wire::{
            self,
            receive::{Policy, reserve::Kind},
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life, result,
        route::{self, Identity},
        schedule::{
            self,
            ready::wake::{self, store},
        },
    },
    executor::{self, drive, root, session},
    io::event::net::accept,
};
use dope_net::link::egress::{data, lane};
use dope_runtime::random;
use egress::IOV_CAP;
use o3::{
    base::{Either, cell::region},
    depot::capacity,
};
use runtime::Owner;
use std::{
    cell::Cell, marker::PhantomData, mem::ManuallyDrop, net, ops::ControlFlow, pin, task::Poll,
};

pub use control::Control;
pub use runtime::install::Install;
pub use runtime::prepared::Prepared;

pub mod config;

pub mod conn;
mod control;
pub mod handler;
pub mod raw;
mod runtime;
pub mod topology;
mod writer;

type Payload<B> = Either<raw::Owned, B>;
type Reserve<M> = <M as exec::Mode>::Reserve<{ memory::WRITE_BUF_CAP }>;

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
>;

type Record<'w, 'd, A, ID> = conn::State<'d, ID, <A as handler::Application<'w, 'd, ID>>::Conn>;

type Resident<'a, 'w, 'd, ID, A> = tail::Slot<
    'a,
    ManuallyDrop<
        types::Entry<
            'w,
            'd,
            ID,
            <A as handler::Application<'w, 'd, ID>>::Wire,
            Record<'w, 'd, A, ID>,
        >,
    >,
    ID,
    <<<A as handler::Application<'w, 'd, ID>>::Input as input::Mode<
        <A as handler::Application<'w, 'd, ID>>::Wire,
    >>::Kind as input::Kind<<A as handler::Application<'w, 'd, ID>>::Wire>>::Tail<'w, 'd>,
>;

type Receive<'a, 'w, 'd, ID, A> = Borrow<
    'a,
    'd,
    ID,
    <<<<A as handler::Application<'w, 'd, ID>>::Wire as wire::Spec>::Receive as Policy<
        <A as handler::Application<'w, 'd, ID>>::Wire,
    >>::Reserve as Kind<<A as handler::Application<'w, 'd, ID>>::Wire>>::Store<
        <<A as handler::Application<'w, 'd, ID>>::Input as input::Mode<
            <A as handler::Application<'w, 'd, ID>>::Wire,
        >>::Storage,
    >,
>;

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
    IdentityExhausted,
}

impl Domain {
    pub const DEFAULT: random::Domain = HASH_NAMESPACE.fixed();

    pub fn for_listener(id: u8) -> random::Domain {
        HASH_NAMESPACE.instance(u64::from(id))
    }
}

#[pin_project::pin_project(!Unpin)]
pub struct Listener<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    owner: Owner<'w, 'd, ID, A>,
    #[pin]
    pub(crate) app: A,
    receive_authority: <A::Input as receive::Resources>::Authority<'d>,
    #[pin]
    accept: Accept<'watch, 'd, ID>,
    bound_addr: net::SocketAddr,
    schedule: runtime::Schedule,
    env: crate::Family<(E, ID)>,
}

// SAFETY: Listener owns accept, ingress, send, and deadline phases through finish.
impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> executor::raw::Layout<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    pub(crate) fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let fields = self.project();
        let Owner {
            pool,
            deadlines: timers,
            writes,
        } = fields.owner;
        let pool::Connections {
            slab,
            keys,
            flights,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        if let Err((resident, recv, cause)) =
            slab.flush_recv(**keys, flights, runtime, turn.reborrow(), driver)
        {
            let (output, queue) = egress.lanes.bind_mut(recv.rearm.key());
            output.fail(conn::Failure::Submit(cause));
            let _ = writer::finish::<false, ID, A>(
                resident,
                recv,
                ControlFlow::Break(true),
                false,
                fields.app,
                fields.accept,
                timers,
                writes,
                flights,
                output,
                queue,
                runtime,
                pending,
                turn,
                driver,
            );
        }
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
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
        use dope_net::link::egress::Resident;

        let pool = &*self.owner.pool;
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
        let index = match queue.try_one(region, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(send::Rejected::Egress(error::Capacity { load, cause }));
            }
        };
        queue.commit(
            region,
            index,
            Either::Right(load.into_inner()),
            geometry,
            Resident::ZERO,
        );
        pool.pending.bound(key).wake();
        Ok(())
    }

    pub fn close(&self, id: conn::Id<'d, ID>) {
        let pool = &*self.owner.pool;
        let key = id.key();
        if let Some(conn) = pool.slab.get(key.parts()) {
            conn.io().close();
            pool.pending.bound(key).wake();
        }
    }
}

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
        result: Result<
            Result<ControlFlow<AcceptError, T>, drive::Error>,
            session::Error<Result<ControlFlow<AcceptError, T>, drive::Error>, X>,
        >,
    ) -> Result<Result<T, ExecutionError>, session::Error<Result<T, ExecutionError>, X>> {
        match result {
            Ok(output) => Ok(self.output(output)),
            Err(session::Error::Drive(error)) => Err(session::Error::Drive(error)),
            Err(session::Error::Install { cause, disarm }) => {
                Err(session::Error::Install { cause, disarm })
            }
            Err(session::Error::Quiesce {
                output,
                drive,
                disarm,
            }) => Err(session::Error::Quiesce {
                output: self.output(output),
                drive,
                disarm,
            }),
        }
    }

    fn output<T>(
        &self,
        output: Result<ControlFlow<AcceptError, T>, drive::Error>,
    ) -> Result<T, ExecutionError> {
        match (self.error(), output) {
            (Some(cause), Err(drive)) => Err(ExecutionError::Accept {
                cause,
                drive: Some(drive),
            }),
            (Some(cause), Ok(_)) | (None, Ok(ControlFlow::Break(cause))) => {
                Err(ExecutionError::Accept { cause, drive: None })
            }
            (None, Ok(ControlFlow::Continue(output))) => Ok(output),
            (None, Err(drive)) => Err(ExecutionError::Drive(drive)),
        }
    }
}

impl<'a, 'd> Wait<'a, 'd> {
    pub const fn watch(&self) -> &'a Watch<'d> {
        self.0
    }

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
