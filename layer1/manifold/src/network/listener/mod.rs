use o3::base::Either;
pub mod config;
pub mod conn;
mod control;
pub mod handler;
pub mod raw;
mod runtime;
pub mod topology;
mod watch;
mod writer;

use std::{net, ops::ControlFlow, pin};

pub use control::Control;
use dope_core::{
    driver,
    driver::{
        result,
        route::{self, Identity},
        schedule,
    },
    io::{self, event::net::accept},
};
use crate::network::connection::{
    egress::{self, metadata, reserve::error},
    pool::{self, send},
};
use dope_runtime::{
    executor,
    random,
};
use handler::Runtime;
use o3::{base::cell::region, depot::capacity};
pub use runtime::install::Install;
pub use runtime::prepared::Prepared;
use runtime::accept::{Accept, phase};
pub use watch::{ExecutionError, Wait, Watch};
use writer::phase::flush_dirty;

use crate::app::{dispatch, dispatch::event, env, receive, receive::ingress};

pub(in crate::network::listener) const IOV_CAP: usize = ingress::IOV_CAP;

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

impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> event::Turn<'d>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    type Access = dispatch::raw::Retained;

    fn dispatch<'event>(
        mut this: pin::Pin<&mut Self>,
        event: executor::raw::Dispatch<'event, 'd, impl route::Selection>,
        turn: schedule::Turn<'_, 'd>,
        mut driver: dispatch::raw::Context<'_, 'd, Self::Access>,
    ) -> ControlFlow<executor::raw::Occupied<'event, 'd>> {
        use io::event::{Kind, Selected};

        let (ev, vacant) = 'rejected: {
            match event.select() {
                Selected::Recv(member) => {
                    let (done, vacant) = member.take_routed();
                    if let ControlFlow::Break(done) = <A as Runtime<'w, 'd, ID>>::dispatch(
                        this.as_mut(),
                        done,
                        turn.reborrow(),
                        &mut driver,
                    ) {
                        break 'rejected (io::Event::from(done), vacant);
                    }
                    flush_dirty(this, turn.reborrow(), &mut driver);
                    return ControlFlow::Continue(());
                }
                Selected::Send(member) => {
                    use writer::phase::send::pump_send;

                    let (done, _) = member.take_routed();
                    pump_send(this.as_mut(), done, turn.reborrow(), &mut driver)
                }
                Selected::Accept(member) => {
                    let (done, _) = member.take();
                    phase::accept(this.as_mut(), done, turn.reborrow(), &mut driver);
                }
                Selected::Tuning(member) => {
                    let (done, vacant) = member.take();
                    if let Err(done) =
                        phase::tune(this.as_mut(), done, turn.reborrow(), &mut driver)
                    {
                        break 'rejected (Kind::Tuning(done).into(), vacant);
                    }
                }
                other => return ControlFlow::Break(other.into_event()),
            }
            <A as Runtime<'w, 'd, ID>>::flush(this.as_mut(), turn.reborrow(), &mut driver);
            flush_dirty(this, turn.reborrow(), &mut driver);
            return ControlFlow::Continue(());
        };
        ControlFlow::Break(vacant.insert(ev))
    }
}

#[pin_project::pin_project(!Unpin)]
pub struct Listener<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>
where
    A: handler::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    owner: writer::Owner<'w, 'd, ID, A>,
    #[pin]
    pub(crate) app: A,
    receive_authority: <A::Input as receive::Resources>::Authority<'d>,
    #[pin]
    accept: Accept<'watch, 'd, ID>,
    bound_addr: net::SocketAddr,
    schedule: runtime::Schedule,
    env: crate::Family<(E, ID)>,
}

impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> executor::raw::Finishes<'d, Self>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        let mut this = owner.as_mut().project();
        this.accept.finish(proof);
        this.owner.finish(this.app.as_mut(), proof);
        executor::raw::Finish::new(owner, install, proof)
    }
}

impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
{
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

    /// Monotonically stops new accepts while preserving every existing slot.
    /// The listening descriptor retires after all pending accepts reach terminal
    /// completion; sealing does not wait for native descriptor close.
    /// Existing slots are marked close-after in bounded maintenance steps, so
    /// the application close gate remains authoritative.
    pub fn seal(self: pin::Pin<&mut Self>, driver: &mut driver::Context<'_, 'd>) {
        let this = self.project();
        if this.schedule.is_open() {
            this.schedule.seal();
            A::seal(this.app);
            this.accept.stop_accept(driver);
        }
    }

    pub fn id(&self, target: route::Target<'d, ID>) -> Option<conn::Id<'d, ID>> {
        let key = pool::Key::from_target(target);
        self.owner.pool.slab.contains(key.parts()).then_some(conn::Id::from_key(key))
    }

    pub fn mark_send(
        &self,
        region: &mut region::Token<region::Identity<'d>>,
        id: conn::Id<'d, ID>,
        load: egress::NonEmpty<A::Egress>,
    ) -> Result<(), send::Rejected<A::Egress>>
    where
        A: handler::Application<'d, ID, EgressTag = ()>,
    {
        let pool = &*self.owner.pool;
        let key = id.key();
        match pool.slab.get(key.parts()) {
            Some(connection) if !connection.send_status().is_closed() => {}
            _ => return Err(send::Rejected::ConnectionUnavailable(load)),
        }
        let queue = metadata::Queue {
            pool: &pool.egress.lanes.pool,
            lane: dope_net::link::egress::lane::Lane::from_slot(key.lane()),
        };
        let geometry = load.geometry();
        let index = match queue.try_one(region, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(send::Rejected::Egress(error::Capacity { load, cause }));
            }
        };
        queue.commit(
            region, index, Either::Right(load.into_inner()),
            geometry, dope_net::link::egress::Resident::ZERO,
        );
        pool.pending.bound(key).wake();
        Ok(())
    }

    pub fn close(&self, id: conn::Id<'d, ID>) {
        let pool = &*self.owner.pool;
        let key = id.key();
        if let Some(connection) = pool.slab.get(key.parts()) {
            connection.io().close();
            pool.pending.bound(key).wake();
        }
    }
}
