use o3::base::Either;
pub mod config;

mod incoming {
    use std::{mem::MaybeUninit, ops::ControlFlow, pin};
    use dope_core::{
        driver::{self, route::{self, Identity}, schedule},
        io::{self, event::{Member, net::recv}},
    };
    use o3::mem::slot;
    use crate::{
        app::{env, receive::ingress::{Admission as _, Ingress, Single}},
        network::{
            connection::{duplex, event, pool::{self, recv::{
                input, receiver::observed, reserve, storage::{tail::Store as _, queue::Ops as _},
            }}},
            listener::{Listener, handler, runtime::{control, policy}, writer},
        },
    };
    use policy::Input as _;

    type Work<'turn, 'd, W, M> = <M as policy::Input<W>>::Work<'turn, 'd>;

    impl<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E, M, R> Ingress<'d, ID, (M, R)>
        for Listener<'watch, 'w, 'd, ID, A, E>
    where
        A: handler::Application<'w, 'd, ID>,
        A::Input: input::Mode<A::Wire, Kind = M, Receipt = R> + policy::Input<A::Wire>,
        M: input::Kind<A::Wire>,
        R: Default,
        E: env::Spec<Wire = A::Wire>,
    {
        fn data<'event, K: route::Selection>(
            mut self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Data<'d>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) -> ControlFlow<io::event::Dispatch<'event, 'd, K>> {
            let token = member.get().token();
            let (key, work) = if let Some(now) = control::due(self.as_ref(), driver.context()) {
                let key = self.as_ref().project_ref().owner.pool.keys.parse(token);
                let target = key.as_ref().ok().map(|key| key.target());
                if let ControlFlow::Break(wake) = control::admit_deadline(
                    self.as_mut(), target, now, turn.reborrow(), driver,
                ) {
                    wake.wake();
                    return ControlFlow::Break(member.into_dispatch());
                }
                let work = match Work::<'_, 'd, A::Wire, A::Input>::reserve(turn.app(), false) {
                    schedule::Capacity::Available(work) => work,
                    schedule::Capacity::Exhausted => return ControlFlow::Break(member.into_dispatch()),
                };
                (key, work)
            } else {
                let work = match Work::<'_, 'd, A::Wire, A::Input>::reserve(turn.app(), false) {
                    schedule::Capacity::Available(work) => work,
                    schedule::Capacity::Exhausted => return ControlFlow::Break(member.into_dispatch()),
                };
                (self.as_ref().project_ref().owner.pool.keys.parse(token), work)
            };
            let (token, flow, bytes) = member.consume();
            let this = self.project();
            let writer::Owner { pool, deadlines, writes } = this.owner;
            let pool::Connections { slab, flights, egress, runtime, pending, .. } = &mut **pool;
            let Ok(key) = key else {
                drop(work.empty());
                drop(bytes);
                return ControlFlow::Continue(());
            };
            let Ok((mut resident, recv)) = slab.try_entry(key.connection()) else {
                drop(work.empty());
                drop(bytes);
                return ControlFlow::Continue(());
            };
            let arm = match reserve::observe(&mut resident.get_mut().control, token.erase_route(), flow) {
                Ok(arm) => arm,
                Err(cause) => {
                    let quota = work.empty();
                    drop(bytes);
                    drop(policy::settle::<false, ID, A>(
                        resident, recv, Err(cause), this.app, this.accept,
                        deadlines, writes, flights, egress, runtime, pending, turn, driver,
                    ));
                    drop(quota);
                    return ControlFlow::Continue(());
                }
            };
            policy::data::<true, ID, A>(
                resident, recv, bytes, Default::default(), arm, work, this.receive_authority,
                this.app, this.accept, deadlines, writes, flights, egress, runtime, pending, turn, driver,
            );
            ControlFlow::Continue(())
        }

        fn resume(
            mut self: pin::Pin<&mut Self>,
            target: route::Target<'d, ID>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        ) {
            let Ok(ready) = self.as_mut().project().owner.pool.resume_recv(target) else { return };
            let key = pool::Key::from_target(target);
            let mut first = true;
            loop {
                if let Some(now) = control::due(self.as_ref(), driver.context())
                    && let ControlFlow::Break(wake) = control::admit_deadline(
                        self.as_mut(), Some(target), now, turn.reborrow(), driver,
                    )
                {
                    wake.wake();
                    break;
                }
                let mut this = self.as_mut().project();
                let writer::Owner { pool, deadlines, writes } = this.owner;
                let pool::Connections { slab, flights, egress, runtime, pending, .. } = &mut **pool;
                let Ok((mut resident, mut recv)) = slab.try_entry(key) else { break };
                if input::Tail::<'w, 'd, A::Wire, A::Input>::pending(&mut resident) {
                    if resident.get().control.is_app_held() { break; }
                    let Some(_) = Single::replay(first, ready, turn, driver.context()) else { break };
                    let done = A::Input::replay(
                        &mut resident, this.receive_authority, this.app.as_mut(),
                        deadlines, writes, flights, egress, pending, turn.reborrow(), driver.context(),
                    );
                    let Some(done) = done else {
                        policy::pending_chunk(
                            resident, recv, this.app, this.accept,
                            deadlines, writes, flights, egress, runtime, pending, turn, driver,
                        );
                        break;
                    };
                    let Some((mut resident, mut recv)) = policy::settle::<false, ID, A>(
                        resident, recv, Ok(done), this.app, this.accept,
                        deadlines, writes, flights, egress, runtime, pending, turn, driver,
                    ) else { break };
                    let source = &mut resident.get_mut().control;
                    let queued = recv.storage.has_queued();
                    let closing = source.engine.operations.lifecycle.is_closing();
                    let arm = if source.terminal.is_read_done() {
                        None
                    } else {
                        source.engine.operations.recv.resume(closing)
                    };
                    if arm.is_some_and(duplex::Rearm::is_needed) && !queued {
                        recv.rearm.queue();
                    }
                    if queued && !closing && (source.terminal.is_read_done() || !source.engine.operations.recv.is_paused()) {
                        source.io().ready_handle().activate();
                    }
                    if closing { pending.bound(key).wake(); }
                    first = false;
                    continue;
                }
                let source = &resident.get().control;
                if !source.terminal.has_eof()
                    && !(source.engine.operations.recv.is_paused() && !source.terminal.is_read_done())
                    && let Some(front) = recv.storage.prepare_pop()
                {
                    let Some(work) = Work::<'_, 'd, A::Wire, A::Input>::replay(first, ready, turn, driver.context()) else { break };
                    let item = front.pop();
                    first = false;
                    match item {
                        event::Completion::Data(data) => {
                            let arm = match reserve::replay(&resident.get().control) {
                                Ok(arm) => arm,
                                Err(cause) => {
                                    let quota = work.empty();
                                    drop(data);
                                    drop(policy::settle::<false, ID, A>(
                                        resident, recv, Err(cause), this.app, this.accept,
                                        deadlines, writes, flights, egress, runtime, pending, turn, driver,
                                    ));
                                    drop(quota);
                                    continue;
                                }
                            };
                            let (bytes, receipt) = data.into_parts();
                            let mut backing = MaybeUninit::uninit();
                            let bytes = slot::Vacant::new(&mut backing).insert(bytes);
                            policy::data::<false, ID, A>(
                                resident, recv, bytes, receipt, arm, work, this.receive_authority,
                                this.app, this.accept, deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                        }
                        event::Completion::Eof(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            policy::native::<false, true, ID, A, _>(
                                resident, recv, value, this.app, this.accept,
                                deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                            drop(quota);
                        }
                        event::Completion::Cancelled(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            policy::native::<false, false, ID, A, _>(
                                resident, recv, value, this.app, this.accept,
                                deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                            drop(quota);
                        }
                        event::Completion::Exhausted(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            policy::native::<false, false, ID, A, _>(
                                resident, recv, value, this.app, this.accept,
                                deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                            drop(quota);
                        }
                        event::Completion::Starved(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            policy::native::<false, false, ID, A, _>(
                                resident, recv, value, this.app, this.accept,
                                deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                            drop(quota);
                        }
                        event::Completion::Failed(value) => {
                            let quota = work.empty();
                            let mut backing = MaybeUninit::uninit();
                            let value = slot::Vacant::new(&mut backing).insert(value);
                            policy::native::<false, false, ID, A, _>(
                                resident, recv, value, this.app, this.accept,
                                deadlines, writes, flights, egress, runtime, pending, turn, driver,
                            );
                            drop(quota);
                        }
                    }
                    continue;
                }
                if resident.get().control.terminal.is_pending() {
                    if resident.get().control.terminal.has_send() { pending.bound(key).wake(); }
                    if policy::settle::<true, ID, A>(
                        resident, recv, Err(event::Disposition::Control(event::ControlRecv::NoChunk)),
                        this.app, this.accept, deadlines, writes,
                        flights, egress, runtime, pending, turn, driver,
                    ).is_some() {
                        first = false;
                        continue;
                    }
                }
                break;
            }
            self.flush(turn, driver);
        }
    }

    impl<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E> Listener<'watch, 'w, 'd, ID, A, E>
    where
        A: handler::Application<'w, 'd, ID>,
        E: env::Spec<Wire = A::Wire>,
    {
        pub(crate) fn receive_control<'event, const EOF: bool, T, K: route::Selection>(
            self: pin::Pin<&mut Self>,
            member: Member<'event, 'd, recv::Completion<'d, route::Route, T>, K>,
            turn: schedule::Turn<'_, 'd>,
            driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
        )
        where T: observed::Control<'d, EOF>,
        {
            let value = member.into_occupied();
            let this = self.project();
            let writer::Owner { pool, deadlines, writes } = this.owner;
            let pool::Connections { slab, keys, flights, egress, runtime, pending } = &mut **pool;
            let token = value.token();
            let flow = value.flow();
            let Ok(key) = keys.parse(token) else {
                driver.receive_result(token, flow, T::result(value.value()));
                return;
            };
            let Ok((resident, recv)) = slab.try_entry(key.connection()) else {
                driver.receive_result(token, flow, T::result(value.value()));
                return;
            };
            policy::native::<true, EOF, ID, A, T>(
                resident, recv, value, this.app, this.accept,
                deadlines, writes, flights, egress, runtime, pending, turn, driver,
            );
        }
    }
}

pub mod conn;
mod control;
pub mod handler;
pub mod raw;
mod runtime;
pub mod topology;
mod watch;
mod writer;

use std::{net, pin};

pub use control::Control;
use dope_core::{
    driver,
    driver::{
        result,
        route::{self, Identity},
    },
    io::event::net::accept,
};
use crate::network::connection::{
    egress::{self, metadata, reserve::error},
    pool::{self, send},
};
use dope_runtime::random;
use o3::{base::cell::region, depot::capacity};
pub use runtime::install::Install;
pub use runtime::prepared::Prepared;
use runtime::accept::Accept;
pub use watch::{ExecutionError, Wait, Watch};

use crate::app::{env, receive, receive::ingress};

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

#[pin_project::pin_project(!Unpin)]
pub struct Listener<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>
where
    A: handler::Application<'w, 'd, ID>,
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

impl<'watch, 'w, 'd: 'w, ID: Identity, A, E> Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    pub(crate) fn flush(
        self: pin::Pin<&mut Self>,
        turn: driver::schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let fields = self.project();
        let writer::Owner { pool, deadlines, writes } = fields.owner;
        let pool::Connections { slab, keys, flights, egress, runtime, pending } = &mut **pool;
        if let Err((mut resident, recv, cause)) = pool::recv::receiver::raw::flush::<
            ID, A::Wire, _, A::Input,
        >(slab, **keys, flights, runtime, turn.reborrow(), driver) {
            resident.get_mut().state.control.fail(conn::Failure::Submit(cause));
            drop(writer::close(
                resident, recv, writes, fields.app, fields.accept, deadlines,
                flights, egress, runtime, pending, turn, driver,
            ));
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

    /// Monotonically stops new accepts while preserving every existing slot.
    /// The listening descriptor retires after all pending accepts reach terminal
    /// completion; sealing does not wait for native descriptor close.
    /// Existing slots are marked close-after in bounded maintenance steps, so
    /// the application close gate remains authoritative.
    pub fn seal(self: pin::Pin<&mut Self>, driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>) {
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
        A: handler::Application<'w, 'd, ID, EgressTag = ()>,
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
