use dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, kind};
use std::{
    cell::Cell,
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    net,
    ops::ControlFlow,
    pin, ptr,
    task::Poll,
};

use dope_core::{
    driver::{
        life, result,
        retained::flight,
        route::{self, Identity},
        schedule::{
            self,
            ready::wake::{self, store},
        },
    },
    executor::{self, drive, root, session},
    io::event::{Dispatch, Member, net::accept},
};
use dope_net::link::egress::{Entries, data, lane};
use dope_runtime::random;
use o3::{
    base::{Either, cell::region},
    depot::{capacity, heap},
    mem::slot,
};

use crate::network::listener::{
    conn::state,
    writer::{deadline, memory},
};
use crate::network::wire::receive::reserve::Kind as _;
use crate::{
    app::{
        env, receive,
        receive::ingress::{self, Consumer},
    },
    network::{
        conn::{
            egress::{self, credit, exec, metadata, reserve::error},
            event,
            pool::{
                self,
                change::{self, close},
                recv::{
                    controls, input, reserve,
                    storage::{
                        self,
                        queue::Ops as _,
                        tail::{self, Store as _},
                    },
                },
                send,
            },
            slot::types,
        },
        listener::runtime::{
            accept::Accept,
            control::{admit_deadline, due},
            policies,
        },
    },
};
use crate::{network::conn::pool::recv::Borrow, timing};
use dope_core::driver::life::finish;
use policies::Input as _;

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
    state::Control<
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
    input::Tail<
        'w,
        'd,
        <A as handler::Application<'w, 'd, ID>>::Wire,
        <A as handler::Application<'w, 'd, ID>>::Input,
    >,
>;

type Receive<'a, 'w, 'd, ID, A> = Borrow<
    'a,
    'd,
    ID,
    input::Ingress<
        <A as handler::Application<'w, 'd, ID>>::Wire,
        <A as handler::Application<'w, 'd, ID>>::Input,
    >,
>;

struct Owner<'w, 'd: 'w, ID: Identity + 'd, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pool: ManuallyDrop<Connections<'w, 'd, ID, A>>,
    writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    deadlines: deadline::Schedule<'d, ID>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    fn try_new<P: timing::Policy>(
        pool: Connections<'w, 'd, ID, A>,
        writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let timers = deadline::Schedule::try_new::<P>(pool.slab.capacity().count(), life, times)?;
        Ok(Self {
            pool: ManuallyDrop::new(pool),
            writes,
            deadlines: timers,
        })
    }
    fn finish(
        &mut self,
        mut app: pin::Pin<&mut A>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        use crate::network::wire::receive;

        let Self { pool, writes, .. } = self;
        let pool = &mut **pool;
        if let Some(storage) = <input::Ingress<A::Wire, A::Input> as storage::raw::Mode>::credits::<()>(
            &pool.slab.storage.storage,
        ) {
            finish.credit().detach(storage);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) = tail::Slot::at::<
                input::Ingress<A::Wire, A::Input>,
                _,
            >(&mut pool.slab, *pool.keys, index) else {
                continue;
            };
            let key = recv.rearm.key();
            close::finish_recv::<ID, A::Wire, _, A::Input, ()>(
                &mut resident,
                &mut recv,
                &mut pool.runtime,
                finish,
            );
            let (output, queue) = pool.egress.lanes.bind_mut(key);
            {
                credit::Lane::new(queue).cancel(finish.region_token());
                if let Some(fd) = output.send.descriptor.take() {
                    drop(fd);
                }
                let (native, _) = finish.regions();
                while let Some(body) = queue.take_front(native) {
                    writer::release_payload(
                        app.as_mut(),
                        key,
                        body,
                        handler::Disposition::Closed,
                        &writes.headers,
                    );
                }
            }
            let conn = &mut **resident.get_mut();
            let pointer = ptr::from_mut(&mut *conn);
            let body = output.send.detach(writes);
            let tail::Slot { entry, tail: _ } = resident;
            recv.rearm.remove();
            let backing = entry.retire().into_uninit();
            let send = unsafe { change::raw::release::<false, _, _>(&raw mut (*pointer).control) };
            pool.pending.retire(key);
            drop(recv.storage);
            receive::Reserve::<A::Wire>::release::<ID>(send, &mut pool.runtime);
            writer::release(app.as_mut(), key, body, handler::Disposition::Closed);
            unsafe { change::raw::drop_state(pointer) };
            drop(output.failure.take());
            drop(backing);
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Drop for Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    fn drop(&mut self) {
        let pool = {
            let pool = &mut *self.pool;
            let next = pool.slab.next_generation();
            pool.keys.advance_to(next);
            ptr::from_mut(pool)
        };
        let writes = &self.writes;
        let egress = unsafe { ptr::addr_of_mut!((*pool).egress) };
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).keys));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).flights));
        }
        {
            let slab = unsafe { &mut *ptr::addr_of_mut!((*pool).slab) };
            for value in slab.slab.iter_mut() {
                let key = value.control.key();
                let (output, _) = unsafe { &mut *egress }.lanes.bind_mut(key);
                let conn = ptr::from_mut(&mut **value);
                let state = unsafe { ptr::addr_of_mut!((*conn).state) };
                unsafe {
                    ptr::drop_in_place(ptr::addr_of_mut!((*conn).control));
                    ptr::drop_in_place(ptr::addr_of_mut!((*state).conn));
                    ptr::drop_in_place(ptr::addr_of_mut!((*state).admission));
                }
                if let Some(direct) = output.send.direct() {
                    if direct.body.take().is_some() {
                        let frame = unsafe { direct.home.home.as_ref() }.get();
                        unsafe { (*frame).source.assume_init_drop() };
                    }
                    let home = unsafe { ptr::read(&direct.home) };
                    let _ = writes.release(home);
                }
                drop(output.failure.take());
            }
        }
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*pool).slab)) };
        let nodes = unsafe { ptr::addr_of_mut!((*egress).lanes.pool.store) };
        let credit = unsafe { ptr::addr_of_mut!((*egress).lanes.pool.credit) };
        {
            let slab = unsafe { &mut *nodes };
            let credit = unsafe { &mut *credit };
            for node in &mut slab.nodes {
                let cell = node.cell.get_mut();
                if !cell.occupied {
                    continue;
                }
                cell.occupied = false;
                let stored = unsafe { cell.entry.assume_init_ref() };
                let account = credit::Lane {
                    pool: &*credit,
                    index: stored.lane,
                }
                .account();
                unsafe {
                    account.release(credit::Amount::new(Entries::new(1), stored.resident));
                }
                let (payload, _) = unsafe { cell.value.assume_init_mut() };
                match payload {
                    Either::Left(header) => {
                        let raw::Owned { slot, .. } = unsafe { ptr::read(header) };
                        writes.headers.wake(slot);
                    }
                    Either::Right(body) => unsafe { ptr::drop_in_place(body) },
                }
            }
        }
        unsafe {
            (&mut *egress).drop_backing();
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).runtime));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).pending));
        }
    }
}

type Queue<'a, 'd, B, K, M> = metadata::Queue<
    'a,
    'd,
    Payload<B>,
    K,
    credit::Ready<'d>,
    Reserve<M>,
    <Payload<B> as data::raw::Payload<'d>>::Position,
>;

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

impl<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E, M> Consumer<'d, ID, (M, ())>
    for Listener<'watch, 'w, 'd, ID, A, E>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = M> + policies::Input<A::Wire>,
    M: input::Kind<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
{
    fn data<'event, K: route::Selection>(
        mut self: pin::Pin<&mut Self>,
        member: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Recv, Item<crate::Received<'d>>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, K>> {
        let token = member.get().token();
        let (key, mut work) = if let Some(now) = due(self.as_ref(), driver.context()) {
            let key = self.as_ref().project_ref().owner.pool.keys.parse(token);
            let target = key.as_ref().ok().map(|key| key.target());
            if let ControlFlow::Break(wake) =
                admit_deadline(self.as_mut(), target, now, turn.reborrow(), driver)
            {
                wake.wake();
                return ControlFlow::Break(member.dispatch());
            }
            let work = match A::Input::reserve(turn.app(), false) {
                schedule::Capacity::Available(work) => work,
                schedule::Capacity::Exhausted => {
                    return ControlFlow::Break(member.dispatch());
                }
            };
            (key, work)
        } else {
            let work = match A::Input::reserve(turn.app(), false) {
                schedule::Capacity::Available(work) => work,
                schedule::Capacity::Exhausted => {
                    return ControlFlow::Break(member.dispatch());
                }
            };
            (
                self.as_ref().project_ref().owner.pool.keys.parse(token),
                work,
            )
        };
        let (token, flow, bytes) = member.consume();
        let this = self.project();
        let Owner {
            pool,
            deadlines: timers,
            writes,
        } = this.owner;
        let pool::Connections {
            slab,
            flights,
            egress,
            runtime,
            pending,
            ..
        } = &mut **pool;
        let Ok(key) = key else {
            drop(work);
            drop(bytes);
            return ControlFlow::Continue(());
        };
        let Ok((mut resident, recv)) = slab.try_entry(key.connection()) else {
            drop(work);
            drop(bytes);
            return ControlFlow::Continue(());
        };
        let arm = match reserve::observe(&mut resident.get_mut().control, token.erase_route(), flow)
        {
            Ok(arm) => arm,
            Err(cause) => {
                drop(bytes);
                let _ = writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(cause),
                    this.app,
                    this.accept,
                    timers,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                );
                drop(work);
                return ControlFlow::Continue(());
            }
        };
        policies::data::<true, ID, A>(
            resident,
            recv,
            bytes,
            arm,
            &mut work,
            this.receive_authority,
            this.app,
            this.accept,
            timers,
            writes,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
        drop(work);
        ControlFlow::Continue(())
    }

    fn resume(
        mut self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let Ok(ready) = self.as_mut().project().owner.pool.resume_recv(target) else {
            return;
        };
        let key = pool::Key::from_target(target);
        let mut first = true;
        loop {
            if let Some(now) = due(self.as_ref(), driver.context())
                && let ControlFlow::Break(wake) =
                    admit_deadline(self.as_mut(), Some(target), now, turn.reborrow(), driver)
            {
                wake.wake();
                break;
            }
            let this = self.as_mut().project();
            let Owner {
                pool,
                deadlines: timers,
                writes,
            } = this.owner;
            let pool::Connections {
                slab,
                flights,
                egress,
                runtime,
                pending,
                ..
            } = &mut **pool;
            let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
                break;
            };
            if input::Tail::<'w, 'd, A::Wire, A::Input>::is_pending(&mut resident) {
                if resident.get().control.io().is_app_held() {
                    break;
                }
                if !first && turn.app().permit().is_none() {
                    driver.driver_ref().ready().activate(ready);
                    break;
                }
                if A::Input::replay(
                    resident,
                    recv,
                    this.receive_authority,
                    this.app,
                    this.accept,
                    timers,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                )
                .is_break()
                {
                    break;
                }
                first = false;
                continue;
            }
            let source = &resident.get().control;
            if !source.terminal.has_eof()
                && !(source.engine.recv.is_paused() && !source.terminal.is_read_done())
                && let Some(front) = recv.storage.prepare_pop()
            {
                let mut work = match A::Input::reserve(turn.app(), !first) {
                    schedule::Capacity::Available(work) => work,
                    schedule::Capacity::Exhausted => {
                        driver.driver_ref().ready().activate(ready);
                        break;
                    }
                };
                let item = front.pop();
                first = false;
                match item {
                    event::Completion::Data(data) => {
                        let arm = match reserve::replay(&resident.get().control) {
                            Ok(arm) => arm,
                            Err(cause) => {
                                drop(data);
                                let _ = writer::received::<ID, A>(
                                    resident,
                                    recv,
                                    Err(cause),
                                    this.app,
                                    this.accept,
                                    timers,
                                    writes,
                                    flights,
                                    egress,
                                    runtime,
                                    pending,
                                    turn,
                                    driver,
                                );
                                drop(work);
                                continue;
                            }
                        };
                        let (bytes, ()) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::raw::Vacant::new(&mut backing).insert(bytes);
                        policies::data::<false, ID, A>(
                            resident,
                            recv,
                            bytes,
                            arm,
                            &mut work,
                            this.receive_authority,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Eof(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        policies::native::<false, true, ID, A, _>(
                            resident,
                            recv,
                            value,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Cancelled(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        policies::native::<false, false, ID, A, _>(
                            resident,
                            recv,
                            value,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Exhausted(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        policies::native::<false, false, ID, A, _>(
                            resident,
                            recv,
                            value,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Starved(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        policies::native::<false, false, ID, A, _>(
                            resident,
                            recv,
                            value,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Failed(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        policies::native::<false, false, ID, A, _>(
                            resident,
                            recv,
                            value,
                            this.app,
                            this.accept,
                            timers,
                            writes,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        );
                    }
                }
                drop(work);
                continue;
            }
            if resident.get().control.terminal.is_pending() {
                if resident.get().control.terminal.has_send() {
                    pending.bound(key).wake();
                }
                if writer::received::<ID, A>(
                    resident,
                    recv,
                    Err(event::Disposition::Control(event::ControlRecv::NoChunk)),
                    this.app,
                    this.accept,
                    timers,
                    writes,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn,
                    driver,
                )
                .is_continue()
                {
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
    pub(crate) fn receive_done<'event, const EOF: bool, T, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        member: Member<'event, 'd, Entry<flight::Complete<'d>, kind::Recv, Item<T>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        T: controls::Control<'d, EOF>,
    {
        let value = member.into_slot();
        let this = self.project();
        let Owner {
            pool,
            deadlines: timers,
            writes,
        } = this.owner;
        let pool::Connections {
            slab,
            keys,
            flights,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let token = value.token();
        let flow = value.flow();
        let Ok(key) = keys.parse(token) else {
            driver.received(token, flow, T::result(value.data()));
            return;
        };
        let Ok((resident, recv)) = slab.try_entry(key.connection()) else {
            driver.received(token, flow, T::result(value.data()));
            return;
        };
        policies::native::<true, EOF, ID, A, T>(
            resident,
            recv,
            value,
            this.app,
            this.accept,
            timers,
            writes,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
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
