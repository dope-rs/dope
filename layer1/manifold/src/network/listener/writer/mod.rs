use o3::base::Either;
use std::{mem::{ManuallyDrop, MaybeUninit}, pin, task::Poll};

use dope_core::driver::{
    self, life::finish, receive::credit as recv_credit, result::SubmitCause,
    retained::flight, route::Identity, schedule,
};
use crate::network::wire;
use o3::{depot::heap, mem::slot};

use crate::{
    network::{
        connection::{
            duplex::state::Ownership,
            egress::{self, credit, exec},
            pool::{self, change::{close, raw}, pending, recv::{self, input, storage::{queue::Ops as _, tail}}},
            slot::{transmit, types},
        },
        listener::{self, conn, handler, writer},
    },
    timing,
};

pub(in crate::network::listener) mod deadline;
pub(in crate::network::listener) mod flow;
pub(in crate::network::listener) mod memory;
pub(in crate::network::listener) mod phase;
pub(in crate::network::listener) mod state;

pub(in crate::network::listener) type Payload<B> = Either<listener::raw::Owned, B>;
pub(in crate::network::listener) type Reserve<M> =
    <M as exec::Mode>::Reserve<{ memory::WRITE_BUF_CAP }>;

type Connections<'w, 'd, ID, A> = pool::Connections<
    'w, 'd, ID,
    <A as handler::Application<'w, 'd, ID>>::Wire,
    Record<'w, 'd, A, ID>,
    <A as handler::Application<'w, 'd, ID>>::Input,
    Payload<<A as handler::Application<'w, 'd, ID>>::Egress>,
    <A as handler::Application<'w, 'd, ID>>::EgressTag,
    { listener::IOV_CAP },
    Reserve<<A as handler::Application<'w, 'd, ID>>::EgressMode>,
>;

type Record<'w, 'd, A, ID> = conn::State<
    'd, ID, <A as handler::Application<'w, 'd, ID>>::Conn,
    <A as handler::Application<'w, 'd, ID>>::Egress,
    <A as handler::Application<'w, 'd, ID>>::EgressTag,
>;

pub(in crate::network::listener) type Resident<'a, 'w, 'd, ID, A> = tail::Slot<
    'a,
    ManuallyDrop<types::Connection<'w, 'd, ID, <A as handler::Application<'w, 'd, ID>>::Wire, Record<'w, 'd, A, ID>>>,
    ID,
    input::Tail<'w, 'd, <A as handler::Application<'w, 'd, ID>>::Wire, <A as handler::Application<'w, 'd, ID>>::Input>,
>;

pub(in crate::network::listener) type Receive<'a, 'w, 'd, ID, A> = recv::Borrow<
    'a, 'd, ID,
    <<A as handler::Application<'w, 'd, ID>>::Input as input::Mode<<A as handler::Application<'w, 'd, ID>>::Wire>>::Ingress,
    input::Receipt<<A as handler::Application<'w, 'd, ID>>::Wire, <A as handler::Application<'w, 'd, ID>>::Input>,
>;

pub(in crate::network::listener) struct Owner<'w, 'd: 'w, ID: Identity + 'd, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(in crate::network::listener) pool: ManuallyDrop<Connections<'w, 'd, ID, A>>,
    pub(in crate::network::listener) writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    pub(in crate::network::listener) deadlines: deadline::Schedule<'d, ID>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(in crate::network::listener) fn try_new<P: timing::Policy>(
        pool: Connections<'w, 'd, ID, A>,
        writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let deadlines = deadline::Schedule::try_new::<P>(pool.slab.capacity().count(), life, times)?;
        Ok(Self { pool: ManuallyDrop::new(pool), writes, deadlines })
    }
    pub(in crate::network::listener) fn finish(
        &mut self,
        mut app: pin::Pin<&mut A>,
        finish: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>,
    ) {
        let Self { pool, writes, .. } = self;
        let pool = &mut **pool;
        if let Some(storage) =
            <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::credits::<input::Receipt<A::Wire, A::Input>>(&pool.slab.storage.storage)
        {
            finish.credit().detach(storage);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) =
                tail::Slot::at::<<A::Input as input::Mode<A::Wire>>::Ingress, _>(
                    &mut pool.slab, *pool.keys, index,
                )
            else {
                continue;
            };
            let key = recv.rearm.key();
            close::finish_recv::<ID, A::Wire, _, A::Input>(
                &mut resident, &mut recv, &mut pool.runtime, finish,
            );
            {
                let (lane, queue) = pool.egress.lanes.bind_mut(key);
                queue.cancel_wait(finish.region_token());
                if let Some(descriptor) = lane.take() {
                    unsafe { descriptor.retire() };
                }
                let (native, _) = finish.regions();
                while let Some(body) = queue.take_front(native) {
                    writer::release_payload(
                        app.as_mut(), key, body, handler::Disposition::Closed, &writes.headers,
                    );
                }
            }
            let connection = &mut **resident.get_mut();
            let pointer = std::ptr::from_mut(&mut *connection);
            let body = connection.state.control.send.detach(writes);
            let tail::Slot { entry, tail: _ } = resident;
            recv.rearm.remove();
            let backing = entry.retire().into_uninit();
            let send = unsafe { raw::release::<false, _, _, _>(pointer) };
            pool.pending.retire(key);
            drop(recv.storage);
            <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
                send, &mut pool.runtime,
            );
            writer::release(app.as_mut(), key, body, handler::Disposition::Closed);
            unsafe { raw::drop_state(pointer) };
            drop(backing);
        }
    }
}

pub(in crate::network::listener) fn close<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: Resident<'a, 'w, 'd, ID, A>,
    mut recv: Receive<'a, 'w, 'd, ID, A>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    mut app: pin::Pin<&mut A>,
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, Payload<A::Egress>, A::EgressTag, { listener::IOV_CAP }, Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) -> Option<(Resident<'a, 'w, 'd, ID, A>, Receive<'a, 'w, 'd, ID, A>)>
where
    ID: Identity + 'w,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    {
        let connection = &mut **resident.get_mut();
        connection.io().close();
        if connection.control.terminal.is_pending() {
            if connection.control.terminal.has_send() {
                pending.bound(key).wake();
            }
            return Some((resident, recv));
        }
        writes.cancel_wait(pool::raw::Physical::bind(key), connection.io().wake_target());
    }
    let (lane, queue) = egress.lanes.bind_mut(key);
    queue.cancel_wait(driver.context().region_token());
    let retry = 'close: {
        match close::prepare::<ID, A::Wire, _, A::Input>(
            &mut resident, &mut recv, runtime, pending, driver,
        ) {
            Ok(Poll::Pending) => return Some((resident, recv)),
            Ok(Poll::Ready(())) => {}
            Err(error) => {
                let connection = &mut **resident.get_mut();
                connection.state.control.fail(conn::Failure::Receive(error));
                break 'close Some(connection.io().wake_target());
            }
        }
        let connection = &mut **resident.get_mut();
        match connection.control.engine.operations.lifecycle.close.owner {
            Ownership::Held => {
                if connection.is_connected() && !connection.is_discarded()
                    && !connection.control.terminal.is_done()
                {
                    deadlines.closing(&mut connection.control, driver.driver_ref().clock().now());
                    match transmit::seal(&mut connection.control, flights, driver.context()) {
                        transmit::Finalize::Armed(()) => {
                            let waiting = connection.send_status().is_waiting();
                            pending.bound(key).wait_send(waiting);
                            close::release_send::<ID, A::Wire>(pending, runtime);
                            if !waiting {
                                connection.io().wake_target().wake();
                            }
                            return Some((resident, recv));
                        }
                        transmit::Finalize::Rejected(failure) => {
                            if matches!(failure.into_error().cause(), SubmitCause::Full) {
                                break 'close Some(connection.io().wake_target());
                            }
                            let body = connection.state.control.send.retire(
                                Some(conn::Transmit::Rejected(failure)), writes,
                            );
                            release(app.as_mut(), key, body, handler::Disposition::Closed);
                        }
                        transmit::Finalize::Settled | transmit::Finalize::Abandoned => {}
                    }
                }
                if connection.control.terminal.is_pending() {
                    break 'close None;
                }
                deadlines.clear(&mut connection.control);
                if connection.is_connected() {
                    A::close(app.as_mut(), &mut connection.state.conn, conn::Id::from_key(key));
                }
                if let Some(admit) = connection.state.admission.take() {
                    accept.as_mut().release(admit);
                }
                if connection.control.terminal.is_pending() {
                    break 'close None;
                }
                connection.control.engine.operations.lifecycle.close.owner.release();
            }
            Ownership::Released => {}
        }
        if lane.is_some() {
            break 'close None;
        }
        if let Some(index) = queue.state().links.head() {
            let Some(_permit) = turn.reborrow().maint().permit() else {
                break 'close Some(connection.io().wake_target());
            };
            let node = queue.pool.store.node(index);
            let (native, _) = driver.context().regions_mut();
            let (_, body) = unsafe {
                node.retire(queue, credit::Lane::new(queue).account(), index, native)
            };
            if !connection.send_status().is_waiting() {
                pending.bound(key).wait_send(false);
            }
            close::release_send::<ID, A::Wire>(pending, runtime);
            release_payload(app.as_mut(), key, body, handler::Disposition::Closed, &writes.headers);
            connection.io().wake_target().wake();
            return Some((resident, recv));
        }
        if connection.control.engine.operations.sending.is_inflight() {
            break 'close None;
        }
        let Some((native, handle, kind)) = connection.control.engine.establish.terminal() else {
            break 'close None;
        };
        if connection.control.engine.operations.recv.is_armed() {
            break 'close None;
        }
        let active = <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::credit::<
            input::Receipt<A::Wire, A::Input>,
        >(&recv.storage).is_some_and(recv_credit::Slot::is_active);
        if active || recv.storage.has_queued() {
            break 'close None;
        }
        let tail::Slot { entry, tail: _ } = resident;
        recv.rearm.remove();
        let mut withdrawn = entry.retire();
        let state = &mut withdrawn.get_mut().state;
        let transmit = state.control.send.error();
        let body = state.control.send.detach(writes);
        let pointer = std::ptr::from_mut(&mut **withdrawn.get_mut());
        let backing = withdrawn.into_uninit();
        if matches!(kind, close::Kind::Opening) {
            unsafe { raw::drop_state(pointer) };
        }
        handle.set_target(key.target().dispatch());
        // The exclusive resident has not exposed or replaced the selected Setup
        // field since terminal; its backing now transfers that destruction right.
        unsafe { native.consume(driver) };
        let send = unsafe { raw::release::<true, _, _, _>(pointer) };
        <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
            send, runtime,
        );
        drop(recv.storage);
        pending.retire(key);
        close::release_send::<ID, A::Wire>(pending, runtime);
        release(app.as_mut(), key, body, handler::Disposition::Closed);
        if matches!(kind, close::Kind::Connected) {
            let state = unsafe { &mut *std::ptr::addr_of_mut!((*pointer).state) };
            A::retired(app.as_mut(), &mut state.conn,
                conn::Retired::new(key, state.control.failure.as_ref(), transmit));
            unsafe { raw::drop_state(pointer) };
        }
        drop(backing);
        return None;
    };
    if !resident.get().send_status().is_waiting() {
        pending.bound(key).wait_send(false);
    }
    close::release_send::<ID, A::Wire>(pending, runtime);
    if let Some(retry) = retry {
        retry.wake();
    }
    Some((resident, recv))
}


pub(in crate::network::listener) fn release<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    body: Option<slot::Occupied<'_, (A::Egress, MaybeUninit<A::EgressTag>)>>,
    cause: handler::Disposition,
)
where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let Some(body) = body else {
        return;
    };
    let mut body = ManuallyDrop::new(body);
    let (payload, tag) = body.get_mut();
    let tag = unsafe { tag.assume_init_read() };
    let backing = unsafe {
        &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<A::Egress>>()
    };
    let payload = unsafe { slot::Vacant::new(backing).assume_init() };
    app.released(conn::Id::from_key(key), payload, tag, cause);
}

pub(in crate::network::listener) fn release_payload<'w, 'd: 'w, ID, A>(
    app: pin::Pin<&mut A>,
    key: pool::Key<'d, ID>,
    body: slot::Occupied<'_, (Payload<A::Egress>, MaybeUninit<A::EgressTag>)>,
    cause: handler::Disposition,
    headers: &memory::release::Gate<'d, memory::Header, ID>,
)
where
    ID: Identity,
    A: handler::Application<'w, 'd, ID>,
{
    let mut body = ManuallyDrop::new(body);
    let (payload, tag) = body.get_mut();
    match payload {
        Either::Left(header) => {
            let listener::raw::Owned { slot, .. } = unsafe { std::ptr::read(header) };
            headers.wake(slot);
        }
        Either::Right(payload) => {
            let tag = unsafe { tag.assume_init_read() };
            let backing = unsafe {
                &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<A::Egress>>()
            };
            let payload = unsafe { slot::Vacant::new(backing).assume_init() };
            app.released(conn::Id::from_key(key), payload, tag, cause);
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
            std::ptr::from_mut(pool)
        };
        let writes = &self.writes;
        unsafe {
            std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).keys));
            std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).flights));
        }
        {
            let slab = unsafe { &mut *std::ptr::addr_of_mut!((*pool).slab) };
            for value in slab.slab.iter_mut() {
                let connection = std::ptr::from_mut(&mut **value);
                let state = unsafe { std::ptr::addr_of_mut!((*connection).state) };
                unsafe {
                    std::ptr::drop_in_place(std::ptr::addr_of_mut!((*connection).control));
                    std::ptr::drop_in_place(std::ptr::addr_of_mut!((*state).conn));
                    std::ptr::drop_in_place(std::ptr::addr_of_mut!((*state).admission));
                }
                let send = unsafe { &mut *std::ptr::addr_of_mut!((*state).control.send) };
                if let Some(direct) = send.direct() {
                    if direct.body.take().is_some() {
                        let frame = unsafe { direct.home.home.as_ref() }.get();
                        unsafe { (*frame).source.assume_init_drop() };
                    }
                    let home = unsafe { std::ptr::read(&direct.home) };
                    let _ = writes.release_direct(home);
                }
                unsafe {
                    std::ptr::drop_in_place(send);
                    std::ptr::drop_in_place(std::ptr::addr_of_mut!((*state).control.failure));
                }
            }
        }
        unsafe { std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).slab)) };
        let egress = unsafe { std::ptr::addr_of_mut!((*pool).egress) };
        let nodes = unsafe { std::ptr::addr_of_mut!((*egress).lanes.pool.store) };
        let credit = unsafe { std::ptr::addr_of_mut!((*egress).lanes.pool.credit) };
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
                let account = credit::Lane { pool: &*credit, index: stored.lane }.account();
                unsafe {
                    account.release(credit::Amount::new(dope_net::link::egress::Entries::new(1), stored.resident));
                }
                let (payload, _) = unsafe { cell.value.assume_init_mut() };
                match payload {
                    Either::Left(header) => {
                        let listener::raw::Owned { slot, .. } = unsafe { std::ptr::read(header) };
                        writes.headers.wake(slot);
                    }
                    Either::Right(body) => unsafe { std::ptr::drop_in_place(body) },
                }
            }
        }
        unsafe {
            (&mut *egress).drop_backing();
            std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).runtime));
            std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).pending));
        }
    }
}
