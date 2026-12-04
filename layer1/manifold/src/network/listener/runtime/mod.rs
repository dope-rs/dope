use crate::{
    network::{
        conn::{
            egress::credit,
            pool::{
                change::{self, close},
                recv::{
                    input,
                    storage::{self, tail},
                },
            },
        },
        listener::{
            self, Connections, handler,
            writer::{self, memory, timers},
        },
        wire::{
            self,
            receive::{Policy, reserve::Kind},
        },
    },
    timing,
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{life::finish, route::Identity},
};
use dope_net::link::egress::Entries;
use o3::{base::Either, depot::heap};
use std::{mem::ManuallyDrop, pin, ptr};

pub(in crate::network::listener) use schedule::Schedule;

pub(in crate::network::listener) mod accept;
pub(super) mod control;
pub(in crate::network::listener) mod ingress;
pub(super) mod install;
pub(super) mod policies;
pub(super) mod prepared;
mod schedule;

#[derive(Clone, Copy)]
pub(in crate::network::listener) enum Phase {
    Accept,
    Ingress,
    Credit,
    Dirty,
    Deadline,
}

impl Phase {
    pub(in crate::network::listener) const COUNT: usize = 5;

    pub(in crate::network::listener) const fn next(self) -> Self {
        match self {
            Self::Accept => Self::Ingress,
            Self::Ingress => Self::Credit,
            Self::Credit => Self::Dirty,
            Self::Dirty => Self::Deadline,
            Self::Deadline => Self::Accept,
        }
    }
}

pub(super) struct Owner<'w, 'd: 'w, ID: Identity + 'd, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(super) pool: ManuallyDrop<Connections<'w, 'd, ID, A>>,
    pub(super) writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    pub(super) deadlines: timers::Schedule<'d, ID>,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(super) fn try_new<P: timing::Policy>(
        pool: Connections<'w, 'd, ID, A>,
        writes: memory::Arena<'d, ID, A::Egress, A::EgressTag>,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let timers = timers::Schedule::try_new::<P>(pool.slab.capacity().count(), life, times)?;
        Ok(Self {
            pool: ManuallyDrop::new(pool),
            writes,
            deadlines: timers,
        })
    }
    pub(super) fn finish(
        &mut self,
        mut app: pin::Pin<&mut A>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let Self { pool, writes, .. } = self;
        let pool = &mut **pool;
        if let Some(storage) =
            <<<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as Kind<A::Wire>>::Store<
                <A::Input as input::Mode<A::Wire>>::Storage,
            > as storage::raw::Mode>::credits::<()>(&pool.slab.storage.storage)
        {
            finish.credit().detach(storage);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) =
                tail::Slot::at::<
                    <<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as Kind<
                        A::Wire,
                    >>::Store<<A::Input as input::Mode<A::Wire>>::Storage>,
                    _,
                >(&mut pool.slab, *pool.keys, index)
            else {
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
            <<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve::release::<ID>(
                send,
                &mut pool.runtime,
            );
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
            let next = pool.slab.next_epoch();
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
                        let listener::raw::Owned { slot, .. } = unsafe { ptr::read(header) };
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
