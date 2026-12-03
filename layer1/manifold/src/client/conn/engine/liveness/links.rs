use dope_core::dope_sys::io::reactor::event::Report;
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use dope_core::{
    driver::{
        life::finish,
        route::{Identity, table::conn::Capacity},
    },
    io::fd::outbound::Reserved,
};
use o3::mem::slot;

use crate::{
    app::{env, receive::Owned},
    client::{
        self,
        app::{self, resume},
        conn::engine,
        side::mode::Mode,
    },
    network::{
        conn::{
            egress::{credit, flight, reserve::demand},
            pool::{
                self,
                change::{self, close},
                outbound::AddressTable,
                recv::{
                    input,
                    storage::{self, tail},
                },
            },
        },
        wire::{
            self,
            receive::{self, publication, reserve::Kind},
        },
    },
};

pub(crate) struct Links<'w, 'd: 'w, ID: Identity + 'd, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
{
    pub(crate) pool: ManuallyDrop<
        pool::Connections<
            'w,
            'd,
            ID,
            E::Wire,
            engine::Record<'w, 'd, ID, N, E::Wire>,
            Owned,
            N::Send,
            (),
            { client::IOV_CAP },
            demand::Fallible,
            Option<flight::Lease<'d, { client::IOV_CAP }>>,
            publication::Receipt<E::Wire, N::Receipt>,
        >,
    >,
    pub(crate) outbound: Reserved<'d, ID>,
    pub(crate) addresses: AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    pub(crate) primary: Capacity,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, E> Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
{
    pub(crate) fn finish<S, X, F>(
        &mut self,
        state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) where
        X: Mode<'d, ID>,
    {
        let pool = &mut *self.pool;
        if let Some(storage) = <input::Ingress<E::Wire, Owned> as storage::raw::Mode>::credits::<
            publication::Receipt<E::Wire, N::Receipt>,
        >(&pool.slab.storage.storage)
        {
            finish.credit().detach(storage);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) = tail::Slot::at::<input::Ingress<E::Wire, Owned>, _>(
                &mut pool.slab,
                *pool.keys,
                index,
            ) else {
                continue;
            };
            let key = recv.rearm.key();
            close::finish_recv::<ID, E::Wire, _, Owned, publication::Receipt<E::Wire, N::Receipt>>(
                &mut resident,
                &mut recv,
                &mut pool.runtime,
                finish,
            );
            {
                let (lane, queue) = pool.egress.lanes.bind_mut(key);
                credit::Lane::new(queue).cancel(finish.region_token());
                drop(lane.take());
                let (native, region) = finish.regions();
                while let Some(body) = queue.take_front(native) {
                    let mut body = ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing =
                        unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<N::Send>>() };
                    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
                    state.app.cancel(payload, region);
                }
            }
            let pointer = ptr::from_mut(&mut **resident.get_mut());
            let tail::Slot { entry, tail: _ } = resident;
            recv.rearm.remove();
            let backing = entry.retire().into_uninit();
            let send = unsafe { change::raw::release::<false, _, _>(&raw mut (*pointer).control) };
            pool.pending.retire(key);
            drop(recv.storage);
            receive::Reserve::<E::Wire>::release::<ID>(send, &mut pool.runtime);
            unsafe { change::raw::drop_state(pointer) };
            drop(backing);
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, E> Drop for Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
{
    fn drop(&mut self) {
        let pool = {
            let pool = &mut *self.pool;
            let next = pool.slab.next_generation();
            pool.keys.advance_to(next);
            ptr::from_mut(pool)
        };
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).keys));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).flights));
        }
        {
            let slab = unsafe { &mut *ptr::addr_of_mut!((*pool).slab) };
            for value in slab.slab.iter_mut() {
                unsafe { ManuallyDrop::drop(value) };
            }
        }
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*pool).slab)) };
        let egress = unsafe { ptr::addr_of_mut!((*pool).egress) };
        unsafe { &mut *ptr::addr_of_mut!((*egress).lanes.pool) }.drop_values();
        unsafe {
            (&mut *egress).drop_backing();
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).runtime));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).pending));
        }
    }
}
