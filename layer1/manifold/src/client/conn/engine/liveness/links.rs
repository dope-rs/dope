use std::mem::{ManuallyDrop, MaybeUninit};

use dope_core::{
    driver::{
        life::finish,
        route::{Identity, lease, table::conn::Capacity},
        schedule::clock::timer,
    },
    io::fd::outbound::Reserved,
};
use o3::mem::slot;

use crate::{
    app::{creation, env},
    client::{
        self, app,
        conn::engine::{self, liveness},
        side::mode::Mode,
    },
    network::connection::{
        egress::reserve::demand,
        pool::{self, change::{close, raw as connection_raw}, outbound::AddressTable, raw, recv::{input, storage::tail}},
    },
};

type Pool<'w, 'd, ID, A> = pool::Connections<
    'w, 'd, ID, <A as app::Application<'d, ID>>::Wire, engine::Record<'d, ID, A>,
    <A as app::Application<'d, ID>>::Input,
    <A as app::Application<'d, ID>>::Send, (), { client::IOV_CAP }, demand::Fallible,
>;

type State<'d, ID, E, X> =
    liveness::State<'d, ID, <<E as env::Spec>::Transport as dope_net::Transport>::Prepared, X>;

pub(crate) struct Links<'w, 'd: 'w, ID: Identity + 'd, A, E, X>
where
    A: app::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    pub(crate) pool: ManuallyDrop<Pool<'w, 'd, ID, A>>,
    pub(crate) outbound: Reserved<'d, ID>,
    pub(crate) addresses:
        AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    pub(crate) liveness: State<'d, ID, E, X>,
    pub(crate) primary: Capacity,
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, E, X> Links<'w, 'd, ID, A, E, X>
where
    A: app::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
    pub(in crate::client::conn::engine) fn try_new(
        bound: raw::Admitted<
            'w, 'd, ID, E::Transport, A::Wire, engine::Record<'d, ID, A>,
            A::Input, A::Send, (), { client::IOV_CAP }, demand::Fallible,
        >,
        route: lease::Claim<'d, ID>,
        primary: Capacity,
        io: X::Transport<<E::Transport as dope_net::Transport>::Prepared>,
        timer: timer::Timer<'d>,
    ) -> Result<Self, creation::Error> {
        let raw::Prepared { prepared, flights, reservation: outbound, addresses } = bound;
        let pool = unsafe { prepared.commit(flights).bind(route) };
        let liveness = match liveness::State::try_new(primary.into(), io, timer) {
            Ok(liveness) => liveness,
            Err(error) => {
                drop(pool);
                drop(outbound);
                drop(addresses);
                return Err(error);
            }
        };
        Ok(Self {
            pool: ManuallyDrop::new(pool),
            outbound,
            addresses,
            liveness,
            primary,
        })
    }

pub(crate) fn finish(
    &mut self,
    app: &mut A,
    finish: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>,
)
where
    A: app::Lifecycle<'w, 'd, ID>,
{
    let pool = &mut *self.pool;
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
            let (native, state) = finish.regions();
            while let Some(body) = queue.take_front(native) {
                let mut body = std::mem::ManuallyDrop::new(body);
                let (payload, _) = body.get_mut();
                let backing = unsafe {
                    &mut *std::ptr::from_mut(payload).cast::<MaybeUninit<A::Send>>()
                };
                let payload = unsafe { slot::Vacant::new(backing).assume_init() };
                app.cancel(payload, state);
            }
        }
        let pointer = std::ptr::from_mut(&mut **resident.get_mut());
        let tail::Slot { entry, tail: _ } = resident;
        recv.rearm.remove();
        let backing = entry.retire().into_uninit();
        let send = unsafe { connection_raw::release::<false, _, _, _>(pointer) };
        pool.pending.retire(key);
        drop(recv.storage);
        <<A::Input as input::Mode<A::Wire>>::Ingress as input::Dispatch<A::Wire>>::release::<ID>(
            send, &mut pool.runtime,
        );
        unsafe { connection_raw::drop_state(pointer) };
        drop(backing);
    }
}

}

impl<'w, 'd: 'w, ID: Identity + 'd, A, E, X> Drop for Links<'w, 'd, ID, A, E, X>
where
    A: app::Application<'d, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
{
fn drop(&mut self) {
    let pool = {
        let pool = &mut *self.pool;
        let next = pool.slab.next_generation();
        pool.keys.advance_to(next);
        std::ptr::from_mut(pool)
    };
    unsafe {
        std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).keys));
        std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).flights));
    }
    {
        let slab = unsafe { &mut *std::ptr::addr_of_mut!((*pool).slab) };
        for value in slab.slab.iter_mut() {
            unsafe { std::mem::ManuallyDrop::drop(value) };
        }
    }
    unsafe { std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).slab)) };
    let egress = unsafe { std::ptr::addr_of_mut!((*pool).egress) };
    unsafe { &mut *std::ptr::addr_of_mut!((*egress).lanes.pool) }.drop_values();
    unsafe {
        (&mut *egress).drop_backing();
        std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).runtime));
        std::ptr::drop_in_place(std::ptr::addr_of_mut!((*pool).pending));
    }
}

}
