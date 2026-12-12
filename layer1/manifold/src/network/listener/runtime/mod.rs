use self::accept::{Accept, capture::Capture};
use crate::app::{env, receive::Resources};
use crate::network::conn::egress::exec;
use crate::{
    network::{
        conn::{
            pool::{self, pending},
            setup::Native,
            slot::types,
        },
        listener::{self, Connections, conn, handler, writer::timers},
        wire,
    },
    timing,
};
use dope_core::driver::{retained::flight, route::Identity, schedule::Turn};
use dope_net::link::egress::data;
use o3::depot::heap;
use std::pin::Pin;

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
    pub(super) pool: Connections<'w, 'd, ID, A>,
    pub(super) writes:
        listener::raw::Arena<'d, ID, A::Egress, A::EgressTag, listener::Connection<'w, 'd, ID, A>>,
    pub(super) deadlines: timers::Schedule<'d, ID>,
}

impl<'w, 'd, ID: Identity + 'd, A> Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(super) fn try_new<P: timing::Policy>(
        pool: Connections<'w, 'd, ID, A>,
        writes: listener::raw::Arena<
            'd,
            ID,
            A::Egress,
            A::EgressTag,
            listener::Connection<'w, 'd, ID, A>,
        >,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let timers = timers::Schedule::try_new::<P>(pool.slab.capacity().count(), life, times)?;
        Ok(Self {
            pool,
            writes,
            deadlines: timers,
        })
    }
}

pub(super) struct Dispatch<
    'a,
    'watch,
    'w,
    'd: 'w,
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    C: Capture,
> {
    pub(super) app: Pin<&'a mut A>,
    pub(super) accept: Pin<&'a mut Accept<'watch, 'd, ID, A::Native, C>>,
    pub(super) authority: &'a <A::Input as Resources>::Authority<'d, ID::Path>,
    pub(super) runtime: &'a mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pub(super) writer:
        Writer<'a, 'd, ID, A::Egress, A::EgressTag, listener::Connection<'w, 'd, ID, A>>,
}

pub(super) struct Writer<'a, 'd, ID: Identity, B: data::raw::Payload<'d>, K: Copy, N: Native<'d>> {
    pub(super) timers: &'a mut timers::Schedule<'d, ID>,
    pub(super) writes: &'a mut listener::raw::Arena<'d, ID, B, K, N>,
    pub(super) flights: &'a flight::raw::Slots<'d, ID>,
    pub(super) pending: &'a pending::Queue<'d, ID>,
    pub(super) turn: Turn<'a, 'd>,
}

impl<'d, ID: Identity + 'd, B: data::raw::Payload<'d>, K: Copy, N: Native<'d>>
    Writer<'_, 'd, ID, B, K, N>
{
    pub(super) fn scope<'a, 'w: 'a, W, M>(
        &'a mut self,
        source: &'a mut types::Control<'w, 'd, ID, W, N>,
        state: &'a mut conn::Control<'d, B, K>,
        key: pool::Key<'d, ID>,
        queue: listener::Queue<'a, 'd, B, K, M>,
    ) -> conn::Ctx<'a, 'w, 'd, conn::Bundle<'d, ID, W, B, K, M, N>>
    where
        'd: 'w,
        W: wire::Spec + 'w + 'd,
        M: exec::Mode,
    {
        let owned = source.io().has_owner();
        self.scope_owned(source, state, key, queue, owned)
    }

    pub(super) fn scope_owned<'a, 'w: 'a, W, M>(
        &'a mut self,
        source: &'a mut types::Control<'w, 'd, ID, W, N>,
        state: &'a mut conn::Control<'d, B, K>,
        key: pool::Key<'d, ID>,
        queue: listener::Queue<'a, 'd, B, K, M>,
        owned: bool,
    ) -> conn::Ctx<'a, 'w, 'd, conn::Bundle<'d, ID, W, B, K, M, N>>
    where
        'd: 'w,
        W: wire::Spec + 'w + 'd,
        M: exec::Mode,
    {
        let schedule = owned.then_some(&mut *self.timers);
        let pending = self.pending.bound(key);
        conn::Ctx {
            schedule,
            egress: conn::Egress {
                native: conn::NativeEgress {
                    source,
                    state,
                    slots: self.flights,
                    pending,
                },
                writes: self.writes,
                queue,
            },
            work: self.turn.app(),
        }
    }
}

type Parts<'a, 'watch, 'w, 'd, ID, A, C> = (
    &'a mut crate::network::Resident<
        'w,
        'd,
        ID,
        <A as handler::Application<'w, 'd, ID>>::Wire,
        listener::Record<'w, 'd, A, ID>,
        <A as handler::Application<'w, 'd, ID>>::Input,
        (),
        listener::Connection<'w, 'd, ID, A>,
    >,
    &'a mut listener::Egress<'w, 'd, ID, A>,
    Dispatch<'a, 'watch, 'w, 'd, ID, A, C>,
);

impl<'a, 'watch, 'w, 'd, ID, A, C> Dispatch<'a, 'watch, 'w, 'd, ID, A, C>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    C: Capture,
{
    pub(super) fn parts<E: env::Spec<Wire = A::Wire>>(
        fields: listener::Fields<'a, 'watch, 'w, 'd, ID, A, E>,
        turn: Turn<'a, 'd>,
    ) -> Parts<'a, 'watch, 'w, 'd, ID, A, C>
    where
        A::Peer: handler::For<listener::Socket<E>, Capture = C>,
    {
        let (slab, io) = fields.owner.pool.parts();
        (
            slab,
            io.egress,
            Dispatch {
                app: fields.app,
                accept: fields.accept,
                authority: fields.receive_authority,
                runtime: io.runtime,
                writer: Writer {
                    timers: &mut fields.owner.deadlines,
                    writes: &mut fields.owner.writes,
                    flights: io.flights,
                    pending: io.pending,
                    turn,
                },
            },
        )
    }
}
