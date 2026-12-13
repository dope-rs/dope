use self::accept::Accept;
use crate::app::receive::Resources;
use crate::network::listener::sealed::Arena;
use crate::{
    network::{
        conn::{
            pool::{self, pending},
            slot::types::Access as _,
        },
        listener::{
            self, App, Connections, Id, Input, Native, Spec, Wire, Write, conn, handler,
            writer::timers,
        },
        wire,
    },
    timing,
};
use dope_core::driver::{retained::flight, route::Identity, schedule::Turn};
use o3::depot::heap;
use std::pin::Pin;

pub(in crate::network::listener) use schedule::Schedule;

pub(in crate::network::listener) mod accept;
pub(super) mod control;
pub(in crate::network::listener) mod ingress;
pub(super) mod policies;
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
    pub(super) writes: Arena<'d, ID, A::Egress, A::EgressTag, listener::Connection<'w, 'd, ID, A>>,
    pub(super) deadlines: timers::Schedule<'d, ID>,
}

impl<'w, 'd, ID: Identity + 'd, A> Owner<'w, 'd, ID, A>
where
    A: handler::Application<'w, 'd, ID>,
{
    pub(super) fn try_new<P: timing::Policy>(
        pool: Connections<'w, 'd, ID, A>,
        writes: Arena<'d, ID, A::Egress, A::EgressTag, listener::Connection<'w, 'd, ID, A>>,
        life: handler::Lifetime,
        times: handler::Timing,
    ) -> Result<Self, heap::Error> {
        let timers = timers::Schedule::try_new::<P>(
            pool.slab.capacity().count(),
            life,
            times,
            pool.driver.targets(),
        )?;
        Ok(Self {
            pool,
            writes,
            deadlines: timers,
        })
    }
}

pub(super) struct Dispatch<'a, 'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> {
    pub(super) app: Pin<&'a mut P::App>,
    pub(super) accept: Pin<&'a mut Accept<'watch, 'd, P::Id, Native<'w, 'd, P>, P::Capture>>,
    pub(super) authority:
        &'a <Input<'w, 'd, P> as Resources>::Authority<'d, <P::Id as Identity>::Path>,
    pub(super) runtime: &'a mut <Wire<'w, 'd, P> as wire::Spec>::Runtime<'w, 'd, P::Id>,
    pub(super) writer: Writer<'a, 'd, Write<'w, 'd, P::Id, P::App>>,
}

pub(super) struct Writer<'a, 'd, X: conn::Spec<'d, Id: 'd>> {
    pub(super) timers: &'a mut timers::Schedule<'d, X::Id>,
    pub(super) writes: &'a mut Arena<'d, X::Id, X::Body, X::Tag, X::Native>,
    pub(super) flights: &'a flight::raw::Slots<'d, X::Id>,
    pub(super) pending: &'a pending::Queue<'d, X::Id>,
    pub(super) turn: Turn<'a, 'd>,
}

impl<'d, X: conn::Spec<'d, Id: 'd>> Writer<'_, 'd, X> {
    pub(super) fn scope<'a, 'w: 'a>(
        &'a mut self,
        source: &'a mut crate::Control<'w, 'd, X::Id, X::Wire, X::Native>,
        state: &'a mut conn::Control<'d, X::Id, X::Body, X::Tag>,
        key: pool::Key<'d, X::Id>,
        queue: listener::Queue<'a, 'd, X::Id, X::Body, X::Tag, X::Mode>,
    ) -> conn::Ctx<'a, 'w, 'd, X>
    where
        'd: 'w,
    {
        let owned = source.fields().engine.has_owner();
        self.scope_owned(source, state, key, queue, owned)
    }

    pub(super) fn scope_owned<'a, 'w: 'a>(
        &'a mut self,
        source: &'a mut crate::Control<'w, 'd, X::Id, X::Wire, X::Native>,
        state: &'a mut conn::Control<'d, X::Id, X::Body, X::Tag>,
        key: pool::Key<'d, X::Id>,
        queue: listener::Queue<'a, 'd, X::Id, X::Body, X::Tag, X::Mode>,
        owned: bool,
    ) -> conn::Ctx<'a, 'w, 'd, X>
    where
        'd: 'w,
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

type Parts<'a, 'watch, 'w, 'd, P> = (
    &'a mut crate::network::Resident<
        'w,
        'd,
        Id<'w, 'd, P>,
        Wire<'w, 'd, P>,
        listener::Record<'w, 'd, App<'w, 'd, P>, Id<'w, 'd, P>>,
        Input<'w, 'd, P>,
        (),
        listener::Connection<'w, 'd, Id<'w, 'd, P>, App<'w, 'd, P>>,
    >,
    &'a mut listener::Egress<'w, 'd, Id<'w, 'd, P>, App<'w, 'd, P>>,
    Dispatch<'a, 'watch, 'w, 'd, P>,
);

impl<'a, 'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> Dispatch<'a, 'watch, 'w, 'd, P> {
    pub(super) fn parts(
        fields: listener::Fields<'a, 'watch, 'w, 'd, P>,
        turn: Turn<'a, 'd>,
    ) -> Parts<'a, 'watch, 'w, 'd, P> {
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
