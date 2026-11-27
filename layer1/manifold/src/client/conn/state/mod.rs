use std::{marker, mem};

use dope_core::{
    driver::{
        route::{Identity, KeyTag},
        schedule::{clock, ready},
    },
    io::socket::option,
};
use crate::network::wire;
use crate::network::connection::{duplex, pool, slot::{transmit, types}};

use crate::client::{
    app, close,
    conn::{
        self, closing,
        flow::{Apply, Flow},
    },
};

mod work;

pub(super) use work::Work;

pub(in crate::client) struct Attached<'d, C> {
    pub(in crate::client) conn: C,
    pub(in crate::client) last_recv: clock::Moment<'d>,
}

impl<'d, C, O> State<'d, C, O> {
    pub(crate) fn withdraw<ID: Identity, A>(
        &mut self,
        app: &mut A,
        key: crate::network::connection::pool::Key<'d, ID>,
    ) where
        A: app::Receive<'d, ID, Conn = C>,
    {
        if self.closing.withdraw() {
            let fence = match self.conn_mut() {
                Some(conn) => app.withdraw(conn::Id::from_key(key), conn),
                None => app::Fence::Ready,
            };
            if matches!(fence, app::Fence::Ready) {
                closing::Closing::apply(
                    &mut self.closing.state,
                    close::Directive::reconnect(close::Reason::EndpointRetired),
                );
            }
        }
    }

    /// Applies pending control before native I/O or retirement.
    pub(in crate::client) fn poll_close<'w, ID: Identity, W, A>(
        state: &mut Self,
        key: pool::Key<'d, ID>,
        app: &A,
        lifecycle: &mut duplex::state::State,
        recv: &mut duplex::receive::Receive<'d>,
        terminal: &mut wire::terminal::State<wire::terminal::Error<'w, W>>,
        ready: ready::Handle<'d>,
    ) -> Apply
    where
        'd: 'w,
        W: wire::Spec + 'd,
        A: app::Lifecycle<'w, 'd, ID>,
    {
        let Some(rule) = app.take_close(conn::Id::from_key(key)) else {
            return Apply::Applied(Flow::Continue(()));
        };
        ready.target().wake();
        Self::apply(state, rule, lifecycle, recv, terminal, ready)
    }

    /// Merges a close directive and immediately settles its I/O effect.
    pub(in crate::client) fn apply<E>(
        state: &mut Self,
        rule: close::Directive,
        lifecycle: &mut duplex::state::State,
        recv: &mut duplex::receive::Receive<'d>,
        terminal: &mut wire::terminal::State<E>,
        ready: ready::Handle<'d>,
    ) -> Apply {
        let claimed = closing::Closing::apply(&mut state.closing.state, rule).is_claimed();
        let flow = Self::reconcile(state, (), lifecycle, recv, terminal, ready);
        if claimed {
            Apply::Sealed
        } else {
            Apply::Applied(flow)
        }
    }

    pub(in crate::client) fn reconcile<T, E>(
        state: &mut Self,
        output: T,
        lifecycle: &mut duplex::state::State,
        recv: &mut duplex::receive::Receive<'d>,
        terminal: &mut wire::terminal::State<E>,
        ready: ready::Handle<'d>,
    ) -> Flow<T> {
        match state.closing.take_urgency() {
            conn::Urgency::Deferred => Flow::Continue(output),
            conn::Urgency::Immediate => {
                lifecycle.discard(recv, terminal, ready);
                Flow::Discarded(output)
            }
        }
    }

    pub(super) fn opening(owner: O, options: option::Set) -> Self {
        Self {
            owner,
            phase: None,
            options,
            closing: conn::Closing::default(),
            work: Work::new(),
        }
    }

    pub(in crate::client) const fn options(&self) -> option::Set {
        self.options
    }

    pub(super) const fn is_attached(&self) -> bool {
        self.phase.as_ref().is_some()
    }

    pub(super) fn conn_mut(&mut self) -> Option<&mut C> {
        Some(&mut self.phase.as_mut()?.conn)
    }

    pub(super) fn conn(&self) -> Option<&C> {
        Some(&self.phase.as_ref()?.conn)
    }

    pub(super) fn record_recv(&mut self, now: clock::Moment<'d>) {
        if let Some(active) = self.phase.as_mut() {
            active.last_recv = now;
        }
    }

    pub(super) fn fail(&mut self, failure: conn::Transmit) {
        if self.closing.transmit.is_none() {
            self.closing.transmit = Some(failure);
            self.closing.transmit_pending = true;
        }
    }

    pub(super) fn reconnect(&mut self, reason: close::Reason) -> close::Directive {
        closing::Closing::apply(&mut self.closing.state, close::Directive::reconnect(reason))
            .effective()
    }
}

pub(crate) struct State<'d, C, O> {
    pub(crate) owner: O,
    pub(in crate::client) phase: Option<Attached<'d, C>>,
    pub(super) options: option::Set,
    pub(super) closing: conn::Closing,
    pub(super) work: Work,
}

pub(in crate::client) struct ActiveRef<'a, 'd, ID: Identity, W: wire::Spec, C, O> {
    id: conn::Id<'d, ID>,
    active: &'a Attached<'d, C>,
    spec: marker::PhantomData<fn(W, O)>,
}

impl<'a, 'd, ID: Identity, W: wire::Spec, C, O> ActiveRef<'a, 'd, ID, W, C, O> {
    pub(super) fn new(slot: &'a types::Connection<'_, 'd, ID, W, State<'d, C, O>>) -> Option<Self> {
        Some(Self {
            id: conn::Id::from_key(slot.key()),
            active: slot.state.phase.as_ref()?,
            spec: marker::PhantomData,
        })
    }

    pub(in crate::client::conn) const fn id(&self) -> conn::Id<'d, ID> {
        self.id
    }

    pub(in crate::client::conn) const fn conn(&self) -> &C {
        &self.active.conn
    }

    pub(in crate::client::conn) const fn last_recv(&self) -> clock::Moment<'d> {
        self.active.last_recv
    }
}

pub(in crate::client::conn) enum Io<'a, 'd, ID: Identity, W: wire::Spec, C, O> {
    Attached(conn::Io<'a, 'd, ID, W, C, O>),
    Opening(&'a O),
}

impl<'a, 'd, ID: Identity, W: wire::Spec + 'd, C, O> Io<'a, 'd, ID, W, C, O> {
    pub(in crate::client::conn) fn new(
        slot: &'a mut types::Connection<'_, 'd, ID, W, State<'d, C, O>>,
    ) -> Self {
        let id = conn::Id::from_key(slot.key());
        let ready = slot.io().wake_target();
        match &mut slot.state.phase {
            Some(active) => Self::Attached(conn::Io {
                id,
                conn: &mut active.conn,
                closing: conn::CloseRequest::new(&mut slot.state.closing),
                ready,
                spec: marker::PhantomData,
            }),
            None => Self::Opening(&slot.state.owner),
        }
    }
}

pub(in crate::client) struct ActiveMut<'a, 'd, ID: Identity, W: wire::Spec, C, O> {
    pub(in crate::client) id: conn::Id<'d, ID>,
    pub(in crate::client) active: &'a mut Attached<'d, C>,
    pub(in crate::client::conn) closing: &'a mut conn::Closing,
    pub(in crate::client) ready: ready::Target<'d>,
    pub(in crate::client) spec: marker::PhantomData<fn(W, O)>,
}

impl<'a, 'd, ID: Identity, W: wire::Spec, C, O> ActiveMut<'a, 'd, ID, W, C, O> {
    pub(in crate::client::conn) const fn id(&self) -> conn::Id<'d, ID> {
        self.id
    }

    pub(in crate::client::conn) const fn conn(&self) -> &C {
        &self.active.conn
    }

    pub(in crate::client::conn) fn conn_mut(&mut self) -> &mut C {
        &mut self.active.conn
    }

    pub(in crate::client::conn) fn closing_mut(&mut self) -> &mut conn::Closing {
        self.closing
    }

    pub(in crate::client::conn) const fn transmit(&self) -> Option<&conn::Transmit> {
        self.closing.transmit.as_ref()
    }

    pub(in crate::client::conn) const fn ready(&self) -> ready::Target<'d> {
        self.ready
    }

    pub(in crate::client::conn) fn into_parts(self) -> (&'a mut C, &'a mut conn::Closing) {
        (&mut self.active.conn, self.closing)
    }


}

const _: () = {
    assert!(
        mem::size_of::<Option<Attached<'_, ()>>>() == mem::size_of::<Option<clock::Moment<'_>>>()
    );
    assert!(mem::size_of::<Option<conn::Transmit>>() == mem::size_of::<transmit::Invalid>());
    assert!(
        mem::size_of::<ActiveRef<'static, 'static, KeyTag<0>, wire::Identity, (), ()>>()
            == 3 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<ActiveMut<'static, 'static, KeyTag<0>, wire::Identity, (), ()>>()
            == 6 * mem::size_of::<usize>()
    );
};
