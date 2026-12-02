use std::mem;

use dope_core::{driver::schedule::clock, io::socket::option};

use crate::{
    client::{
        app, close,
        conn::{self, closing},
    },
    network::{
        connection::{pool, slot::transmit},
        wire,
    },
};
use dope_core::driver::route::Identity;

mod work;
pub use work::Work;

pub struct Attached<'d, C> {
    pub(in crate::client) conn: C,
    pub(in crate::client) last_recv: clock::Moment<'d>,
}

pub(crate) struct State<'d, C, O> {
    pub(crate) owner: O,
    pub(in crate::client) phase: Option<Attached<'d, C>>,
    pub(in crate::client::conn) options: option::Set,
    pub(in crate::client) closing: conn::Closing,
    pub(in crate::client) work: Work,
}

impl<'d, C, O> State<'d, C, O> {
    pub(in crate::client) fn opening(owner: O, options: option::Set) -> Self {
        Self {
            owner,
            phase: None,
            options,
            closing: conn::Closing::new(),
            work: Work::new(),
        }
    }

    pub(in crate::client) const fn options(&self) -> option::Set {
        self.options
    }

    pub(in crate::client) fn record_recv(&mut self, now: clock::Moment<'d>) {
        if let Some(active) = self.phase.as_mut() {
            active.last_recv = now;
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Option<Attached<'_, ()>>>() == mem::size_of::<Option<clock::Moment<'_>>>()
    );
    assert!(mem::size_of::<Option<conn::Transmit>>() == mem::size_of::<transmit::Invalid>());
};

impl<'w, 'd: 'w, ID, N, W, O> State<'d, crate::client::session::Connection<'w, 'd, ID, N, W>, O>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
    N::Continuation: app::resume::Mode<'w, 'd, W, N, ID>,
{
    pub(crate) fn withdraw(&mut self, app: &mut N, key: pool::Key<'d, ID>) {
        if self.closing.withdraw() {
            let fence = match &mut self.phase {
                Some(active) => app.withdraw(conn::Id::from_key(key), &mut active.conn.conn_state),
                None => app::Fence::Ready,
            };
            if matches!(fence, app::Fence::Ready) {
                closing::Closing::apply(
                    self.closing.state.get_mut(),
                    close::Directive::reconnect(close::Reason::EndpointRetired),
                );
            }
        }
    }
}
