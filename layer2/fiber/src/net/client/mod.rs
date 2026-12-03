use std::mem;

use dope::core::driver::route::{Identity, KeyTag};
use dope::manifold::client::open as opening;
use dope::manifold::network::connection::pool::change;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::Chunk;
use dope::manifold::network::wire::{domain, open, terminal};
use dope::manifold::service::bindings::failures;
use dope::net;

use crate::{
    core::{driver, executor::task::context::wake},
    manifold::{
        app::{creation, env},
        client::{
            attempt::{
                self,
                queue::mailbox::{self, Error},
            },
            conn::{self, engine},
            side,
        },
        timing,
    },
    net::port::{active::Activation, table::Table},
};

mod app;
mod connect;
mod plan;

use app::Outcome;

pub use connect::Connect;
pub use plan::Plan;

/// Failure of a connection attempt returned to its caller.
#[derive(Debug)]
pub enum ConnectError<'d, E, ID: Identity = KeyTag<0>> {
    Activation,
    Mailbox(Error<'d, ID>),
    Transport(attempt::ConnectFault),
    Open(opening::Failure<E>),
}

impl<'d, E, ID: Identity> ConnectError<'d, E, ID> {
    /// Borrows the wire-open cause while retaining exact mailbox and transport failures.
    pub fn map_ref<'a, F>(&'a self, map: impl FnOnce(&'a E) -> F) -> ConnectError<'d, F, ID> {
        match self {
            Self::Activation => ConnectError::Activation,
            Self::Mailbox(cause) => ConnectError::Mailbox(*cause),
            Self::Transport(cause) => ConnectError::Transport(*cause),
            Self::Open(cause) => ConnectError::Open(match cause {
                opening::Failure::IdentityExhausted => opening::Failure::IdentityExhausted,
                opening::Failure::Submission(cause) => opening::Failure::Submission(*cause),
                opening::Failure::Wire(cause) => opening::Failure::Wire(map(cause)),
            }),
        }
    }
}

type Ticket<'a, 'w, 'd, T, W, ID> =
    mailbox::Lease<'a, 'd, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>;

type Connected<'a, 'w, 'd, W, ID> = Result<
    crate::net::Io<'a, 'w, 'd, W, conn::Id<'d, ID>>,
    ConnectError<'d, open::Error<'w, W>, ID>,
>;

pub struct Port<'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    conns: Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
    pending: mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
}

impl<'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity> Port<'w, 'd, T, W, ID> {
    fn from_parts(
        conns: Table<'d, Chunk<'w, 'd, W>, terminal::Error<'w, W>, conn::Id<'d, ID>>,
        pending: mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    ) -> Self {
        Self { conns, pending }
    }

    pub fn handle(&self) -> Handle<'_, 'w, 'd, T, W, ID> {
        Handle { port: self }
    }

    pub fn machine<'scope>(
        &'scope self,
        driver: &mut driver::Local<'d>,
    ) -> Result<Machine<'scope, 'w, 'd, ID, T, W>, creation::Error>
    where
        ID: 'd,
        W: wire::Spec + 'd,
        W::Runtime<'w, 'd, ID>: Default,
    {
        self.machine_in(domain::Local::new(Default::default()), driver)
    }

    pub fn machine_in<'scope, R>(
        &'scope self,
        endpoint: R,
        driver: &mut driver::Local<'d>,
    ) -> Result<Machine<'scope, 'w, 'd, ID, T, W>, creation::Error>
    where
        ID: 'd,
        W: wire::Spec + 'd,
        R: change::Prepare<'w, 'd, ID, W>,
    {
        engine::Machine::prepare(
            endpoint,
            (),
            failures::Root,
            self,
            &self.pending,
            side::Disabled,
            side::Capacities::standard(self.conns.capacity()),
            Default::default(),
            None,
            driver,
        )
    }

    fn reclaim(&self, outcome: Outcome<'d, ID, open::Error<'w, W>>) {
        if let Outcome::Connected(conn) = outcome {
            self.conns.channel().close(conn);
        }
    }

    fn complete(
        &self,
        key: attempt::Completion<
            '_,
            'd,
            ID,
            &mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        outcome: Outcome<'d, ID, open::Error<'w, W>>,
    ) {
        match key.try_settle(outcome) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) => {}
            Err((_, outcome)) => self.reclaim(outcome),
        }
    }

    fn connected(
        &self,
        key: attempt::Completion<
            '_,
            'd,
            ID,
            &mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
        >,
        conn: conn::Id<'d, ID>,
        wake: wake::RootWaker<'d>,
    ) {
        if self.conns.activate(conn, wake) == Activation::Rejected {
            self.complete(key, Outcome::Activation);
            return;
        }
        self.complete(key, Outcome::Connected(conn));
    }
}

pub type Machine<'scope, 'w, 'd, ID, T, W> = engine::Machine<
    'w,
    'd,
    ID,
    &'scope Port<'w, 'd, T, W, ID>,
    &'scope mailbox::Domain<'d, T, (), Outcome<'d, ID, open::Error<'w, W>>, ID>,
    env::Bundle<T, W, timing::Balanced>,
    side::Disabled,
    failures::Root,
>;

pub struct Handle<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    port: &'scope Port<'w, 'd, T, W, ID>,
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Copy for Handle<'_, '_, '_, T, W, ID> {}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Clone for Handle<'_, '_, '_, T, W, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity>
    Handle<'scope, 'w, 'd, T, W, ID>
{
    pub fn connect(self, addr: T::Addr) -> Connect<'scope, 'w, 'd, T, W, ID> {
        Connect::new(self, addr)
    }
}

const _: () = assert!(
    mem::size_of::<ConnectError<'static, open::Error<'static, wire::Identity>>>()
        <= 4 * mem::size_of::<usize>()
);
const _: () = assert!(
    mem::size_of::<Outcome<'static, KeyTag<0>, open::Error<'static, wire::Identity>>>()
        == 3 * mem::size_of::<usize>()
);
const _: () = assert!(
    mem::size_of::<Connect<'static, 'static, 'static, net::tcp::Tcp, wire::Identity>>()
        == 5 * mem::size_of::<usize>()
);
