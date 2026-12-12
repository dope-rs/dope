use std::{cell::Cell, convert::Infallible, marker::PhantomData, option, rc::Rc};

use dope::core::io::transfer;
use dope::core::io::transfer::Len;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, publish};
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{domain, failure, open, receive, terminal};
use dope::net;
use dope_core::driver::{receive::Target, route::Identity};
use dope_test::harness::signals::Gate;
use o3::{
    buffer,
    buffer::{
        hold, pool,
        pool::state,
        storage,
        storage::{Shared, provided},
        write::{consume, consume::Consume, consume::scope},
    },
};

pub const MAX_CONN: usize = 2;
pub const QUEUE_CAP: usize = 256;

#[derive(Default)]
pub struct PooledWire;

pub struct Bootstrap;

pub struct Endpoint {
    pub(crate) pool: pool::Pool,
    pub(crate) seen: Gate,
    pub(crate) limits: Rc<Cell<Option<domain::Limits>>>,
}

impl Endpoint {
    pub fn try_new(seen: Gate) -> Result<Self, pool::CreateError> {
        Ok(Self {
            pool: pool::Pool::<state::Uninit>::try_new(QUEUE_CAP + 1, 1)?,
            seen,
            limits: Rc::new(Cell::new(None)),
        })
    }

    pub fn try_retain(&self, bytes: &[u8]) -> Result<Option<storage::Shared>, consume::Error> {
        let Some(value) = self.pool.try_copy_mut(bytes)? else {
            return Ok(None);
        };
        let value = value.freeze().into_shared();
        if bytes == b"H" {
            self.seen.hit();
        }
        Ok(Some(value))
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, PooledWire, ID> for &'w Endpoint {
    fn try_open(&mut self) -> Result<Option<(&'w Endpoint, ())>, open::Error<'w, PooledWire>> {
        Ok(Some((*self, ())))
    }
}

impl domain::Bootstrap<PooledWire> for Bootstrap {
    fn try_runtime<'w, 'd, ID: Identity + 'w>(
        limits: domain::Limits,
        owner: <PooledWire as wire::Spec>::Binding<'w, ID>,
    ) -> Result<<PooledWire as wire::Spec>::Runtime<'w, 'd, ID>, net::Resource>
    where
        PooledWire: 'w,
        'd: 'w,
    {
        owner.limits.set(Some(limits));
        Ok(owner)
    }
}

#[repr(transparent)]
pub struct Cursor<A = provided::raw::Open>(pub(crate) storage::Shared, PhantomData<A>);

impl<'w, 'd: 'w> receive::Source<'w, 'd> for Cursor {
    type Billed<A: provided::raw::Bill + 'w> = Cursor<A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Cursor<A>, G) {
        (Cursor(self.0, PhantomData), guard)
    }
}

// SAFETY: the default admits the Shared slice; consumption preserves its exact suffix.
unsafe impl<'d, A> receive::raw::Cursor<'d> for Cursor<A> {}

impl<A> transfer::Length for Cursor<A> {
    fn len(&self) -> transfer::Len {
        Len::prefix(self.0.len(), Len::MAX)
    }
}

impl<A> buffer::Residency for Cursor<A> {
    fn resident(&self) -> usize {
        0
    }
}

// SAFETY: the cursor exposes the same borrowed slice; default retention only copies it.
unsafe impl<'d, A: provided::raw::Bill> hold::raw::Retain<'d> for Cursor<A> {
    type Payer = A::Payer;
}

impl<A> AsRef<[u8]> for Cursor<A> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

// SAFETY: every source view exposes the inner owner's exact current range.
unsafe impl<A> buffer::raw::Consume for Cursor<A> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (cursor, end) = prefix.into_parts();
        // SAFETY: this transparent projection preserves the admitted owner and end.
        <Shared as buffer::raw::Consume>::consume(unsafe {
            buffer::raw::Input::from_parts(&mut cursor.0, end)
        });
    }
}

impl<A> Consume for Cursor<A> {
    fn remaining(&self) -> usize {
        Consume::remaining(&self.0)
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.0.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.0.consume_max(max)
    }
}

pub struct Ingress;

impl Ingress {
    fn finish<'w, 'd: 'w>(
        chunk: Result<Option<storage::Shared>, consume::Error>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, PooledWire>, impl Target<'d>>,
    ) -> Option<storage::Shared> {
        match chunk {
            Ok(chunk) => chunk,
            Err(cause) => {
                end.terminal(Terminal::Failed(terminal::Error::from_cause(cause)));
                None
            }
        }
    }
}

impl receive::Policy<PooledWire> for Ingress {
    type Batch<'a>
        = option::IntoIter<storage::Shared>
    where
        Self: 'a;
    type Cursor<'w, 'd>
        = Cursor
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, PooledWire, provided::raw::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = ();
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        pool: &'a mut &'w Endpoint,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, PooledWire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        PooledWire: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        Self::finish(pool.try_retain(bytes), end).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        pool: &'a mut &'w Endpoint,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, PooledWire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        PooledWire: 'w,
        'd: 'w,
        'w: 'a,
    {
        let chunk = {
            let bytes = bytes;
            pool.try_retain(bytes.as_ref())
        };
        Self::finish(chunk, end)
            .map(|value| Cursor(value, PhantomData))
            .map(receive::Chunk::from_raw)
    }
}

impl failure::Errors<failure::Terminal> for PooledWire {
    type Error<'d> = consume::Error;
}

impl wire::Spec for PooledWire {
    type Connection<'d, ID: Identity + 'd> = &'d Endpoint;
    type Storage<ID: Identity> = Endpoint;
    type Binding<'d, ID: Identity + 'd> = &'d Endpoint;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = &'w Endpoint
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Bootstrap;
    type Receive = Ingress;
}

impl<ID: Identity> domain::Plan<PooledWire, ID> for () {
    type Error = Infallible;

    fn bind<'d>(self, owner: &'d Endpoint) -> Result<&'d Endpoint, Self::Error>
    where
        PooledWire: 'd,
        ID: 'd,
    {
        Ok(owner)
    }
}
