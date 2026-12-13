use std::{convert::Infallible, option};

use crate::common::network::Cursor;
use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::{eof, mode, publish};
use dope::manifold::network::wire::terminal::Terminal;
use dope::manifold::network::wire::{domain, failure, open, receive, terminal};
use dope::net;
use dope_core::driver::{receive::Target, route::Identity};
use dope_test::harness::signals::Gate;
use o3::buffer::{
    pool,
    pool::state,
    storage::{Shared, provided},
    write::consume,
};

pub const MAX_CONN: usize = 2;
pub const QUEUE_CAP: usize = 256;

pub struct PooledWire {
    pool: pool::Pool,
    seen: Gate,
}

impl PooledWire {
    pub fn try_new(seen: Gate) -> Result<Self, pool::CreateError> {
        Ok(Self {
            pool: pool::Pool::<state::Uninit>::try_new(QUEUE_CAP + 1, 1)?,
            seen,
        })
    }

    fn try_retain(&self, bytes: &[u8]) -> Result<Option<Shared>, consume::Error> {
        let Some(value) = self.pool.try_copy_mut(bytes)? else {
            return Ok(None);
        };
        let value = value.freeze().into_shared();
        if bytes == b"H" {
            self.seen.hit();
        }
        Ok(Some(value))
    }

    fn finish<'w, 'd: 'w>(
        chunk: Result<Option<Shared>, consume::Error>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, PooledWire>, impl Target<'d>>,
    ) -> Option<Shared> {
        match chunk {
            Ok(chunk) => chunk,
            Err(cause) => {
                end.terminal(Terminal::Failed(terminal::Error::from_cause(cause)));
                None
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, PooledWire, ID> for &'w PooledWire {
    fn try_open(&mut self) -> Result<Option<(&'w PooledWire, ())>, open::Error<'w, PooledWire>> {
        Ok(Some((*self, ())))
    }
}

impl domain::Bootstrap<PooledWire> for PooledWire {
    fn try_runtime<'w, 'd, ID: Identity + 'w>(
        limits: domain::Limits,
        owner: &'w Self,
    ) -> Result<&'w Self, net::Resource>
    where
        PooledWire: 'w,
        'd: 'w,
    {
        assert!(limits.retained.slots >= QUEUE_CAP);
        assert_eq!(limits.receive_len.into_nonzero().get(), 1);
        Ok(owner)
    }
}

impl receive::Policy<PooledWire> for PooledWire {
    type Batch<'a> = option::IntoIter<Shared>;
    type Cursor<'w, 'd>
        = Cursor<Shared>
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
        pool: &'a mut &'w Self,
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
        pool: &'a mut &'w Self,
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
            .map(|value| Cursor::new(value, ()))
            .map(receive::Chunk::from_raw)
    }
}

impl failure::Errors<failure::Terminal> for PooledWire {
    type Error<'d> = consume::Error;
}

impl wire::Spec for PooledWire {
    type Connection<'d, ID: Identity + 'd> = &'d Self;
    type Storage<ID: Identity> = Self;
    type Binding<'d, ID: Identity + 'd> = &'d Self;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = &'w Self
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = Self;
}

impl<ID: Identity> domain::Plan<PooledWire, ID> for () {
    type Error = Infallible;

    fn bind<'d>(self, owner: &'d PooledWire) -> Result<&'d PooledWire, Self::Error>
    where
        PooledWire: 'd,
        ID: 'd,
    {
        Ok(owner)
    }
}
