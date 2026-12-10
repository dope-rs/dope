use crate::tls::endpoint::{Bound, Pools, ReceivePool, Runtime, Sessions};
use crate::tls::output::sealed::{Storage, Vacant};
use crate::tls::receive::{Batch, Transaction, release, sealed::Retained, waiters};
use crate::{
    error,
    state::{buffers::Reserve, sealed},
};
use dope::core::driver::receive::Target;
use dope::core::driver::{route, route::table::conn::Capacity};
use dope::manifold::network::conn::pool::recv::storage;
use dope::manifold::network::wire::{
    domain, failure,
    receive::{Chunk, Policy, eof, mode, publish, reserve},
    terminal,
};
use dope::net;
use o3::{
    buffer::{pool, pool::owners::Plain, pool::state::Uninit},
    mem::{Lease, lease, quota, slot},
};
use reserve::{Resource, Resources as _};
use std::{marker, mem::MaybeUninit};

pub mod client;
pub mod conn;
pub mod endpoint;
pub mod output;
#[doc(hidden)]
pub mod receive;
pub mod roles;

use crate::tls::conn::Connection;

type SendWidth = pool::Width<{ crate::staging::TLS_STAGING_CAP }>;
type SendPool = pool::Pool<Uninit, Plain<SendWidth>>;
type Cursor<'d> = pool::Cursor<SendWidth, pool::Borrowed<'d>>;
type Buffered<'a, 'd> = Lease<Vacant<'a, 'd>, lease::Open>;

impl<R: roles::Protocol, P: ReceivePool> failure::Errors<failure::Open> for Tls<R, P> {
    type Error<'d>
        = error::Error
    where
        Self: 'd;
}
impl<R: roles::Protocol, P: ReceivePool> failure::Errors<failure::Terminal> for Tls<R, P> {
    type Error<'d>
        = error::Error
    where
        Self: 'd;
}
pub struct Tls<R: roles::Protocol = rustls::ServerConnection, P: ReceivePool = pool::Pool>(
    marker::PhantomData<(R, fn() -> P)>,
);

impl<R: roles::Protocol, P: ReceivePool> domain::Allocate<Tls<R, P>> for Tls<R, P> {
    fn try_storage<ID: route::Identity>(
        cap: Capacity,
    ) -> Result<Sessions<R, ID, P>, net::Resource> {
        Ok(Sessions::from_count(cap.entries()))
    }
}

impl<R: roles::Protocol, P: ReceivePool> domain::Bootstrap<Tls<R, P>> for Tls<R, P> {
    fn try_runtime<'w, 'd, ID: route::Identity + 'w>(
        limits: domain::Limits,
        bound: Bound<'w, R, ID, P>,
    ) -> Result<Runtime<'w, 'd, R, ID, P>, net::Resource>
    where
        Tls<R, P>: 'w,
        'd: 'w,
    {
        let Bound { config, storage } = bound;
        let layout = config.plan.layout(limits)?;
        if storage.buffers.get().is_some() {
            return Err(net::Resource::Binding(net::BindingError::AlreadyBound));
        }
        let init = Pools {
            recv: P::try_new(layout.recv, config.warm)?,
            sessions: quota::Ledger::new(storage.capacity.get()),
            send: pool::Pool::try_from(layout.send).map_err(net::Resource::Exhausted)?,
        };
        let waiters =
            waiters::Queue::try_new(limits.connections()).map_err(net::Resource::Queue)?;
        if storage.buffers.set(init).is_err() {
            return Err(net::Resource::Binding(net::BindingError::AlreadyBound));
        }
        let Some(pools) = storage.buffers.get() else {
            unreachable!("pool");
        };
        Ok(Runtime {
            pending: None,
            buffers: pools,
            waiters,
            role: config.role,
        })
    }
}

impl<R: roles::Protocol, P: ReceivePool> reserve::Kind<Tls<R, P>> for Tls<R, P> {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w>
        = terminal::Error<'w, Tls<R, P>>
    where
        Tls<R, P>: 'w;
    type Block<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<waiters::Blocked<'a, 'd, ID>>
    where
        Tls<R, P>: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: route::Identity + 'w>
        = Transaction<'a, 'w, 'd, R, ID, P>
    where
        Tls<R, P>: 'w,
        'd: 'w,
        'w: 'a;

    /// Submitted ciphertext keeps its send owner until completion; receiving
    /// defers new native TLS output to after_send, preserving wire order.
    fn reserve<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut Connection<'w, R, ID>,
        send: Option<&'a mut Storage<'w>>,
        run: &'a mut endpoint::Runtime<'w, 'd, R, ID, P>,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID, M>,
        terminal::Error<'w, Tls<R, P>>,
    >
    where
        Tls<R, P>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let recv = match run.buffers.recv.try_borrow() {
            Ok(Some(recv)) => Reserve(recv),
            Ok(None) => {
                return reserve::Outcome::Blocked(reserve::Waiting(waiters::Blocked {
                    waiters: &mut run.waiters,
                    kind: Resource::Recv,
                }));
            }
            Err(cause) => {
                wire.failed = true;
                return reserve::Outcome::Failed(terminal::Error::from_cause(cause));
            }
        };
        let send = if let (true, Some(send)) = (wire.native.is_handshaking(), send) {
            let Some(send) = send.reserve(wire.pool) else {
                drop(recv);
                run.waiters.wake(Resource::Recv);
                return reserve::Outcome::Blocked(reserve::Waiting(waiters::Blocked {
                    waiters: &mut run.waiters,
                    kind: Resource::Send,
                }));
            };
            Some(send)
        } else {
            None
        };
        reserve::Outcome::Ready(Transaction {
            wire,
            send,
            run,
            recv,
        })
    }
    fn resources<'a, 'w, 'd: 'w, ID: route::Identity + 'w>(
        run: &'a mut endpoint::Runtime<'w, 'd, R, ID, P>,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Tls<R, P>: 'w,
        'w: 'a,
    {
        Some(&mut run.waiters)
    }
}

impl<R: roles::Protocol, P: ReceivePool> Policy<Tls<R, P>> for Tls<R, P> {
    type Batch<'a>
        = Batch<'a>
    where
        Self: 'a;
    type Cursor<'w, 'd>
        = Retained<'w, 'd>
    where
        Self: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = Chunk<'w, 'd, Tls<R, P>, mode::Disabled>
    where
        Self: 'w,
        'd: 'w;
    type Publication = publish::Decoded;
    type Eof = eof::State;
    type Reserve = Self;
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        txn: Transaction<'a, 'w, 'd, R, ID, P>,
        mut bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        Self: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let Transaction {
            wire,
            send,
            run,
            recv,
        } = txn;
        let mut cause = MaybeUninit::uninit();
        let (chunk, result) =
            sealed::read(wire, &mut bytes, recv, slot::raw::Vacant::new(&mut cause));
        let released = chunk.is_none();
        let output = Batch {
            owned: chunk,
            plain: (!bytes.is_empty()).then_some(bytes),
        };
        finish(wire, send, run, result.err(), released, end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        txn: Transaction<'a, 'w, 'd, R, ID, P>,
        mut bytes: crate::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Self: 'w,
        'd: 'w,
        'w: 'a,
    {
        let Transaction {
            wire,
            send,
            run,
            recv,
        } = txn;
        let mut cause = MaybeUninit::uninit();
        let (chunk, mut result) =
            sealed::read(wire, &mut bytes, recv, slot::raw::Vacant::new(&mut cause));
        let plain = bytes.into();
        let (output, released) = match chunk {
            None => (Retained::from_plain(plain), true),
            Some(chunk) => match Retained::try_staged(chunk, plain) {
                Ok(output) => (Some(output), false),
                Err(cause) => {
                    wire.failed = true;
                    if let Ok(vacant) = result {
                        result = Err(vacant.insert(cause));
                    }
                    (None, true)
                }
            },
        };
        finish(wire, send, run, result.err(), released, end);
        output.map(Chunk::from_raw)
    }
}

impl<R: roles::Protocol, P: ReceivePool> eof::Eof<Tls<R, P>> for Tls<R, P> {
    fn eof<'w, 'd: 'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) where
        Self: 'w,
    {
        if let Err(cause) = wire.peer_eof() {
            end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                cause,
            )));
        }
    }
}

fn finish<'a, 'w, 'd: 'w, R: roles::Protocol + 'w, ID: route::Identity + 'w, P: ReceivePool>(
    wire: &'a mut Connection<'w, R, ID>,
    mut send: Option<Buffered<'a, 'w>>,
    run: &'a mut endpoint::Runtime<'w, 'd, R, ID, P>,
    error: Option<slot::Occupied<'_, crate::Error>>,
    released: bool,
    end: terminal::Both<'_, 'd, terminal::Error<'w, Tls<R, P>>, impl Target<'d>>,
) where
    'w: 'a,
{
    let flushed = match send.as_mut() {
        Some(send) => {
            let pending = wire.native.wants_write();
            output::drain(&mut wire.native, send.item_mut(), pending)
        }
        None => Ok(()),
    };
    let closed = wire.peer_closed;
    release(send, run, released);
    let cause = if let Some(cause) = error {
        drop(flushed);
        cause.into_inner()
    } else if let Err(cause) = flushed {
        cause
    } else {
        if closed {
            end.eof();
        }
        return;
    };
    end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
        cause,
    )));
}
