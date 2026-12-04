use crate::tls::endpoint::{Bound, Pools, Runtime, Sessions};
use crate::tls::receive::{Batch, Transaction, release, stream::Retained, waiters};
use crate::{
    error,
    state::{self, buffers, direct, staged},
};
use dope::core::driver::{route, route::table::conn::Capacity};
use dope::core::io::transfer;
use dope::manifold::network::conn::pool::recv::storage;
use dope::manifold::network::wire::{
    self, domain, failure,
    receive::{Chunk, Policy, eof, mode, publish, reserve},
    send::{self, Store as _, progress, reclaim},
    terminal,
};
use dope::net;
use o3::{
    buffer::pool,
    mem::{Lease, lease, quota},
};
use reserve::{Resource, Resources as _};
use std::{marker, task::Poll};

pub mod client;
pub mod conn;
pub mod endpoint;
pub mod output;
#[doc(hidden)]
pub mod receive;
pub mod roles;

use crate::tls::conn::Connection;

type Cursor<'d> = pool::Cursor<pool::Layout, pool::Borrowed<'d>>;
type Buffered<'a, 'd> = Lease<output::Vacant<'a, 'd>, lease::Open>;

impl<R: roles::Protocol> failure::Errors<failure::Open> for Tls<R> {
    type Error<'d>
        = error::Error
    where
        Self: 'd;
}
impl<R: roles::Protocol> failure::Errors<failure::Terminal> for Tls<R> {
    type Error<'d>
        = error::Error
    where
        Self: 'd;
}
pub struct Tls<R: roles::Protocol = rustls::ServerConnection>(marker::PhantomData<R>);

impl<R: roles::Protocol> wire::Spec for Tls<R> {
    type Connection<'d, ID: route::Identity + 'd>
        = Connection<'d, R, ID>
    where
        Self: 'd;
    type Storage<ID: route::Identity> = endpoint::Sessions<R, ID>;
    type Binding<'d, ID: route::Identity + 'd>
        = endpoint::Bound<'d, R, ID>
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = endpoint::Runtime<'w, 'd, R, ID>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = output::Storage<'d>
    where
        Self: 'd;
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Possible;
    type Bootstrap = Self;
    type Receive = Self;
    type Reclaim = reclaim::OnSubmit;

    fn has_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(
        run: &endpoint::Runtime<'w, 'd, R, ID>,
    ) -> bool
    where
        Self: 'w,
    {
        run.buffers.send.available() != 0
    }

    fn encode<'input, 'w, ID: route::Identity + 'w, I: send::Source<'input>>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if input.is_empty() && send.as_slice().is_empty() && !wire.native.wants_write() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = send.try_buffer(&wire.buffers.send) else {
            return Poll::Pending;
        };
        let result = wire.encode(egress, input);
        let _ = send.free_empty();
        Poll::Ready(result.map_err(terminal::Error::from_cause))
    }

    fn after_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
        sent: transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(send, sent);
        let Some(egress) = send.buffer.as_mut() else {
            return (Ok(()), send::Availability::Unchanged);
        };
        let result = wire.refill(egress).map_err(terminal::Error::from_cause);
        (result, send.free_empty())
    }

    fn settle_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
        sent: transfer::Len,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(send, sent);
        wire.settle(send, end)
    }

    fn flush_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if send.as_slice().is_empty() && !wire.native.wants_write() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = send.try_buffer(&wire.buffers.send) else {
            return Poll::Pending;
        };
        let result = wire.drain(egress);
        let _ = send.free_empty();
        Poll::Ready(result.map_err(terminal::Error::from_cause))
    }

    fn drain_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        wire.settle(send, end).0
    }

    fn close_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut output::Storage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let Some(buffer) = send.try_buffer(&wire.buffers.send) else {
            return Poll::Pending;
        };
        let result = wire.seal_close(buffer);
        let _ = send.free_empty();
        Poll::Ready(result.map_err(terminal::Error::from_cause))
    }

    fn protocol<'a, 'w, ID: route::Identity + 'w>(
        conn: &'a Self::Connection<'w, ID>,
    ) -> Poll<Option<&'a [u8]>>
    where
        Self: 'w,
    {
        if !conn.native.is_handshaking() {
            Poll::Ready(conn.native.alpn_protocol())
        } else {
            Poll::Pending
        }
    }
}

impl<R: roles::Protocol> domain::Allocate<Tls<R>> for Tls<R> {
    fn try_storage<ID: route::Identity>(cap: Capacity) -> Result<Sessions<R, ID>, net::Resource> {
        Ok(Sessions::from_count(cap.entries()))
    }
}

impl<R: roles::Protocol> domain::Bootstrap<Tls<R>> for Tls<R> {
    fn try_runtime<'w, 'd, ID: route::Identity + 'w>(
        limits: domain::Limits,
        bound: Bound<'w, R, ID>,
    ) -> Result<Runtime<'w, 'd, R, ID>, net::Resource>
    where
        Tls<R>: 'w,
        'd: 'w,
    {
        let layout = bound.plan.layout(limits)?;
        let Bound {
            role,
            storage: store,
            ..
        } = bound;
        if store.buffers.get().is_some() {
            return Err(net::Resource::Binding(net::BindingError::AlreadyBound));
        }
        let init = Pools {
            sessions: quota::Ledger::new(store.capacity.get()),
            recv: match layout.growing {
                Some(warm) => buffers::Receive::Growing(
                    pool::Growing::try_warm(layout.recv, warm).map_err(net::Resource::Pool)?,
                ),
                None => buffers::Receive::Fixed(
                    pool::Pool::try_from(layout.recv).map_err(net::Resource::Exhausted)?,
                ),
            },
            send: pool::Pool::try_from(layout.send).map_err(net::Resource::Exhausted)?,
        };
        let (waiters, init) = (
            waiters::Queue::try_new(limits.connections()).map_err(net::Resource::Queue)?,
            init,
        );
        if store.buffers.get().is_some() {
            return Err(net::Resource::Binding(net::BindingError::AlreadyBound));
        }
        let pools = store.buffers.get_or_init(|| init);
        Ok(Runtime {
            pending: None,
            buffers: pools,
            waiters,
            role,
        })
    }
}

impl<R: roles::Protocol> reserve::Kind<Tls<R>> for Tls<R> {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w>
        = terminal::Error<'w, Tls<R>>
    where
        Tls<R>: 'w;
    type Block<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<waiters::Blocked<'a, 'd, ID>>
    where
        Tls<R>: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: route::Identity + 'w>
        = Transaction<'a, 'w, 'd, R, ID>
    where
        Tls<R>: 'w,
        'd: 'w,
        'w: 'a;

    /// Submitted ciphertext keeps its send owner until completion; receiving
    /// defers new native TLS output to after_send, preserving wire order.
    fn reserve<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut Connection<'w, R, ID>,
        send: Option<&'a mut output::Storage<'w>>,
        run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID, M>,
        terminal::Error<'w, Tls<R>>,
    >
    where
        Tls<R>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let recv = match wire.buffers.recv.try_reserve() {
            Ok(Some(recv)) => recv,
            Ok(None) => {
                return reserve::Outcome::Blocked(reserve::Waiting(waiters::Blocked {
                    waiters: &mut run.waiters,
                    kind: Resource::Recv,
                }));
            }
            Err(cause) => {
                wire.failed = true;
                return reserve::Outcome::Failed(terminal::Error::from_cause(
                    error::Error::Allocation(cause.into()),
                ));
            }
        };
        let send = if let (true, Some(send)) = (wire.native.is_handshaking(), send) {
            let Some(send) = send.reserve(&wire.buffers.send) else {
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
        run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
    ) -> Option<impl reserve::Resources<'d, ID> + 'a>
    where
        Tls<R>: 'w,
        'w: 'a,
    {
        Some(&mut run.waiters)
    }
}

impl<R: roles::Protocol> Policy<Tls<R>> for Tls<R> {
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
        = Chunk<'w, 'd, Tls<R>, mode::Disabled>
    where
        Self: 'w,
        'd: 'w;
    type Publication = publish::Decoded;
    type Eof = eof::State;
    type Reserve = Self;
    type Credit = mode::Enabled;
    type Discard = mode::Disabled;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        txn: Transaction<'a, 'w, 'd, R, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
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
        let (staged::Output { chunk, control }, plain) = direct::Input::owned(wire, bytes, recv);
        let released = chunk.is_none();
        let output = Batch {
            owned: chunk,
            plain: plain.into_chunk(),
        };
        finish(wire, send, run, control, released, end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        txn: Transaction<'a, 'w, 'd, R, ID>,
        bytes: crate::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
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
        let (
            staged::Output {
                chunk,
                control: mut result,
            },
            plain,
        ) = direct::Input::owned(wire, bytes, recv);
        let mut released = chunk.is_none();
        let output = match Retained::try_new(chunk, direct::Cursor::new(plain)) {
            Ok(output) => output,
            Err(cause) => {
                wire.failed = true;
                released = true;
                if result.is_ok() {
                    result = Err(cause);
                }
                None
            }
        };
        finish(wire, send, run, result, released, end);
        output.map(Chunk::from_raw)
    }
}

impl<R: roles::Protocol> eof::Eof<Tls<R>> for Tls<R> {
    fn eof<'w, 'd: 'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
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

fn finish<'a, 'w, 'd: 'w, R: roles::Protocol + 'w, ID: route::Identity + 'w>(
    wire: &'a mut Connection<'w, R, ID>,
    mut send: Option<Buffered<'a, 'w>>,
    run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
    result: Result<(), crate::Error>,
    released: bool,
    end: terminal::Both<'_, 'd, terminal::Error<'w, Tls<R>>>,
) where
    'w: 'a,
{
    let flushed = match send.as_mut() {
        Some(send) => state::drain(&mut wire.native, send.item_mut()),
        None => Ok(()),
    };
    let closed = wire.peer_closed;
    release(send, run, released);
    match result.and(flushed) {
        Ok(()) if closed => end.eof(),
        Ok(()) => {}
        Err(cause) => end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
            cause,
        ))),
    }
}
