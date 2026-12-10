use crate::{
    error,
    tls::{
        Tls,
        conn::Connection,
        endpoint::{self, ReceivePool},
        output::{
            Writer,
            sealed::{Storage, advance},
        },
        roles,
    },
};
use dope::core::driver::receive::Target;
use dope::core::{driver::route, io::transfer};
use dope::manifold::network::wire::{
    self, failure,
    send::{self, Availability, Store as _, progress},
    terminal,
};
use o3::buffer;
use std::{ptr, task::Poll};

impl<R: roles::Protocol, P: ReceivePool> wire::Spec for Tls<R, P> {
    type Connection<'d, ID: route::Identity + 'd>
        = Connection<'d, R, ID>
    where
        Self: 'd;
    type Storage<ID: route::Identity> = endpoint::Sessions<R, ID, P>;
    type Binding<'d, ID: route::Identity + 'd>
        = endpoint::Bound<'d, R, ID, P>
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = endpoint::Runtime<'w, 'd, R, ID, P>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Storage<'d>
    where
        Self: 'd;
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Possible;
    type Bootstrap = Self;
    type Receive = Self;

    fn has_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(
        run: &endpoint::Runtime<'w, 'd, R, ID, P>,
    ) -> bool
    where
        Self: 'w,
    {
        run.buffers.send.available() != 0
    }

    fn encode<'input, 'w, ID: route::Identity + 'w, I: send::Source<'input>>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut Storage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if input.is_empty() && send.view().len().is_zero() && !wire.native.wants_write() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = send.try_buffer(wire.pool) else {
            return Poll::Pending;
        };
        Poll::Ready(
            wire.encode(egress, input)
                .map_err(terminal::Error::from_cause),
        )
    }

    fn after_send<'a, 'turn, 'w, 'd, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        done: send::Complete<'a, Storage<'w>>,
        end: terminal::Send<'turn, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> (
        Option<terminal::Failed<'turn>>,
        send::Availability,
        Option<send::raw::Output<'a, Storage<'w>>>,
    )
    where
        Self: 'w,
    {
        let (send, sent, left) = done.into_parts();
        if let Some(left) = left {
            let Some(cursor) = send.buffer.as_mut() else {
                return (
                    Some(end.fail(error::Error::InvalidBufferProgress)),
                    Availability::Unchanged,
                    None,
                );
            };
            // SAFETY: this completion proves the exact remaining bytes of the original cursor.
            let output =
                unsafe { send::raw::Output::new(advance(cursor, sent.into_raw(), left.widen())) };
            return (None, Availability::Unchanged, Some(output));
        }
        match wire.prepare_send() {
            Ok(true) => {}
            pending => {
                send.buffer = None;
                return (
                    pending.err().map(|cause| end.fail(cause)),
                    Availability::Released,
                    None,
                );
            }
        }
        let store = ptr::from_mut(send);
        // SAFETY: this completion holds the store's exclusive borrow.
        let Some(cursor) = (unsafe { &mut *store }).buffer.as_mut() else {
            return (
                Some(end.fail(error::Error::InvalidBufferProgress)),
                Availability::Unchanged,
                None,
            );
        };
        let mut writer = Writer(cursor.replace());
        let result = writer.fill(&mut wire.native);
        let bytes = writer.0.commit_slice();
        let (free, output) = if bytes.is_empty() {
            // SAFETY: the cursor borrow has ended and there is no returned view.
            unsafe { (*store).buffer = None };
            (Availability::Released, None)
        } else {
            const { assert!(crate::staging::TLS_STAGING_CAP <= transfer::MAX_BYTES) }
            // SAFETY: the empty cursor now holds exactly this nonempty published prefix.
            let output = unsafe {
                send::raw::Output::new(transfer::View::from_chunk(buffer::raw::Chunk::new(bytes)))
            };
            (Availability::Unchanged, Some(output))
        };
        let failed = result.err().map(|cause| {
            wire.failed = true;
            end.fail(cause)
        });
        (failed, free, output)
    }

    fn settle_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut Storage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        if let Some(end) = end
            && wire.resume(send, end).is_pending()
        {
            return (Poll::Pending, send::Availability::Unchanged);
        }
        (Poll::Ready(()), send.free_empty())
    }

    fn flush_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut Storage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let pending = wire.native.wants_write();
        if !pending && send.view().len().is_zero() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = send.try_buffer(wire.pool) else {
            return Poll::Pending;
        };
        let result = wire.drain(egress, pending);
        let _ = send.free_empty();
        Poll::Ready(result.map_err(terminal::Error::from_cause))
    }

    fn drain_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut Storage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        Self::settle_send::<ID>(wire, send, end).0
    }

    fn close_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut Storage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let Some(buffer) = send.try_buffer(wire.pool) else {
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
