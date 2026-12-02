use crate::{
    staging,
    tls::{self, Connection, SendState, Tls, endpoint, roles},
};
use dope::core::{driver::route, io::transfer};
use dope::manifold::network::wire::{self, failure, send, terminal};
use o3::buffer::{pool, write::consume};
use send::{Store as _, progress, reclaim};
use std::{io::Write as _, task::Poll};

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
        = SendState<'d>
    where
        Self: 'd;
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Possible;
    type Bootstrap = Self;
    type Receive = Self;
    type Reclaim = reclaim::OnSubmit;

    fn has_send_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(
        run: &endpoint::Runtime<'w, 'd, R, ID>,
    ) -> bool
    where
        Self: 'w,
    {
        run.buffers.send.available() != 0
    }

    fn encode<'input, 'w, ID: route::Identity + 'w, I: send::Source<'input>>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if input.is_empty() && send.as_slice().is_empty() && !wire.native.wants_write() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = wire.try_buffer(send) else {
            return Poll::Pending;
        };
        let cause = 'encode: {
            if let Some(cause) = wire.drain(egress) {
                break 'encode Some(cause);
            }
            if wire.can_write() {
                while !input.is_empty() && egress.spare_len() != 0 && !wire.native.wants_write() {
                    let limit = transfer::Len::fixed::<{ staging::MAX_PLAINTEXT }>();
                    let written = match input.write_to(limit, &mut wire.native.writer()) {
                        Ok(written) => written,
                        Err(cause) => {
                            wire.failed = true;
                            break 'encode Some(crate::Error::Io(cause));
                        }
                    };
                    if let Some(cause) = wire.drain(egress) {
                        wire.failed = true;
                        break 'encode Some(cause);
                    }
                    if written == 0 {
                        break;
                    }
                }
            }
            None
        };
        send.drop_empty();
        Poll::Ready(match cause {
            Some(cause) => Err(terminal::Error::from_cause(cause)),
            None => Ok(()),
        })
    }

    fn after_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
        sent: transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(send, sent);
        let Some(egress) = send.buffer_mut() else {
            return (Ok(()), send::Availability::Unchanged);
        };
        let cause = wire.refill(egress);
        let free = send.free_empty();
        (
            match cause {
                Some(cause) => Err(terminal::Error::from_cause(cause)),
                None => Ok(()),
            },
            free,
        )
    }

    fn settle_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
        sent: transfer::Len,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(send, sent);
        if wire.resume(send, end).is_pending() {
            return (Poll::Pending, send::Availability::Unchanged);
        }
        let free = send.free_empty();
        (Poll::Ready(()), free)
    }

    fn flush_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if send.as_slice().is_empty() && !wire.native.wants_write() {
            return Poll::Ready(Ok(()));
        }
        let Some(egress) = wire.try_buffer(send) else {
            return Poll::Pending;
        };
        let cause = wire.drain(egress);
        send.drop_empty();
        Poll::Ready(match cause {
            Some(cause) => Err(terminal::Error::from_cause(cause)),
            None => Ok(()),
        })
    }

    fn drain_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        if wire.resume(send, end).is_pending() {
            return Poll::Pending;
        }
        send.drop_empty();
        Poll::Ready(())
    }

    fn close_send<'w, ID: route::Identity + 'w>(
        wire: &mut Connection<'w, R, ID>,
        send: &mut SendState<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let Some(buffer) = wire.try_buffer(send) else {
            return Poll::Pending;
        };
        let result = wire.seal_close(buffer);
        send.drop_empty();
        Poll::Ready(result.map_err(terminal::Error::from_cause))
    }

    fn negotiated_protocol<'a, 'w, ID: route::Identity + 'w>(
        connection: &'a Self::Connection<'w, ID>,
    ) -> std::task::Poll<Option<&'a [u8]>>
    where
        Self: 'w,
    {
        if !connection.native.is_handshaking() {
            std::task::Poll::Ready(connection.native.alpn_protocol())
        } else {
            std::task::Poll::Pending
        }
    }
}

impl<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd> tls::Connection<'d, R, ID> {
    pub(crate) fn publish_update(&mut self) -> Result<(), crate::Error> {
        if self.can_write() && !self.native.wants_write() {
            consume::Error::check(self.native.writer().write(&[])?, 0)
                .map_err(|_| crate::Error::InvalidBufferProgress)?;
        }
        Ok(())
    }

    fn resume(
        &mut self,
        send: &mut tls::SendState<'d>,
        end: Option<terminal::Drain<'_, 'd, tls::Tls<R>>>,
    ) -> Poll<()> {
        let Some(end) = end else {
            return Poll::Ready(());
        };
        if let Err(cause) = self.publish_update() {
            self.failed = true;
            end.fail(cause);
            return Poll::Ready(());
        }
        if !self.native.wants_write() {
            return Poll::Ready(());
        }
        let Some(egress) = self.try_buffer(send) else {
            return Poll::Pending;
        };
        if egress.is_empty()
            && let Some(cause) = self.drain(egress)
        {
            end.fail(cause);
        }
        Poll::Ready(())
    }

    fn refill(
        &mut self,
        output: &mut pool::Cursor<pool::Layout, pool::Borrowed<'d>>,
    ) -> Option<crate::Error> {
        if !output.is_empty() {
            return None;
        }
        if let Err(cause) = self.publish_update() {
            self.failed = true;
            return Some(cause);
        }
        self.drain(output)
    }
}
