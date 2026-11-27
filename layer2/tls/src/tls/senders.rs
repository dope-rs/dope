use dope::core::{driver::route, io::transfer};
use dope::manifold::network::wire::{send, terminal};
use o3::buffer::{pool, write::consume};
use send::{progress, reclaim, Store as _};
use std::{io::Write as _, task::Poll};
use crate::{staging, tls::{self, roles, endpoint}};

impl<R: roles::Protocol> send::Policy<tls::Tls<R>> for tls::Tls<R> {
    type Reclaim = reclaim::OnSubmit;

    fn has_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(
        run: &endpoint::Runtime<'w, 'd, R, ID>,
    ) -> bool where tls::Tls<R>: 'w {
        run.buffers.send.available() != 0
    }

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: route::Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Self>, plain: I,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
    ) -> send::Handoff<Self::Reclaim> {
        let mut input = progress::Input::new(plain);
        let (wire, send) = ready.parts();
        if input.is_empty() && send.as_slice().is_empty() && !wire.native.wants_write() {
            return ready.submit_transformed::<_, false>(input);
        }
        let Some(egress) = wire.try_buffer(send) else { return ready.waiting(); };
        let cause = 'encode: {
            if let Some(cause) = wire.drain(egress) { break 'encode Some(cause); }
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
                    if written == 0 { break; }
                }
            }
            None
        };
        send.drop_empty();
        match cause {
            Some(cause) => {
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(cause)));
                ready.submit_transformed::<_, true>(input)
            }
            None => ready.submit_transformed::<_, false>(input),
        }
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: route::Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Self>, sent: send::Sent,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
    ) -> (send::Progress, send::Availability) {
        ready.completed(sent);
        let (wire, send) = ready.parts();
        let Some(egress) = send.buffer_mut() else {
            return (ready.submit_buffered::<false>(), send::Availability::Unchanged);
        };
        let cause = wire.refill(egress);
        let free = send.free_empty();
        let progress = match cause {
            Some(cause) => {
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(cause)));
                ready.submit_buffered::<true>()
            }
            None => ready.submit_buffered::<false>(),
        };
        (progress, free)
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: route::Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Self>, sent: send::Sent,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (send::Progress, send::Availability) {
        ready.completed(sent);
        let (wire, send) = ready.parts();
        if wire.resume(send, end).is_pending() {
            let progress = if ready.is_discarded() { send::Progress::Discarded } else { ready.wait() };
            return (progress, send::Availability::Unchanged);
        }
        let free = send.free_empty();
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.submit_buffered::<true>()
        };
        (progress, free)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: route::Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Self>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
    ) -> send::Progress {
        let (wire, send) = ready.parts();
        if send.as_slice().is_empty() && !wire.native.wants_write() {
            return ready.submit_buffered::<false>();
        }
        let Some(egress) = wire.try_buffer(send) else { return ready.wait(); };
        let cause = wire.drain(egress);
        send.drop_empty();
        match cause {
            Some(cause) => {
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(cause)));
                ready.submit_buffered::<true>()
            }
            None => ready.submit_buffered::<false>(),
        }
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: route::Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Self>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> send::Progress {
        let (wire, send) = ready.parts();
        if wire.resume(send, end).is_pending() { return ready.wait(); }
        send.drop_empty();
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: route::Identity + 'w>(
        mut ready: send::Seal<'a, 'w, 'd, ID, Self>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Self>>,
    ) -> send::Progress {
        let (wire, send) = ready.parts();
        let Some(buffer) = wire.try_buffer(send) else { return ready.wait(); };
        let result = wire.seal_close(buffer);
        send.drop_empty();
        match result {
            Err(cause) => {
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(cause)));
                ready.submit_buffered::<true>()
            }
            Ok(()) => ready.submit_buffered::<false>(),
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
        &mut self, send: &mut tls::SendState<'d>,
        end: Option<terminal::Drain<'_, 'd, tls::Tls<R>>>,
    ) -> Poll<()> {
        let Some(end) = end else { return Poll::Ready(()); };
        if let Err(cause) = self.publish_update() {
            self.failed = true;
            end.fail(cause);
            return Poll::Ready(());
        }
        if !self.native.wants_write() { return Poll::Ready(()); }
        let Some(egress) = self.try_buffer(send) else { return Poll::Pending; };
        if egress.is_empty() && let Some(cause) = self.drain(egress) { end.fail(cause); }
        Poll::Ready(())
    }

    fn refill(
        &mut self, output: &mut pool::Cursor<pool::Layout, pool::Borrowed<'d>>,
    ) -> Option<crate::Error> {
        if !output.is_empty() { return None; }
        if let Err(cause) = self.publish_update() {
            self.failed = true;
            return Some(cause);
        }
        self.drain(output)
    }
}
