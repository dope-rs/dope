use crate::tls::{Cursor, Tls, endpoint, output, roles};
use crate::{error, staging, state};
use dope::core::{driver::route, io::transfer};
use dope::manifold::network::wire::{
    send::{self, progress},
    terminal,
};
use o3::{
    base::marker::ThreadBound,
    buffer::write::consume,
    mem::{Lease, lease, quota},
};
use std::{
    io::{self, BufRead as _, Write as _},
    marker,
    task::Poll,
};

/// One native TLS connection with its actual worker and storage loans.
#[doc(hidden)]
pub struct Connection<
    'd,
    R: roles::Protocol + 'd = rustls::ServerConnection,
    ID: route::Identity + 'd = route::KeyTag<0>,
> {
    pub(crate) native: R,
    pub(super) buffers: &'d endpoint::Pools,
    pub(crate) peer_closed: bool,
    pub(crate) local_closed: bool,
    pub(crate) failed: bool,
    _lease: Lease<quota::Return<'d>, lease::Open>,
    _thread: ThreadBound,
    role: marker::PhantomData<fn() -> (R, ID)>,
}

impl<'d, R: roles::Protocol + 'd, ID: route::Identity + 'd> Connection<'d, R, ID> {
    pub(super) fn new(
        native: R,
        buffers: &'d endpoint::Pools,
        lease: Lease<quota::Return<'d>, lease::Open>,
        mut send: output::Storage<'d>,
    ) -> Result<(Self, output::Storage<'d>), error::Error> {
        let mut conn = Self {
            native,
            buffers,
            peer_closed: false,
            local_closed: false,
            failed: false,
            _lease: lease,
            _thread: ThreadBound::NEW,
            role: marker::PhantomData,
        };
        if let Some(out) = send.buffer.as_mut() {
            state::drain(&mut conn.native, out)?;
        } else if conn.native.wants_write() {
            return Err(error::Error::BufferUnavailable);
        }
        let _ = send.free_empty();
        Ok((conn, send))
    }

    fn can_write(&self) -> bool {
        !self.failed && !self.local_closed && !self.native.is_handshaking()
    }

    pub(crate) fn peer_eof(&mut self) -> Result<(), error::Error> {
        self.native.read_tls(&mut io::empty())?;
        match self.native.reader().fill_buf() {
            Ok([]) => Ok(()),
            Ok(_) => Err(error::Error::InvalidBufferProgress),
            Err(cause) => {
                self.failed = true;
                Err(error::Error::Io(cause))
            }
        }
    }

    pub(crate) fn seal_close(&mut self, out: &mut Cursor<'d>) -> Result<(), error::Error> {
        if !self.local_closed && !self.failed {
            self.local_closed = true;
            self.native.send_close_notify();
        }
        state::drain(&mut self.native, out)
    }

    pub(super) fn drain(&mut self, out: &mut Cursor<'d>) -> Result<(), error::Error> {
        let result = state::drain(&mut self.native, out);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(super) fn encode<'input, I: send::Source<'input>>(
        &mut self,
        out: &mut Cursor<'d>,
        input: &mut progress::Input<'input, I>,
    ) -> Result<(), error::Error> {
        self.drain(out)?;
        if self.can_write() {
            while !input.is_empty() && out.spare_len() != 0 && !self.native.wants_write() {
                let limit = transfer::Len::fixed::<{ staging::MAX_PLAINTEXT }>();
                let written = match input.write_to(limit, &mut self.native.writer()) {
                    Ok(n) => n,
                    Err(cause) => {
                        self.failed = true;
                        return Err(error::Error::Io(cause));
                    }
                };
                self.drain(out)?;
                if written == 0 {
                    break;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn update(&mut self) -> Result<(), crate::Error> {
        if self.can_write() && !self.native.wants_write() {
            consume::Error::check(self.native.writer().write(&[])?, 0)
                .map_err(|_| crate::Error::InvalidBufferProgress)?;
        }
        Ok(())
    }

    pub(super) fn settle(
        &mut self,
        send: &mut output::Storage<'d>,
        end: Option<terminal::Drain<'_, 'd, Tls<R>>>,
    ) -> (Poll<()>, send::Availability) {
        if let Some(end) = end
            && self.resume(send, end).is_pending()
        {
            return (Poll::Pending, send::Availability::Unchanged);
        }
        (Poll::Ready(()), send.free_empty())
    }

    fn resume(
        &mut self,
        send: &mut output::Storage<'d>,
        end: terminal::Drain<'_, 'd, Tls<R>>,
    ) -> Poll<()> {
        match self.update() {
            Err(cause) => {
                self.failed = true;
                end.fail(cause);
            }
            Ok(()) if self.native.wants_write() => {
                let Some(out) = send.try_buffer(&self.buffers.send) else {
                    return Poll::Pending;
                };
                if out.is_empty()
                    && let Err(cause) = self.drain(out)
                {
                    end.fail(cause);
                }
            }
            Ok(()) => {}
        }
        Poll::Ready(())
    }

    pub(super) fn refill(&mut self, out: &mut Cursor<'d>) -> Result<(), error::Error> {
        if out.is_empty() {
            if let Err(cause) = self.update() {
                self.failed = true;
                return Err(cause);
            }
            self.drain(out)?;
        }
        Ok(())
    }
}

const _: () = assert!(size_of::<Connection<'_>>() <= 4_096);
