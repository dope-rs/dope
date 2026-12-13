use crate::tls::{
    Cursor, SendPool, Tls, endpoint,
    output::{self, sealed::Storage},
    roles,
};
use crate::{error, staging};
use dope::core::{driver::route, io::transfer};
use dope::manifold::network::wire::{
    send::{self, progress},
    terminal,
};
use o3::{
    base::marker::ThreadBound,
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
    pub(super) pool: &'d SendPool,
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
        pool: &'d SendPool,
        lease: Lease<quota::Return<'d>, lease::Open>,
        mut send: Storage<'d>,
    ) -> Result<(Self, Storage<'d>), error::Error> {
        let mut conn = Self {
            native,
            pool,
            peer_closed: false,
            local_closed: false,
            failed: false,
            _lease: lease,
            _thread: ThreadBound::NEW,
            role: marker::PhantomData,
        };
        if conn.native.wants_write() {
            let Some(out) = send.buffer.get_mut() else {
                return Err(error::Error::BufferUnavailable);
            };
            output::drain(&mut conn.native, out, true)?;
        } else {
            send = Storage::default();
        }
        Ok((conn, send))
    }

    pub(crate) fn can_write(&self) -> bool {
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
        let pending = self.native.wants_write();
        output::drain(&mut self.native, out, pending)
    }

    pub(super) fn drain(
        &mut self,
        out: &mut Cursor<'d>,
        pending: bool,
    ) -> Result<(), error::Error> {
        let result = output::drain(&mut self.native, out, pending);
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
        let mut writable = self.can_write();
        let limit = transfer::Len::fixed::<{ staging::MAX_PLAINTEXT }>();
        loop {
            self.drain(out, self.native.wants_write())?;
            if !writable || out.spare_len() < staging::MAX_TLS_RECORD {
                return Ok(());
            }
            writable = match input.write_to(limit, &mut self.native.writer()) {
                Ok(n) => n != 0 && !input.is_empty(),
                Err(cause) => {
                    self.failed = true;
                    return Err(error::Error::Io(cause));
                }
            };
        }
    }

    pub(crate) fn update_keys(&mut self) -> Result<(), crate::Error> {
        if self.native.writer().write(&[])? != 0 {
            return Err(crate::Error::InvalidBufferProgress);
        }
        Ok(())
    }

    pub(super) fn prepare_send(&mut self) -> Result<bool, crate::Error> {
        if self.native.wants_write() {
            return Ok(true);
        }
        if !self.can_write() {
            return Ok(false);
        }
        match self.update_keys() {
            Ok(()) => Ok(self.native.wants_write()),
            Err(cause) => {
                self.failed = true;
                Err(cause)
            }
        }
    }

    pub(super) fn resume<P: endpoint::ReceivePool>(
        &mut self,
        send: &mut Storage<'d>,
        end: terminal::Drain<'_, 'd, Tls<R, P>>,
    ) -> Poll<()> {
        match self.prepare_send() {
            Err(cause) => end.fail(cause),
            Ok(true) => {
                let Some(out) = send.try_buffer(self.pool) else {
                    return Poll::Pending;
                };
                if out.is_empty()
                    && let Err(cause) = output::refill(&mut self.native, out)
                {
                    self.failed = true;
                    end.fail(cause);
                }
            }
            Ok(false) => {}
        }
        Poll::Ready(())
    }
}

const _: () = assert!(size_of::<Connection<'_>>() <= 4_096);
