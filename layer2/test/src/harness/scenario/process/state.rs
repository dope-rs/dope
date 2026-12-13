use dope_core::{Backend, dope_sys::io::fd::Fd as _};

use crate::harness::scenario::process::Error;
use crate::harness::sealed::native::{self, Handler};

const SIZE: u8 = libc::RLIMIT_FSIZE as u8;

pub(super) struct State {
    limit: libc::rlimit,
    handler: Handler,
}

impl State {
    pub(super) fn try_zero() -> Result<Self, Error> {
        let limit = Backend::try_limit::<SIZE>().map_err(Error::Limit)?;
        let handler = Handler::try_ignore().map_err(Error::Signal)?;
        let capped = libc::rlimit {
            rlim_cur: 0,
            ..limit
        };
        if let Err(limit) = native::try_set(SIZE, &capped) {
            return Err(match handler.try_restore() {
                Ok(()) => Error::Limit(limit),
                Err(signal) => Error::Both { limit, signal },
            });
        }
        Ok(Self { limit, handler })
    }

    pub(super) fn try_reset(self) -> Result<(), Error> {
        let limit = native::try_set(SIZE, &self.limit);
        let signal = self.handler.try_restore();
        match (limit, signal) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) => Err(Error::Limit(error)),
            (Ok(()), Err(error)) => Err(Error::Signal(error)),
            (Err(limit), Err(signal)) => Err(Error::Both { limit, signal }),
        }
    }
}
