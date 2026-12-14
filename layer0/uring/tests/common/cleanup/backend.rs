use dope_sys::io::reactor::submit::Slot;
use std::{fmt::Debug, io, num::NonZero, os::unix::net, task, time::Duration};

use dope::core::ring::tuning;
use dope_sys::{
    Errno,
    engine::{self, Install as _, Port as _, Rejected, admit, ring::config::Build, shutdown},
    memory::{Cleanup as _, Receive},
    table::{reclaim::Kind, token::Tune},
};
use dope_uring::{Backend, reactor::ring::Ready};
use o3::{alloc, base::num::bounded, depot};

use crate::common::cleanup::{self, Echo, Token};

type Storage = <Backend as engine::Native>::Pool;
type Tuning = tuning::Table<NonZero<u64>, 7>;
type Kept = <Backend as engine::Native>::Kept<Token>;
type Freed = <Backend as engine::Native>::Freed<Token>;

#[derive(Debug)]
pub enum Open<C, R> {
    Tuning(alloc::Error),
    Refused(<Backend as engine::Native>::Refuse<Token>),
    Removed((<Backend as engine::Native>::Removed, Slot)),
    Cleanup(C),
    Release(R),
}

impl Open<Kept, Freed> {
    fn kind(&self) -> Open<impl Debug + use<>, impl Debug + use<>> {
        match self {
            Self::Tuning(error) => Open::Tuning(*error),
            Self::Refused(cause) => Open::Refused(*cause),
            Self::Removed(cause) => Open::Removed(*cause),
            Self::Cleanup(state) => Open::Cleanup((state.primary(), state.failure())),
            Self::Release(state) => Open::Release((state.primary(), state.failure())),
        }
    }
}

#[derive(Debug)]
pub enum Pair {
    Socket(io::Error),
    Install(<Backend as engine::Native>::Update),
}

pub struct Owner {
    pub ring: Ready<Token>,
    pub auth: admit::Authority<cleanup::Host>,
    tuning: Tuning,
    storage: Storage,
}

impl Owner {
    pub fn config() -> Build {
        Build {
            submit: NonZero::<u32>::MIN.saturating_add(15),
            complete: NonZero::<u32>::MIN.saturating_add(31),
            defer: false,
            files: bounded::raw::U32::exact::<2>(),
            range: None,
            receive: Receive::fixed::<2, 64>(),
        }
    }

    pub fn try_open(config: Build) -> Result<Self, Box<Open<Kept, Freed>>> {
        let tuning =
            Tuning::try_new(NonZero::<u32>::MIN.saturating_add(1)).map_err(Open::Tuning)?;
        let mut recovery = engine::Recovery::default();
        let opened = <Backend as engine::Native>::try_new::<Token, ()>(config, &mut recovery)
            .map_err(|error| match error {
                Rejected::Refused(cause) => Open::Refused(cause),
                Rejected::Removed(cause) => Open::Removed(cause),
                Rejected::Cleanup(state) => Open::Cleanup(state.into_inner()),
                Rejected::Release(state) => Open::Release(state.into_inner()),
            })?;
        // SAFETY: storage remains owned until this backend completes native shutdown.
        let boot = unsafe { depot::raw::Proof::initialized((opened, cleanup::Host)) };
        let ((ring, storage, _), auth) = admit::Authority::install(boot);
        Ok(Self {
            ring,
            auth,
            tuning,
            storage,
        })
    }

    pub fn try_ready() -> Result<Self, impl Debug> {
        Self::try_open(Self::config()).map_err(|error| error.kind())
    }

    pub fn try_stop(self) -> Result<(), impl shutdown::Cleanup> {
        <Backend as engine::Native>::try_stop(self.ring, self.storage)
    }

    pub fn queued(&mut self) -> u32 {
        self.ring.submission().len().get()
    }

    pub const SLOT: Slot = Slot::from_le([1, 0, 0]);

    pub fn tune() -> Tune<cleanup::Slot> {
        let index = bounded::raw::U32::<0, 0xff_ffff>::exact::<1>();
        Tune::new(index.into())
    }

    pub fn try_pair(&mut self) -> Result<net::UnixStream, Pair> {
        let (socket, peer) = net::UnixStream::pair().map_err(Pair::Socket)?;
        self.ring
            .install(Self::SLOT, socket)
            .map_err(Pair::Install)?;
        Ok(peer)
    }

    pub fn retire(&mut self, kind: &Kind<Echo, Echo>) -> task::Poll<()> {
        let Ok(state) = self.tuning.retire(&mut self.ring, Self::SLOT, kind);
        state
    }

    pub fn try_closed(
        &mut self,
        echo: u64,
        fill: u32,
    ) -> Result<(), <Backend as engine::Native>::Poll> {
        self.ring.submit()?;
        let mut seen = [0; 3];
        for _ in 0..=Self::config().submit.get() {
            self.ring.try_wait(Some(Duration::from_millis(125)))?;
            let Ok(_) = self.ring.refresh();
            while let Some(receipt) = self.ring.pop() {
                let parts = receipt.raw.into_parts();
                let outcome = parts.outcome.unit();
                if parts.token == Token::shutdown() {
                    assert_eq!(outcome, Ok(Ok(())));
                    seen[0] += 1;
                } else if parts.token == Token::cancel_tune(Self::tune()) {
                    assert_eq!(outcome, Ok(Err(Errno::NOT_FOUND)));
                    seen[1] += 1;
                } else {
                    assert_eq!(parts.token.closed(), Some(echo));
                    assert_eq!(outcome, Ok(Ok(())));
                    seen[2] += 1;
                }
            }
            if seen[0] == fill && seen[2] != 0 {
                break;
            }
        }
        assert_eq!((seen[0], seen[2]), (fill, 1));
        assert!(seen[1] <= 1, "successful cancel-all skips its completion");
        Ok(())
    }
}
