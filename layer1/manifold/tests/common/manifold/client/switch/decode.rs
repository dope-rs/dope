use std::{num::NonZero, task::Poll};

use crate::common::manifold::client::{self, Report};

use dope_core::{driver::route::KeyTag, io::transfer};
use dope_manifold::{
    app::receive,
    client::{
        close,
        session::{
            self,
            codec::{
                Codec,
                staging::{Buffered, Limit},
                storage,
            },
            response::work,
        },
    },
    network::wire,
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::buffer::{
    self, hold,
    resident::{self, staging},
    write::consume::scope,
};

pub struct Decode {
    pub(crate) attempts: NonZero<usize>,
    pub(crate) prefix: Gate,
    pub(crate) growth: Gate,
}

pub struct Storage<S> {
    pub(super) source: S,
    partials: usize,
}

impl<S> storage::Access<S> for Storage<S> {
    fn source(&self) -> &S {
        &self.source
    }

    fn edit(&mut self) -> storage::Edit<'_, S> {
        storage::Edit::new(&mut self.source)
    }
}

pub struct Head {
    pub(crate) suffix: *const u8,
}

pub struct State {
    pub(crate) parses: usize,
}

#[derive(Debug)]
pub enum Error {
    Head(u8),
    Prefix(usize),
    Rebound {
        partials: usize,
        prefixes: u32,
    },
    Parses {
        actual: usize,
        allowed: NonZero<usize>,
    },
    Consume(scope::Error),
}

pub(super) enum Partial {
    Input,
    Growth(Result<(), receive::Failure>),
    Rejected(Error),
}

impl Partial {
    pub(super) fn resume<'w, 'd: 'w, W: wire::Spec + 'd, N: session::Parser<'w, 'd, W>>(
        self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, N, W>,
        close: &impl close::Request,
        audit: &Report,
    ) -> Result<bool, receive::Failure> {
        match self {
            Self::Input => {
                let next = input.wait(None);
                input.direct();
                next
            }
            Self::Growth(result) => {
                input.direct();
                result?;
                input.preserve()?;
                Ok(true)
            }
            Self::Rejected(cause) => {
                audit.faults.record(client::Error::Decode(cause));
                input.direct();
                close.request(close::Directive::reconnect(close::Reason::Protocol));
                Ok(false)
            }
        }
    }
}

impl Codec for Decode {
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(2, 2)
    }

    type State<'d, P: resident::Payer> = State;

    type Storage<S> = Storage<S>;

    fn input<'d, S, P: resident::Payer>(
        &self,
        source: S,
        _: resident::Budget<'d, P>,
    ) -> (Storage<S>, State) {
        let state = State { parses: 0 };
        (
            Storage {
                source,
                partials: 0,
            },
            state,
        )
    }

    fn restart<'a, 'd, S, P: resident::Payer>(
        &self,
        storage: &'a mut Storage<S>,
        _: &State,
    ) -> storage::Edit<'a, S> {
        storage.partials = 0;
        storage::Access::edit(storage)
    }
}

impl Decode {
    pub(super) fn decode<'input, 'd, S>(
        &self,
        storage: &'input mut Storage<S>,
        state: &mut State,
        limit: Limit,
    ) -> Result<super::Parsed<'input, S, Head>, Partial>
    where
        S: hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        if let [prefix @ (b'P' | b'Q')] = storage.source.as_ref() {
            if storage.partials != 0 {
                return Err(Partial::Rejected(Error::Prefix(storage.partials)));
            }
            storage.partials += 1;
            if *prefix == b'P' {
                let input = buffer::raw::Input::from(&mut storage.source)
                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, NonZero::<usize>::MIN)
                    .map_err(|cause| Partial::Rejected(Error::Consume(cause)))?;
                self.prefix.hit();
                self.growth.hit();
                return Err(Partial::Growth(limit.more(input)));
            }
            self.prefix.hit();
            self.growth.hit();
            return Err(Partial::Input);
        }
        let prefixes = self.prefix.hits();
        if storage.partials != prefixes as usize {
            return Err(Partial::Rejected(Error::Rebound {
                partials: storage.partials,
                prefixes,
            }));
        }
        state.parses += 1;
        self.check(state).map_err(Partial::Rejected)?;
        let Some(&byte) = storage.source.as_ref().first() else {
            return Err(Partial::Input);
        };
        let count = match byte {
            b'H' => NonZero::<usize>::MIN,
            b'Q' if storage.source.as_ref() == b"QQ" => NonZero::<usize>::MIN.saturating_add(1),
            _ => return Err(Partial::Rejected(Error::Head(byte))),
        };
        let input = buffer::raw::Input::from(&mut storage.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            .map_err(|cause| Partial::Rejected(Error::Consume(cause)))?;
        let head = Head {
            suffix: input
                .as_parts()
                .0
                .as_ref()
                .as_ptr()
                .wrapping_add(count.get()),
        };
        Ok((head, input))
    }

    fn check(&self, state: &State) -> Result<(), Error> {
        if state.parses > self.attempts.get() {
            Err(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            })
        } else {
            Ok(())
        }
    }

    pub(super) fn finish<
        'w,
        'd: 'w,
        W: wire::Spec + 'd,
        N: session::Parser<'w, 'd, W, Codec = Self>,
    >(
        &self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, N, W>,
        work: &mut impl work::Admission,
        close: &impl close::Request,
        audit: &Report,
    ) -> Poll<()> {
        if input.admit(work).is_pending() {
            return Poll::Pending;
        }
        if let Err(cause) = self.check(input.parts().1) {
            audit.faults.record(client::Error::Decode(cause));
            input.clear(self);
            close.request(close::Directive::reconnect(close::Reason::Protocol));
        } else {
            input.clear(self);
        }
        Poll::Ready(())
    }
}
