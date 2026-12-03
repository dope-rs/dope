use std::{num::NonZero, ops::ControlFlow};

use dope_core::io::transfer;
use dope_manifold::{
    app::receive,
    client::session::codec::{
        self, Codec,
        staging::{Buffered, Limit},
        storage,
    },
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

impl Codec for Decode {
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(2, 2)
    }

    type State<'d> = State;

    type Storage<S> = Storage<S>;

    fn input<'d, S>(&self, source: S, _: resident::Budget<'d>) -> (Storage<S>, State) {
        let state = State { parses: 0 };
        (
            Storage {
                source,
                partials: 0,
            },
            state,
        )
    }

    fn source<S: buffer::raw::Source>(storage: &Storage<S>) -> &S {
        &storage.source
    }
    fn edit<S>(storage: &mut Storage<S>) -> storage::Edit<'_, S> {
        storage::Edit::new(&mut storage.source)
    }

    fn restart<'a, 'd, S>(&self, storage: &'a mut Storage<S>, _: &State) -> storage::Edit<'a, S> {
        storage.partials = 0;
        Self::edit(storage)
    }
}

impl Decode {
    pub(super) fn decode<'input, 'd, S>(
        &self,
        storage: &'input mut Storage<S>,
        state: &mut State,
        limit: Limit,
    ) -> ControlFlow<
        Result<bool, receive::Failure>,
        Result<
            (
                Head,
                buffer::raw::Input<&'input mut S, scope::Prefix<{ transfer::MAX_BYTES as u32 }>>,
            ),
            Error,
        >,
    >
    where
        S: hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        if storage.source.as_ref() == b"P" || storage.source.as_ref() == b"Q" {
            if storage.partials != 0 {
                return ControlFlow::Continue(Err(Error::Prefix(storage.partials)));
            }
            storage.partials += 1;
            if storage.source.as_ref() == b"P" {
                let input = match buffer::raw::Input::from(&mut storage.source).try_prefix::<{
                    transfer::MAX_BYTES as u32
                }>(
                    0,
                    NonZero::<usize>::MIN,
                ) {
                    Ok(input) => input,
                    Err(cause) => return ControlFlow::Continue(Err(Error::Consume(cause))),
                };
                self.prefix.hit();
                self.growth.hit();
                return ControlFlow::Break(codec::more(input, limit).map(|()| true));
            }
            self.prefix.hit();
            self.growth.hit();
            return ControlFlow::Break(Ok(false));
        }
        let prefixes = self.prefix.hits();
        if storage.partials != prefixes as usize {
            return ControlFlow::Continue(Err(Error::Rebound {
                partials: storage.partials,
                prefixes,
            }));
        }
        state.parses += 1;
        if state.parses > self.attempts.get() {
            return ControlFlow::Continue(Err(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            }));
        }
        let Some(&byte) = storage.source.as_ref().first() else {
            return ControlFlow::Break(Ok(false));
        };
        let count = match byte {
            b'H' => NonZero::<usize>::MIN,
            b'Q' if storage.source.as_ref() == b"QQ" => NonZero::<usize>::MIN.saturating_add(1),
            _ => return ControlFlow::Continue(Err(Error::Head(byte))),
        };
        let input = match buffer::raw::Input::from(&mut storage.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => return ControlFlow::Continue(Err(Error::Consume(cause))),
        };
        let head = Head {
            suffix: input
                .as_parts()
                .0
                .as_ref()
                .as_ptr()
                .wrapping_add(count.get()),
        };
        ControlFlow::Continue(Ok((head, input)))
    }

    pub(super) fn finish(&self, state: &State) -> Result<(), Error> {
        if state.parses > self.attempts.get() {
            Err(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            })
        } else {
            Ok(())
        }
    }
}
