use std::num::NonZero;

use dope_core::io::transfer;
use dope_manifold::client::session::{
    codec::{
        self, Codec,
        staging::{Buffered, Limit},
        storage,
    },
    response,
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{
    buffer,
    buffer::{
        hold,
        resident::{self, staging},
        write::consume::scope,
    },
};

use crate::common::{contract::Report, manifold::client::error};

pub struct Decode {
    pub(crate) attempts: NonZero<usize>,
    pub(crate) prefix: Gate,
    pub(crate) growth: Gate,
}

pub struct Storage<S> {
    source: S,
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

    fn state<'d>(&self, _: resident::Budget<'d>) -> State {
        State { parses: 0 }
    }

    type Storage<S> = Storage<S>;

    fn storage<'d, S>(&self, source: S, _: &State) -> Storage<S> {
        Storage {
            source,
            partials: 0,
        }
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
    pub(super) fn decode<'d, S, T>(
        &self,
        storage: &mut Storage<S>,
        state: &mut State,
        limit: Limit,
        deliver: impl FnOnce(Result<Head, Error>) -> T,
    ) -> codec::Step<T>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
        T: response::Outcome,
    {
        if storage.source.as_ref() == b"P" || storage.source.as_ref() == b"Q" {
            if storage.partials != 0 {
                return codec::Step::rejected(deliver(Err(Error::Prefix(storage.partials))));
            }
            storage.partials += 1;
            if storage.source.as_ref() == b"P" {
                let input = match buffer::Input::from(&mut storage.source)
                    .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, NonZero::<usize>::MIN)
                {
                    Ok(input) => input,
                    Err(cause) => return codec::Step::rejected(deliver(Err(Error::Consume(cause)))),
                };
                self.prefix.hit();
                self.growth.hit();
                return codec::Step::more(input, limit);
            }
            self.prefix.hit();
            self.growth.hit();
            return codec::Step::wait(&storage.source, limit, None);
        }
        let prefixes = self.prefix.hits();
        if storage.partials != prefixes as usize {
            return codec::Step::rejected(deliver(Err(Error::Rebound {
                partials: storage.partials,
                prefixes,
            })));
        }
        state.parses += 1;
        if state.parses > self.attempts.get() {
            return codec::Step::rejected(deliver(Err(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            })));
        }
        let Some(&byte) = storage.source.as_ref().first() else {
            return codec::Step::wait(&storage.source, limit, None);
        };
        let count = match byte {
            b'H' => NonZero::<usize>::MIN,
            b'Q' if storage.source.as_ref() == b"QQ" => NonZero::<usize>::MIN.saturating_add(1),
            _ => return codec::Step::rejected(deliver(Err(Error::Head(byte)))),
        };
        let input = match buffer::Input::from(&mut storage.source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => return codec::Step::rejected(deliver(Err(Error::Consume(cause)))),
        };
        let head = Head {
            suffix: input.as_slice().as_ptr().wrapping_add(count.get()),
        };
        let delivery = deliver(Ok(head));
        codec::Step::item(input, delivery)
    }

    pub(super) fn finish<S, T: response::Outcome>(
        &self,
        input: &mut (Storage<S>, State),
        audit: &Report<error::Error, 16>,
    ) -> Result<codec::Finish<T>, T> {
        let (_, state) = input;
        if state.parses > self.attempts.get() {
            audit.faults.record(error::Error::Decode(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            }));
            Err(T::committed())
        } else {
            Ok(codec::Finish::Empty)
        }
    }
}
