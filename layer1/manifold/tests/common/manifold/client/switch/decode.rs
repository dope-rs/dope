use o3::buffer::write::consume;
use std::{cell::Cell, num::NonZero, ops::ControlFlow, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::transfer,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        close, conn,
        session::{
            self,
            codec::{
                self, Codec,
                staging::{Buffered, Limit},
                storage,
            },
            response::{flow, work},
        },
    },
    network::{connection::egress, wire},
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{
    buffer,
    buffer::{
        resident::{self, staging},
        storage::Shared,
        write::consume::scope,
    },
};

use super::barrier::{Barrier, Mode};
use crate::common::{
    contract::Report,
    manifold::client::{error, error::Error::Switch},
};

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

pub struct Pending {
    head: Head,
    settlements: Rc<Cell<usize>>,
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
                buffer::raw::Input<&'input mut S, consume::scope::Prefix<{ transfer::MAX_BYTES as u32 }>>,
            ),
            Error,
        >,
    >
    where
        S: buffer::hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        if storage.source.as_ref() == b"P" || storage.source.as_ref() == b"Q" {
            if storage.partials != 0 {
                return ControlFlow::Continue(Err(Error::Prefix(storage.partials)));
            }
            storage.partials += 1;
            if storage.source.as_ref() == b"P" {
                let input =
                    match buffer::raw::Input::from(&mut storage.source)
                        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, NonZero::<usize>::MIN)
                    {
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
            suffix: input.as_parts().0.as_ref().as_ptr().wrapping_add(count.get()),
        };
        ControlFlow::Continue(Ok((head, input)))
    }

    pub(super) fn finish(&self, state: &State, audit: &Report<error::Error, 16>) -> bool {
        if state.parses > self.attempts.get() {
            audit.faults.record(error::Error::Decode(Error::Parses {
                actual: state.parses,
                allowed: self.attempts,
            }));
            false
        } else {
            true
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Barrier<'d> {
    type Codec = Decode;
    type Pending = Pending;

    fn codec(&self) -> &Decode {
        &self.decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let Some(duplex) = self.mode.get() else {
            *input.parts().3 = flow::Pending::InputBlocked;
            return Ok(false);
        };
        if !input.next(work, duplex)? {
            return Ok(false);
        }
        let limit = input.limit();
        let (storage, state, _, pending) = input.parts();
        if duplex {
            let source = &mut storage.source;
            if source.as_ref().as_ptr() != self.bytes.suffix.get() {
                self.audit.faults.record(Switch(super::Error::Suffix {
                    actual: source.as_ref().as_ptr(),
                    expected: self.bytes.suffix.get(),
                }));
            }
            let Some(count) = NonZero::new(source.as_ref().len()) else {
                self.audit.faults.record(Switch(super::Error::EmptyDuplex));
                *pending = flow::Pending::InputBlocked;
                return Ok(false);
            };
            let selected = buffer::raw::Input::from(source)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                .map_err(receive::Failure::Input)?;
            let mut raw = self.bytes.raw.take();
            raw.extend_from_slice(selected.as_parts().0.as_ref());
            self.bytes.raw.set(raw);
            self.gates.duplex.hit();
            selected.commit();
            input.direct();
            return Ok(true);
        }
        match self.decode.decode(storage, state, limit) {
            ControlFlow::Break(Ok(false)) => {
                let next = input.wait(None);
                input.direct();
                next
            }
            ControlFlow::Break(more) => {
                input.direct();
                more?;
                input.preserve()?;
                Ok(true)
            }
            ControlFlow::Continue(Err(cause)) => {
                self.audit.faults.record(error::Error::Decode(cause));
                input.direct();
                close.request(close::Directive::reconnect(close::Reason::Protocol));
                Ok(false)
            }
            ControlFlow::Continue(Ok((head, selected))) => {
                selected.commit();
                let target = input.direct();
                self.pending = true;
                let pending = Pending {
                    head,
                    settlements: Rc::clone(&self.gates.settlements),
                };
                *target = match self.behavior {
                    Mode::Duplex | Mode::Yield => flow::Pending::Ready(pending),
                    Mode::Blocked => flow::Pending::Blocked(pending),
                };
                Ok(true)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        let ended = self.decode.finish(input.parts().1, &self.audit);
        input.clear(&self.decode);
        if !ended {
            close.request(close::Directive::reconnect(close::Reason::Protocol));
        }
        Ok(true)
    }

    fn resume<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, target) = input.parts();
        let pending = match target {
            flow::Pending::Ready(pending) | flow::Pending::Blocked(pending) => pending,
            flow::Pending::Idle(_) | flow::Pending::InputReady | flow::Pending::InputBlocked => {
                return;
            }
        };
        pending.settlements.set(pending.settlements.get() + 1);
        match self.behavior {
            Mode::Duplex => {}
            Mode::Yield | Mode::Blocked => {
                let closing = matches!(close.status(), conn::CloseStatus::Closing(..));
                let held = self.gates.quarantine.hits();
                if !closing || held != 1 {
                    self.audit.faults.record(Switch(super::Error::Settlement {
                        closing,
                        quarantines: held,
                    }));
                }
                if pending.settlements.get() == 1 {
                    return;
                }
            }
        }
        self.pending = false;
        self.bytes.suffix.set(pending.head.suffix);
        self.mode.set(None);
        self.gates.head.hit();
        *target = flow::Pending::InputBlocked;
    }
}
