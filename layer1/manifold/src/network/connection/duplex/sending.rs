use dope_core::{
    driver::{
        self, result,
        retained::flight,
        route,
        route::{Identity, kind},
    },
    io::{fd::handles, transfer},
};
use o3::mem;

use crate::network::connection::duplex::state;
use crate::network::connection::event::SendSource;
use crate::network::connection::slot::transmit::outcome::{Handoff, Progress};
use crate::network::wire::{self, send};
use send::Store as _;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Source {
    Direct,
    Queued,
    Terminal,
}

impl From<Option<Source>> for SendSource {
    fn from(source: Option<Source>) -> Self {
        match source {
            Some(Source::Direct) => Self::Direct,
            Some(Source::Queued) => Self::Queued,
            Some(Source::Terminal) => Self::Terminal,
            None => Self::WriteShutdown,
        }
    }
}

pub(in crate::network::connection) enum Invalid {
    Excess {
        sent: transfer::Len,
        limit: transfer::Len,
        origin: SendSource,
    },
}

pub(in crate::network::connection) enum Shutdown {
    Armed,
    Busy,
    Rejected(result::SubmitError),
}

pub(crate) struct Data {
    bytes: transfer::NonZero,
    source: Source,
}

pub(crate) enum Inflight {
    Data(Data),
    Shutdown,
}

impl Inflight {
    pub(in crate::network::connection) fn source(&self) -> Option<Source> {
        match self {
            Self::Data(data) => Some(data.source),
            Self::Shutdown => None,
        }
    }

    fn validate(&self, sent: transfer::Len) -> Result<(), Invalid> {
        let limit = match self {
            Self::Data(data) => transfer::Len::from_nonzero(data.bytes),
            Self::Shutdown => transfer::Len::ZERO,
        };
        if sent > limit {
            Err(Invalid::Excess {
                sent,
                limit,
                origin: self.source().into(),
            })
        } else {
            Ok(())
        }
    }

    pub(in crate::network::connection) fn try_complete(
        self,
        life: &mut state::State,
        sent: transfer::Len,
    ) -> Result<transfer::Len, Invalid> {
        self.validate(sent)?;
        if let Self::Shutdown = self {
            life.close.finish_write();
        }
        Ok(sent)
    }
}

pub(crate) struct Active<'d> {
    inflight: Inflight,
    flight: flight::Flight<'d, kind::Send>,
}

impl<'d> Active<'d> {
    pub(crate) fn matches(
        &self,
        target: route::Erased<'d, kind::Send, impl route::Selection>,
    ) -> bool {
        self.flight.matches(target)
    }

    #[inline(always)]
    pub(crate) fn retire(self) -> Inflight {
        self.inflight
    }
}

pub(crate) struct Sending<'d> {
    pub(crate) active: mem::raw::Storage<Active<'d>>,
}

pub(in crate::network::connection) fn input<'input, 'w, 'd: 'w + 'input, ID, W, I>(
    active: mem::raw::Vacant<'_, Active<'d>>,
    lifecycle: &mut state::State,
    wire: &mut W::Connection<'w, ID>,
    storage: &mut W::SendStorage<'w>,
    end: wire::terminal::Send<'_, 'd, wire::terminal::Error<'w, W>>,
    fd: &handles::Descriptor<'d>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
    input: I,
) -> Handoff<W::Reclaim>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    I: send::Source<'input>,
{
    use send::reclaim::Policy as _;
    let mut plain = send::progress::Input::new(&input);
    let result = match W::encode::<ID, I>(wire, storage, &mut plain) {
        std::task::Poll::Pending => {
            lifecycle.wait_send(true);
            return Handoff {
                progress: Progress::Idle,
                credit: W::Reclaim::empty(),
            };
        }
        std::task::Poll::Ready(result) => result,
    };
    if W::Reclaim::RETAINS_DIRECT_INPUT {
        let progress = match result {
            Ok(()) => {
                publish::<_, _, false>(active, lifecycle, source, fd, slots, driver, target, input)
            }
            Err(cause) => {
                end.terminal(wire::terminal::Terminal::Failed(cause));
                publish::<_, _, true>(active, lifecycle, source, fd, slots, driver, target, input)
            }
        };
        return Handoff {
            progress,
            credit: W::Reclaim::empty(),
        };
    }
    let credit = W::Reclaim::consumed(plain.consumed());
    let progress = match result {
        Ok(()) => publish::<_, _, false>(
            active,
            lifecycle,
            source,
            fd,
            slots,
            driver,
            target,
            send::Plain::proven(storage.as_slice()),
        ),
        Err(cause) => {
            end.terminal(wire::terminal::Terminal::Failed(cause));
            publish::<_, _, true>(
                active,
                lifecycle,
                source,
                fd,
                slots,
                driver,
                target,
                send::Plain::proven(storage.as_slice()),
            )
        }
    };
    Handoff { progress, credit }
}

pub(in crate::network::connection) fn idle<const CLOSE: bool>(
    lifecycle: &mut state::State,
) -> Progress {
    lifecycle.wait_send(false);
    if CLOSE {
        lifecycle.close();
        Progress::Ended
    } else {
        Progress::Idle
    }
}

pub(in crate::network::connection) fn publish<'input, 'd: 'input, ID, B, const CLOSE: bool>(
    active: mem::raw::Vacant<'_, Active<'d>>,
    lifecycle: &mut state::State,
    source: Source,
    fd: &handles::Descriptor<'d>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    payload: B,
) -> Progress
where
    ID: Identity,
    B: send::raw::Payload<'input>,
{
    lifecycle.wait_send(false);
    let progress = match send::raw::submit(payload, fd, target, slots, driver) {
        Ok(Some(send::Submitted { bytes, flight })) => {
            active.insert(Active {
                inflight: Inflight::Data(Data { bytes, source }),
                flight,
            });
            Progress::Submitted
        }
        Ok(None) => {
            if CLOSE {
                Progress::Ended
            } else {
                Progress::Idle
            }
        }
        Err(error) => return Progress::Rejected(error),
    };
    if CLOSE {
        lifecycle.close();
    }
    progress
}

impl<'d> Sending<'d> {
    pub(super) fn new() -> Self {
        Self {
            active: mem::raw::Storage::new(()),
        }
    }

    pub(crate) fn is_inflight(&self) -> bool {
        self.active.get().is_some()
    }

    pub(in crate::network::connection) fn flight_mut(
        &mut self,
    ) -> Option<&mut flight::Flight<'d, kind::Send>> {
        self.active.get_mut().map(|active| &mut active.flight)
    }

    pub(in crate::network::connection) fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &mut self,
        driver: &mut driver::Local<'d>,
        slots: &flight::Slots<'d, Tag>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Shutdown {
        let Some(active) = self.active.vacant() else {
            return Shutdown::Busy;
        };
        let flight = match slots.shutdown(&mut *driver, fd, target) {
            Ok(flight) => flight,
            Err(error) => return Shutdown::Rejected(error),
        };
        active.insert(Active {
            inflight: Inflight::Shutdown,
            flight,
        });
        Shutdown::Armed
    }
}

const _: () = {
    assert!(size_of::<Inflight>() == size_of::<u64>());
    assert!(size_of::<Sending<'static>>() == size_of::<Active<'static>>());
};
