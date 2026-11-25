use std::marker;

use dope_core::{
    driver::{self, result, retained::flight, route, route::kind},
    io::{fd::handles, transfer},
};
use o3::mem::{raw::Vacant, slot::Storage};

use crate::network::connection::duplex::state;
use crate::network::connection::event::SendSource;
use crate::network::connection::slot::transmit::outcome::{Handoff, Progress};
use crate::network::wire::send;
use crate::network::wire::send::reclaim;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(in crate::network) enum Source {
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
    ) -> Result<send::Sent, Invalid> {
        self.validate(sent)?;
        if let Self::Shutdown = self {
            life.close.finish_write();
        }
        Ok(send::Sent::new(sent))
    }
}

pub(crate) struct Active<'d> {
    inflight: Inflight,
    flight: flight::Flight<'d, kind::Send>,
}

impl<'d> Active<'d> {
    pub(crate) fn matches(&self, target: route::Erased<'d, kind::Send, impl route::Selection>) -> bool {
        self.flight.matches(target)
    }

    #[inline(always)]
    pub(crate) fn retire(self) -> Inflight {
        self.inflight
    }
}

pub(crate) struct Sending<'d, P: reclaim::Policy = reclaim::OnComplete> {
    pub(crate) active: Storage<Active<'d>>,
    policy: marker::PhantomData<P>,
}

pub(in crate::network::connection) struct Submission<'a, 'd, P: reclaim::Policy> {
    sending: &'a mut Sending<'d, P>,
    lifecycle: &'a mut state::State,
    source: Source,
}

#[must_use]
pub(in crate::network::connection) enum Pending<'a, 'd, P: reclaim::Policy> {
    Ready(Seal<'a, 'd, P>),
    Inflight,
    Missing,
    Duplicate,
}

#[must_use]
pub(in crate::network::connection) struct Seal<'a, 'd, P: reclaim::Policy>(Ready<'a, 'd, P>);

/// Exclusive idle-send admission retained until submission.
pub(in crate::network::connection) struct Ready<'a, 'd, P: reclaim::Policy> {
    active: Vacant<'a, Active<'d>>,
    lifecycle: &'a mut state::State,
    source: Source,
    policy: marker::PhantomData<P>,
}

impl<'a, 'd, P: reclaim::Policy> Submission<'a, 'd, P> {
    pub(super) fn new(
        state: &'a mut Sending<'d, P>,
        life: &'a mut state::State,
        source: Source,
    ) -> Self {
        Self {
            sending: state,
            lifecycle: life,
            source,
        }
    }

    pub(in crate::network::connection) fn pending(self) -> Pending<'a, 'd, P> {
        let Some(ready) = self.try_ready() else {
            return Pending::Inflight;
        };
        match ready.lifecycle.close.check_seal() {
            state::Seal::Ready => Pending::Ready(Seal(ready)),
            state::Seal::Missing => Pending::Missing,
            state::Seal::Duplicate => Pending::Duplicate,
        }
    }

    pub(in crate::network::connection) fn try_ready(self) -> Option<Ready<'a, 'd, P>> {
        Some(Ready {
            active: self.sending.active.vacant()?,
            lifecycle: self.lifecycle,
            source: self.source,
            policy: marker::PhantomData,
        })
    }

    pub(in crate::network::connection) fn submit<
        'input,
        Tag: route::Tag + route::Select<kind::Send>,
        B: send::raw::Payload<'input>,
    >(
        self,
        fd: &handles::Descriptor<'d>,
        slots: &flight::Slots<'d, Tag>,
        driver: &mut driver::Context<'_, 'd>,
        target: route::Target<'d, Tag>,
        ready: send::Prepared<'input, P, B>,
    ) -> Handoff<P>
    where
        'd: 'input,
    {
        match self.try_ready() {
            Some(submit) => submit.submit(fd, slots, driver, target, ready),
            None => Handoff {
                progress: Progress::Idle,
                credit: ready.into_parts().1,
            },
        }
    }
}

impl<'a, 'd, P: reclaim::Policy> Ready<'a, 'd, P> {
    pub(in crate::network::connection) fn submit<
        'input,
        Tag: route::Tag + route::Select<kind::Send>,
        B: send::raw::Payload<'input>,
    >(
        self,
        fd: &handles::Descriptor<'d>,
        slots: &flight::Slots<'d, Tag>,
        driver: &mut driver::Context<'_, 'd>,
        target: route::Target<'d, Tag>,
        ready: send::Prepared<'input, P, B>,
    ) -> Handoff<P>
    where
        'd: 'input,
    {
        let waiting = ready.is_waiting();
        self.lifecycle.wait_send(waiting);
        let (data, credit, close) = ready.into_parts();
        if waiting {
            return Handoff {
                progress: Progress::Idle,
                credit,
            };
        }
        let progress = match send::raw::submit(data, fd, target, slots, driver.reborrow()) {
            Ok(Some(send::Submitted { bytes, flight })) => {
                self.active.insert(Active {
                    inflight: Inflight::Data(Data {
                        bytes,
                        source: self.source,
                    }),
                    flight,
                });
                Progress::Submitted
            }
            Ok(None) => Progress::Idle,
            Err(error) => {
                return Handoff {
                    progress: Progress::Rejected(error),
                    credit,
                };
            }
        };
        match close {
            send::End::Keep => {}
            send::End::Close => self.lifecycle.drain(),
        };
        Handoff { progress, credit }
    }
}

impl<'a, 'd, P: reclaim::Policy> Seal<'a, 'd, P> {
    pub(in crate::network::connection) fn seal(self, waiting: bool) -> Ready<'a, 'd, P> {
        let submit = self.0;
        if !waiting {
            submit.lifecycle.close.seal();
        }
        submit
    }
}

impl<'d, P: reclaim::Policy> Sending<'d, P> {
    pub(super) fn new() -> Self {
        Self {
            active: Storage::new(()),
            policy: marker::PhantomData,
        }
    }

    pub(crate) fn is_inflight(&self) -> bool {
        self.active.get().is_some()
    }

    pub(in crate::network::connection) fn origin(&self) -> Option<SendSource> {
        self.active.get().map(|active| active.inflight.source().into())
    }

    pub(in crate::network::connection) fn flight_mut(&mut self) -> Option<&mut flight::Flight<'d, kind::Send>> {
        self.active.get_mut().map(|active| &mut active.flight)
    }

    pub(in crate::network::connection) fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &mut self,
        driver: &mut driver::Context<'_, 'd>,
        slots: &flight::Slots<'d, Tag>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Shutdown {
        let Some(active) = self.active.vacant() else {
            return Shutdown::Busy;
        };
        let flight = match slots.shutdown(driver.reborrow(), fd, target) {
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
    use std::mem;

    assert!(mem::size_of::<Inflight>() == mem::size_of::<u64>());
    assert!(
        mem::size_of::<Ready<'static, 'static, reclaim::OnComplete>>()
            == mem::size_of::<Submission<'static, 'static, reclaim::OnComplete>>()
    );
    assert!(mem::size_of::<Sending<'static>>() == mem::size_of::<Active<'static>>());
    assert!(
        mem::size_of::<Sending<'static, reclaim::OnSubmit>>() == mem::size_of::<Sending<'static>>()
    );
    assert!(
        mem::size_of::<Pending<'static, 'static, reclaim::OnComplete>>()
            == mem::size_of::<Submission<'static, 'static, reclaim::OnComplete>>()
    );
    assert!(
        mem::size_of::<Seal<'static, 'static, reclaim::OnComplete>>()
            == mem::size_of::<Submission<'static, 'static, reclaim::OnComplete>>()
    );
};
