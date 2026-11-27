use dope_core::{
    driver::{self, result, retained::flight, route, route::{kind, Identity}},
    io::{fd::handles, transfer},
};
use o3::mem::{raw::Vacant, slot::Storage};

use crate::network::connection::duplex::state;
use crate::network::connection::event::SendSource;
use crate::network::connection::slot::transmit::outcome::{Handoff, Progress};
use crate::network::wire::{self, send};
use send::Store as _;
use crate::network::wire::send::reclaim;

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

pub(crate) struct Sending<'d> {
    pub(crate) active: Storage<Active<'d>>,
}

/// The original idle native slot and its retained wire storage.
pub struct Ready<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w> {
    active: Vacant<'a, Active<'d>>,
    lifecycle: &'a mut state::State,
    wire: &'a mut W::Connection<'w, ID>,
    storage: &'a mut W::SendStorage<'w>,
    fd: &'a handles::Descriptor<'d>,
    slots: &'a flight::Slots<'d, ID>,
    driver: &'a mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
}

/// The same idle native slot after graceful-close admission.
pub struct Seal<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    Ready<'a, 'w, 'd, ID, W>,
);

impl<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>
    Ready<'a, 'w, 'd, ID, W>
{
    pub(crate) fn new(
        active: Vacant<'a, Active<'d>>,
        lifecycle: &'a mut state::State,
        wire: &'a mut W::Connection<'w, ID>,
        storage: &'a mut W::SendStorage<'w>,
        fd: &'a handles::Descriptor<'d>,
        slots: &'a flight::Slots<'d, ID>,
        driver: &'a mut driver::Local<'d>,
        target: route::Target<'d, ID>,
        source: Source,
    ) -> Self {
        Self { active, lifecycle, wire, storage, fd, slots, driver, target, source }
    }

    pub fn parts(&mut self) -> (&mut W::Connection<'w, ID>, &mut W::SendStorage<'w>) {
        (self.wire, self.storage)
    }

    pub fn is_discarded(&self) -> bool { self.lifecycle.close.is_discarded() }

    pub fn wait(self) -> Progress {
        self.lifecycle.wait_send(true);
        Progress::Idle
    }

    pub fn waiting(self) -> Handoff<<W::Send as send::Policy<W>>::Reclaim> {
        Handoff { progress: self.wait(), credit: <<W::Send as send::Policy<W>>::Reclaim as reclaim::Policy>::empty() }
    }

    pub fn empty<const CLOSE: bool>(self) -> Handoff<<W::Send as send::Policy<W>>::Reclaim> {
        Handoff { progress: self.idle::<CLOSE>(), credit: <<W::Send as send::Policy<W>>::Reclaim as reclaim::Policy>::empty() }
    }

    pub fn idle<const CLOSE: bool>(self) -> Progress {
        self.lifecycle.wait_send(false);
        if CLOSE {
            self.lifecycle.close();
            Progress::Ended
        } else {
            Progress::Idle
        }
    }

    pub(crate) fn try_seal(self) -> Option<Seal<'a, 'w, 'd, ID, W>> {
        match self.lifecycle.close.check_seal() {
            state::Seal::Ready => Some(Seal(self)),
            state::Seal::Missing | state::Seal::Duplicate => None,
        }
    }
}

impl<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>
    Ready<'a, 'w, 'd, ID, W>
where
    W::Send: send::Policy<W, Reclaim = reclaim::OnComplete>,
{
    pub fn submit_input<'input, I: send::Source<'input>, const CLOSE: bool>(self, input: I) -> Handoff<reclaim::OnComplete>
    where 'd: 'input,
    {
        let Self { active, lifecycle, source, fd, slots, driver, target, .. } = self;
        Handoff {
            progress: publish::<_, _, CLOSE>(active, lifecycle, source, fd, slots, driver, target, input),
            credit: reclaim::Exact,
        }
    }
}

impl<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>
    Ready<'a, 'w, 'd, ID, W>
where
    W::Send: send::Policy<W, Reclaim = reclaim::OnSubmit>,
{
    pub fn submit_buffered<const CLOSE: bool>(self) -> Progress {
        let Self { active, lifecycle, storage, source, fd, slots, driver, target, .. } = self;
        let payload = send::Plain::proven(storage.as_slice());
        publish::<_, _, CLOSE>(active, lifecycle, source, fd, slots, driver, target, payload)
    }

    pub fn submit_transformed<'input, I: send::Source<'input>, const CLOSE: bool>(
        self, input: send::progress::Input<'input, I>,
    ) -> Handoff<reclaim::OnSubmit> {
        let credit = input.consumed();
        Handoff { progress: self.submit_buffered::<CLOSE>(), credit }
    }

    pub fn completed(&mut self, sent: send::Sent)
    where W::SendStorage<'w>: send::Consume,
    {
        send::Consume::consume_max(self.storage, sent.into_len());
    }
}

impl<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>
    Seal<'a, 'w, 'd, ID, W>
{
    pub fn parts(&mut self) -> (&mut W::Connection<'w, ID>, &mut W::SendStorage<'w>) {
        self.0.parts()
    }

    pub fn wait(self) -> Progress {
        self.0.wait()
    }

    pub fn idle<const CLOSE: bool>(self) -> Progress {
        self.0.lifecycle.close.seal();
        self.0.idle::<CLOSE>()
    }
}

impl<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>
    Seal<'a, 'w, 'd, ID, W>
where W::Send: send::Policy<W, Reclaim = reclaim::OnSubmit>,
{
    pub fn submit_buffered<const CLOSE: bool>(self) -> Progress {
        self.0.lifecycle.close.seal();
        self.0.submit_buffered::<CLOSE>()
    }
}

fn publish<'input, 'd: 'input, ID, B, const CLOSE: bool>(
    active: Vacant<'_, Active<'d>>,
    lifecycle: &mut state::State,
    source: Source,
    fd: &handles::Descriptor<'d>,
    slots: &flight::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    payload: B,
) -> Progress
where ID: Identity, B: send::raw::Payload<'input>,
{
    lifecycle.wait_send(false);
    let progress = match send::raw::submit(payload, fd, target, slots, driver) {
        Ok(Some(send::Submitted { bytes, flight })) => {
            active.insert(Active { inflight: Inflight::Data(Data { bytes, source }), flight });
            Progress::Submitted
        }
        Ok(None) => if CLOSE { Progress::Ended } else { Progress::Idle },
        Err(error) => return Progress::Rejected(error),
    };
    if CLOSE { lifecycle.close(); }
    progress
}

impl<'d> Sending<'d> {
    pub(super) fn new() -> Self {
        Self {
            active: Storage::new(()),
        }
    }

    pub(crate) fn is_inflight(&self) -> bool {
        self.active.get().is_some()
    }

    pub(in crate::network::connection) fn flight_mut(&mut self) -> Option<&mut flight::Flight<'d, kind::Send>> {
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
