use crate::{
    Fault, Observed, Reported, Token,
    driver::{
        life::Lifecycle,
        retained::flight::{self, Complete},
        route::{Control, Erased, indices::SlotIndex},
    },
    io::{
        event::{Dispatch, Entry, Kind, net::accept},
        fd::{access::Access, domain::Creation, handles::Accepted},
        transfer::Len,
    },
    ring::{Decoded, Grant, Terminal, Violation, parts::Parts, sealed::owned, tuning},
};
use dope_sys::{
    Errno,
    engine::{Local, Port, admit},
    io::{
        reactor::{
            complete::{Decode, Dequeued, flags::Flow},
            event::{Reclaimed, Report, fault, kind, kind::Native},
        },
        socket::Create,
    },
    ring::cqe::{
        flags::Flags,
        outcome::{Outcome, Returned},
    },
};
use o3::mem::slot;
use std::os::fd::OwnedFd;

pub(crate) mod actions;
pub(super) mod reclaim;
use actions::{Action, Notice, Selection};

type ByteEntry<'d, K> = Entry<'d, K, Result<Len, Errno>>;

type Output<'event, 'd> = Option<slot::Vacant<'event, Kind<'d>>>;
type Extra = Option<Dequeued<<crate::Ring as Port<Token>>::Extra>>;

pub(super) struct Packet {
    pub(super) parts: Parts,
    local: Extra,
}

pub(super) struct Opened(Outcome);

impl Opened {
    pub(super) fn outcome(self) -> Outcome {
        self.0
    }
}

struct Bound<'d, K = Native> {
    packet: Packet,
    flight: Complete<'d>,
    target: K,
}

impl<'d> Bound<'d, kind::Witness<kind::Open>> {
    fn opened(mut self) -> Result<(Complete<'d>, Flow, Result<OwnedFd, Errno>), Fault> {
        let file = match self.packet.opened() {
            Ok(value) => value,
            Err(cause) => return Err(self.packet.parts.reject_bound(self.flight, cause)),
        };
        Ok((self.flight, self.packet.parts.flow(), file))
    }
}

impl Packet {
    pub(super) fn poll<'event, 'd: 'event, const RESUME: bool>(
        life: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        output: impl Into<Output<'event, 'd>>,
    ) -> Result<Action<'event, 'd>, crate::Reject> {
        let (ring, tuning, auth) = life.local.backend.split();
        Ok(match tuning.next(ring.submission())? {
            Some(tuning::Ready::Submit(vacant, entry, tune)) => {
                let grant = Grant(vacant, Token::tuning(tune), entry);
                admit::Service::defer(auth.issue(grant));
                Action::Control(Notice::Settled)
            }
            Some(tuning::Ready::Cancelled(tune)) => Self::resolve::<RESUME>(
                life,
                output,
                Token::tuning(tune),
                Outcome::from_error(Errno::CANCELED),
                Flags::new(0),
                None,
            ),
            None => Self::queued::<RESUME>(life, output),
        })
    }

    pub(super) fn queued<'event, 'd: 'event, const RESUME: bool>(
        life: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        output: impl Into<Output<'event, 'd>>,
    ) -> Action<'event, 'd> {
        let Some(receipt) = life.local.backend.ring.pop() else {
            return Action::Control(Notice::Empty);
        };
        let Observed {
            token,
            outcome,
            flags,
        } = receipt.raw.into_parts();
        Self::resolve::<RESUME>(life, output, token, outcome, flags, receipt.local)
    }

    fn resolve<'event, 'd: 'event, const RESUME: bool>(
        life: &mut Lifecycle<'d, impl Report<Event = Reported>>,
        output: impl Into<Output<'event, 'd>>,
        token: Token,
        outcome: Outcome,
        flags: Flags,
        local: Extra,
    ) -> Action<'event, 'd> {
        let raw = Observed::new(token, outcome, flags);
        let packet = Self {
            parts: Parts { raw },
            local,
        };
        let mut selected = Selection::default();
        match selected.route::<RESUME>(packet, life, output) {
            Ok(action) => action,
            Err(cause) => {
                selected.release(life.local.backend, &life.local.driver);
                life.report.report(Reclaimed::Fault(cause));
                Action::Control(Notice::Settled)
            }
        }
    }

    fn entry<'d, K: kind::Flight, V>(
        &self,
        flight: Complete<'d>,
        proof: kind::Witness<K>,
        decoded: Result<V, Violation>,
    ) -> Result<Entry<'d, K, V>, Fault> {
        let value = match decoded {
            Ok(value) => value,
            Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
        };
        Ok(Entry::new(flight, proof, Flow::Last).with_value(value))
    }

    fn bytes<'d, K: kind::Flight>(
        &self,
        flight: Complete<'d>,
        proof: kind::Witness<K>,
    ) -> Result<ByteEntry<'d, K>, Fault> {
        let value = match self.parts.bytes() {
            Ok(value) => value,
            Err(cause) => return Err(self.parts.reject_bound(flight, cause)),
        };
        Ok(Entry::new(flight, proof, Flow::Last).with_value(value))
    }

    fn local(&mut self) -> Option<Local> {
        self.local.take().map(Dequeued::into_value)
    }

    fn opened(&mut self) -> Decoded<OwnedFd> {
        match self.local() {
            Some(Local::File(file)) => Ok(Ok(file)),
            None => owned::decode(Opened(self.parts.raw.outcome)),
            Some(Local::Packet) => match self.parts.raw.outcome.decode() {
                Decode::Error(errno) => Ok(Err(errno)),
                _ => Err(fault::Violation::Result),
            },
            Some(_) => Err(fault::Violation::Result),
        }
    }

    fn socket<'d>(
        &mut self,
        fds: &Access<'d>,
        target: Erased<'d, kind::Socket>,
    ) -> Result<(Creation, Result<(), Create>), Violation> {
        let creation = fds.creation(target).ok_or(fault::Violation::Slot)?;
        match self.created(&creation) {
            Ok(outcome) => Ok((creation, outcome)),
            Err(cause) => {
                fds.fail_create(creation);
                Err(cause)
            }
        }
    }

    fn created(&mut self, creation: &Creation) -> Result<Result<(), Create>, Violation> {
        use dope_sys::table::Install;
        match self.local() {
            None | Some(Local::Packet) => Ok(self.parts.unit()?.map_err(Create::socket)),
            Some(Local::Socket(slot, result)) if slot == <[u8; 3]>::from(*creation.as_ref()) => {
                Ok(result)
            }
            Some(Local::Install(slot, cause)) if slot == <[u8; 3]>::from(*creation.as_ref()) => {
                let index = SlotIndex::try_from(match cause {
                    Install::Index(index) | Install::Occupied(index) => index,
                })
                .map_err(fault::Violation::SlotIndex)?;
                Err(fault::Violation::Install(match cause {
                    Install::Index(_) => Install::Index(index),
                    Install::Occupied(_) => Install::Occupied(index),
                }))
            }
            Some(_) => Err(fault::Violation::Slot),
        }
    }

    fn accepting<'d>(
        &mut self,
        fds: &Access<'d>,
    ) -> Result<Result<Accepted, accept::Failure>, Violation> {
        match self.local() {
            Some(Local::Accept(error)) => return Ok(Err(error.into())),
            None | Some(Local::Packet) => {}
            Some(_) => return Err(fault::Violation::Result),
        }
        let outcome = match self.parts.raw.outcome.decode() {
            Decode::Value(value) => {
                let index =
                    SlotIndex::try_from(value.get()).map_err(fault::Violation::SlotIndex)?;
                Ok(Accepted::try_from((index, fds.domain().accept_cap()))
                    .map_err(fault::Violation::Descriptor)?)
            }
            Decode::Error(errno) => Err(errno.into()),
            Decode::Invalid(invalid) => {
                return Err(fault::Violation::Outcome(Returned::invalid(invalid)));
            }
        };
        Ok(outcome)
    }

    pub(super) fn tuning<'event, 'd>(
        &self,
        (flight, outcome): Terminal<Complete<'d>>,
        control: Control,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Result<Dispatch<'event, 'd>, Fault> {
        Dispatch::tuned(flight, outcome, output).map_err(|(target, observed)| {
            let echo = fault::Echo::new(target);
            self.parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Tuning(observed),
            )
        })
    }

    fn ended<'d, V>(
        &self,
        flight: Complete<'d>,
        value: Result<V, Violation>,
    ) -> Result<(fault::Echo<flight::Echo>, V), Fault> {
        match value {
            Ok(value) => Ok((fault::Echo::new(flight.end(Flow::Last)), value)),
            Err(cause) => Err(self.parts.reject_bound(flight, cause)),
        }
    }
}
