use crate::context::wake;
use crate::manifold::client::app::request;
use crate::manifold::network::conn::identity;
use crate::net::error;
use crate::net::port::result;
use crate::net::port::state;
use dope::core::driver::route::Identity;
use dope::core::driver::schedule::ready::wake::store;
use dope::manifold::network::conn::egress;
use dope::manifold::network::conn::egress::reserve::exact;
use o3::base::cell::region;
use o3::buffer::resident;
use o3::buffer::storage;
use std::cell;
use std::cell::Cell;
use std::mem::align_of;
use std::mem::size_of;
pub(in crate::net) enum Request<'d> {
    Idle,
    Staged(egress::NonEmpty<storage::Shared<resident::State<'d>>>),
    Inflight,
    /// Transport remains busy without a write consumer, including after cancellation.
    Cancelled,
    Queued(egress::NonEmpty<storage::Shared<resident::State<'d>>>),
    Failed(error::Write<'d>),
}

pub(in crate::net) struct RequestState<'d> {
    pub(in crate::net) state: cell::Cell<Request<'d>>,
    pub(in crate::net) close: cell::Cell<bool>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum Presence {
    Absent,
    Present,
}

#[must_use = "the detached send must be committed, restored, or cancelled"]
pub(crate) struct Staged<'a, 'd> {
    state: &'a RequestState<'d>,
    wake: &'a store::Slot<'d>,
    pending: egress::NonEmpty<storage::Shared<resident::State<'d>>>,
    flight: egress::Pending,
}

pub(in crate::net::port) struct Links<I> {
    deferred: Cell<Option<I>>,
    cleanup: Cell<Option<I>>,
}

impl<I: Copy> Links<I> {
    const fn new() -> Self {
        Self {
            deferred: Cell::new(None),
            cleanup: Cell::new(None),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.cleanup.get().is_none() && self.deferred.get().is_none()
    }

    pub(super) fn next<const CLEANUP: bool>(&self) -> &Cell<Option<I>> {
        if CLEANUP {
            &self.cleanup
        } else {
            &self.deferred
        }
    }
}

pub(in crate::net) struct Entry<'d, E, I: identity::Identity> {
    pub(super) token: cell::Cell<Option<I>>,
    pub(in crate::net) state: state::State<'d, E>,
    pub(super) root_wake: cell::Cell<Option<wake::RootWaker<'d>>>,
    pub(in crate::net) requests: RequestState<'d>,
    pub(super) links: Links<I>,
    pub(super) drain_waiting: cell::Cell<bool>,
}

impl<'d> RequestState<'d> {
    pub(super) fn presence(&self) -> Presence {
        self.pending(false)
    }

    /// Shutdown retains terminal results without waiting for their consumers.
    pub(super) fn pending(&self, shutdown: bool) -> Presence {
        let state = self.state.replace(Request::Idle);
        let presence = match state {
            Request::Idle => Presence::Absent,
            Request::Failed(_) if shutdown => Presence::Absent,
            Request::Staged(_)
            | Request::Inflight
            | Request::Cancelled
            | Request::Queued(_)
            | Request::Failed(_) => Presence::Present,
        };
        self.state.set(state);
        presence
    }

    pub(super) fn sync(&self, flight: egress::Pending) {
        let next = match (self.state.replace(Request::Idle), flight) {
            (Request::Idle | Request::Inflight | Request::Cancelled, egress::Pending::Absent) => {
                Request::Idle
            }
            (Request::Inflight, egress::Pending::Present) => Request::Inflight,
            (Request::Idle | Request::Cancelled, egress::Pending::Present) => Request::Cancelled,
            (Request::Staged(pending) | Request::Queued(pending), egress::Pending::Absent) => {
                Request::Staged(pending)
            }
            (Request::Staged(pending) | Request::Queued(pending), egress::Pending::Present) => {
                Request::Queued(pending)
            }
            (Request::Failed(failure), egress::Pending::Absent | egress::Pending::Present) => {
                Request::Failed(failure)
            }
        };
        self.state.set(next);
    }

    pub(super) fn front<'a>(&'a self, wake: &'a store::Slot<'d>) -> Option<Staged<'a, 'd>> {
        let (pending, flight) = match self.state.replace(Request::Idle) {
            Request::Staged(pending) => (pending, egress::Pending::Absent),
            Request::Queued(pending) => (pending, egress::Pending::Present),
            state => {
                self.state.set(state);
                return None;
            }
        };
        Some(Staged {
            state: self,
            wake,
            pending,
            flight,
        })
    }

    pub(super) fn try_stage(&self, bytes: &'d [u8]) -> result::StageSend<'d> {
        use result::StageSend;
        match self.state.replace(Request::Idle) {
            Request::Idle => {
                let send = storage::Shared::<resident::State<'_>>::from(bytes);
                let send = match egress::NonEmpty::try_new(send) {
                    Ok(send) => send,
                    Err(rejected) => return StageSend::Failed(error::Write::Invalid(rejected)),
                };
                self.state.set(Request::Staged(send));
                StageSend::Staged
            }
            Request::Failed(failure) => StageSend::Failed(failure),
            state => {
                self.state.set(state);
                StageSend::Busy
            }
        }
    }

    pub(super) fn take_failure(&self) -> Option<error::Write<'d>> {
        match self.state.replace(Request::Idle) {
            Request::Failed(failure) => Some(failure),
            state => {
                self.state.set(state);
                None
            }
        }
    }

    pub(super) fn close(&self) {
        let next = match self.state.replace(Request::Idle) {
            Request::Staged(pending) | Request::Queued(pending) => {
                Request::Failed(error::Write::ConnectionClosed {
                    payload: Some(pending.into_inner()),
                })
            }
            state => state,
        };
        self.state.set(next);
    }

    /// Settles requests after all transport send ownership has returned.
    pub(super) fn retire(&self) {
        let state = match self.state.replace(Request::Idle) {
            Request::Cancelled => Request::Idle,
            Request::Inflight => Request::Failed(error::Write::ConnectionClosed { payload: None }),
            Request::Staged(pending) | Request::Queued(pending) => {
                Request::Failed(error::Write::ConnectionClosed {
                    payload: Some(pending.into_inner()),
                })
            }
            state => state,
        };
        self.state.set(state);
    }

    pub(super) fn fail_closed(&self, send: storage::Shared<resident::State<'d>>) {
        let failure = match self.state.replace(Request::Idle) {
            Request::Cancelled => return,
            Request::Idle | Request::Inflight => error::Write::ConnectionClosed {
                payload: Some(send),
            },
            Request::Staged(pending) | Request::Queued(pending) => error::Write::ConnectionClosed {
                payload: Some(pending.into_inner()),
            },
            Request::Failed(failure) => failure,
        };
        self.state.set(Request::Failed(failure));
    }

    pub(super) fn cancel(&self) {
        let next = match self.state.replace(Request::Idle) {
            Request::Queued(_) | Request::Inflight | Request::Cancelled => Request::Cancelled,
            Request::Idle | Request::Staged(_) | Request::Failed(_) => Request::Idle,
        };
        self.state.set(next);
    }
}

impl<'d> Staged<'_, 'd> {
    pub(super) fn try_admit<ROUTE: Identity>(
        mut self,
        requests: &mut request::Requests<'_, '_, 'd, storage::Shared<resident::State<'d>>, ROUTE>,
    ) -> Result<(), exact::Failure> {
        match requests.admit(self.pending) {
            Ok(request::Admission::Ready(ready)) => {
                self.state.state.set(Request::Inflight);
                ready.push();
                Ok(())
            }
            Err(send) | Ok(request::Admission::Saturated(send)) => {
                self.pending = send;
                self.restore();
                Ok(())
            }
            Ok(request::Admission::Rejected(rejected)) => {
                let reason = *rejected.error();
                self.state
                    .state
                    .set(Request::Failed(error::Write::Admission(rejected)));
                self.wake.wake_once();
                Err(reason)
            }
        }
    }

    fn restore(self) {
        let state = match self.flight {
            egress::Pending::Absent => Request::Staged(self.pending),
            egress::Pending::Present => Request::Queued(self.pending),
        };
        self.state.state.set(state);
    }
}

const _: () = {
    assert!(size_of::<Presence>() == size_of::<bool>());
    assert!(align_of::<Presence>() == align_of::<bool>());
};

impl<'d, E, I: identity::Identity> Entry<'d, E, I> {
    pub(super) fn new(region: &region::Token<region::Identity<'d>>) -> Self {
        use std::cell::Cell;

        use crate::net::port::state::State;
        Self {
            token: Cell::new(None),
            state: State::new(region),
            root_wake: Cell::new(None),
            requests: RequestState {
                state: Cell::new(Request::Idle),
                close: Cell::new(false),
            },
            links: Links::new(),
            drain_waiting: Cell::new(false),
        }
    }
}
