use crate::common::manifold::datagram::{Error, Packet};
use dope_core::dope_sys::io::reactor::event::{self, Reclaimed};
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell, marker::PhantomData, net, num::NonZero, ops::ControlFlow, pin::Pin, task::Poll,
};

use dope_core::{
    driver::{
        self,
        life::{self, finish},
        route::{self, KeyTag, indices::SlotIndex, kind},
        schedule, settings,
    },
    executor::{self, root},
    io::{datagram::ReceiveError, event::Selected},
    topology::lending,
};
use dope_manifold::{
    app::creation,
    network::datagram::{RejectCause, group, send::Outcome},
};
use dope_test::{
    harness::{
        observe::VecCellExt,
        peer::{self, udp},
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::{
    base::cell::region,
    buffer::{pool, resident::Domain, write::Sink as _},
};

pub struct State<'a> {
    pub client: net::SocketAddr,
    pub upstream: net::SocketAddr,
    pub received: Gate,
    pub errors: &'a Cell<Vec<Error>>,
}

pub enum Case<'a> {
    Forward,
    Budget {
        rejected: Gate,
    },
    Pooled {
        pool: &'a pool::Pool,
        pending: usize,
        slot: SlotIndex,
    },
    Failure {
        pool: &'a pool::Pool,
        outcomes: &'a Cell<Vec<Outcome>>,
    },
    Forced {
        pool: &'a pool::Pool,
    },
}

pub struct Report<'a> {
    pub reports: &'a mut Reports<1>,
    pub dropped: &'a Gate,
}

impl event::Report for Report<'_> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        assert_eq!(
            self.dropped.hits(),
            u32::from(matches!(event, Reclaimed::Close { .. })),
            "requests finish before owner release; descriptors close afterward"
        );
        event::Report::report(self.reports, event);
    }
}

pub struct PooledReport<'a> {
    pub reports: &'a mut Reports<1>,
    pub dropped: &'a Gate,
    pub pool: &'a pool::Pool,
}

impl event::Report for PooledReport<'_> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        let released = matches!(event, Reclaimed::Close { .. });
        assert_eq!(
            self.pool.available(),
            usize::from(released),
            "pooled flight retains its owner"
        );
        assert_eq!(
            self.dropped.hits(),
            u32::from(released),
            "requests finish before owner release; descriptors close afterward"
        );
        event::Report::report(self.reports, event);
    }
}

#[pin_project::pin_project(PinnedDrop)]
pub struct Handler<'a, 'd> {
    #[pin]
    sockets: group::raw::State<'d, KeyTag<0>>,
    state: State<'a>,
    case: Case<'a>,
    sent: Gate,
    dropped: Gate,
}

impl<'a, 'd> Handler<'a, 'd> {
    pub fn bind(
        plan: group::Plan<KeyTag<0>>,
        state: State<'a>,
        case: Case<'a>,
        sent: Gate,
        dropped: Gate,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, crate::common::Path>,
        domains: &'d mut (Domain, Domain),
    ) -> Result<Self, creation::Error> {
        let bind = (net::Ipv4Addr::LOCALHOST, 0).into();
        Ok(Self {
            sockets: plan.bind(bind, bind, driver, seed, domains)?,
            state,
            case,
            sent,
            dropped,
        })
    }

    pub fn local_addr(&self, slot: SlotIndex) -> Option<net::SocketAddr> {
        self.sockets.local_addr(slot)
    }

    fn packet(
        owner: Pin<&mut Self>,
        received: Result<(net::SocketAddr, Packet<'_, 'd>), ReceiveError>,
        source: SlotIndex,
    ) -> Result<(), Error> {
        let (address, packet) = received.map_err(Error::Receive)?;
        let this = owner.project();
        let state = this.state;
        let mut access = this.sockets;
        match this.case {
            Case::Budget { rejected } => {
                assert_eq!(packet.as_ref(), []);
                let error = access
                    .queue_packet(packet, source, address)
                    .err()
                    .ok_or(Error::Accepted)?;
                let (packet, cause) = error.into_parts();
                assert!(matches!(cause, RejectCause::Resident { .. }));
                assert_eq!(packet.as_ref(), []);
                rejected.hit();
            }
            Case::Forward => {
                let (slot, dest) = if source == SlotIndex::ZERO {
                    assert_eq!((address, packet.as_ref()), (state.client, &[1, 2][..]));
                    (SlotIndex::fixed::<1>(), state.upstream)
                } else {
                    assert_eq!(source, SlotIndex::fixed::<1>());
                    assert_eq!((address, packet.as_ref()), (state.upstream, &[3, 4][..]));
                    (SlotIndex::ZERO, state.client)
                };
                assert!(access.as_mut().queue_packet(packet, slot, dest).is_ok());
                state.received.hit();
            }
            Case::Pooled {
                pool,
                pending,
                slot,
            } => {
                assert_eq!((source, address), (SlotIndex::ZERO, state.client));
                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor
                    .write_slices([&[9][..], packet.as_ref()])
                    .map_err(Error::Write)?;
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .as_mut()
                    .queue_pooled(cursor, SlotIndex::fixed::<2>(), state.client)
                    .err()
                    .ok_or(Error::Accepted)?;
                let (cursor, cause) = rejected.into_parts();
                assert_eq!(
                    cause,
                    RejectCause::Slot {
                        requested: SlotIndex::fixed::<2>(),
                        capacity: 2,
                    }
                );
                assert_eq!(cursor.as_ref().as_ptr(), pointer);
                assert_eq!(cursor.as_ref(), &[9, 1, 2]);
                assert_eq!((cursor.spare_len(), pool.available()), (13, 1));
                assert!(
                    access
                        .as_mut()
                        .queue_pooled(cursor, *slot, state.client)
                        .is_ok()
                );

                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor.write_slice(&[3, 4]).map_err(Error::Write)?;
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .as_mut()
                    .queue_pooled(cursor, *slot, state.client)
                    .err()
                    .ok_or(Error::Accepted)?;
                let (cursor, cause) = rejected.into_parts();
                assert_eq!(
                    cause,
                    if *pending == 1 {
                        RejectCause::QueueFull
                    } else {
                        RejectCause::Resident {
                            required: NonZero::<usize>::MIN.saturating_add(15),
                            available: 0,
                        }
                    }
                );
                assert_eq!(cursor.as_ref().as_ptr(), pointer);
                assert_eq!(cursor.as_ref(), &[3, 4]);
                assert_eq!((cursor.spare_len(), pool.available()), (14, 0));
                drop(cursor);
                assert_eq!(pool.available(), 1);
                state.received.hit();
            }
            Case::Failure { pool, .. } => {
                assert_eq!((source, address), (SlotIndex::ZERO, state.client));
                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor.write_slice(packet.as_ref()).map_err(Error::Write)?;
                assert!(
                    access
                        .as_mut()
                        .queue_packet(packet, SlotIndex::fixed::<1>(), state.upstream,)
                        .is_ok()
                );
                assert!(
                    access
                        .as_mut()
                        .queue_pooled(cursor, SlotIndex::fixed::<1>(), state.upstream)
                        .is_ok()
                );
                state.received.hit();
            }
            Case::Forced { pool } => {
                assert_eq!(source, SlotIndex::ZERO);
                assert_eq!((address, packet.as_ref()), (state.client, &[1, 2][..]));
                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor.write_slice(packet.as_ref()).map_err(Error::Write)?;
                assert!(
                    access
                        .as_mut()
                        .queue_pooled(cursor, SlotIndex::fixed::<1>(), state.upstream)
                        .is_ok()
                );
                assert!(
                    access
                        .as_mut()
                        .queue_packet(packet, SlotIndex::fixed::<1>(), state.upstream)
                        .is_ok()
                );
                state.received.hit();
            }
        }
        Ok(())
    }

    fn sent(case: &Case<'_>, sent: &Gate, outcome: Outcome) {
        match case {
            Case::Budget { .. } => sent.hit(),
            Case::Forward => {
                assert!(matches!(outcome, Outcome::Sent(bytes) if bytes.into_raw() == 2));
                sent.hit();
            }
            Case::Pooled { pool, .. } => {
                assert!(matches!(outcome,
                    Outcome::Sent(bytes) if bytes.into_raw() == 3
                ));
                assert_eq!(pool.available(), 2, "payload released before callback");
                sent.hit();
            }
            Case::Failure { outcomes, .. } => {
                outcomes.push(outcome);
                sent.hit();
            }
            Case::Forced { .. } => {
                sent.hit();
            }
        }
    }
}

#[pin_project::pinned_drop]
impl PinnedDrop for Handler<'_, '_> {
    fn drop(self: Pin<&mut Self>) {
        self.project().dropped.hit();
    }
}

impl<'d> executor::raw::Layout<'d> for Handler<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the root retains its exact socket set through terminal CQ or quiescence.
unsafe impl<'d> lending::raw::Resume<'d> for Handler<'_, 'd> {}

// SAFETY: every member remains in the same pinned group through native completion and finish.
unsafe impl<'d> executor::raw::App<'d> for Handler<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        mut owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.as_mut().project();
        let received = match event.select() {
            Selected::RecvData(member) => this
                .sockets
                .as_mut()
                .receive::<false, _>(member, &mut *driver)?,
            Selected::RecvEof(member) => this
                .sockets
                .as_mut()
                .receive::<true, _>(member, &mut *driver)?,
            Selected::RecvCancelled(member) => this
                .sockets
                .as_mut()
                .receive::<false, _>(member, &mut *driver)?,
            Selected::RecvExhausted(member) => this
                .sockets
                .as_mut()
                .receive::<false, _>(member, &mut *driver)?,
            Selected::RecvStarved(member) => this
                .sockets
                .as_mut()
                .receive::<false, _>(member, &mut *driver)?,
            Selected::RecvFailed(member) => this
                .sockets
                .as_mut()
                .receive::<false, _>(member, &mut *driver)?,
            Selected::SendOwned(member) => {
                if let Some(outcome) = this.sockets.sender_mut().complete(member)? {
                    Self::sent(this.case, this.sent, outcome);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some((source, received)) = received {
            let errors = owner.as_ref().get_ref().state.errors;
            if let Err(error) = Self::packet(owner, received, source) {
                errors.push(error);
            }
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<
            'd,
            impl event::Report<Event = crate::common::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = owner.as_mut().project();
        if !this.sockets.sender().is_accepting() {
            while let Some((_, outcome, payload)) =
                this.sockets.as_mut().sender_mut().retire(turn.maint())
            {
                drop(payload);
                if matches!(outcome, Outcome::Submit(_)) {
                    Self::sent(this.case, this.sent, outcome);
                }
            }
            this.sockets.retry_stop(&mut *driver);
            return;
        }
        // SAFETY: the installed group retains all submitted owners through native completion.
        if let Err((slot, error)) =
            unsafe { this.sockets.as_mut().submit(turn.app(), &mut *driver) }
        {
            let errors = owner.as_ref().get_ref().state.errors;
            if let Err(error) = Self::packet(owner, Err(ReceiveError::Submit(error)), slot) {
                errors.push(error);
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.sockets.progress(&view.regions().0, state)
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        owner.project().sockets.activate(target)
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        this.sockets.as_mut().stop(&mut *driver);
        while let Some((_, outcome, payload)) =
            this.sockets.as_mut().sender_mut().retire(turn.maint())
        {
            drop(payload);
            if matches!(outcome, Outcome::Submit(_)) {
                Self::sent(this.case, this.sent, outcome);
            }
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl event::Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        let mut sends = this.sockets.as_mut().sender_mut().finish(proof);
        while let Some(outcome) = sends.next_drop() {
            if matches!(outcome, Outcome::Submit(_)) {
                Self::sent(this.case, this.sent, outcome);
            }
        }
        this.sockets.finish(proof);
    }
}

pub struct Read<'a> {
    pub socket: &'a udp::Socket<'a>,
    pub bytes: &'a mut [u8],
    pub credits: NonZero<usize>,
}

impl<'d> root::Root<'d> for Read<'_> {
    type Output = Result<(usize, net::SocketAddr, usize), peer::Error>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, work, _) = context.into_parts();
        let this = this.get_mut();
        while work.remaining() > this.credits.get() {
            let _ = work.permit();
        }
        match this.socket.recv_from(this.bytes) {
            Err(peer::Error::Syscall(cause)) if cause.is_block() => {
                wake.wake();
                Poll::Pending
            }
            result => {
                Poll::Ready(result.map(|(length, source)| (length, source, work.remaining())))
            }
        }
    }
}
