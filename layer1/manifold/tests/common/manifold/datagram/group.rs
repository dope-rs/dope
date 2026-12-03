use dope_core::io::event::Dispatch;
use std::{
    cell::Cell, marker::PhantomData, net, num::NonZero, ops::ControlFlow, pin::Pin, task::Poll,
};

use dope_core::executor::root;
use dope_core::{
    driver::{
        self, life,
        route::{KeyTag, indices::SlotIndex},
        schedule, settings,
    },
    executor::raw,
    io::{self, datagram::ReceiveError, event::Selected},
};
use dope_manifold::{
    app::creation,
    network::datagram::{
        RejectCause,
        group::{self, Group},
        packet::Packet,
        send::Outcome,
    },
};
use dope_test::{
    harness::{
        observe::VecCellExt,
        peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::buffer::{pool, write::Sink as _};

pub struct State {
    pub client: net::SocketAddr,
    pub upstream: net::SocketAddr,
    pub received: Gate,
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

impl io::Report for Report<'_> {
    fn report(&mut self, event: io::Reclaimed) {
        assert_eq!(
            self.dropped.hits(),
            u32::from(matches!(event, io::Reclaimed::Close { .. })),
            "requests finish before owner release; descriptors close afterward"
        );
        io::Report::report(self.reports, event);
    }
}

pub struct PooledReport<'a> {
    pub reports: &'a mut Reports<1>,
    pub dropped: &'a Gate,
    pub pool: &'a pool::Pool,
}

impl io::Report for PooledReport<'_> {
    fn report(&mut self, event: io::Reclaimed) {
        let released = matches!(event, io::Reclaimed::Close { .. });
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
        io::Report::report(self.reports, event);
    }
}

#[pin_project::pin_project(PinnedDrop)]
pub struct Handler<'a, 'd> {
    #[pin]
    sockets: Group<'d, KeyTag<0>>,
    state: State,
    case: Case<'a>,
    sent: Gate,
    dropped: Gate,
}

impl<'a, 'd> Handler<'a, 'd> {
    pub fn bind(
        plan: group::Plan<KeyTag<0>>,
        first: net::SocketAddr,
        members: net::SocketAddr,
        state: State,
        case: Case<'a>,
        sent: Gate,
        dropped: Gate,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            sockets: plan.bind(first, members, driver)?,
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
    ) {
        let this = owner.project();
        let state = this.state;
        let mut access = this.sockets;
        match this.case {
            Case::Budget { rejected } => {
                let (address, packet) = received.expect("valid datagram");
                assert_eq!(packet.as_ref(), []);
                let error = access
                    .queue_packet(packet, source, address)
                    .expect_err("packet retains its complete receive slot");
                let (packet, cause) = error.into_parts();
                assert!(matches!(cause, RejectCause::Resident { .. }));
                assert_eq!(packet.as_ref(), []);
                rejected.hit();
            }
            Case::Forward => {
                let (address, packet) = received.expect("valid datagram");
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
                let (address, packet) = received.expect("valid datagram");
                assert_eq!((source, address), (SlotIndex::ZERO, state.client));
                let mut cursor = pool.cursor().expect("first owner");
                cursor
                    .write_slices([&[9][..], packet.as_ref()])
                    .expect("prefixed payload fits");
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .as_mut()
                    .queue_pooled(cursor, SlotIndex::fixed::<2>(), state.client)
                    .expect_err("slot outside this group");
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

                let mut cursor = pool.cursor().expect("second owner");
                cursor.write_slice(&[3, 4]).expect("second payload fits");
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .as_mut()
                    .queue_pooled(cursor, *slot, state.client)
                    .expect_err("first owner consumes admission");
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
                let (address, packet) = received.expect("valid datagram");
                assert_eq!((source, address), (SlotIndex::ZERO, state.client));
                let mut cursor = pool.cursor().expect("pooled owner");
                cursor.write_slice(packet.as_ref()).expect("payload fits");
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
                let (address, packet) = received.expect("valid datagram");
                assert_eq!(source, SlotIndex::ZERO);
                assert_eq!((address, packet.as_ref()), (state.client, &[1, 2][..]));
                let mut cursor = pool.cursor().expect("pooled owner");
                cursor.write_slice(packet.as_ref()).expect("payload fits");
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
    }

    fn sent(case: &Case<'_>, sent: &Gate, outcome: Outcome) {
        match case {
            Case::Budget { .. } => unreachable!("send"),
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

impl<'d> raw::Layout<'d> for Handler<'_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the root retains its exact socket set through terminal CQ or quiescence.
unsafe impl<'d> dope_core::topology::lending::raw::Resume<'d> for Handler<'_, 'd> {}

// SAFETY: every member remains in the same pinned group through native completion and finish.
unsafe impl<'d> raw::App<'d> for Handler<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        mut owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.as_mut().project();
        let received = match event.select() {
            Selected::RecvData(member) => this.sockets.as_mut().data(member, &mut *driver)?,
            Selected::RecvEof(member) => this.sockets.as_mut().eof(member, &mut *driver)?,
            Selected::RecvCancelled(member) => {
                this.sockets.as_mut().cancelled(member, &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                this.sockets.as_mut().exhausted(member, &mut *driver)?
            }
            Selected::RecvStarved(member) => this.sockets.as_mut().starved(member, &mut *driver)?,
            Selected::RecvFailed(member) => this.sockets.as_mut().failed(member, &mut *driver)?,
            Selected::SendOwned(member) => {
                if let Some(outcome) = this.sockets.complete(member)? {
                    Self::sent(this.case, this.sent, outcome);
                }
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some((source, received)) = received {
            Self::packet(owner, received, source);
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = owner.as_mut().project();
        if !this.sockets.is_accepting() {
            while let Some(outcome) = this.sockets.as_mut().retire(turn.maint()) {
                if matches!(outcome, Outcome::Submit(_)) {
                    Self::sent(this.case, this.sent, outcome);
                }
            }
            this.sockets.retry_stop(&mut *driver);
            return;
        }
        let first = this.sockets.as_mut().send_first(turn.app());
        for send in [first, !first] {
            if send {
                loop {
                    // SAFETY: this installed group retains all submitted owners through finish.
                    match unsafe { this.sockets.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(_) => return,
                    }
                }
            } else {
                // SAFETY: each member remains pinned in this exact installed group.
                if let Err((slot, error)) =
                    unsafe { this.sockets.as_mut().arm(turn.app(), &mut *driver) }
                {
                    Self::packet(owner, Err(ReceiveError::Submit(error)), slot);
                    return;
                }
            }
        }
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.sockets.progress(&view.regions().0, state)
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        owner.project().sockets.activate(target)
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let mut this = owner.project();
        this.sockets.as_mut().stop(&mut *driver);
        while let Some(outcome) = this.sockets.as_mut().retire(turn.maint()) {
            if matches!(outcome, Outcome::Submit(_)) {
                Self::sent(this.case, this.sent, outcome);
            }
        }
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let mut this = owner.project();
        let mut sends = this.sockets.as_mut().finish_sends(proof);
        while let Some(outcome) = sends.next_drop() {
            if matches!(outcome, Outcome::Submit(_)) {
                Self::sent(this.case, this.sent, outcome);
            }
        }
        drop(sends);
        this.sockets.finish_receive(proof);
    }
}

pub struct Read<'a> {
    pub socket: &'a peer::udp::Socket<'a>,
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
