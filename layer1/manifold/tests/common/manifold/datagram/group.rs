use crate::common::manifold::datagram::{Error, Packet};
use dope_core::dope_sys::io::{
    reactor::event::{self, Reclaimed},
    socket::route::count::Count,
};
use std::{cell::Cell, net, num::NonZero, task::Poll};

use dope_core::{
    driver::{
        self,
        route::{KeyTag, indices::SlotIndex},
    },
    executor::root,
    io::datagram::{self, ReceiveError},
};
use dope_manifold::{
    app::creation,
    network::datagram::{RejectCause, group, group::state::Queue, send::Outcome},
};
use dope_test::{
    harness::{
        observe::VecCellExt,
        peer::{self, udp},
        signals::{LocalGate, LocalGateRef, Progress as _},
    },
    reclaim::Reports,
};
use o3::{
    base::{Either, cell::region},
    buffer::{pool, resident::Domain, write::Sink as _},
};

#[derive(Default)]
pub struct State {
    pub received: LocalGate,
    pub sent: LocalGate,
    pub dropped: LocalGate,
    pub errors: Cell<Vec<Error>>,
}

pub enum Case<'a> {
    Budget,
    Forward {
        client: net::SocketAddr,
        upstream: net::SocketAddr,
    },
    Pooled {
        client: net::SocketAddr,
        pool: &'a pool::Pool,
        pending: usize,
        slot: SlotIndex,
    },
    Failure {
        client: net::SocketAddr,
        upstream: net::SocketAddr,
        pool: &'a pool::Pool,
        outcomes: &'a Cell<Vec<Outcome>>,
    },
    Forced {
        client: net::SocketAddr,
        upstream: net::SocketAddr,
        pool: &'a pool::Pool,
    },
}

pub struct Report<'a> {
    pub reports: &'a mut Reports<1>,
    pub dropped: LocalGateRef<'a>,
    pub pool: Option<&'a pool::Pool>,
}

impl event::Report for Report<'_> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        let released = matches!(event, Reclaimed::Close { .. });
        if let Some(pool) = self.pool {
            assert_eq!(
                pool.available(),
                usize::from(released),
                "pooled flight retains its owner"
            );
        }
        assert_eq!(
            self.dropped.hits(),
            u32::from(released),
            "requests finish before owner release; descriptors close afterward"
        );
        event::Report::report(self.reports, event);
    }
}

pub struct Handler<'a> {
    state: &'a State,
    case: Case<'a>,
}

impl State {
    pub fn counts(&self) -> (u32, u32, u32) {
        (
            self.received.handle().hits(),
            self.sent.handle().hits(),
            self.dropped.handle().hits(),
        )
    }

    pub fn bind<'a, 'd>(
        &'a self,
        plan: group::Plan<KeyTag<0>>,
        case: Case<'a>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, crate::common::Path>,
        domains: &'d mut (Domain, Domain),
    ) -> Result<
        (group::App<'d, KeyTag<0>, Handler<'a>>, net::SocketAddr),
        Either<datagram::Error, creation::Error>,
    > {
        let bind = (net::Ipv4Addr::LOCALHOST, 0).into();
        let port = datagram::Group::bind::<false>(bind, Count::MIN).map_err(Either::Left)?;
        let front = port.local_addr();
        let sockets = plan
            .bind(front, bind, driver, seed, domains)
            .map_err(Either::Right)?;
        Ok((
            group::App::new(sockets, Handler { state: self, case }),
            front,
        ))
    }
}

impl Handler<'_> {
    fn try_packet<'d>(
        &mut self,
        mut access: Queue<'_, 'd, KeyTag<0>>,
        received: Result<(net::SocketAddr, Packet<'_, 'd>), ReceiveError>,
        source: SlotIndex,
    ) -> Result<(), Error> {
        let (address, packet) = received.map_err(Error::Receive)?;
        match self.case {
            Case::Budget => {
                assert_eq!(packet.as_ref(), []);
                let error = access
                    .queue_packet(packet, source, address)
                    .err()
                    .ok_or(Error::Accepted)?;
                let (packet, cause) = error.into_parts();
                assert!(matches!(cause, RejectCause::Resident { .. }));
                assert_eq!(packet.as_ref(), []);
            }
            Case::Forward { client, upstream } => {
                let (slot, dest) = if source == SlotIndex::ZERO {
                    assert_eq!((address, packet.as_ref()), (client, &[1, 2][..]));
                    (SlotIndex::fixed::<1>(), upstream)
                } else {
                    assert_eq!(source, SlotIndex::fixed::<1>());
                    assert_eq!((address, packet.as_ref()), (upstream, &[3, 4][..]));
                    (SlotIndex::ZERO, client)
                };
                assert!(access.queue_packet(packet, slot, dest).is_ok());
            }
            Case::Pooled {
                client,
                pool,
                pending,
                slot,
            } => {
                assert_eq!((source, address), (SlotIndex::ZERO, client));
                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor
                    .write_slices([&[9][..], packet.as_ref()])
                    .map_err(Error::Write)?;
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .queue_pooled(cursor, SlotIndex::fixed::<2>(), client)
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
                assert!(access.queue_pooled(cursor, slot, client).is_ok());

                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor.write_slice(&[3, 4]).map_err(Error::Write)?;
                let pointer = cursor.as_ref().as_ptr();
                let rejected = access
                    .queue_pooled(cursor, slot, client)
                    .err()
                    .ok_or(Error::Accepted)?;
                let (cursor, cause) = rejected.into_parts();
                assert_eq!(
                    cause,
                    if pending == 1 {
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
                drop(cursor);
                assert_eq!(pool.available(), 1);
            }
            Case::Failure {
                client,
                upstream,
                pool,
                ..
            }
            | Case::Forced {
                client,
                upstream,
                pool,
            } => {
                assert_eq!((source, address), (SlotIndex::ZERO, client));
                let forced = matches!(self.case, Case::Forced { .. });
                if forced {
                    assert_eq!(packet.as_ref(), &[1, 2]);
                }
                let mut cursor = pool.cursor().ok_or(Error::Pool)?;
                cursor.write_slice(packet.as_ref()).map_err(Error::Write)?;
                let slot = SlotIndex::fixed::<1>();
                if forced {
                    assert!(access.queue_pooled(cursor, slot, upstream).is_ok());
                    assert!(access.queue_packet(packet, slot, upstream).is_ok());
                } else {
                    assert!(access.queue_packet(packet, slot, upstream).is_ok());
                    assert!(access.queue_pooled(cursor, slot, upstream).is_ok());
                }
            }
        }
        self.state.received.handle().hit();
        Ok(())
    }
}

impl<'d> group::Handler<'d, KeyTag<0>> for Handler<'_> {
    fn packet(
        &mut self,
        queue: Queue<'_, 'd, KeyTag<0>>,
        received: Result<(net::SocketAddr, Packet<'_, 'd>), ReceiveError>,
        source: SlotIndex,
    ) {
        if let Err(error) = self.try_packet(queue, received, source) {
            self.state.errors.push(error);
        }
    }

    fn sent(&mut self, outcome: Outcome) {
        match &self.case {
            Case::Budget | Case::Forced { .. } => {}
            Case::Forward { .. } => {
                assert!(matches!(outcome, Outcome::Sent(bytes) if bytes.into_raw() == 2));
            }
            Case::Pooled { pool, .. } => {
                assert!(matches!(outcome,
                    Outcome::Sent(bytes) if bytes.into_raw() == 3
                ));
                assert_eq!(pool.available(), 2, "payload released before callback");
            }
            Case::Failure { outcomes, .. } => {
                outcomes.push(outcome);
            }
        }
        self.state.sent.handle().hit();
    }
}

impl Drop for Handler<'_> {
    fn drop(&mut self) {
        self.state.dropped.handle().hit();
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
