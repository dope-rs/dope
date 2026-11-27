use std::{
    cell::Cell,
    marker::PhantomData,
    net,
    ops::ControlFlow,
    pin::Pin,
    task::Poll,
    time::{Duration, Instant},
};

use dope_core::{
    driver::{
        self, life,
        retained::flight,
        route::{Epoch, KeyTag, indices::SlotIndex, kind},
        storage,
    },
    executor::{self, raw, root, session},
    io::{
        datagram, event,
        fd::handles::{Datagram, Descriptor},
        socket::install::Install,
    },
};
use dope_sys::io::socket::route::{Plan, count, selector::Selector};

pub const SELECTOR: Selector = Selector::fixed::<0, 0x80, 1, 10, 5, 9, 6, 16>();

pub fn is_available(
    result: &Result<datagram::Group, datagram::Error>,
    address: net::SocketAddr,
    plan: Plan,
) -> bool {
    if std::env::consts::OS == "macos" {
        assert_eq!(
            result.as_ref().err(),
            Some(&datagram::Error::Unsupported { address, plan })
        );
        return false;
    }
    true
}

pub struct Packet {
    pub bytes: Vec<u8>,
    pub worker: Option<usize>,
    pub broadcast: bool,
}

struct Round<'g> {
    entries: Vec<(count::Index, datagram::Lease<'g>)>,
    address: net::SocketAddr,
    packets: Vec<Packet>,
    retire_zero: bool,
}

pub fn run(group: &mut datagram::Group, packets: Vec<Packet>, retire_zero: bool) {
    let op = Round {
        address: group.local_addr(),
        entries: group.entries().collect(),
        packets,
        retire_zero,
    };
    let config = super::Runtime::quic::<4, 512>()
        .file_slots(driver::settings::FileSlots::fixed::<0, 4>())
        .config();
    let mut creation = life::creation::Attempt::new();
    let driver = creation.try_driver(config).ok().expect("driver");
    let mut teardown = life::domain::Teardown::default();
    executor::enter(
        life::domain::Generation::new(driver),
        &mut teardown,
        (),
        op,
        &mut (),
    )
    .ok()
    .expect("routed retirement");
}

struct Received<'a, 'd> {
    sockets: Vec<Datagram<'d>>,
    packet: &'a Cell<Option<(usize, datagram::Decoded<'d>)>>,
    seen: &'a Cell<usize>,
}

impl<'d> raw::Layout<'d> for Received<'_, 'd> {
    type Scope = PhantomData<KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: all adopted members and their receive storage stay with the same
// installed driver generation until every native owner is quiescent.
unsafe impl<'d> raw::App<'d> for Received<'_, 'd> {
    const ROUTES: driver::settings::Routes = driver::settings::Routes::singleton::<KeyTag<7>>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        _: driver::schedule::Turn<'_, 'd>,
        _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.into_dispatch()),
        };
        let (done, _) = member.take();
        let (target, _, buffer) = done.into_parts();
        let decoded = datagram::Decoded::decode(buffer);
        assert!(
            this.packet
                .replace(Some((target.slot().index().get() as usize, decoded)))
                .is_none()
        );
        this.seen.set(this.seen.get() + 1);
        ControlFlow::Continue(())
    }

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut life::finish::Finish<'_, 'd, impl dope_core::io::Report>,
    ) {
        this.get_mut().sockets.clear();
    }
}

struct Window<'a> {
    seen: &'a Cell<usize>,
    deadline: Instant,
}

impl<'d> root::Root<'d> for Window<'_> {
    type Output = ();
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (this, wake, _, _) = context.into_parts();
        if this.seen.get() != 0 || Instant::now() >= this.deadline {
            Poll::Ready(())
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}

impl<Report: dope_core::io::Report> executor::Op<(), (), Report> for Round<'_> {
    type Output = ();
    fn run<'i, 'life, 'p, 'd>(
        self,
        _: storage::Loan<'life, 'p, 'd, ()>,
        mut session: session::Session<'i, 'life, 'd, (), Report>,
    ) where
        'd: 'p,
        'p: 'life,
        'life: 'i,
        Self: 'd,
    {
        type Route = KeyTag<7>;
        let context = session.scope().lifecycle();
        let slots = context
            .context()
            .storage()
            .try_flights(flight::Need::<Route>::new(flight::Capacity::fixed::<4>()))
            .expect("receive flights")
            .slots();
        let mut sockets = Vec::new();
        for (index, lease) in self.entries {
            let (socket, local) =
                Install::adopt_routed(context.context(), lease).expect("routed adoption");
            assert_eq!(local, self.address);
            if self.retire_zero && index == count::Index::ZERO {
                Descriptor::close(Descriptor::from(socket), context);
                continue;
            }
            let target = context
                .driver_ref()
                .targets::<Route>()
                .bind(
                    SlotIndex::try_from(index.into_raw() as u32).expect("route slot"),
                    Epoch::INITIAL,
                )
                .operation::<kind::Recv>();
            drop(
                slots
                    .recv_dgram(context.context(), &socket, target)
                    .expect("receive admission"),
            );
            sockets.push(socket);
        }
        let loopback = if self.address.is_ipv4() {
            net::SocketAddr::from(([127, 0, 0, 1], 0))
        } else {
            net::SocketAddr::from((net::Ipv6Addr::LOCALHOST, 0))
        };
        let senders = [(); 2].map(|()| {
            let socket = net::UdpSocket::bind(loopback).expect("sender");
            socket.set_broadcast(true).expect("broadcast sender");
            socket
        });
        let output = Cell::new(None);
        let seen = Cell::new(0);
        let mut completion = session::Completion::new();
        session
            .with_app(
                &mut completion,
                Received {
                    sockets,
                    packet: &output,
                    seen: &seen,
                },
                |mut app| {
                    for packet in self.packets {
                        for sender in &senders {
                            let mut address = loopback;
                            if packet.broadcast {
                                address.set_ip([127, 255, 255, 255].into());
                            }
                            address.set_port(self.address.port());
                            sender
                                .send_to(&packet.bytes, address)
                                .expect("send datagram");
                            seen.set(0);
                            app.drive_for(
                                Duration::from_secs(1),
                                Window {
                                    seen: &seen,
                                    deadline: Instant::now() + Duration::from_millis(100),
                                },
                            )
                            .expect("routed receive window");
                            assert_eq!(
                                seen.get(),
                                usize::from(packet.worker.is_some()),
                                "missing or duplicate packet"
                            );
                            if let Some((worker, decoded)) = output.take() {
                                assert_eq!(packet.worker, Some(worker), "wrong worker");
                                let (source, payload) = match decoded {
                                    datagram::Decoded::Packet { source, payload } => {
                                        Ok((source, payload))
                                    }
                                    other => Err(std::mem::discriminant(&other)),
                                }
                                .expect("complete datagram");
                                assert_eq!(source, sender.local_addr().expect("sender address"));
                                assert_eq!(payload.as_ref(), packet.bytes);
                            }
                        }
                    }
                },
            )
            .expect("routed owner retirement");
    }
}
