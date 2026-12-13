use o3::base::{cell::region, num::Epoch};
use std::{
    cell::Cell,
    env::consts::OS,
    iter, mem, net,
    os::fd,
    time::{Duration, Instant},
};

use dope_core::{
    Errno,
    driver::{
        life::{Core, domain::Place},
        route::{KeyTag, Tag, indices::SlotIndex},
        settings::{Config, FileSlots},
        storage::Loan,
    },
    executor::{Build as _, root::Runner as _, session::PROPAGATE},
    io::{datagram, fd::handles::Descriptor, socket::install::Install},
};
use dope_sys::io::socket::route::{
    Plan, count,
    selector::{Bootstrap, PrefixPlan},
};
use dope_test::{
    alloc::Tracker,
    reclaim::{Matches as _, Reports},
    setup::profile,
};

pub mod common;
use common::{
    contract::reclaim::Canceled,
    driver::Native as _,
    rt::route::{Packet, Received, SELECTOR, Window},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn routes_packets() {
    fn loopback(addr: net::SocketAddr) -> net::SocketAddr {
        if addr.is_ipv4() {
            common::LOCALHOST
        } else {
            net::SocketAddr::from((net::Ipv6Addr::LOCALHOST, 0))
        }
    }

    fn routed<'env, 'd>(
        (entries, packets, retire, mut pending): (
            impl Iterator<Item = (count::Index, datagram::Lease<'env>)>,
            Vec<Packet>,
            bool,
            Option<net::UdpSocket>,
        ),
        _: Loan<'_, '_, 'd, ()>,
        core: &mut Core<'env, 'd, (), Reports<1>>,
        _: &'d mut (),
        _: region::Seed<'d, ((), ())>,
    ) {
        let mut entries = entries.peekable();
        let addr = entries.peek().expect("route").1.local_addr();
        let (_, context, _) = core.split();
        let slots = context
            .context()
            .try_slots::<KeyTag<7>, 4>()
            .expect("receive flights");
        let mut sockets = Vec::new();
        for (index, lease) in entries {
            let (socket, local) =
                Install::adopt_routed(context.context(), lease).expect("routed adoption");
            assert_eq!(local, addr);
            if retire && index == count::Index::ZERO {
                context.release(Descriptor::from(socket));
                continue;
            }
            let target = context
                .driver_ref()
                .targets::<KeyTag<7>>()
                .bind(
                    SlotIndex::try_from(index.into_raw() as u32).expect("route slot"),
                    Epoch::INITIAL,
                )
                .operation();
            drop(
                slots
                    .recv_dgram(context.context(), &socket, target)
                    .expect("receive admission"),
            );
            sockets.push(socket);
        }
        let loopback = loopback(addr);
        let senders = [(); 2].map(|()| {
            let socket = net::UdpSocket::bind(loopback).expect("sender");
            socket.set_broadcast(true).expect("broadcast sender");
            socket
        });
        let output = Cell::new(None);
        let seen = Cell::new(0);
        PROPAGATE
            .run(
                core,
                Received {
                    sockets,
                    packet: &output,
                    seen: &seen,
                },
                (),
                |app| {
                    for packet in packets {
                        for sender in &senders {
                            let mut address = loopback;
                            if packet.broadcast {
                                address.set_ip([127, 255, 255, 255].into());
                            }
                            address.set_port(addr.port());
                            let queued = pending.take();
                            let sender = if let Some(peer) = &queued {
                                peer
                            } else {
                                sender
                                    .send_to(&packet.bytes, address)
                                    .expect("send datagram");
                                sender
                            };
                            seen.set(0);
                            app.run_turns(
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
                                    other => Err(mem::discriminant(&other)),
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

    fn drive<'env>(
        entries: impl Iterator<Item = (count::Index, datagram::Lease<'env>)> + 'env,
        packets: Vec<Packet>,
        retire: bool,
        pending: Option<net::UdpSocket>,
    ) {
        let config = Config::for_profile::<profile::Datagram<4, 512>>()
            .with_files(FileSlots::fixed::<0, 4>());
        let mut reports = Reports::new(config, [<KeyTag<7> as Tag>::ROUTE]);
        let mut place = Place::default();
        let native =
            ().try_build(config, &mut place)
                .map_err(|error| format!("{:?}", error.kind()))
                .expect("routed setup");
        native
            .run(
                (),
                (entries, packets, retire, pending),
                routed,
                &mut reports,
            )
            .map_err(|error| error.failure())
            .expect("routed retirement");
        for event in reports.events().expect("valid reclamation") {
            assert!(Canceled.matches(event), "{event:?}");
        }
    }
    let count = count::Count::try_from(2).expect("route count");
    let prefix = PrefixPlan::fixed::<31, 0xc0, 0x14, 0x16>();
    for framing in [None, Some(prefix)] {
        let mut plan = Plan::new(count, SELECTOR);
        if let Some(prefix) = framing {
            plan = plan.with_prefix(prefix);
        }
        let address = common::LOCALHOST;
        let group = datagram::Group::bind::<false>(address, plan);
        if OS == "macos" {
            assert_eq!(
                group.as_ref().err(),
                Some(&datagram::Error::Unsupported { address, plan })
            );
            return;
        }
        let mut group = group.expect("routing group");
        let mut packets = Vec::new();
        for key in 0..2 {
            for (first, length, key_at) in [(0x40, 10, 1), (0x80, 16, 6)] {
                let tags = framing.into_iter().flat_map(PrefixPlan::tags).map(Some);
                for tag in iter::once(None).chain(tags) {
                    let base = if tag.is_some() { 31 } else { 0 };
                    let mut bytes = vec![0; base + length];
                    if let Some(tag) = tag {
                        bytes[0] = tag;
                    }
                    bytes[base] = first;
                    bytes[base + 5] = 9;
                    bytes[base + key_at] = key as u8;
                    packets.push(Packet {
                        bytes,
                        worker: Some(key),
                        broadcast: false,
                    });
                }
            }
        }
        packets.push(Packet {
            bytes: vec![0x80; 15],
            worker: None,
            broadcast: false,
        });
        if framing.is_some() {
            for (inner, length, declared, key) in [
                (0x40, 31, 9, 0),
                (0x14, 47, 9, 0),
                (0x16, 47, 9, 0),
                (0x15, 47, 9, 0),
                (0x80, 46, 9, 0),
                (0x80, 47, 8, 0),
                (0x40, 41, 9, 2),
            ] {
                let mut bytes = vec![0; 47];
                bytes[0] = 0x14;
                bytes[31] = inner;
                bytes[32] = key;
                bytes[36] = declared;
                bytes[37] = key;
                bytes.truncate(length);
                packets.push(Packet {
                    bytes,
                    worker: None,
                    broadcast: false,
                });
            }
            let mut bytes = vec![0; 47];
            bytes[0] = 0x15;
            bytes[31] = 0x40;
            packets.push(Packet {
                bytes,
                worker: None,
                broadcast: false,
            });
        }
        drive(group.entries(), packets, false, None);
    }
    let boot = Bootstrap::fixed::<1, 1, 0xe0, 0xc0, 8, 20>();
    let cid = [0xa5; 255];
    let issued = [1; 9];
    let mut tail = [0xa5; 20];
    tail[19] = 0xa4;
    for (width, workers, boot) in [
        (2_u16, [Some(0); 4], boot),
        (3, [Some(0); 4], boot),
        (4, [Some(0); 4], boot),
        (
            2,
            [Some(0), None, None, None],
            Bootstrap::fixed::<1, 1, 0xe0, 0xc0, 8, 8>(),
        ),
    ] {
        let count = count::Count::try_from(width).expect("dense route count");
        let outside = [width as u8; 9];
        for framing in [None, Some(prefix)] {
            let mut plan = Plan::new(count, SELECTOR).with_boot(boot);
            if let Some(prefix) = framing {
                plan = plan.with_prefix(prefix);
            }
            let mut group =
                datagram::Group::bind::<false>(common::LOCALHOST, plan).expect("bootstrap group");
            let base = framing.map_or(0, |p| usize::from(p.extent().get()));
            let mut packets = Vec::new();
            for (first, version, key, expected, missing) in [
                (0x40, 0_u32, issued.as_slice(), Some(1), 0),
                (0x80, 0, issued.as_slice(), Some(1), 0),
                (0xc0, 1, issued.as_slice(), Some(1), 0),
                (0xd0, 1, issued.as_slice(), Some(1), 0),
                (0xe0, 1, issued.as_slice(), Some(1), 0),
                (0x80, 0x87654321, issued.as_slice(), Some(1), 0),
                (0xc0, 1, &cid[..8], workers[0], 0),
                (0xd0, 1, &cid[..8], workers[0], 0),
                (0xc0, 1, &cid[..9], workers[1], 0),
                (0xd0, 1, &cid[..9], workers[1], 0),
                (0xc0, 1, &cid[..20], workers[2], 0),
                (0xd0, 1, &cid[..20], workers[2], 0),
                (0xc0, 1, tail.as_slice(), workers[3], 0),
                (0x80, 0x87654321, &cid[..0], Some(0), 0),
                (0x90, 2, &cid[..7], Some(0), 0),
                (0xa0, 2, &cid[..21], Some(0), 0),
                (0xb0, 2, cid.as_slice(), Some(0), 0),
                (0x40, 0, outside.as_slice(), None, 0),
                (0x40, 0, issued.as_slice(), None, 1),
                (0xc0, 0, &cid[..8], None, 0),
                (0x80, 1, &cid[..8], None, 0),
                (0xe0, 1, &cid[..8], None, 0),
                (0xc0, 1, &cid[..7], None, 0),
                (0xc0, 1, &cid[..21], None, 0),
                (0xc0, 1, &cid[..20], workers[2], 2),
                (0x80, 2, &cid[..0], None, 3),
            ] {
                let long = first & 0x80 != 0;
                let start = base + if long { 6 } else { 1 };
                let end = start + key.len();
                let mut bytes = vec![0; end + usize::from(long)];
                if let Some(prefix) = framing {
                    bytes[0] = prefix.tags()[0];
                }
                bytes[base] = first;
                if long {
                    bytes[base + 1..base + 5].copy_from_slice(&version.to_be_bytes());
                    bytes[base + 5] = key.len() as u8;
                }
                bytes[start..end].copy_from_slice(key);
                bytes.truncate(bytes.len() - missing);
                packets.push(Packet {
                    bytes,
                    worker: expected,
                    broadcast: false,
                });
            }
            drive(group.entries(), packets, false, None);
        }
    }
    let count = count::Count::try_from(3).expect("route count");
    let plan = Plan::new(count, SELECTOR);
    let packet = |key, fanout| {
        let mut bytes = vec![0; 10];
        bytes[1] = key;
        Packet {
            bytes,
            worker: (key < 3).then_some(usize::from(key)),
            broadcast: fanout,
        }
    };
    for address in [
        net::SocketAddr::from(([0, 0, 0, 0], 0)),
        net::SocketAddr::from((net::Ipv6Addr::UNSPECIFIED, 0)),
    ] {
        let mut group = datagram::Group::bind::<false>(address, plan).expect("wildcard group");
        let mut packets = Vec::new();
        for fanout in [false, true]
            .into_iter()
            .take(if address.is_ipv4() { 2 } else { 1 })
        {
            for key in [1, 2, 3] {
                packets.push(packet(key, fanout));
            }
        }
        drive(group.entries(), packets, true, None);
        let addr = group.local_addr();
        let mut entries = group.entries();
        let (index, mut slot) = entries.next().expect("first worker");
        let siblings = [(); 2].map(|()| entries.next().expect("sibling"));
        drive(
            iter::once((index, slot.reborrow())),
            vec![packet(0, false)],
            false,
            None,
        );
        let mut local = loopback(addr);
        let peer = net::UdpSocket::bind(local).expect("peer");
        local.set_port(addr.port());
        let queued = packet(0, false);
        peer.send_to(&queued.bytes, local).expect("send during gap");
        drive(
            iter::once((index, slot)).chain(siblings),
            vec![queued, packet(2, false)],
            false,
            Some(peer),
        );
    }
}

#[test]
fn preserves_dense_routes() {
    for raw in [1, 3, 256] {
        let count = count::Count::try_from(raw).expect("route count");
        let address = common::LOCALHOST;
        let plan = Plan::new(count, SELECTOR);
        let (group, activity) = Tracker::measure(|| datagram::Group::bind::<false>(address, plan));
        if OS == "macos" {
            assert_eq!(
                group.as_ref().err(),
                Some(&datagram::Error::Unsupported { address, plan })
            );
            return;
        }
        let mut group = group.expect("routing group");
        let bytes = usize::from(raw) * mem::size_of::<fd::OwnedFd>();
        assert_eq!(activity, [1, bytes, 0, 0]);
        assert_ne!(group.local_addr().port(), 0);
        let ((), activity) = Tracker::measure(|| {
            let mut entries = group.entries();
            assert_eq!(entries.len(), usize::from(raw));
            for ordinal in 0..usize::from(raw) {
                let (index, _lease) = entries.next().expect("admitted route");
                assert_eq!(index.into_raw(), ordinal);
                assert_eq!(entries.len(), usize::from(raw) - ordinal - 1);
            }
            assert!(entries.next().is_none());
        });
        assert_eq!(activity, [0; 4]);
        let ((), activity) = Tracker::measure(|| drop(group));
        assert_eq!(activity, [0, 0, 1, bytes]);
    }
}

#[test]
fn rejects_bound_address() {
    let occupied = net::UdpSocket::bind("127.0.0.1:0").expect("occupied address");
    let address = occupied.local_addr().expect("bound address");
    let count = count::Count::try_from(256).expect("route count");
    let plan = Plan::new(count, SELECTOR);
    let (failed, activity) = Tracker::measure(|| datagram::Group::bind::<false>(address, plan));
    if OS == "macos" {
        assert_eq!(
            failed.as_ref().err(),
            Some(&datagram::Error::Unsupported { address, plan })
        );
        return;
    }
    let conflict = datagram::Error::Syscall {
        operation: datagram::Operation::Bind,
        errno: Errno::try_from(libc::EADDRINUSE).expect("bind errno"),
    };
    assert_eq!(failed.as_ref().err(), Some(&conflict));
    assert_eq!(activity, [0; 4]);

    let address = net::SocketAddr::from(([0, 0, 0, 0], 0));
    let group = datagram::Group::bind::<false>(address, plan).expect("exclusive routed group");
    let second = datagram::Group::bind::<false>(group.local_addr(), plan);
    assert_eq!(second.err(), Some(conflict));
}
