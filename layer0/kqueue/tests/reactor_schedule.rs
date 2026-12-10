use dope_core::executor::session::PROPAGATE;
use o3::base::num::Epoch;
pub mod common;

#[test]
fn blocked_receive_progress() {
    use std::{
        array,
        cell::Cell,
        io::Write as _,
        net::{SocketAddr, UdpSocket},
        os::unix::net::UnixStream,
        ptr,
        time::Duration,
    };

    use dope_core::{
        driver::{
            life::domain::Place,
            retained::flight,
            route::{KeyTag, Tag, indices::SlotIndex},
            settings,
        },
        executor::{Build as _, drive::clock},
        io::{
            fd::handles::PhysicalSlot,
            socket::{self, install::Install},
        },
    };
    use dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed};
    use dope_test::reclaim::Reports;

    use common::reactor::{Receiving, Source};

    let (reader, mut signal) = UnixStream::pair().expect("control source");
    let read = Cell::new(None);
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let config = settings::Config::new(
        settings::QueueLayout::fixed::<256, 1024>(),
        settings::Schedule::DEFAULT,
        settings::FileSlots::fixed::<0, 16>(),
        settings::Datagram::fixed::<2, 8>().receive(),
        settings::Domain::fixed::<2>(),
        settings::Progress::Prompt,
    );
    let mut place = Place::default();
    let native = Source {
        reader,
        read: &read,
    }
    .try_build(config, &mut place)
    .map_err(|error| format!("{:?}", error.kind()))
    .expect("driver and control registration");
    let mut reports = Reports::new(config, [KeyTag::<1>::ROUTE]);
    let mut observed = 0;
    let slots = {
        let result = native.run(
            (),
            (),
            |_, _, core| {
                let driver = core.driver();
                let config: socket::Config = socket::Config::for_datagram(None);
                let sockets: [_; 2] = array::from_fn(|index| {
                    let (socket, address) =
                        Install::bind_udp(driver, local, config).expect("receive socket");
                    let target = driver
                        .driver_ref()
                        .targets::<KeyTag<1>>()
                        .bind(SlotIndex::from(index as u16), Epoch::INITIAL);
                    let slots = driver
                        .storage()
                        .try_flights(flight::Need::<KeyTag<1>>::new(
                            flight::Capacity::fixed::<1>(),
                        ))
                        .expect("receive allocation")
                        .slots();
                    drop(
                        slots
                            .recv(&mut *driver, &socket, target)
                            .expect("receive registration"),
                    );
                    (socket, address)
                });
                let slots = sockets.each_ref().map(|(fd, _)| PhysicalSlot::from(fd));
                let [(left, left_at), (right, right_at)] = sockets;
                let held = [Cell::new(None), Cell::new(None)];
                let received = Cell::new(0);
                let tail = [Cell::new(None), Cell::new(None)];
                PROPAGATE
                    .run(
                        core,
                        Receiving {
                            sockets: [left.into(), right.into()],
                            held: &held,
                            received: &received,
                            tail: &tail,
                        },
                        (),
                        |app| {
                            let peer = UdpSocket::bind(local).expect("datagram peer");
                            let limit = clock::Bound::from(Duration::from_secs(5));
                            let mut phase = 0;
                            let mut signals = 0;
                            let mut recycled = ptr::null();
                            for _ in 0..128 {
                                let turn = app
                                    .turn(limit)
                                    .expect("native control and receive progress");
                                if let Some(value) = read.take() {
                                    assert_eq!(value.expect("control byte"), b'c');
                                    observed += 1;
                                }
                                let count = received.get();
                                assert!(count <= 4, "unexpected extra receive");
                                match phase {
                                    0 => {
                                        assert_eq!(
                                            peer.send_to(b"h", left_at).expect("first hold"),
                                            1
                                        );
                                        phase = 1;
                                    }
                                    1 | 2 if count == phase => {
                                        let slot = &held[phase - 1];
                                        let buffer = slot.take().expect("retained buffer");
                                        assert_eq!(buffer.as_ref(), b"h");
                                        slot.set(Some(buffer));
                                        if phase == 1 {
                                            assert_eq!(
                                                peer.send_to(b"h", left_at).expect("second hold"),
                                                1
                                            );
                                        } else {
                                            for address in [left_at, right_at] {
                                                assert_eq!(
                                                    peer.send_to(b"r", address)
                                                        .expect("blocked receive"),
                                                    1
                                                );
                                            }
                                        }
                                        phase += 1;
                                    }
                                    3 => {
                                        assert_eq!(count, 2);
                                        signal.write_all(b"c").expect("control readiness");
                                        signals = 1;
                                        phase = 4;
                                    }
                                    4 => {
                                        assert_eq!(count, 2, "both pool buffers remain retained");
                                        if observed == 4 {
                                            let first =
                                                held[0].take().expect("first retained buffer");
                                            recycled = first.as_ref().as_ptr();
                                            drop(first);
                                            phase = 5;
                                        } else if observed == signals {
                                            signal.write_all(b"c").expect("next control readiness");
                                            signals += 1;
                                        }
                                    }
                                    5 if count == 4 => {
                                        assert_eq!(observed, 4);
                                        for data in &tail {
                                            let (len, byte, ptr) =
                                                data.take().expect("recycled receive");
                                            assert_eq!((len, byte), (1, Some(b'r')));
                                            assert_eq!(ptr, recycled);
                                        }
                                        drop(
                                            held[1].take().expect("second buffer stayed retained"),
                                        );
                                        phase = 6;
                                    }
                                    _ => {}
                                }
                                if phase == 6 {
                                    if !turn.finish().expect("native completion") {
                                        app.complete(limit).expect("native completion");
                                    }
                                    break;
                                }
                                turn.wait(limit, Duration::ZERO).expect("native progress");
                            }
                            assert_eq!(phase, 6, "blocked reads must allow control progress");
                        },
                    )
                    .expect("receiver retirement");
                assert_eq!(received.get(), 4);
                assert!(held.into_iter().all(|slot| slot.into_inner().is_none()));
                slots
            },
            &mut reports,
        );
        *result
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native retirement")
    };
    assert_eq!(observed, 4);
    let closed = reports.closed().expect("native descriptor closes");
    assert_ne!(slots[0], slots[1]);
    assert_eq!(closed.len(), slots.len());
    assert!(slots.iter().all(|slot| closed.contains(slot)), "{closed:?}");
    let events = reports.events().expect("native reports");
    assert!(
        events.iter().all(|report| matches!(
            report,
            Reclaimed::Recv { result: Err(error), flow: Flow::Last, .. }
                if *error == dope_core::Errno::CANCELED
        )),
        "terminal reports: {events:?}"
    );
}
