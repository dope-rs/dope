pub mod common;

#[cfg(target_os = "macos")]
#[test]
fn blocked_receives_preserve_native_lane_progress() {
    use std::{cell::Cell, net::UdpSocket, os::unix::net::UnixStream, time::Duration};

    use dope_core::{
        driver::{
            life::{creation, domain},
            route::{Epoch, KeyTag, indices::SlotIndex},
        },
        executor::{self, session},
        io::{fd::handles::Descriptor, socket::install::Install},
    };
    use dope_test::{reclaim::Matches as _, scope::Run};

    use common::{
        driver::Native as _,
        reactor::{Progress, Receiving, Source},
        rt::Runtime,
    };

    let (reader, mut signal) = UnixStream::pair().expect("control source");
    let observed = Cell::new(0);
    let mut attempt = creation::Attempt::new();
    let driver = attempt
        .try_driver(Runtime::quic::<2, 8>().config())
        .map_err(|error| error.kind())
        .expect("driver");
    let generation = domain::Generation::new(driver)
        .fd(Source {
            reader,
            observed: &observed,
        })
        .expect("control registration");
    let mut teardown = domain::Teardown::default();
    let mut reports = Vec::new();
    assert!(
        executor::enter(
            generation,
            &mut teardown,
            (),
            Run::new(|_, mut session| {
                let mut driver = session.driver();
                let installed: [_; 2] = std::array::from_fn(|index| {
                    let (socket, address) =
                        Install::bind_udp(driver.reborrow(), common::LOCALHOST, common::DATAGRAM)
                            .expect("receive socket");
                    let target = driver
                        .driver_ref()
                        .targets::<KeyTag<1>>()
                        .bind(SlotIndex::from(index as u16), Epoch::INITIAL);
                    driver
                        .submit_recv(&socket, target)
                        .expect("receive registration");
                    (Descriptor::from(socket), address)
                });
                let [(first, first_address), (second, second_address)] = installed;
                let held = [Cell::new(None), Cell::new(None)];
                let received = Cell::new(0);
                let recycled = Cell::new(std::ptr::null());
                let mut completion = session::Completion::new();
                session
                    .with_app(
                        &mut completion,
                        Receiving {
                            sockets: [first, second],
                            held: &held,
                            received: &received,
                            recycled: &recycled,
                        },
                        |mut app| {
                            app.drive_for(
                                Duration::from_secs(5),
                                Progress {
                                    peer: UdpSocket::bind(common::LOCALHOST)
                                        .expect("datagram peer"),
                                    addresses: [first_address, second_address],
                                    signal: &mut signal,
                                    held: &held,
                                    received: &received,
                                    observed: &observed,
                                    recycled: &recycled,
                                    phase: 0,
                                    signals: 0,
                                    turns: 0,
                                },
                            )
                            .expect("native control and receive progress");
                        },
                    )
                    .expect("receiver retirement");
                assert_eq!(received.get(), 4);
                assert!(held.into_iter().all(|slot| slot.into_inner().is_none()));
            }),
            |event| reports.push(event),
        )
        .is_ok()
    );
    assert_eq!(observed.get(), 4);
    for report in reports {
        assert!(common::contract::reclaim::Canceled.matches(&report));
    }
}
