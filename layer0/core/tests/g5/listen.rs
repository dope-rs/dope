use std::{net::TcpStream, os::unix::net::UnixStream};

use dope_core::{
    driver::{route, settings},
    io::socket::{Listener, Unix, install::Install},
};
use dope_test::harness::{Executor, support::file::Directory};

use dope_test::setup::profile;


#[test]
fn adopts_known_listener() {
    let listener = Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener");
    let local = listener.local_addr();
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit::<route::Route, 0, ()>(config, [], |core, _, _| {
        let driver = core.split().1;
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        assert_eq!(address, local);
        let _peer = TcpStream::connect(address).expect("installed listener");
        driver.release(listener);
    });
}

#[test]
fn adopts_unix_listener() {
    let root = Directory::try_new("adopt", Result::unwrap).expect("socket directory");
    let path = root.path().join("listen");
    let bound = Unix::from_path(&path).expect("Unix address");
    let listener = bound.listen().expect("listener");
    assert!(listener.local_addr() == bound);
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor::audit::<route::Route, 0, ()>(config, [], |core, _, _| {
        let driver = core.split().1;
        let (listener, address) =
            Install::adopt_bound(driver.context(), listener).expect("install listener");
        assert!(address == bound);
        let _peer = UnixStream::connect(&path).expect("installed listener");
        driver.release(listener);
    });
    assert!(path.exists());
}

#[test]
fn listener_replacement() {
    use crate::common::{
        driver::{
            Native as _,
            accept::{Capture, Next},
        },
        rt::thread::STACK,
    };
    use dope_core::{
        Backend, Errno,
        dope_sys::io::{reactor::event::kind, socket::option::Source as _},
        driver::route::{KeyTag, Tag, indices::SlotIndex},
        executor::{root::Runner as _, session::PROPAGATE},
        io::{
            event::Kind,
            socket::install::{self, Retained, slot},
        },
    };
    use dope_sys::thread::Join;
    use dope_test::reclaim::Reports;
    use o3::base::num::Epoch;
    use std::{cell::Cell, io::Read as _, time::Duration};

    type Accept = KeyTag<0, kind::Accept>;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<2, 1>());
    let listener = Listener::bind(crate::common::LOCALHOST).expect("listener");
    let addr = listener.local_addr();
    let mut retained = Retained::try_new(listener).expect("prepare listener");
    let timeout = Duration::from_secs(2);
    for replace in [false, true] {
        let mut peer = TcpStream::connect_timeout(&addr, timeout).expect("queued client");
        if replace {
            let saved = &mut retained;
            Join::scope(
                move || {
                    let mut reports = Reports::new(config, [Accept::ROUTE]);
                    Executor((), config)
                        .try_run(&mut reports, move |core, _: &mut (), _| {
                            let driver = core.driver();
                            let full =
                                Install::bind_udp(driver, crate::common::LOCALHOST, crate::common::DATAGRAM)
                                    .expect("occupy outbound slot");
                            assert!(matches!(
                                saved.install(driver),
                                Err(install::Error::Slot(slot::Error::Capacity { available: 0 }))
                            ));
                            drop(full);
                        })
                        .expect("refused generation");
                    reports.assert_empty();
                },
                STACK,
                |join| join.finish(),
            )
            .expect("refused worker join");
        }

        let saved = &mut retained;
        Join::scope(
            move || {
                let mut reports = Reports::new(config, [Accept::ROUTE]);
                Executor((), config)
                    .try_run(&mut reports, move |core, _: &mut (), _| {
                        let driver = core.driver();
                        let (listener, local) = saved.install(driver).expect("install listener");
                        assert_eq!(addr, local);
                        let target = driver
                            .driver_ref()
                            .targets::<Accept>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL);
                        let slots = driver.try_slots::<Accept, 1>().expect("accept slot");
                        let flight = slots
                            .accept(driver, &listener, target.operation())
                            .expect("accept");
                        let done = Cell::new(None);
                        PROPAGATE
                            .run(
                                core,
                                Capture {
                                    flights: &slots,
                                    done: &done,
                                },
                                (),
                                |app| {
                                    let Kind::Accept(first) =
                                        app.run_turns(timeout, Next(&done)).expect("queued accept")
                                    else {
                                        unreachable!("accept");
                                    };
                                    let (token, _, result) = first.into_batch();
                                    assert!(flight.matches(token));
                                    drop(result.expect("queued socket"));
                                    let (reset, next) =
                                        Next(&done).connect(app, local).expect("live client");
                                    let (token, _, result) = next.into_batch();
                                    assert!(flight.matches(token));
                                    Backend::reset::<Errno>(reset).expect("reset peer");
                                    drop(result.expect("live socket"));
                                },
                            )
                            .expect("retire accept");
                        drop(flight);
                        core.split().1.release(listener);
                    })
                    .expect("serve generation");
                assert!(reports.events().is_ok(), "{reports:?}");
            },
            STACK,
            |join| join.finish(),
        )
        .expect("worker join");
        peer.set_read_timeout(Some(timeout)).expect("EOF deadline");
        assert_eq!(peer.read(&mut [0]).expect("retired socket"), 0);
    }
}
