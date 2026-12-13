use std::{cell::Cell, net::UdpSocket, time::Duration};

use dope_core::{
    Backend, Errno,
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, kind},
    },
    driver::{
        route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind::Any},
        settings,
    },
    executor::{root::Runner as _, session},
    io::{fd::handles::Descriptor, socket::install::Install},
};
use dope_test::{
    harness::Executor,
    reclaim::{Matches as _, Reports},
    setup::profile,
};
use o3::base::num::Epoch;

use crate::common::{
    DATAGRAM, LOCALHOST,
    contract::reclaim::Canceled,
    driver::{Native as _, Received, SYNC_CLOSE},
    wake::Seen,
};

use crate::common::driver::Quiesce as _;

fn descriptors() -> impl Iterator<Item = libc::c_int> {
    use dope_sys::{Cloexec, io::fd::Fd as _};

    (0..4096).filter(|&fd| match Backend::flags::<Cloexec>(fd) {
        Ok(_) => true,
        Err(cause) => {
            assert_eq!(cause, Errno::BAD_DESCRIPTOR);
            false
        }
    })
}

#[test]
fn close_before_fd_reuse() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let peer = UdpSocket::bind(LOCALHOST).expect("datagram peer");
            let (_, driver, schedule) = core.split();
            let before: Vec<_> = descriptors().collect();
            let (old, old_addr) =
                Install::bind_udp(driver.context(), LOCALHOST, DATAGRAM).expect("old socket");
            let old_slot = old.slot();
            let bound: Vec<_> = descriptors().collect();
            assert_eq!(bound.len(), before.len() + usize::from(SYNC_CLOSE));
            let mut rest = bound.iter();
            assert!(before.iter().all(|fd| rest.any(|item| item == fd)));
            let old_key = old
                .driver()
                .targets::<KeyTag<2>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            driver
                .context()
                .submit_recv(&old, old_key)
                .expect("receive fixture");
            assert_eq!(peer.send_to(&[0x41; 32], old_addr).expect("send old"), 32);
            driver
                .wait(schedule.begin().reactor(), Some(Duration::from_secs(1)))
                .expect("receive old");

            driver.release(Descriptor::from(old));
            assert!(descriptors().eq(before));
            if !SYNC_CLOSE {
                core.quiesce();
            }
            let (new, new_addr) =
                Install::bind_udp(core.driver(), LOCALHOST, DATAGRAM).expect("new socket");
            assert_eq!(new.slot(), old_slot);
            assert!(descriptors().eq(bound));
            let new_key = new
                .driver()
                .targets::<KeyTag<1>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            core.driver()
                .submit_recv(&new, new_key)
                .expect("receive fixture");
            assert_eq!(peer.send_to(b"new", new_addr).expect("send new"), 3);
            let buffer = Cell::new(None);
            let count = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Received {
                        sockets: [Descriptor::from(new)],
                        targets: [new_key.operation::<kind::Recv>()],
                        buffer: &buffer,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.run_turns(Duration::from_secs(1), Seen::new(&count, 1))
                            .expect("receive new");
                        let buffer = buffer.take().expect("receive completion");
                        assert_eq!(buffer.as_ref(), b"new");
                    },
                )
                .expect("new descriptor retirement");
        })
        .expect("native retirement");
    let mut events = reports.events().expect("valid reclamation").iter();
    assert!(
        matches!(
            events.next(),
            Some(Reclaimed::Recv {
                result: Ok(32),
                flow: Flow::More,
                ..
            })
        ),
        "exact old receive retirement: {reports:?}"
    );
    if SYNC_CLOSE {
        assert!(events.next().is_none());
    } else {
        assert!(events.all(|event| Canceled.matches(event)));
    }
}
