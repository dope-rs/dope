use crate::common::Failure;
use crate::common::slots::Slots;
use dope_kqueue::reactor::watch;
use dope_kqueue::store::table;
use dope_test::harness::scenario::process::Entry;

use std::{num::NonZeroUsize, time};

use dope_kqueue::{
    Backend,
    reactor::ready::{Poll as _, delivery::Event as _},
    table::{
        Files as _,
        change::{Changes as _, Interest as _},
    },
};
use dope_sys::{Errno, kernel::errno::Source as _};
use o3::mem::quota;

use crate::common::{signal::Signals, slots::inputs::Layout, socket::try_pair};

type Files = table::Files<Slots>;
type Poll = watch::Poll<Slots, Failure>;

pub(crate) struct Scenario;

impl Entry for Scenario {
    extern "C" fn run() {
        let mut queue = Poll::try_new().expect("kqueue creation");
        let mut files = Files::try_new(Layout).expect("file table");
        let (handle, mut peer) = try_pair().expect("socket pair");
        let accepted = files.establish(handle).expect("accepted socket");
        files
            .try_read(accepted.physical())
            .expect("socket interest")
            .arm(libc::EV_ADD | libc::EV_CLEAR, NonZeroUsize::MIN);
        let mut storage = Poll::storage();
        let source = quota::Ledger::<()>::new(1);
        let mut budget = source.lease_up::<()>(usize::MAX);

        let alarm = Signals::interrupt();
        Backend::clear();
        let result = queue.wait(
            &mut files,
            &mut storage,
            1,
            Some(time::Duration::from_secs(5)),
            &mut budget,
        );
        let errno = Backend::try_get();
        alarm.restore();
        assert_eq!(errno, Ok(Some(Errno::INTERRUPTED)));
        assert!(
            result
                .expect("interrupted registration wait")
                .next()
                .is_none()
        );
        assert_eq!(queue.check(), Ok(()));
        assert_eq!(files.changes().len(), 0);
        assert_eq!(*budget.item(), 0);

        peer.write_all(b"x").expect("ready peer");
        let mut events = queue
            .wait(
                &mut files,
                &mut storage,
                1,
                Some(time::Duration::ZERO),
                &mut budget,
            )
            .expect("previously applied registration");
        let event = events.next().expect("retained socket readiness");
        assert_eq!(event.filter(), libc::EVFILT_READ);
        assert_eq!(event.error(), None);
        assert_eq!(event.data(), 1);
        assert!(events.next().is_none());
    }
}
