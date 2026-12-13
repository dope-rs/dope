use dope::runtime::process;
use dope_sys::thread::Join;

use std::{cell::Cell, mem, time::Duration};

use dope_sys::io::socket::option::Kind;
use dope_sys::{
    Errno,
    engine::{
        Queue as _,
        admit::{self, Chain},
    },
    io::{
        Close as _,
        reactor::{Full, submit},
    },
    table::token::Encoded,
};
use dope_uring::Backend;
use dope_uring::reactor::ring::enter::Timeout;
use o3::{base::num::bounded, depot::raw::Proof};

use crate::common::{
    cleanup::{Host, backend::Owner, try_create},
    options::Options,
    ring::WAIT,
};

type HostToken = Encoded<Host>;

#[test]
fn reserves_exact_cells() {
    use std::{
        array,
        os::{fd::AsFd as _, unix::net},
        time,
    };

    use dope::core::io::socket::option::Set;
    use dope_sys::io::{
        reactor::submit::Control as _,
        socket::option::{Source as _, Value},
    };
    use o3::depot::capacity;

    type Target = <Backend as submit::Control>::Target;

    let sockets = net::UnixStream::pair().expect("unix stream pair");
    let mut ring = try_create::<u64, 8, 16>(false).expect("ring fixture");
    let slot = <Target as submit::Target>::ZERO;
    assert!(
        ring.registry()
            .sparse_files(bounded::raw::U32::<1, { u32::MAX }>::exact::<1>())
            .is_ok()
    );
    assert!(ring.registry().install(slot, sockets.0.as_fd()).is_ok());

    let (mut ring, auth) =
        admit::Authority::install(unsafe { Proof::initialized(admit::Boot(ring, Host)) });
    assert!(Set::EMPTY.prepare().is_none());
    assert!(ring.sq().is_empty());
    let fd = sockets.0.as_fd();
    let first = Backend::set(fd, Kind::NO_DELAY, &Value::from_enabled(true))
        .err()
        .expect("TCP option on a Unix stream");
    let before = Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(fd).expect("send buffer");
    let valid = [Kind::RECV_BUFFER; 3];
    let failing = [Kind::NO_DELAY, Kind::SEND_BUFFER];
    let timeout = Timeout::try_from(Duration::from_millis(100)).expect("completion wait duration");
    for rest in (0..=3).map(|n| &valid[..n]).chain([failing.as_slice()]) {
        let width = 1 + rest.len();
        let len = capacity::Limit::<4>::new(width).expect("reservation width");
        let calls = Cell::new(0);
        let values = [const { Cell::new(-1) }; 4];
        let options = Options {
            calls: &calls,
            next: Kind::RECV_BUFFER,
            rest,
        };
        assert!(ring.sq().try_reserve(len).is_ok());
        assert!(ring.sq().is_empty());
        assert_eq!(calls.get(), 0);
        assert_eq!(values, [const { Cell::new(-1) }; 4]);

        let fill = if rest == failing {
            let nops: [_; 5] = array::from_fn(|_| Backend::nop(1));
            ring.sq().try_push(&nops).expect("leave three slots");
            assert!(matches!(
                ring.sq().try_reserve(capacity::Limit::<4>::fixed::<4>()),
                Err(admit::Error::Full(Full))
            ));
            nops.len()
        } else {
            0
        };
        let ready = ring.sq().try_reserve(len).expect("prefix capacity");
        Chain::submit(auth.issue((ready, 0, (&values, options, slot))));
        assert_eq!(ring.sq().len().get() as usize, fill + width);
        assert_eq!(calls.get() as usize, width);
        assert!(matches!(
            ring.sq().try_reserve(capacity::Limit::<8>::fixed::<8>()),
            Err(admit::Error::Full(Full))
        ));
        assert_eq!(calls.get() as usize, width);

        let deadline = time::Instant::now() + Duration::from_secs(2);
        let mut seen = [0; 4];
        while seen.iter().sum::<usize>() < fill + width {
            assert!(time::Instant::now() < deadline, "completion deadline");
            ring.enter().try_wait(Some(&timeout)).expect("option wait");
            let mut queue = ring.completion();
            queue.acquire();
            while let Some(entry) = queue.pop() {
                let parts = entry.into_parts();
                let outcome = parts.outcome.unit().expect("valid chain completion");
                let index = match (parts.token, outcome) {
                    (1, Ok(())) => 0,
                    (0, Ok(())) => 1,
                    (0, Err(Errno::CANCELED)) => 3,
                    other => {
                        assert_eq!(other, (0, Err(first)));
                        2
                    }
                };
                seen[index] += 1;
            }
            queue.publish();
        }
        for (index, value) in values.into_iter().enumerate() {
            assert_eq!(
                value.into_inner(),
                if index < width { index as i32 } else { -1 }
            );
        }
        if fill == 0 {
            assert_eq!(seen, [0, width, 0, 0]);
        } else {
            assert_eq!(seen, [fill, 1, 1, 1]);
            assert_eq!(
                Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(fd),
                Ok(before)
            );
        }
        ring.sq().refresh();
        assert!(ring.sq().is_empty());
    }
    assert!(ring.try_close().is_ok());
}

#[test]
fn split_options_complete() {
    use dope_sys::{kernel::raw::Status, table::token::Codec as _};
    use o3::{depot::capacity, mem::slot::Vacant};
    use std::time::Instant;

    Join::scope(
        || {
            let mut ring = try_create::<HostToken, 8, 16>(false).expect("option ring");
            let config = Owner::config();
            ring.prepare(config.files, config.range)
                .expect("file slots");
            let mut place = mem::MaybeUninit::uninit();
            let ring = ring
                .try_register(Vacant::new(&mut place))
                .expect("registered ring");
            let (mut ring, auth) =
                admit::Authority::install(unsafe { Proof::initialized(admit::Boot(ring, Host)) });
            let token = HostToken::tuning(Owner::tune());
            let calls = Cell::new(0);
            let values = [const { Cell::new(-1) }; 3];
            let ready = ring
                .sq()
                .try_reserve(capacity::Limit::<3>::fixed::<3>())
                .expect("option capacity");
            let options = Options {
                calls: &calls,
                next: Kind::RECV_BUFFER,
                rest: &[Kind::RECV_BUFFER; 2],
            };
            Chain::submit(auth.issue((ready, token, (&values, options, Owner::SLOT))));
            const REGISTERED: libc::c_long = 1 << 4;
            ring.sq().refresh();
            for count in [1, 2] {
                let entered = unsafe {
                    let result = libc::syscall(
                        libc::SYS_io_uring_enter,
                        0 as libc::c_long,
                        count as libc::c_long,
                        0 as libc::c_long,
                        REGISTERED,
                        0 as libc::c_long,
                        mem::size_of::<libc::sigset_t>() as libc::c_long,
                    );
                    Status::from_count(result as libc::ssize_t).try_count::<Backend, Errno>()
                };
                assert_eq!(entered.expect("split enter").get(), count);
                ring.sq().refresh();
                assert_eq!(ring.sq().len().get(), if count == 1 { 2 } else { 0 });
            }

            let mut failed = 0;
            let mut canceled = 0;
            let deadline = Instant::now() + WAIT;
            while failed + canceled != 3 {
                assert!(Instant::now() < deadline);
                ring.acquire();
                while let Some(entry) = ring.pop() {
                    let parts = entry.into_parts();
                    assert_eq!(parts.token, token);
                    let outcome = parts.outcome.bytes().expect("native outcome");
                    if outcome == Err(Errno::CANCELED) {
                        canceled += 1;
                    } else {
                        assert_eq!(outcome, Err(Errno::BAD_DESCRIPTOR));
                        failed += 1;
                    }
                    assert!(failed + canceled <= 3, "duplicate completion");
                }
                ring.publish();
            }
            assert_eq!((failed, canceled), (2, 1));
            assert_eq!(calls.get(), 3, "each option consumed once");
            assert!(ring.try_close().is_ok());
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("split submission thread");
}
