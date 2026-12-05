pub mod common;

use {
    common::{contract::wire::Output, scenario::case::Listener},
    dope_manifold::{app::env::Bundle, network::conn::egress::NonEmpty, timing::Throughput},
    dope_net::{link::egress, tcp::Tcp},
    dope_test::{
        alloc::Tracker,
        fibers,
        harness::{
            peer::{self, Peer},
            signals::{Gate, Progress as _},
        },
    },
    std::{cell::Cell, rc::Rc},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn buffered_returns_owners() {
    let expected = [b"ab".as_slice(), b"cdef".as_slice()];
    let inputs = expected.map(|bytes| NonEmpty::try_new(bytes).ok().expect("nonempty input"));
    let returned = Gate::new();
    let retired = Gate::new();
    let cause = Rc::new(Cell::new(None));
    Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<2, 0>()))
        .run::<Bundle<Tcp, Output<'_, 2, true, false>, Throughput>, _, _, _>(
            Output {
                inputs: inputs.into_iter().enumerate(),
                expected,
                returned: returned.clone(),
                retired: retired.clone(),
                cause: Rc::clone(&cause),
            },
            (),
            |case| {
                Peer::at(case.inspect().local_addr())
                    .exchange(b"x".to_vec(), |peer| {
                        fibers::TEST
                            .try_wait(case, &retired, 1)
                            .expect("native retirement");
                        assert_eq!(
                            peer.finish().expect("peer join").expect("peer I/O"),
                            b"abcdef"
                        );
                    })
                    .expect("peer spawn");
            },
        )
        .result()
        .expect("listener lifecycle");
    assert_eq!((returned.hits(), retired.hits(), cause.get()), (2, 1, None));
}

#[test]
fn returns_consumed() {
    let expected = [b"ab".as_slice(), b"cdef".as_slice()];
    let inputs = expected.map(|bytes| NonEmpty::try_new(bytes).ok().expect("nonempty input"));
    let returned = Gate::new();
    let retired = Gate::new();
    let cause = Rc::new(Cell::new(None));
    Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<2, 0>()))
        .run::<Bundle<Tcp, Output<'_, 2, false, false>, Throughput>, _, _, _>(
            Output {
                inputs: inputs.into_iter().enumerate(),
                expected,
                returned: returned.clone(),
                retired: retired.clone(),
                cause: Rc::clone(&cause),
            },
            (),
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("peer connect");
                peer.write_all(b"x").expect("peer request");
                fibers::TEST
                    .try_wait(case, &returned, 2)
                    .expect("input owners returned");
                peer.nonblock(true);
                let read = peer.read(&mut [0]);
                assert!(matches!(read, Err(peer::Error::Syscall(error)) if error.is_block()));
                assert_eq!(retired.hits(), 0);
            },
        )
        .result()
        .expect("listener lifecycle");
    assert_eq!((returned.hits(), retired.hits(), cause.get()), (2, 1, None));
}
