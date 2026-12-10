pub mod common;

use dope_test::fibers::Reach as _;
use {
    common::{contract::wire::Output, scenario::case::Listener},
    dope_manifold::{app::env::Bundle, network::conn::egress::NonEmpty, timing::Throughput},
    dope_net::{link::egress, tcp::Tcp},
    dope_test::{
        alloc::Tracker,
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
    run::<2, true, false>([b"ab", b"cdef"], Some(b"abcdef"));
}

#[test]
fn returns_consumed() {
    run::<2, false, false>([b"ab", b"cdef"], None);
}

#[test]
fn retains_terminal() {
    run::<1, false, true>([b"keep"], Some(b"retained"));
}

fn run<const N: usize, const COPY: bool, const REJECT: bool>(
    expected: [&'static [u8]; N],
    reply: Option<&[u8]>,
) {
    let inputs = expected.map(|bytes| NonEmpty::try_new(bytes).expect("nonempty input"));
    let returned = Gate::new();
    let retired = Gate::new();
    let cause = Rc::new(Cell::new(None));
    Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<2, 0>()))
        .run::<Bundle<Tcp, Output<'_, N, COPY, REJECT>, Throughput>, _, _, _>(
            Output {
                inputs: inputs.into_iter().enumerate(),
                expected,
                returned: returned.clone(),
                retired: retired.clone(),
                cause: Rc::clone(&cause),
            },
            (),
            |case| {
                let peer = Peer::at(case.inspect().local_addr());
                if let Some(reply) = reply {
                    peer.exchange(b"x".to_vec(), |peer| {
                        case.reach(&retired, 1);
                        assert_eq!(peer.finish().expect("peer join").expect("peer I/O"), reply);
                    })
                    .expect("peer spawn");
                } else {
                    let peer = peer.try_connect().expect("peer connect");
                    peer.write_all(b"x").expect("peer request");
                    case.reach(&returned, N as u32);
                    peer.nonblock(true);
                    let read = peer.read(&mut [0]);
                    assert!(matches!(read, Err(peer::Error::Syscall(error)) if error.is_block()));
                    assert_eq!(retired.hits(), 0);
                }
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        (returned.hits(), retired.hits(), cause.get()),
        (N as u32, 1, REJECT.then_some(7)),
    );
}
