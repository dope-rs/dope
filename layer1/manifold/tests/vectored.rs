pub mod common;

use dope_test::turn::Reach as _;
use {
    common::{
        contract::wire::{Output, Wire},
        scenario::case::Listener,
    },
    dope_manifold::{app::env::Bundle, network::conn::egress::NonEmpty, timing::Throughput},
    dope_net::{link::egress, tcp::Tcp},
    dope_test::{
        alloc::Tracker,
        harness::{
            peer::{self, Peer},
            signals::{LocalGate, Progress as _},
        },
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn returns_owners_in_order() {
    let pair = [NonEmpty::fixed(b"ab"), NonEmpty::fixed(b"cdef")];
    run::<true, false>(&pair, Some(b"abcdef"));
    run::<true, false>(
        &[pair[0], NonEmpty::fixed(b"cdefghijk")],
        Some(b"abcdefghijk"),
    );
    run::<false, false>(&pair, None);
    run::<false, true>(&[NonEmpty::fixed(b"keep")], Some(b"retained"));
}

fn run<const COPY: bool, const REJECT: bool>(
    inputs: &[NonEmpty<&'static [u8]>],
    reply: Option<&[u8]>,
) {
    let gates: [LocalGate; 3] = Default::default();
    let [returned, retired, failed] = gates.each_ref().map(LocalGate::handle);
    let count = inputs.len() as u32;
    Listener::new::<1>(Default::default())
        .direct(0)
        .egress(egress::Config::shared(egress::Credit::fixed::<2, 0>()))
        .run::<Bundle<Tcp, Wire<COPY, REJECT>, Throughput>, _, _, _>(
            Output::<COPY, REJECT> {
                inputs,
                returned,
                retired,
                failed,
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
                    case.reach(&returned, count);
                    peer.nonblock(true);
                    let read = peer.read(&mut [0]);
                    assert!(matches!(read, Err(peer::Error::Syscall(error)) if error.is_block()));
                    assert_eq!(retired.hits(), 0);
                }
            },
        )
        .expect("listener lifecycle");
    assert_eq!(
        (returned.hits(), retired.hits(), failed.hits()),
        (count, 1, u32::from(REJECT)),
    );
}
