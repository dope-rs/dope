use dope_core::executor::root::Runner as _;
use dope_core::executor::session::PROPAGATE;
use o3::base::num::Epoch;
pub mod common;

use std::{
    cell::Cell,
    net::{Ipv4Addr, SocketAddr},
    num::NonZero,
    time::Duration,
};

use common::{
    manifold::{
        Pattern,
        datagram::{group, senders},
    },
    scenario::Runtime,
};
use dope_core::{
    driver::route::KeyTag,
    io::datagram::{
        GsoError,
        payload::Payload,
        source::{Segmented, Source},
    },
};
use dope_manifold::network::datagram::{self, plan, plan::Config, send};
use dope_test::{
    harness::{Executor, peer::udp, signals::Gate},
    reclaim::Events,
    turn,
};
use o3::{buffer::bytes::bounded, mem::Rejected};

#[test]
fn admission_keeps_owner() {
    let local = (Ipv4Addr::LOCALHOST, 0).into();
    let peer = udp::Socket::bind(local).expect("UDP peer");
    peer.nonblock(true);
    let addr = peer.local_addr().expect("bound peer");
    let size = NonZero::new(1000);
    let gso = datagram::GSO_LIMITS.is_some();
    let total = if gso { 63_500 } else { 1_500 };
    run_case::<send::Plain>(&peer, addr, total, size, Ipv4Addr::LOCALHOST);
    let source = Source::try_new(local, addr).expect("selected datagram source");
    run_case::<send::Sourced<Segmented>>(&peer, source, 777, None, Ipv4Addr::UNSPECIFIED);
    if gso {
        run_case::<send::Sourced<Segmented>>(&peer, source, 2500, size, Ipv4Addr::UNSPECIFIED);
    }
}

fn run_case<M: send::Segmented>(
    peer: &udp::Socket<'_>,
    address: M::Address,
    total: usize,
    size: Option<NonZero<u16>>,
    bind: Ipv4Addr,
) where
    M::Address: Copy + Unpin,
{
    let want = Pattern(total).bytes();
    let payload = want.clone();
    let (payload, size) = match size {
        Some(size) if datagram::GSO_LIMITS.is_none() => {
            let owner = payload.as_ptr();
            let (payload, cause) = Payload::try_gso(payload, size)
                .err()
                .expect("GSO is unavailable")
                .into_parts();
            assert_eq!(cause, GsoError::Unavailable);
            assert_eq!(payload.as_ptr(), owner);
            assert_eq!(payload, want);
            (payload, None)
        }
        _ => (payload, size),
    };
    let [payload, retry] = [payload, want.clone()].map(|bytes| match size {
        Some(size) => Payload::try_gso(bytes, size)
            .map_err(Rejected::discard)
            .expect("admitted GSO shape"),
        None => bounded::Value::try_new(bytes)
            .map_err(bounded::Rejected::into_parts)
            .expect("signed extent")
            .into(),
    });

    let queued = Gate::new();
    let received = Cell::new(false);
    let errors = Cell::new(Vec::new());
    let timeout = Duration::from_secs(2);
    let runtime = Runtime::quic::<4096, 2048>();
    Executor((), runtime.config())
        .try_run(&mut Events::default(), |session, domains, seed| {
            let config = Config::new(1, total, 1).expect("GSO send bounds");
            let driver = session.driver();
            let plan = plan::Plan::<KeyTag<0>, M>::new(config)
                .prepare(driver, common::route(seed), Epoch::INITIAL, domains)
                .expect("sender preparation");
            let sender = senders::App::bind(
                plan,
                (bind, 0).into(),
                senders::State::<M> {
                    queued: queued.clone(),
                    received: &received,
                    pending: Some((payload, retry, address)),
                    errors: &errors,
                },
                driver,
            )
            .expect("sender bind");
            let origin = SocketAddr::from((Ipv4Addr::LOCALHOST, sender.local_addr().port()));
            let outcome = PROPAGATE.run(session, sender, timeout, |app| {
                let progress = turn::TEST.try_wait(app, &queued, 1);
                assert_eq!(errors.take(), []);
                progress.expect("queue admission");
                let mut buffer = [0; 2048];
                for segment in want.chunks(size.map_or(total, |size| usize::from(size.get()))) {
                    let (len, source, _) = app
                        .run_turns(
                            timeout,
                            group::Read {
                                socket: peer,
                                bytes: &mut buffer,
                                credits: NonZero::<usize>::MAX,
                            },
                        )
                        .expect("receive GSO segment")
                        .expect("native UDP receive");
                    assert_eq!(source, origin);
                    assert_eq!(&buffer[..len], segment);
                }
            });
            assert_eq!(errors.take(), []);
            outcome.expect("application teardown");
        })
        .expect("native lifecycle");
    assert!(!received.get(), "send-only endpoint received a packet");
}
