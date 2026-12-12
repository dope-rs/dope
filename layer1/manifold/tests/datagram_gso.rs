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
    dope_sys::io::socket::msg::source,
    driver::route::KeyTag,
    io::datagram::{
        GsoError,
        raw::Payload,
        source::{Segmented, Source},
    },
};
use dope_manifold::network::datagram::{self, plan, plan::Config, send};
use dope_test::{
    fibers,
    harness::{
        Executor,
        peer::udp,
        signals::{Gate, Progress as _},
    },
    reclaim::Events,
};
use o3::{buffer::bytes::bounded, mem::Rejected};

#[test]
fn admission_keeps_owner() {
    let total = if datagram::GSO_LIMITS.is_some() {
        63_500
    } else {
        1_500
    };
    run_case::<send::Plain>(total, NonZero::new(1000), Ipv4Addr::LOCALHOST, Ok);
}

#[test]
fn keeps_selected_source() {
    for (total, size) in [(777, None), (2500, NonZero::new(1000))] {
        if size.is_some() && datagram::GSO_LIMITS.is_none() {
            break;
        }
        run_case::<send::Sourced<Segmented>>(total, size, Ipv4Addr::UNSPECIFIED, |peer| {
            Source::try_new((Ipv4Addr::LOCALHOST, 0).into(), peer)
        });
    }
}

fn run_case<M: send::Segmented>(
    total: usize,
    size: Option<NonZero<u16>>,
    bind: Ipv4Addr,
    address: impl FnOnce(SocketAddr) -> Result<M::Address, source::Error>,
) where
    M::Address: Copy + Unpin,
{
    let peer = udp::Socket::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("UDP peer");
    peer.nonblock(true);
    let address =
        address(peer.local_addr().expect("bound peer")).expect("selected datagram source");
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
    let received = Gate::new();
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
                    received: received.clone(),
                    pending: Some((payload, retry, address)),
                    errors: &errors,
                },
                driver,
            )
            .expect("sender bind");
            let origin = SocketAddr::from((Ipv4Addr::LOCALHOST, sender.local_addr().port()));
            let outcome = PROPAGATE.run(session, sender, timeout, |app| {
                let progress = fibers::TEST.try_wait(app, &queued, 1);
                assert_eq!(errors.take(), []);
                progress.expect("queue admission");
                let mut buffer = [0; 2048];
                for segment in want.chunks(size.map_or(total, |size| usize::from(size.get()))) {
                    let (len, source, _) = app
                        .drive(
                            timeout,
                            group::Read {
                                socket: &peer,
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
    assert_eq!(received.hits(), 0, "send-only endpoint received a packet");
}
