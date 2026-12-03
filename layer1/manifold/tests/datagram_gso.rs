use dope_core::executor::Build as _;
use dope_core::{driver::life::creation, executor::session::Session};
use std::convert::Infallible;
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
        datagram::senders::{self, Collected, State},
    },
    scenario::Runtime,
};
use dope_core::{
    dope_sys::io::socket::msg::source,
    driver::route::KeyTag,
    io::datagram::{
        GsoError, Payload,
        source::{Segmented, Source},
    },
};
use dope_manifold::network::datagram::{self, plan, plan::Config, send};
use dope_test::{
    fibers,
    harness::{
        peer::udp,
        signals::{Gate, Progress as _},
    },
};
use o3::{buffer::bytes::bounded, mem::Rejected};

#[test]
fn admission_keeps_owner() {
    let gso = datagram::GSO_LIMITS.is_some();
    let mut lens = vec![1000usize; if gso { 63 } else { 1 }];
    lens.push(500);
    run_case::<send::Plain>(
        &lens,
        Ipv4Addr::LOCALHOST,
        Ipv4Addr::LOCALHOST,
        Ok,
        gso,
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn keeps_selected_source() {
    let gso = datagram::GSO_LIMITS.is_some();
    for lens in [&[777][..], &[1000, 1000, 500][..]] {
        if lens.len() > 1 && !gso {
            break;
        }
        run_case::<send::Sourced<Segmented>>(
            lens,
            Ipv4Addr::UNSPECIFIED,
            Ipv4Addr::LOCALHOST,
            |peer| Source::try_new((Ipv4Addr::LOCALHOST, 0).into(), peer),
            gso,
            |native| native.expect("native lifecycle"),
        );
    }
}

fn run_case<M: send::Segmented>(
    lens: &[usize],
    bind: Ipv4Addr,
    source: Ipv4Addr,
    address: impl FnOnce(SocketAddr) -> Result<M::Address, source::Error>,
    gso: bool,
    finish: impl for<'error> FnOnce(Result<(), creation::Cause<'error, &'error Infallible>>),
) where
    M::Address: Copy + Unpin,
{
    let total: usize = lens.iter().sum();
    let count =
        NonZero::<usize>::new(if gso { lens.len() } else { 1 }).expect("GSO case has no segments");
    udp::Script::with(
        |socket| Collected::read(socket, count),
        |peer| {
            let dst = peer.addr();
            let address = address(dst).expect("selected datagram source");

            let queued = Gate::new();
            let received = Gate::new();
            let errors = Cell::new(Vec::new());
            let runtime = Runtime::quic::<4096, 2048>();

            ().run(
                runtime.config(),
                (),
                (),
                &mut (),
                |(), _, sess| {
                    let want = Pattern(total).bytes();
                    let size = if lens.len() > 1 {
                        let size = u16::try_from(lens[0]).expect("GSO segment exceeds u16");
                        Some(NonZero::<u16>::new(size).expect("GSO segment is empty"))
                    } else {
                        None
                    };
                    let payload = want.clone();
                    let retry = payload.clone();
                    let (payload, size) = match size {
                        Some(size) if !gso => {
                            let owner = payload.as_ptr();
                            let (payload, cause) = Payload::try_gso(payload, size)
                                .err()
                                .expect("GSO is unavailable")
                                .into_parts();
                            assert_eq!(cause, GsoError::Unavailable);
                            assert_eq!(payload.as_ptr(), owner);
                            assert_eq!(payload, retry);
                            (payload, None)
                        }
                        _ => (payload, size),
                    };
                    let (payload, retry) = match size {
                        Some(size) => (
                            Payload::try_gso(payload, size)
                                .map_err(Rejected::discard)
                                .expect("admitted GSO shape"),
                            Payload::try_gso(retry, size)
                                .map_err(Rejected::discard)
                                .expect("admitted GSO shape"),
                        ),
                        None => (
                            Payload::from(
                                bounded::Value::try_new(payload)
                                    .map_err(bounded::Rejected::into_parts)
                                    .expect("signed extent"),
                            ),
                            Payload::from(
                                bounded::Value::try_new(retry)
                                    .map_err(bounded::Rejected::into_parts)
                                    .expect("signed extent"),
                            ),
                        ),
                    };
                    let config = Config::new(1, total, 1).expect("GSO send bounds rejected");
                    let sender = {
                        let mut driver = sess.driver();
                        let plan = plan::Plan::<KeyTag<0>, M>::new(config)
                            .prepare(&mut driver)
                            .expect("sender preparation failed");
                        senders::App::bind(
                            plan,
                            (bind, 0).into(),
                            State::<M> {
                                queued: queued.clone(),
                                received: received.clone(),
                                pending: Some((payload, retry, address)),
                                errors: &errors,
                            },
                            &mut driver,
                        )
                        .expect("sender bind failed")
                    };
                    let origin = SocketAddr::from((source, sender.local_addr().port()));
                    let app = sender;

                    let outcome = Session::run_for(sess, app, Duration::from_secs(2), |app| {
                        let progress = fibers::TEST.try_wait(app, &queued, 1);
                        assert_eq!(errors.take(), []);
                        progress.expect("progress wait");
                        let result = peer.finish().expect("UDP collector worker failed");
                        let capture = result.expect("collect GSO packets from one source");
                        assert_eq!(capture.source, origin, "GSO must originate from sender");
                        assert_eq!(
                            capture.bytes, want,
                            "reassembled GSO payload differs from source"
                        );
                    });
                    assert_eq!(errors.take(), []);
                    outcome.expect("application teardown")
                },
                finish,
            );

            assert_eq!(
                received.hits(),
                0,
                "send-only GSO endpoint received a packet"
            );
        },
    )
    .expect("UDP collector spawn failed");
}
