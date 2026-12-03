use dope_core::executor::Build as _;
use dope_core::{driver::life::creation, executor::session::Session};
use std::convert::Infallible;
pub mod common;

use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZero,
    time::Duration,
};

use common::{
    manifold::{
        Pattern,
        datagram::senders::{self, State},
    },
    scenario::Runtime,
};
use dope_core::{
    dope_sys::io::socket::msg::source, driver::route::KeyTag, io::datagram::source::Segmented,
};
use dope_manifold::network::datagram::{self, plan, plan::Config, send};
use dope_test::{
    fibers,
    harness::{
        peer::udp,
        signals::{Gate, Progress as _},
    },
};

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
            senders::selected_source,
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
        |socket| senders::collect(socket, count),
        |peer| {
            let dst = peer.addr();
            let address = address(dst).expect("selected datagram source");

            let queued = Gate::new();
            let received = Gate::new();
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
                    let config = Config::new(1, total, 1).expect("GSO send bounds rejected");
                    let sender = {
                        let mut driver = sess.driver();
                        let plan = plan::Plan::<KeyTag<0>, M>::new(config)
                            .prepare(&mut driver)
                            .expect("sender preparation failed");
                        senders::Sender::bind(
                            plan,
                            (bind, 0).into(),
                            State::<M> {
                                queued: queued.clone(),
                                received: received.clone(),
                                pending: Some((want.clone(), size, address)),
                            },
                            &mut driver,
                        )
                        .expect("sender bind failed")
                    };
                    let origin = SocketAddr::from((source, sender.local_addr().port()));
                    let app = sender;

                    let outcome = Session::run_for(sess, app, Duration::from_secs(2), |app| {
                        assert_eq!(
                            fibers::TEST
                                .try_wait(app, &queued, 1)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        let result = peer.finish().expect("UDP collector worker failed");
                        let capture = result.expect("collect GSO packets from one source");
                        assert_eq!(capture.source, origin, "GSO must originate from sender");
                        assert_eq!(
                            capture.bytes, want,
                            "reassembled GSO payload differs from source"
                        );
                    });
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
